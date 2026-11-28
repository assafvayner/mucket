use std::future::Future as _;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::{Instant, Sleep};

pub(crate) const WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// The bytes a socket holds that its peer has not acknowledged yet, when the platform says.
pub(crate) trait SendQueue {
    fn unsent(&self) -> Option<usize>;
}

impl SendQueue for TcpStream {
    #[cfg(target_os = "linux")]
    fn unsent(&self) -> Option<usize> {
        use std::os::fd::AsRawFd as _;
        let mut unsent: libc::c_int = 0;
        // SAFETY: `TIOCOUTQ` (`SIOCOUTQ`) on a TCP socket writes one `c_int` through the pointer,
        // which points to a live local; the descriptor is owned by `self` for the whole call.
        let rc = unsafe { libc::ioctl(self.as_raw_fd(), libc::TIOCOUTQ, &mut unsent) };
        (rc == 0).then(|| usize::try_from(unsent).ok()).flatten()
    }

    #[cfg(not(target_os = "linux"))]
    fn unsent(&self) -> Option<usize> {
        None
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OnDeadline {
    Rearm,
    Close,
}

/// A deadline that fires while the kernel's send queue shrank since the clock was armed is
/// progress: the client is reading, only more slowly than the socket's writability steps.
fn on_deadline(armed_with: Option<usize>, now: Option<usize>) -> OnDeadline {
    match (armed_with, now) {
        (Some(before), Some(now)) if now < before => OnDeadline::Rearm,
        _ => OnDeadline::Close,
    }
}

/// A connection whose writes fail once the peer has accepted no byte for `timeout`: a client
/// that stops reading a response cannot hold its connection slot. The clock runs only while a
/// write, flush or shutdown is pending, and every write that makes progress disarms it. Linux
/// reports a socket writable only once about a third of its send buffer is free, so a steady but
/// slow reader may see no ready write for a whole period; there the deadline also counts a send
/// queue (`SIOCOUTQ`) that shrank since the clock was armed as progress. Elsewhere the floor is
/// about a third of the send buffer per `timeout`.
pub(crate) struct WriteStallIo<T> {
    inner: T,
    timeout: Duration,
    sleep: Option<Pin<Box<Sleep>>>,
    armed: bool,
    armed_with: Option<usize>,
    listener: &'static str,
    peer: SocketAddr,
}

impl<T> WriteStallIo<T> {
    pub(crate) fn new(
        inner: T,
        timeout: Duration,
        listener: &'static str,
        peer: SocketAddr,
    ) -> Self {
        Self {
            inner,
            timeout,
            sleep: None,
            armed: false,
            armed_with: None,
            listener,
            peer,
        }
    }

    fn arm(&mut self)
    where
        T: SendQueue,
    {
        let deadline = Instant::now() + self.timeout;
        match &mut self.sleep {
            Some(sleep) => sleep.as_mut().reset(deadline),
            None => self.sleep = Some(Box::pin(tokio::time::sleep_until(deadline))),
        }
        self.armed = true;
        self.armed_with = self.inner.unsent();
    }

    fn watch<R>(&mut self, cx: &mut Context<'_>, polled: Poll<io::Result<R>>) -> Poll<io::Result<R>>
    where
        T: SendQueue,
    {
        if polled.is_ready() {
            self.armed = false;
            return polled;
        }
        if !self.armed {
            self.arm();
        }
        loop {
            let sleep = self.sleep.as_mut().expect("armed above");
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            match on_deadline(self.armed_with, self.inner.unsent()) {
                OnDeadline::Rearm => self.arm(),
                OnDeadline::Close => break,
            }
        }
        self.armed = false;
        tracing::warn!(
            listener = self.listener,
            peer = %self.peer,
            timeout_ms = self.timeout.as_millis() as u64,
            "response write stalled; closing connection"
        );
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "response write stalled",
        )))
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for WriteStallIo<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + SendQueue + Unpin> AsyncWrite for WriteStallIo<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.watch(cx, polled)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.watch(cx, polled)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_flush(cx);
        this.watch(cx, polled)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_shutdown(cx);
        this.watch(cx, polled)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};
    use tokio::net::{TcpListener, TcpSocket};

    use super::*;

    impl SendQueue for DuplexStream {
        fn unsent(&self) -> Option<usize> {
            None
        }
    }

    fn peer() -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 1))
    }

    #[test]
    fn a_shrinking_send_queue_rearms_the_clock() {
        assert_eq!(on_deadline(Some(4096), Some(4095)), OnDeadline::Rearm);
        assert_eq!(on_deadline(Some(4096), Some(0)), OnDeadline::Rearm);
        assert_eq!(on_deadline(Some(4096), Some(4096)), OnDeadline::Close);
        assert_eq!(on_deadline(Some(4096), Some(8192)), OnDeadline::Close);
        assert_eq!(on_deadline(Some(0), Some(0)), OnDeadline::Close);
        assert_eq!(on_deadline(None, Some(0)), OnDeadline::Close);
        assert_eq!(on_deadline(Some(4096), None), OnDeadline::Close);
    }

    /// A loopback reader draining 1 KiB every 50 ms keeps a 128 KiB send buffer below the level
    /// at which Linux reports it writable for longer than the 300 ms timeout, yet is never cut
    /// off while it reads.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_steady_slow_reader_on_a_real_socket_is_served() {
        let timeout = Duration::from_millis(300);
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(64 * 1024).unwrap();
        socket.bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
        let listener: TcpListener = socket.listen(1).unwrap();
        let client = TcpSocket::new_v4().unwrap();
        client.set_recv_buffer_size(4096).unwrap();
        let mut client = client
            .connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let total = 2 << 20;
        let writer = tokio::spawn(async move {
            let mut io = WriteStallIo::new(server, timeout, "api", peer);
            io.write_all(&vec![7u8; total]).await?;
            io.shutdown().await
        });

        let mut got = 0;
        let mut buf = [0u8; 1024];
        let slow_until = std::time::Instant::now() + timeout * 5;
        while std::time::Instant::now() < slow_until {
            got += client.read(&mut buf).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!writer.is_finished(), "writer ended after {got} bytes");
        }
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).await.unwrap();
        assert_eq!(got + rest.len(), total);
        writer.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_that_stops_fails_the_write_after_the_timeout() {
        let (server, _client) = tokio::io::duplex(16);
        let mut io = WriteStallIo::new(server, Duration::from_secs(1), "api", peer());
        let started = Instant::now();
        let error = io.write_all(&[0u8; 64]).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_reader_that_keeps_reading_is_served() {
        let (server, mut client) = tokio::io::duplex(16);
        let mut io = WriteStallIo::new(server, Duration::from_secs(1), "api", peer());
        let reader = tokio::spawn(async move {
            let mut got = Vec::new();
            let mut buf = [0u8; 16];
            loop {
                tokio::time::sleep(Duration::from_millis(900)).await;
                match client.read(&mut buf).await.unwrap() {
                    0 => break got,
                    n => got.extend_from_slice(&buf[..n]),
                }
            }
        });
        io.write_all(&[7u8; 160]).await.unwrap();
        io.shutdown().await.unwrap();
        drop(io);
        assert_eq!(reader.await.unwrap(), vec![7u8; 160]);
    }

    #[tokio::test(start_paused = true)]
    async fn time_between_writes_is_not_a_stall() {
        let (server, mut client) = tokio::io::duplex(64);
        let mut io = WriteStallIo::new(server, Duration::from_secs(1), "api", peer());
        for _ in 0..3 {
            io.write_all(b"x").await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        let mut buf = [0u8; 3];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"xxx");
    }
}
