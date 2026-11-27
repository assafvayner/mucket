use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const MAX_STATUS_LINE: usize = 1024;

#[derive(Debug, thiserror::Error)]
pub enum HealthcheckError {
    #[error("connecting to {addr}: {source}")]
    Connect { addr: SocketAddr, source: io::Error },
    #[error("talking to {addr}: {source}")]
    Io { addr: SocketAddr, source: io::Error },
    #[error("{addr} answered {status_line:?}")]
    Unhealthy {
        addr: SocketAddr,
        status_line: String,
    },
    #[error("no answer from {addr} within {timeout:?}")]
    Timeout { addr: SocketAddr, timeout: Duration },
}

/// The address to probe for a server bound to `api_addr`: an unspecified bind address becomes loopback.
pub fn probe_addr(api_addr: SocketAddr) -> SocketAddr {
    let ip = match api_addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    SocketAddr::new(ip, api_addr.port())
}

/// Sends `GET /-/health` to `addr` and succeeds only on a `200` answer within `timeout`.
pub async fn healthcheck(addr: SocketAddr, timeout: Duration) -> Result<(), HealthcheckError> {
    tokio::time::timeout(timeout, probe(addr))
        .await
        .map_err(|_| HealthcheckError::Timeout { addr, timeout })?
}

async fn probe(addr: SocketAddr) -> Result<(), HealthcheckError> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|source| HealthcheckError::Connect { addr, source })?;
    let request = format!("GET /-/health HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    let io_error = |source| HealthcheckError::Io { addr, source };
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(io_error)?;

    let mut response = Vec::new();
    let mut chunk = [0u8; 256];
    let line_end = loop {
        if let Some(end) = response.windows(2).position(|w| w == b"\r\n") {
            break end;
        }
        if response.len() >= MAX_STATUS_LINE {
            break response.len();
        }
        let n = stream.read(&mut chunk).await.map_err(io_error)?;
        if n == 0 {
            break response.len();
        }
        response.extend_from_slice(&chunk[..n]);
    };
    let status_line = String::from_utf8_lossy(&response[..line_end]).into_owned();
    if is_ok_status(&status_line) {
        Ok(())
    } else {
        Err(HealthcheckError::Unhealthy { addr, status_line })
    }
}

fn is_ok_status(status_line: &str) -> bool {
    let mut parts = status_line.split(' ');
    parts.next().is_some_and(|v| v.starts_with("HTTP/1.")) && parts.next() == Some("200")
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn unspecified_bind_addresses_map_to_loopback() {
        let cases = [
            ("0.0.0.0:9000", "127.0.0.1:9000"),
            ("[::]:9000", "[::1]:9000"),
            ("127.0.0.1:9100", "127.0.0.1:9100"),
            ("192.0.2.7:9000", "192.0.2.7:9000"),
        ];
        for (bind, probe) in cases {
            assert_eq!(
                probe_addr(bind.parse().unwrap()),
                probe.parse::<SocketAddr>().unwrap()
            );
        }
    }

    #[test]
    fn only_a_200_status_line_is_healthy() {
        assert!(is_ok_status("HTTP/1.1 200 OK"));
        assert!(is_ok_status("HTTP/1.0 200"));
        assert!(!is_ok_status("HTTP/1.1 503 Service Unavailable"));
        assert!(!is_ok_status("HTTP/1.1 2000 Odd"));
        assert!(!is_ok_status("SSH-2.0-OpenSSH"));
        assert!(!is_ok_status(""));
    }

    async fn answering(response: &'static [u8]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let _ = stream.write_all(response).await;
        });
        addr
    }

    #[tokio::test]
    async fn non_200_answer_is_unhealthy() {
        let addr =
            answering(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n").await;
        let err = healthcheck(addr, Duration::from_secs(3)).await.unwrap_err();
        assert!(
            matches!(&err, HealthcheckError::Unhealthy { status_line, .. } if status_line.contains("503")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn silent_server_times_out() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let err = healthcheck(addr, Duration::from_millis(200))
            .await
            .unwrap_err();
        assert!(matches!(err, HealthcheckError::Timeout { .. }), "{err:?}");
        drop(listener);
    }

    #[tokio::test]
    async fn ok_answer_is_healthy() {
        let addr = answering(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok").await;
        healthcheck(addr, Duration::from_secs(3)).await.unwrap();
    }
}
