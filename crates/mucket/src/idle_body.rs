//! Request-body idle timeout. Invariant: a handler that sees this body fail must not commit
//! anything; the error is always propagated, never treated as the end of the body.

use std::error::Error as StdError;
use std::future::Future as _;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use mucket_s3::BodyDeadline;
use tokio::time::{Instant, Sleep};

pub(crate) const BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Set once an `IdleTimeoutBody` gave up waiting for its client.
#[derive(Clone, Debug, Default)]
pub(crate) struct IdleFlag(Arc<AtomicBool>);

impl IdleFlag {
    pub(crate) fn timed_out(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    fn set(&self) {
        self.0.store(true, Ordering::Release);
    }
}

#[derive(Debug, thiserror::Error)]
#[error("request body idle for {0:?}")]
struct BodyIdle(Duration);

type BoxError = Box<dyn StdError + Send + Sync>;

#[derive(Debug, thiserror::Error)]
#[error("request body not received by its deadline")]
struct BodyLate;

/// A request body that fails once its client has delivered nothing for `timeout` while the
/// consumer was waiting. The clock is armed at the first `Pending` of the inner body after a
/// delivered frame (or after creation) and disarmed by every frame, so time the consumer spends
/// not polling never counts.
pub(crate) struct IdleTimeoutBody<B> {
    inner: B,
    timeout: Duration,
    sleep: Option<Pin<Box<Sleep>>>,
    armed: bool,
    flag: IdleFlag,
    done: bool,
    deadline: Option<BodyDeadline>,
    deadline_sleep: Option<Pin<Box<Sleep>>>,
}

impl<B> IdleTimeoutBody<B> {
    pub(crate) fn new(inner: B, timeout: Duration, flag: IdleFlag) -> Self {
        Self {
            inner,
            timeout,
            sleep: None,
            armed: false,
            flag,
            done: false,
            deadline: None,
            deadline_sleep: None,
        }
    }

    /// Also fails once `deadline`, when armed, has passed, however steadily the body arrives.
    pub(crate) fn with_deadline(mut self, deadline: BodyDeadline) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Whether the armed deadline has passed; registers a wake-up for it otherwise.
    fn late(&mut self, cx: &mut Context<'_>) -> bool {
        let Some(at) = self.deadline.as_ref().and_then(BodyDeadline::deadline) else {
            return false;
        };
        let sleep = self
            .deadline_sleep
            .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(at)));
        sleep.as_mut().poll(cx).is_ready()
    }

    fn fail(&mut self, error: BoxError) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        self.done = true;
        self.flag.set();
        Poll::Ready(Some(Err(error)))
    }

    fn arm(&mut self) {
        if self.armed {
            return;
        }
        let deadline = Instant::now() + self.timeout;
        match &mut self.sleep {
            Some(sleep) => sleep.as_mut().reset(deadline),
            None => self.sleep = Some(Box::pin(tokio::time::sleep_until(deadline))),
        }
        self.armed = true;
    }
}

impl<B> Body for IdleTimeoutBody<B>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    type Data = Bytes;
    type Error = Box<dyn StdError + Send + Sync>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if this.late(cx) {
            return this.fail(Box::new(BodyLate));
        }
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(polled) => {
                this.armed = false;
                Poll::Ready(polled.map(|frame| frame.map_err(Into::into)))
            }
            Poll::Pending => {
                this.arm();
                let sleep = this.sleep.as_mut().expect("armed above");
                if sleep.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                let timeout = this.timeout;
                this.fail(Box::new(BodyIdle(timeout)))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::convert::Infallible;

    use http_body_util::BodyExt as _;

    use super::*;

    /// Frames that become ready at the given offsets from creation; pending forever after the
    /// last one unless `ends`.
    struct Scripted {
        frames: VecDeque<(Duration, Bytes)>,
        start: Instant,
        sleep: Pin<Box<Sleep>>,
        ends: bool,
    }

    impl Scripted {
        fn new(frames: &[(u64, &'static [u8])], ends: bool) -> Self {
            let start = Instant::now();
            Scripted {
                frames: frames
                    .iter()
                    .map(|(ms, data)| (Duration::from_millis(*ms), Bytes::from_static(data)))
                    .collect(),
                start,
                sleep: Box::pin(tokio::time::sleep_until(start)),
                ends,
            }
        }
    }

    impl Body for Scripted {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            let Some((at, _)) = self.frames.front() else {
                return if self.ends {
                    Poll::Ready(None)
                } else {
                    Poll::Pending
                };
            };
            let ready_at = self.start + *at;
            if Instant::now() < ready_at {
                self.sleep.as_mut().reset(ready_at);
                let _ = self.sleep.as_mut().poll(cx);
                return Poll::Pending;
            }
            let (_, data) = self.frames.pop_front().unwrap();
            Poll::Ready(Some(Ok(Frame::data(data))))
        }

        fn is_end_stream(&self) -> bool {
            self.ends && self.frames.is_empty()
        }

        fn size_hint(&self) -> SizeHint {
            SizeHint::with_exact(self.frames.iter().map(|(_, d)| d.len() as u64).sum())
        }
    }

    impl Unpin for Scripted {}

    async fn next(
        body: &mut IdleTimeoutBody<Scripted>,
    ) -> Option<Result<Bytes, Box<dyn StdError + Send + Sync>>> {
        body.frame()
            .await
            .map(|frame| frame.map(|f| f.into_data().unwrap()))
    }

    #[tokio::test(start_paused = true)]
    async fn frames_pass_through_unchanged() {
        let inner = Scripted::new(&[(0, b"a"), (0, b"bc"), (0, b"def")], true);
        let flag = IdleFlag::default();
        let mut body = IdleTimeoutBody::new(inner, Duration::from_secs(1), flag.clone());
        assert_eq!(body.size_hint().exact(), Some(6));
        assert!(!body.is_end_stream());
        for expected in [&b"a"[..], b"bc", b"def"] {
            assert_eq!(next(&mut body).await.unwrap().unwrap(), expected);
        }
        assert!(body.is_end_stream());
        assert_eq!(body.size_hint().exact(), Some(0));
        assert!(next(&mut body).await.is_none());
        assert!(!flag.timed_out());
    }

    #[tokio::test(start_paused = true)]
    async fn pending_longer_than_the_timeout_errors_once_and_sets_the_flag() {
        let inner = Scripted::new(&[(0, b"x")], false);
        let flag = IdleFlag::default();
        let mut body = IdleTimeoutBody::new(inner, Duration::from_secs(1), flag.clone());
        assert_eq!(next(&mut body).await.unwrap().unwrap(), &b"x"[..]);
        let started = Instant::now();
        let error = next(&mut body).await.unwrap().unwrap_err();
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert!(error.to_string().contains("idle"), "{error}");
        assert!(flag.timed_out());
        assert!(next(&mut body).await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_frame_before_the_deadline_rearms_the_clock() {
        let frames: Vec<(u64, &'static [u8])> = (1..=10).map(|i| (i * 900, &b"f"[..])).collect();
        let inner = Scripted::new(&frames, true);
        let flag = IdleFlag::default();
        let mut body = IdleTimeoutBody::new(inner, Duration::from_secs(1), flag.clone());
        let mut delivered = 0;
        while let Some(frame) = next(&mut body).await {
            frame.unwrap();
            delivered += 1;
        }
        assert_eq!(delivered, 10);
        assert!(!flag.timed_out());
    }

    #[tokio::test(start_paused = true)]
    async fn busy_consumer_is_not_a_timeout() {
        let inner = Scripted::new(&[(0, b"a"), (0, b"b"), (0, b"c"), (0, b"d")], true);
        let flag = IdleFlag::default();
        let mut body = IdleTimeoutBody::new(inner, Duration::from_secs(1), flag.clone());
        let mut delivered = 0;
        while let Some(frame) = next(&mut body).await {
            frame.unwrap();
            delivered += 1;
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        assert_eq!(delivered, 4);
        assert!(!flag.timed_out());
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_frame_is_under_the_clock_too() {
        let inner = Scripted::new(&[], false);
        let flag = IdleFlag::default();
        let mut body = IdleTimeoutBody::new(inner, Duration::from_secs(1), flag.clone());
        let started = Instant::now();
        assert!(next(&mut body).await.unwrap().is_err());
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert!(flag.timed_out());
    }

    #[tokio::test(start_paused = true)]
    async fn an_armed_deadline_cuts_a_moving_body() {
        let frames: Vec<(u64, &'static [u8])> = (1..=10).map(|i| (i * 300, &b"f"[..])).collect();
        let deadline = BodyDeadline::new(Duration::from_secs(1));
        let flag = IdleFlag::default();
        let mut body = IdleTimeoutBody::new(
            Scripted::new(&frames, true),
            Duration::from_secs(5),
            flag.clone(),
        )
        .with_deadline(deadline.clone());
        assert_eq!(next(&mut body).await.unwrap().unwrap(), &b"f"[..]);
        deadline.arm_for_tests();
        let started = Instant::now();
        let mut delivered = 0;
        let error = loop {
            match next(&mut body).await.unwrap() {
                Ok(_) => delivered += 1,
                Err(error) => break error,
            }
        };
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert_eq!(delivered, 3);
        assert!(error.to_string().contains("deadline"), "{error}");
        assert!(flag.timed_out());
        assert!(next(&mut body).await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn an_unarmed_deadline_changes_nothing() {
        let frames: Vec<(u64, &'static [u8])> = (1..=10).map(|i| (i * 900, &b"f"[..])).collect();
        let flag = IdleFlag::default();
        let mut body = IdleTimeoutBody::new(
            Scripted::new(&frames, true),
            Duration::from_secs(1),
            flag.clone(),
        )
        .with_deadline(BodyDeadline::new(Duration::from_millis(1)));
        let mut delivered = 0;
        while let Some(frame) = next(&mut body).await {
            frame.unwrap();
            delivered += 1;
        }
        assert_eq!(delivered, 10);
        assert!(!flag.timed_out());
    }
}
