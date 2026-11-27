use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use mucket_s3::{BodyDigestSlot, BodyHasher};

/// Passes a request body through unchanged while hashing it, and publishes the digest to `slot`
/// when the stream ends. Nothing is buffered, and nothing is read until s3s pulls the body.
pub struct DigestBody<B> {
    inner: B,
    hasher: Option<BodyHasher>,
    slot: BodyDigestSlot,
}

impl<B: Body<Data = Bytes>> DigestBody<B> {
    pub fn new(inner: B, hasher: BodyHasher, slot: BodyDigestSlot) -> Self {
        let mut body = Self {
            inner,
            hasher: Some(hasher),
            slot,
        };
        body.publish_if_ended();
        body
    }

    fn publish_if_ended(&mut self) {
        if self.inner.is_end_stream()
            && let Some(hasher) = self.hasher.take()
        {
            self.slot.set(hasher.finish());
        }
    }
}

impl<B: Body<Data = Bytes> + Unpin> Body for DigestBody<B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_frame(cx);
        match &polled {
            Poll::Ready(Some(Ok(frame))) => {
                if let (Some(data), Some(hasher)) = (frame.data_ref(), this.hasher.as_mut()) {
                    hasher.update(data);
                }
                this.publish_if_ended();
            }
            Poll::Ready(None) => {
                if let Some(hasher) = this.hasher.take() {
                    this.slot.set(hasher.finish());
                }
            }
            _ => {}
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
