use std::pin::Pin;
use std::task::{Context, Poll};

use aws_sdk_s3::primitives::{ByteStream, SdkBody};
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use rand::rngs::StdRng;
use rand::{RngCore as _, SeedableRng as _};

/// Objects at least this large are streamed from a repeated block instead of held in memory.
pub const STREAM_THRESHOLD: u64 = 64 << 20;
const BLOCK: usize = 1 << 20;
/// S3 limits on multipart uploads.
pub const MAX_PARTS: u64 = 10_000;
pub const MIN_PART_SIZE: u64 = 5 << 20;

/// The body every object of one size gets, generated once per run.
#[derive(Clone)]
pub enum Payload {
    Whole(Bytes),
    Repeat { block: Bytes, len: u64 },
}

impl Payload {
    /// Seeded by the size, so separate `put` and `get` runs agree on every object's bytes.
    pub fn new(len: u64) -> Self {
        let random = |n: usize| {
            let mut buf = vec![0u8; n];
            StdRng::seed_from_u64(len).fill_bytes(&mut buf);
            Bytes::from(buf)
        };
        if len >= STREAM_THRESHOLD {
            Payload::Repeat {
                block: random(BLOCK),
                len,
            }
        } else {
            Payload::Whole(random(usize::try_from(len).expect("below threshold")))
        }
    }

    pub fn len(&self) -> u64 {
        match self {
            Payload::Whole(b) => b.len() as u64,
            Payload::Repeat { len, .. } => *len,
        }
    }

    pub fn byte_stream(&self) -> ByteStream {
        match self {
            Payload::Whole(b) => ByteStream::from(b.clone()),
            Payload::Repeat { block, len } => {
                let (block, len) = (block.clone(), *len);
                ByteStream::new(SdkBody::retryable(move || {
                    SdkBody::from_body_1_x(Repeat::new(block.clone(), len))
                }))
            }
        }
    }

    /// The `len` bytes starting at `start`, as one part of a multipart upload.
    pub fn range_stream(&self, start: u64, len: u64) -> ByteStream {
        assert!(
            start + len <= self.len(),
            "range past the end of the payload"
        );
        match self {
            Payload::Whole(b) => ByteStream::from(b.slice(start as usize..(start + len) as usize)),
            Payload::Repeat { block, .. } => {
                let block = block.clone();
                let skip = (start % block.len() as u64) as usize;
                ByteStream::new(SdkBody::retryable(move || {
                    SdkBody::from_body_1_x(Repeat::starting_at(block.clone(), skip, len))
                }))
            }
        }
    }

    pub fn crc32(&self) -> u32 {
        let mut h = crc32fast::Hasher::new();
        match self {
            Payload::Whole(b) => h.update(b),
            Payload::Repeat { block, len } => {
                let mut left = *len;
                while left > 0 {
                    let n = left.min(block.len() as u64) as usize;
                    h.update(&block[..n]);
                    left -= n as u64;
                }
            }
        }
        h.finalize()
    }
}

/// An HTTP body of `len` bytes made by repeating `block`, optionally starting `skip` bytes into it.
pub struct Repeat {
    block: Bytes,
    skip: usize,
    left: u64,
}

impl Repeat {
    pub fn new(block: Bytes, len: u64) -> Self {
        Self::starting_at(block, 0, len)
    }

    pub fn starting_at(block: Bytes, skip: usize, len: u64) -> Self {
        assert!(
            !block.is_empty() || len == 0,
            "cannot repeat an empty block"
        );
        assert!(skip < block.len().max(1), "skip past the block");
        Self {
            block,
            skip,
            left: len,
        }
    }
}

/// `(offset, length)` of each part when `len` bytes are uploaded in parts of `part_size`; the last
/// part may be shorter, and an empty object is one empty part.
pub fn parts(len: u64, part_size: u64) -> Result<Vec<(u64, u64)>, String> {
    if part_size == 0 {
        return Err("part size must be positive".to_owned());
    }
    let count = len.div_ceil(part_size).max(1);
    if count > MAX_PARTS {
        return Err(format!(
            "{len} bytes in parts of {part_size} is {count} parts, over the limit of {MAX_PARTS}"
        ));
    }
    Ok((0..count)
        .map(|i| {
            let start = i * part_size;
            (start, part_size.min(len - start))
        })
        .collect())
}

impl Body for Repeat {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if self.left == 0 {
            return Poll::Ready(None);
        }
        let skip = std::mem::take(&mut self.skip);
        let n = self.left.min((self.block.len() - skip) as u64) as usize;
        self.left -= n as u64;
        Poll::Ready(Some(Ok(Frame::data(self.block.slice(skip..skip + n)))))
    }

    fn is_end_stream(&self) -> bool {
        self.left == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain(mut body: Repeat) -> Vec<u8> {
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut out = Vec::new();
        while let Poll::Ready(Some(frame)) = Pin::new(&mut body).poll_frame(&mut cx) {
            out.extend_from_slice(frame.unwrap().data_ref().unwrap());
        }
        assert!(body.is_end_stream());
        out
    }

    #[test]
    fn repeat_yields_exactly_len_bytes() {
        let block = Bytes::from_static(b"abc");
        let body = Repeat::new(block, 7);
        assert_eq!(body.size_hint().exact(), Some(7));
        assert_eq!(drain(body), b"abcabca");
    }

    #[test]
    fn parts_cover_the_object_once() {
        let mib = 1u64 << 20;
        let p = parts(1_000_000_000, 8 * mib).unwrap();
        assert_eq!(p.len(), 120);
        assert_eq!(p[0], (0, 8 * mib));
        assert_eq!(p[119], (119 * 8 * mib, 1_000_000_000 - 119 * 8 * mib));
        assert!(p.windows(2).all(|w| w[0].0 + w[0].1 == w[1].0));
        assert_eq!(p.iter().map(|x| x.1).sum::<u64>(), 1_000_000_000);
        assert_eq!(
            parts(16 * mib, 8 * mib).unwrap(),
            [(0, 8 * mib), (8 * mib, 8 * mib)]
        );
        assert_eq!(parts(5, 8 * mib).unwrap(), [(0, 5)]);
        assert_eq!(parts(0, 8 * mib).unwrap(), [(0, 0)]);
        assert!(parts(10, 0).is_err());
        assert_eq!(parts(MAX_PARTS, 1).unwrap().len() as u64, MAX_PARTS);
        assert!(parts(MAX_PARTS + 1, 1).is_err());
    }

    #[test]
    fn repeat_can_start_inside_the_block() {
        let block = Bytes::from_static(b"abcd");
        assert_eq!(drain(Repeat::starting_at(block.clone(), 2, 7)), b"cdabcda");
        assert_eq!(drain(Repeat::starting_at(block, 3, 1)), b"d");
    }

    #[test]
    fn parts_of_a_streamed_payload_concatenate_to_the_payload() {
        let len = STREAM_THRESHOLD + 3 * BLOCK as u64 / 2;
        let p = Payload::new(len);
        let Payload::Repeat { block, .. } = &p else {
            panic!("not streamed");
        };
        let mut h = crc32fast::Hasher::new();
        for (start, n) in parts(len, 5 * BLOCK as u64 + 7).unwrap() {
            let skip = (start % BLOCK as u64) as usize;
            let bytes = drain(Repeat::starting_at(block.clone(), skip, n));
            assert_eq!(bytes.len() as u64, n);
            h.update(&bytes);
        }
        assert_eq!(h.finalize(), p.crc32());
    }

    #[test]
    fn payload_is_the_same_in_every_process() {
        assert_eq!(Payload::new(4096).crc32(), Payload::new(4096).crc32());
        assert_ne!(Payload::new(4096).crc32(), Payload::new(4097).crc32());
    }

    #[test]
    fn small_payload_is_held_whole() {
        let p = Payload::new(4096);
        assert!(matches!(&p, Payload::Whole(b) if b.len() == 4096));
        assert_eq!(p.len(), 4096);
        let Payload::Whole(b) = &p else { panic!() };
        assert_eq!(p.crc32(), crc32fast::hash(b));
    }

    #[test]
    fn large_payload_streams_and_checksums_like_the_bytes_it_sends() {
        let len = STREAM_THRESHOLD + 12_345;
        let p = Payload::new(len);
        let Payload::Repeat { block, .. } = &p else {
            panic!("not streamed");
        };
        assert_eq!(block.len(), BLOCK);
        let sent = drain(Repeat::new(block.clone(), len));
        assert_eq!(sent.len() as u64, len);
        assert_eq!(p.crc32(), crc32fast::hash(&sent));
    }
}
