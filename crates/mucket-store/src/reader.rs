use std::collections::{HashMap, HashSet};
use std::io::{self, SeekFrom};
use std::ops::Range;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use futures_util::{Stream, stream};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

use crate::blob::{blob_path, remove_if_exists};

/// One part of a multipart object's manifest.
#[derive(Clone, Debug)]
pub(crate) struct ManifestPart {
    pub part_number: u32,
    pub offset: u64,
    pub size: u64,
    pub blob_id: String,
    pub checksum: Option<String>,
}

struct PinEntry {
    readers: usize,
    bucket_uuid: String,
    blob_ids: Vec<String>,
    release_on_last_drop: bool,
}

/// Versions (by `seq`) whose part blobs are being read. A delete or overwrite of a pinned version
/// leaves its blobs to the last reader; GC skips every blob listed here.
pub(crate) struct ReadPins {
    data_dir: PathBuf,
    pins: Mutex<HashMap<i64, PinEntry>>,
}

impl ReadPins {
    pub(crate) fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            pins: Mutex::new(HashMap::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<i64, PinEntry>> {
        self.pins.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn pin(
        self: &Arc<Self>,
        seq: i64,
        bucket_uuid: &str,
        blob_ids: impl FnOnce() -> Vec<String>,
    ) -> PinGuard {
        self.lock()
            .entry(seq)
            .and_modify(|p| p.readers += 1)
            .or_insert_with(|| PinEntry {
                readers: 1,
                bucket_uuid: bucket_uuid.to_owned(),
                blob_ids: blob_ids(),
                release_on_last_drop: false,
            });
        PinGuard {
            pins: self.clone(),
            seq,
        }
    }

    /// Marks `seq` for release by its last reader; `false` if no reader holds it.
    pub(crate) fn defer_release(&self, seq: i64) -> bool {
        match self.lock().get_mut(&seq) {
            Some(pin) => {
                pin.release_on_last_drop = true;
                true
            }
            None => false,
        }
    }

    pub(crate) fn retain_unpinned<T>(&self, items: &mut Vec<T>, blob_id: impl Fn(&T) -> &str) {
        let pins = self.lock();
        if pins.is_empty() {
            return;
        }
        let pinned: HashSet<&str> = pins
            .values()
            .flat_map(|p| p.blob_ids.iter().map(String::as_str))
            .collect();
        items.retain(|item| !pinned.contains(blob_id(item)));
    }

    /// Uuids of the buckets that hold pinned blobs.
    pub(crate) fn pinned_buckets(&self) -> HashSet<String> {
        self.lock()
            .values()
            .map(|p| p.bucket_uuid.clone())
            .collect()
    }

    fn unpin(&self, seq: i64) {
        let released = {
            let mut pins = self.lock();
            let Some(pin) = pins.get_mut(&seq) else {
                return;
            };
            pin.readers -= 1;
            if pin.readers > 0 {
                return;
            }
            match pins.remove(&seq) {
                Some(pin) if pin.release_on_last_drop => pin,
                _ => return,
            }
        };
        let paths: Vec<PathBuf> = released
            .blob_ids
            .iter()
            .map(|id| blob_path(&self.data_dir, &released.bucket_uuid, id))
            .collect();
        let unlink = move || {
            for path in paths {
                if let Err(e) = remove_if_exists(&path) {
                    tracing::warn!(path = %path.display(), error = %e, "failed to unlink released blob; left for gc");
                }
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => drop(rt.spawn_blocking(unlink)),
            Err(_) => unlink(),
        }
        tracing::debug!(seq, bucket_uuid = %released.bucket_uuid, blobs = released.blob_ids.len(), "deferred blobs released");
    }
}

/// Holds a version's pin; holds only the pin table, never the store.
pub(crate) struct PinGuard {
    pins: Arc<ReadPins>,
    seq: i64,
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        self.pins.unpin(self.seq);
    }
}

/// The byte stream of an `ObjectReader`; `Sync` so that it can back an HTTP body.
pub type ObjectStream = Pin<Box<dyn Stream<Item = io::Result<Bytes>> + Send + Sync + 'static>>;

enum Source {
    Single(Option<tokio::fs::File>),
    Parts {
        data_dir: PathBuf,
        version: VersionRef,
        manifest: Vec<ManifestPart>,
        _pin: PinGuard,
    },
}

/// Identifies a multipart version in logs and locates its part files.
pub(crate) struct VersionRef {
    pub bucket_id: i64,
    pub bucket_uuid: String,
    pub key: String,
    pub seq: i64,
}

/// The bytes of one object version. A single-blob object holds its open file; a multipart
/// object holds its manifest and a pin, and opens each part file only while streaming it.
pub struct ObjectReader {
    size: u64,
    source: Source,
}

impl std::fmt::Debug for ObjectReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let parts = match &self.source {
            Source::Single(_) => None,
            Source::Parts { manifest, .. } => Some(manifest.len()),
        };
        f.debug_struct("ObjectReader")
            .field("size", &self.size)
            .field("parts", &parts)
            .finish()
    }
}

impl ObjectReader {
    pub(crate) fn single(file: tokio::fs::File, size: u64) -> Self {
        Self {
            size,
            source: Source::Single(Some(file)),
        }
    }

    pub(crate) fn parts(
        data_dir: PathBuf,
        version: VersionRef,
        manifest: Vec<ManifestPart>,
        pin: PinGuard,
    ) -> Self {
        let size = manifest.last().map_or(0, |p| p.offset + p.size);
        Self {
            size,
            source: Source::Parts {
                data_dir,
                version,
                manifest,
                _pin: pin,
            },
        }
    }

    fn part(&self, part_number: u32) -> Option<&ManifestPart> {
        match &self.source {
            Source::Single(_) => None,
            Source::Parts { manifest, .. } => {
                manifest.iter().find(|p| p.part_number == part_number)
            }
        }
    }

    /// Byte range of part `part_number`; a single-blob object is part 1.
    pub fn part_range(&self, part_number: u32) -> Option<Range<u64>> {
        match &self.source {
            Source::Single(_) => (part_number == 1).then_some(0..self.size),
            Source::Parts { .. } => self.part(part_number).map(|p| p.offset..p.offset + p.size),
        }
    }

    /// Checksum of part `part_number` in the upload's algorithm; `None` for a single-blob object
    /// and for uploads without an algorithm.
    pub fn part_checksum(&self, part_number: u32) -> Option<&str> {
        self.part(part_number).and_then(|p| p.checksum.as_deref())
    }

    /// Streams `range` (clamped to the object) in chunks of at most `chunk` bytes.
    pub fn into_stream(self, range: Range<u64>, chunk: usize) -> ObjectStream {
        let end = range.end.min(self.size);
        let state = StreamState {
            reader: self,
            next: 0,
            pos: range.start,
            end,
            current: None,
            chunk: chunk.max(1),
        };
        let stream = stream::unfold(Some(state), |state| async move {
            let mut state = state?;
            match state.next_chunk().await {
                Ok(Some(bytes)) => Some((Ok(bytes), Some(state))),
                Ok(None) => None,
                Err(e) => Some((Err(e), None)),
            }
        });
        Box::pin(stream)
    }
}

struct StreamState {
    reader: ObjectReader,
    next: usize,
    pos: u64,
    end: u64,
    current: Option<(tokio::fs::File, u64)>,
    chunk: usize,
}

impl StreamState {
    /// Opens the file holding `self.pos`, positioned there, with the bytes left to read from it.
    async fn open_at_pos(&mut self) -> io::Result<(tokio::fs::File, u64)> {
        match &mut self.reader.source {
            Source::Single(file) => {
                let mut file = file
                    .take()
                    .ok_or_else(|| io::Error::other("object file already consumed"))?;
                if self.pos > 0 {
                    file.seek(SeekFrom::Start(self.pos)).await?;
                }
                Ok((file, self.end - self.pos))
            }
            Source::Parts {
                data_dir,
                version,
                manifest,
                ..
            } => {
                while manifest
                    .get(self.next)
                    .is_some_and(|p| p.offset + p.size <= self.pos)
                {
                    self.next += 1;
                }
                let part = manifest
                    .get(self.next)
                    .ok_or_else(|| io::Error::other("read position beyond the manifest"))?;
                self.next += 1;
                let path = blob_path(data_dir, &version.bucket_uuid, &part.blob_id);
                let mut file = tokio::fs::File::open(&path).await?;
                let within = self.pos - part.offset;
                if within > 0 {
                    file.seek(SeekFrom::Start(within)).await?;
                }
                Ok((file, (part.offset + part.size).min(self.end) - self.pos))
            }
        }
    }

    async fn next_chunk(&mut self) -> io::Result<Option<Bytes>> {
        let chunk = self.read_chunk().await;
        if let Err(e) = &chunk {
            self.log_failure(e);
        }
        chunk
    }

    fn log_failure(&self, error: &io::Error) {
        match &self.reader.source {
            Source::Single(_) => {
                tracing::error!(pos = self.pos, %error, "object file read failed");
            }
            Source::Parts {
                version, manifest, ..
            } => {
                let part = self.next.checked_sub(1).and_then(|i| manifest.get(i));
                tracing::error!(
                    bucket_id = version.bucket_id,
                    bucket_uuid = %version.bucket_uuid,
                    key = %version.key,
                    seq = version.seq,
                    part_number = part.map(|p| p.part_number),
                    blob_id = part.map(|p| p.blob_id.as_str()),
                    pos = self.pos,
                    %error,
                    "part file of a multipart object cannot be read"
                );
            }
        }
    }

    async fn read_chunk(&mut self) -> io::Result<Option<Bytes>> {
        if self.pos >= self.end {
            return Ok(None);
        }
        let (mut file, remaining) = match self.current.take() {
            Some(current) => current,
            None => self.open_at_pos().await?,
        };
        let want = remaining.min(self.chunk as u64) as usize;
        let mut buf = vec![0; want];
        file.read_exact(&mut buf).await?;
        self.pos += want as u64;
        if remaining > want as u64 {
            self.current = Some((file, remaining - want as u64));
        }
        Ok(Some(Bytes::from(buf)))
    }
}
