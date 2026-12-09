use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use md5::{Digest, Md5};
use rusqlite::{Connection, ErrorCode, Transaction, params, params_from_iter};

use crate::error::StoreError;
use crate::open::Store;

pub(crate) struct PendingWrites {
    store_lock: Arc<File>,
    tmp: Mutex<HashSet<String>>,
    blobs: Mutex<HashSet<String>>,
    buckets: Mutex<HashSet<String>>,
}

#[derive(Clone, Copy)]
enum WriteKind {
    Temp,
    Blob,
    Bucket,
}

impl PendingWrites {
    pub(crate) fn new(store_lock: Arc<File>) -> Self {
        Self {
            store_lock,
            tmp: Mutex::default(),
            blobs: Mutex::default(),
            buckets: Mutex::default(),
        }
    }

    fn entries(&self, kind: WriteKind) -> MutexGuard<'_, HashSet<String>> {
        let entries = match kind {
            WriteKind::Temp => &self.tmp,
            WriteKind::Blob => &self.blobs,
            WriteKind::Bucket => &self.buckets,
        };
        entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn lease(self: &Arc<Self>, kind: WriteKind, id: &str) -> Result<WriteLease, StoreError> {
        if !self.entries(kind).insert(id.to_owned()) {
            return Err(io::Error::new(ErrorKind::AlreadyExists, "write already pending").into());
        }
        Ok(WriteLease {
            pending: self.clone(),
            kind,
            id: id.to_owned(),
            preserved: false,
        })
    }

    pub(crate) fn bucket(self: &Arc<Self>, uuid: &str) -> Result<WriteLease, StoreError> {
        self.lease(WriteKind::Bucket, uuid)
    }
}

pub(crate) struct WriteLease {
    pending: Arc<PendingWrites>,
    kind: WriteKind,
    id: String,
    preserved: bool,
}

impl WriteLease {
    pub(crate) fn commit(mut self, tx: Transaction<'_>) -> rusqlite::Result<()> {
        // Unlike definite rejections, an indeterminate COMMIT can become visible on recovery.
        // Do not let GC delete its files from under the next open.
        self.preserved = true;
        let result = tx.commit();
        self.preserved = result.as_ref().is_err_and(|error| {
            !matches!(
                error.sqlite_error_code(),
                Some(ErrorCode::ConstraintViolation | ErrorCode::DatabaseBusy)
            )
        });
        result
    }
}

impl Drop for WriteLease {
    fn drop(&mut self) {
        if !self.preserved {
            self.pending.entries(self.kind).remove(&self.id);
        }
    }
}

struct TmpFile {
    path: PathBuf,
    armed: bool,
    _lease: WriteLease,
}

const REFERENCE_QUERY_BATCH: usize = 500;

impl Drop for TmpFile {
    fn drop(&mut self) {
        if self.armed
            && let Err(e) = remove_if_exists(&self.path)
        {
            tracing::warn!(path = %self.path.display(), error = %e, "failed to remove tmp blob");
        }
    }
}

pub struct BlobWriter {
    file: Option<WriteFile>,
    id: String,
    md5: Md5,
    size: u64,
    fsync: bool,
}

impl BlobWriter {
    fn take_file(&mut self) -> Result<WriteFile, StoreError> {
        self.file
            .take()
            .ok_or_else(|| io::Error::other("blob writer failed or was cancelled").into())
    }

    /// Writes a chunk. If cancelled after starting, discard this writer and start a new one.
    pub async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        let mut file = self.take_file()?;
        for chunk in chunk.chunks(2 * 1024 * 1024) {
            file.buf.extend_from_slice(chunk);
            file = tokio::task::spawn_blocking(move || file.write())
                .await
                .map_err(io::Error::other)??;
            self.md5.update(chunk);
            self.size += chunk.len() as u64;
        }
        self.file = Some(file);
        Ok(())
    }

    pub async fn finish(mut self) -> Result<PendingBlob, StoreError> {
        let file = self.take_file()?;
        let tmp = if self.fsync {
            tokio::task::spawn_blocking(move || file.finish(true))
                .await
                .map_err(io::Error::other)??
        } else {
            file.finish(false)?
        };
        Ok(PendingBlob {
            size: self.size,
            md5: self.md5.finalize().into(),
            id: self.id,
            tmp,
        })
    }
}

// Field order keeps the temp lease alive through close, including detached writes and fsync.
struct WriteFile {
    file: File,
    tmp: TmpFile,
    buf: Vec<u8>,
}

impl WriteFile {
    fn write(mut self) -> io::Result<Self> {
        self.file.write_all(&self.buf)?;
        self.buf.clear();
        Ok(self)
    }

    fn finish(self, fsync: bool) -> io::Result<TmpFile> {
        if fsync {
            self.file.sync_all()?;
        }
        drop(self.file);
        Ok(self.tmp)
    }
}

pub struct PendingBlob {
    pub size: u64,
    pub md5: [u8; 16],
    id: String,
    tmp: TmpFile,
}

impl PendingBlob {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    /// Where the blob waits until it is installed; for tests that age it.
    #[doc(hidden)]
    pub fn tmp_path(&self) -> &Path {
        &self.tmp.path
    }

    /// Moves the tmp file into its (pre-created) prefix dir and makes the rename durable.
    pub(crate) async fn install(
        self,
        store: &Store,
        bucket_uuid: &str,
    ) -> Result<WriteLease, StoreError> {
        let bucket_dir = store.inner.data_dir.join("blobs").join(bucket_uuid);
        let dest = blob_path(&store.inner.data_dir, bucket_uuid, &self.id);
        let fsync = store.inner.opts.fsync;
        let lease = store.inner.pending.lease(WriteKind::Blob, &self.id)?;
        store
            .blocking(move || {
                self.install_file(&bucket_dir, &dest, fsync)?;
                Ok(lease)
            })
            .await
    }

    fn install_file(
        mut self,
        bucket_dir: &Path,
        dest: &Path,
        fsync: bool,
    ) -> Result<(), StoreError> {
        let parent = dest
            .parent()
            .ok_or_else(|| io::Error::other("blob path has no parent"))?;
        File::options()
            .write(true)
            .open(&self.tmp.path)?
            .set_modified(SystemTime::now())?;
        match fs::rename(&self.tmp.path, dest) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::NotFound && !bucket_dir.exists() => {
                return Err(StoreError::NoSuchBucket);
            }
            Err(e) => return Err(e.into()),
        }
        self.tmp.armed = false;
        if fsync && let Err(e) = sync_dir(parent) {
            remove_if_exists(dest)?;
            return Err(e.into());
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct GcReport {
    pub tmp_removed: u64,
    pub blobs_removed: u64,
}

pub(crate) fn blob_path(data_dir: &Path, bucket_uuid: &str, blob_id: &str) -> PathBuf {
    data_dir
        .join("blobs")
        .join(bucket_uuid)
        .join(&blob_id[..2])
        .join(blob_id)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

pub(crate) fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

impl Store {
    pub(crate) async fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let lock = self.inner.pending.store_lock.clone();
        tokio::task::spawn_blocking(move || {
            let _lock = lock;
            f()
        })
        .await
        .map_err(io::Error::other)?
    }
}

fn older_than(meta: &fs::Metadata, grace: Duration) -> bool {
    meta.modified()
        .map(|m| SystemTime::now().duration_since(m).unwrap_or_default() >= grace)
        .unwrap_or(false)
}

fn read_dir_if_exists(dir: &Path) -> io::Result<Vec<fs::DirEntry>> {
    match fs::read_dir(dir) {
        Ok(rd) => rd.collect(),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

fn sweep_tmp(tmp: &Path, grace: Duration, pending: &PendingWrites) -> io::Result<u64> {
    let mut removed = 0;
    for entry in read_dir_if_exists(tmp)? {
        if let Some(id) = entry.file_name().to_str()
            && pending.entries(WriteKind::Temp).contains(id)
        {
            continue;
        }
        let meta = match entry.metadata() {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if !older_than(&meta, grace) {
            continue;
        }
        let res = if meta.is_dir() {
            fs::remove_dir_all(entry.path())
        } else {
            fs::remove_file(entry.path())
        };
        match res {
            Ok(()) => removed += 1,
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => {
                tracing::warn!(path = %entry.path().display(), error = %e, "gc: failed to remove tmp entry");
            }
        }
    }
    Ok(removed)
}

fn old_bucket_dirs(
    blobs: &Path,
    grace: Duration,
    pending: &PendingWrites,
) -> io::Result<Vec<(String, PathBuf)>> {
    let mut out = Vec::new();
    for entry in read_dir_if_exists(blobs)? {
        let name = entry.file_name();
        let Some(uuid) = name.to_str() else {
            continue;
        };
        if pending.entries(WriteKind::Bucket).contains(uuid) {
            continue;
        }
        let meta = match entry.metadata() {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if !meta.is_dir() || !older_than(&meta, grace) {
            continue;
        }
        out.push((uuid.to_owned(), entry.path()));
    }
    Ok(out)
}

struct Candidate {
    id: String,
    path: PathBuf,
}

fn subdirs(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in read_dir_if_exists(dir)? {
        match entry.file_type() {
            Ok(ty) if ty.is_dir() => out.push(entry.path()),
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(out)
}

fn old_blobs_in(
    prefix: &Path,
    grace: Duration,
    pending: &PendingWrites,
) -> io::Result<Vec<Candidate>> {
    let mut out = Vec::new();
    for blob in read_dir_if_exists(prefix)? {
        let meta = match blob.metadata() {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if !meta.is_file() || !older_than(&meta, grace) {
            continue;
        }
        let Some(id) = blob.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if pending.entries(WriteKind::Blob).contains(&id) {
            continue;
        }
        out.push(Candidate {
            id,
            path: blob.path(),
        });
    }
    Ok(out)
}

/// Returns the subset of `candidates` that the database still references.
///
/// GC deletes every blob file whose id this does not return, so every table
/// that owns blobs must be consulted here.
pub(crate) fn referenced_blob_ids(
    conn: &Connection,
    candidates: &[String],
) -> Result<HashSet<String>, StoreError> {
    let mut referenced = HashSet::new();
    for chunk in candidates.chunks(REFERENCE_QUERY_BATCH) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let mut stmt = conn.prepare(&format!(
            "SELECT blob_id FROM versions WHERE blob_id IN ({placeholders}) \
             UNION ALL SELECT blob_id FROM parts WHERE blob_id IN ({placeholders}) \
             UNION ALL SELECT blob_id FROM version_parts WHERE blob_id IN ({placeholders})"
        ))?;
        let args = chunk.iter().chain(chunk).chain(chunk);
        for id in stmt.query_map(params_from_iter(args), |r| r.get::<_, String>(0))? {
            referenced.insert(id?);
        }
    }
    Ok(referenced)
}

fn remove_orphan_bucket_dirs(
    bucket_dirs: &[(String, PathBuf)],
    live: &HashSet<String>,
    pinned: &HashSet<String>,
) {
    for (uuid, path) in bucket_dirs.iter().filter(|(u, _)| !live.contains(u)) {
        if pinned.contains(uuid) {
            tracing::info!(bucket_uuid = %uuid, "gc: orphan bucket dir still read; left for a later run");
            continue;
        }
        match fs::remove_dir_all(path) {
            Ok(()) => tracing::info!(bucket_uuid = %uuid, "gc: removed orphan bucket dir"),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "gc: failed to remove orphan bucket dir");
            }
        }
    }
}

fn remove_blobs(candidates: &[Candidate]) -> u64 {
    let mut removed = 0;
    for c in candidates {
        match fs::remove_file(&c.path) {
            Ok(()) => removed += 1,
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => {
                tracing::warn!(path = %c.path.display(), error = %e, "gc: failed to remove blob");
            }
        }
    }
    removed
}

impl Store {
    pub async fn begin_blob(&self) -> Result<BlobWriter, StoreError> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let path = self.inner.data_dir.join("tmp").join(&id);
        let lease = self.inner.pending.lease(WriteKind::Temp, &id)?;
        let file = self
            .blocking(move || {
                let file = File::options().write(true).create_new(true).open(&path)?;
                Ok(WriteFile {
                    file,
                    tmp: TmpFile {
                        path,
                        armed: true,
                        _lease: lease,
                    },
                    buf: Vec::new(),
                })
            })
            .await?;
        Ok(BlobWriter {
            file: Some(file),
            id,
            md5: Md5::new(),
            size: 0,
            fsync: self.inner.opts.fsync,
        })
    }

    /// Removes a blob that is no longer referenced; failures are left for `gc`.
    pub(crate) async fn unlink_blob(&self, bucket_uuid: &str, blob_id: &str) {
        let path = blob_path(&self.inner.data_dir, bucket_uuid, blob_id);
        let res = self
            .blocking(move || remove_if_exists(&path).map_err(StoreError::from))
            .await;
        if let Err(e) = res {
            tracing::warn!(bucket_uuid, blob_id, error = %e, "failed to unlink blob; left for gc");
        }
    }

    pub async fn gc(&self) -> Result<GcReport, StoreError> {
        let data_dir = self.inner.data_dir.clone();
        let grace = self.inner.opts.gc_grace;
        let blobs = data_dir.join("blobs");
        let (tmp_removed, bucket_dirs) = self
            .blocking({
                let blobs = blobs.clone();
                let pending = self.inner.pending.clone();
                move || {
                    let tmp_removed = sweep_tmp(&data_dir.join("tmp"), grace, &pending)?;
                    Ok((tmp_removed, old_bucket_dirs(&blobs, grace, &pending)?))
                }
            })
            .await?;

        // Creation leases precede mkdir and last through commit. A candidate with no lease
        // cannot be published after this query; inspect reader pins only after it finishes.
        let live: HashSet<String> = self
            .inner
            .db
            .read(|conn| {
                let mut stmt = conn.prepare("SELECT uuid FROM buckets")?;
                let live = stmt
                    .query_map(params![], |r| r.get(0))?
                    .collect::<Result<_, _>>()?;
                Ok(live)
            })
            .await?;
        let pinned = self.inner.pins.pinned_buckets();
        let pending = self.inner.pending.clone();
        let buckets = self
            .blocking(move || {
                remove_orphan_bucket_dirs(&bucket_dirs, &live, &pinned);
                let mut buckets = subdirs(&blobs)?;
                let creating = pending.entries(WriteKind::Bucket);
                buckets.retain(|path| {
                    !path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|uuid| creating.contains(uuid))
                });
                Ok(buckets)
            })
            .await?;

        let mut blobs_removed = 0;
        for bucket in buckets {
            for prefix in self.blocking(move || Ok(subdirs(&bucket)?)).await? {
                blobs_removed += self.gc_prefix_dir(prefix, grace).await?;
            }
        }

        let report = GcReport {
            tmp_removed,
            blobs_removed,
        };
        tracing::info!(
            tmp_removed = report.tmp_removed,
            blobs_removed = report.blobs_removed,
            "gc finished"
        );
        Ok(report)
    }

    /// List candidates and exclude pending installs before querying references. A lease starts
    /// before rename and lasts through COMMIT, so a listed, unleased file is either committed
    /// before the query or will never be published. Read pins must be checked after the query:
    /// a reader pins before re-checking that its version still exists.
    async fn gc_prefix_dir(&self, dir: PathBuf, grace: Duration) -> Result<u64, StoreError> {
        let pending = self.inner.pending.clone();
        let candidates = self
            .blocking(move || Ok(old_blobs_in(&dir, grace, &pending)?))
            .await?;
        if candidates.is_empty() {
            return Ok(0);
        }
        let ids: Vec<String> = candidates.iter().map(|c| c.id.clone()).collect();
        let referenced = self
            .inner
            .db
            .read(move |conn| referenced_blob_ids(conn, &ids))
            .await?;
        let mut unreferenced: Vec<Candidate> = candidates
            .into_iter()
            .filter(|c| !referenced.contains(&c.id))
            .collect();
        if unreferenced.is_empty() {
            return Ok(0);
        }
        self.inner
            .pins
            .retain_unpinned(&mut unreferenced, |c| c.id.as_str());
        if unreferenced.is_empty() {
            return Ok(0);
        }
        self.blocking(move || Ok(remove_blobs(&unreferenced))).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::open::StoreOptions;
    use crate::schema::SCHEMA;

    #[tokio::test]
    async fn gc_keeps_active_temp_and_pending_blobs() {
        let d = tempfile::tempdir().unwrap();
        let grace = Duration::from_secs(3600);
        let store = Store::open(
            d.path(),
            StoreOptions {
                gc_grace: grace,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        let mut writer = store.begin_blob().await.unwrap();
        let file = writer.file.as_ref().unwrap();
        let tmp_path = file.tmp.path.clone();
        let stray = d.path().join("tmp/stray");
        fs::write(&stray, b"stray").unwrap();
        for path in [&tmp_path, &stray] {
            File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(SystemTime::now() - 2 * grace)
                .unwrap();
        }
        assert_eq!(store.gc().await.unwrap().tmp_removed, 1);
        assert!(!stray.exists());
        assert!(tmp_path.exists());
        writer.write(b"body").await.unwrap();
        let pending = writer.finish().await.unwrap();
        File::options()
            .write(true)
            .open(&tmp_path)
            .unwrap()
            .set_modified(SystemTime::now() - 2 * grace)
            .unwrap();
        assert_eq!(store.gc().await.unwrap().tmp_removed, 0);
        assert_eq!(fs::read(pending.tmp_path()).unwrap(), b"body");
    }

    #[tokio::test]
    async fn writer_and_pending_blob_keep_store_locked() {
        let d = tempfile::tempdir().unwrap();
        let store = Store::open(d.path(), StoreOptions::default()).unwrap();
        let mut writer = store.begin_blob().await.unwrap();
        drop(store);
        assert!(matches!(
            Store::open(d.path(), StoreOptions::default()),
            Err(StoreError::Locked)
        ));
        writer.write(b"body").await.unwrap();
        let pending = writer.finish().await.unwrap();
        assert!(matches!(
            Store::open(d.path(), StoreOptions::default()),
            Err(StoreError::Locked)
        ));
        assert_eq!(fs::read(pending.tmp_path()).unwrap(), b"body");
        drop(pending);
        Store::open(d.path(), StoreOptions::default()).unwrap();
    }

    #[test]
    fn detached_temp_write_keeps_store_locked() {
        let d = tempfile::tempdir().unwrap();
        let store = Store::open(d.path(), StoreOptions::default()).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut writer = store.begin_blob().await.unwrap();
            let file = writer.file.as_ref().unwrap();
            let tmp = file.tmp.path.clone();
            let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = resume_rx.recv();
            });
            {
                let mut write = std::pin::pin!(writer.write(b"body"));
                std::future::poll_fn(|cx| {
                    assert!(std::future::Future::poll(write.as_mut(), cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
            }
            drop(writer);
            drop(store);
            assert!(matches!(
                Store::open(d.path(), StoreOptions::default()),
                Err(StoreError::Locked)
            ));
            assert!(tmp.exists());
            drop(resume_tx);
            blocker.await.unwrap();
        });
        drop(runtime);
        assert_eq!(fs::read_dir(d.path().join("tmp")).unwrap().count(), 0);
        Store::open(d.path(), StoreOptions::default()).unwrap();
    }

    #[test]
    fn cancelled_blob_write_cannot_retry_or_finish() {
        let d = tempfile::tempdir().unwrap();
        let store = Store::open(d.path(), StoreOptions::default()).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            for retry in [false, true] {
                let mut writer = store.begin_blob().await.unwrap();
                let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
                let blocker = tokio::task::spawn_blocking(move || {
                    let _ = resume_rx.recv();
                });
                {
                    let mut write = std::pin::pin!(writer.write(b"body"));
                    std::future::poll_fn(|cx| {
                        assert!(std::future::Future::poll(write.as_mut(), cx).is_pending());
                        std::task::Poll::Ready(())
                    })
                    .await;
                }
                drop(resume_tx);
                blocker.await.unwrap();
                if retry {
                    assert!(writer.write(b"body").await.is_err());
                }
                assert!(writer.finish().await.is_err());
            }
        });
        drop(runtime);
        assert_eq!(fs::read_dir(d.path().join("tmp")).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn gc_keeps_prepared_bucket_until_creation_lease_drops() {
        let d = tempfile::tempdir().unwrap();
        let store = Store::open(
            d.path(),
            StoreOptions {
                gc_grace: Duration::ZERO,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        let lease = store.inner.pending.bucket("pending").unwrap();
        let pending = d.path().join("blobs/pending");
        let abandoned = d.path().join("blobs/abandoned");
        fs::create_dir_all(pending.join("ab")).unwrap();
        fs::create_dir_all(abandoned.join("ab")).unwrap();
        store.gc().await.unwrap();
        assert!(pending.join("ab").is_dir());
        assert!(!abandoned.exists());
        drop(lease);
        store.gc().await.unwrap();
        assert!(!pending.exists());
    }

    #[tokio::test]
    async fn gc_keeps_blob_while_put_waits_to_publish() {
        let d = tempfile::tempdir().unwrap();
        let store = Store::open(
            d.path(),
            StoreOptions {
                gc_grace: Duration::ZERO,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        let bucket = store.create_bucket("bucket").await.unwrap();
        let mut writer = store.begin_blob().await.unwrap();
        writer.write(b"body").await.unwrap();
        let pending = writer.finish().await.unwrap();
        let dest = blob_path(d.path(), &bucket.uuid, pending.id());
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        let blocked = tokio::spawn({
            let store = store.clone();
            async move {
                store
                    .inner
                    .db
                    .write(move |_| {
                        started_tx.send(()).unwrap();
                        let _ = resume_rx.recv();
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while started_rx.try_recv().is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let put = tokio::spawn({
            let store = store.clone();
            async move {
                store
                    .put_object(&bucket, "key", pending, crate::ObjectMeta::default())
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !dest.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let report = store.gc().await.unwrap();
        drop(resume_tx);
        blocked.await.unwrap();
        put.await.unwrap().unwrap();
        assert_eq!(report.blobs_removed, 0);
        assert_eq!(fs::read(dest).unwrap(), b"body");
    }

    #[test]
    fn referenced_blob_ids_spans_batches() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute(
            "INSERT INTO buckets (id, uuid, name, created_ms) VALUES (1, 'u', 'b', 0)",
            [],
        )
        .unwrap();
        let mut candidates = Vec::new();
        let mut expected = HashSet::new();
        for i in 0..1200 {
            let id = format!("r{i}");
            conn.execute(
                "INSERT INTO versions (bucket_id, key, seq, version_id, is_latest, size, etag,
                   blob_id, last_modified_ms, headers, user_meta)
                 VALUES (1, ?1, ?2, 'null', 1, 0, '', ?3, 0, '{}', '{}')",
                params![id.as_bytes(), i, id],
            )
            .unwrap();
            candidates.push(format!("u{i}"));
            candidates.push(id.clone());
            expected.insert(id);
        }
        assert!(candidates.len() > 2 * REFERENCE_QUERY_BATCH);
        assert_eq!(referenced_blob_ids(&conn, &candidates).unwrap(), expected);
    }

    #[test]
    fn referenced_blob_ids_includes_version_parts() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch(
            "INSERT INTO version_parts (seq, part_number, offset, size, etag, blob_id)
               VALUES (7, 1, 0, 0, '', 'm1');",
        )
        .unwrap();
        let candidates = vec!["m1".to_owned(), "m2".to_owned()];
        assert_eq!(
            referenced_blob_ids(&conn, &candidates).unwrap(),
            HashSet::from(["m1".to_owned()])
        );
    }

    #[test]
    fn referenced_blob_ids_includes_parts() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch(
            "INSERT INTO buckets (id, uuid, name, created_ms) VALUES (1, 'u', 'b', 0);
             INSERT INTO uploads (upload_id, bucket_id, key, initiated_ms, headers, user_meta, tags,
               initiator) VALUES ('up', 1, x'6b', 0, '{}', '{}', '{}', 'i');
             INSERT INTO parts (upload_id, part_number, size, etag, blob_id, last_modified_ms,
               crc64nvme) VALUES ('up', 1, 0, '', 'p1', 0, '');",
        )
        .unwrap();
        let candidates = vec!["p1".to_owned(), "p2".to_owned()];
        assert_eq!(
            referenced_blob_ids(&conn, &candidates).unwrap(),
            HashSet::from(["p1".to_owned()])
        );
    }
}
