use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use md5::{Digest, Md5};
use rusqlite::params;
use tokio::io::AsyncWriteExt;

use crate::error::StoreError;
use crate::open::Store;

struct TmpFile {
    path: PathBuf,
    armed: bool,
}

impl Drop for TmpFile {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Err(e) = fs::remove_file(&self.path)
            && e.kind() != ErrorKind::NotFound
        {
            tracing::warn!(path = %self.path.display(), error = %e, "failed to remove tmp blob");
        }
    }
}

pub struct BlobWriter {
    file: tokio::fs::File,
    tmp: TmpFile,
    id: String,
    md5: Md5,
    size: u64,
    fsync: bool,
}

impl BlobWriter {
    pub async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.file.write_all(chunk).await?;
        self.md5.update(chunk);
        self.size += chunk.len() as u64;
        Ok(())
    }

    pub async fn finish(self) -> Result<PendingBlob, StoreError> {
        let BlobWriter {
            mut file,
            tmp,
            id,
            md5,
            size,
            fsync,
        } = self;
        file.flush().await?;
        if fsync {
            file.sync_all().await?;
        }
        drop(file);
        Ok(PendingBlob {
            size,
            md5: md5.finalize().into(),
            id,
            tmp,
        })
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

    /// Moves the tmp file into its (pre-created) prefix dir and makes the rename durable.
    pub(crate) fn install(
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

fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(io::Error::other)?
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

fn sweep_tmp(tmp: &Path, grace: Duration) -> io::Result<u64> {
    let mut removed = 0;
    for entry in read_dir_if_exists(tmp)? {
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

fn old_bucket_dirs(blobs: &Path, grace: Duration) -> io::Result<Vec<(String, PathBuf)>> {
    let mut out = Vec::new();
    for entry in read_dir_if_exists(blobs)? {
        let meta = match entry.metadata() {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if !meta.is_dir() || !older_than(&meta, grace) {
            continue;
        }
        if let Some(uuid) = entry.file_name().to_str() {
            out.push((uuid.to_owned(), entry.path()));
        }
    }
    Ok(out)
}

struct Candidate {
    id: String,
    path: PathBuf,
}

fn old_blobs(blobs: &Path, grace: Duration) -> io::Result<Vec<Candidate>> {
    let mut out = Vec::new();
    for bucket in read_dir_if_exists(blobs)? {
        if !bucket.file_type()?.is_dir() {
            continue;
        }
        for prefix in read_dir_if_exists(&bucket.path())? {
            if !prefix.file_type()?.is_dir() {
                continue;
            }
            for blob in read_dir_if_exists(&prefix.path())? {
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
                out.push(Candidate {
                    id,
                    path: blob.path(),
                });
            }
        }
    }
    Ok(out)
}

impl Store {
    pub async fn begin_blob(&self) -> Result<BlobWriter, StoreError> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let path = self.inner.data_dir.join("tmp").join(&id);
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await?;
        Ok(BlobWriter {
            file,
            tmp: TmpFile { path, armed: true },
            id,
            md5: Md5::new(),
            size: 0,
            fsync: self.inner.opts.fsync,
        })
    }

    /// Removes a blob that is no longer referenced; failures are left for `gc`.
    pub(crate) async fn unlink_blob(&self, bucket_uuid: &str, blob_id: &str) {
        let path = blob_path(&self.inner.data_dir, bucket_uuid, blob_id);
        let res = blocking(move || remove_if_exists(&path).map_err(StoreError::from)).await;
        if let Err(e) = res {
            tracing::warn!(bucket_uuid, blob_id, error = %e, "failed to unlink blob; left for gc");
        }
    }

    pub async fn gc(&self) -> Result<GcReport, StoreError> {
        let data_dir = self.inner.data_dir.clone();
        let grace = self.inner.opts.gc_grace;
        let (tmp_removed, bucket_dirs, candidates) = blocking(move || {
            let tmp_removed = sweep_tmp(&data_dir.join("tmp"), grace)?;
            let blobs = data_dir.join("blobs");
            let bucket_dirs = old_bucket_dirs(&blobs, grace)?;
            let candidates = old_blobs(&blobs, grace)?;
            Ok((tmp_removed, bucket_dirs, candidates))
        })
        .await?;

        let (buckets, referenced): (HashSet<String>, HashSet<String>) = self
            .inner
            .db
            .read(|conn| {
                let mut stmt = conn.prepare("SELECT uuid FROM buckets")?;
                let buckets = stmt
                    .query_map(params![], |r| r.get(0))?
                    .collect::<Result<_, _>>()?;
                let mut stmt =
                    conn.prepare("SELECT blob_id FROM versions WHERE blob_id IS NOT NULL")?;
                let referenced = stmt
                    .query_map(params![], |r| r.get(0))?
                    .collect::<Result<_, _>>()?;
                Ok((buckets, referenced))
            })
            .await?;

        let blobs_removed = blocking(move || {
            for (uuid, path) in bucket_dirs.iter().filter(|(u, _)| !buckets.contains(u)) {
                match fs::remove_dir_all(path) {
                    Ok(()) => tracing::info!(bucket_uuid = %uuid, "gc: removed orphan bucket dir"),
                    Err(e) if e.kind() == ErrorKind::NotFound => {}
                    Err(e) => {
                        tracing::warn!(path = %path.display(), error = %e, "gc: failed to remove orphan bucket dir");
                    }
                }
            }
            let mut removed = 0;
            for c in candidates.iter().filter(|c| !referenced.contains(&c.id)) {
                match fs::remove_file(&c.path) {
                    Ok(()) => removed += 1,
                    Err(e) if e.kind() == ErrorKind::NotFound => {}
                    Err(e) => {
                        tracing::warn!(path = %c.path.display(), error = %e, "gc: failed to remove blob");
                    }
                }
            }
            Ok(removed)
        })
        .await?;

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
}
