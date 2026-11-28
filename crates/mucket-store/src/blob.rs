use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use md5::{Digest, Md5};
use rusqlite::{Connection, params, params_from_iter};
use tokio::io::AsyncWriteExt;

use crate::error::StoreError;
use crate::open::Store;

struct TmpFile {
    path: PathBuf,
    armed: bool,
}

const REFERENCE_QUERY_BATCH: usize = 500;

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

    /// Where the blob waits until it is installed; for tests that age it.
    #[doc(hidden)]
    pub fn tmp_path(&self) -> &Path {
        &self.tmp.path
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

pub(crate) fn remove_if_exists(path: &Path) -> io::Result<()> {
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

fn prefix_dirs(blobs: &Path) -> io::Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for bucket in read_dir_if_exists(blobs)? {
        if !bucket.file_type()?.is_dir() {
            continue;
        }
        for prefix in read_dir_if_exists(&bucket.path())? {
            if prefix.file_type()?.is_dir() {
                out.push(prefix.path());
            }
        }
    }
    Ok(out)
}

fn old_blobs_in(prefix: &Path, grace: Duration) -> io::Result<Vec<Candidate>> {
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
        let blobs = data_dir.join("blobs");
        let (tmp_removed, bucket_dirs) = blocking({
            let blobs = blobs.clone();
            move || {
                let tmp_removed = sweep_tmp(&data_dir.join("tmp"), grace)?;
                Ok((tmp_removed, old_bucket_dirs(&blobs, grace)?))
            }
        })
        .await?;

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
        let prefixes = blocking(move || {
            remove_orphan_bucket_dirs(&bucket_dirs, &live, &pinned);
            Ok(prefix_dirs(&blobs)?)
        })
        .await?;

        let mut blobs_removed = 0;
        for prefix in prefixes {
            blobs_removed += self.gc_prefix_dir(prefix, grace).await?;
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

    /// Candidates are listed from disk before the database is asked about
    /// them, so a blob installed after the listing is never considered. Read pins are taken after
    /// the reference query: a reader pins before re-checking that its version still exists, so
    /// either this sees the pin or the reader sees the version gone and does not read.
    async fn gc_prefix_dir(&self, dir: PathBuf, grace: Duration) -> Result<u64, StoreError> {
        let candidates = blocking(move || Ok(old_blobs_in(&dir, grace)?)).await?;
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
        blocking(move || Ok(remove_blobs(&unreferenced))).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::SCHEMA;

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
