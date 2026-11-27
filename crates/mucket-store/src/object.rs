use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::io::ErrorKind;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};

use crate::blob::{PendingBlob, blob_path, blocking};
use crate::bucket::{Bucket, ensure_bucket, now_ms};
use crate::error::StoreError;
use crate::open::Store;
use crate::reader::{ManifestPart, ObjectReader, VersionRef};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChecksumKind {
    FullObject,
    Composite,
}

impl ChecksumKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullObject => "FULL_OBJECT",
            Self::Composite => "COMPOSITE",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "FULL_OBJECT" => Some(Self::FullObject),
            "COMPOSITE" => Some(Self::Composite),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredChecksum {
    pub algo: String,
    pub value: String,
    pub kind: ChecksumKind,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ObjectMeta {
    pub content_type: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub user_meta: BTreeMap<String, String>,
    pub checksum: Option<StoredChecksum>,
    pub storage_class: Option<String>,
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct ObjectVersion {
    pub key: String,
    pub version_id: String,
    pub size: u64,
    pub etag: String,
    pub last_modified: SystemTime,
    pub meta: ObjectMeta,
    /// Number of parts of an object completed from a multipart upload; `None` for a single blob.
    pub parts_count: Option<u32>,
}

const GET_ATTEMPTS: usize = 8;

pub(crate) const COLUMNS: &str = "version_id, size, etag, blob_id, last_modified_ms, content_type, \
                       headers, user_meta, checksum_algo, checksum_value, checksum_type, \
                       storage_class, tags, parts_count, seq";

pub(crate) const COLUMN_COUNT: usize = {
    let bytes = COLUMNS.as_bytes();
    let mut commas = 0;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b',' {
            commas += 1;
        }
        i += 1;
    }
    commas + 1
};

pub(crate) fn json_map(row: &Row<'_>, idx: usize) -> rusqlite::Result<BTreeMap<String, String>> {
    let s: String = row.get(idx)?;
    serde_json::from_str(&s)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(idx, Type::Text, Box::new(e)))
}

pub(crate) fn to_json(map: &BTreeMap<String, String>) -> Result<String, StoreError> {
    serde_json::to_string(map)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)).into())
}

/// Where a version's bytes live: its `seq` and, for a single-blob object, the blob id.
pub(crate) struct Stored {
    pub seq: i64,
    pub blob_id: Option<String>,
}

pub(crate) fn from_row(key: &str, row: &Row<'_>) -> rusqlite::Result<(ObjectVersion, Stored)> {
    let size: i64 = row.get(1)?;
    let last_modified_ms: i64 = row.get(4)?;
    let algo: Option<String> = row.get(8)?;
    let value: Option<String> = row.get(9)?;
    let kind: Option<String> = row.get(10)?;
    let checksum = match (algo, value, kind) {
        (Some(algo), Some(value), Some(kind)) => {
            let kind = ChecksumKind::parse(&kind).ok_or_else(|| {
                rusqlite::Error::FromSqlConversionFailure(
                    10,
                    Type::Text,
                    format!("unknown checksum type {kind:?}").into(),
                )
            })?;
            Some(StoredChecksum { algo, value, kind })
        }
        _ => None,
    };
    let version = ObjectVersion {
        key: key.to_owned(),
        version_id: row.get(0)?,
        size: size.max(0) as u64,
        etag: row.get(2)?,
        last_modified: from_ms(last_modified_ms),
        meta: ObjectMeta {
            content_type: row.get(5)?,
            headers: json_map(row, 6)?,
            user_meta: json_map(row, 7)?,
            checksum,
            storage_class: row.get(11)?,
            tags: json_map(row, 12)?,
        },
        parts_count: row.get(13)?,
    };
    let stored = Stored {
        seq: row.get(14)?,
        blob_id: row.get(3)?,
    };
    Ok((version, stored))
}

pub(crate) fn from_ms(ms: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
}

pub(crate) fn latest(
    conn: &Connection,
    bucket_id: i64,
    key: &str,
) -> rusqlite::Result<Option<(ObjectVersion, Stored)>> {
    conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM versions \
         WHERE bucket_id = ?1 AND key = ?2 AND is_latest = 1 AND is_delete_marker = 0"
    ))?
    .query_row(params![bucket_id, key.as_bytes()], |r| from_row(key, r))
    .optional()
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// Precondition on the current latest version of a key, evaluated atomically with the write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteCondition {
    Always,
    IfAbsent,
    /// Unquoted ETag the existing object must have, or `*` for any existing object.
    IfMatch(String),
}

/// Fails the write unless `cond` holds for the current latest version of the key.
pub(crate) fn check_condition(
    tx: &Transaction<'_>,
    bucket_id: i64,
    key: &[u8],
    cond: &WriteCondition,
) -> Result<(), StoreError> {
    if *cond == WriteCondition::Always {
        return Ok(());
    }
    let current: Option<String> = tx
        .query_row(
            "SELECT etag FROM versions WHERE bucket_id = ?1 AND key = ?2 AND is_latest = 1",
            params![bucket_id, key],
            |r| r.get(0),
        )
        .optional()?;
    match (cond, current) {
        (WriteCondition::IfAbsent, Some(_)) => Err(StoreError::PreconditionFailed),
        (WriteCondition::IfMatch(_), None) => Err(StoreError::NoSuchKey),
        (WriteCondition::IfMatch(want), Some(have)) if want != "*" && *want != have => {
            Err(StoreError::PreconditionFailed)
        }
        _ => Ok(()),
    }
}

pub(crate) fn next_seq(tx: &Transaction<'_>) -> Result<i64, StoreError> {
    Ok(tx.query_row(
        "UPDATE counters SET value = value + 1 WHERE name = 'seq' RETURNING value",
        [],
        |r| r.get(0),
    )?)
}

/// A version removed from `versions` whose blobs are to be freed after the commit.
pub(crate) struct Removed {
    pub seq: i64,
    pub blob_ids: Vec<String>,
}

/// Deletes the latest version of the key and its `version_parts` rows.
pub(crate) fn remove_latest(
    tx: &Transaction<'_>,
    bucket_id: i64,
    key: &[u8],
) -> Result<Option<Removed>, StoreError> {
    let removed: Option<(i64, Option<String>, Option<u32>)> = tx
        .prepare_cached(
            "DELETE FROM versions WHERE bucket_id = ?1 AND key = ?2 AND is_latest = 1 \
             RETURNING seq, blob_id, parts_count",
        )?
        .query_row(params![bucket_id, key], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .optional()?;
    let Some((seq, blob_id, parts_count)) = removed else {
        return Ok(None);
    };
    let mut blob_ids: Vec<String> = blob_id.into_iter().collect();
    if parts_count.is_some() {
        let mut stmt =
            tx.prepare_cached("DELETE FROM version_parts WHERE seq = ?1 RETURNING blob_id")?;
        for id in stmt.query_map([seq], |r| r.get(0))? {
            blob_ids.push(id?);
        }
    }
    Ok(Some(Removed { seq, blob_ids }))
}

pub(crate) struct VersionRow<'a> {
    pub bucket_id: i64,
    pub key: &'a [u8],
    pub seq: i64,
    pub size: u64,
    pub etag: &'a str,
    pub blob_id: Option<&'a str>,
    pub last_modified_ms: i64,
    pub meta: &'a ObjectMeta,
    pub parts_count: Option<u32>,
    pub upload_id: Option<&'a str>,
}

pub(crate) fn insert_version(tx: &Transaction<'_>, row: VersionRow<'_>) -> Result<(), StoreError> {
    let meta = row.meta;
    let (algo, value, kind) = match &meta.checksum {
        Some(c) => (
            Some(c.algo.as_str()),
            Some(c.value.as_str()),
            Some(c.kind.as_str()),
        ),
        None => (None, None, None),
    };
    tx.prepare_cached(
        "INSERT INTO versions (bucket_id, key, seq, version_id, is_latest, size, etag, \
         blob_id, last_modified_ms, content_type, headers, user_meta, checksum_algo, \
         checksum_value, checksum_type, storage_class, tags, parts_count, upload_id) \
         VALUES (?1, ?2, ?3, 'null', 1, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, \
         ?16, ?17)",
    )?
    .execute(params![
        row.bucket_id,
        row.key,
        row.seq,
        row.size as i64,
        row.etag,
        row.blob_id,
        row.last_modified_ms,
        meta.content_type,
        to_json(&meta.headers)?,
        to_json(&meta.user_meta)?,
        algo,
        value,
        kind,
        meta.storage_class,
        to_json(&meta.tags)?,
        row.parts_count,
        row.upload_id,
    ])?;
    Ok(())
}

fn version_exists(
    conn: &Connection,
    bucket_id: i64,
    key: &str,
    seq: i64,
) -> Result<bool, StoreError> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM versions WHERE bucket_id = ?1 AND key = ?2 AND seq = ?3)",
        params![bucket_id, key.as_bytes(), seq],
        |r| r.get(0),
    )?)
}

fn manifest(conn: &Connection, seq: i64) -> Result<Vec<ManifestPart>, StoreError> {
    let mut stmt = conn.prepare_cached(
        "SELECT part_number, offset, size, blob_id, checksum_value FROM version_parts WHERE seq = ?1 \
         ORDER BY part_number",
    )?;
    let parts = stmt
        .query_map([seq], |r| {
            let offset: i64 = r.get(1)?;
            let size: i64 = r.get(2)?;
            Ok(ManifestPart {
                part_number: r.get(0)?,
                offset: offset.max(0) as u64,
                size: size.max(0) as u64,
                blob_id: r.get(3)?,
                checksum: r.get(4)?,
            })
        })?
        .collect::<Result<_, _>>()?;
    Ok(parts)
}

enum Found {
    Single(ObjectVersion, String),
    Parts(ObjectVersion, i64, Vec<ManifestPart>),
}

impl Store {
    pub async fn put_object(
        &self,
        bucket: &Bucket,
        key: &str,
        blob: PendingBlob,
        meta: ObjectMeta,
    ) -> Result<ObjectVersion, StoreError> {
        self.put_object_if(bucket, key, blob, meta, WriteCondition::Always)
            .await
    }

    pub async fn put_object_if(
        &self,
        bucket: &Bucket,
        key: &str,
        blob: PendingBlob,
        meta: ObjectMeta,
        cond: WriteCondition,
    ) -> Result<ObjectVersion, StoreError> {
        let data_dir = &self.inner.data_dir;
        let fsync = self.inner.opts.fsync;
        let blob_id = blob.id().to_owned();
        let size = blob.size;
        let etag = hex(&blob.md5);
        let dest = blob_path(data_dir, &bucket.uuid, &blob_id);
        let bucket_dir = data_dir.join("blobs").join(&bucket.uuid);
        blocking(move || blob.install(&bucket_dir, &dest, fsync)).await?;

        let last_modified_ms = now_ms();
        let bucket_id = bucket.id;
        let bucket_uuid = bucket.uuid.clone();
        let key_bytes = key.as_bytes().to_vec();
        let row_etag = etag.clone();
        let row_blob_id = blob_id.clone();
        let row_meta = meta.clone();
        let committed = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &bucket_uuid)?;
                check_condition(&tx, bucket_id, &key_bytes, &cond)?;
                let seq = next_seq(&tx)?;
                let removed = remove_latest(&tx, bucket_id, &key_bytes)?;
                insert_version(
                    &tx,
                    VersionRow {
                        bucket_id,
                        key: &key_bytes,
                        seq,
                        size,
                        etag: &row_etag,
                        blob_id: Some(&row_blob_id),
                        last_modified_ms,
                        meta: &row_meta,
                        parts_count: None,
                        upload_id: None,
                    },
                )?;
                tx.commit()?;
                Ok(removed)
            })
            .await;

        let removed = match committed {
            Ok(removed) => removed,
            Err(e) => {
                self.unlink_blob(&bucket.uuid, &blob_id).await;
                return Err(e);
            }
        };
        if let Some(removed) = removed {
            self.release(&bucket.uuid, removed).await;
        }
        tracing::debug!(bucket = %bucket.name, key, size, blob_id, "object put");
        Ok(ObjectVersion {
            key: key.to_owned(),
            version_id: "null".to_owned(),
            size,
            etag,
            last_modified: from_ms(last_modified_ms),
            meta,
            parts_count: None,
        })
    }

    /// Frees a removed version's blobs now, or hands them to the last reader still pinning it.
    pub(crate) async fn release(&self, bucket_uuid: &str, removed: Removed) {
        if self.inner.pins.defer_release(removed.seq) {
            tracing::debug!(
                seq = removed.seq,
                blobs = removed.blob_ids.len(),
                "blob unlink deferred to reader"
            );
            return;
        }
        for blob_id in &removed.blob_ids {
            self.unlink_blob(bucket_uuid, blob_id).await;
        }
    }

    pub async fn head_object(
        &self,
        bucket: &Bucket,
        key: &str,
    ) -> Result<ObjectVersion, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                latest(&tx, bucket_id, &key)?
                    .map(|(v, _)| v)
                    .ok_or(StoreError::NoSuchKey)
            })
            .await
    }

    pub async fn get_object(
        &self,
        bucket: &Bucket,
        key: &str,
    ) -> Result<(ObjectVersion, ObjectReader), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let data_dir = self.inner.data_dir.clone();
        let pins = self.inner.pins.clone();
        let (version, reader) = self
            .inner
            .db
            .read(move |conn| {
                // A concurrent overwrite or delete may free the bytes between reading the row
                // and opening them; each retry reads the row in a fresh snapshot.
                let mut missing: Option<String> = None;
                for _ in 0..GET_ATTEMPTS {
                    let found = {
                        let tx = conn.transaction()?;
                        ensure_bucket(&tx, bucket_id, &uuid)?;
                        match latest(&tx, bucket_id, &key)? {
                            Some((
                                version,
                                Stored {
                                    blob_id: Some(id), ..
                                },
                            )) => Found::Single(version, id),
                            Some((version, Stored { seq, blob_id: None })) => {
                                let parts = manifest(&tx, seq)?;
                                Found::Parts(version, seq, parts)
                            }
                            None => return Err(StoreError::NoSuchKey),
                        }
                    };
                    match found {
                        Found::Single(version, blob_id) => {
                            if missing.as_deref() == Some(blob_id.as_str()) {
                                break;
                            }
                            match fs::File::open(blob_path(&data_dir, &uuid, &blob_id)) {
                                Ok(f) => {
                                    let reader = ObjectReader::single(
                                        tokio::fs::File::from_std(f),
                                        version.size,
                                    );
                                    return Ok((version, reader));
                                }
                                Err(e) if e.kind() == ErrorKind::NotFound => {
                                    missing = Some(blob_id)
                                }
                                Err(e) => return Err(e.into()),
                            }
                        }
                        Found::Parts(version, seq, parts) => {
                            let pin = pins.pin(seq, &uuid, || {
                                parts.iter().map(|p| p.blob_id.clone()).collect()
                            });
                            let still_there = {
                                let tx = conn.transaction()?;
                                version_exists(&tx, bucket_id, &key, seq)?
                            };
                            if still_there {
                                let version_ref = VersionRef {
                                    bucket_id,
                                    bucket_uuid: uuid,
                                    key,
                                    seq,
                                };
                                let reader = ObjectReader::parts(data_dir, version_ref, parts, pin);
                                return Ok((version, reader));
                            }
                        }
                    }
                }
                match missing {
                    Some(blob_id) => {
                        tracing::error!(
                            bucket_id,
                            bucket_uuid = %uuid,
                            key,
                            blob_id,
                            "referenced blob file is missing"
                        );
                        Err(StoreError::MissingBlob { blob_id })
                    }
                    None => Err(StoreError::Io(std::io::Error::other(
                        "object kept changing while being opened",
                    ))),
                }
            })
            .await?;
        Ok((version, reader))
    }

    pub async fn set_object_tags(
        &self,
        bucket: &Bucket,
        key: &str,
        tags: BTreeMap<String, String>,
    ) -> Result<(), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key_bytes = key.as_bytes().to_vec();
        let tags = to_json(&tags)?;
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let updated = tx.execute(
                    "UPDATE versions SET tags = ?3 WHERE bucket_id = ?1 AND key = ?2 \
                     AND is_latest = 1 AND is_delete_marker = 0",
                    params![bucket_id, key_bytes, tags],
                )?;
                if updated == 0 {
                    return Err(StoreError::NoSuchKey);
                }
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::debug!(bucket = %bucket.name, key, "object tags set");
        Ok(())
    }

    pub async fn delete_object(&self, bucket: &Bucket, key: &str) -> Result<bool, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key_bytes = key.as_bytes().to_vec();
        let removed = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let removed = remove_latest(&tx, bucket_id, &key_bytes)?;
                tx.commit()?;
                Ok(removed)
            })
            .await?;
        let Some(removed) = removed else {
            return Ok(false);
        };
        self.release(&bucket.uuid, removed).await;
        tracing::debug!(bucket = %bucket.name, key, "object deleted");
        Ok(true)
    }

    /// Deletes every key in one write transaction, then frees the blobs. Result `i` says whether
    /// key `i` had a row at that point, so a repeated key reports `false` the second time.
    pub async fn delete_objects(
        &self,
        bucket: &Bucket,
        keys: Vec<String>,
    ) -> Result<Vec<bool>, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let removed: Vec<Option<Removed>> = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let removed = keys
                    .iter()
                    .map(|key| remove_latest(&tx, bucket_id, key.as_bytes()))
                    .collect::<Result<Vec<_>, _>>()?;
                tx.commit()?;
                Ok(removed)
            })
            .await?;
        let mut deleted = Vec::with_capacity(removed.len());
        for removed in removed {
            deleted.push(removed.is_some());
            if let Some(removed) = removed {
                self.release(&bucket.uuid, removed).await;
            }
        }
        tracing::debug!(bucket = %bucket.name, count = deleted.len(), "objects deleted");
        Ok(deleted)
    }
}
