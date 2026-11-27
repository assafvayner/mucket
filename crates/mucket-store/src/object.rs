use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::io::ErrorKind;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};

use crate::blob::{PendingBlob, blob_path, blocking};
use crate::bucket::{Bucket, ensure_bucket, now_ms};
use crate::error::StoreError;
use crate::open::Store;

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
}

const GET_ATTEMPTS: usize = 8;

pub(crate) const COLUMNS: &str = "version_id, size, etag, blob_id, last_modified_ms, content_type, \
                       headers, user_meta, checksum_algo, checksum_value, checksum_type, \
                       storage_class, tags";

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

pub(crate) fn from_row(
    key: &str,
    row: &Row<'_>,
) -> rusqlite::Result<(ObjectVersion, Option<String>)> {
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
    };
    Ok((version, row.get(3)?))
}

pub(crate) fn from_ms(ms: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
}

fn latest(
    conn: &Connection,
    bucket_id: i64,
    key: &str,
) -> rusqlite::Result<Option<(ObjectVersion, Option<String>)>> {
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
        let headers = to_json(&meta.headers)?;
        let user_meta = to_json(&meta.user_meta)?;
        let (algo, value, kind) = match &meta.checksum {
            Some(c) => (
                Some(c.algo.clone()),
                Some(c.value.clone()),
                Some(c.kind.as_str()),
            ),
            None => (None, None, None),
        };
        let storage_class = meta.storage_class.clone();
        let tags = to_json(&meta.tags)?;
        let bucket_id = bucket.id;
        let bucket_uuid = bucket.uuid.clone();
        let key_bytes = key.as_bytes().to_vec();
        let row_etag = etag.clone();
        let row_blob_id = blob_id.clone();
        let content_type = meta.content_type.clone();
        let committed = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &bucket_uuid)?;
                if cond != WriteCondition::Always {
                    let current: Option<String> = tx
                        .query_row(
                            "SELECT etag FROM versions WHERE bucket_id = ?1 AND key = ?2 \
                             AND is_latest = 1",
                            params![bucket_id, key_bytes],
                            |r| r.get(0),
                        )
                        .optional()?;
                    match (&cond, current) {
                        (WriteCondition::IfAbsent, Some(_)) => {
                            return Err(StoreError::PreconditionFailed);
                        }
                        (WriteCondition::IfMatch(_), None) => return Err(StoreError::NoSuchKey),
                        (WriteCondition::IfMatch(want), Some(have))
                            if want != "*" && *want != have =>
                        {
                            return Err(StoreError::PreconditionFailed);
                        }
                        _ => {}
                    }
                }
                let seq: i64 = tx.query_row(
                    "UPDATE counters SET value = value + 1 WHERE name = 'seq' RETURNING value",
                    [],
                    |r| r.get(0),
                )?;
                let old: Option<Option<String>> = tx
                    .query_row(
                        "DELETE FROM versions WHERE bucket_id = ?1 AND key = ?2 AND is_latest = 1 \
                         RETURNING blob_id",
                        params![bucket_id, key_bytes],
                        |r| r.get(0),
                    )
                    .optional()?;
                tx.execute(
                    "INSERT INTO versions (bucket_id, key, seq, version_id, is_latest, size, etag, \
                     blob_id, last_modified_ms, content_type, headers, user_meta, checksum_algo, \
                     checksum_value, checksum_type, storage_class, tags) \
                     VALUES (?1, ?2, ?3, 'null', 1, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                    params![
                        bucket_id,
                        key_bytes,
                        seq,
                        size as i64,
                        row_etag,
                        row_blob_id,
                        last_modified_ms,
                        content_type,
                        headers,
                        user_meta,
                        algo,
                        value,
                        kind,
                        storage_class,
                        tags,
                    ],
                )?;
                tx.commit()?;
                Ok(old.flatten())
            })
            .await;

        let old_blob = match committed {
            Ok(old) => old,
            Err(e) => {
                self.unlink_blob(&bucket.uuid, &blob_id).await;
                return Err(e);
            }
        };
        if let Some(old) = old_blob {
            self.unlink_blob(&bucket.uuid, &old).await;
        }
        tracing::debug!(bucket = %bucket.name, key, size, blob_id, "object put");
        Ok(ObjectVersion {
            key: key.to_owned(),
            version_id: "null".to_owned(),
            size,
            etag,
            last_modified: from_ms(last_modified_ms),
            meta,
        })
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
    ) -> Result<(ObjectVersion, tokio::fs::File), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let data_dir = self.inner.data_dir.clone();
        let (version, file) = self
            .inner
            .db
            .read(move |conn| {
                // A concurrent overwrite may unlink the blob between reading the row and
                // opening the file; each retry reads the row in a fresh snapshot.
                let mut missing: Option<String> = None;
                for _ in 0..GET_ATTEMPTS {
                    let (version, blob_id) = {
                        let tx = conn.transaction()?;
                        ensure_bucket(&tx, bucket_id, &uuid)?;
                        match latest(&tx, bucket_id, &key)? {
                            Some((version, Some(blob_id))) => (version, blob_id),
                            _ => return Err(StoreError::NoSuchKey),
                        }
                    };
                    if missing.as_deref() == Some(blob_id.as_str()) {
                        break;
                    }
                    match fs::File::open(blob_path(&data_dir, &uuid, &blob_id)) {
                        Ok(f) => return Ok((version, f)),
                        Err(e) if e.kind() == ErrorKind::NotFound => missing = Some(blob_id),
                        Err(e) => return Err(e.into()),
                    }
                }
                let blob_id = missing.expect("every attempt that does not return records a blob");
                tracing::error!(
                    bucket_id,
                    bucket_uuid = %uuid,
                    key,
                    blob_id,
                    "referenced blob file is missing"
                );
                Err(StoreError::MissingBlob { blob_id })
            })
            .await?;
        Ok((version, tokio::fs::File::from_std(file)))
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
        let removed: Option<Option<String>> = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let removed = tx
                    .query_row(
                        "DELETE FROM versions WHERE bucket_id = ?1 AND key = ?2 AND is_latest = 1 \
                         RETURNING blob_id",
                        params![bucket_id, key_bytes],
                        |r| r.get(0),
                    )
                    .optional()?;
                tx.commit()?;
                Ok(removed)
            })
            .await?;
        let Some(blob_id) = removed else {
            return Ok(false);
        };
        if let Some(blob_id) = blob_id {
            self.unlink_blob(&bucket.uuid, &blob_id).await;
        }
        tracing::debug!(bucket = %bucket.name, key, "object deleted");
        Ok(true)
    }

    /// Deletes every key in one write transaction, then unlinks the blobs. Result `i` says whether
    /// key `i` had a row at that point, so a repeated key reports `false` the second time.
    pub async fn delete_objects(
        &self,
        bucket: &Bucket,
        keys: Vec<String>,
    ) -> Result<Vec<bool>, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let removed: Vec<Option<Option<String>>> = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let mut removed = Vec::with_capacity(keys.len());
                {
                    let mut delete = tx.prepare(
                        "DELETE FROM versions WHERE bucket_id = ?1 AND key = ?2 AND is_latest = 1 \
                         RETURNING blob_id",
                    )?;
                    for key in &keys {
                        removed.push(
                            delete
                                .query_row(params![bucket_id, key.as_bytes()], |r| r.get(0))
                                .optional()?,
                        );
                    }
                }
                tx.commit()?;
                Ok(removed)
            })
            .await?;
        let mut deleted = Vec::with_capacity(removed.len());
        for blob_id in removed {
            deleted.push(blob_id.is_some());
            if let Some(Some(blob_id)) = blob_id {
                self.unlink_blob(&bucket.uuid, &blob_id).await;
            }
        }
        tracing::debug!(bucket = %bucket.name, count = deleted.len(), "objects deleted");
        Ok(deleted)
    }
}
