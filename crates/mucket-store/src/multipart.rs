use std::time::SystemTime;

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};

use crate::blob::{PendingBlob, blob_path, blocking};
use crate::bucket::{Bucket, ensure_bucket, now_ms};
use crate::error::StoreError;
use crate::object::{ChecksumKind, ObjectMeta, from_ms, hex, json_map, to_json};
use crate::open::Store;

/// An in-progress multipart upload. `meta.checksum` is always `None`: the upload's algorithm and
/// checksum type are in `checksum`.
#[derive(Clone, Debug)]
pub struct Upload {
    pub upload_id: String,
    pub key: String,
    pub initiated: SystemTime,
    pub meta: ObjectMeta,
    pub checksum: Option<(String, ChecksumKind)>,
}

#[derive(Clone, Debug)]
pub struct PartInfo {
    pub part_number: u32,
    pub size: u64,
    /// Unquoted hex MD5 of the part.
    pub etag: String,
    pub last_modified: SystemTime,
    /// Base64 checksum in the upload's algorithm; `None` when the upload has none.
    pub checksum: Option<String>,
    /// Base64 CRC64NVME of the part, always computed.
    pub crc64nvme: String,
}

pub struct NewPart {
    pub blob: PendingBlob,
    pub checksum: Option<String>,
    pub crc64nvme: String,
}

const UPLOAD_COLUMNS: &str = "initiated_ms, content_type, headers, user_meta, tags, \
                              storage_class, checksum_algo, checksum_type";

const PART_COLUMNS: &str = "part_number, size, etag, last_modified_ms, checksum_value, crc64nvme";

fn upload_from_row(upload_id: &str, key: &str, row: &Row<'_>) -> rusqlite::Result<Upload> {
    let algo: Option<String> = row.get(6)?;
    let kind: Option<String> = row.get(7)?;
    let checksum = match (algo, kind) {
        (Some(algo), Some(kind)) => {
            let kind = ChecksumKind::parse(&kind).ok_or_else(|| {
                rusqlite::Error::FromSqlConversionFailure(
                    7,
                    Type::Text,
                    format!("unknown checksum type {kind:?}").into(),
                )
            })?;
            Some((algo, kind))
        }
        _ => None,
    };
    Ok(Upload {
        upload_id: upload_id.to_owned(),
        key: key.to_owned(),
        initiated: from_ms(row.get(0)?),
        meta: ObjectMeta {
            content_type: row.get(1)?,
            headers: json_map(row, 2)?,
            user_meta: json_map(row, 3)?,
            checksum: None,
            storage_class: row.get(5)?,
            tags: json_map(row, 4)?,
        },
        checksum,
    })
}

fn part_from_row(row: &Row<'_>) -> rusqlite::Result<PartInfo> {
    let size: i64 = row.get(1)?;
    Ok(PartInfo {
        part_number: row.get(0)?,
        size: size.max(0) as u64,
        etag: row.get(2)?,
        last_modified: from_ms(row.get(3)?),
        checksum: row.get(4)?,
        crc64nvme: row.get(5)?,
    })
}

/// The upload `upload_id` if it belongs to `key` in the bucket, else `NoSuchUpload`.
fn find_upload(
    conn: &Connection,
    bucket_id: i64,
    key: &str,
    upload_id: &str,
) -> Result<Upload, StoreError> {
    conn.prepare_cached(&format!(
        "SELECT {UPLOAD_COLUMNS} FROM uploads \
         WHERE upload_id = ?1 AND bucket_id = ?2 AND key = ?3"
    ))?
    .query_row(params![upload_id, bucket_id, key.as_bytes()], |r| {
        upload_from_row(upload_id, key, r)
    })
    .optional()?
    .ok_or(StoreError::NoSuchUpload)
}

impl Store {
    pub async fn create_upload(
        &self,
        bucket: &Bucket,
        key: &str,
        meta: ObjectMeta,
        checksum: Option<(String, ChecksumKind)>,
    ) -> Result<Upload, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key_bytes = key.as_bytes().to_vec();
        let initiated_ms = now_ms();
        let content_type = meta.content_type.clone();
        let headers = to_json(&meta.headers)?;
        let user_meta = to_json(&meta.user_meta)?;
        let tags = to_json(&meta.tags)?;
        let storage_class = meta.storage_class.clone();
        let (algo, kind) = match &checksum {
            Some((algo, kind)) => (Some(algo.clone()), Some(kind.as_str())),
            None => (None, None),
        };
        let random = uuid::Uuid::new_v4().as_u128();
        let upload_id = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let seq: i64 = tx.query_row(
                    "UPDATE counters SET value = value + 1 WHERE name = 'seq' RETURNING value",
                    [],
                    |r| r.get(0),
                )?;
                let upload_id = format!("{seq:016x}{random:032x}");
                tx.execute(
                    "INSERT INTO uploads (upload_id, bucket_id, key, initiated_ms, content_type, \
                     headers, user_meta, tags, storage_class, checksum_algo, checksum_type) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        upload_id,
                        bucket_id,
                        key_bytes,
                        initiated_ms,
                        content_type,
                        headers,
                        user_meta,
                        tags,
                        storage_class,
                        algo,
                        kind,
                    ],
                )?;
                tx.commit()?;
                Ok(upload_id)
            })
            .await?;
        tracing::debug!(bucket = %bucket.name, key, upload_id, "multipart upload created");
        Ok(Upload {
            upload_id,
            key: key.to_owned(),
            initiated: from_ms(initiated_ms),
            meta: ObjectMeta {
                checksum: None,
                ..meta
            },
            checksum,
        })
    }

    /// Installs the part's blob, then records it, replacing any part with the same number.
    pub async fn upload_part(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
        part_number: u32,
        part: NewPart,
    ) -> Result<PartInfo, StoreError> {
        let NewPart {
            blob,
            checksum,
            crc64nvme,
        } = part;
        let data_dir = &self.inner.data_dir;
        let fsync = self.inner.opts.fsync;
        let blob_id = blob.id().to_owned();
        let size = blob.size;
        let etag = hex(&blob.md5);
        let dest = blob_path(data_dir, &bucket.uuid, &blob_id);
        let bucket_dir = data_dir.join("blobs").join(&bucket.uuid);
        blocking(move || blob.install(&bucket_dir, &dest, fsync)).await?;

        let last_modified_ms = now_ms();
        let info = PartInfo {
            part_number,
            size,
            etag,
            last_modified: from_ms(last_modified_ms),
            checksum,
            crc64nvme,
        };
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key_owned = key.to_owned();
        let id = upload_id.to_owned();
        let row = info.clone();
        let row_blob_id = blob_id.clone();
        let committed = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                find_upload(&tx, bucket_id, &key_owned, &id)?;
                let old: Option<String> = tx
                    .query_row(
                        "DELETE FROM parts WHERE upload_id = ?1 AND part_number = ?2 \
                         RETURNING blob_id",
                        params![id, row.part_number],
                        |r| r.get(0),
                    )
                    .optional()?;
                tx.execute(
                    "INSERT INTO parts (upload_id, part_number, size, etag, blob_id, \
                     last_modified_ms, checksum_value, crc64nvme) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        id,
                        row.part_number,
                        row.size as i64,
                        row.etag,
                        row_blob_id,
                        last_modified_ms,
                        row.checksum,
                        row.crc64nvme,
                    ],
                )?;
                tx.commit()?;
                Ok(old)
            })
            .await;

        let old = match committed {
            Ok(old) => old,
            Err(e) => {
                self.unlink_blob(&bucket.uuid, &blob_id).await;
                return Err(e);
            }
        };
        if let Some(old) = old {
            self.unlink_blob(&bucket.uuid, &old).await;
        }
        tracing::debug!(bucket = %bucket.name, key, upload_id, part_number, size, blob_id, "part uploaded");
        Ok(info)
    }

    /// Deletes the upload and its parts, then unlinks the part blobs.
    pub async fn abort_upload(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
    ) -> Result<(), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key_owned = key.to_owned();
        let id = upload_id.to_owned();
        let blob_ids: Vec<String> = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                find_upload(&tx, bucket_id, &key_owned, &id)?;
                let blob_ids = {
                    let mut stmt =
                        tx.prepare("DELETE FROM parts WHERE upload_id = ?1 RETURNING blob_id")?;
                    stmt.query_map([&id], |r| r.get(0))?
                        .collect::<Result<Vec<String>, _>>()?
                };
                tx.execute("DELETE FROM uploads WHERE upload_id = ?1", [&id])?;
                tx.commit()?;
                Ok(blob_ids)
            })
            .await?;
        for blob_id in &blob_ids {
            self.unlink_blob(&bucket.uuid, blob_id).await;
        }
        tracing::debug!(bucket = %bucket.name, key, upload_id, parts = blob_ids.len(), "multipart upload aborted");
        Ok(())
    }

    /// Up to `max` parts numbered above `after`, in order; the flag says whether more follow.
    pub async fn list_parts(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
        after: u32,
        max: u32,
    ) -> Result<(Upload, Vec<PartInfo>, bool), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let id = upload_id.to_owned();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let upload = find_upload(&tx, bucket_id, &key, &id)?;
                let mut parts = tx
                    .prepare_cached(&format!(
                        "SELECT {PART_COLUMNS} FROM parts WHERE upload_id = ?1 \
                         AND part_number > ?2 ORDER BY part_number LIMIT ?3"
                    ))?
                    .query_map(params![id, after, i64::from(max) + 1], part_from_row)?
                    .collect::<Result<Vec<_>, _>>()?;
                let truncated = parts.len() > max as usize;
                parts.truncate(max as usize);
                Ok((upload, parts, truncated))
            })
            .await
    }
}
