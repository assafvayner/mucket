use std::collections::HashMap;
use std::ops::Range;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};

use crate::blob::PendingBlob;
use crate::bucket::{Bucket, bucket_state, ensure_bucket, now_ms};
use crate::error::StoreError;
use crate::iam::to_ms;
use crate::list::{Cursor, find, start_after_cursor, successor};
use crate::object::{
    COLUMNS, ChecksumKind, ObjectMeta, ObjectVersion, StoredChecksum, VersionRow, VersionSelector,
    WriteCondition, Written, check_condition, from_ms, from_row, hex, json_map, next_seq,
    push_version, resolve_object, to_json,
};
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
    /// The principal that created the upload, account-free (`root`, `anonymous`, `user/<name>`,
    /// `assumed-role/<role>/<session>`); rendered with the current account id when reported.
    pub initiator: String,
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

/// One part of a completed object, as GetObjectAttributes lists it.
#[derive(Clone, Debug)]
pub struct ObjectPartInfo {
    pub part_number: u32,
    pub size: u64,
    /// Base64 checksum in the upload's algorithm; `None` when the upload had none.
    pub checksum: Option<String>,
}

/// Where a part lies in its object, and its stored checksum.
#[derive(Clone, Debug)]
pub struct PartLocation {
    pub range: Range<u64>,
    pub checksum: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct UploadListQuery {
    pub prefix: String,
    pub delimiter: Option<String>,
    pub key_marker: Option<String>,
    pub upload_id_marker: Option<String>,
    pub max_uploads: u32,
}

#[derive(Debug)]
pub struct UploadListPage {
    pub uploads: Vec<Upload>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    /// The last listed entry's key, truncated or not; `None` for an empty page.
    pub next_key_marker: Option<String>,
    /// The last listed entry's upload id, truncated or not; `None` when that entry is a common
    /// prefix or the page is empty.
    pub next_upload_id_marker: Option<String>,
}

/// Aborted-upload tombstones removed by one `purge_aborted_uploads` call at most.
pub const ABORTED_UPLOAD_PURGE_BATCH: u32 = 1000;
const UPLOAD_ID_COLUMN: usize = 9;
const KEY_COLUMN: usize = 10;
const FIRST_UPLOAD_BATCH: usize = 2;
const MAX_UPLOAD_BATCH: usize = 256;

enum UploadEntry {
    Upload(Box<Upload>),
    Prefix(String),
}

/// Rows strictly after `(key, upload_id)` when `upload_id` is set, else as the cursor says.
struct UploadLower {
    cursor: Cursor,
    upload_id: Option<String>,
}

fn utf8_column(row: &Row<'_>, idx: usize, ty: Type) -> rusqlite::Result<String> {
    let bytes: Vec<u8> = row.get(idx)?;
    String::from_utf8(bytes)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(idx, ty, Box::new(e)))
}

fn fetch_uploads(
    conn: &Connection,
    bucket_id: i64,
    lower: &UploadLower,
    upper: Option<&[u8]>,
    limit: usize,
) -> Result<Vec<Upload>, StoreError> {
    let bound = match (&lower.upload_id, lower.cursor.inclusive) {
        (Some(_), _) => "(key, upload_id) > (:lower, :after_id)",
        (None, true) => "key >= :lower",
        (None, false) => "key > :lower",
    };
    let range = if upper.is_some() {
        "AND key < :upper"
    } else {
        ""
    };
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {UPLOAD_COLUMNS}, upload_id, key FROM uploads INDEXED BY uploads_by_key \
         WHERE bucket_id = :bucket AND {bound} {range} ORDER BY key, upload_id LIMIT :limit"
    ))?;
    let limit = limit as i64;
    let mut named: Vec<(&str, &dyn rusqlite::ToSql)> = vec![
        (":bucket", &bucket_id),
        (":lower", &lower.cursor.bytes),
        (":limit", &limit),
    ];
    if let Some(id) = &lower.upload_id {
        named.push((":after_id", id));
    }
    if let Some(upper) = &upper {
        named.push((":upper", upper));
    }
    let mut rows = stmt.query(named.as_slice())?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(UPLOAD_ID_COLUMN)?;
        let key = utf8_column(row, KEY_COLUMN, Type::Blob)?;
        out.push(upload_from_row(&id, &key, row)?);
    }
    Ok(out)
}

pub struct NewPart {
    pub blob: PendingBlob,
    pub checksum: Option<String>,
    pub crc64nvme: String,
}

/// What `complete_upload` turns into the object: the listed `(part number, unquoted ETag)` pairs
/// in request order, and the object's ETag and checksum computed from them.
#[derive(Clone, Debug)]
pub struct Completion {
    pub parts: Vec<(u32, String)>,
    pub etag: String,
    pub checksum: Option<StoredChecksum>,
    pub cond: WriteCondition,
    /// Minimum size of every listed part but the last: S3's 5 MiB in production; tests lower it.
    pub min_part_size: u64,
}

struct StoredPart {
    size: u64,
    etag: String,
    blob_id: String,
    checksum: Option<String>,
}

const UPLOAD_COLUMNS: &str = "initiated_ms, content_type, headers, user_meta, tags, \
                              storage_class, checksum_algo, checksum_type, initiator";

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
        initiator: row.get(8)?,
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

fn stored_parts(
    conn: &Connection,
    upload_id: &str,
) -> Result<HashMap<u32, StoredPart>, StoreError> {
    let mut stmt = conn.prepare_cached(
        "SELECT part_number, size, etag, blob_id, checksum_value FROM parts WHERE upload_id = ?1",
    )?;
    let parts = stmt
        .query_map([upload_id], |r| {
            let size: i64 = r.get(1)?;
            Ok((
                r.get(0)?,
                StoredPart {
                    size: size.max(0) as u64,
                    etag: r.get(2)?,
                    blob_id: r.get(3)?,
                    checksum: r.get(4)?,
                },
            ))
        })?
        .collect::<Result<_, _>>()?;
    Ok(parts)
}

/// Checks the listed `(part number, ETag)` pairs in request order, as S3 does: a part that is not
/// stored with that ETag is `InvalidPart`, one below `min_part_size` that is not the last listed is
/// `EntityTooSmall`, whichever comes first.
fn check_listed_parts(
    listed: &[(u32, String)],
    stored: &HashMap<u32, StoredPart>,
    min_part_size: u64,
    blob_ids: Option<&[String]>,
) -> Result<(), StoreError> {
    let last = listed.len().checked_sub(1).ok_or(StoreError::InvalidPart)?;
    if blob_ids.is_some_and(|ids| ids.len() != listed.len()) {
        return Err(StoreError::InvalidPart);
    }
    for (i, (number, etag)) in listed.iter().enumerate() {
        let part = stored
            .get(number)
            .filter(|p| p.etag == *etag && blob_ids.is_none_or(|ids| p.blob_id == ids[i]))
            .ok_or(StoreError::InvalidPart)?;
        if i < last && part.size < min_part_size {
            return Err(StoreError::EntityTooSmall);
        }
    }
    Ok(())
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

fn was_aborted(
    conn: &Connection,
    bucket_id: i64,
    key: &str,
    upload_id: &str,
) -> Result<bool, StoreError> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM aborted_uploads \
             WHERE upload_id = ?1 AND bucket_id = ?2 AND key = ?3)",
        )?
        .query_row(params![upload_id, bucket_id, key.as_bytes()], |r| r.get(0))?)
}

fn key_deleted(conn: &Connection, upload_id: &str) -> Result<bool, StoreError> {
    Ok(conn
        .prepare_cached("SELECT key_deleted FROM uploads WHERE upload_id = ?1")?
        .query_row([upload_id], |r| r.get(0))?)
}

impl Store {
    pub async fn create_upload(
        &self,
        bucket: &Bucket,
        key: &str,
        meta: ObjectMeta,
        checksum: Option<(String, ChecksumKind)>,
        initiator: String,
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
        let initiator_column = initiator.clone();
        let upload_id = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let seq = next_seq(&tx)?;
                let upload_id = format!("{seq:016x}{random:032x}");
                tx.execute(
                    "INSERT INTO uploads (upload_id, bucket_id, key, initiated_ms, content_type, \
                     headers, user_meta, tags, storage_class, checksum_algo, checksum_type, \
                     initiator) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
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
                        initiator_column,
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
            initiator,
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
        let blob_id = blob.id().to_owned();
        let size = blob.size;
        let etag = hex(&blob.md5);
        let lease = blob.install(self, &bucket.uuid).await?;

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
                let lease = lease;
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
                Ok(lease.commit(tx).map(|()| old))
            })
            .await;

        let old = match committed {
            Ok(Ok(old)) => old,
            Ok(Err(commit)) => {
                tracing::warn!(blob_id, error = %commit, "commit failed; new part blob left to GC");
                return Err(commit.into());
            }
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

    /// Deletes the upload and its parts, then unlinks the part blobs. The id is remembered in
    /// `aborted_uploads` until the bucket is deleted or [`Store::purge_aborted_uploads`] drops it,
    /// so a repeated abort succeeds meanwhile, as on AWS.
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
                match find_upload(&tx, bucket_id, &key_owned, &id) {
                    Err(StoreError::NoSuchUpload)
                        if was_aborted(&tx, bucket_id, &key_owned, &id)? =>
                    {
                        return Ok(Vec::new());
                    }
                    found => found?,
                };
                let blob_ids = {
                    let mut stmt =
                        tx.prepare("DELETE FROM parts WHERE upload_id = ?1 RETURNING blob_id")?;
                    stmt.query_map([&id], |r| r.get(0))?
                        .collect::<Result<Vec<String>, _>>()?
                };
                tx.execute("DELETE FROM uploads WHERE upload_id = ?1", [&id])?;
                tx.execute(
                    "INSERT INTO aborted_uploads (upload_id, bucket_id, key, aborted_ms) \
                     VALUES (?1, ?2, ?3, ?4)",
                    params![id, bucket_id, key_owned.as_bytes(), now_ms()],
                )?;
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

    /// Forgets uploads aborted strictly before `aborted_before`, oldest first, at most
    /// `ABORTED_UPLOAD_PURGE_BATCH` per call; returns how many. Call again while it returns that
    /// many. An abort of a forgotten id answers `NoSuchUpload` again.
    pub async fn purge_aborted_uploads(
        &self,
        aborted_before: SystemTime,
    ) -> Result<u64, StoreError> {
        let before_ms = to_ms(aborted_before);
        let purged = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let purged = tx.execute(
                    "DELETE FROM aborted_uploads WHERE upload_id IN \
                     (SELECT upload_id FROM aborted_uploads WHERE aborted_ms < ?1 \
                      ORDER BY aborted_ms LIMIT ?2)",
                    params![before_ms, ABORTED_UPLOAD_PURGE_BATCH],
                )?;
                tx.commit()?;
                Ok(purged as u64)
            })
            .await?;
        tracing::info!(purged, before_ms, "aborted upload tombstones purged");
        Ok(purged)
    }

    /// Uploads in `(key, upload id)` order, which is initiation order within a key. Uploads and
    /// common prefixes together are limited to `q.max_uploads`; rows are read in small batches
    /// and a common prefix is skipped without scanning its children.
    pub async fn list_uploads(
        &self,
        bucket: &Bucket,
        q: UploadListQuery,
    ) -> Result<UploadListPage, StoreError> {
        let mut page = UploadListPage {
            uploads: Vec::new(),
            common_prefixes: Vec::new(),
            is_truncated: false,
            next_key_marker: None,
            next_upload_id_marker: None,
        };
        let delimiter = q.delimiter.clone().filter(|d| !d.is_empty());
        let mut lower = match &q.key_marker {
            Some(marker) => {
                let cursor = start_after_cursor(&q.prefix, delimiter.as_deref(), marker);
                let upload_id = q
                    .upload_id_marker
                    .clone()
                    .filter(|_| !cursor.inclusive && cursor.bytes == marker.as_bytes());
                UploadLower { cursor, upload_id }
            }
            None => UploadLower {
                cursor: Cursor {
                    bytes: Vec::new(),
                    inclusive: true,
                },
                upload_id: None,
            },
        };
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let name = bucket.name.clone();
        let page = self
            .inner
            .db
            .read(move |conn| {
                let prefix = q.prefix.as_bytes();
                if lower.cursor.bytes.as_slice() < prefix {
                    lower = UploadLower {
                        cursor: Cursor {
                            bytes: prefix.to_vec(),
                            inclusive: true,
                        },
                        upload_id: None,
                    };
                }
                let upper = successor(prefix);
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                if q.max_uploads == 0 {
                    return Ok(page);
                }
                let max = q.max_uploads as usize;
                let mut emitted = 0usize;
                let mut last: Option<(String, Option<String>)> = None;
                'scan: loop {
                    let batch = ((emitted + 1) * 2).clamp(FIRST_UPLOAD_BATCH, MAX_UPLOAD_BATCH);
                    let rows = fetch_uploads(&tx, bucket_id, &lower, upper.as_deref(), batch)?;
                    let exhausted = rows.len() < batch;
                    let mut reseek = None;
                    for upload in rows {
                        let entry = match &delimiter {
                            Some(delim) => {
                                match find(&upload.key.as_bytes()[prefix.len()..], delim.as_bytes())
                                {
                                    Some(at) => UploadEntry::Prefix(
                                        upload.key[..prefix.len() + at + delim.len()].to_owned(),
                                    ),
                                    None => UploadEntry::Upload(Box::new(upload)),
                                }
                            }
                            None => UploadEntry::Upload(Box::new(upload)),
                        };
                        if emitted == max {
                            page.is_truncated = true;
                            break 'scan;
                        }
                        emitted += 1;
                        match entry {
                            UploadEntry::Upload(u) => {
                                lower = UploadLower {
                                    cursor: Cursor::after(&u.key),
                                    upload_id: Some(u.upload_id.clone()),
                                };
                                last = Some((u.key.clone(), Some(u.upload_id.clone())));
                                page.uploads.push(*u);
                            }
                            UploadEntry::Prefix(cp) => {
                                let next = successor(cp.as_bytes())
                                    .ok_or(StoreError::InvalidContinuationToken)?;
                                last = Some((cp.clone(), None));
                                page.common_prefixes.push(cp);
                                reseek = Some(next);
                                break;
                            }
                        }
                    }
                    match reseek {
                        Some(bytes) => {
                            lower = UploadLower {
                                cursor: Cursor {
                                    bytes,
                                    inclusive: true,
                                },
                                upload_id: None,
                            };
                        }
                        None if exhausted => break,
                        None => {}
                    }
                }
                if let Some((key, id)) = last {
                    page.next_key_marker = Some(key);
                    page.next_upload_id_marker = id;
                }
                Ok(page)
            })
            .await?;
        tracing::debug!(
            bucket = %name,
            uploads = page.uploads.len(),
            common_prefixes = page.common_prefixes.len(),
            truncated = page.is_truncated,
            "listed multipart uploads"
        );
        Ok(page)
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
                if max == 0 {
                    return Ok((upload, Vec::new(), false));
                }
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

    /// Reads upload metadata and part metadata with their blob identities in one snapshot.
    pub async fn completion_parts(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
        max: u32,
    ) -> Result<(Upload, Vec<(PartInfo, String)>), StoreError> {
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
                let parts = tx
                    .prepare_cached(&format!(
                        "SELECT {PART_COLUMNS}, blob_id FROM parts WHERE upload_id = ?1 \
                         AND part_number > 0 ORDER BY part_number LIMIT ?2"
                    ))?
                    .query_map(params![id, max], |r| Ok((part_from_row(r)?, r.get(6)?)))?
                    .collect::<Result<_, _>>()?;
                Ok((upload, parts))
            })
            .await
    }

    /// The version `sel` names and where its part `part_number` lies; `None` if it has no such
    /// part. A single-blob object has one part, the whole object.
    pub async fn head_part(
        &self,
        bucket: &Bucket,
        key: &str,
        sel: &VersionSelector,
        part_number: u32,
    ) -> Result<(ObjectVersion, Option<PartLocation>), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let sel = sel.clone();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let (version, stored) = resolve_object(&tx, bucket_id, &key, &sel)?;
                if version.parts_count.is_none() {
                    let location = (part_number == 1).then_some(PartLocation {
                        range: 0..version.size,
                        checksum: None,
                    });
                    return Ok((version, location));
                }
                let location = tx
                    .prepare_cached(
                        "SELECT offset, size, checksum_value FROM version_parts \
                         WHERE seq = ?1 AND part_number = ?2",
                    )?
                    .query_row(params![stored.seq, part_number], |r| {
                        let offset: i64 = r.get(0)?;
                        let size: i64 = r.get(1)?;
                        let start = offset.max(0) as u64;
                        Ok(PartLocation {
                            range: start..start + size.max(0) as u64,
                            checksum: r.get(2)?,
                        })
                    })
                    .optional()?;
                Ok((version, location))
            })
            .await
    }

    /// Up to `max` parts of the version `sel` names numbered above `after`, in order; the
    /// flag says whether more follow. Empty for a single-blob object.
    pub async fn object_parts(
        &self,
        bucket: &Bucket,
        key: &str,
        sel: &VersionSelector,
        after: u32,
        max: u32,
    ) -> Result<(ObjectVersion, Vec<ObjectPartInfo>, bool), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let sel = sel.clone();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let (version, stored) = resolve_object(&tx, bucket_id, &key, &sel)?;
                if version.parts_count.is_none() || max == 0 {
                    return Ok((version, Vec::new(), false));
                }
                let mut parts = tx
                    .prepare_cached(
                        "SELECT part_number, size, checksum_value FROM version_parts \
                         WHERE seq = ?1 AND part_number > ?2 ORDER BY part_number LIMIT ?3",
                    )?
                    .query_map(params![stored.seq, after, i64::from(max) + 1], |r| {
                        let size: i64 = r.get(1)?;
                        Ok(ObjectPartInfo {
                            part_number: r.get(0)?,
                            size: size.max(0) as u64,
                            checksum: r.get(2)?,
                        })
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                let truncated = parts.len() > max as usize;
                parts.truncate(max as usize);
                Ok((version, parts, truncated))
            })
            .await
    }

    /// Turns the upload into the latest version of its key in one transaction: the listed parts
    /// are checked against the stored ones, the write condition is applied, the version and its
    /// part manifest are inserted and the upload is deleted. No bytes are copied. Unlisted part
    /// blobs and the replaced version's blobs are freed after the commit. Call
    /// [`Self::complete_upload_from_snapshot`] when completion metadata depends on a prior read.
    pub async fn complete_upload(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
        completion: Completion,
    ) -> Result<Written, StoreError> {
        self.complete_upload_inner(bucket, key, upload_id, completion, None)
            .await
    }

    /// Completes only if each listed part still refers to the blob used to validate it.
    /// `blob_ids` must follow the order of `completion.parts`.
    pub async fn complete_upload_from_snapshot(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
        completion: Completion,
        blob_ids: Vec<String>,
    ) -> Result<Written, StoreError> {
        self.complete_upload_inner(bucket, key, upload_id, completion, Some(blob_ids))
            .await
    }

    async fn complete_upload_inner(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
        completion: Completion,
        blob_ids: Option<Vec<String>>,
    ) -> Result<Written, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key_owned = key.to_owned();
        let id = upload_id.to_owned();
        let ids = self.inner.version_ids.clone();
        let (version, unlisted, removed) = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let state = bucket_state(&tx, bucket_id, &uuid)?;
                let upload = find_upload(&tx, bucket_id, &key_owned, &id)?;
                let mut stored = stored_parts(&tx, &id)?;
                let listed = &completion.parts;
                if listed.windows(2).any(|w| w[0].0 >= w[1].0) {
                    return Err(StoreError::InvalidPartOrder);
                }
                check_listed_parts(
                    listed,
                    &stored,
                    completion.min_part_size,
                    blob_ids.as_deref(),
                )?;
                let key_bytes = key_owned.as_bytes();
                check_condition(&tx, bucket_id, key_bytes, &completion.cond)?;
                if completion.cond == WriteCondition::IfAbsent && key_deleted(&tx, &id)? {
                    return Err(StoreError::ConditionalRequestConflict);
                }

                let seq = next_seq(&tx)?;
                let mut offset = 0u64;
                {
                    let mut insert = tx.prepare_cached(
                        "INSERT INTO version_parts (seq, part_number, offset, size, etag, \
                         blob_id, checksum_value) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    )?;
                    for (number, _) in listed {
                        let part = stored.remove(number).ok_or(StoreError::InvalidPart)?;
                        insert.execute(params![
                            seq,
                            number,
                            offset as i64,
                            part.size as i64,
                            part.etag,
                            part.blob_id,
                            part.checksum,
                        ])?;
                        offset += part.size;
                    }
                }
                let parts_count = listed.len() as u32;
                let meta = ObjectMeta {
                    checksum: completion.checksum,
                    ..upload.meta
                };
                let last_modified_ms = upload
                    .initiated
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as i64);
                let pushed = push_version(
                    &tx,
                    &ids,
                    state,
                    VersionRow {
                        bucket_id,
                        key: key_bytes,
                        seq,
                        size: offset,
                        etag: &completion.etag,
                        blob_id: None,
                        last_modified_ms,
                        meta: &meta,
                        parts_count: Some(parts_count),
                        upload_id: Some(&id),
                        is_delete_marker: false,
                    },
                )?;
                tx.execute("DELETE FROM parts WHERE upload_id = ?1", [&id])?;
                tx.execute("DELETE FROM uploads WHERE upload_id = ?1", [&id])?;
                tx.commit()?;
                let version = Written {
                    versioning: pushed.state,
                    version: ObjectVersion {
                        key: key_owned,
                        version_id: pushed.version_id,
                        size: offset,
                        etag: completion.etag,
                        last_modified: from_ms(last_modified_ms),
                        meta,
                        parts_count: Some(parts_count),
                        is_latest: true,
                        is_delete_marker: false,
                    },
                };
                let unlisted: Vec<String> = stored.into_values().map(|p| p.blob_id).collect();
                Ok((version, unlisted, pushed.removed))
            })
            .await?;
        for blob_id in &unlisted {
            self.unlink_blob(&bucket.uuid, blob_id).await;
        }
        if let Some(removed) = removed {
            self.release(&bucket.uuid, removed).await;
        }
        tracing::debug!(
            bucket = %bucket.name,
            key,
            upload_id,
            version_id = version.version.version_id,
            parts = version.version.parts_count,
            size = version.version.size,
            unlisted = unlisted.len(),
            "multipart upload completed"
        );
        Ok(version)
    }

    /// The version a previous Complete of `upload_id` produced from exactly the listed `parts`,
    /// for a retried Complete; `None` if no version of the upload is left or it was completed
    /// from other parts. Reads the committed version and its part manifest only.
    pub async fn retried_completion(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
        parts: &[(u32, String)],
    ) -> Result<Option<ObjectVersion>, StoreError> {
        let Some((version, completed)) = self.completed(bucket, key, upload_id).await? else {
            return Ok(None);
        };
        Ok((completed == parts).then_some(version))
    }

    /// The version of `key` produced by `upload_id`, current or not, with its manifest's
    /// `(part number, ETag)` list.
    async fn completed(
        &self,
        bucket: &Bucket,
        key: &str,
        upload_id: &str,
    ) -> Result<Option<(ObjectVersion, Vec<(u32, String)>)>, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let id = upload_id.to_owned();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let found = tx
                    .prepare_cached(&format!(
                        "SELECT {COLUMNS} FROM versions INDEXED BY versions_upload \
                         WHERE upload_id = ?3 AND bucket_id = ?1 AND key = ?2"
                    ))?
                    .query_row(params![bucket_id, key.as_bytes(), id], |r| {
                        from_row(&key, r)
                    })
                    .optional()?;
                let Some((version, stored)) = found else {
                    return Ok(None);
                };
                let parts = tx
                    .prepare_cached(
                        "SELECT part_number, etag FROM version_parts \
                         WHERE seq = ?1 ORDER BY part_number",
                    )?
                    .query_map([stored.seq], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Some((version, parts)))
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::open::StoreOptions;

    #[tokio::test]
    async fn completion_rejects_a_replaced_part_from_an_old_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
        let bucket = store.create_bucket("bucket").await.unwrap();
        let id = store
            .create_upload(&bucket, "key", ObjectMeta::default(), None, "root".into())
            .await
            .unwrap()
            .upload_id;
        let upload = || async {
            let mut writer = store.begin_blob().await.unwrap();
            writer.write(b"ordinary part data").await.unwrap();
            store
                .upload_part(
                    &bucket,
                    "key",
                    &id,
                    1,
                    NewPart {
                        blob: writer.finish().await.unwrap(),
                        checksum: None,
                        crc64nvme: "same-checksum".into(),
                    },
                )
                .await
                .unwrap()
        };
        upload().await;
        let (_, parts) = store
            .completion_parts(&bucket, "key", &id, 1)
            .await
            .unwrap();
        let (part, blob_id) = &parts[0];
        let replacement = upload().await;
        assert_eq!(replacement.etag, part.etag);
        let completion = Completion {
            parts: vec![(part.part_number, part.etag.clone())],
            etag: "object-etag".into(),
            checksum: None,
            cond: WriteCondition::Always,
            min_part_size: 0,
        };
        let result = store
            .complete_upload_from_snapshot(
                &bucket,
                "key",
                &id,
                completion.clone(),
                vec![blob_id.clone()],
            )
            .await;
        assert!(matches!(result, Err(StoreError::InvalidPart)), "{result:?}");

        let (_, parts) = store
            .completion_parts(&bucket, "key", &id, 1)
            .await
            .unwrap();
        let (_, current_blob_id) = &parts[0];
        store
            .complete_upload_from_snapshot(
                &bucket,
                "key",
                &id,
                completion,
                vec![current_blob_id.clone()],
            )
            .await
            .unwrap();
    }
}
