use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::io::ErrorKind;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};

use crate::blob::{PendingBlob, blob_path, blocking};
use crate::bucket::{Bucket, Versioning, bucket_state, ensure_bucket, now_ms};
use crate::error::StoreError;
use crate::open::Store;
use crate::reader::{ManifestPart, ObjectReader, VersionRef};
use crate::version_id::{NULL_VERSION_ID, VersionIdKey};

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
    pub is_latest: bool,
    pub is_delete_marker: bool,
}

/// A version a write created, and the bucket's versioning state its write transaction read.
#[derive(Clone, Debug)]
pub struct Written {
    pub version: ObjectVersion,
    pub versioning: Versioning,
}

/// Which version of a key a request addresses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersionSelector {
    Latest,
    Null,
    Id { seq: i64, id: String },
}

impl VersionSelector {
    pub fn is_explicit(&self) -> bool {
        *self != Self::Latest
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Deletion {
    /// Simple delete in an Unversioned bucket.
    Plain { existed: bool },
    /// Simple delete in an Enabled (`<id>`) or Suspended (`null`) bucket.
    MarkerCreated { version_id: String },
    /// Delete of a version named by `versionId`.
    VersionRemoved {
        version_id: String,
        found: bool,
        was_marker: bool,
    },
}

const GET_ATTEMPTS: usize = 8;

pub(crate) const COLUMNS: &str = "version_id, size, etag, blob_id, last_modified_ms, content_type, \
                       headers, user_meta, checksum_algo, checksum_value, checksum_type, \
                       storage_class, tags, parts_count, seq, is_latest, is_delete_marker";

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
        is_latest: row.get(15)?,
        is_delete_marker: row.get(16)?,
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

/// The version `sel` names, delete markers included.
pub(crate) fn find_version(
    conn: &Connection,
    bucket_id: i64,
    key: &str,
    sel: &VersionSelector,
) -> rusqlite::Result<Option<(ObjectVersion, Stored)>> {
    let select = |filter: &str| {
        conn.prepare_cached(&format!(
            "SELECT {COLUMNS} FROM versions WHERE bucket_id = ?1 AND key = ?2 {filter}"
        ))
    };
    let key_bytes = key.as_bytes();
    match sel {
        VersionSelector::Latest => select("ORDER BY seq DESC LIMIT 1")?
            .query_row(params![bucket_id, key_bytes], |r| from_row(key, r))
            .optional(),
        VersionSelector::Null => select("AND version_id = 'null'")?
            .query_row(params![bucket_id, key_bytes], |r| from_row(key, r))
            .optional(),
        VersionSelector::Id { seq, id } => Ok(select("AND seq = ?3")?
            .query_row(params![bucket_id, key_bytes, seq], |r| from_row(key, r))
            .optional()?
            .filter(|(version, _)| version.version_id == *id)),
    }
}

/// The version `sel` names for a read: a missing row is `NoSuchKey` for the latest version and
/// `NoSuchVersion` for an explicit one; a delete marker is `DeleteMarker`.
pub(crate) fn resolve_object(
    conn: &Connection,
    bucket_id: i64,
    key: &str,
    sel: &VersionSelector,
) -> Result<(ObjectVersion, Stored), StoreError> {
    match find_version(conn, bucket_id, key, sel)? {
        Some((version, _)) if version.is_delete_marker => Err(StoreError::DeleteMarker {
            version_id: version.version_id,
            last_modified: version.last_modified,
            explicit: sel.is_explicit(),
        }),
        Some(found) => Ok(found),
        None if sel.is_explicit() => Err(StoreError::NoSuchVersion),
        None => Err(StoreError::NoSuchKey),
    }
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

/// Fails the write unless `cond` holds for the current latest version of the key; a latest
/// delete marker counts as absent.
pub(crate) fn check_condition(
    tx: &Transaction<'_>,
    bucket_id: i64,
    key: &[u8],
    cond: &WriteCondition,
) -> Result<(), StoreError> {
    if *cond == WriteCondition::Always {
        return Ok(());
    }
    let current: Option<(String, bool)> = tx
        .query_row(
            "SELECT etag, is_delete_marker FROM versions WHERE bucket_id = ?1 AND key = ?2 \
             ORDER BY seq DESC LIMIT 1",
            params![bucket_id, key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let current = current.and_then(|(etag, marker)| (!marker).then_some(etag));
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

struct DeletedRow {
    removed: Removed,
    was_marker: bool,
    was_latest: bool,
}

/// Deletes one version row and its `version_parts` rows; `is_latest` of other rows is untouched.
fn delete_row(
    tx: &Transaction<'_>,
    bucket_id: i64,
    key: &[u8],
    seq: i64,
) -> Result<Option<DeletedRow>, StoreError> {
    let deleted: Option<(Option<String>, Option<u32>, bool, bool)> = tx
        .prepare_cached(
            "DELETE FROM versions WHERE bucket_id = ?1 AND key = ?2 AND seq = ?3 \
             RETURNING blob_id, parts_count, is_delete_marker, is_latest",
        )?
        .query_row(params![bucket_id, key, seq], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .optional()?;
    let Some((blob_id, parts_count, was_marker, was_latest)) = deleted else {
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
    Ok(Some(DeletedRow {
        removed: Removed { seq, blob_ids },
        was_marker,
        was_latest,
    }))
}

fn set_first_row_latest(
    tx: &Transaction<'_>,
    bucket_id: i64,
    key: &[u8],
    is_latest: bool,
) -> Result<(), StoreError> {
    tx.prepare_cached(
        "UPDATE versions SET is_latest = ?3 WHERE bucket_id = ?1 AND key = ?2 AND seq = \
         (SELECT seq FROM versions WHERE bucket_id = ?1 AND key = ?2 ORDER BY seq DESC LIMIT 1)",
    )?
    .execute(params![bucket_id, key, is_latest])?;
    Ok(())
}

/// Permanently deletes version `seq` of the key; if it was the latest, the key's next newest
/// row becomes the latest. The flag says whether the removed row was a delete marker.
pub(crate) fn remove_version(
    tx: &Transaction<'_>,
    bucket_id: i64,
    key: &[u8],
    seq: i64,
) -> Result<Option<(Removed, bool)>, StoreError> {
    let Some(deleted) = delete_row(tx, bucket_id, key, seq)? else {
        return Ok(None);
    };
    if deleted.was_latest {
        set_first_row_latest(tx, bucket_id, key, true)?;
    }
    Ok(Some((deleted.removed, deleted.was_marker)))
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
    pub is_delete_marker: bool,
}

pub(crate) struct Pushed {
    pub version_id: String,
    pub removed: Option<Removed>,
    pub state: Versioning,
}

/// Inserts `row` as the new latest version of its key. In the Unversioned and Suspended states
/// the key's `null` version is deleted first and returned, its blobs to be freed after commit.
pub(crate) fn push_version(
    tx: &Transaction<'_>,
    ids: &VersionIdKey,
    state: Versioning,
    row: VersionRow<'_>,
) -> Result<Pushed, StoreError> {
    let (version_id, removed) = match state {
        Versioning::Enabled => (ids.new_version_id(row.seq), None),
        Versioning::Unversioned | Versioning::Suspended => {
            let null_seq: Option<i64> = tx
                .prepare_cached(
                    "SELECT seq FROM versions WHERE bucket_id = ?1 AND key = ?2 \
                     AND version_id = 'null'",
                )?
                .query_row(params![row.bucket_id, row.key], |r| r.get(0))
                .optional()?;
            let removed = match null_seq {
                Some(seq) => delete_row(tx, row.bucket_id, row.key, seq)?.map(|d| d.removed),
                None => None,
            };
            (NULL_VERSION_ID.to_owned(), removed)
        }
    };
    set_first_row_latest(tx, row.bucket_id, row.key, false)?;
    insert_version(tx, &row, &version_id)?;
    Ok(Pushed {
        version_id,
        removed,
        state,
    })
}

fn insert_version(
    tx: &Transaction<'_>,
    row: &VersionRow<'_>,
    version_id: &str,
) -> Result<(), StoreError> {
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
        "INSERT INTO versions (bucket_id, key, seq, version_id, is_latest, is_delete_marker, \
         size, etag, blob_id, last_modified_ms, content_type, headers, user_meta, checksum_algo, \
         checksum_value, checksum_type, storage_class, tags, parts_count, upload_id) \
         VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, \
         ?18, ?19)",
    )?
    .execute(params![
        row.bucket_id,
        row.key,
        row.seq,
        version_id,
        row.is_delete_marker,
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

/// Applies one delete request inside the caller's transaction.
fn delete_version(
    tx: &Transaction<'_>,
    ids: &VersionIdKey,
    bucket_id: i64,
    state: Versioning,
    key: &str,
    sel: &VersionSelector,
) -> Result<(Deletion, Option<Removed>), StoreError> {
    let remove = |sel: &VersionSelector| -> Result<Option<(Removed, bool)>, StoreError> {
        match find_version(tx, bucket_id, key, sel)? {
            Some((_, stored)) => remove_version(tx, bucket_id, key.as_bytes(), stored.seq),
            None => Ok(None),
        }
    };
    match (sel, state) {
        (VersionSelector::Latest, Versioning::Unversioned) => {
            let removed = remove(&VersionSelector::Null)?;
            let existed = removed.is_some();
            Ok((Deletion::Plain { existed }, removed.map(|(r, _)| r)))
        }
        (VersionSelector::Latest, Versioning::Enabled | Versioning::Suspended) => {
            let meta = ObjectMeta::default();
            let pushed = push_version(
                tx,
                ids,
                state,
                VersionRow {
                    bucket_id,
                    key: key.as_bytes(),
                    seq: next_seq(tx)?,
                    size: 0,
                    etag: "",
                    blob_id: None,
                    last_modified_ms: now_ms(),
                    meta: &meta,
                    parts_count: None,
                    upload_id: None,
                    is_delete_marker: true,
                },
            )?;
            let deletion = Deletion::MarkerCreated {
                version_id: pushed.version_id,
            };
            Ok((deletion, pushed.removed))
        }
        (VersionSelector::Null | VersionSelector::Id { .. }, _) => {
            let removed = remove(sel)?;
            let version_id = match sel {
                VersionSelector::Id { id, .. } => id.clone(),
                _ => NULL_VERSION_ID.to_owned(),
            };
            let deletion = Deletion::VersionRemoved {
                version_id,
                found: removed.is_some(),
                was_marker: removed.as_ref().is_some_and(|(_, marker)| *marker),
            };
            Ok((deletion, removed.map(|(r, _)| r)))
        }
    }
}

/// Records on the key's in-progress uploads that the key was deleted after they were created: a
/// completion with `If-None-Match: *` then conflicts.
fn mark_uploads_key_deleted(
    tx: &Transaction<'_>,
    bucket_id: i64,
    key: &[u8],
) -> Result<(), StoreError> {
    tx.prepare_cached(
        "UPDATE uploads SET key_deleted = 1 \
         WHERE bucket_id = ?1 AND key = ?2 AND key_deleted = 0",
    )?
    .execute(params![bucket_id, key])?;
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
    Single(ObjectVersion, i64, String),
    Parts(ObjectVersion, i64, Vec<ManifestPart>),
}

impl Store {
    /// Which version a request's `versionId` addresses: `null`, or a well-formed id decoded to a
    /// `seq`; a malformed id is `InvalidVersionId`. A decoded `seq` no write issued (`≤ 0`
    /// included) names no row and answers like any other unknown id.
    pub fn version_selector(
        &self,
        version_id: Option<&str>,
    ) -> Result<VersionSelector, StoreError> {
        match version_id {
            None => Ok(VersionSelector::Latest),
            Some(NULL_VERSION_ID) => Ok(VersionSelector::Null),
            Some(id) => self
                .inner
                .version_ids
                .version_seq(id)
                .map(|seq| VersionSelector::Id {
                    seq,
                    id: id.to_owned(),
                })
                .ok_or(StoreError::InvalidVersionId),
        }
    }

    pub async fn put_object(
        &self,
        bucket: &Bucket,
        key: &str,
        blob: PendingBlob,
        meta: ObjectMeta,
    ) -> Result<ObjectVersion, StoreError> {
        self.put_object_if(bucket, key, blob, meta, WriteCondition::Always)
            .await
            .map(|written| written.version)
    }

    pub async fn put_object_if(
        &self,
        bucket: &Bucket,
        key: &str,
        blob: PendingBlob,
        meta: ObjectMeta,
        cond: WriteCondition,
    ) -> Result<Written, StoreError> {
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
        let ids = self.inner.version_ids.clone();
        let committed = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let state = bucket_state(&tx, bucket_id, &bucket_uuid)?;
                check_condition(&tx, bucket_id, &key_bytes, &cond)?;
                let seq = next_seq(&tx)?;
                let pushed = push_version(
                    &tx,
                    &ids,
                    state,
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
                        is_delete_marker: false,
                    },
                )?;
                Ok(tx.commit().map(|()| pushed))
            })
            .await;

        let Pushed {
            version_id,
            removed,
            state,
        } = match committed {
            Ok(Ok(pushed)) => pushed,
            Ok(Err(commit)) => {
                tracing::warn!(blob_id, error = %commit, "commit failed; new blob left to GC");
                return Err(commit.into());
            }
            Err(e) => {
                self.unlink_blob(&bucket.uuid, &blob_id).await;
                return Err(e);
            }
        };
        if let Some(removed) = removed {
            self.release(&bucket.uuid, removed).await;
        }
        tracing::debug!(bucket = %bucket.name, key, size, blob_id, version_id, "object put");
        Ok(Written {
            version: ObjectVersion {
                key: key.to_owned(),
                version_id,
                size,
                etag,
                last_modified: from_ms(last_modified_ms),
                meta,
                parts_count: None,
                is_latest: true,
                is_delete_marker: false,
            },
            versioning: state,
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
        sel: &VersionSelector,
    ) -> Result<ObjectVersion, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let sel = sel.clone();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                resolve_object(&tx, bucket_id, &key, &sel).map(|(v, _)| v)
            })
            .await
    }

    pub async fn get_object(
        &self,
        bucket: &Bucket,
        key: &str,
        sel: &VersionSelector,
    ) -> Result<(ObjectVersion, ObjectReader), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let sel = sel.clone();
        let data_dir = self.inner.data_dir.clone();
        let pins = self.inner.pins.clone();
        let (version, reader) = self
            .inner
            .db
            .read(move |conn| {
                // A concurrent overwrite or delete may free the bytes between reading the row
                // and opening them; each retry reads the row in a fresh snapshot.
                let mut missing: Option<(String, i64, String)> = None;
                for _ in 0..GET_ATTEMPTS {
                    let found = {
                        let tx = conn.transaction()?;
                        ensure_bucket(&tx, bucket_id, &uuid)?;
                        let (version, stored) = resolve_object(&tx, bucket_id, &key, &sel)?;
                        if version.parts_count.is_some() {
                            let parts = manifest(&tx, stored.seq)?;
                            Found::Parts(version, stored.seq, parts)
                        } else {
                            let blob_id = stored.blob_id.ok_or_else(|| {
                                std::io::Error::other("single-blob version has no blob id")
                            })?;
                            Found::Single(version, stored.seq, blob_id)
                        }
                    };
                    match found {
                        Found::Single(version, seq, blob_id) => {
                            if missing
                                .as_ref()
                                .is_some_and(|(missed, ..)| *missed == blob_id)
                            {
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
                                    missing = Some((blob_id, seq, version.version_id))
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
                    Some((blob_id, seq, version_id)) => {
                        tracing::error!(
                            bucket_id,
                            bucket_uuid = %uuid,
                            key,
                            seq,
                            version_id,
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
        sel: &VersionSelector,
        tags: BTreeMap<String, String>,
    ) -> Result<ObjectVersion, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let key = key.to_owned();
        let sel = sel.clone();
        let tags_json = to_json(&tags)?;
        let version = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let (mut version, stored) = resolve_object(&tx, bucket_id, &key, &sel)?;
                tx.execute(
                    "UPDATE versions SET tags = ?4 WHERE bucket_id = ?1 AND key = ?2 AND seq = ?3",
                    params![bucket_id, key.as_bytes(), stored.seq, tags_json],
                )?;
                tx.commit()?;
                version.meta.tags = tags;
                Ok(version)
            })
            .await?;
        tracing::debug!(
            bucket = %bucket.name,
            key = version.key,
            version_id = version.version_id,
            "object tags set"
        );
        Ok(version)
    }

    pub async fn delete_object(
        &self,
        bucket: &Bucket,
        key: &str,
        sel: &VersionSelector,
    ) -> Result<Deletion, StoreError> {
        let deletion = self
            .apply_deletes(bucket, vec![(key.to_owned(), sel.clone())])
            .await?
            .remove(0);
        tracing::debug!(bucket = %bucket.name, key, ?deletion, "object deleted");
        Ok(deletion)
    }

    /// Applies every delete in one write transaction, then frees the blobs. Result `i` is for
    /// target `i`, each seeing the effect of the ones before it.
    pub async fn delete_objects(
        &self,
        bucket: &Bucket,
        targets: Vec<(String, VersionSelector)>,
    ) -> Result<Vec<Deletion>, StoreError> {
        let deletions = self.apply_deletes(bucket, targets).await?;
        tracing::debug!(bucket = %bucket.name, count = deletions.len(), "objects deleted");
        Ok(deletions)
    }

    async fn apply_deletes(
        &self,
        bucket: &Bucket,
        targets: Vec<(String, VersionSelector)>,
    ) -> Result<Vec<Deletion>, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let ids = self.inner.version_ids.clone();
        let results: Vec<(Deletion, Option<Removed>)> = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let state = bucket_state(&tx, bucket_id, &uuid)?;
                let results = targets
                    .iter()
                    .map(|(key, sel)| {
                        let result = delete_version(&tx, &ids, bucket_id, state, key, sel)?;
                        mark_uploads_key_deleted(&tx, bucket_id, key.as_bytes())?;
                        Ok(result)
                    })
                    .collect::<Result<Vec<_>, StoreError>>()?;
                tx.commit()?;
                Ok(results)
            })
            .await?;
        let mut deletions = Vec::with_capacity(results.len());
        for (deletion, removed) in results {
            if let Some(removed) = removed {
                self.release(&bucket.uuid, removed).await;
            }
            deletions.push(deletion);
        }
        Ok(deletions)
    }

    /// Number of violations of the version invariant across all keys. Test instrumentation:
    /// it scans every version row.
    #[doc(hidden)]
    pub async fn version_invariant_violations(&self) -> Result<u64, StoreError> {
        self.inner
            .db
            .read(|conn| {
                let count: i64 = conn.query_row(
                    "SELECT \
                     (SELECT COUNT(*) FROM (SELECT 1 FROM versions GROUP BY bucket_id, key \
                        HAVING SUM(is_latest) != 1 OR SUM(version_id = 'null') > 1)) \
                     + (SELECT COUNT(*) FROM versions v WHERE is_latest = 1 AND EXISTS \
                        (SELECT 1 FROM versions w WHERE w.bucket_id = v.bucket_id \
                         AND w.key = v.key AND w.seq > v.seq)) \
                     + (SELECT COUNT(*) FROM versions WHERE is_delete_marker = 1 \
                        AND (blob_id IS NOT NULL OR parts_count IS NOT NULL)) \
                     + (SELECT COUNT(*) FROM versions WHERE is_delete_marker = 0 \
                        AND (blob_id IS NULL) = (parts_count IS NULL)) \
                     + (SELECT COUNT(*) FROM version_parts \
                        WHERE seq NOT IN (SELECT seq FROM versions))",
                    [],
                    |r| r.get(0),
                )?;
                Ok(count.max(0) as u64)
            })
            .await
    }
}
