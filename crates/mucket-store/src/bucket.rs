use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::ErrorKind;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::types::Type;
use rusqlite::{Connection, ErrorCode, OptionalExtension, Row, TransactionBehavior, params};

use crate::blob::blocking;
use crate::error::StoreError;
use crate::object::to_json;
use crate::open::Store;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Versioning {
    Unversioned,
    Enabled,
    Suspended,
}

impl Versioning {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unversioned => "unversioned",
            Self::Enabled => "enabled",
            Self::Suspended => "suspended",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "unversioned" => Some(Self::Unversioned),
            "enabled" => Some(Self::Enabled),
            "suspended" => Some(Self::Suspended),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublicAccessBlock {
    pub block_public_acls: bool,
    pub ignore_public_acls: bool,
    pub block_public_policy: bool,
    pub restrict_public_buckets: bool,
}

impl PublicAccessBlock {
    pub const ALL: Self = Self {
        block_public_acls: true,
        ignore_public_acls: true,
        block_public_policy: true,
        restrict_public_buckets: true,
    };

    fn to_bits(self) -> i64 {
        i64::from(self.block_public_acls)
            | i64::from(self.ignore_public_acls) << 1
            | i64::from(self.block_public_policy) << 2
            | i64::from(self.restrict_public_buckets) << 3
    }

    fn from_bits(bits: i64) -> Option<Self> {
        (0..16).contains(&bits).then_some(Self {
            block_public_acls: bits & 1 != 0,
            ignore_public_acls: bits & 2 != 0,
            block_public_policy: bits & 4 != 0,
            restrict_public_buckets: bits & 8 != 0,
        })
    }
}

#[derive(Clone, Debug)]
pub struct Bucket {
    pub id: i64,
    pub uuid: String,
    pub name: String,
    pub created: SystemTime,
    /// Versioning state as of the read that produced this handle.
    pub versioning: Versioning,
    /// Bucket policy document as of the read.
    pub policy: Option<Arc<str>>,
    /// Public access block configuration as of the read.
    pub public_access_block: Option<PublicAccessBlock>,
}

const COLUMNS: &str = "id, uuid, name, created_ms, versioning, policy, public_access_block";

fn versioning_at(row: &Row<'_>, idx: usize) -> rusqlite::Result<Versioning> {
    let s: String = row.get(idx)?;
    Versioning::parse(&s).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            idx,
            Type::Text,
            format!("unknown versioning state {s:?}").into(),
        )
    })
}

fn from_row(row: &Row<'_>) -> rusqlite::Result<Bucket> {
    let created_ms: i64 = row.get(3)?;
    Ok(Bucket {
        id: row.get(0)?,
        uuid: row.get(1)?,
        name: row.get(2)?,
        created: UNIX_EPOCH + Duration::from_millis(created_ms.max(0) as u64),
        versioning: versioning_at(row, 4)?,
        policy: row.get::<_, Option<String>>(5)?.map(Arc::from),
        public_access_block: row
            .get::<_, Option<i64>>(6)?
            .map(|bits| {
                PublicAccessBlock::from_bits(bits).ok_or_else(|| {
                    rusqlite::Error::FromSqlConversionFailure(
                        6,
                        Type::Integer,
                        format!("invalid public access block {bits}").into(),
                    )
                })
            })
            .transpose()?,
    })
}

/// Fails with `NoSuchBucket` unless the bucket a handle was read as still exists.
/// Run it inside the transaction that uses the handle's id.
pub(crate) fn ensure_bucket(
    conn: &Connection,
    bucket_id: i64,
    uuid: &str,
) -> Result<(), StoreError> {
    let exists: bool = conn
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM buckets WHERE id = ?1 AND uuid = ?2)")?
        .query_row(params![bucket_id, uuid], |r| r.get(0))?;
    if exists {
        Ok(())
    } else {
        Err(StoreError::NoSuchBucket)
    }
}

/// The current versioning state of the bucket a handle was read as; `NoSuchBucket` if it is gone.
/// Run it inside the write transaction that depends on the state.
pub(crate) fn bucket_state(
    conn: &Connection,
    bucket_id: i64,
    uuid: &str,
) -> Result<Versioning, StoreError> {
    conn.prepare_cached("SELECT versioning FROM buckets WHERE id = ?1 AND uuid = ?2")?
        .query_row(params![bucket_id, uuid], |r| versioning_at(r, 0))
        .optional()?
        .ok_or(StoreError::NoSuchBucket)
}

/// The configuration columns a new bucket row starts with.
#[derive(Default)]
pub(crate) struct NewBucket {
    pub(crate) versioning: Option<Versioning>,
    pub(crate) public_access_block: Option<PublicAccessBlock>,
    pub(crate) policy: Option<String>,
    pub(crate) cors: Option<String>,
    pub(crate) website: Option<String>,
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

impl Store {
    pub async fn create_bucket(&self, name: &str) -> Result<Bucket, StoreError> {
        self.create_bucket_with(name, None).await
    }

    pub async fn create_bucket_with(
        &self,
        name: &str,
        public_access_block: Option<PublicAccessBlock>,
    ) -> Result<Bucket, StoreError> {
        self.insert_bucket(
            name,
            NewBucket {
                public_access_block,
                ..NewBucket::default()
            },
        )
        .await
    }

    /// One transaction: the row with its configuration columns, the blob directory and its 256
    /// prefix directories (fsynced), then the commit; the directory is removed when anything
    /// fails. `BucketAlreadyExists` when the name is taken.
    pub(crate) async fn insert_bucket(
        &self,
        name: &str,
        columns: NewBucket,
    ) -> Result<Bucket, StoreError> {
        let name = name.to_owned();
        let public_access_block = columns.public_access_block.map(PublicAccessBlock::to_bits);
        let versioning = columns.versioning.unwrap_or(Versioning::Unversioned);
        let NewBucket {
            policy,
            cors,
            website,
            ..
        } = columns;
        let uuid = uuid::Uuid::new_v4().to_string();
        let blobs = self.inner.data_dir.join("blobs");
        let fsync = self.inner.opts.fsync;
        let bucket = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let inserted = tx.execute(
                    "INSERT INTO buckets (uuid, name, created_ms, public_access_block, \
                     versioning, policy, cors, website) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        uuid,
                        name,
                        now_ms(),
                        public_access_block,
                        versioning.as_str(),
                        policy,
                        cors,
                        website
                    ],
                );
                match inserted {
                    Err(rusqlite::Error::SqliteFailure(e, _))
                        if e.code == ErrorCode::ConstraintViolation =>
                    {
                        return Err(StoreError::BucketAlreadyExists);
                    }
                    other => other?,
                };
                let bucket = tx.query_row(
                    &format!("SELECT {COLUMNS} FROM buckets WHERE id = last_insert_rowid()"),
                    [],
                    from_row,
                )?;
                let dir = blobs.join(&bucket.uuid);
                fs::create_dir(&dir)?;
                let finished = (|| -> Result<(), StoreError> {
                    for prefix in 0..=u8::MAX {
                        fs::create_dir(dir.join(format!("{prefix:02x}")))?;
                    }
                    if fsync {
                        File::open(&dir)?.sync_all()?;
                        File::open(&blobs)?.sync_all()?;
                    }
                    tx.commit()?;
                    Ok(())
                })();
                if let Err(e) = finished {
                    if let Err(rm) = fs::remove_dir_all(&dir) {
                        tracing::warn!(uuid = %bucket.uuid, error = %rm, "failed to remove blob dir of uncreated bucket");
                    }
                    return Err(e);
                }
                Ok(bucket)
            })
            .await?;
        tracing::info!(bucket = %bucket.name, uuid = %bucket.uuid, "bucket created");
        Ok(bucket)
    }

    pub async fn get_bucket(&self, name: &str) -> Result<Bucket, StoreError> {
        let name = name.to_owned();
        self.inner
            .db
            .read(move |conn| {
                conn.query_row(
                    &format!("SELECT {COLUMNS} FROM buckets WHERE name = ?1"),
                    [&name],
                    from_row,
                )
                .optional()?
                .ok_or(StoreError::NoSuchBucket)
            })
            .await
    }

    pub async fn bucket_tags(
        &self,
        bucket: &Bucket,
    ) -> Result<Option<BTreeMap<String, String>>, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        self.inner
            .db
            .read(move |conn| {
                let stored: Option<String> = conn
                    .query_row(
                        "SELECT tags FROM buckets WHERE id = ?1 AND uuid = ?2",
                        params![bucket_id, uuid],
                        |r| r.get(0),
                    )
                    .optional()?
                    .ok_or(StoreError::NoSuchBucket)?;
                stored
                    .map(|json| {
                        serde_json::from_str(&json).map_err(|e| {
                            rusqlite::Error::FromSqlConversionFailure(
                                0,
                                rusqlite::types::Type::Text,
                                Box::new(e),
                            )
                            .into()
                        })
                    })
                    .transpose()
            })
            .await
    }

    pub async fn set_bucket_tags(
        &self,
        bucket: &Bucket,
        tags: Option<BTreeMap<String, String>>,
    ) -> Result<(), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let tags = tags.as_ref().map(to_json).transpose()?;
        self.inner
            .db
            .write(move |conn| {
                let updated = conn.execute(
                    "UPDATE buckets SET tags = ?3 WHERE id = ?1 AND uuid = ?2",
                    params![bucket_id, uuid, tags],
                )?;
                if updated == 0 {
                    return Err(StoreError::NoSuchBucket);
                }
                Ok(())
            })
            .await?;
        tracing::debug!(bucket = %bucket.name, "bucket tags set");
        Ok(())
    }

    pub async fn set_bucket_policy(
        &self,
        bucket: &Bucket,
        policy: Option<String>,
    ) -> Result<(), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let present = policy.is_some();
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let updated = tx.execute(
                    "UPDATE buckets SET policy = ?3 WHERE id = ?1 AND uuid = ?2",
                    params![bucket_id, uuid, policy],
                )?;
                if updated == 0 {
                    return Err(StoreError::NoSuchBucket);
                }
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::info!(bucket = %bucket.name, present, "bucket policy set");
        Ok(())
    }

    pub async fn set_public_access_block(
        &self,
        bucket: &Bucket,
        config: Option<PublicAccessBlock>,
    ) -> Result<(), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let bits = config.map(PublicAccessBlock::to_bits);
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let updated = tx.execute(
                    "UPDATE buckets SET public_access_block = ?3 WHERE id = ?1 AND uuid = ?2",
                    params![bucket_id, uuid, bits],
                )?;
                if updated == 0 {
                    return Err(StoreError::NoSuchBucket);
                }
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::info!(bucket = %bucket.name, config = ?config, "bucket public access block set");
        Ok(())
    }

    pub async fn bucket_cors(&self, name: &str) -> Result<Option<String>, StoreError> {
        let name = name.to_owned();
        self.inner
            .db
            .read(move |conn| {
                conn.query_row("SELECT cors FROM buckets WHERE name = ?1", [&name], |r| {
                    r.get(0)
                })
                .optional()?
                .ok_or(StoreError::NoSuchBucket)
            })
            .await
    }

    pub async fn set_bucket_cors(
        &self,
        bucket: &Bucket,
        cors: Option<String>,
    ) -> Result<(), StoreError> {
        let present = cors.is_some();
        self.set_config_column(bucket, "cors", cors).await?;
        tracing::info!(bucket = %bucket.name, present, "bucket cors set");
        Ok(())
    }

    pub async fn bucket_website(&self, bucket: &Bucket) -> Result<Option<String>, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        self.inner
            .db
            .read(move |conn| {
                conn.query_row(
                    "SELECT website FROM buckets WHERE id = ?1 AND uuid = ?2",
                    params![bucket_id, uuid],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or(StoreError::NoSuchBucket)
            })
            .await
    }

    pub async fn set_bucket_website(
        &self,
        bucket: &Bucket,
        website: Option<String>,
    ) -> Result<(), StoreError> {
        let present = website.is_some();
        self.set_config_column(bucket, "website", website).await?;
        tracing::info!(bucket = %bucket.name, present, "bucket website set");
        Ok(())
    }

    pub async fn bucket_encryption(&self, bucket: &Bucket) -> Result<Option<String>, StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        self.inner
            .db
            .read(move |conn| {
                conn.query_row(
                    "SELECT encryption FROM buckets WHERE id = ?1 AND uuid = ?2",
                    params![bucket_id, uuid],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or(StoreError::NoSuchBucket)
            })
            .await
    }

    pub async fn set_bucket_encryption(
        &self,
        bucket: &Bucket,
        encryption: Option<String>,
    ) -> Result<(), StoreError> {
        let present = encryption.is_some();
        self.set_config_column(bucket, "encryption", encryption)
            .await?;
        tracing::info!(bucket = %bucket.name, present, "bucket encryption set");
        Ok(())
    }

    async fn set_config_column(
        &self,
        bucket: &Bucket,
        column: &'static str,
        document: Option<String>,
    ) -> Result<(), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let updated = tx.execute(
                    &format!("UPDATE buckets SET {column} = ?3 WHERE id = ?1 AND uuid = ?2"),
                    params![bucket_id, uuid, document],
                )?;
                if updated == 0 {
                    return Err(StoreError::NoSuchBucket);
                }
                tx.commit()?;
                Ok(())
            })
            .await
    }

    pub async fn set_bucket_versioning(
        &self,
        bucket: &Bucket,
        enabled: bool,
    ) -> Result<(), StoreError> {
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let state = if enabled {
            Versioning::Enabled
        } else {
            Versioning::Suspended
        };
        self.inner
            .db
            .write(move |conn| {
                let updated = conn.execute(
                    "UPDATE buckets SET versioning = ?3 WHERE id = ?1 AND uuid = ?2",
                    params![bucket_id, uuid, state.as_str()],
                )?;
                if updated == 0 {
                    return Err(StoreError::NoSuchBucket);
                }
                Ok(())
            })
            .await?;
        tracing::debug!(bucket = %bucket.name, versioning = state.as_str(), "bucket versioning set");
        Ok(())
    }

    pub async fn list_buckets(&self) -> Result<Vec<Bucket>, StoreError> {
        self.inner
            .db
            .read(|conn| {
                let mut stmt =
                    conn.prepare(&format!("SELECT {COLUMNS} FROM buckets ORDER BY name"))?;
                let rows = stmt.query_map([], from_row)?;
                Ok(rows.collect::<Result<Vec<_>, _>>()?)
            })
            .await
    }

    pub async fn delete_bucket(&self, name: &str) -> Result<(), StoreError> {
        let name = name.to_owned();
        let bucket = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let bucket = tx
                    .query_row(
                        &format!("SELECT {COLUMNS} FROM buckets WHERE name = ?1"),
                        [&name],
                        from_row,
                    )
                    .optional()?
                    .ok_or(StoreError::NoSuchBucket)?;
                let has_versions: bool = tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM versions WHERE bucket_id = ?1)",
                    [bucket.id],
                    |r| r.get(0),
                )?;
                if has_versions {
                    return Err(StoreError::BucketNotEmpty);
                }
                tx.execute(
                    "DELETE FROM parts WHERE upload_id IN \
                     (SELECT upload_id FROM uploads WHERE bucket_id = ?1)",
                    [bucket.id],
                )?;
                tx.execute("DELETE FROM uploads WHERE bucket_id = ?1", [bucket.id])?;
                tx.execute(
                    "DELETE FROM aborted_uploads WHERE bucket_id = ?1",
                    [bucket.id],
                )?;
                tx.execute("DELETE FROM buckets WHERE id = ?1", [bucket.id])?;
                tx.commit()?;
                Ok(bucket)
            })
            .await?;
        // Checked after the commit: a reader that pins later re-checks its version and finds the
        // bucket gone, so it never opens a part file of this directory.
        if self.inner.pins.pinned_buckets().contains(&bucket.uuid) {
            tracing::info!(bucket = %bucket.name, uuid = %bucket.uuid, "bucket deleted; blob dir still read, left for gc");
            return Ok(());
        }
        let dir = self.inner.data_dir.join("blobs").join(&bucket.uuid);
        let removed = blocking(move || match fs::remove_dir_all(dir) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        })
        .await;
        if let Err(e) = removed {
            tracing::warn!(bucket = %bucket.name, uuid = %bucket.uuid, error = %e, "failed to remove bucket blob dir; left for gc");
        }
        tracing::info!(bucket = %bucket.name, uuid = %bucket.uuid, "bucket deleted");
        Ok(())
    }
}
