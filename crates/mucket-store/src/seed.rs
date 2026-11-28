use std::fmt;

use rusqlite::{OptionalExtension, TransactionBehavior};

use crate::bucket::{NewBucket, PublicAccessBlock, Versioning, now_ms};
use crate::error::StoreError;
use crate::iam::{
    Document, MAX_ROLE_POLICY_CHARS, MAX_USER_POLICY_CHARS, NewRole, ROLE_POLICIES, USER_POLICIES,
    insert_access_key, insert_role, insert_user, upsert_policy,
};
use crate::open::Store;

/// What a `seed_*` call did: created the entity with all its parts, or found one of that name and
/// left it as it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seeded {
    Created,
    Exists,
}

#[derive(Clone, PartialEq, Eq)]
pub struct SeedKey {
    pub access_key_id: String,
    pub secret_key: String,
}

impl fmt::Debug for SeedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeedKey")
            .field("access_key_id", &self.access_key_id)
            .field("secret_key", &"<redacted>")
            .finish()
    }
}

/// An inline policy and the characters it counts toward its owner's quota
/// (`MAX_USER_POLICY_CHARS`, `MAX_ROLE_POLICY_CHARS`).
#[derive(Clone, PartialEq, Eq)]
pub struct SeedPolicy {
    pub name: String,
    pub document: String,
    pub counted_chars: usize,
}

impl fmt::Debug for SeedPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeedPolicy")
            .field("name", &self.name)
            .field("document", &Document(&self.document))
            .field("counted_chars", &self.counted_chars)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedUser {
    pub name: String,
    pub unique_id: String,
    pub keys: Vec<SeedKey>,
    pub policies: Vec<SeedPolicy>,
}

#[derive(Clone, Debug)]
pub struct SeedRole {
    pub role: NewRole,
    pub policies: Vec<SeedPolicy>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct SeedBucket {
    pub name: String,
    /// `None` unversioned, `Some(true)` enabled, `Some(false)` suspended.
    pub versioning: Option<bool>,
    pub public_access_block: Option<PublicAccessBlock>,
    pub policy: Option<String>,
    pub cors: Option<String>,
    pub website: Option<String>,
}

impl fmt::Debug for SeedBucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeedBucket")
            .field("name", &self.name)
            .field("versioning", &self.versioning)
            .field("public_access_block", &self.public_access_block)
            .field("policy", &self.policy.as_deref().map(Document))
            .field("cors", &self.cors.as_deref().map(Document))
            .field("website", &self.website.as_deref().map(Document))
            .finish()
    }
}

impl Store {
    /// One transaction: when no user of that name exists (ignoring ASCII case), the user, its keys
    /// and its policies; else nothing. `EntityAlreadyExists` when the unique id or a key id is
    /// taken (by a long-term key or a session), `LimitExceeded` over 2 keys or
    /// `MAX_USER_POLICY_CHARS` counted characters; either error writes nothing.
    pub async fn seed_user(&self, user: SeedUser) -> Result<Seeded, StoreError> {
        let name = user.name.clone();
        let seeded = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                if tx
                    .prepare_cached("SELECT 1 FROM users WHERE name = ?1")?
                    .query_row([&user.name], |_| Ok(()))
                    .optional()?
                    .is_some()
                {
                    return Ok(Seeded::Exists);
                }
                let created_ms = now_ms();
                let id = insert_user(&tx, &user.name, &user.unique_id, created_ms)?;
                for key in &user.keys {
                    insert_access_key(&tx, id, &key.access_key_id, &key.secret_key, created_ms)?;
                }
                for p in &user.policies {
                    upsert_policy(
                        &tx,
                        USER_POLICIES,
                        id,
                        &p.name,
                        &p.document,
                        p.counted_chars,
                        MAX_USER_POLICY_CHARS,
                    )?;
                }
                tx.commit()?;
                Ok(Seeded::Created)
            })
            .await?;
        if seeded == Seeded::Created {
            tracing::info!(user = %name, "user seeded");
        }
        Ok(seeded)
    }

    /// One transaction: when no role of that name exists (ignoring ASCII case), the role and its
    /// policies; else nothing. `EntityAlreadyExists` when the unique id is taken, `LimitExceeded`
    /// over `MAX_ROLE_POLICY_CHARS` counted characters; either error writes nothing.
    pub async fn seed_role(&self, role: SeedRole) -> Result<Seeded, StoreError> {
        let name = role.role.name.clone();
        let seeded = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                if tx
                    .prepare_cached("SELECT 1 FROM roles WHERE name = ?1")?
                    .query_row([&role.role.name], |_| Ok(()))
                    .optional()?
                    .is_some()
                {
                    return Ok(Seeded::Exists);
                }
                let id = insert_role(&tx, &role.role, now_ms())?;
                for p in &role.policies {
                    upsert_policy(
                        &tx,
                        ROLE_POLICIES,
                        id,
                        &p.name,
                        &p.document,
                        p.counted_chars,
                        MAX_ROLE_POLICY_CHARS,
                    )?;
                }
                tx.commit()?;
                Ok(Seeded::Created)
            })
            .await?;
        if seeded == Seeded::Created {
            tracing::info!(role = %name, "role seeded");
        }
        Ok(seeded)
    }

    /// `create_bucket_with`'s one transaction with every configuration column in its `INSERT`:
    /// when no bucket of that name (exact) exists, the bucket, its blob directories and its
    /// configuration are committed together; else nothing is written and no directory is made.
    pub async fn seed_bucket(&self, bucket: SeedBucket) -> Result<Seeded, StoreError> {
        let columns = NewBucket {
            versioning: bucket.versioning.map(|enabled| {
                if enabled {
                    Versioning::Enabled
                } else {
                    Versioning::Suspended
                }
            }),
            public_access_block: bucket.public_access_block,
            policy: bucket.policy,
            cors: bucket.cors,
            website: bucket.website,
        };
        match self.insert_bucket(&bucket.name, columns).await {
            Ok(_) => Ok(Seeded::Created),
            Err(StoreError::BucketAlreadyExists) => Ok(Seeded::Exists),
            Err(e) => Err(e),
        }
    }
}
