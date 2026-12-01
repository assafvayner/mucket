use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, ffi, params};

use crate::bucket::now_ms;
use crate::error::StoreError;
use crate::open::Store;

const MAX_ACCESS_KEYS: i64 = 2;
/// All inline policies of one user together, in counted characters (IAM's quota).
pub const MAX_USER_POLICY_CHARS: usize = 2_048;
/// All inline policies of one role together, in counted characters (IAM's quota).
pub const MAX_ROLE_POLICY_CHARS: usize = 10_240;
const MAX_PAGE: u32 = 1000;
/// Sessions removed by one `purge_expired_sessions` call at most.
pub const SESSION_PURGE_BATCH: u32 = 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IamUser {
    pub name: String,
    pub unique_id: String,
    pub created: SystemTime,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessKeyInfo {
    pub access_key_id: String,
    pub user_name: String,
    pub created: SystemTime,
}

#[derive(Clone, PartialEq, Eq)]
pub struct IamRole {
    pub name: String,
    pub unique_id: String,
    pub trust_policy: String,
    pub description: Option<String>,
    pub max_session_secs: u32,
    pub created: SystemTime,
}

#[derive(Clone)]
pub struct NewRole {
    pub name: String,
    pub unique_id: String,
    pub trust_policy: String,
    pub description: Option<String>,
    pub max_session_secs: u32,
}

/// A policy document in `Debug` output: its size, never its text.
pub(crate) struct Document<'a>(pub(crate) &'a str);

impl fmt::Debug for Document<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} bytes>", self.0.len())
    }
}

struct Documents<'a>(&'a [String]);

impl fmt::Debug for Documents<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bytes: usize = self.0.iter().map(String::len).sum();
        write!(f, "<{} documents, {bytes} bytes>", self.0.len())
    }
}

impl fmt::Debug for IamRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IamRole")
            .field("name", &self.name)
            .field("unique_id", &self.unique_id)
            .field("trust_policy", &Document(&self.trust_policy))
            .field("description", &self.description)
            .field("max_session_secs", &self.max_session_secs)
            .field("created", &self.created)
            .finish()
    }
}

impl fmt::Debug for NewRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewRole")
            .field("name", &self.name)
            .field("unique_id", &self.unique_id)
            .field("trust_policy", &Document(&self.trust_policy))
            .field("description", &self.description)
            .field("max_session_secs", &self.max_session_secs)
            .finish()
    }
}

/// The owner of inline policies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entity<'a> {
    User(&'a str),
    Role(&'a str),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionOwner {
    User { name: String },
    Role { name: String, session_name: String },
}

#[derive(Clone)]
pub struct NewSession {
    pub access_key_id: String,
    pub secret_key: String,
    pub token_sha256: [u8; 32],
    pub expires: SystemTime,
    pub owner: SessionOwner,
    pub session_policy: Option<String>,
}

impl fmt::Debug for NewSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewSession")
            .field("access_key_id", &self.access_key_id)
            .field("secret_key", &"<redacted>")
            .field("token_sha256", &"<redacted>")
            .field("expires", &self.expires)
            .field("owner", &self.owner)
            .field(
                "session_policy",
                &self.session_policy.as_deref().map(Document),
            )
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct SessionInfo {
    pub token_sha256: [u8; 32],
    pub expires: SystemTime,
}

impl fmt::Debug for SessionInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionInfo")
            .field("token_sha256", &"<redacted>")
            .field("expires", &self.expires)
            .finish()
    }
}

/// Who a credential acts as, with the documents of its inline policies ordered by policy name.
#[derive(Clone, PartialEq, Eq)]
pub enum CredentialOwner {
    User {
        user: IamUser,
        policies: Vec<String>,
    },
    Role {
        role: IamRole,
        session_name: String,
        policies: Vec<String>,
        session_policy: Option<String>,
    },
}

impl fmt::Debug for CredentialOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::User { user, policies } => f
                .debug_struct("User")
                .field("user", user)
                .field("policies", &Documents(policies))
                .finish(),
            Self::Role {
                role,
                session_name,
                policies,
                session_policy,
            } => f
                .debug_struct("Role")
                .field("role", role)
                .field("session_name", session_name)
                .field("policies", &Documents(policies))
                .field("session_policy", &session_policy.as_deref().map(Document))
                .finish(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credential {
    /// `None` for a long-term access key.
    pub session: Option<SessionInfo>,
    pub owner: CredentialOwner,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// The name or id to pass as `after` for the next page; `None` on the last page.
    pub next: Option<String>,
}

pub(crate) fn to_time(ms: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
}

pub(crate) fn to_ms(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn is_conflict(e: &rusqlite::Error, extended: i32) -> bool {
    matches!(e, rusqlite::Error::SqliteFailure(f, _) if f.extended_code == extended)
}

fn duplicate(e: rusqlite::Error) -> StoreError {
    if is_conflict(&e, ffi::SQLITE_CONSTRAINT_UNIQUE)
        || is_conflict(&e, ffi::SQLITE_CONSTRAINT_PRIMARYKEY)
    {
        StoreError::EntityAlreadyExists
    } else {
        e.into()
    }
}

fn page<T>(mut items: Vec<T>, limit: u32, key: impl Fn(&T) -> &str) -> Page<T> {
    let next = (items.len() > limit as usize).then(|| {
        items.truncate(limit as usize);
        items.last().map(|i| key(i).to_owned())
    });
    Page {
        items,
        next: next.flatten(),
    }
}

/// Rows fetched for a page of `limit`: one more than the page, to tell whether another follows.
fn fetch_limit(limit: u32) -> (u32, i64) {
    let limit = limit.clamp(1, MAX_PAGE);
    (limit, i64::from(limit) + 1)
}

fn user_from_row(r: &Row<'_>, at: usize) -> rusqlite::Result<IamUser> {
    Ok(IamUser {
        name: r.get(at)?,
        unique_id: r.get(at + 1)?,
        created: to_time(r.get(at + 2)?),
    })
}

const ROLE_COLUMNS: &str =
    "name, unique_id, trust_policy, description, max_session_secs, created_ms";

fn role_from_row(r: &Row<'_>) -> rusqlite::Result<IamRole> {
    let secs: i64 = r.get(4)?;
    Ok(IamRole {
        name: r.get(0)?,
        unique_id: r.get(1)?,
        trust_policy: r.get(2)?,
        description: r.get(3)?,
        max_session_secs: u32::try_from(secs).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(4, Type::Integer, Box::new(e))
        })?,
        created: to_time(r.get(5)?),
    })
}

/// Name lookups ignore ASCII case, like the uniqueness rule (`COLLATE NOCASE` on the column);
/// the stored spelling is what every answer, ARN and policy match uses.
pub(crate) fn user_id(conn: &Connection, name: &str) -> Result<i64, StoreError> {
    conn.prepare_cached("SELECT id FROM users WHERE name = ?1")?
        .query_row([name], |r| r.get(0))
        .optional()?
        .ok_or(StoreError::NoSuchEntity)
}

/// `user_id` and the stored spelling of the name.
fn user_ref(conn: &Connection, name: &str) -> Result<(i64, String), StoreError> {
    conn.prepare_cached("SELECT id, name FROM users WHERE name = ?1")?
        .query_row([name], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?
        .ok_or(StoreError::NoSuchEntity)
}

pub(crate) fn role_id(conn: &Connection, name: &str) -> Result<i64, StoreError> {
    conn.prepare_cached("SELECT id FROM roles WHERE name = ?1")?
        .query_row([name], |r| r.get(0))
        .optional()?
        .ok_or(StoreError::NoSuchEntity)
}

/// Row id and unique id of the user or role (`table`) named `name`, ignoring case.
fn entity_ids(conn: &Connection, table: &str, name: &str) -> Result<(i64, String), StoreError> {
    conn.prepare_cached(&format!(
        "SELECT id, unique_id FROM {table} WHERE name = ?1"
    ))?
    .query_row([name], |r| Ok((r.get(0)?, r.get(1)?)))
    .optional()?
    .ok_or(StoreError::NoSuchEntity)
}

/// Long-term keys and session keys share one id space: s3s resolves either by id alone.
fn key_id_taken(conn: &Connection, table: &str, access_key_id: &str) -> Result<bool, StoreError> {
    Ok(conn
        .prepare_cached(&format!(
            "SELECT EXISTS (SELECT 1 FROM {table} WHERE access_key_id = ?1)"
        ))?
        .query_row([access_key_id], |r| r.get(0))?)
}

/// The owner's row id and its policy table and owner column.
fn policy_owner(
    conn: &Connection,
    owner: Entity<'_>,
) -> Result<(i64, &'static str, &'static str), StoreError> {
    let (id, (table, column)) = match owner {
        Entity::User(name) => (user_id(conn, name)?, USER_POLICIES),
        Entity::Role(name) => (role_id(conn, name)?, ROLE_POLICIES),
    };
    Ok((id, table, column))
}

fn documents(
    conn: &Connection,
    table: &str,
    column: &str,
    id: i64,
) -> Result<Vec<String>, StoreError> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT document FROM {table} WHERE {column} = ?1 ORDER BY name"
    ))?;
    let docs = stmt.query_map([id], |r| r.get(0))?;
    Ok(docs.collect::<Result<_, _>>()?)
}

fn user_by_id(conn: &Connection, id: i64) -> Result<IamUser, StoreError> {
    Ok(conn
        .prepare_cached("SELECT name, unique_id, created_ms FROM users WHERE id = ?1")?
        .query_row([id], |r| user_from_row(r, 0))?)
}

fn role_by_id(conn: &Connection, id: i64) -> Result<IamRole, StoreError> {
    Ok(conn
        .prepare_cached(&format!("SELECT {ROLE_COLUMNS} FROM roles WHERE id = ?1"))?
        .query_row([id], role_from_row)?)
}

fn user_credential(conn: &Connection, id: i64) -> Result<CredentialOwner, StoreError> {
    Ok(CredentialOwner::User {
        user: user_by_id(conn, id)?,
        policies: documents(conn, "user_policies", "user_id", id)?,
    })
}

struct SessionRow {
    token_sha256: Vec<u8>,
    expires_ms: i64,
    user_id: Option<i64>,
    role_id: Option<i64>,
    session_name: Option<String>,
    session_policy: Option<String>,
}

fn session_credential(conn: &Connection, row: SessionRow) -> Result<Credential, StoreError> {
    let token_sha256 = row
        .token_sha256
        .as_slice()
        .try_into()
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, Type::Blob, Box::new(e)))?;
    let owner = match (row.user_id, row.role_id, row.session_name) {
        (Some(id), None, None) => user_credential(conn, id)?,
        (None, Some(id), Some(session_name)) => CredentialOwner::Role {
            role: role_by_id(conn, id)?,
            session_name,
            policies: documents(conn, "role_policies", "role_id", id)?,
            session_policy: row.session_policy,
        },
        _ => {
            return Err(rusqlite::Error::FromSqlConversionFailure(
                2,
                Type::Integer,
                "session row names no single owner".into(),
            )
            .into());
        }
    };
    Ok(Credential {
        session: Some(SessionInfo {
            token_sha256,
            expires: to_time(row.expires_ms),
        }),
        owner,
    })
}

pub(crate) fn insert_user(
    conn: &Connection,
    name: &str,
    unique_id: &str,
    created_ms: i64,
) -> Result<i64, StoreError> {
    conn.execute(
        "INSERT INTO users (name, unique_id, created_ms) VALUES (?1, ?2, ?3)",
        params![name, unique_id, created_ms],
    )
    .map_err(duplicate)?;
    Ok(conn.last_insert_rowid())
}

/// `LimitExceeded` when the user already has two keys; `EntityAlreadyExists` when the id is a
/// long-term or a session key id already.
pub(crate) fn insert_access_key(
    conn: &Connection,
    user_id: i64,
    access_key_id: &str,
    secret_key: &str,
    created_ms: i64,
) -> Result<(), StoreError> {
    let keys: i64 = conn.query_row(
        "SELECT count(*) FROM access_keys WHERE user_id = ?1",
        [user_id],
        |r| r.get(0),
    )?;
    if keys >= MAX_ACCESS_KEYS {
        return Err(StoreError::LimitExceeded);
    }
    if key_id_taken(conn, "sts_sessions", access_key_id)? {
        return Err(StoreError::EntityAlreadyExists);
    }
    conn.execute(
        "INSERT INTO access_keys (access_key_id, user_id, secret_key, created_ms) \
         VALUES (?1, ?2, ?3, ?4)",
        params![access_key_id, user_id, secret_key, created_ms],
    )
    .map_err(duplicate)?;
    Ok(())
}

pub(crate) fn insert_role(
    conn: &Connection,
    role: &NewRole,
    created_ms: i64,
) -> Result<i64, StoreError> {
    conn.execute(
        "INSERT INTO roles (name, unique_id, trust_policy, description, \
         max_session_secs, created_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            role.name,
            role.unique_id,
            role.trust_policy,
            role.description,
            role.max_session_secs,
            created_ms
        ],
    )
    .map_err(duplicate)?;
    Ok(conn.last_insert_rowid())
}

/// The inline policy table and its owner column.
pub(crate) const USER_POLICIES: (&str, &str) = ("user_policies", "user_id");
pub(crate) const ROLE_POLICIES: (&str, &str) = ("role_policies", "role_id");

/// Creates or replaces inline policy `name` of owner row `id`; `LimitExceeded` when the owner's
/// policies would count more than `max_total_chars` in all.
pub(crate) fn upsert_policy(
    conn: &Connection,
    (table, column): (&str, &str),
    id: i64,
    name: &str,
    document: &str,
    counted_chars: usize,
    max_total_chars: usize,
) -> Result<(), StoreError> {
    let others: i64 = conn.query_row(
        &format!(
            "SELECT coalesce(sum(counted_chars), 0) FROM {table} \
             WHERE {column} = ?1 AND name <> ?2"
        ),
        params![id, name],
        |r| r.get(0),
    )?;
    if usize::try_from(others).map_or(true, |o| o.saturating_add(counted_chars) > max_total_chars) {
        return Err(StoreError::LimitExceeded);
    }
    let counted = i64::try_from(counted_chars).unwrap_or(i64::MAX);
    conn.execute(
        &format!(
            "INSERT INTO {table} ({column}, name, document, counted_chars) \
             VALUES (?1, ?2, ?3, ?4) ON CONFLICT ({column}, name) DO UPDATE \
             SET document = excluded.document, counted_chars = excluded.counted_chars"
        ),
        params![id, name, document, counted],
    )?;
    Ok(())
}

impl Store {
    pub async fn create_user(&self, name: &str, unique_id: &str) -> Result<IamUser, StoreError> {
        let name = name.to_owned();
        let unique_id = unique_id.to_owned();
        let user = self
            .inner
            .db
            .write(move |conn| {
                let created_ms = now_ms();
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                insert_user(&tx, &name, &unique_id, created_ms)?;
                tx.commit()?;
                Ok(IamUser {
                    name,
                    unique_id,
                    created: to_time(created_ms),
                })
            })
            .await?;
        tracing::info!(user = %user.name, unique_id = %user.unique_id, "user created");
        Ok(user)
    }

    pub async fn get_user(&self, name: &str) -> Result<IamUser, StoreError> {
        let name = name.to_owned();
        self.inner
            .db
            .read(move |conn| {
                conn.prepare_cached(
                    "SELECT name, unique_id, created_ms FROM users \
                     WHERE name = ?1",
                )?
                .query_row([&name], |r| user_from_row(r, 0))
                .optional()?
                .ok_or(StoreError::NoSuchEntity)
            })
            .await
    }

    /// Fails with `DeleteConflict("access keys")`, then `DeleteConflict("policies")`, while the
    /// user has either; the user's sessions go with it.
    pub async fn delete_user(&self, name: &str) -> Result<(), StoreError> {
        let owned = name.to_owned();
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let id = user_id(&tx, &owned)?;
                let has =
                    |sql: &str| -> rusqlite::Result<bool> { tx.query_row(sql, [id], |r| r.get(0)) };
                if has("SELECT EXISTS (SELECT 1 FROM access_keys WHERE user_id = ?1)")? {
                    return Err(StoreError::DeleteConflict("access keys"));
                }
                if has("SELECT EXISTS (SELECT 1 FROM user_policies WHERE user_id = ?1)")? {
                    return Err(StoreError::DeleteConflict("policies"));
                }
                tx.execute("DELETE FROM users WHERE id = ?1", [id])?;
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::info!(user = %name, "user deleted");
        Ok(())
    }

    /// Users by name in byte order, starting after `after`.
    pub async fn list_users(
        &self,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Page<IamUser>, StoreError> {
        let after = after.unwrap_or_default().to_owned();
        let (limit, fetch) = fetch_limit(limit);
        let items = self
            .inner
            .db
            .read(move |conn| {
                let mut stmt = conn.prepare_cached(
                    "SELECT name, unique_id, created_ms FROM users \
                     WHERE name > ?1 COLLATE BINARY ORDER BY name COLLATE BINARY LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![after, fetch], |r| user_from_row(r, 0))?;
                Ok(rows.collect::<Result<Vec<_>, _>>()?)
            })
            .await?;
        Ok(page(items, limit, |u| &u.name))
    }

    /// Fails with `LimitExceeded` when the user already has two keys.
    pub async fn create_access_key(
        &self,
        user: &str,
        access_key_id: &str,
        secret_key: &str,
    ) -> Result<AccessKeyInfo, StoreError> {
        let user_name = user.to_owned();
        let access_key_id = access_key_id.to_owned();
        let secret_key = secret_key.to_owned();
        let info = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let (id, user_name) = user_ref(&tx, &user_name)?;
                let created_ms = now_ms();
                insert_access_key(&tx, id, &access_key_id, &secret_key, created_ms)?;
                tx.commit()?;
                Ok(AccessKeyInfo {
                    access_key_id,
                    user_name,
                    created: to_time(created_ms),
                })
            })
            .await?;
        tracing::info!(user = %info.user_name, access_key_id = %info.access_key_id, "access key created");
        Ok(info)
    }

    /// `NoSuchEntity` when the user is missing or the key is not one of the user's.
    pub async fn delete_access_key(
        &self,
        user: &str,
        access_key_id: &str,
    ) -> Result<(), StoreError> {
        let owned_user = user.to_owned();
        let owned_key = access_key_id.to_owned();
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let id = user_id(&tx, &owned_user)?;
                let deleted = tx.execute(
                    "DELETE FROM access_keys WHERE access_key_id = ?1 AND user_id = ?2",
                    params![owned_key, id],
                )?;
                if deleted == 0 {
                    return Err(StoreError::NoSuchEntity);
                }
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::info!(user = %user, access_key_id = %access_key_id, "access key deleted");
        Ok(())
    }

    /// The user's keys by id, starting after `after`.
    pub async fn list_access_keys(
        &self,
        user: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Page<AccessKeyInfo>, StoreError> {
        let user = user.to_owned();
        let after = after.unwrap_or_default().to_owned();
        let (limit, fetch) = fetch_limit(limit);
        let items = self
            .inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                let (id, user) = user_ref(&tx, &user)?;
                let mut stmt = tx.prepare_cached(
                    "SELECT access_key_id, created_ms FROM access_keys \
                     WHERE user_id = ?1 AND access_key_id > ?2 ORDER BY access_key_id LIMIT ?3",
                )?;
                let rows = stmt.query_map(params![id, after, fetch], |r| {
                    Ok(AccessKeyInfo {
                        access_key_id: r.get(0)?,
                        user_name: user.clone(),
                        created: to_time(r.get(1)?),
                    })
                })?;
                Ok(rows.collect::<Result<Vec<_>, _>>()?)
            })
            .await?;
        Ok(page(items, limit, |k| &k.access_key_id))
    }

    pub async fn create_role(&self, role: NewRole) -> Result<IamRole, StoreError> {
        let role = self
            .inner
            .db
            .write(move |conn| {
                let created_ms = now_ms();
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                insert_role(&tx, &role, created_ms)?;
                tx.commit()?;
                Ok(IamRole {
                    name: role.name,
                    unique_id: role.unique_id,
                    trust_policy: role.trust_policy,
                    description: role.description,
                    max_session_secs: role.max_session_secs,
                    created: to_time(created_ms),
                })
            })
            .await?;
        tracing::info!(role = %role.name, unique_id = %role.unique_id, "role created");
        Ok(role)
    }

    pub async fn get_role(&self, name: &str) -> Result<IamRole, StoreError> {
        let name = name.to_owned();
        self.inner
            .db
            .read(move |conn| {
                conn.prepare_cached(&format!("SELECT {ROLE_COLUMNS} FROM roles WHERE name = ?1"))?
                    .query_row([&name], role_from_row)
                    .optional()?
                    .ok_or(StoreError::NoSuchEntity)
            })
            .await
    }

    /// Fails with `DeleteConflict("policies")` while the role has inline policies; its sessions
    /// go with it.
    pub async fn delete_role(&self, name: &str) -> Result<(), StoreError> {
        let owned = name.to_owned();
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let id = role_id(&tx, &owned)?;
                let has_policies: bool = tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM role_policies WHERE role_id = ?1)",
                    [id],
                    |r| r.get(0),
                )?;
                if has_policies {
                    return Err(StoreError::DeleteConflict("policies"));
                }
                tx.execute("DELETE FROM roles WHERE id = ?1", [id])?;
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::info!(role = %name, "role deleted");
        Ok(())
    }

    /// Roles by name in byte order, starting after `after`.
    pub async fn list_roles(
        &self,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Page<IamRole>, StoreError> {
        let after = after.unwrap_or_default().to_owned();
        let (limit, fetch) = fetch_limit(limit);
        let items = self
            .inner
            .db
            .read(move |conn| {
                let mut stmt = conn.prepare_cached(&format!(
                    "SELECT {ROLE_COLUMNS} FROM roles \
                     WHERE name > ?1 COLLATE BINARY ORDER BY name COLLATE BINARY LIMIT ?2"
                ))?;
                let rows = stmt.query_map(params![after, fetch], role_from_row)?;
                Ok(rows.collect::<Result<Vec<_>, _>>()?)
            })
            .await?;
        Ok(page(items, limit, |r| &r.name))
    }

    /// Creates or replaces the owner's inline policy `name`, without a quota. Test hook (feature
    /// `test-hooks`): requests go through `put_policy_within`.
    #[cfg(feature = "test-hooks")]
    pub async fn put_policy(
        &self,
        owner: Entity<'_>,
        name: &str,
        document: &str,
    ) -> Result<(), StoreError> {
        let counted = document.chars().count();
        self.put_policy_within(owner, name, document, counted, usize::MAX)
            .await
    }

    /// Creates or replaces the owner's inline policy `name`, recording that the document counts `counted_chars` toward the owner's
    /// quota, and failing with `LimitExceeded` when the owner's inline policies would count more
    /// than `max_total_chars` in all.
    pub async fn put_policy_within(
        &self,
        owner: Entity<'_>,
        name: &str,
        document: &str,
        counted_chars: usize,
        max_total_chars: usize,
    ) -> Result<(), StoreError> {
        let owner_name = match owner {
            Entity::User(n) | Entity::Role(n) => n,
        };
        let is_user = matches!(owner, Entity::User(_));
        let entity = owned_entity(owner);
        let policy = name.to_owned();
        let document = document.to_owned();
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let (id, table, column) = policy_owner(&tx, entity.as_entity())?;
                upsert_policy(
                    &tx,
                    (table, column),
                    id,
                    &policy,
                    &document,
                    counted_chars,
                    max_total_chars,
                )?;
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::info!(owner = %owner_name, user = is_user, policy = %name, "inline policy put");
        Ok(())
    }

    /// `NoSuchEntity` when the owner or the policy is missing.
    pub async fn get_policy(&self, owner: Entity<'_>, name: &str) -> Result<String, StoreError> {
        let entity = owned_entity(owner);
        let policy = name.to_owned();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                let (id, table, column) = policy_owner(&tx, entity.as_entity())?;
                tx.prepare_cached(&format!(
                    "SELECT document FROM {table} WHERE {column} = ?1 AND name = ?2"
                ))?
                .query_row(params![id, policy], |r| r.get(0))
                .optional()?
                .ok_or(StoreError::NoSuchEntity)
            })
            .await
    }

    pub async fn delete_policy(&self, owner: Entity<'_>, name: &str) -> Result<(), StoreError> {
        let owner_name = match owner {
            Entity::User(n) | Entity::Role(n) => n,
        };
        let is_user = matches!(owner, Entity::User(_));
        let entity = owned_entity(owner);
        let policy = name.to_owned();
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let (id, table, column) = policy_owner(&tx, entity.as_entity())?;
                let deleted = tx.execute(
                    &format!("DELETE FROM {table} WHERE {column} = ?1 AND name = ?2"),
                    params![id, policy],
                )?;
                if deleted == 0 {
                    return Err(StoreError::NoSuchEntity);
                }
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::info!(owner = %owner_name, user = is_user, policy = %name, "inline policy deleted");
        Ok(())
    }

    /// Names of the owner's inline policies in byte order, starting after `after`.
    pub async fn list_policies(
        &self,
        owner: Entity<'_>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Page<String>, StoreError> {
        let entity = owned_entity(owner);
        let after = after.unwrap_or_default().to_owned();
        let (limit, fetch) = fetch_limit(limit);
        let items = self
            .inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                let (id, table, column) = policy_owner(&tx, entity.as_entity())?;
                let mut stmt = tx.prepare_cached(&format!(
                    "SELECT name FROM {table} WHERE {column} = ?1 AND name > ?2 \
                     ORDER BY name LIMIT ?3"
                ))?;
                let rows = stmt.query_map(params![id, after, fetch], |r| r.get(0))?;
                Ok(rows.collect::<Result<Vec<String>, _>>()?)
            })
            .await?;
        Ok(page(items, limit, String::as_str))
    }

    /// `NoSuchEntity` when the owning user or role does not exist. Test hook (feature
    /// `test-hooks`): requests go through `create_session_bound`.
    #[cfg(feature = "test-hooks")]
    pub async fn create_session(&self, session: NewSession) -> Result<(), StoreError> {
        self.insert_session(session, None).await
    }

    /// Stores a session for an owner that was authorized under `owner_unique_id`: `NoSuchEntity`
    /// when the owning user or role does not exist, and also when the user or role of that name has another unique id (deleted and recreated
    /// since), checked in the insert's transaction.
    pub async fn create_session_bound(
        &self,
        session: NewSession,
        owner_unique_id: &str,
    ) -> Result<(), StoreError> {
        self.insert_session(session, Some(owner_unique_id.to_owned()))
            .await
    }

    async fn insert_session(
        &self,
        session: NewSession,
        owner_unique_id: Option<String>,
    ) -> Result<(), StoreError> {
        let access_key_id = session.access_key_id.clone();
        let expires_ms = to_ms(session.expires);
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                if key_id_taken(&tx, "access_keys", &session.access_key_id)? {
                    return Err(StoreError::EntityAlreadyExists);
                }
                let (table, name) = match &session.owner {
                    SessionOwner::User { name } => ("users", name),
                    SessionOwner::Role { name, .. } => ("roles", name),
                };
                let (id, unique_id) = entity_ids(&tx, table, name)?;
                if owner_unique_id.is_some_and(|expected| expected != unique_id) {
                    return Err(StoreError::NoSuchEntity);
                }
                let (user, role, session_name) = match &session.owner {
                    SessionOwner::User { .. } => (Some(id), None, None),
                    SessionOwner::Role { session_name, .. } => (None, Some(id), Some(session_name)),
                };
                tx.execute(
                    "INSERT INTO sts_sessions (access_key_id, secret_key, token_sha256, \
                     expires_ms, created_ms, user_id, role_id, session_name, session_policy) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    params![
                        session.access_key_id,
                        session.secret_key,
                        session.token_sha256.as_slice(),
                        expires_ms,
                        now_ms(),
                        user,
                        role,
                        session_name,
                        session.session_policy
                    ],
                )
                .map_err(duplicate)?;
                tx.commit()?;
                Ok(())
            })
            .await?;
        tracing::info!(access_key_id = %access_key_id, expires_ms, "session created");
        Ok(())
    }

    /// The secret of a long-term access key or, failing that, of a session (expired or not).
    pub async fn secret_key(&self, access_key_id: &str) -> Result<Option<String>, StoreError> {
        let id = access_key_id.to_owned();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                let key = tx
                    .prepare_cached("SELECT secret_key FROM access_keys WHERE access_key_id = ?1")?
                    .query_row([&id], |r| r.get(0))
                    .optional()?;
                if key.is_some() {
                    return Ok(key);
                }
                Ok(tx
                    .prepare_cached("SELECT secret_key FROM sts_sessions WHERE access_key_id = ?1")?
                    .query_row([&id], |r| r.get(0))
                    .optional()?)
            })
            .await
    }

    /// The owner of a key, its inline policies and, for a session, its token hash and expiry,
    /// from one read snapshot. Expired sessions are returned like live ones.
    pub async fn credential(&self, access_key_id: &str) -> Result<Option<Credential>, StoreError> {
        let id = access_key_id.to_owned();
        self.inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                let owner: Option<i64> = tx
                    .prepare_cached("SELECT user_id FROM access_keys WHERE access_key_id = ?1")?
                    .query_row([&id], |r| r.get(0))
                    .optional()?;
                if let Some(user) = owner {
                    return Ok(Some(Credential {
                        session: None,
                        owner: user_credential(&tx, user)?,
                    }));
                }
                let row = tx
                    .prepare_cached(
                        "SELECT token_sha256, expires_ms, user_id, role_id, session_name, \
                         session_policy FROM sts_sessions WHERE access_key_id = ?1",
                    )?
                    .query_row([&id], |r| {
                        Ok(SessionRow {
                            token_sha256: r.get(0)?,
                            expires_ms: r.get(1)?,
                            user_id: r.get(2)?,
                            role_id: r.get(3)?,
                            session_name: r.get(4)?,
                            session_policy: r.get(5)?,
                        })
                    })
                    .optional()?;
                row.map(|row| session_credential(&tx, row)).transpose()
            })
            .await
    }

    /// Removes sessions that expired strictly before `expired_before`, oldest first, at most
    /// `SESSION_PURGE_BATCH` per call; returns how many. Call again while it returns that many.
    pub async fn purge_expired_sessions(
        &self,
        expired_before: SystemTime,
    ) -> Result<u64, StoreError> {
        let before_ms = to_ms(expired_before);
        let purged = self
            .inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let purged = tx.execute(
                    "DELETE FROM sts_sessions WHERE access_key_id IN \
                     (SELECT access_key_id FROM sts_sessions WHERE expires_ms < ?1 \
                      ORDER BY expires_ms LIMIT ?2)",
                    params![before_ms, SESSION_PURGE_BATCH],
                )?;
                tx.commit()?;
                Ok(purged as u64)
            })
            .await?;
        tracing::info!(purged, before_ms, "expired sessions purged");
        Ok(purged)
    }

    /// Test hook: moves a session's expiry. Compiled only with the `test-hooks` feature, which
    /// only test crates enable; no request path calls it.
    #[cfg(feature = "test-hooks")]
    pub async fn set_session_expiry(
        &self,
        access_key_id: &str,
        expires: SystemTime,
    ) -> Result<(), StoreError> {
        let id = access_key_id.to_owned();
        let expires_ms = to_ms(expires);
        self.inner
            .db
            .write(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let updated = tx.execute(
                    "UPDATE sts_sessions SET expires_ms = ?2 WHERE access_key_id = ?1",
                    params![id, expires_ms],
                )?;
                if updated == 0 {
                    return Err(StoreError::NoSuchEntity);
                }
                tx.commit()?;
                Ok(())
            })
            .await
    }

    #[doc(hidden)]
    pub async fn foreign_keys_enabled(&self) -> Result<bool, StoreError> {
        self.inner
            .db
            .write(|conn| Ok(conn.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?))
            .await
    }
}

/// An `Entity` that can move into a blocking closure.
enum OwnedEntity {
    User(String),
    Role(String),
}

impl OwnedEntity {
    fn as_entity(&self) -> Entity<'_> {
        match self {
            Self::User(n) => Entity::User(n),
            Self::Role(n) => Entity::Role(n),
        }
    }
}

fn owned_entity(owner: Entity<'_>) -> OwnedEntity {
    match owner {
        Entity::User(n) => OwnedEntity::User(n.to_owned()),
        Entity::Role(n) => OwnedEntity::Role(n.to_owned()),
    }
}
