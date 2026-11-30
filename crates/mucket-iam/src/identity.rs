use std::fmt::{self, Write as _};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::SystemTime;

use http::{HeaderMap, Uri};
use mucket_store::{Credential, CredentialOwner, Store, StoreError};
use s3s::auth::{Credentials, S3Auth, SecretKey};
use s3s::crypto::{Checksum as _, Sha256};
use s3s::{S3Error, S3Result, s3_error};
use subtle::ConstantTimeEq as _;

use crate::credentials::token_sha256;
use crate::{ACCOUNT_PLACEHOLDER, Caller, Policy, PolicyKind, PrincipalRef};

const TOKEN_HEADER: &str = "x-amz-security-token";
const TOKEN_QUERY: &str = "X-Amz-Security-Token";

/// The caller's network facts, inserted into the request extensions by the HTTP layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerInfo {
    pub addr: IpAddr,
    pub secure: bool,
}

pub fn root_arn(account_id: &str) -> String {
    format!("arn:aws:iam::{account_id}:root")
}

pub fn user_arn(account_id: &str, name: &str) -> String {
    format!("arn:aws:iam::{account_id}:user/{name}")
}

pub fn role_arn(account_id: &str, name: &str) -> String {
    format!("arn:aws:iam::{account_id}:role/{name}")
}

pub fn session_arn(account_id: &str, role: &str, session: &str) -> String {
    format!("arn:aws:sts::{account_id}:assumed-role/{role}/{session}")
}

/// The canonical user id of the account: lower-hex SHA-256 of the account id.
pub fn owner_id(account_id: &str) -> String {
    Sha256::checksum(account_id.as_bytes())
        .iter()
        .fold(String::with_capacity(64), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        })
}

/// Resolves access keys to secrets for s3s and verified credentials to a `Caller`.
pub struct Identities {
    store: Store,
    root_access_key: String,
    root_secret_key: SecretKey,
    account_id: String,
}

impl fmt::Debug for Identities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Identities")
            .field("root_access_key", &self.root_access_key)
            .field("root_secret_key", &"<redacted>")
            .field("account_id", &self.account_id)
            .finish_non_exhaustive()
    }
}

impl Identities {
    pub fn new(
        store: Store,
        root_access_key: String,
        root_secret_key: String,
        account_id: String,
    ) -> Self {
        Self {
            store,
            root_access_key,
            root_secret_key: SecretKey::from(root_secret_key),
            account_id,
        }
    }

    pub fn account_id(&self) -> &str {
        &self.account_id
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub(crate) fn is_root_key(&self, access_key: &str) -> bool {
        bool::from(access_key.as_bytes().ct_eq(self.root_access_key.as_bytes()))
    }

    /// The caller behind credentials s3s has verified; `None` is an unsigned request.
    pub async fn caller(
        &self,
        credentials: Option<&Credentials>,
        headers: &HeaderMap,
        uri: &Uri,
        now: SystemTime,
    ) -> S3Result<Caller> {
        self.resolve(credentials, headers, uri, now, || s3_error!(InvalidToken))
            .await
    }

    /// [`Self::caller`] for a POST form, whose temporary key presented with another session's
    /// token answers `403 InvalidAccessKeyId`, as an unknown key does.
    pub async fn form_caller(
        &self,
        credentials: &Credentials,
        headers: &HeaderMap,
        uri: &Uri,
        now: SystemTime,
    ) -> S3Result<Caller> {
        self.resolve(Some(credentials), headers, uri, now, || {
            s3_error!(InvalidAccessKeyId)
        })
        .await
    }

    async fn resolve(
        &self,
        credentials: Option<&Credentials>,
        headers: &HeaderMap,
        uri: &Uri,
        now: SystemTime,
        foreign_token: fn() -> S3Error,
    ) -> S3Result<Caller> {
        let Some(credentials) = credentials else {
            return Ok(Caller::Anonymous);
        };
        let token = presented_token(headers, uri)?;
        let access_key = credentials.access_key.as_str();
        if self.is_root_key(access_key) {
            return match token {
                Some(_) => Err(s3_error!(InvalidToken)),
                None => Ok(Caller::Root),
            };
        }
        let credential = match self.store.credential(access_key).await {
            Ok(Some(credential)) => credential,
            Ok(None) => return Err(s3_error!(InvalidAccessKeyId)),
            Err(e) => {
                tracing::error!(access_key_id = %access_key, error = %e, "loading credential");
                return Err(s3_error!(InternalError));
            }
        };
        let Credential { session, owner } = credential;
        match (&session, token) {
            (None, None) => {}
            (None, Some(_)) => return Err(s3_error!(InvalidToken)),
            // unverified: AWS looks a temporary key presented without a token up as a long-term
            // key, which does not exist.
            (Some(_), None) => return Err(s3_error!(InvalidAccessKeyId)),
            (Some(session), Some(token)) => {
                if !bool::from(token_sha256(&token).ct_eq(&session.token_sha256)) {
                    return Err(foreign_token());
                }
                if now >= session.expires {
                    return Err(s3_error!(ExpiredToken));
                }
            }
        }
        let temporary = session.is_some();
        match owner {
            CredentialOwner::User { user, policies } => Ok(Caller::User {
                policies: parse_all(&policies, PolicyKind::Identity, &user.name)?,
                name: user.name,
                unique_id: user.unique_id,
                temporary,
            }),
            CredentialOwner::Role {
                role,
                session_name,
                policies,
                session_policy,
            } => {
                if !temporary {
                    tracing::error!(access_key_id = %access_key, role = %role.name, "role credential without a session");
                    return Err(s3_error!(InternalError));
                }
                let session_policy = session_policy
                    .map(|doc| parse_one(&doc, PolicyKind::Session, &role.name))
                    .transpose()?;
                Ok(Caller::Role {
                    policies: parse_all(&policies, PolicyKind::Identity, &role.name)?,
                    role: role.name,
                    role_unique_id: role.unique_id,
                    session: session_name,
                    session_policy,
                })
            }
        }
    }
}

/// The session token of the request: header, else query parameter. Several values that are not
/// all the same (header vs query, or repeated) count as a mismatch.
fn presented_token(headers: &HeaderMap, uri: &Uri) -> S3Result<Option<String>> {
    let mut token: Option<String> = None;
    let mut offer = |value: String| match &token {
        Some(seen) if !bool::from(seen.as_bytes().ct_eq(value.as_bytes())) => {
            Err(s3_error!(InvalidToken))
        }
        Some(_) => Ok(()),
        None => {
            token = Some(value);
            Ok(())
        }
    };
    for value in headers.get_all(TOKEN_HEADER) {
        let value = value.to_str().map_err(|_| s3_error!(InvalidToken))?;
        offer(value.to_owned())?;
    }
    if let Some(query) = uri.query() {
        let pairs: Vec<(String, String)> =
            serde_urlencoded::from_str(query).map_err(|_| s3_error!(InvalidToken))?;
        for (name, value) in pairs {
            if name == TOKEN_QUERY {
                offer(value)?;
            }
        }
    }
    Ok(token)
}

fn parse_one(doc: &str, kind: PolicyKind<'_>, owner: &str) -> S3Result<Policy> {
    Policy::parse(doc, kind, ACCOUNT_PLACEHOLDER).map_err(|_| {
        tracing::error!(owner, "stored policy does not parse");
        s3_error!(InternalError)
    })
}

fn parse_all(docs: &[String], kind: PolicyKind<'_>, owner: &str) -> S3Result<Vec<Policy>> {
    docs.iter().map(|doc| parse_one(doc, kind, owner)).collect()
}

/// The first user or role `policy` names that does not exist under that exact spelling (requests
/// are matched by the stored name), as its name; `None` when all exist.
pub async fn missing_principal(
    store: &Store,
    policy: &Policy,
) -> Result<Option<String>, StoreError> {
    for principal in policy.named_principals() {
        let (found, name) = match principal {
            PrincipalRef::Anyone | PrincipalRef::Account => continue,
            PrincipalRef::User(name) => (store.get_user(name).await.map(|u| u.name), name),
            PrincipalRef::Role(role) | PrincipalRef::Session { role, .. } => {
                (store.get_role(role).await.map(|r| r.name), role)
            }
        };
        match found {
            Ok(stored) if stored == *name => {}
            Ok(_) | Err(StoreError::NoSuchEntity) => return Ok(Some(name.clone())),
            Err(e) => return Err(e),
        }
    }
    Ok(None)
}

#[derive(Clone)]
pub struct Auth(pub Arc<Identities>);

#[async_trait::async_trait]
impl S3Auth for Auth {
    async fn get_secret_key(&self, access_key: &str) -> S3Result<SecretKey> {
        if self.0.is_root_key(access_key) {
            return Ok(self.0.root_secret_key.clone());
        }
        match self.0.store.secret_key(access_key).await {
            Ok(Some(secret)) => Ok(SecretKey::from(secret)),
            Ok(None) => Err(s3_error!(InvalidAccessKeyId)),
            Err(e) => {
                tracing::error!(access_key_id = %access_key, error = %e, "loading secret key");
                Err(s3_error!(InternalError))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arns_and_owner_id() {
        let a = "123456789012";
        assert_eq!(root_arn(a), "arn:aws:iam::123456789012:root");
        assert_eq!(user_arn(a, "alice"), "arn:aws:iam::123456789012:user/alice");
        assert_eq!(
            role_arn(a, "reader"),
            "arn:aws:iam::123456789012:role/reader"
        );
        assert_eq!(
            session_arn(a, "reader", "s1"),
            "arn:aws:sts::123456789012:assumed-role/reader/s1"
        );
        let id = owner_id(a);
        assert_eq!(id.len(), 64);
        assert!(
            id.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "{id}"
        );
        assert_eq!(owner_id(a), id);
        assert_ne!(owner_id("000000000000"), id);
    }
}
