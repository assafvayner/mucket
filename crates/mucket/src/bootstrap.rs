use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs::{File, Metadata};
use std::io::{self, Read as _};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use mucket_iam::credentials::{self, CredentialError};
use mucket_iam::{
    ACCOUNT_PLACEHOLDER, MAX_BUCKET_POLICY_BYTES, MAX_IAM_POLICY_BYTES, MAX_ROLE_POLICY_CHARS,
    MAX_USER_POLICY_CHARS, Policy, PolicyKind, PrincipalRef, counted_chars, is_public,
};
use mucket_s3::cors::CorsConfig;
use mucket_s3::website::WebsiteConfig;
use mucket_store::{
    NewRole, PublicAccessBlock, SeedBucket, SeedKey, SeedPolicy, SeedRole, SeedUser, Seeded, Store,
    StoreError,
};
use s3s::S3Error;
use s3s::dto::{
    CORSConfiguration, CORSRule, ErrorDocument, IndexDocument, Protocol, RedirectAllRequestsTo,
    WebsiteConfiguration,
};
use serde::Deserialize;

pub const MAX_BOOTSTRAP_BYTES: u64 = 1024 * 1024;

const MAX_USER_NAME: usize = 64;
const MAX_ROLE_NAME: usize = 64;
const MAX_POLICY_NAME: usize = 128;
const MAX_KEYS: usize = 2;
const MAX_DESCRIPTION_CHARS: usize = 1000;
const MIN_SESSION_SECS: u32 = 3_600;
const MAX_SESSION_SECS: u32 = 43_200;

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapFile {
    #[serde(default, rename = "user")]
    pub users: Vec<UserDecl>,
    #[serde(default, rename = "role")]
    pub roles: Vec<RoleDecl>,
    #[serde(default, rename = "bucket")]
    pub buckets: Vec<BucketDecl>,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserDecl {
    pub name: String,
    #[serde(default)]
    pub access_keys: Vec<KeyDecl>,
    #[serde(default)]
    pub policies: BTreeMap<String, String>,
}

#[derive(PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyDecl {
    pub access_key: String,
    pub secret_key: String,
}

impl fmt::Debug for KeyDecl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyDecl")
            .field("access_key", &self.access_key)
            .field("secret_key", &"<redacted>")
            .finish()
    }
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoleDecl {
    pub name: String,
    pub trust_policy: String,
    pub description: Option<String>,
    pub max_session_duration: Option<u32>,
    #[serde(default)]
    pub policies: BTreeMap<String, String>,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BucketDecl {
    pub name: String,
    pub versioning: Option<VersioningDecl>,
    pub public_access_block: Option<Switch>,
    pub policy: Option<String>,
    #[serde(default)]
    pub cors: Vec<CorsRuleDecl>,
    pub website: Option<WebsiteDecl>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VersioningDecl {
    Enabled,
    Suspended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Switch {
    On,
    Off,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorsRuleDecl {
    pub id: Option<String>,
    pub allowed_origins: Vec<String>,
    pub allowed_methods: Vec<String>,
    #[serde(default)]
    pub allowed_headers: Vec<String>,
    #[serde(default)]
    pub expose_headers: Vec<String>,
    pub max_age_seconds: Option<i32>,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebsiteDecl {
    pub index_document: Option<String>,
    pub error_document: Option<String>,
    pub redirect_all_requests_to: Option<RedirectDecl>,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedirectDecl {
    pub host_name: String,
    pub protocol: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum BootstrapError {
    #[error("reading bootstrap file {}: {source}", path.display())]
    Read { path: PathBuf, source: io::Error },
    #[error("bootstrap file {} is larger than {MAX_BOOTSTRAP_BYTES} bytes", path.display())]
    TooLarge { path: PathBuf },
    #[error("bootstrap file {}: {message}", path.display())]
    Parse { path: PathBuf, message: String },
    #[error("bootstrap file {}: {entry}: {message}", path.display())]
    Invalid {
        path: PathBuf,
        entry: String,
        message: String,
    },
    #[error("applying bootstrap file {}: {entry}: {source}", path.display())]
    Store {
        path: PathBuf,
        entry: String,
        source: StoreError,
    },
    #[error("generating an id for bootstrap: {0}")]
    Credentials(#[from] CredentialError),
}

impl BootstrapError {
    /// The file itself is at fault (exit code 2), not the store or the host.
    pub fn is_invalid_file(&self) -> bool {
        matches!(
            self,
            Self::Read { .. } | Self::TooLarge { .. } | Self::Parse { .. } | Self::Invalid { .. }
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Settings<'a> {
    pub account_id: &'a str,
    pub root_access_key: &'a str,
    pub default_public_access_block: bool,
}

#[derive(Debug)]
pub struct Seeds {
    pub users: Vec<SeedUser>,
    pub roles: Vec<SeedRole>,
    pub buckets: Vec<SeedBucket>,
    /// Every principal a trust policy or a bucket policy names, with the entry that names it.
    pub principals: Vec<(String, PrincipalRef)>,
    pub has_secrets: bool,
}

/// Entries the apply created and entries it found existing, each in apply order.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub created: Vec<String>,
    pub existing: Vec<String>,
}

/// A TOML error is reported by its message and position only: the source line it would quote may
/// hold a secret key.
pub fn parse(path: &Path, text: &str) -> Result<BootstrapFile, BootstrapError> {
    toml::from_str(text).map_err(|error| {
        let message = match error.span() {
            Some(span) => {
                let before = &text[..span.start];
                let line = before.matches('\n').count() + 1;
                let column = before.rsplit('\n').next().unwrap_or("").chars().count() + 1;
                format!(
                    "line {line}, column {column}: {}",
                    redacted(error.message())
                )
            }
            None => redacted(error.message()),
        };
        BootstrapError::Parse {
            path: path.to_path_buf(),
            message,
        }
    })
}

const INVALID_VALUE: &str = "invalid value";

/// The labels toml's parser names in `invalid <label>`.
const TOML_LABELS: &[&str] = &[
    "array",
    "basic string",
    "binary integer",
    "date-time",
    "escape sequence",
    "floating-point number",
    "hexadecimal integer",
    "inline table",
    "integer",
    "key",
    "literal string",
    "multiline basic string",
    "multiline literal string",
    "octal integer",
    "string",
    "table header",
    "time",
    "time offset",
    "unicode 4-digit hex code",
    "unicode 8-digit hex code",
];

/// A TOML error message with no value of the file in it. serde's value forms keep what was
/// expected and drop the value; key forms and toml's syntax forms name only keys and static
/// texts; any other message (a form this code does not know) becomes `invalid value`.
fn redacted(message: &str) -> String {
    for (prefix, kind) in [
        ("invalid type: ", "invalid type"),
        ("invalid value: ", "invalid value"),
        ("invalid length ", "invalid length"),
        ("unknown variant `", "unknown variant"),
    ] {
        if message.starts_with(prefix) {
            return match message.rfind(", expected ") {
                Some(at) => format!("{kind}{}", &message[at..]),
                None => kind.to_owned(),
            };
        }
    }
    let single_line_key_form = !message.contains('\n')
        && [
            "unknown field `",
            "missing field `",
            "duplicate key `",
            "duplicate field `",
        ]
        .iter()
        .any(|p| message.starts_with(p));
    let syntax_form = !message.is_empty()
        && message.lines().all(|line| {
            line.starts_with("expected ")
                || line
                    .strip_prefix("invalid ")
                    .is_some_and(|label| TOML_LABELS.contains(&label))
        });
    if single_line_key_form || syntax_form {
        message.to_owned()
    } else {
        INVALID_VALUE.to_owned()
    }
}

struct Check<'a> {
    path: &'a Path,
    settings: &'a Settings<'a>,
}

impl Check<'_> {
    fn invalid(&self, entry: &str, message: impl Into<String>) -> BootstrapError {
        BootstrapError::Invalid {
            path: self.path.to_path_buf(),
            entry: entry.to_owned(),
            message: message.into(),
        }
    }

    fn name(&self, entry: &str, name: &str, max: usize) -> Result<(), BootstrapError> {
        if (1..=max).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_+=,.@-".contains(&b))
        {
            Ok(())
        } else {
            Err(self.invalid(entry, "invalid name"))
        }
    }

    fn policy(
        &self,
        entry: &str,
        text: &str,
        kind: PolicyKind<'_>,
        max_bytes: usize,
    ) -> Result<Policy, BootstrapError> {
        if text.len() > max_bytes {
            return Err(self.invalid(entry, format!("policy is larger than {max_bytes} bytes")));
        }
        Policy::parse(text, kind, self.settings.account_id).map_err(|e| self.invalid(entry, e.0))
    }

    fn inline_policies(
        &self,
        owner: &str,
        policies: &BTreeMap<String, String>,
        max_chars: usize,
    ) -> Result<Vec<SeedPolicy>, BootstrapError> {
        let mut seeds = Vec::with_capacity(policies.len());
        for (name, text) in policies {
            let entry = format!("{owner} policy \"{name}\"");
            self.name(&entry, name, MAX_POLICY_NAME)?;
            let policy = self.policy(&entry, text, PolicyKind::Identity, MAX_IAM_POLICY_BYTES)?;
            seeds.push(SeedPolicy {
                name: name.clone(),
                document: policy.to_json(ACCOUNT_PLACEHOLDER),
                counted_chars: counted_chars(text),
            });
        }
        if seeds.iter().map(|p| p.counted_chars).sum::<usize>() > max_chars {
            return Err(self.invalid(
                owner,
                format!("Maximum policy size of {max_chars} characters exceeded"),
            ));
        }
        Ok(seeds)
    }

    fn key(
        &self,
        user: &str,
        key: &KeyDecl,
        seen: &mut HashSet<String>,
    ) -> Result<SeedKey, BootstrapError> {
        let entry = format!("{user} access key \"{}\"", key.access_key);
        let id = &key.access_key;
        if !(3..=128).contains(&id.len()) || !id.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(self.invalid(&entry, "access_key must be 3 to 128 letters and digits"));
        }
        if *id == self.settings.root_access_key {
            return Err(self.invalid(&entry, "access_key is the root access key"));
        }
        if !seen.insert(id.clone()) {
            return Err(self.invalid(&entry, "declared twice"));
        }
        let secret = &key.secret_key;
        if !(8..=128).contains(&secret.len()) || !secret.bytes().all(|b| (0x21..=0x7e).contains(&b))
        {
            return Err(self.invalid(
                &entry,
                "secret_key must be 8 to 128 visible ASCII characters",
            ));
        }
        Ok(SeedKey {
            access_key_id: id.clone(),
            secret_key: secret.clone(),
        })
    }

    fn users(&self, users: Vec<UserDecl>) -> Result<Vec<SeedUser>, BootstrapError> {
        let (mut names, mut key_ids) = (HashSet::new(), HashSet::new());
        let mut seeds = Vec::with_capacity(users.len());
        for user in users {
            let entry = format!("user \"{}\"", user.name);
            self.name(&entry, &user.name, MAX_USER_NAME)?;
            if !names.insert(user.name.to_ascii_lowercase()) {
                return Err(self.invalid(&entry, "declared twice"));
            }
            if user.access_keys.len() > MAX_KEYS {
                return Err(self.invalid(&entry, "a user has at most 2 access keys"));
            }
            let keys = user
                .access_keys
                .iter()
                .map(|k| self.key(&entry, k, &mut key_ids))
                .collect::<Result<_, _>>()?;
            let policies = self.inline_policies(&entry, &user.policies, MAX_USER_POLICY_CHARS)?;
            seeds.push(SeedUser {
                name: user.name,
                unique_id: credentials::user_id()?,
                keys,
                policies,
            });
        }
        Ok(seeds)
    }

    fn roles(
        &self,
        roles: Vec<RoleDecl>,
        principals: &mut Vec<(String, PrincipalRef)>,
    ) -> Result<Vec<SeedRole>, BootstrapError> {
        let mut names = HashSet::new();
        let mut seeds = Vec::with_capacity(roles.len());
        for role in roles {
            let entry = format!("role \"{}\"", role.name);
            self.name(&entry, &role.name, MAX_ROLE_NAME)?;
            if !names.insert(role.name.to_ascii_lowercase()) {
                return Err(self.invalid(&entry, "declared twice"));
            }
            let trust_entry = format!("{entry} trust policy");
            let trust = self.policy(
                &trust_entry,
                &role.trust_policy,
                PolicyKind::Trust,
                MAX_IAM_POLICY_BYTES,
            )?;
            if role.description.as_deref().is_some_and(|d| {
                d.chars().count() > MAX_DESCRIPTION_CHARS
                    || !d
                        .chars()
                        .all(|c| matches!(c, '\t' | '\n' | '\r' | ' '..='~' | '\u{a1}'..='\u{ff}'))
            }) {
                return Err(self.invalid(&entry, "invalid description"));
            }
            let max_session_secs = role.max_session_duration.unwrap_or(MIN_SESSION_SECS);
            if !(MIN_SESSION_SECS..=MAX_SESSION_SECS).contains(&max_session_secs) {
                return Err(self.invalid(
                    &entry,
                    "max_session_duration must be between 3600 and 43200",
                ));
            }
            let policies = self.inline_policies(&entry, &role.policies, MAX_ROLE_POLICY_CHARS)?;
            principals.extend(
                trust
                    .named_principals()
                    .map(|p| (trust_entry.clone(), p.clone())),
            );
            seeds.push(SeedRole {
                role: NewRole {
                    name: role.name,
                    unique_id: credentials::role_id()?,
                    trust_policy: trust.to_json(ACCOUNT_PLACEHOLDER),
                    description: role.description,
                    max_session_secs,
                },
                policies,
            });
        }
        Ok(seeds)
    }

    fn buckets(
        &self,
        buckets: Vec<BucketDecl>,
        principals: &mut Vec<(String, PrincipalRef)>,
    ) -> Result<Vec<SeedBucket>, BootstrapError> {
        let mut names = HashSet::new();
        let mut seeds = Vec::with_capacity(buckets.len());
        for bucket in buckets {
            let entry = format!("bucket \"{}\"", bucket.name);
            if !s3s::path::check_bucket_name(&bucket.name) {
                return Err(self.invalid(&entry, "invalid bucket name"));
            }
            if !names.insert(bucket.name.clone()) {
                return Err(self.invalid(&entry, "declared twice"));
            }
            let public_access_block = match bucket.public_access_block {
                Some(Switch::On) => Some(PublicAccessBlock::ALL),
                Some(Switch::Off) => None,
                None => self
                    .settings
                    .default_public_access_block
                    .then_some(PublicAccessBlock::ALL),
            };
            let policy = match &bucket.policy {
                None => None,
                Some(text) => {
                    let policy_entry = format!("{entry} policy");
                    let policy = self.policy(
                        &policy_entry,
                        text,
                        PolicyKind::Bucket {
                            bucket: &bucket.name,
                        },
                        MAX_BUCKET_POLICY_BYTES,
                    )?;
                    if public_access_block.is_some() && is_public(&policy) {
                        return Err(self.invalid(
                            &policy_entry,
                            "a public policy needs public_access_block = \"off\"",
                        ));
                    }
                    principals.extend(
                        policy
                            .named_principals()
                            .map(|p| (policy_entry.clone(), p.clone())),
                    );
                    Some(policy.to_json(ACCOUNT_PLACEHOLDER))
                }
            };
            let cors = if bucket.cors.is_empty() {
                None
            } else {
                let config = CorsConfig::from_dto(&cors_dto(bucket.cors))
                    .map_err(|e| self.invalid(&format!("{entry} cors"), s3_message(&e)))?;
                Some(config.to_json())
            };
            let website = match bucket.website {
                None => None,
                Some(website) => {
                    let config = WebsiteConfig::from_dto(&website_dto(website))
                        .map_err(|e| self.invalid(&format!("{entry} website"), s3_message(&e)))?;
                    Some(config.to_json())
                }
            };
            seeds.push(SeedBucket {
                name: bucket.name,
                versioning: bucket.versioning.map(|v| v == VersioningDecl::Enabled),
                public_access_block,
                policy,
                cors,
                website,
            });
        }
        Ok(seeds)
    }
}

fn s3_message(error: &S3Error) -> String {
    error
        .message()
        .unwrap_or_else(|| error.code().as_str())
        .to_owned()
}

fn cors_dto(rules: Vec<CorsRuleDecl>) -> CORSConfiguration {
    let listed = |list: Vec<String>| (!list.is_empty()).then_some(list);
    CORSConfiguration {
        cors_rules: rules
            .into_iter()
            .map(|rule| CORSRule {
                allowed_headers: listed(rule.allowed_headers),
                allowed_methods: rule.allowed_methods,
                allowed_origins: rule.allowed_origins,
                expose_headers: listed(rule.expose_headers),
                id: rule.id,
                max_age_seconds: rule.max_age_seconds,
            })
            .collect(),
    }
}

fn website_dto(website: WebsiteDecl) -> WebsiteConfiguration {
    WebsiteConfiguration {
        error_document: website.error_document.map(|key| ErrorDocument { key }),
        index_document: website
            .index_document
            .map(|suffix| IndexDocument { suffix }),
        redirect_all_requests_to: website
            .redirect_all_requests_to
            .map(|r| RedirectAllRequestsTo {
                host_name: r.host_name,
                protocol: r.protocol.map(Protocol::from),
            }),
        routing_rules: None,
    }
}

/// Validates the whole file without touching the store; the first failure in file order (users,
/// roles, buckets) is returned.
pub fn seeds(
    path: &Path,
    file: BootstrapFile,
    settings: &Settings<'_>,
) -> Result<Seeds, BootstrapError> {
    let check = Check { path, settings };
    let mut principals = Vec::new();
    let users = check.users(file.users)?;
    let roles = check.roles(file.roles, &mut principals)?;
    let buckets = check.buckets(file.buckets, &mut principals)?;
    let has_secrets = users.iter().any(|u| !u.keys.is_empty());
    Ok(Seeds {
        users,
        roles,
        buckets,
        principals,
        has_secrets,
    })
}

/// A principal counts when the file declares it under exactly that name, or the store holds it
/// under exactly that name (as `mucket_iam::missing_principal` decides at runtime).
async fn missing_principal(
    store: &Store,
    seeds: &Seeds,
    principal: &PrincipalRef,
) -> Result<Option<String>, StoreError> {
    let (stored, name) = match principal {
        PrincipalRef::Anyone | PrincipalRef::Account => return Ok(None),
        PrincipalRef::User(name) => {
            if seeds.users.iter().any(|u| u.name == *name) {
                return Ok(None);
            }
            (store.get_user(name).await.map(|u| u.name), name)
        }
        PrincipalRef::Role(name) | PrincipalRef::Session { role: name, .. } => {
            if seeds.roles.iter().any(|r| r.role.name == *name) {
                return Ok(None);
            }
            (store.get_role(name).await.map(|r| r.name), name)
        }
    };
    match stored {
        Ok(stored) if stored == *name => Ok(None),
        Ok(_) | Err(StoreError::NoSuchEntity) => Ok(Some(name.clone())),
        Err(e) => Err(e),
    }
}

pub async fn apply(store: &Store, path: &Path, seeds: Seeds) -> Result<Report, BootstrapError> {
    let store_error = |entry: String, source: StoreError| BootstrapError::Store {
        path: path.to_path_buf(),
        entry,
        source,
    };
    for (entry, principal) in &seeds.principals {
        if let Some(name) = missing_principal(store, &seeds, principal)
            .await
            .map_err(|e| store_error(entry.clone(), e))?
        {
            return Err(BootstrapError::Invalid {
                path: path.to_path_buf(),
                entry: entry.clone(),
                message: format!("principal {name} is not declared and does not exist"),
            });
        }
    }
    let invalid_case = |entry: String, stored: &str| BootstrapError::Invalid {
        path: path.to_path_buf(),
        entry,
        message: format!("exists as \"{stored}\""),
    };
    for user in &seeds.users {
        let entry = format!("user \"{}\"", user.name);
        match store.get_user(&user.name).await {
            Ok(stored) if stored.name != user.name => {
                return Err(invalid_case(entry, &stored.name));
            }
            Ok(_) | Err(StoreError::NoSuchEntity) => {}
            Err(e) => return Err(store_error(entry, e)),
        }
    }
    for role in &seeds.roles {
        let entry = format!("role \"{}\"", role.role.name);
        match store.get_role(&role.role.name).await {
            Ok(stored) if stored.name != role.role.name => {
                return Err(invalid_case(entry, &stored.name));
            }
            Ok(_) | Err(StoreError::NoSuchEntity) => {}
            Err(e) => return Err(store_error(entry, e)),
        }
    }
    let mut report = Report::default();
    let mut record = |entry: String, seeded: Seeded| match seeded {
        Seeded::Created => {
            tracing::info!(entry = %entry, "bootstrap created");
            report.created.push(entry);
        }
        Seeded::Exists => {
            tracing::debug!(entry = %entry, "bootstrap skipped, exists");
            report.existing.push(entry);
        }
    };
    for user in seeds.users {
        let entry = format!("user \"{}\"", user.name);
        match store.seed_user(user).await {
            Ok(seeded) => record(entry, seeded),
            Err(e) => return Err(store_error(entry, e)),
        }
    }
    for role in seeds.roles {
        let entry = format!("role \"{}\"", role.role.name);
        match store.seed_role(role).await {
            Ok(seeded) => record(entry, seeded),
            Err(e) => return Err(store_error(entry, e)),
        }
    }
    for bucket in seeds.buckets {
        let entry = format!("bucket \"{}\"", bucket.name);
        match store.seed_bucket(bucket).await {
            Ok(seeded) => record(entry, seeded),
            Err(e) => return Err(store_error(entry, e)),
        }
    }
    tracing::info!(
        file = %path.display(),
        created = report.created.len(),
        existing = report.existing.len(),
        "bootstrap applied"
    );
    Ok(report)
}

fn read(path: &Path) -> Result<(String, Metadata), BootstrapError> {
    let read_error = |source| BootstrapError::Read {
        path: path.to_path_buf(),
        source,
    };
    let file = File::open(path).map_err(read_error)?;
    let metadata = file.metadata().map_err(read_error)?;
    if metadata.len() > MAX_BOOTSTRAP_BYTES {
        return Err(BootstrapError::TooLarge {
            path: path.to_path_buf(),
        });
    }
    let mut text = String::new();
    file.take(MAX_BOOTSTRAP_BYTES + 1)
        .read_to_string(&mut text)
        .map_err(read_error)?;
    if text.len() as u64 > MAX_BOOTSTRAP_BYTES {
        return Err(BootstrapError::TooLarge {
            path: path.to_path_buf(),
        });
    }
    Ok((text, metadata))
}

#[cfg(unix)]
fn warn_if_readable(path: &Path, metadata: &Metadata) {
    let mode = metadata.permissions().mode();
    if readable_by_others(mode) {
        tracing::warn!(
            file = %path.display(),
            mode = %format!("{:o}", mode & 0o777),
            "bootstrap file contains secret keys and is readable by group or others"
        );
    }
}

#[cfg(not(unix))]
fn warn_if_readable(_path: &Path, _metadata: &Metadata) {}

pub async fn run(
    store: &Store,
    path: &Path,
    settings: &Settings<'_>,
) -> Result<Report, BootstrapError> {
    let (text, metadata) = read(path)?;
    let file = parse(path, &text)?;
    let seeds = seeds(path, file, settings)?;
    if seeds.has_secrets {
        warn_if_readable(path, &metadata);
    }
    apply(store, path, seeds).await
}

#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) fn readable_by_others(mode: u32) -> bool {
    mode & 0o077 != 0
}

#[cfg(test)]
mod tests {
    use mucket_store::StoreError;

    use super::*;

    const EXAMPLE: &str = r#"[[user]]
name = "app"                                         # 1–64 of [A-Za-z0-9_+=,.@-]
access_keys = [{ access_key = "EXAMPLEAPPKEY0000001", secret_key = "change-me-app-secret" }]   # 0–2; no AWS key shape is required
[user.policies]                                      # policy name (1–128 of the same set) → identity policy JSON
read-write = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}'''

[[role]]
name = "uploader"
trust_policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/app"},"Action":"sts:AssumeRole"}]}'''
description = "uploads only"                          # optional, ≤ 1,000 characters
max_session_duration = 3600                           # optional, 3,600–43,200, default 3,600
[role.policies]
put = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::media/*"}]}'''

[[bucket]]
name = "media"
versioning = "enabled"                                # "enabled" | "suspended"; absent = unversioned
public_access_block = "off"                           # "on" | "off"; absent = MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK
policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*"}]}'''
[[bucket.cors]]                                       # one table per rule, in order
allowed_origins = ["https://app.example"]
allowed_methods = ["GET", "PUT"]
allowed_headers = ["*"]                               # optional
expose_headers = ["ETag"]                             # optional
max_age_seconds = 600                                 # optional
id = "app"                                            # optional
[bucket.website]
index_document = "index.html"                         # or redirect_all_requests_to = { host_name = "example.com", protocol = "https" }
error_document = "404.html"                           # optional
"#;

    const ALLOW_ALL: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}"#;
    const TRUST: &str = r#"{"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sts:AssumeRole"}]}"#;
    const MFA: &str = r#"{"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bk1/*","Condition":{"NumericLessThan":{"aws:MultiFactorAuthAge":"3600"}}}]}"#;
    const PUBLIC: &str = r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*"}]}"#;
    const WITH_PRINCIPAL: &str =
        r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*"}]}"#;
    const NO_PRINCIPAL: &str = r#"{"Statement":[{"Effect":"Allow","Action":"sts:AssumeRole"}]}"#;

    fn settings() -> Settings<'static> {
        Settings {
            account_id: "000000000000",
            root_access_key: "rootkey",
            default_public_access_block: true,
        }
    }

    fn path() -> &'static Path {
        Path::new("/etc/mucket/bootstrap.toml")
    }

    fn validate(text: &str) -> Result<Seeds, BootstrapError> {
        seeds(path(), parse(path(), text)?, &settings())
    }

    fn invalid(text: &str) -> (String, String) {
        match validate(text) {
            Err(BootstrapError::Invalid { entry, message, .. }) => (entry, message),
            other => panic!("expected Invalid: {other:?}"),
        }
    }

    fn policy_error(text: &str, kind: PolicyKind<'_>) -> String {
        Policy::parse(text, kind, "000000000000").unwrap_err().0
    }

    fn user_with_key(name: &str, key: &str, secret: &str) -> String {
        format!(
            "[[user]]\nname = \"{name}\"\naccess_keys = [{{ access_key = \"{key}\", secret_key = \"{secret}\" }}]\n"
        )
    }

    fn user_with_policy(policy: &str) -> String {
        format!("[[user]]\nname = \"u\"\n[user.policies]\np = '''{policy}'''\n")
    }

    fn role(name: &str, trust: &str, extra: &str) -> String {
        format!("[[role]]\nname = \"{name}\"\ntrust_policy = '''{trust}'''\n{extra}")
    }

    /// A valid identity policy of exactly `len` bytes (and as many counted characters).
    fn padded(len: usize) -> String {
        let head = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*","Sid":""#;
        let tail = r#""}]}"#;
        format!("{head}{}{tail}", "a".repeat(len - head.len() - tail.len()))
    }

    fn bucket(extra: &str) -> String {
        format!("[[bucket]]\nname = \"bk1\"\n{extra}")
    }

    /// One row per validation rule: (file, entry, message).
    fn invalid_rows() -> Vec<(String, String, String)> {
        let long_user = "n".repeat(65);
        let long_key = "K".repeat(129);
        let half = padded(6_000);
        let rows: Vec<(String, String, &str)> = vec![
            ("[[user]]\nname = \"a b\"".into(), r#"user "a b""#.into(), "invalid name"),
            ("[[user]]\nname = \"\"".into(), r#"user """#.into(), "invalid name"),
            (
                format!("[[user]]\nname = \"{long_user}\""),
                format!("user \"{long_user}\""),
                "invalid name",
            ),
            (
                "[[user]]\nname = \"Ann\"\n[[user]]\nname = \"ann\"".into(),
                r#"user "ann""#.into(),
                "declared twice",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [{ access_key = \"KEY001\", secret_key = \"SECRET-one-1\" }, { access_key = \"KEY002\", secret_key = \"SECRET-two-2\" }, { access_key = \"KEY003\", secret_key = \"SECRET-three-3\" }]".into(),
                r#"user "u""#.into(),
                "a user has at most 2 access keys",
            ),
            (
                user_with_key("u", "ab", "SECRET-ab-12"),
                r#"user "u" access key "ab""#.into(),
                "access_key must be 3 to 128 letters and digits",
            ),
            (
                user_with_key("u", "has-dash", "SECRET-dash-1"),
                r#"user "u" access key "has-dash""#.into(),
                "access_key must be 3 to 128 letters and digits",
            ),
            (
                user_with_key("u", &long_key, "SECRET-long-1"),
                format!("user \"u\" access key \"{long_key}\""),
                "access_key must be 3 to 128 letters and digits",
            ),
            (
                user_with_key("u", "rootkey", "SECRET-root-1"),
                r#"user "u" access key "rootkey""#.into(),
                "access_key is the root access key",
            ),
            (
                user_with_key("u", "KEY001", "SECRET-one-1")
                    + &user_with_key("v", "KEY001", "SECRET-dup-1"),
                r#"user "v" access key "KEY001""#.into(),
                "declared twice",
            ),
            (
                user_with_key("u", "KEY001", "short"),
                r#"user "u" access key "KEY001""#.into(),
                "secret_key must be 8 to 128 visible ASCII characters",
            ),
            (
                user_with_key("u", "KEY001", "SECRET with-space"),
                r#"user "u" access key "KEY001""#.into(),
                "secret_key must be 8 to 128 visible ASCII characters",
            ),
            (
                user_with_key("u", "KEY001", &format!("S{}", "s".repeat(128))),
                r#"user "u" access key "KEY001""#.into(),
                "secret_key must be 8 to 128 visible ASCII characters",
            ),
            (
                "[[user]]\nname = \"u\"\n[user.policies]\n\"bad name\" = '{}'".into(),
                r#"user "u" policy "bad name""#.into(),
                "invalid name",
            ),
            (
                user_with_policy(&padded(10_241)),
                r#"user "u" policy "p""#.into(),
                "policy is larger than 10240 bytes",
            ),
            (
                user_with_policy(&padded(2_049)),
                r#"user "u""#.into(),
                "Maximum policy size of 2048 characters exceeded",
            ),
            (
                role("r", TRUST, "") + &role("R", TRUST, ""),
                r#"role "R""#.into(),
                "declared twice",
            ),
            (
                role("r", TRUST, "max_session_duration = 3599\n"),
                r#"role "r""#.into(),
                "max_session_duration must be between 3600 and 43200",
            ),
            (
                role("r", TRUST, "max_session_duration = 43201\n"),
                r#"role "r""#.into(),
                "max_session_duration must be between 3600 and 43200",
            ),
            (
                role("r", TRUST, &format!("description = \"{}\"\n", "d".repeat(1001))),
                r#"role "r""#.into(),
                "invalid description",
            ),
            (
                role("r", TRUST, "description = \"\\u0001\"\n"),
                r#"role "r""#.into(),
                "invalid description",
            ),
            (
                role(
                    "r",
                    TRUST,
                    &format!("[role.policies]\na = '''{half}'''\nb = '''{half}'''\n"),
                ),
                r#"role "r""#.into(),
                "Maximum policy size of 10240 characters exceeded",
            ),
            (
                role("r r", TRUST, ""),
                r#"role "r r""#.into(),
                "invalid name",
            ),
            (
                "[[bucket]]\nname = \"Bad_Name\"".into(),
                r#"bucket "Bad_Name""#.into(),
                "invalid bucket name",
            ),
            (
                bucket("") + &bucket(""),
                r#"bucket "bk1""#.into(),
                "declared twice",
            ),
            (
                bucket(&format!(
                    "policy = '''{}'''",
                    " ".repeat(MAX_BUCKET_POLICY_BYTES + 1)
                )),
                r#"bucket "bk1" policy"#.into(),
                "policy is larger than 20480 bytes",
            ),
            (
                format!("[[bucket]]\nname = \"media\"\npolicy = '''{PUBLIC}'''"),
                r#"bucket "media" policy"#.into(),
                "a public policy needs public_access_block = \"off\"",
            ),
            (
                format!(
                    "[[bucket]]\nname = \"media\"\npublic_access_block = \"on\"\npolicy = '''{PUBLIC}'''"
                ),
                r#"bucket "media" policy"#.into(),
                "a public policy needs public_access_block = \"off\"",
            ),
            (
                bucket("[[bucket.cors]]\nallowed_origins = [\"*\"]\nallowed_methods = [\"PATCH\"]"),
                r#"bucket "bk1" cors"#.into(),
                "Found unsupported HTTP method in CORS config. Unsupported method is PATCH",
            ),
            (
                bucket("[[bucket.cors]]\nallowed_origins = [\"*\"]\nallowed_methods = [\"GET\"]\nexpose_headers = [\"x-*\"]"),
                r#"bucket "bk1" cors"#.into(),
                "ExposeHeader \"x-*\" contains wildcard. We currently do not support wildcard for ExposeHeader.",
            ),
            (
                bucket("[bucket.website]\nerror_document = \"e.html\""),
                r#"bucket "bk1" website"#.into(),
                "A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty",
            ),
            (
                bucket("[bucket.website]\nindex_document = \"a/b\""),
                r#"bucket "bk1" website"#.into(),
                "The IndexDocument Suffix is not well formed",
            ),
            (
                bucket("[bucket.website]\nindex_document = \"i.html\"\nredirect_all_requests_to = { host_name = \"example.com\" }"),
                r#"bucket "bk1" website"#.into(),
                "RedirectAllRequestsTo cannot be provided in conjunction with other Routing Rules.",
            ),
            (
                bucket("[bucket.website]\nredirect_all_requests_to = { host_name = \"example.com\", protocol = \"ftp\" }"),
                r#"bucket "bk1" website"#.into(),
                "Invalid protocol, protocol can be http or https. If not defined the protocol will be selected automatically.",
            ),
        ];
        let mut rows: Vec<(String, String, String)> = rows
            .into_iter()
            .map(|(text, entry, message)| (text, entry, message.to_owned()))
            .collect();
        rows.extend([
            (
                user_with_policy(WITH_PRINCIPAL),
                r#"user "u" policy "p""#.to_owned(),
                policy_error(WITH_PRINCIPAL, PolicyKind::Identity),
            ),
            (
                role("r", NO_PRINCIPAL, ""),
                r#"role "r" trust policy"#.to_owned(),
                policy_error(NO_PRINCIPAL, PolicyKind::Trust),
            ),
            (
                bucket(&format!(
                    "public_access_block = \"off\"\npolicy = '''{MFA}'''"
                )),
                r#"bucket "bk1" policy"#.to_owned(),
                policy_error(MFA, PolicyKind::Bucket { bucket: "bk1" }),
            ),
            (
                bucket("[[bucket.cors]]\nallowed_origins = []\nallowed_methods = [\"GET\"]"),
                r#"bucket "bk1" cors"#.to_owned(),
                cors_error(),
            ),
        ]);
        rows
    }

    fn cors_error() -> String {
        let dto = CORSConfiguration {
            cors_rules: vec![CORSRule {
                allowed_methods: vec!["GET".into()],
                ..CORSRule::default()
            }],
        };
        s3_message(&CorsConfig::from_dto(&dto).unwrap_err())
    }

    #[test]
    fn parses_the_documented_example() {
        let file = parse(path(), EXAMPLE).unwrap();
        assert_eq!(file.users.len(), 1);
        assert_eq!(file.users[0].name, "app");
        assert_eq!(file.users[0].access_keys.len(), 1);
        assert_eq!(file.users[0].policies.len(), 1);
        assert_eq!(file.roles.len(), 1);
        assert_eq!(file.roles[0].policies.len(), 1);
        assert_eq!(file.roles[0].max_session_duration, Some(3600));
        assert_eq!(file.roles[0].description.as_deref(), Some("uploads only"));
        assert_eq!(file.buckets.len(), 1);
        let bucket = &file.buckets[0];
        assert_eq!(bucket.versioning, Some(VersioningDecl::Enabled));
        assert_eq!(bucket.public_access_block, Some(Switch::Off));
        assert!(bucket.policy.is_some());
        assert_eq!(bucket.cors.len(), 1);
        assert_eq!(bucket.cors[0].max_age_seconds, Some(600));
        assert_eq!(bucket.cors[0].id.as_deref(), Some("app"));
        let website = bucket.website.as_ref().unwrap();
        assert_eq!(website.index_document.as_deref(), Some("index.html"));
        assert_eq!(website.error_document.as_deref(), Some("404.html"));

        let seeds = seeds(path(), file, &settings()).unwrap();
        assert!(seeds.has_secrets);
        let user = &seeds.users[0];
        assert_eq!(user.keys[0].access_key_id, "EXAMPLEAPPKEY0000001");
        assert_eq!(user.keys[0].secret_key, "change-me-app-secret");
        assert_eq!(user.policies[0].name, "read-write");
        assert_eq!(user.policies[0].counted_chars, counted_chars(ALLOW_ALL));
        let role = &seeds.roles[0];
        assert_eq!(role.role.max_session_secs, 3600);
        assert_eq!(role.role.description.as_deref(), Some("uploads only"));
        assert_eq!(role.policies[0].name, "put");
        let bucket = &seeds.buckets[0];
        assert_eq!(bucket.versioning, Some(true));
        assert_eq!(bucket.public_access_block, None);
        assert!(bucket.policy.is_some() && bucket.cors.is_some() && bucket.website.is_some());
        assert_eq!(
            seeds.principals,
            vec![
                (
                    r#"role "uploader" trust policy"#.to_owned(),
                    PrincipalRef::User("app".into())
                ),
                (r#"bucket "media" policy"#.to_owned(), PrincipalRef::Anyone),
            ]
        );
    }

    #[test]
    fn suspended_versioning_and_a_redirect_website() {
        let seeds = validate(&bucket(
            "versioning = \"suspended\"\n[bucket.website]\nredirect_all_requests_to = { host_name = \"example.com\", protocol = \"https\" }",
        ))
        .unwrap();
        let b = &seeds.buckets[0];
        assert_eq!(b.versioning, Some(false));
        assert!(b.website.as_deref().unwrap().contains("example.com"));
        assert!(b.cors.is_none() && b.policy.is_none());
        assert!(!seeds.has_secrets);
        assert_eq!(validate(&bucket("")).unwrap().buckets[0].versioning, None);
    }

    #[test]
    fn an_empty_file_is_valid() {
        let file = parse(path(), "").unwrap();
        assert_eq!(
            file,
            BootstrapFile {
                users: vec![],
                roles: vec![],
                buckets: vec![],
            }
        );
        let seeds = seeds(path(), file, &settings()).unwrap();
        assert!(seeds.users.is_empty() && seeds.roles.is_empty() && seeds.buckets.is_empty());
        assert!(seeds.principals.is_empty());
        assert!(!seeds.has_secrets);
    }

    #[test]
    fn unknown_keys_are_rejected() {
        for (text, key) in [
            ("[[bukket]]\nname='x'", "bukket"),
            ("[[user]]\nnam='x'", "nam"),
            (
                "[[user]]\nname='x'\naccess_keys=[{access_key='abc', secret_key='SECRET-xx-1', expires=1}]",
                "expires",
            ),
            ("[[role]]\nname='r'\ntrust_policy='{}'\npath='/'", "path"),
            (
                "[[bucket]]\nname='b'\n[[bucket.cors]]\nalowed_origins=['*']\nallowed_methods=['GET']",
                "alowed_origins",
            ),
            ("[[bucket]]\nname='b'\nencryption='AES256'", "encryption"),
            (
                "[[bucket]]\nname='b'\n[bucket.website]\nindex_document='i'\nrouting_rules=[]",
                "routing_rules",
            ),
            (
                "[[bucket]]\nname='b'\n[bucket.website]\nredirect_all_requests_to={host_name='h', port=1}",
                "port",
            ),
            (
                "[[bucket]]\nname='b'\nversioning='Enabled'",
                "unknown variant, expected `enabled`",
            ),
            (
                "[[bucket]]\nname='b'\npublic_access_block='yes'",
                "unknown variant, expected `on` or `off`",
            ),
        ] {
            match parse(path(), text) {
                Err(BootstrapError::Parse { message, .. }) => {
                    assert!(message.contains(key), "{text}: {message}");
                    assert!(message.starts_with("line "), "{text}: {message}");
                }
                other => panic!("{text}: {other:?}"),
            }
        }
        for text in [
            "[[user]\nname='x'",
            "[[user]]\nname='u'\n[user.policies]\np='{}'\np='{}'",
        ] {
            assert!(
                matches!(parse(path(), text), Err(BootstrapError::Parse { .. })),
                "{text}"
            );
        }
    }

    #[test]
    fn parse_errors_give_line_and_column() {
        let err = parse(path(), "[[user]]\nname = 'u'\n  bogus = 1\n").unwrap_err();
        let BootstrapError::Parse { message, .. } = err else {
            panic!("{err:?}");
        };
        assert!(message.starts_with("line 3, column 3: "), "{message}");
        for (text, expected) in [
            (
                "[[user]]\nname = 'u'\naccess_keys = \"AKIAX:TopSecret\"",
                "line 3, column 15: invalid type, expected a sequence",
            ),
            (
                "[[user]]\nname = 'u'\naccess_keys = [\"TopSecret\"]",
                "line 3, column 16: invalid type, expected struct KeyDecl",
            ),
        ] {
            let err = parse(path(), text).unwrap_err();
            let shown = format!("{err} {err:?}");
            assert!(shown.contains(expected), "{shown}");
            assert!(!shown.contains("TopSecret"), "{shown}");
        }
    }

    #[test]
    fn redaction_is_default_deny() {
        for (message, expected) in [
            (
                "unknown variant `TopSecret`, expected `enabled` or `suspended`",
                "unknown variant, expected `enabled` or `suspended`",
            ),
            (
                "invalid type: string \"TopSecret, expected x\", expected u32",
                "invalid type, expected u32",
            ),
            (
                "invalid value: integer `-5`, expected u32",
                "invalid value, expected u32",
            ),
            (
                "unknown field `nam`, expected `name`",
                "unknown field `nam`, expected `name`",
            ),
            ("missing field `name`", "missing field `name`"),
            (
                "duplicate key `p` in table `user.policies`",
                "duplicate key `p` in table `user.policies`",
            ),
            (
                "invalid table header\nexpected `.`, `]]`",
                "invalid table header\nexpected `.`, `]]`",
            ),
            ("invalid basic string", "invalid basic string"),
            ("unexpected keys in table: TopSecret", INVALID_VALUE),
            ("TopSecret", INVALID_VALUE),
            ("", INVALID_VALUE),
            ("invalid TopSecret", INVALID_VALUE),
            ("unknown field `a`\nTopSecret", INVALID_VALUE),
        ] {
            assert_eq!(redacted(message), expected, "{message}");
        }
    }

    /// Every field of the model, given a wrong type or an unknown variant that carries the marker.
    #[test]
    fn no_field_echoes_a_wrong_value() {
        const M: &str = "MarkerLeak4242";
        let key = "access_keys = [{ access_key = \"KEY001\", secret_key = \"SECRET-ok-01\" }]";
        let user = |line: &str| format!("[[user]]\nname = \"u\"\n{line}");
        let key_field =
            |line: &str| format!("[[user]]\nname = \"u\"\naccess_keys = [{{ {line} }}]");
        let role = |line: &str| format!("[[role]]\nname = \"r\"\ntrust_policy = '{{}}'\n{line}");
        let bucket = |line: &str| format!("[[bucket]]\nname = \"bk1\"\n{line}");
        let cors = |line: &str| {
            bucket(&format!(
                "[[bucket.cors]]\nallowed_origins = [\"*\"]\nallowed_methods = [\"GET\"]\n{line}"
            ))
        };
        let website = |line: &str| bucket(&format!("[bucket.website]\n{line}"));
        let s = format!("\"{M}\"");
        let a = format!("[\"{M}\"]");
        let t = format!("{{ x = \"{M}\" }}");
        let mut files = vec![
            format!("user = {s}"),
            format!("user = {a}"),
            format!("role = {a}"),
            format!("bucket = {s}"),
            format!("[[user]]\nname = {a}"),
            user(&format!("access_keys = {s}")),
            user(&format!("access_keys = {a}")),
            user(&format!("access_keys = {t}")),
            user(&format!("access_keys = [{a}]")),
            key_field(&format!("access_key = {a}, secret_key = {s}")),
            key_field(&format!("access_key = \"KEY001\", secret_key = {a}")),
            key_field(&format!("access_key = \"KEY001\", secret_key = {t}")),
            key_field(&format!(
                "access_key = \"KEY001\", secret_key = 1, note = {s}"
            )),
            user(&format!("policies = {s}")),
            user(&format!("policies = {{ p = {a} }}")),
            format!("{}\n{key}\npolicies = {a}", user("")),
            format!("[[role]]\nname = \"r\"\ntrust_policy = {a}"),
            role(&format!("description = {a}")),
            role(&format!("max_session_duration = {s}")),
            role(&format!("policies = {{ p = {t} }}")),
            bucket(&format!("versioning = {s}")),
            bucket(&format!("versioning = {a}")),
            bucket(&format!("public_access_block = {s}")),
            bucket(&format!("public_access_block = {t}")),
            bucket(&format!("policy = {a}")),
            bucket(&format!("cors = {s}")),
            bucket(&format!("website = {s}")),
            cors(&format!("id = {a}")),
            cors(&format!("allowed_headers = {s}")),
            cors(&format!("expose_headers = {t}")),
            cors(&format!("max_age_seconds = {s}")),
            bucket(&format!(
                "[[bucket.cors]]\nallowed_origins = {s}\nallowed_methods = [\"GET\"]"
            )),
            bucket(&format!(
                "[[bucket.cors]]\nallowed_origins = [\"*\"]\nallowed_methods = {t}"
            )),
            website(&format!("index_document = {a}")),
            website(&format!("error_document = {t}")),
            website(&format!("redirect_all_requests_to = {s}")),
            website(&format!("redirect_all_requests_to = {{ host_name = {a} }}")),
            website(&format!(
                "redirect_all_requests_to = {{ host_name = \"h\", protocol = {a} }}"
            )),
        ];
        files.push(format!("x = \"{M}\" \"{M}\""));
        files.push(format!("[[user]]\nname = \"{M}"));
        for text in &files {
            let err = parse(path(), text).unwrap_err();
            assert!(
                matches!(err, BootstrapError::Parse { .. }),
                "{text}: {err:?}"
            );
            let shown = format!("{err} {err:?}");
            assert!(!shown.contains(M), "{text}\n{shown}");
            assert!(shown.contains("line "), "{shown}");
        }
    }

    #[test]
    fn invalid_entries_name_the_entry() {
        for (text, entry, message) in invalid_rows() {
            assert_eq!(invalid(&text), (entry, message), "{text}");
        }
    }

    #[test]
    fn limits_hold_at_the_boundary() {
        validate(&user_with_policy(&padded(2_048))).unwrap();
        validate(&user_with_key("u", &"K".repeat(128), &"s".repeat(128))).unwrap();
        validate(&user_with_key("u", "abc", "12345678")).unwrap();
        validate(&role("r", TRUST, "max_session_duration = 43200\n")).unwrap();
        let ten_k = padded(5_120);
        validate(&role(
            "r",
            TRUST,
            &format!("[role.policies]\na = '''{ten_k}'''\nb = '''{ten_k}'''\n"),
        ))
        .unwrap();
        validate(&user_with_policy(&format!(
            "{}{}",
            padded(2_048),
            " ".repeat(10_240 - 2_048)
        )))
        .unwrap();
    }

    #[test]
    fn the_first_failure_in_file_order_wins() {
        let text = "[[bucket]]\nname = \"Bad_Name\"\n[[role]]\nname = \"r r\"\ntrust_policy = '{}'\n[[user]]\nname = \"a b\"";
        assert_eq!(
            invalid(text),
            (r#"user "a b""#.into(), "invalid name".into())
        );
        let text = "[[bucket]]\nname = \"Bad_Name\"\n[[role]]\nname = \"r r\"\ntrust_policy = '{}'";
        assert_eq!(
            invalid(text),
            (r#"role "r r""#.into(), "invalid name".into())
        );
    }

    #[test]
    fn policies_are_stored_canonical_and_account_free() {
        let policy = r#"{ "Version": "2012-10-17", "Statement": [ { "Effect": "Allow", "Principal": { "AWS": "arn:aws:iam::000000000000:user/app" }, "Action": "s3:GetObject", "Resource": "arn:aws:s3:::media/*" } ] }"#;
        let seeds = validate(&format!(
            "[[bucket]]\nname = \"media\"\npolicy = '''{policy}'''"
        ))
        .unwrap();
        let stored = seeds.buckets[0].policy.as_deref().unwrap();
        assert!(stored.contains(ACCOUNT_PLACEHOLDER), "{stored}");
        assert!(!stored.contains("000000000000"), "{stored}");
        assert_eq!(
            stored,
            Policy::parse(
                policy,
                PolicyKind::Bucket { bucket: "media" },
                "000000000000"
            )
            .unwrap()
            .to_json(ACCOUNT_PLACEHOLDER)
        );
        assert_eq!(
            seeds.principals,
            vec![(
                r#"bucket "media" policy"#.to_owned(),
                PrincipalRef::User("app".into())
            )]
        );

        let seeds = validate(EXAMPLE).unwrap();
        for (document, kind) in [
            (&seeds.users[0].policies[0].document, PolicyKind::Identity),
            (&seeds.roles[0].policies[0].document, PolicyKind::Identity),
            (&seeds.roles[0].role.trust_policy, PolicyKind::Trust),
        ] {
            let reparsed = Policy::parse(document, kind, ACCOUNT_PLACEHOLDER).unwrap();
            assert_eq!(*document, reparsed.to_json(ACCOUNT_PLACEHOLDER));
            assert!(!document.contains("000000000000"), "{document}");
        }
    }

    #[test]
    fn default_public_access_block_follows_the_setting() {
        for (declared, default, expected) in [
            ("", true, Some(PublicAccessBlock::ALL)),
            ("", false, None),
            (
                "public_access_block = \"on\"\n",
                true,
                Some(PublicAccessBlock::ALL),
            ),
            (
                "public_access_block = \"on\"\n",
                false,
                Some(PublicAccessBlock::ALL),
            ),
            ("public_access_block = \"off\"\n", true, None),
            ("public_access_block = \"off\"\n", false, None),
        ] {
            let settings = Settings {
                default_public_access_block: default,
                ..settings()
            };
            let text = bucket(declared);
            let seeds = seeds(path(), parse(path(), &text).unwrap(), &settings).unwrap();
            assert_eq!(
                seeds.buckets[0].public_access_block, expected,
                "{text} {default}"
            );
        }
    }

    #[test]
    fn secrets_are_not_in_debug_or_errors() {
        let mut secrets = vec!["change-me-app-secret".to_owned()];
        let mut shown = vec![
            format!("{:?}", parse(path(), EXAMPLE).unwrap()),
            format!("{:?}", validate(EXAMPLE).unwrap()),
        ];
        for (text, _, _) in invalid_rows() {
            for part in text.split("secret_key = \"").skip(1) {
                secrets.push(part.split('"').next().unwrap().to_owned());
            }
            let err = validate(&text).unwrap_err();
            shown.push(format!("{err} {err:?}"));
        }
        for (text, secret) in [
            (
                "[[user]]\nname = \"u\"\naccess_keys = [{ access_key = \"KEY001\", secret_key = \"SyntaxSecret-01\" x }]",
                "SyntaxSecret-01",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [{ access_key = \"KEY001\", secret_key = \"SyntaxSecret-02\n\" }]",
                "SyntaxSecret-02",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [{ access_key = \"KEY001\", secret_key = \"SyntaxSecret-03\" }]\nname = \"v\"",
                "SyntaxSecret-03",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [{ access_key = \"KEY001\", secret_key = \"SyntaxSecret-04\", oops = 1 }]",
                "SyntaxSecret-04",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [{ access_key = \"KEY001\", secret_key = 123456789042 }]",
                "123456789042",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [{ access_key = \"KEY001\", secret_key = [\"SyntaxSecret-05\"] }]",
                "SyntaxSecret-05",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = \"AKIAX:TopSecret-06\"",
                "TopSecret-06",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [\"TopSecret-07\"]",
                "TopSecret-07",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [[\"KEY001\", 8]]",
                "KEY001\", 8",
            ),
            (
                "[[role]]\nname = \"r\"\ntrust_policy = '{}'\nmax_session_duration = \"TopSecret-08\"",
                "TopSecret-08",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = { access_key = \"KEY001\", secret_key = \"TopSecret-09\" }",
                "TopSecret-09",
            ),
            (
                "[[user]]\nname = \"u\"\naccess_keys = [{ access_key = 1, secret_key = \"TopSecret-10\" }]",
                "TopSecret-10",
            ),
            (
                "[[user]]\nname = \"TopSecret-11\"\naccess_keys = [{ access_key = \"KEY001\", secret_key = \"x\" }]\npolicies = \"TopSecret-11\"",
                "TopSecret-11",
            ),
            ("user = \"TopSecret-12\"", "TopSecret-12"),
            (
                "[[bucket]]\nname = \"bk1\"\nversioning = \"TopSecretLeak999\"",
                "TopSecretLeak999",
            ),
            (
                "[[bucket]]\nname = \"bk1\"\npublic_access_block = \"TopSecret-14\"",
                "TopSecret-14",
            ),
            ("user = [\"TopSecret-13\"]", "TopSecret-13"),
        ] {
            let err = parse(path(), text).unwrap_err();
            assert!(matches!(err, BootstrapError::Parse { .. }), "{err:?}");
            shown.push(format!("{err} {err:?}"));
            secrets.push(secret.to_owned());
        }
        let store = BootstrapError::Store {
            path: path().to_path_buf(),
            entry: r#"user "app""#.into(),
            source: StoreError::EntityAlreadyExists,
        };
        shown.push(format!("{store} {store:?}"));
        assert!(secrets.len() > 10);
        for (i, text) in shown.iter().enumerate() {
            for (j, secret) in secrets.iter().enumerate() {
                assert!(
                    !text.contains(secret.as_str()),
                    "output {i} shows secret {j}"
                );
            }
        }
    }

    #[test]
    fn readable_by_others_rules() {
        for (mode, expected) in [
            (0o600, false),
            (0o400, false),
            (0o100_600, false),
            (0o640, true),
            (0o604, true),
            (0o644, true),
        ] {
            assert_eq!(readable_by_others(mode), expected, "{mode:o}");
        }
    }

    #[test]
    fn invalid_file_errors() {
        let p = path().to_path_buf();
        assert!(BootstrapError::TooLarge { path: p.clone() }.is_invalid_file());
        assert!(
            validate("[[user]]\nname='a b'")
                .unwrap_err()
                .is_invalid_file()
        );
        assert!(parse(path(), "x").unwrap_err().is_invalid_file());
        let store = BootstrapError::Store {
            path: p,
            entry: String::new(),
            source: StoreError::EntityAlreadyExists,
        };
        assert!(!store.is_invalid_file());
        assert!(!BootstrapError::Credentials(CredentialError).is_invalid_file());
    }
}
