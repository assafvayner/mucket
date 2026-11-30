use http::StatusCode;
use mucket_store::{
    AccessKeyInfo, Entity, IamRole, IamUser, MAX_ROLE_POLICY_CHARS, MAX_USER_POLICY_CHARS, NewRole,
    StoreError,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

use crate::credentials::{self, CredentialError};
use crate::identity::{missing_principal, role_arn, user_arn};
use crate::policy::{ACCOUNT_PLACEHOLDER, MAX_IAM_POLICY_BYTES, Policy, PolicyError, PolicyKind};
use crate::query::{Params, QueryError, elem, iso8601};
use crate::route::Call;

const MAX_USER_NAME: usize = 64;
const MAX_POLICY_NAME: usize = 128;
pub(crate) const MAX_ROLE_NAME: usize = 64;
const MAX_DESCRIPTION_CHARS: usize = 1000;
const DEFAULT_SESSION_SECS: u32 = 3600;
const MAX_SESSION_SECS: u32 = 43_200;
const DEFAULT_MAX_ITEMS: u32 = 100;
const MAX_ITEMS: u32 = 1000;
/// Key ids generated for one CreateAccessKey, GetSessionToken or AssumeRole before giving up: each
/// attempt fails only on the root key id or an id already stored, both of probability ~2^-80.
pub(crate) const KEY_ID_ATTEMPTS: usize = 5;
/// Everything but RFC 3986's unreserved characters.
const RFC3986: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Runs one IAM action; `Some` is the inner XML of its `<{Action}Result>`.
pub(crate) async fn dispatch(call: &Call<'_>, action: &str) -> Result<Option<String>, QueryError> {
    match action {
        "CreateUser" => create_user(call).await.map(Some),
        "GetUser" => get_user(call).await.map(Some),
        "DeleteUser" => delete_user(call).await.map(|()| None),
        "ListUsers" => list_users(call).await.map(Some),
        "CreateAccessKey" => create_access_key(call).await.map(Some),
        "DeleteAccessKey" => delete_access_key(call).await.map(|()| None),
        "ListAccessKeys" => list_access_keys(call).await.map(Some),
        "PutUserPolicy" => put_user_policy(call).await.map(|()| None),
        "GetUserPolicy" => get_user_policy(call).await.map(Some),
        "DeleteUserPolicy" => delete_user_policy(call).await.map(|()| None),
        "ListUserPolicies" => list_user_policies(call).await.map(Some),
        "CreateRole" => create_role(call).await.map(Some),
        "GetRole" => get_role(call).await.map(Some),
        "DeleteRole" => delete_role(call).await.map(|()| None),
        "ListRoles" => list_roles(call).await.map(Some),
        "PutRolePolicy" => put_role_policy(call).await.map(|()| None),
        "GetRolePolicy" => get_role_policy(call).await.map(Some),
        "DeleteRolePolicy" => delete_role_policy(call).await.map(|()| None),
        "ListRolePolicies" => list_role_policies(call).await.map(Some),
        other => Err(QueryError::not_implemented(&format!("IAM action {other}"))),
    }
}

async fn create_user(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["UserName", "Path"])?;
    let name = user_name(&call.params)?;
    root_path(&call.params, "Path")?;
    let unique_id = credentials::user_id().map_err(|_| {
        tracing::error!("generating a user id");
        QueryError::service_failure()
    })?;
    let user = call
        .identities
        .store()
        .create_user(name, &unique_id)
        .await
        .map_err(|e| match e {
            StoreError::EntityAlreadyExists => QueryError::new(
                StatusCode::CONFLICT,
                "EntityAlreadyExists",
                format!("User with name {name} already exists."),
            ),
            e => e.into(),
        })?;
    Ok(user_xml(call, &user))
}

async fn get_user(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["UserName"])?;
    let name = user_name(&call.params)?;
    let user = call
        .identities
        .store()
        .get_user(name)
        .await
        .map_err(|e| no_such_user(e, name))?;
    Ok(user_xml(call, &user))
}

async fn delete_user(call: &Call<'_>) -> Result<(), QueryError> {
    call.params.only(&["UserName"])?;
    let name = user_name(&call.params)?;
    call.identities
        .store()
        .delete_user(name)
        .await
        .map_err(|e| no_such_user(e, name))
}

async fn list_users(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["PathPrefix", "MaxItems", "Marker"])?;
    root_path(&call.params, "PathPrefix")?;
    let max_items = max_items(&call.params)?;
    let page = call
        .identities
        .store()
        .list_users(call.params.get("Marker"), max_items)
        .await?;
    let members: String = page
        .items
        .iter()
        .map(|user| format!("<member>{}</member>", user_fields(call, user)))
        .collect();
    Ok(format!(
        "<Users>{members}</Users>{}",
        truncation(page.next.as_deref())
    ))
}

async fn create_access_key(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["UserName"])?;
    let name = user_name(&call.params)?;
    create_access_key_with(call, name, credentials::access_key_id).await
}

/// Stores a key whose id comes from `generate`, skipping the root access key id and ids already
/// in use. The secret appears in the returned XML only.
async fn create_access_key_with(
    call: &Call<'_>,
    name: &str,
    mut generate: impl FnMut() -> Result<String, CredentialError>,
) -> Result<String, QueryError> {
    let random_failure = |_| {
        tracing::error!("generating an access key");
        QueryError::service_failure()
    };
    for _ in 0..KEY_ID_ATTEMPTS {
        let id = generate().map_err(random_failure)?;
        if call.identities.is_root_key(&id) {
            tracing::warn!(user = %name, "generated access key id is the root key id; retrying");
            continue;
        }
        let secret = credentials::secret_key().map_err(random_failure)?;
        match call
            .identities
            .store()
            .create_access_key(name, &id, &secret)
            .await
        {
            Ok(key) => return Ok(access_key_xml(&key, &secret)),
            Err(StoreError::EntityAlreadyExists) => {
                tracing::warn!(user = %name, access_key_id = %id, "generated access key id is in use; retrying");
            }
            Err(StoreError::LimitExceeded) => {
                return Err(QueryError::new(
                    StatusCode::CONFLICT,
                    "LimitExceeded",
                    "Cannot exceed quota for AccessKeysPerUser: 2",
                ));
            }
            Err(e) => return Err(no_such_user(e, name)),
        }
    }
    tracing::error!(user = %name, attempts = KEY_ID_ATTEMPTS, "no usable access key id");
    Err(QueryError::service_failure())
}

fn access_key_xml(key: &AccessKeyInfo, secret: &str) -> String {
    let fields = [
        elem("UserName", &key.user_name),
        elem("AccessKeyId", &key.access_key_id),
        elem("Status", "Active"),
        elem("SecretAccessKey", secret),
        elem("CreateDate", &iso8601(key.created)),
    ]
    .concat();
    format!("<AccessKey>{fields}</AccessKey>")
}

async fn delete_access_key(call: &Call<'_>) -> Result<(), QueryError> {
    call.params.only(&["UserName", "AccessKeyId"])?;
    let name = user_name(&call.params)?;
    let id = call.params.require("AccessKeyId")?;
    check_access_key_id(id)?;
    match call.identities.store().delete_access_key(name, id).await {
        Err(StoreError::NoSuchEntity) => Err(missing(
            call,
            name,
            format!("The Access Key with id {id} cannot be found."),
        )
        .await),
        other => Ok(other?),
    }
}

async fn list_access_keys(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["UserName", "MaxItems", "Marker"])?;
    let requested = user_name(&call.params)?;
    let max_items = max_items(&call.params)?;
    let name = &stored_user_name(call, requested).await?;
    let page = call
        .identities
        .store()
        .list_access_keys(name, call.params.get("Marker"), max_items)
        .await
        .map_err(|e| no_such_user(e, name))?;
    let members: String = page
        .items
        .iter()
        .map(|key| {
            let fields = [
                elem("UserName", &key.user_name),
                elem("AccessKeyId", &key.access_key_id),
                elem("Status", "Active"),
                elem("CreateDate", &iso8601(key.created)),
            ]
            .concat();
            format!("<member>{fields}</member>")
        })
        .collect();
    Ok(format!(
        "<AccessKeyMetadata>{members}</AccessKeyMetadata>{}",
        truncation(page.next.as_deref())
    ))
}

async fn put_user_policy(call: &Call<'_>) -> Result<(), QueryError> {
    call.params
        .only(&["UserName", "PolicyName", "PolicyDocument"])?;
    let name = user_name(&call.params)?;
    let policy_name = policy_name(&call.params)?;
    let document = call.params.require("PolicyDocument")?;
    let policy = parse_document(document, PolicyKind::Identity, call.identities.account_id())?;
    call.identities
        .store()
        .put_policy_within(
            Entity::User(name),
            policy_name,
            &policy.to_json(ACCOUNT_PLACEHOLDER),
            counted_chars(document),
            MAX_USER_POLICY_CHARS,
        )
        .await
        .map_err(|e| match e {
            StoreError::LimitExceeded => QueryError::new(
                StatusCode::CONFLICT,
                "LimitExceeded",
                format!(
                    "Maximum policy size of {MAX_USER_POLICY_CHARS} characters exceeded for user {name}"
                ),
            ),
            e => no_such_user(e, name),
        })
}

async fn get_user_policy(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["UserName", "PolicyName"])?;
    let requested = user_name(&call.params)?;
    let policy_name = policy_name(&call.params)?;
    let name = &stored_user_name(call, requested).await?;
    let stored = match call
        .identities
        .store()
        .get_policy(Entity::User(name), policy_name)
        .await
    {
        Err(StoreError::NoSuchEntity) => {
            return Err(missing(call, name, no_such_user_policy(policy_name)).await);
        }
        other => other?,
    };
    let policy =
        Policy::parse(&stored, PolicyKind::Identity, ACCOUNT_PLACEHOLDER).map_err(|_| {
            tracing::error!(user = %name, policy = %policy_name, "stored policy does not parse");
            QueryError::service_failure()
        })?;
    Ok([
        elem("UserName", name),
        elem("PolicyName", policy_name),
        elem(
            "PolicyDocument",
            &encode_document(&policy, call.identities.account_id()),
        ),
    ]
    .concat())
}

async fn delete_user_policy(call: &Call<'_>) -> Result<(), QueryError> {
    call.params.only(&["UserName", "PolicyName"])?;
    let name = user_name(&call.params)?;
    let policy_name = policy_name(&call.params)?;
    match call
        .identities
        .store()
        .delete_policy(Entity::User(name), policy_name)
        .await
    {
        Err(StoreError::NoSuchEntity) => {
            Err(missing(call, name, no_such_user_policy(policy_name)).await)
        }
        other => Ok(other?),
    }
}

async fn list_user_policies(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["UserName", "MaxItems", "Marker"])?;
    let name = user_name(&call.params)?;
    let max_items = max_items(&call.params)?;
    let page = call
        .identities
        .store()
        .list_policies(Entity::User(name), call.params.get("Marker"), max_items)
        .await
        .map_err(|e| no_such_user(e, name))?;
    let members: String = page.items.iter().map(|p| elem("member", p)).collect();
    Ok(format!(
        "<PolicyNames>{members}</PolicyNames>{}",
        truncation(page.next.as_deref())
    ))
}

async fn create_role(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&[
        "RoleName",
        "AssumeRolePolicyDocument",
        "Description",
        "MaxSessionDuration",
        "Path",
    ])?;
    let name = role_name(&call.params)?;
    root_path(&call.params, "Path")?;
    let description = description(&call.params)?;
    let max_session_secs = max_session_duration(&call.params)?;
    let trust = trust_policy(call, call.params.require("AssumeRolePolicyDocument")?).await?;
    let unique_id = credentials::role_id().map_err(|_| {
        tracing::error!("generating a role id");
        QueryError::service_failure()
    })?;
    let role = call
        .identities
        .store()
        .create_role(NewRole {
            name: name.to_owned(),
            unique_id,
            trust_policy: trust.to_json(ACCOUNT_PLACEHOLDER),
            description: description.map(str::to_owned),
            max_session_secs,
        })
        .await
        .map_err(|e| match e {
            StoreError::EntityAlreadyExists => QueryError::new(
                StatusCode::CONFLICT,
                "EntityAlreadyExists",
                format!("Role with name {name} already exists."),
            ),
            e => e.into(),
        })?;
    Ok(format!(
        "<Role>{}</Role>",
        role_fields(call, &role, RoleForm::Created)?
    ))
}

/// A trust policy as `CreateRole` accepts it: every user and role it names exists.
async fn trust_policy(call: &Call<'_>, text: &str) -> Result<Policy, QueryError> {
    let policy = parse_document(text, PolicyKind::Trust, call.identities.account_id())?;
    if let Some(principal) = missing_principal(call.identities.store(), &policy).await? {
        tracing::debug!(principal = %principal, "trust policy names a missing principal");
        return Err(QueryError::new(
            StatusCode::BAD_REQUEST,
            "MalformedPolicyDocument",
            "Invalid principal in policy",
        ));
    }
    Ok(policy)
}

async fn get_role(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["RoleName"])?;
    let name = role_name(&call.params)?;
    let role = call
        .identities
        .store()
        .get_role(name)
        .await
        .map_err(|e| no_such_role(e, name))?;
    role_xml(call, &role)
}

async fn delete_role(call: &Call<'_>) -> Result<(), QueryError> {
    call.params.only(&["RoleName"])?;
    let name = role_name(&call.params)?;
    call.identities
        .store()
        .delete_role(name)
        .await
        .map_err(|e| no_such_role(e, name))
}

async fn list_roles(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["PathPrefix", "MaxItems", "Marker"])?;
    root_path(&call.params, "PathPrefix")?;
    let max_items = max_items(&call.params)?;
    let page = call
        .identities
        .store()
        .list_roles(call.params.get("Marker"), max_items)
        .await?;
    let members = page
        .items
        .iter()
        .map(|role| {
            Ok(format!(
                "<member>{}</member>",
                role_fields(call, role, RoleForm::Read)?
            ))
        })
        .collect::<Result<String, QueryError>>()?;
    Ok(format!(
        "<Roles>{members}</Roles>{}",
        truncation(page.next.as_deref())
    ))
}

async fn put_role_policy(call: &Call<'_>) -> Result<(), QueryError> {
    call.params
        .only(&["RoleName", "PolicyName", "PolicyDocument"])?;
    let name = role_name(&call.params)?;
    let policy_name = policy_name(&call.params)?;
    let document = call.params.require("PolicyDocument")?;
    let policy = parse_document(document, PolicyKind::Identity, call.identities.account_id())?;
    call.identities
        .store()
        .put_policy_within(
            Entity::Role(name),
            policy_name,
            &policy.to_json(ACCOUNT_PLACEHOLDER),
            counted_chars(document),
            MAX_ROLE_POLICY_CHARS,
        )
        .await
        .map_err(|e| match e {
            StoreError::LimitExceeded => QueryError::new(
                StatusCode::CONFLICT,
                "LimitExceeded",
                format!(
                    "Maximum policy size of {MAX_ROLE_POLICY_CHARS} characters exceeded for role {name}"
                ),
            ),
            e => no_such_role(e, name),
        })
}

async fn get_role_policy(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["RoleName", "PolicyName"])?;
    let requested = role_name(&call.params)?;
    let policy_name = policy_name(&call.params)?;
    let name = &stored_role_name(call, requested).await?;
    let stored = match call
        .identities
        .store()
        .get_policy(Entity::Role(name), policy_name)
        .await
    {
        Err(StoreError::NoSuchEntity) => {
            return Err(missing_role(call, name, no_such_role_policy(policy_name)).await);
        }
        other => other?,
    };
    let policy =
        Policy::parse(&stored, PolicyKind::Identity, ACCOUNT_PLACEHOLDER).map_err(|_| {
            tracing::error!(role = %name, policy = %policy_name, "stored policy does not parse");
            QueryError::service_failure()
        })?;
    Ok([
        elem("RoleName", name),
        elem("PolicyName", policy_name),
        elem(
            "PolicyDocument",
            &encode_document(&policy, call.identities.account_id()),
        ),
    ]
    .concat())
}

async fn delete_role_policy(call: &Call<'_>) -> Result<(), QueryError> {
    call.params.only(&["RoleName", "PolicyName"])?;
    let name = role_name(&call.params)?;
    let policy_name = policy_name(&call.params)?;
    match call
        .identities
        .store()
        .delete_policy(Entity::Role(name), policy_name)
        .await
    {
        Err(StoreError::NoSuchEntity) => {
            Err(missing_role(call, name, no_such_role_policy(policy_name)).await)
        }
        other => Ok(other?),
    }
}

async fn list_role_policies(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["RoleName", "MaxItems", "Marker"])?;
    let name = role_name(&call.params)?;
    let max_items = max_items(&call.params)?;
    let page = call
        .identities
        .store()
        .list_policies(Entity::Role(name), call.params.get("Marker"), max_items)
        .await
        .map_err(|e| no_such_role(e, name))?;
    let members: String = page.items.iter().map(|p| elem("member", p)).collect();
    Ok(format!(
        "<PolicyNames>{members}</PolicyNames>{}",
        truncation(page.next.as_deref())
    ))
}

fn role_xml(call: &Call<'_>, role: &IamRole) -> Result<String, QueryError> {
    Ok(format!(
        "<Role>{}</Role>",
        role_fields(call, role, RoleForm::Read)?
    ))
}

/// Which answer a role is rendered for: CreateRole's omits `Description` and `MaxSessionDuration`
/// (observed on AWS 2026-11-30, runs 2 and 3); GetRole and ListRoles show them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RoleForm {
    Read,
    Created,
}

fn role_fields(call: &Call<'_>, role: &IamRole, form: RoleForm) -> Result<String, QueryError> {
    let account_id = call.identities.account_id();
    let trust = Policy::parse(&role.trust_policy, PolicyKind::Trust, ACCOUNT_PLACEHOLDER).map_err(
        |_| {
            tracing::error!(role = %role.name, "stored trust policy does not parse");
            QueryError::service_failure()
        },
    )?;
    let read = form == RoleForm::Read;
    let description = role
        .description
        .as_deref()
        .filter(|_| read)
        .map(|d| elem("Description", d))
        .unwrap_or_default();
    Ok([
        elem("Path", "/"),
        elem("RoleName", &role.name),
        elem("RoleId", &role.unique_id),
        elem("Arn", &role_arn(account_id, &role.name)),
        elem("CreateDate", &iso8601(role.created)),
        elem(
            "AssumeRolePolicyDocument",
            &encode_document(&trust, account_id),
        ),
        description,
        if read {
            elem("MaxSessionDuration", &role.max_session_secs.to_string())
        } else {
            String::new()
        },
    ]
    .concat())
}

fn no_such_role_policy(policy_name: &str) -> String {
    format!("The role policy with name {policy_name} cannot be found.")
}

/// The role's name as stored (lookups ignore case).
async fn stored_role_name(call: &Call<'_>, name: &str) -> Result<String, QueryError> {
    let role = call.identities.store().get_role(name).await;
    role.map(|r| r.name).map_err(|e| no_such_role(e, name))
}

/// `NoSuchEntity` for a role's missing policy: about the role when the role is missing.
async fn missing_role(call: &Call<'_>, role: &str, message: String) -> QueryError {
    match call.identities.store().get_role(role).await {
        Ok(_) => QueryError::new(StatusCode::NOT_FOUND, "NoSuchEntity", message),
        Err(e) => no_such_role(e, role),
    }
}

fn no_such_role(e: StoreError, name: &str) -> QueryError {
    match e {
        StoreError::NoSuchEntity => QueryError::new(
            StatusCode::NOT_FOUND,
            "NoSuchEntity",
            format!("The role with name {name} cannot be found."),
        ),
        e => e.into(),
    }
}

fn role_name(params: &Params) -> Result<&str, QueryError> {
    let name = params.require("RoleName")?;
    check_name(name, "roleName", MAX_ROLE_NAME)?;
    Ok(name)
}

/// IAM's description rule: at most 1000 characters of tab, newline, carriage return,
/// U+0020–U+007E and U+00A1–U+00FF.
fn description(params: &Params) -> Result<Option<&str>, QueryError> {
    let Some(value) = params.get("Description") else {
        return Ok(None);
    };
    if value.chars().count() > MAX_DESCRIPTION_CHARS {
        return Err(QueryError::validation(format!(
            "1 validation error detected: Value at 'description' failed to satisfy constraint: \
             Member must have length less than or equal to {MAX_DESCRIPTION_CHARS}"
        )));
    }
    if !value
        .chars()
        .all(|c| matches!(c, '\t' | '\n' | '\r' | ' '..='~' | '\u{a1}'..='\u{ff}'))
    {
        return Err(QueryError::validation(
            "1 validation error detected: Value at 'description' failed to satisfy constraint: \
             Member must satisfy regular expression pattern: [\\u0009\\u000A\\u000D\\u0020-\\u007E\\u00A1-\\u00FF]*",
        ));
    }
    Ok(Some(value))
}

fn max_session_duration(params: &Params) -> Result<u32, QueryError> {
    let Some(value) = params.get("MaxSessionDuration") else {
        return Ok(DEFAULT_SESSION_SECS);
    };
    match value.parse::<u32>() {
        Ok(n) if (DEFAULT_SESSION_SECS..=MAX_SESSION_SECS).contains(&n) => Ok(n),
        _ => Err(QueryError::validation(format!(
            "1 validation error detected: Value '{value}' at 'maxSessionDuration' failed to \
             satisfy constraint: Member must have value between {DEFAULT_SESSION_SECS} and \
             {MAX_SESSION_SECS}"
        ))),
    }
}

/// A policy document as `PutUserPolicy` and `PutRolePolicy` accept it.
pub(crate) fn parse_document(
    text: &str,
    kind: PolicyKind<'_>,
    account_id: &str,
) -> Result<Policy, QueryError> {
    if text.len() > MAX_IAM_POLICY_BYTES {
        return Err(QueryError::new(
            StatusCode::CONFLICT,
            "LimitExceeded",
            format!("Maximum policy size of {MAX_IAM_POLICY_BYTES} bytes exceeded"),
        ));
    }
    Policy::parse(text, kind, account_id).map_err(|PolicyError(message, _)| {
        QueryError::new(StatusCode::BAD_REQUEST, "MalformedPolicyDocument", message)
    })
}

/// The characters of a JSON text that count toward IAM's inline policy quotas: all of it but the
/// whitespace between tokens.
pub fn counted_chars(text: &str) -> usize {
    let (mut count, mut in_string, mut escaped) = (0, false, false);
    for c in text.chars() {
        if in_string {
            count += 1;
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
        } else if !matches!(c, ' ' | '\t' | '\n' | '\r') {
            count += 1;
            in_string = c == '"';
        }
    }
    count
}

/// The document as `Get*Policy` returns it: canonical JSON, percent-encoded per RFC 3986.
pub(crate) fn encode_document(policy: &Policy, account_id: &str) -> String {
    utf8_percent_encode(&policy.to_json(account_id), RFC3986).to_string()
}

fn no_such_user_policy(policy_name: &str) -> String {
    format!("The user policy with name {policy_name} cannot be found.")
}

/// The user's name as stored (lookups ignore case).
async fn stored_user_name(call: &Call<'_>, name: &str) -> Result<String, QueryError> {
    let user = call.identities.store().get_user(name).await;
    user.map(|u| u.name).map_err(|e| no_such_user(e, name))
}

/// `NoSuchEntity` for a user's missing key or policy: about the user when the user is missing.
async fn missing(call: &Call<'_>, user: &str, message: String) -> QueryError {
    match call.identities.store().get_user(user).await {
        Ok(_) => QueryError::new(StatusCode::NOT_FOUND, "NoSuchEntity", message),
        Err(e) => no_such_user(e, user),
    }
}

/// `<IsTruncated>` and, on a truncated page, the `<Marker>` to pass back.
fn truncation(next: Option<&str>) -> String {
    let marker = next.map(|next| elem("Marker", next)).unwrap_or_default();
    format!("<IsTruncated>{}</IsTruncated>{marker}", next.is_some())
}

fn no_such_user(e: StoreError, name: &str) -> QueryError {
    match e {
        StoreError::NoSuchEntity => QueryError::new(
            StatusCode::NOT_FOUND,
            "NoSuchEntity",
            format!("The user with name {name} cannot be found."),
        ),
        e => e.into(),
    }
}

fn user_xml(call: &Call<'_>, user: &IamUser) -> String {
    format!("<User>{}</User>", user_fields(call, user))
}

fn user_fields(call: &Call<'_>, user: &IamUser) -> String {
    [
        elem("Path", "/"),
        elem("UserName", &user.name),
        elem("UserId", &user.unique_id),
        elem("Arn", &user_arn(call.identities.account_id(), &user.name)),
        elem("CreateDate", &iso8601(user.created)),
    ]
    .concat()
}

fn user_name(params: &Params) -> Result<&str, QueryError> {
    let name = params.require("UserName")?;
    check_name(name, "userName", MAX_USER_NAME)?;
    Ok(name)
}

/// IAM's name rule `[\w+=,.@-]+` (ASCII), 1 to `max` characters. `*` and `?` are excluded, so a
/// name substituted for `${aws:username}` never acts as a wildcard.
pub(crate) fn check_name(value: &str, field: &str, max: usize) -> Result<(), QueryError> {
    if value.is_empty() || value.len() > max {
        return Err(QueryError::validation(format!(
            "1 validation error detected: Value '{value}' at '{field}' failed to satisfy constraint: \
             Member must have length between 1 and {max}"
        )));
    }
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"_+=,.@-".contains(&b))
    {
        return Err(QueryError::validation(format!(
            "1 validation error detected: Value '{value}' at '{field}' failed to satisfy constraint: \
             Member must satisfy regular expression pattern: [\\w+=,.@-]+"
        )));
    }
    Ok(())
}

fn policy_name(params: &Params) -> Result<&str, QueryError> {
    let name = params.require("PolicyName")?;
    check_name(name, "policyName", MAX_POLICY_NAME)?;
    Ok(name)
}

/// IAM's access key id rule: 16 to 128 characters of `[\w]`.
fn check_access_key_id(id: &str) -> Result<(), QueryError> {
    if (16..=128).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Ok(());
    }
    Err(QueryError::validation(format!(
        "1 validation error detected: Value '{id}' at 'accessKeyId' failed to satisfy constraint: \
         Member must have length between 16 and 128 and satisfy regular expression pattern: [\\w]+"
    )))
}

fn root_path(params: &Params, name: &str) -> Result<(), QueryError> {
    match params.get(name) {
        None | Some("/") => Ok(()),
        Some(_) => Err(QueryError::not_implemented(&format!("{name} other than /"))),
    }
}

fn max_items(params: &Params) -> Result<u32, QueryError> {
    let Some(value) = params.get("MaxItems") else {
        return Ok(DEFAULT_MAX_ITEMS);
    };
    match value.parse::<u32>() {
        Ok(n) if (1..=MAX_ITEMS).contains(&n) => Ok(n),
        _ => Err(QueryError::validation(format!(
            "1 validation error detected: Value '{value}' at 'maxItems' failed to satisfy constraint: \
             Member must have value between 1 and {MAX_ITEMS}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};
    use std::time::SystemTime;

    use mucket_store::{Store, StoreOptions};

    use super::*;
    use crate::eval::{Caller, Context};
    use crate::identity::Identities;

    const ROOT_KEY: &str = "rootkey";

    fn identities(dir: &std::path::Path) -> Identities {
        Identities::new(
            Store::open(dir, StoreOptions::default()).unwrap(),
            ROOT_KEY.to_owned(),
            "rootsecret".to_owned(),
            "123456789012".to_owned(),
        )
    }

    fn call(identities: &Identities) -> Call<'_> {
        Call {
            identities,
            caller: Caller::Root,
            params: Params::parse(None, b"").unwrap(),
            context: Context {
                source_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
                secure_transport: false,
                extra: Vec::new(),
            },
            now: SystemTime::now(),
        }
    }

    /// A generator yielding `ids` in order, then failing.
    fn ids(ids: &[&str]) -> impl FnMut() -> Result<String, CredentialError> {
        let mut ids: Vec<String> = ids.iter().rev().map(|id| (*id).to_owned()).collect();
        move || ids.pop().ok_or(CredentialError)
    }

    fn created_id(xml: &str) -> &str {
        let start = xml.find("<AccessKeyId>").unwrap() + "<AccessKeyId>".len();
        &xml[start..start + xml[start..].find('<').unwrap()]
    }

    #[tokio::test]
    async fn access_key_ids_skip_root_and_taken_ids() {
        let dir = tempfile::tempdir().unwrap();
        let identities = identities(dir.path());
        let store = identities.store();
        store.create_user("alice", "AIDAALICE").await.unwrap();
        store.create_user("bob", "AIDABOB").await.unwrap();
        store
            .create_access_key("bob", "AKIATAKENTAKENTAKEN", "s")
            .await
            .unwrap();
        let call = call(&identities);

        let xml = create_access_key_with(
            &call,
            "alice",
            ids(&[ROOT_KEY, "AKIATAKENTAKENTAKEN", "AKIAFRESHFRESHFRESH"]),
        )
        .await
        .unwrap();
        assert_eq!(created_id(&xml), "AKIAFRESHFRESHFRESH");
        let keys = store.list_access_keys("alice", None, 10).await.unwrap();
        assert_eq!(keys.items.len(), 1);
        assert_eq!(keys.items[0].access_key_id, "AKIAFRESHFRESHFRESH");

        let only_root = vec![ROOT_KEY; KEY_ID_ATTEMPTS + 1];
        let e = create_access_key_with(&call, "alice", ids(&only_root))
            .await
            .unwrap_err();
        assert_eq!(e.code, "ServiceFailure");
        let e = create_access_key_with(&call, "alice", ids(&[]))
            .await
            .unwrap_err();
        assert_eq!(e.code, "ServiceFailure");
        assert_eq!(
            store
                .list_access_keys("alice", None, 10)
                .await
                .unwrap()
                .items
                .len(),
            1
        );
        assert_eq!(store.secret_key(ROOT_KEY).await.unwrap(), None);

        let e = create_access_key_with(&call, "carol", ids(&["AKIACAROLCAROLCAROL"]))
            .await
            .unwrap_err();
        assert_eq!(
            (e.status, e.code, e.message.as_str()),
            (
                StatusCode::NOT_FOUND,
                "NoSuchEntity",
                "The user with name carol cannot be found."
            )
        );
    }

    #[test]
    fn counted_chars_skip_whitespace_between_tokens() {
        assert_eq!(counted_chars(""), 0);
        assert_eq!(
            counted_chars(" {\n\t\"a b\" :\r [ 1 , \"\\\" c \" ] } "),
            19
        );
        assert_eq!(counted_chars(r#"{"a b":[1,"\" c "]}"#), 19);
        assert_eq!(counted_chars(r#"{"é":"\\ "}"#), 11);
    }

    #[test]
    fn parse_document_errors() {
        let account = "123456789012";
        let e = parse_document(
            &" ".repeat(MAX_IAM_POLICY_BYTES + 1),
            PolicyKind::Identity,
            account,
        )
        .unwrap_err();
        assert_eq!(
            (e.status, e.code, e.message.as_str()),
            (
                StatusCode::CONFLICT,
                "LimitExceeded",
                "Maximum policy size of 10240 bytes exceeded"
            )
        );
        for bad in [
            "not json",
            r#"{"Statement":{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*"}}"#,
            r#"{"Statement":{"Effect":"Allow","Action":"s3:*","Resource":"*","Condition":{"StringEquals":{"aws:RequestedRegion":"x"}}}}"#,
        ] {
            let e = parse_document(bad, PolicyKind::Identity, account).unwrap_err();
            assert_eq!(
                (e.status, e.code),
                (StatusCode::BAD_REQUEST, "MalformedPolicyDocument"),
                "{bad}"
            );
            assert!(!e.message.is_empty(), "{bad}");
        }
    }

    #[test]
    fn documents_are_percent_encoded_per_rfc_3986() {
        let policy = parse_document(
            r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/a b~c-d_e.f+g*"}}"#,
            PolicyKind::Identity,
            "123456789012",
        )
        .unwrap();
        let encoded = encode_document(&policy, "123456789012");
        assert_eq!(
            encoded,
            "%7B%22Version%22%3A%222012-10-17%22%2C%22Statement%22%3A%5B%7B%22Effect%22%3A%22Allow%22%2C\
             %22Action%22%3A%22s3%3AGetObject%22%2C%22Resource%22%3A%22arn%3Aaws%3As3%3A%3A%3Ab%2Fa%20b~c-d_e.f%2Bg%2A%22%7D%5D%7D"
        );
        let decoded = percent_encoding::percent_decode_str(&encoded)
            .decode_utf8()
            .unwrap();
        assert_eq!(decoded, policy.to_json("123456789012"));
    }

    #[test]
    fn user_name_rules() {
        for ok in ["a", "Alice_1+=,.@-", &"a".repeat(64)] {
            assert_eq!(check_name(ok, "userName", MAX_USER_NAME), Ok(()), "{ok}");
        }
        assert_eq!(
            check_name(&"p".repeat(128), "policyName", MAX_POLICY_NAME),
            Ok(())
        );
        assert!(check_name(&"p".repeat(129), "policyName", MAX_POLICY_NAME).is_err());
        for bad in [
            "",
            &"a".repeat(65),
            "a b",
            "a*",
            "a?",
            "a/b",
            "${aws:username}",
            "é",
        ] {
            let e = check_name(bad, "userName", MAX_USER_NAME).unwrap_err();
            assert_eq!(
                (e.status, e.code),
                (StatusCode::BAD_REQUEST, "ValidationError"),
                "{bad}"
            );
        }
    }

    #[test]
    fn access_key_id_rules() {
        for ok in ["AKIAIOSFODNN7EXAMPLE", "a_b_c_d_e_f_g_h_", &"A".repeat(128)] {
            assert_eq!(check_access_key_id(ok), Ok(()), "{ok}");
        }
        for bad in [
            "AKIA",
            &"A".repeat(129),
            "AKIA-IOSFODNN7EXAMPLE",
            "AKIAIOSFODNN7EXAMPL ",
        ] {
            assert_eq!(
                check_access_key_id(bad).unwrap_err().code,
                "ValidationError",
                "{bad}"
            );
        }
    }

    #[test]
    fn max_items_bounds() {
        let parse = |query: &str| max_items(&Params::parse(Some(query), b"").unwrap());
        assert_eq!(parse(""), Ok(DEFAULT_MAX_ITEMS));
        assert_eq!(parse("MaxItems=1"), Ok(1));
        assert_eq!(parse("MaxItems=1000"), Ok(1000));
        for bad in ["MaxItems=0", "MaxItems=1001", "MaxItems=x", "MaxItems=-1"] {
            assert_eq!(parse(bad).unwrap_err().code, "ValidationError", "{bad}");
        }
    }
}
