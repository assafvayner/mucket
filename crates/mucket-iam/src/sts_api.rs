use std::time::{Duration, UNIX_EPOCH};

use http::StatusCode;
use mucket_store::{NewSession, SessionOwner, StoreError};

use crate::credentials;
use crate::eval::{Caller, Decision, may_assume};
use crate::iam_api::{KEY_ID_ATTEMPTS, MAX_ROLE_NAME, check_name, counted_chars, parse_document};
use crate::identity::{role_arn, root_arn, session_arn, user_arn};
use crate::policy::{ACCOUNT_PLACEHOLDER, MAX_SESSION_POLICY_CHARS, Policy, PolicyKind};
use crate::query::{QueryError, elem, iso8601};
use crate::route::Call;

const MIN_DURATION_SECS: u64 = 900;
const DEFAULT_ROLE_SESSION_SECS: u64 = 3600;
const MAX_ROLE_SESSION_SECS: u64 = 43_200;
/// A session assuming another role (role chaining) gets at most one hour.
const MAX_CHAINED_SESSION_SECS: u64 = 3600;
const DEFAULT_USER_SESSION_SECS: u64 = 43_200;
const MAX_USER_SESSION_SECS: u64 = 129_600;
const MAX_SESSION_NAME: usize = 64;

/// Runs one STS action; `Some` is the inner XML of its `<{Action}Result>`. Each action decides
/// who may call it.
pub(crate) async fn dispatch(call: &Call<'_>, action: &str) -> Result<Option<String>, QueryError> {
    match action {
        "GetCallerIdentity" => get_caller_identity(call).map(Some),
        "GetSessionToken" => get_session_token(call).await.map(Some),
        "AssumeRole" => assume_role(call).await.map(Some),
        other => Err(QueryError::not_implemented(&format!("STS action {other}"))),
    }
}

fn get_caller_identity(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&[])?;
    let account = call.identities.account_id();
    let (arn, user_id) = match &call.caller {
        Caller::Root => (root_arn(account), account.to_owned()),
        Caller::User {
            name, unique_id, ..
        } => (user_arn(account, name), unique_id.clone()),
        Caller::Role {
            role,
            role_unique_id,
            session,
            ..
        } => (
            session_arn(account, role, session),
            format!("{role_unique_id}:{session}"),
        ),
        Caller::Anonymous => return Err(not_authorized(call, "GetCallerIdentity")),
    };
    Ok([
        elem("Arn", &arn),
        elem("UserId", &user_id),
        elem("Account", account),
    ]
    .concat())
}

async fn get_session_token(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["DurationSeconds"])?;
    let name = match &call.caller {
        Caller::User {
            name,
            temporary: false,
            ..
        } => name,
        Caller::Root => {
            return Err(access_denied(
                "GetSessionToken with the root credentials is not supported",
            ));
        }
        Caller::User { .. } | Caller::Role { .. } => {
            return Err(access_denied(
                "Cannot call GetSessionToken with session credentials",
            ));
        }
        Caller::Anonymous => return Err(not_authorized(call, "GetSessionToken")),
    };
    let secs = duration_secs(call, DEFAULT_USER_SESSION_SECS, MAX_USER_SESSION_SECS)?;
    let owner = SessionOwner::User { name: name.clone() };
    issue(call, owner, secs, None).await.map_err(|e| match e {
        IssueError::OwnerGone => QueryError::authentication("InvalidAccessKeyId")
            .unwrap_or_else(QueryError::service_failure),
        IssueError::Query(e) => e,
    })
}

async fn assume_role(call: &Call<'_>) -> Result<String, QueryError> {
    call.params
        .only(&["RoleArn", "RoleSessionName", "DurationSeconds", "Policy"])?;
    let requested_arn = call.params.require("RoleArn")?;
    let session_name = call.params.require("RoleSessionName")?;
    check_session_name(session_name)?;
    let account = call.identities.account_id();
    let denied = || {
        let caller = call
            .caller
            .arn(account)
            .unwrap_or_else(|| "anonymous".to_owned());
        access_denied(format!(
            "User: {caller} is not authorized to perform: sts:AssumeRole on resource: \
             {requested_arn}"
        ))
    };
    match &call.caller {
        Caller::Root => return Err(access_denied("Roles may not be assumed by root accounts.")),
        Caller::Anonymous => return Err(denied()),
        Caller::User { .. } | Caller::Role { .. } => {}
    }
    let Some(name) = requested_arn
        .strip_prefix(&format!("arn:aws:iam::{account}:role/"))
        .filter(|name| check_name(name, "roleName", MAX_ROLE_NAME).is_ok())
    else {
        return Err(denied());
    };
    let role = match call.identities.store().get_role(name).await {
        Ok(role) => role,
        Err(StoreError::NoSuchEntity) => return Err(denied()),
        Err(e) => return Err(e.into()),
    };
    let secs = duration_secs(call, DEFAULT_ROLE_SESSION_SECS, MAX_ROLE_SESSION_SECS)?;
    if secs > u64::from(role.max_session_secs) {
        return Err(QueryError::validation(
            "The requested DurationSeconds exceeds the MaxSessionDuration set for this role.",
        ));
    }
    if matches!(call.caller, Caller::Role { .. }) && secs > MAX_CHAINED_SESSION_SECS {
        return Err(QueryError::validation(format!(
            "The requested DurationSeconds exceeds the {MAX_CHAINED_SESSION_SECS} second limit \
             for a session assumed through role chaining."
        )));
    }
    let session_policy = call
        .params
        .get("Policy")
        .map(|text| session_policy(text, account))
        .transpose()?;
    let trust = Policy::parse(&role.trust_policy, PolicyKind::Trust, ACCOUNT_PLACEHOLDER).map_err(
        |_| {
            tracing::error!(role = %role.name, "stored trust policy does not parse");
            QueryError::service_failure()
        },
    )?;
    let arn = role_arn(account, &role.name);
    if may_assume(&call.caller, &trust, &arn, &call.context, account) != Decision::Allow {
        return Err(denied());
    }
    let owner = SessionOwner::Role {
        name: role.name.clone(),
        session_name: session_name.to_owned(),
    };
    let stored_policy = session_policy.map(|p| p.to_json(ACCOUNT_PLACEHOLDER));
    let credentials = issue(call, owner, secs, stored_policy)
        .await
        .map_err(|e| match e {
            IssueError::OwnerGone => denied(),
            IssueError::Query(e) => e,
        })?;
    let assumed = [
        elem("Arn", &session_arn(account, &role.name, session_name)),
        elem(
            "AssumedRoleId",
            &format!("{}:{session_name}", role.unique_id),
        ),
    ]
    .concat();
    Ok(format!(
        "<AssumedRoleUser>{assumed}</AssumedRoleUser>{credentials}<PackedPolicySize>0</PackedPolicySize>"
    ))
}

/// A session policy as AssumeRole accepts it.
fn session_policy(text: &str, account: &str) -> Result<Policy, QueryError> {
    if counted_chars(text) > MAX_SESSION_POLICY_CHARS {
        return Err(QueryError::new(
            StatusCode::BAD_REQUEST,
            "PackedPolicyTooLarge",
            format!("Session policy exceeds the maximum of {MAX_SESSION_POLICY_CHARS} characters"),
        ));
    }
    parse_document(text, PolicyKind::Session, account)
}

/// `RoleSessionName`: 2 to 64 characters of IAM's name set.
fn check_session_name(name: &str) -> Result<(), QueryError> {
    if name.len() < 2 {
        return Err(QueryError::validation(format!(
            "1 validation error detected: Value '{name}' at 'roleSessionName' failed to satisfy \
             constraint: Member must have length greater than or equal to 2"
        )));
    }
    check_name(name, "roleSessionName", MAX_SESSION_NAME)
}

/// `DurationSeconds`: `default` when absent, else an integer from 900 to `max`.
fn duration_secs(call: &Call<'_>, default: u64, max: u64) -> Result<u64, QueryError> {
    let Some(value) = call.params.get("DurationSeconds") else {
        return Ok(default);
    };
    match value.parse::<u64>() {
        Ok(secs) if (MIN_DURATION_SECS..=max).contains(&secs) => Ok(secs),
        _ => Err(QueryError::validation(format!(
            "1 validation error detected: Value '{value}' at 'durationSeconds' failed to satisfy \
             constraint: Member must have value between {MIN_DURATION_SECS} and {max}"
        ))),
    }
}

enum IssueError {
    /// The user or role the session belongs to no longer exists.
    OwnerGone,
    Query(QueryError),
}

/// Stores a new session expiring `secs` from now (whole seconds, as `Expiration` shows it) and
/// returns its `<Credentials>` element; the secret and the token appear in that XML only.
async fn issue(
    call: &Call<'_>,
    owner: SessionOwner,
    secs: u64,
    session_policy: Option<String>,
) -> Result<String, IssueError> {
    let random_failure = |_| {
        tracing::error!("generating session credentials");
        IssueError::Query(QueryError::service_failure())
    };
    let since_epoch = call.now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let expires = UNIX_EPOCH + Duration::from_secs(since_epoch.as_secs() + secs);
    for _ in 0..KEY_ID_ATTEMPTS {
        let access_key_id = credentials::temp_access_key_id().map_err(random_failure)?;
        if call.identities.is_root_key(&access_key_id) {
            tracing::warn!("generated session key id is the root key id; retrying");
            continue;
        }
        let secret = credentials::secret_key().map_err(random_failure)?;
        let token = credentials::session_token().map_err(random_failure)?;
        let session = NewSession {
            access_key_id: access_key_id.clone(),
            secret_key: secret.clone(),
            token_sha256: token.sha256,
            expires,
            owner: owner.clone(),
            session_policy: session_policy.clone(),
        };
        match call.identities.store().create_session(session).await {
            Ok(()) => {
                let xml = [
                    elem("AccessKeyId", &access_key_id),
                    elem("SecretAccessKey", &secret),
                    elem("SessionToken", &token.token),
                    elem("Expiration", &iso8601(expires)),
                ]
                .concat();
                return Ok(format!("<Credentials>{xml}</Credentials>"));
            }
            Err(StoreError::EntityAlreadyExists) => {
                tracing::warn!(access_key_id = %access_key_id, "generated session key id is in use; retrying");
            }
            Err(StoreError::NoSuchEntity) => return Err(IssueError::OwnerGone),
            Err(e) => return Err(IssueError::Query(e.into())),
        }
    }
    tracing::error!(attempts = KEY_ID_ATTEMPTS, "no usable session key id");
    Err(IssueError::Query(QueryError::service_failure()))
}

fn access_denied(message: impl Into<String>) -> QueryError {
    QueryError::new(StatusCode::FORBIDDEN, "AccessDenied", message)
}

fn not_authorized(call: &Call<'_>, action: &str) -> QueryError {
    let caller = call
        .caller
        .arn(call.identities.account_id())
        .unwrap_or_else(|| "anonymous".to_owned());
    access_denied(format!(
        "User: {caller} is not authorized to perform: sts:{action}"
    ))
}
