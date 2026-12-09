use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_sts::error::SdkError;
use aws_sdk_sts::primitives::{DateTime, DateTimeFormat};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{Creds, RawResponse, Target, case, put, random_role_name};
use http::{Method, StatusCode};
use mucket::SESSION_RETENTION;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use sha2::{Digest as _, Sha256};

const STS_VERSION: &str = "2011-06-15";

/// A trust-policy statement allowing `principal` (an ARN) to assume the role.
fn trust(principal: &str) -> String {
    format!(r#"{{"Effect":"Allow","Principal":{{"AWS":"{principal}"}},"Action":"sts:AssumeRole"}}"#)
}

fn allow(action: &str, resource: &str) -> String {
    format!(r#"{{"Effect":"Allow","Action":"{action}","Resource":"{resource}"}}"#)
}

fn account_arn(t: &Target) -> String {
    format!("arn:aws:iam::{}:root", t.account_id)
}

fn session_arn(t: &Target, role: &str, session: &str) -> String {
    format!(
        "arn:aws:sts::{}:assumed-role/{role}/{session}",
        t.account_id
    )
}

/// An STS action sent as a raw form POST signed with `creds`.
async fn sts_raw(t: &Target, creds: &Creds, action: &str, params: &[(&str, &str)]) -> RawResponse {
    let mut form = vec![("Action", action), ("Version", STS_VERSION)];
    form.extend_from_slice(params);
    t.raw_sts_as(creds)
        .request(Method::POST, "/")
        .form(&form)
        .send()
        .await
}

async fn assume_raw(
    t: &Target,
    creds: &Creds,
    role_arn: &str,
    session: &str,
    params: &[(&str, &str)],
) -> RawResponse {
    let mut form = vec![("RoleArn", role_arn), ("RoleSessionName", session)];
    form.extend_from_slice(params);
    sts_raw(t, creds, "AssumeRole", &form).await
}

/// Status and query-protocol error code of a raw STS response.
fn query_outcome(r: &RawResponse) -> (StatusCode, Option<String>) {
    (r.status, r.query_error().map(|(code, _)| code))
}

fn denied() -> (StatusCode, Option<String>) {
    (StatusCode::FORBIDDEN, Some("AccessDenied".to_owned()))
}

fn invalid(code: &str) -> (StatusCode, Option<String>) {
    (StatusCode::BAD_REQUEST, Some(code.to_owned()))
}

/// The text of `<name>` in a raw response body.
fn field(r: &RawResponse, name: &str) -> Option<String> {
    let text = std::str::from_utf8(&r.body).ok()?;
    let doc = roxmltree::Document::parse(text).ok()?;
    doc.descendants()
        .find(|n| n.tag_name().name() == name)
        .and_then(|n| n.text())
        .map(str::to_owned)
}

/// A raw GET of `/bucket/key` signed with `creds`, retried on AWS until it answers `status`.
async fn get_as(t: &Target, creds: &Creds, path: &str, status: StatusCode) -> RawResponse {
    let raw = t.raw_as(creds);
    let settled = t
        .settle(|| {
            let req = raw.request(Method::GET, path);
            async move {
                let resp = req.send().await;
                if resp.status == status {
                    Ok(resp)
                } else {
                    Err(resp)
                }
            }
        })
        .await;
    match settled {
        Ok(resp) | Err(resp) => resp,
    }
}

/// `get_as` through `Target::settle_change`, after a change to the policy of a principal whose
/// credentials are already in use (AWS took more than 60 s in run 4).
async fn get_as_after_change(
    t: &Target,
    creds: &Creds,
    path: &str,
    status: StatusCode,
) -> RawResponse {
    let raw = t.raw_as(creds);
    let settled = t
        .settle_change(|| {
            let req = raw.request(Method::GET, path);
            async move {
                let resp = req.send().await;
                if resp.status == status {
                    Ok(resp)
                } else {
                    Err(resp)
                }
            }
        })
        .await;
    match settled {
        Ok(resp) | Err(resp) => resp,
    }
}

/// `call` retried through `Target::settle` while it answers `InvalidClientTokenId`: AWS refuses
/// new role-session credentials that way for a while after AssumeRole (run 4). Any other answer
/// is returned at once.
#[expect(
    clippy::result_large_err,
    reason = "the test reads the SDK's error from it"
)]
async fn until_token_accepted<T, E, F>(t: &Target, call: impl Fn() -> F) -> Result<T, SdkError<E>>
where
    E: ProvideErrorMetadata,
    F: Future<Output = Result<T, SdkError<E>>>,
{
    let settled = t
        .settle(|| {
            let fut = call();
            async move {
                match fut.await {
                    Err(e)
                        if e.as_service_error().and_then(ProvideErrorMetadata::code)
                            == Some("InvalidClientTokenId") =>
                    {
                        Err(Err(e))
                    }
                    other => Ok(other),
                }
            }
        })
        .await;
    match settled {
        Ok(r) | Err(r) => r,
    }
}

/// `t.assume_role` retried on AWS while the new user, role or policy propagates; the session's key
/// is then awaited, as a fresh session key can be refused right after its first use.
async fn assume(t: &Target, as_creds: &Creds, role: &str, session: &str) -> Creds {
    let creds = t
        .eventually(&format!("assuming {role} as {session}"), || {
            t.assume_role(as_creds, role, session, None)
        })
        .await;
    t.await_key(&creds).await;
    creds
}

/// A role trusting `u` by ARN, with a role policy of `statements`.
async fn role_for(t: &Target, user: &str, statements: &str) -> String {
    let role = t.fresh_role(&trust(&t.user_arn(user))).await;
    t.put_role_policy(&role, statements).await;
    role
}

async fn put_bucket_policy(t: &Target, bucket: &str, document: &str) -> RawResponse {
    t.raw()
        .request(Method::PUT, &format!("/{bucket}?policy"))
        .body(document.to_owned())
        .send()
        .await
}

fn s3_code(r: &RawResponse) -> (StatusCode, Option<String>) {
    (r.status, r.error_code())
}

fn without_token(creds: &Creds) -> Creds {
    Creds {
        session_token: None,
        ..creds.clone()
    }
}

fn unix_secs(time: SystemTime) -> i64 {
    i64::try_from(time.duration_since(UNIX_EPOCH).unwrap().as_secs()).unwrap()
}

// unverified: GetCallerIdentity UserId and Arn per research 29 (root: the account id; role
// session: <role id>:<session>)
#[tokio::test]
async fn caller_identity_for_each_principal() {
    let t = case("caller_identity_for_each_principal").await;
    let u = t.fresh_user().await;
    let role = t.fresh_role(&trust(&t.user_arn(&u.name))).await;
    let root = t.sts.get_caller_identity().send().await;
    let user = t
        .eventually("GetCallerIdentity as the user", || {
            t.sts_as(&u.creds).get_caller_identity().send()
        })
        .await;
    let user_id = t
        .iam
        .get_user()
        .user_name(&u.name)
        .send()
        .await
        .map(|out| out.user().map(|u| u.user_id().to_owned()));
    let role_id = t
        .iam
        .get_role()
        .role_name(&role)
        .send()
        .await
        .map(|out| out.role().map(|r| r.role_id().to_owned()));
    let sts_user = t.session_token(&u.creds).await;
    let through_session = t.sts_as(&sts_user).get_caller_identity().send().await;
    let session = assume(&t, &u.creds, &role, "sess1").await;
    t.await_key(&session).await;
    let as_role =
        until_token_accepted(&t, || t.sts_as(&session).get_caller_identity().send()).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;

    let root = root.expect("GetCallerIdentity as the target");
    assert_eq!(root.account(), Some(t.account_id.as_str()));
    assert!(!root.arn().unwrap_or_default().is_empty());
    if !t.is_aws {
        assert_eq!(root.arn(), Some(account_arn(&t).as_str()));
        assert_eq!(root.user_id(), Some(t.account_id.as_str()));
    }
    let user_id = user_id.expect("GetUser").expect("GetUser returns the user");
    assert!(user_id.starts_with("AIDA"), "{user_id}");
    assert_eq!(user.arn(), Some(t.user_arn(&u.name).as_str()));
    assert_eq!(user.user_id(), Some(user_id.as_str()));
    assert_eq!(user.account(), Some(t.account_id.as_str()));
    let through_session = through_session.expect("GetCallerIdentity with GetSessionToken creds");
    assert_eq!(through_session.arn(), user.arn());
    assert_eq!(through_session.user_id(), user.user_id());
    let role_id = role_id.expect("GetRole").expect("GetRole returns the role");
    let as_role = as_role.expect("GetCallerIdentity as the role session");
    assert_eq!(
        as_role.arn(),
        Some(session_arn(&t, &role, "sess1").as_str())
    );
    assert_eq!(as_role.user_id(), Some(format!("{role_id}:sess1").as_str()));
    assert_eq!(as_role.account(), Some(t.account_id.as_str()));
}

// source: https://docs.aws.amazon.com/STS/latest/APIReference/API_GetSessionToken.html
// source: observed on AWS 2026-11-30 run 2 (IAM ListUsers with GetSessionToken credentials: InvalidClientTokenId)
// unverified: the 403 status of that refusal, and the rows after it
#[tokio::test]
async fn session_token_has_the_users_permissions() {
    let t = case("session_token_has_the_users_permissions").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t
        .user_with_policy(Some(&allow(
            "s3:GetObject",
            &format!("arn:aws:s3:::{bucket}/*"),
        )))
        .await;
    let c = t.session_token(&u.creds).await;
    let object = format!("/{bucket}/k");
    let get = get_as(&t, &c, &object, StatusCode::OK).await;
    let put_resp = t
        .raw_as(&c)
        .request(Method::PUT, &object)
        .body("overwrite")
        .send()
        .await;
    let iam = t.iam_as(&c).list_users().send().await;
    let again = sts_raw(&t, &c, "GetSessionToken", &[]).await;
    let revoke = t
        .iam
        .delete_user_policy()
        .user_name(&u.name)
        .policy_name("p")
        .send()
        .await;
    let after_revoke = get_as_after_change(&t, &c, &object, StatusCode::FORBIDDEN).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&u.name).await;

    assert!(c.access_key.starts_with("ASIA"), "{}", c.access_key);
    assert!(!c.session_token.as_deref().unwrap_or_default().is_empty());
    assert_eq!(get.status, StatusCode::OK, "{:?}", get.body);
    assert_eq!(&get.body[..], b"data");
    assert_eq!(
        s3_code(&put_resp),
        (StatusCode::FORBIDDEN, Some("AccessDenied".to_owned()))
    );
    let iam = iam.expect_err("IAM with GetSessionToken credentials");
    assert_eq!(
        (
            iam.raw_response().map(|r| r.status().as_u16()),
            iam.as_service_error().and_then(ProvideErrorMetadata::code),
        ),
        (Some(403), Some("InvalidClientTokenId"))
    );
    assert_eq!(query_outcome(&again), denied(), "{:?}", again.body);
    revoke.expect("DeleteUserPolicy");
    assert_eq!(
        s3_code(&after_revoke),
        (StatusCode::FORBIDDEN, Some("AccessDenied".to_owned())),
        "GET after the user's policy was deleted: {:?}",
        after_revoke.body
    );
}

// Mucket only: root GetSessionToken is refused (on AWS the target's credentials are not root).
#[tokio::test]
async fn get_session_token_as_root_current_behavior() {
    let t = case("get_session_token_as_root_current_behavior").await;
    if t.is_aws {
        return;
    }
    let resp = sts_raw(&t, &creds_of(&t), "GetSessionToken", &[]).await;
    let sdk = t.sts.get_session_token().send().await;

    assert_eq!(query_outcome(&resp), denied(), "{:?}", resp.body);
    let sdk = sdk.expect_err("GetSessionToken as root");
    assert_eq!(
        sdk.as_service_error().and_then(ProvideErrorMetadata::code),
        Some("AccessDenied")
    );
}

fn creds_of(t: &Target) -> Creds {
    Creds {
        access_key: t.access_key.clone(),
        secret_key: t.secret_key.clone(),
        session_token: None,
    }
}

// source: https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
#[tokio::test]
async fn assume_role_named_directly() {
    let t = case("assume_role_named_directly").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t.fresh_user().await;
    let other = t.fresh_user().await;
    let role = role_for(
        &t,
        &u.name,
        &allow("s3:GetObject", &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let sts = t.sts_as(&u.creds);
    let out = t
        .eventually("assuming the role", || {
            sts.assume_role()
                .role_arn(t.role_arn(&role))
                .role_session_name("direct")
                .send()
        })
        .await;
    let now = unix_secs(SystemTime::now());
    let credentials = out.credentials().expect("AssumeRole returns credentials");
    let c = Creds {
        access_key: credentials.access_key_id().to_owned(),
        secret_key: credentials.secret_access_key().to_owned(),
        session_token: Some(credentials.session_token().to_owned()),
    };
    let object = format!("/{bucket}/k");
    let get = get_as(&t, &c, &object, StatusCode::OK).await;
    let put_resp = t
        .raw_as(&c)
        .request(Method::PUT, &object)
        .body("overwrite")
        .send()
        .await;
    let session_token = sts_raw(&t, &c, "GetSessionToken", &[]).await;
    // `other`'s key, accepted when it was made, can answer InvalidClientTokenId again (run 7): wait
    // for it once more, then retry only that answer (at most 60 s).
    t.await_key(&other.creds).await;
    let role_arn = t.role_arn(&role);
    let (Ok(refused) | Err(refused)) = t
        .settle(|| async {
            let r = assume_raw(&t, &other.creds, &role_arn, "other", &[]).await;
            if query_outcome(&r).1.as_deref() == Some("InvalidClientTokenId") {
                Err(r)
            } else {
                Ok(r)
            }
        })
        .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;
    t.destroy_user(&other.name).await;

    assert!(c.access_key.starts_with("ASIA"), "{}", c.access_key);
    let expires = credentials.expiration().secs();
    assert!(
        (expires - now - 3600).abs() <= 60,
        "expiration {expires}, now {now}"
    );
    let assumed = out.assumed_role_user().expect("AssumedRoleUser");
    assert_eq!(assumed.arn(), session_arn(&t, &role, "direct"));
    assert!(assumed.assumed_role_id().starts_with("AROA"));
    assert!(assumed.assumed_role_id().ends_with(":direct"));
    assert_eq!(get.status, StatusCode::OK, "{:?}", get.body);
    assert_eq!(&get.body[..], b"data");
    assert_eq!(
        s3_code(&put_resp),
        (StatusCode::FORBIDDEN, Some("AccessDenied".to_owned()))
    );
    assert_eq!(
        query_outcome(&session_token),
        denied(),
        "{:?}",
        session_token.body
    );
    assert_eq!(query_outcome(&refused), denied(), "{:?}", refused.body);
}

// source: https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
#[tokio::test]
async fn assume_role_through_account_trust() {
    let t = case("assume_role_through_account_trust").await;
    let u = t.fresh_user().await;
    let role = t.fresh_role(&trust(&account_arn(&t))).await;
    let other_role = t.fresh_role(&trust(&account_arn(&t))).await;
    let arn = t.role_arn(&role);
    let without_policy = assume_raw(&t, &u.creds, &arn, "sess", &[]).await;
    t.put_user_policy(&u.name, &allow("sts:AssumeRole", &arn))
        .await;
    let allowed = t
        .settle(|| t.assume_role(&u.creds, &role, "sess", None))
        .await;
    let other = assume_raw(&t, &u.creds, &t.role_arn(&other_role), "sess", &[]).await;
    t.put_user_policy(
        &u.name,
        &[
            allow("sts:AssumeRole", &arn),
            r#"{"Effect":"Deny","Action":"sts:AssumeRole","Resource":"*"}"#.to_owned(),
        ]
        .join(","),
    )
    .await;
    let after_deny = t
        .settle(|| async {
            let resp = assume_raw(&t, &u.creds, &arn, "sess", &[]).await;
            if resp.status == StatusCode::FORBIDDEN {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    t.destroy_role(&role).await;
    t.destroy_role(&other_role).await;
    t.destroy_user(&u.name).await;

    assert_eq!(
        query_outcome(&without_policy),
        denied(),
        "{:?}",
        without_policy.body
    );
    let allowed = allowed.expect("AssumeRole with an identity allow");
    assert!(allowed.access_key.starts_with("ASIA"));
    assert_eq!(query_outcome(&other), denied(), "{:?}", other.body);
    assert_eq!(
        query_outcome(&after_deny),
        denied(),
        "{:?}",
        after_deny.body
    );
}

// unverified: a trust policy naming * delegates like the account principal (Task 13 ruling)
#[tokio::test]
async fn assume_role_wildcard_trust_current_behavior() {
    let t = case("assume_role_wildcard_trust_current_behavior").await;
    if t.is_aws {
        return;
    }
    let u = t.fresh_user().await;
    let role = t
        .fresh_role(r#"{"Effect":"Allow","Principal":"*","Action":"sts:AssumeRole"}"#)
        .await;
    let arn = t.role_arn(&role);
    let without_policy = assume_raw(&t, &u.creds, &arn, "sess", &[]).await;
    t.put_user_policy(&u.name, &allow("sts:AssumeRole", &arn))
        .await;
    let with_policy = assume_raw(&t, &u.creds, &arn, "sess", &[]).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;

    let (status, body) = (without_policy.status, &without_policy.body);
    assert_eq!(
        query_outcome(&without_policy),
        denied(),
        "{status} {body:?}"
    );
    let message = without_policy.query_error().unwrap().1;
    assert_eq!(
        message,
        format!(
            "User: {} is not authorized to perform: sts:AssumeRole on resource: {arn}",
            t.user_arn(&u.name)
        )
    );
    assert_eq!(with_policy.status, StatusCode::OK, "{:?}", with_policy.body);
    assert!(
        field(&with_policy, "AccessKeyId")
            .unwrap_or_default()
            .starts_with("ASIA")
    );
}

// source: https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
// unverified: an unknown role and an untrusted caller both answer 403 AccessDenied, before any role-specific DurationSeconds check; root is refused (research 27)
// source: observed on AWS 2026-11-30 run 3 (400 ValidationError: a session policy over 2,048 characters, its value echoed)
// source: observed on AWS 2026-12-01 run 4 (403 AccessDenied for an untrusted caller: the existing role's message ends with ". Go to https://<region>.console.aws.amazon.com/iam/home?region=<region>#/authorization-details/<id> for complete details, or call the GetRequestAuthorizationDetails API with the following authorization id: <id>", the missing role's does not)
#[tokio::test]
async fn assume_role_refusals_and_limits() {
    let t = case("assume_role_refusals_and_limits").await;
    let u = t.fresh_user().await;
    let role = t.fresh_role(&trust(&t.user_arn(&u.name))).await;
    let long_role = random_role_name();
    t.create_role(&long_role, &trust(&t.user_arn(&u.name)), Some(7200))
        .await;
    let arn = t.role_arn(&role);
    let arn = arn.as_str();
    let long_arn = t.role_arn(&long_role);
    t.settle_change(|| t.assume_role(&u.creds, &role, "warmup", None))
        .await
        .unwrap_or_else(|e| panic!("assuming the role: {e:?}"));
    let unknown = t.role_arn(&random_role_name());
    let pad = "x".repeat(2100);
    let big_policy = format!(
        r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
        allow("s3:GetObject", &format!("arn:aws:s3:::{pad}"))
    );
    let mut outcomes = Vec::new();
    for (what, role_arn, session, params, expected) in [
        ("unknown role", unknown.as_str(), "sess", vec![], denied()),
        (
            "short session name",
            arn,
            "a",
            vec![],
            invalid("ValidationError"),
        ),
        (
            "session name with a space",
            arn,
            "a b",
            vec![],
            invalid("ValidationError"),
        ),
        (
            "899 s",
            arn,
            "sess",
            vec![("DurationSeconds", "899")],
            invalid("ValidationError"),
        ),
        (
            "43201 s",
            arn,
            "sess",
            vec![("DurationSeconds", "43201")],
            invalid("ValidationError"),
        ),
        (
            "7200 s over the role maximum",
            arn,
            "sess",
            vec![("DurationSeconds", "7200")],
            invalid("ValidationError"),
        ),
        (
            "policy not JSON",
            arn,
            "sess",
            vec![("Policy", "not json")],
            invalid("MalformedPolicyDocument"),
        ),
        (
            "2,100-character policy",
            arn,
            "sess",
            vec![("Policy", big_policy.as_str())],
            invalid("ValidationError"),
        ),
    ] {
        let resp = assume_raw(&t, &u.creds, role_arn, session, &params).await;
        outcomes.push((what, query_outcome(&resp), expected, resp.body));
    }
    let long = assume_raw(
        &t,
        &u.creds,
        &long_arn,
        "sess",
        &[("DurationSeconds", "7200")],
    )
    .await;
    let now = unix_secs(SystemTime::now());
    let stranger = t.fresh_user().await;
    let over_max = [("DurationSeconds", "7200")];
    let stranger_existing = t
        .settle(|| async {
            let resp = assume_raw(&t, &stranger.creds, arn, "sess", &over_max).await;
            if query_outcome(&resp) == denied() {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    let stranger_missing = assume_raw(&t, &stranger.creds, &unknown, "sess", &over_max).await;
    let as_root = if t.is_aws {
        None
    } else {
        Some(assume_raw(&t, &creds_of(&t), arn, "sess", &[]).await)
    };
    t.destroy_role(&role).await;
    t.destroy_role(&long_role).await;
    t.destroy_user(&u.name).await;
    t.destroy_user(&stranger.name).await;

    for (what, got, expected, body) in &outcomes {
        assert_eq!(got, expected, "{what}: {body:?}");
    }
    let big = outcomes
        .iter()
        .find(|(what, ..)| *what == "2,100-character policy")
        .map(|(_, _, _, body)| String::from_utf8_lossy(body).into_owned())
        .unwrap_or_default();
    let escaped = big_policy.replace('"', "&quot;");
    assert!(
        big.contains(&format!(
            "<Message>1 validation error detected: Value '{escaped}' at 'policy' failed to satisfy constraint: Member must have length less than or equal to 2048</Message>"
        )),
        "{big}"
    );
    assert_eq!(long.status, StatusCode::OK, "{:?}", long.body);
    let expiration = field(&long, "Expiration").expect("Expiration");
    let expires = DateTime::from_str(&expiration, DateTimeFormat::DateTime)
        .expect("ISO 8601 Expiration")
        .secs();
    assert!((expires - now - 7200).abs() <= 60, "{expiration}");
    for (what, resp) in [
        ("existing role", &stranger_existing),
        ("missing role", &stranger_missing),
    ] {
        assert_eq!(query_outcome(resp), denied(), "{what}: {:?}", resp.body);
    }
    let message = |resp: &RawResponse, role_arn: &str| {
        resp.query_error()
            .map(|(_, message)| message.replace(role_arn, "<role>"))
    };
    let refusal = format!(
        "User: {} is not authorized to perform: sts:AssumeRole on resource: <role>",
        t.user_arn(&stranger.name)
    );
    assert_eq!(message(&stranger_missing, &unknown), Some(refusal.clone()));
    let existing = message(&stranger_existing, arn).unwrap_or_default();
    if t.is_aws {
        let id = existing.rsplit(' ').next().unwrap_or_default();
        let region = &t.region;
        assert_eq!(
            existing,
            format!(
                "{refusal}. Go to https://{region}.console.aws.amazon.com/iam/home?region={region}#/authorization-details/{id} for complete details, or call the GetRequestAuthorizationDetails API with the following authorization id: {id}"
            )
        );
        assert!(
            !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric()),
            "{existing}"
        );
    } else {
        assert_eq!(
            existing, refusal,
            "an untrusted caller cannot tell an existing role from a missing one"
        );
    }
    if let Some(as_root) = as_root {
        assert_eq!(query_outcome(&as_root), denied(), "{:?}", as_root.body);
        assert_eq!(
            as_root.query_error().unwrap().1,
            "Roles may not be assumed by root accounts."
        );
    }
}

// unverified: role chaining is allowed, and a chained session longer than one hour is refused
// with 400 ValidationError (research 26); the first role's policy allows sts:AssumeRole because
// Mucket treats a trust policy naming a role ARN as delegated (Task 2)
#[tokio::test]
async fn assume_role_chaining() {
    let t = case("assume_role_chaining").await;
    let u = t.fresh_user().await;
    let first = t.fresh_role(&trust(&t.user_arn(&u.name))).await;
    let second = random_role_name();
    t.create_role(&second, &trust(&t.role_arn(&first)), Some(7200))
        .await;
    t.put_role_policy(&first, &allow("sts:AssumeRole", &t.role_arn(&second)))
        .await;
    let c1 = assume(&t, &u.creds, &first, "one").await;
    let chained = t.settle(|| t.assume_role(&c1, &second, "two", None)).await;
    let identity = match &chained {
        Ok(c2) => {
            t.await_key(c2).await;
            Some(t.sts_as(c2).get_caller_identity().send().await)
        }
        Err(_) => None,
    };
    let too_long = assume_raw(
        &t,
        &c1,
        &t.role_arn(&second),
        "two",
        &[("DurationSeconds", "7200")],
    )
    .await;
    t.destroy_role(&second).await;
    t.destroy_role(&first).await;
    t.destroy_user(&u.name).await;

    chained.expect("a role session assumes a role that trusts its role");
    let identity = identity
        .unwrap()
        .expect("GetCallerIdentity as the chained session");
    assert_eq!(
        identity.arn(),
        Some(session_arn(&t, &second, "two").as_str())
    );
    assert_eq!(
        query_outcome(&too_long),
        invalid("ValidationError"),
        "{:?}",
        too_long.body
    );
}

// source: https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic_policy-eval-denyallow.html
#[tokio::test]
async fn session_policy_narrows_role() {
    let t = case("session_policy_narrows_role").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "a/x", b"a").await;
    put(&t, &bucket, "b/x", b"b").await;
    let u = t.fresh_user().await;
    let role = role_for(
        &t,
        &u.name,
        &allow("s3:*", &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let session_policy = format!(
        r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
        allow("s3:GetObject", &format!("arn:aws:s3:::{bucket}/a/*"))
    );
    let c = t
        .eventually("assuming the role with a session policy", || {
            t.assume_role(&u.creds, &role, "narrow", Some(&session_policy))
        })
        .await;
    t.await_key(&c).await;
    let raw = t.raw_as(&c);
    let at = |key: &str| format!("/{bucket}/{key}");
    let get_a = get_as(&t, &c, &at("a/x"), StatusCode::OK).await;
    let get_b = raw.request(Method::GET, &at("b/x")).send().await;
    let put_a = raw.request(Method::PUT, &at("a/y")).body("y").send().await;
    let grant = |principals: &str| {
        format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":{principals}}},"Action":"s3:PutObject","Resource":"arn:aws:s3:::{bucket}/*"}}]}}"#
        )
    };
    let role_grant = put_bucket_policy(
        &t,
        &bucket,
        &grant(&format!(
            r#"["{}","{}"]"#,
            t.role_arn(&role),
            t.user_arn(&u.name)
        )),
    )
    .await;
    let user_put = t
        .settle(|| async {
            let resp = t
                .raw_as(&u.creds)
                .request(Method::PUT, &at("a/by-user"))
                .body("u")
                .send()
                .await;
            if resp.status == StatusCode::OK {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    let put_role_granted = raw.request(Method::PUT, &at("a/y")).body("y").send().await;
    let session_grant = put_bucket_policy(
        &t,
        &bucket,
        &grant(&format!(r#""{}""#, session_arn(&t, &role, "narrow"))),
    )
    .await;
    let put_session_granted = t
        .settle(|| async {
            let resp = raw.request(Method::PUT, &at("a/y")).body("y").send().await;
            if resp.status == StatusCode::OK {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    t.destroy_bucket(&bucket).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;

    assert_eq!(get_a.status, StatusCode::OK, "{:?}", get_a.body);
    assert_eq!(&get_a.body[..], b"a");
    let forbidden = (StatusCode::FORBIDDEN, Some("AccessDenied".to_owned()));
    assert_eq!(s3_code(&get_b), forbidden, "GET b/x");
    assert_eq!(s3_code(&put_a), forbidden, "PUT a/y");
    assert_eq!(
        role_grant.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        role_grant.body
    );
    assert_eq!(
        user_put.status,
        StatusCode::OK,
        "the bucket policy is in effect: {:?}",
        user_put.body
    );
    assert_eq!(
        s3_code(&put_role_granted),
        forbidden,
        "PUT a/y, role granted"
    );
    assert_eq!(
        session_grant.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        session_grant.body
    );
    assert_eq!(
        put_session_granted.status,
        StatusCode::OK,
        "PUT a/y, session granted: {:?}",
        put_session_granted.body
    );
}

// unverified: a long-term key sent with a token answers 400 InvalidToken
// source: observed on AWS 2026-11-30 run 3 (403 InvalidAccessKeyId: a temporary key without its token)
// source: observed on AWS 2026-11-30 run 3 (403 InvalidAccessKeyId: a temporary key with another session's token)
#[tokio::test]
async fn temporary_credentials_need_their_token() {
    let t = case("temporary_credentials_need_their_token").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t.fresh_user().await;
    let role = role_for(
        &t,
        &u.name,
        &allow("s3:GetObject", &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let c = assume(&t, &u.creds, &role, "s1").await;
    let c2 = assume(&t, &u.creds, &role, "s2").await;
    let object = format!("/{bucket}/k");
    let right = get_as(&t, &c, &object, StatusCode::OK).await;
    let send = |creds: Creds| {
        let raw = t.raw_as(&creds);
        let object = object.clone();
        async move { raw.request(Method::GET, &object).send().await }
    };
    let missing = send(without_token(&c)).await;
    let foreign = send(Creds {
        session_token: c2.session_token.clone(),
        ..c.clone()
    })
    .await;
    let long_term = send(Creds {
        session_token: c.session_token.clone(),
        ..u.creds.clone()
    })
    .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;

    let invalid_token = (StatusCode::BAD_REQUEST, Some("InvalidToken".to_owned()));
    assert_eq!(
        s3_code(&missing),
        (StatusCode::FORBIDDEN, Some("InvalidAccessKeyId".to_owned())),
        "no token: {:?}",
        missing.body
    );
    assert_eq!(
        s3_code(&foreign),
        (StatusCode::FORBIDDEN, Some("InvalidAccessKeyId".to_owned())),
        "foreign token: {:?}",
        foreign.body
    );
    assert_eq!(right.status, StatusCode::OK, "{:?}", right.body);
    assert_eq!(&right.body[..], b"data");
    assert_eq!(
        s3_code(&long_term),
        invalid_token,
        "long-term key with a token: {:?}",
        long_term.body
    );
}

// unverified: ExpiredToken: 400 on S3, 403 on STS
#[tokio::test]
async fn expired_session_is_refused_everywhere() {
    let t = case("expired_session_is_refused_everywhere").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t.fresh_user().await;
    let role = role_for(
        &t,
        &u.name,
        &allow("s3:GetObject", &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let object = format!("/{bucket}/k");
    let c = assume(&t, &u.creds, &role, "old").await;
    let before = get_as(&t, &c, &object, StatusCode::OK).await;
    let expired = t.expire_session(&c).await;
    let after = if expired {
        let get = t.raw_as(&c).request(Method::GET, &object).send().await;
        let sdk = t.sts_as(&c).get_caller_identity().send().await;
        let raw = sts_raw(&t, &c, "GetCallerIdentity", &[]).await;
        let fresh = assume(&t, &u.creds, &role, "new").await;
        let fresh_get = get_as(&t, &fresh, &object, StatusCode::OK).await;
        Some((get, sdk, raw, fresh_get))
    } else {
        None
    };
    t.destroy_bucket(&bucket).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;

    assert_eq!(before.status, StatusCode::OK, "{:?}", before.body);
    let Some((get, sdk, raw, fresh_get)) = after else {
        return;
    };
    assert_eq!(
        s3_code(&get),
        (StatusCode::BAD_REQUEST, Some("ExpiredToken".to_owned())),
        "{:?}",
        get.body
    );
    let sdk = sdk.expect_err("GetCallerIdentity with expired credentials");
    assert_eq!(
        sdk.as_service_error().and_then(ProvideErrorMetadata::code),
        Some("ExpiredToken")
    );
    assert_eq!(
        query_outcome(&raw),
        (StatusCode::FORBIDDEN, Some("ExpiredToken".to_owned())),
        "{:?}",
        raw.body
    );
    assert_eq!(fresh_get.status, StatusCode::OK, "{:?}", fresh_get.body);
}

/// A plain GET of a presigned URL.
async fn fetch(url: &str) -> RawResponse {
    let resp = reqwest::get(url)
        .await
        .unwrap_or_else(|e| panic!("GET {url}: {e}"));
    RawResponse {
        status: resp.status(),
        headers: resp.headers().clone(),
        body: resp.bytes().await.expect("reading response body"),
    }
}

/// `t.presign_get` retried on AWS until the URL answers 200; the URL and its last response.
async fn presigned_ok(t: &Target, c: &Creds, bucket: &str, key: &str) -> (String, RawResponse) {
    let url = t
        .presign_get(c, bucket, key, Duration::from_secs(3600))
        .await;
    let resp = t
        .settle(|| async {
            let resp = fetch(&url).await;
            if resp.status == StatusCode::OK {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    (url, resp)
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html
// source: observed on AWS 2026-11-30 run 3 (403 InvalidAccessKeyId: a URL presigned with another session's token)
#[tokio::test]
async fn presigned_url_with_temporary_credentials() {
    let t = case("presigned_url_with_temporary_credentials").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t.fresh_user().await;
    let role = role_for(
        &t,
        &u.name,
        &allow("s3:GetObject", &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let c = assume(&t, &u.creds, &role, "presign").await;
    let (url, ok) = presigned_ok(&t, &c, &bucket, "k").await;
    let (base, query) = url.split_once('?').expect("presigned URL has a query");
    let stripped_query: Vec<&str> = query
        .split('&')
        .filter(|pair| !pair.starts_with("X-Amz-Security-Token="))
        .collect();
    let stripped = fetch(&format!("{base}?{}", stripped_query.join("&"))).await;
    let other = assume(&t, &u.creds, &role, "other").await;
    let other_token = other.session_token.as_deref().expect("session token");
    let swapped_query: Vec<String> = query
        .split('&')
        .map(|pair| {
            if pair.starts_with("X-Amz-Security-Token=") {
                format!(
                    "X-Amz-Security-Token={}",
                    utf8_percent_encode(other_token, NON_ALPHANUMERIC)
                )
            } else {
                pair.to_owned()
            }
        })
        .collect();
    let swapped = fetch(&format!("{base}?{}", swapped_query.join("&"))).await;
    let foreign_url = t
        .presign_get(
            &Creds {
                session_token: other.session_token.clone(),
                ..c.clone()
            },
            &bucket,
            "k",
            Duration::from_secs(3600),
        )
        .await;
    let foreign = fetch(&foreign_url).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;

    assert!(url.contains("X-Amz-Security-Token="), "{url}");
    assert_eq!(ok.status, StatusCode::OK, "{:?}", ok.body);
    assert_eq!(&ok.body[..], b"data");
    assert!(
        stripped.status == StatusCode::FORBIDDEN || stripped.status == StatusCode::BAD_REQUEST,
        "{} {:?}",
        stripped.status,
        stripped.body
    );
    assert!(
        swapped.status == StatusCode::FORBIDDEN || swapped.status == StatusCode::BAD_REQUEST,
        "token swapped after signing: {} {:?}",
        swapped.status,
        swapped.body
    );
    assert_eq!(
        s3_code(&foreign),
        (StatusCode::FORBIDDEN, Some("InvalidAccessKeyId".to_owned())),
        "signed with another session's token: {:?}",
        foreign.body
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html
#[tokio::test]
async fn presigned_url_dies_with_session() {
    let t = case("presigned_url_dies_with_session").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t.fresh_user().await;
    let role = role_for(
        &t,
        &u.name,
        &allow("s3:GetObject", &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let c = assume(&t, &u.creds, &role, "presign").await;
    let (url, before) = presigned_ok(&t, &c, &bucket, "k").await;
    let after = if t.expire_session(&c).await {
        Some(fetch(&url).await)
    } else {
        None
    };
    t.destroy_bucket(&bucket).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;

    assert!(url.contains("X-Amz-Expires=3600"), "{url}");
    assert_eq!(before.status, StatusCode::OK, "{:?}", before.body);
    let Some(after) = after else {
        return;
    };
    assert_eq!(
        s3_code(&after),
        (StatusCode::BAD_REQUEST, Some("ExpiredToken".to_owned())),
        "{:?}",
        after.body
    );
}

// unverified: Mucket only; deleting a role ends its sessions at once (sessions cascade with
// their role)
#[tokio::test]
async fn session_ends_with_its_role_current_behavior() {
    let t = case("session_ends_with_its_role_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t.fresh_user().await;
    let role = role_for(
        &t,
        &u.name,
        &allow("s3:GetObject", &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let c = assume(&t, &u.creds, &role, "doomed").await;
    let object = format!("/{bucket}/k");
    let before = get_as(&t, &c, &object, StatusCode::OK).await;
    t.destroy_role(&role).await;
    let after = t.raw_as(&c).request(Method::GET, &object).send().await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&u.name).await;

    assert_eq!(before.status, StatusCode::OK, "{:?}", before.body);
    assert_eq!(
        s3_code(&after),
        (StatusCode::FORBIDDEN, Some("InvalidAccessKeyId".to_owned())),
        "{:?}",
        after.body
    );
}

// unverified: Mucket only; deleting a user ends its GetSessionToken sessions at once
#[tokio::test]
async fn session_ends_with_its_user_current_behavior() {
    let t = case("session_ends_with_its_user_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t
        .user_with_policy(Some(&allow(
            "s3:GetObject",
            &format!("arn:aws:s3:::{bucket}/*"),
        )))
        .await;
    let c = t.session_token(&u.creds).await;
    let object = format!("/{bucket}/k");
    let before = get_as(&t, &c, &object, StatusCode::OK).await;
    t.destroy_user(&u.name).await;
    let after = t.raw_as(&c).request(Method::GET, &object).send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(before.status, StatusCode::OK, "{:?}", before.body);
    assert_eq!(
        s3_code(&after),
        (StatusCode::FORBIDDEN, Some("InvalidAccessKeyId".to_owned())),
        "{:?}",
        after.body
    );
}

// Mucket only: a session expired for longer than the retention is purged and unknown.
#[tokio::test]
async fn long_expired_session_current_behavior() {
    let t = case("long_expired_session_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let u = t.fresh_user().await;
    let role = role_for(
        &t,
        &u.name,
        &allow("s3:GetObject", &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let c = assume(&t, &u.creds, &role, "ancient").await;
    let object = format!("/{bucket}/k");
    let long_ago = SystemTime::now() - SESSION_RETENTION - Duration::from_secs(3600);
    assert!(t.expire_session_at(&c, long_ago).await);
    let kept = t.raw_as(&c).request(Method::GET, &object).send().await;
    t.purge_sessions().await;
    let purged = t.raw_as(&c).request(Method::GET, &object).send().await;
    t.destroy_bucket(&bucket).await;
    t.destroy_role(&role).await;
    t.destroy_user(&u.name).await;

    assert_eq!(
        s3_code(&kept),
        (StatusCode::BAD_REQUEST, Some("ExpiredToken".to_owned())),
        "before the purge: {:?}",
        kept.body
    );
    assert_eq!(
        s3_code(&purged),
        (StatusCode::FORBIDDEN, Some("InvalidAccessKeyId".to_owned())),
        "after the purge: {:?}",
        purged.body
    );
}

// Mucket only: STS actions and parameters outside the subset answer 501 in the STS envelope.
#[tokio::test]
async fn sts_subset_current_behavior() {
    let t = case("sts_subset_current_behavior").await;
    if t.is_aws {
        return;
    }
    let root = creds_of(&t);
    let arn = t.role_arn(&random_role_name());
    let mut outcomes = Vec::new();
    for (what, action, params) in [
        (
            "GetFederationToken",
            "GetFederationToken",
            vec![("Name", "fed")],
        ),
        (
            "GetSessionToken SerialNumber",
            "GetSessionToken",
            vec![("SerialNumber", "arn:aws:iam::123456789012:mfa/x")],
        ),
        (
            "AssumeRole ExternalId",
            "AssumeRole",
            vec![
                ("RoleArn", arn.as_str()),
                ("RoleSessionName", "sess"),
                ("ExternalId", "x"),
            ],
        ),
        (
            "AssumeRole Tags",
            "AssumeRole",
            vec![
                ("RoleArn", arn.as_str()),
                ("RoleSessionName", "sess"),
                ("Tags.member.1.Key", "k"),
                ("Tags.member.1.Value", "v"),
            ],
        ),
        (
            "GetCallerIdentity with a parameter",
            "GetCallerIdentity",
            vec![("Extra", "x")],
        ),
    ] {
        let resp = sts_raw(&t, &root, action, &params).await;
        let namespace = std::str::from_utf8(&resp.body)
            .unwrap_or_default()
            .contains(r#"<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">"#);
        outcomes.push((what, query_outcome(&resp), namespace, resp.body));
    }

    for (what, got, namespace, body) in outcomes {
        assert_eq!(
            got,
            (
                StatusCode::NOT_IMPLEMENTED,
                Some("NotImplemented".to_owned())
            ),
            "{what}: {body:?}"
        );
        assert!(namespace, "{what}: {body:?}");
    }
}

async fn presigned_get_caller_identity(t: &Target) -> RawResponse {
    t.raw_sts()
        .request(
            Method::GET,
            &format!("/?Action=GetCallerIdentity&Version={STS_VERSION}"),
        )
        .presigned()
        .send()
        .await
}

// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/create-signed-request.html
#[tokio::test]
async fn presigned_sts_request() {
    let t = case("presigned_sts_request").await;
    if !t.is_aws {
        return;
    }
    let resp = presigned_get_caller_identity(&t).await;
    assert_eq!(resp.status, StatusCode::OK, "{:?}", resp.body);
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains("<GetCallerIdentityResponse"), "{body}");
}

// Mucket only: deviation iam-sts-subset.
#[tokio::test]
async fn presigned_sts_request_current_behavior() {
    let t = case("presigned_sts_request_current_behavior").await;
    if t.is_aws {
        return;
    }
    let resp = presigned_get_caller_identity(&t).await;
    let as_s3 = t
        .raw_sts()
        .request(
            Method::GET,
            &format!("/?Action=GetCallerIdentity&Version={STS_VERSION}"),
        )
        .payload_hash("UNSIGNED-PAYLOAD")
        .presigned()
        .send()
        .await;

    // s3s verifies a presigned URL as S3 does, over UNSIGNED-PAYLOAD, not the empty-body hash
    // STS clients sign.
    assert_eq!(resp.status, StatusCode::FORBIDDEN, "{:?}", resp.body);
    assert_eq!(resp.error_code().as_deref(), Some("SignatureDoesNotMatch"));
    assert!(resp.query_error().is_none(), "{:?}", resp.body);
    assert_eq!(as_s3.status, StatusCode::FORBIDDEN, "{:?}", as_s3.body);
    assert_eq!(as_s3.error_code().as_deref(), Some("AccessDenied"));
    assert!(as_s3.query_error().is_none(), "{:?}", as_s3.body);
}

// AWS SigV4 date handling documents ISO-8601 basic timestamps in either date header.
#[tokio::test]
async fn basic_date_works_for_sts_and_iam() {
    let t = case("basic_date_works_for_sts_and_iam").await;
    let now = SystemTime::now();
    let at = DateTime::from_secs(now.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64);
    let date = at
        .fmt(DateTimeFormat::DateTime)
        .unwrap()
        .replace(['-', ':'], "");
    for req in [
        t.raw_sts()
            .request(Method::POST, "/")
            .form(&[("Action", "GetCallerIdentity"), ("Version", STS_VERSION)]),
        t.raw_iam().request(Method::POST, "/").form(&[
            ("Action", "ListUsers"),
            ("MaxItems", "1"),
            ("Version", "2010-05-08"),
        ]),
    ] {
        let resp = req.sign_at(now).sign_with_date_header(&date).send().await;
        assert_eq!(resp.status, StatusCode::OK, "{}", resp.probe());
    }
}

// source: observed on AWS 2026-12-07 (run 11): STS GetCallerIdentity, IAM GetUser and IAM ListUsers signed over a Date header (HTTP date, verbatim on the timestamp line) and no x-amz-date are each 400 IncompleteSignature "Date must be in ISO-8601 'basic format'. Got '<Date>'. See http://en.wikipedia.org/wiki/ISO_8601"; GetCallerIdentity and GetUser with neither header are 400 IncompleteSignature "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header. (Hashed with SHA-256 and encoded with Base64) Authorization=<44 characters>"; the x-amz-date controls (GetCallerIdentity, ListUsers MaxItems 1) are 200
// source: observed on AWS 2026-12-07 (run 12): the "Authorization=" suffix of the neither-header message is the base64 SHA-256 of the whole Authorization header value sent (STS GetCallerIdentity and IAM GetUser)
// unverified: a Date in ISO 8601 basic format without x-amz-date is passed on to the signature check (unobserved)
#[tokio::test]
async fn date_header_is_an_incomplete_signature_on_sts_and_iam() {
    let t = case("date_header_is_an_incomplete_signature_on_sts_and_iam").await;
    let now = SystemTime::now();
    let at = DateTime::from_secs(now.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64);
    let date = at.fmt(DateTimeFormat::HttpDate).unwrap();
    let amz_date = at
        .fmt(DateTimeFormat::DateTime)
        .unwrap()
        .replace(['-', ':'], "");
    let sts_form = [("Action", "GetCallerIdentity"), ("Version", STS_VERSION)];
    let get_user_form = [("Action", "GetUser"), ("Version", "2010-05-08")];
    let list_users_form = [
        ("Action", "ListUsers"),
        ("MaxItems", "1"),
        ("Version", "2010-05-08"),
    ];
    let sts = || {
        t.raw_sts()
            .request(Method::POST, "/")
            .form(&sts_form)
            .sign_at(now)
    };
    let iam = |form: &[(&str, &str)]| {
        t.raw_iam()
            .request(Method::POST, "/")
            .form(form)
            .sign_at(now)
    };
    // The x-amz-date rows are controls: an answer they share with the Date rows is not about Date.
    let requests = [
        (
            "STS GetCallerIdentity signed over x-amz-date (control)",
            sts(),
        ),
        (
            "STS GetCallerIdentity signed over Date",
            sts().sign_with_date_header(&date),
        ),
        (
            "STS GetCallerIdentity with neither Date nor x-amz-date",
            sts().hand_signed().timestamp_line(&amz_date),
        ),
        (
            "IAM GetUser signed over Date",
            iam(&get_user_form).sign_with_date_header(&date),
        ),
        (
            "IAM GetUser with neither Date nor x-amz-date",
            iam(&get_user_form).hand_signed().timestamp_line(&amz_date),
        ),
        (
            "IAM ListUsers MaxItems 1 signed over x-amz-date (control)",
            iam(&list_users_form),
        ),
        (
            "IAM ListUsers MaxItems 1 signed over Date",
            iam(&list_users_form).sign_with_date_header(&date),
        ),
    ];
    let mut answers = Vec::new();
    for (what, req) in requests {
        let authorization = req
            .clone()
            .into_http()
            .headers()
            .get(http::header::AUTHORIZATION)
            .map(|v| BASE64.encode(Sha256::digest(v.as_bytes())));
        let first = req.clone().send().await;
        // AWS IAM answers SignatureDoesNotMatch now and then to a correct signature (AWS-FLAKE in
        // iam.rs): such an answer is sent once more, and both are kept.
        let again =
            if t.is_aws && query_or_s3_code(&first).as_deref() == Some("SignatureDoesNotMatch") {
                Some(req.send().await)
            } else {
                None
            };
        answers.push((what, first, again, authorization));
    }

    let date_message = format!(
        "Date must be in ISO-8601 'basic format'. Got '{date}'. See http://en.wikipedia.org/wiki/ISO_8601"
    );
    let neither = "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header. (Hashed with SHA-256 and encoded with Base64) Authorization=";
    let expected = [
        None,
        Some(date_message.as_str()),
        Some(neither),
        Some(date_message.as_str()),
        Some(neither),
        None,
        Some(date_message.as_str()),
    ];
    if t.is_aws {
        for (what, first, again, authorization) in &answers {
            let resp = again.as_ref().unwrap_or(first);
            eprintln!(
                "AWS-PROBE: {what}: {}; base64 SHA-256 of the Authorization value sent {authorization:?}",
                resp.probe()
            );
        }
    }
    for ((what, first, again, authorization), expected) in answers.iter().zip(expected) {
        let resp = again.as_ref().unwrap_or(first);
        let Some(message) = expected else {
            assert_eq!(resp.status, StatusCode::OK, "{what}: {}", resp.probe());
            continue;
        };
        assert_eq!(
            resp.status,
            StatusCode::BAD_REQUEST,
            "{what}: {}",
            resp.probe()
        );
        let (code, text) = resp.query_error().expect("a query-protocol error");
        assert_eq!(code, "IncompleteSignature", "{what}");
        if message == neither {
            let hash = text
                .strip_prefix(neither)
                .unwrap_or_else(|| panic!("{what}: {text}"));
            assert_eq!(Some(hash), authorization.as_deref(), "{what}");
        } else {
            assert_eq!(text, message, "{what}");
        }
    }
}

/// The error code of a query-protocol or an S3 error answer.
fn query_or_s3_code(resp: &RawResponse) -> Option<String> {
    resp.query_error()
        .map(|(code, _)| code)
        .or_else(|| resp.error_code())
}
