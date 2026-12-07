use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier, Tag,
    Tagging, TaggingDirective, VersioningConfiguration,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    RawClient, RawRequest, RawResponse, Target, all_versions, case, get_body, put, put_version,
    versioned_bucket,
};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

fn statement(effect: &str, actions: &str, resource: &str, condition: &str) -> String {
    let condition = if condition.is_empty() {
        String::new()
    } else {
        format!(r#","Condition":{condition}"#)
    };
    format!(r#"{{"Effect":"{effect}","Action":{actions},"Resource":"{resource}"{condition}}}"#)
}

fn allow(actions: &str, resource: &str) -> String {
    statement("Allow", actions, resource, "")
}

fn user_arn(t: &Target, name: &str) -> String {
    format!("arn:aws:iam::{}:user/{name}", t.account_id)
}

/// A bucket policy of one statement naming `principal` (a JSON value).
fn bucket_policy(effect: &str, principal: &str, action: &str, resource: &str) -> String {
    format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"{effect}","Principal":{principal},"Action":"{action}","Resource":"{resource}"}}]}}"#
    )
}

/// Puts the bucket policy as the target's credentials, retried while a newly created principal
/// is not yet known.
async fn put_bucket_policy(t: &Target, bucket: &str, document: &str) -> RawResponse {
    let settled = t
        .settle(|| async {
            let resp = t.put_public_policy(bucket, document).await;
            if resp.status == StatusCode::NO_CONTENT {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await;
    match settled {
        Ok(resp) | Err(resp) => resp,
    }
}

async fn delete_bucket_policy(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::DELETE, &format!("/{bucket}?policy"))
        .send()
        .await
}

/// Sends a fresh `make()` through `Target::settle` until `ok` holds; the last response either
/// way, for the caller to assert on after cleaning up.
async fn until(
    t: &Target,
    make: impl Fn() -> RawRequest,
    ok: impl Fn(&RawResponse) -> bool,
) -> RawResponse {
    let settled = t
        .settle(|| {
            let req = make();
            let ok = &ok;
            async move {
                let resp = req.send().await;
                if ok(&resp) { Ok(resp) } else { Err(resp) }
            }
        })
        .await;
    match settled {
        Ok(resp) | Err(resp) => resp,
    }
}

/// `until` through `Target::settle_change`, for a change to a principal already in use.
async fn until_change(
    t: &Target,
    make: impl Fn() -> RawRequest,
    ok: impl Fn(&RawResponse) -> bool,
) -> RawResponse {
    let settled = t
        .settle_change(|| {
            let req = make();
            let ok = &ok;
            async move {
                let resp = req.send().await;
                if ok(&resp) { Ok(resp) } else { Err(resp) }
            }
        })
        .await;
    match settled {
        Ok(resp) | Err(resp) => resp,
    }
}

/// A root GET, for checking what a denied request left behind.
async fn root_get(t: &Target, path: &str) -> RawResponse {
    t.raw().request(Method::GET, path).send().await
}

fn is(status: StatusCode) -> impl Fn(&RawResponse) -> bool {
    move |r| r.status == status
}

/// 403 `AccessDenied`; a HEAD response has no body to name the code.
fn denied(r: &RawResponse) -> bool {
    r.status == StatusCode::FORBIDDEN
        && (r.body.is_empty() || r.error_code().as_deref() == Some("AccessDenied"))
}

/// `method path` as `raw` until it answers `status` (`FORBIDDEN` means `denied`).
async fn expect(
    t: &Target,
    raw: &RawClient,
    method: Method,
    path: &str,
    status: StatusCode,
) -> RawResponse {
    let make = || raw.request(method.clone(), path);
    if status == StatusCode::FORBIDDEN {
        until(t, make, denied).await
    } else {
        until(t, make, is(status)).await
    }
}

/// A failed SDK call: status, error code and message (AWS's names the action and the kind of
/// policy that decided a denial).
#[derive(Clone, Debug, PartialEq)]
struct Failure {
    status: Option<u16>,
    code: Option<String>,
    message: Option<String>,
}

impl Failure {
    fn is(&self, status: u16, code: &str) -> bool {
        self.status == Some(status) && self.code.as_deref() == Some(code)
    }
}

fn s3_outcome<T, E: ProvideErrorMetadata>(
    r: Result<T, SdkError<E, aws_sdk_s3::config::http::HttpResponse>>,
) -> Result<T, Failure> {
    r.map_err(|e| {
        let service = e.as_service_error();
        Failure {
            status: e.raw_response().map(|r| r.status().as_u16()),
            code: service
                .and_then(ProvideErrorMetadata::code)
                .map(str::to_owned),
            message: service
                .and_then(ProvideErrorMetadata::message)
                .map(str::to_owned),
        }
    })
}

// unverified: an IAM user without policies is denied every S3 operation, ListBuckets included
#[tokio::test]
async fn user_without_policy_is_denied() {
    let t = case("user_without_policy_is_denied").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let user = t.fresh_user().await;
    let raw = t.raw_as(&user.creds);
    let object = format!("/{bucket}/k");
    let get = expect(&t, &raw, Method::GET, &object, StatusCode::FORBIDDEN).await;
    let put_resp = raw
        .request(Method::PUT, &object)
        .body("overwrite")
        .send()
        .await;
    let list = raw
        .request(Method::GET, &format!("/{bucket}?list-type=2"))
        .send()
        .await;
    let buckets = raw.request(Method::GET, "/").send().await;
    let head_bucket = raw
        .request(Method::HEAD, &format!("/{bucket}"))
        .send()
        .await;
    let stored = root_get(&t, &object).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    for (what, resp) in [
        ("GET", &get),
        ("PUT", &put_resp),
        ("ListObjectsV2", &list),
        ("ListBuckets", &buckets),
        ("HeadBucket", &head_bucket),
    ] {
        assert!(denied(resp), "{what}: {} {:?}", resp.status, resp.body);
    }
    assert_eq!(get.error_code().as_deref(), Some("AccessDenied"));
    assert_eq!(&stored.body[..], b"data");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
#[tokio::test]
async fn user_identity_policy_grants() {
    let t = case("user_identity_policy_grants").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "read/a", b"readable").await;
    put(&t, &bucket, "write/a", b"writable").await;
    let user = t
        .user_with_policy(Some(
            &[
                allow(
                    r#""s3:GetObject""#,
                    &format!("arn:aws:s3:::{bucket}/read/*"),
                ),
                allow(
                    r#""s3:PutObject""#,
                    &format!("arn:aws:s3:::{bucket}/write/*"),
                ),
            ]
            .join(","),
        ))
        .await;
    let raw = t.raw_as(&user.creds);
    let at = |key: &str| format!("/{bucket}/{key}");
    let get = expect(&t, &raw, Method::GET, &at("read/a"), StatusCode::OK).await;
    let head = raw.request(Method::HEAD, &at("read/a")).send().await;
    let get_write = raw.request(Method::GET, &at("write/a")).send().await;
    let put_write = raw
        .request(Method::PUT, &at("write/b"))
        .body("b")
        .send()
        .await;
    let put_read = raw
        .request(Method::PUT, &at("read/b"))
        .body("b")
        .send()
        .await;
    let delete = raw.request(Method::DELETE, &at("read/a")).send().await;
    let list = raw
        .request(Method::GET, &format!("/{bucket}?list-type=2"))
        .send()
        .await;
    let written = root_get(&t, &at("write/b")).await;
    let kept = root_get(&t, &at("read/a")).await;
    let not_written = root_get(&t, &at("read/b")).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(get.status, StatusCode::OK, "{:?}", get.body);
    assert_eq!(&get.body[..], b"readable");
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(put_write.status, StatusCode::OK, "{:?}", put_write.body);
    assert_eq!(&written.body[..], b"b");
    for (what, resp) in [
        ("GET write/a", &get_write),
        ("PUT read/b", &put_read),
        ("DELETE read/a", &delete),
        ("list", &list),
    ] {
        assert!(denied(resp), "{what}: {} {:?}", resp.status, resp.body);
    }
    assert_eq!(&kept.body[..], b"readable");
    assert_eq!(
        not_written.status,
        StatusCode::NOT_FOUND,
        "{:?}",
        not_written.body
    );
    assert_eq!(not_written.error_code().as_deref(), Some("NoSuchKey"));
}

// unverified: DeleteUserPolicy revokes what the policy granted (on AWS after propagation)
#[tokio::test]
async fn deleted_user_policy_revokes() {
    let t = case("deleted_user_policy_revokes").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let user = t
        .user_with_policy(Some(&allow(
            r#""s3:GetObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
        )))
        .await;
    let raw = t.raw_as(&user.creds);
    let object = format!("/{bucket}/k");
    let before = expect(&t, &raw, Method::GET, &object, StatusCode::OK).await;
    let deleted = t
        .iam
        .delete_user_policy()
        .user_name(&user.name)
        .policy_name("p")
        .send()
        .await;
    let after = until_change(&t, || raw.request(Method::GET, &object), denied).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(before.status, StatusCode::OK, "{:?}", before.body);
    assert_eq!(&before.body[..], b"data");
    deleted.expect("DeleteUserPolicy");
    assert!(denied(&after), "{} {:?}", after.status, after.body);
    assert_eq!(after.error_code().as_deref(), Some("AccessDenied"));
}

// unverified: no prefix parameter → the key is absent → denied
#[tokio::test]
async fn user_list_with_prefix_condition() {
    let t = case("user_list_with_prefix_condition").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "home/other/x", b"x").await;
    let condition = r#"{"StringLike":{"s3:prefix":"home/${aws:username}/*"}}"#;
    let bucket_arn = format!("arn:aws:s3:::{bucket}");
    let user = t
        .user_with_policy(Some(&statement(
            "Allow",
            r#""s3:ListBucket""#,
            &bucket_arn,
            condition,
        )))
        .await;
    let versions_user = t
        .user_with_policy(Some(&statement(
            "Allow",
            r#"["s3:ListBucket","s3:ListBucketVersions"]"#,
            &bucket_arn,
            condition,
        )))
        .await;
    let home = format!("home/{}/", user.name);
    let raw = t.raw_as(&user.creds);
    let mut results = Vec::new();
    let own = expect(
        &t,
        &raw,
        Method::GET,
        &format!("/{bucket}?list-type=2&prefix={home}"),
        StatusCode::OK,
    )
    .await;
    for (path, status) in [
        (format!("/{bucket}?prefix={home}"), StatusCode::OK),
        (
            format!("/{bucket}?list-type=2&prefix=home/other/"),
            StatusCode::FORBIDDEN,
        ),
        (
            format!("/{bucket}?prefix=home/other/"),
            StatusCode::FORBIDDEN,
        ),
        (format!("/{bucket}?list-type=2"), StatusCode::FORBIDDEN),
        (format!("/{bucket}"), StatusCode::FORBIDDEN),
        (
            format!("/{bucket}?versions&prefix={home}"),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let resp = raw.request(Method::GET, &path).send().await;
        results.push((path, status, resp));
    }
    let versions_raw = t.raw_as(&versions_user.creds);
    let versions = expect(
        &t,
        &versions_raw,
        Method::GET,
        &format!("/{bucket}?versions&prefix=home/{}/", versions_user.name),
        StatusCode::OK,
    )
    .await;
    let other_versions = versions_raw
        .request(
            Method::GET,
            &format!("/{bucket}?versions&prefix=home/other/"),
        )
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&versions_user.name).await;

    assert_eq!(own.status, StatusCode::OK);
    for (path, status, resp) in &results {
        if *status == StatusCode::FORBIDDEN {
            assert!(denied(resp), "{path}: {} {:?}", resp.status, resp.body);
        } else {
            assert_eq!(resp.status, *status, "{path}: {:?}", resp.body);
        }
    }
    assert_eq!(versions.status, StatusCode::OK, "{:?}", versions.body);
    assert!(
        denied(&other_versions),
        "versions of home/other/: {:?}",
        other_versions.body
    );
}

// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_variables.html
#[tokio::test]
async fn user_home_prefix_policy() {
    let t = case("user_home_prefix_policy").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "home/other/a", b"other").await;
    let user = t
        .user_with_policy(Some(&allow(
            r#"["s3:GetObject","s3:PutObject"]"#,
            &format!("arn:aws:s3:::{bucket}/home/${{aws:username}}/*"),
        )))
        .await;
    let raw = t.raw_as(&user.creds);
    let own = format!("/{bucket}/home/{}/f", user.name);
    let put_own = until(
        &t,
        || raw.request(Method::PUT, &own).body("mine"),
        is(StatusCode::OK),
    )
    .await;
    let get_own = raw.request(Method::GET, &own).send().await;
    let put_other = raw
        .request(Method::PUT, &format!("/{bucket}/home/other/f"))
        .body("x")
        .send()
        .await;
    let get_other = raw
        .request(Method::GET, &format!("/{bucket}/home/other/a"))
        .send()
        .await;
    let literal = raw
        .request(
            Method::PUT,
            &format!("/{bucket}/home/%24%7Baws%3Ausername%7D/f"),
        )
        .body("x")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(put_own.status, StatusCode::OK);
    assert_eq!(get_own.status, StatusCode::OK, "{:?}", get_own.body);
    assert_eq!(&get_own.body[..], b"mine");
    for (what, resp) in [
        ("PUT home/other/f", &put_other),
        ("GET home/other/a", &get_other),
        ("PUT under the literal variable", &literal),
    ] {
        assert!(denied(resp), "{what}: {} {:?}", resp.status, resp.body);
    }
}

// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_elements_condition_operators.html
#[tokio::test]
async fn user_source_ip_condition() {
    let t = case("user_source_ip_condition").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    put(&t, &bucket, "witness", b"w").await;
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let witness = allow(
        r#""s3:GetObject""#,
        &format!("arn:aws:s3:::{bucket}/witness"),
    );
    let with_ip = |operator: &str, cidr: &str| {
        [
            statement(
                "Allow",
                r#""s3:GetObject""#,
                &objects,
                &format!(r#"{{"{operator}":{{"aws:SourceIp":"{cidr}"}}}}"#),
            ),
            witness.clone(),
        ]
        .join(",")
    };
    let object = format!("/{bucket}/k");
    let witness_path = format!("/{bucket}/witness");
    let outside_user = t
        .user_with_policy(Some(&with_ip("NotIpAddress", "192.0.2.0/24")))
        .await;
    let outside = expect(
        &t,
        &t.raw_as(&outside_user.creds),
        Method::GET,
        &object,
        StatusCode::OK,
    )
    .await;
    let inside_user = t
        .user_with_policy(Some(&with_ip("IpAddress", "192.0.2.0/24")))
        .await;
    let inside_raw = t.raw_as(&inside_user.creds);
    let in_effect = expect(&t, &inside_raw, Method::GET, &witness_path, StatusCode::OK).await;
    let inside = expect(&t, &inside_raw, Method::GET, &object, StatusCode::FORBIDDEN).await;
    let loopback_user = if t.is_aws {
        None
    } else {
        Some(
            t.user_with_policy(Some(&with_ip("IpAddress", "127.0.0.0/8")))
                .await,
        )
    };
    let loopback = match &loopback_user {
        Some(user) => Some(
            t.raw_as(&user.creds)
                .request(Method::GET, &object)
                .send()
                .await,
        ),
        None => None,
    };
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&outside_user.name).await;
    t.destroy_user(&inside_user.name).await;
    if let Some(user) = &loopback_user {
        t.destroy_user(&user.name).await;
    }

    assert_eq!(outside.status, StatusCode::OK, "{:?}", outside.body);
    assert_eq!(in_effect.status, StatusCode::OK, "{:?}", in_effect.body);
    assert_eq!(inside.error_code().as_deref(), Some("AccessDenied"));
    if let Some(loopback) = loopback {
        assert_eq!(loopback.status, StatusCode::OK, "{:?}", loopback.body);
    }
}

// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html
#[tokio::test]
async fn user_bucket_policy_grant_needs_no_identity_policy() {
    let t = case("user_bucket_policy_grant_needs_no_identity_policy").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let user = t.fresh_user().await;
    let policy = put_bucket_policy(
        &t,
        &bucket,
        &bucket_policy(
            "Allow",
            &format!(r#"{{"AWS":"{}"}}"#, user_arn(&t, &user.name)),
            "s3:GetObject",
            &format!("arn:aws:s3:::{bucket}/*"),
        ),
    )
    .await;
    let raw = t.raw_as(&user.creds);
    let object = format!("/{bucket}/k");
    let granted = expect(&t, &raw, Method::GET, &object, StatusCode::OK).await;
    let deleted = delete_bucket_policy(&t, &bucket).await;
    let revoked = until_change(&t, || raw.request(Method::GET, &object), denied).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(policy.status, StatusCode::NO_CONTENT, "{:?}", policy.body);
    assert_eq!(&granted.body[..], b"data");
    assert_eq!(deleted.status, StatusCode::NO_CONTENT, "{:?}", deleted.body);
    assert_eq!(revoked.error_code().as_deref(), Some("AccessDenied"));
}

// unverified: a bucket policy naming the account only delegates to the account's identity policies (controller ruling; research 5 infers a grant)
#[tokio::test]
async fn user_account_principal_only_delegates() {
    let t = case("user_account_principal_only_delegates").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let user = t.fresh_user().await;
    let granted_user = t
        .user_with_policy(Some(&allow(
            r#""s3:GetObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
        )))
        .await;
    let policy = put_bucket_policy(
        &t,
        &bucket,
        &bucket_policy(
            "Allow",
            &format!(r#"{{"AWS":"arn:aws:iam::{}:root"}}"#, t.account_id),
            "s3:GetObject",
            &format!("arn:aws:s3:::{bucket}/*"),
        ),
    )
    .await;
    let object = format!("/{bucket}/k");
    let with_identity = expect(
        &t,
        &t.raw_as(&granted_user.creds),
        Method::GET,
        &object,
        StatusCode::OK,
    )
    .await;
    let account_only = expect(
        &t,
        &t.raw_as(&user.creds),
        Method::GET,
        &object,
        StatusCode::FORBIDDEN,
    )
    .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&granted_user.name).await;

    assert_eq!(policy.status, StatusCode::NO_CONTENT, "{:?}", policy.body);
    assert_eq!(account_only.error_code().as_deref(), Some("AccessDenied"));
    assert_eq!(&with_identity.body[..], b"data");
}

// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html
#[tokio::test]
async fn explicit_deny_overrides_for_user() {
    let t = case("explicit_deny_overrides_for_user").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "secret/a", b"secret").await;
    put(&t, &bucket, "open/a", b"open").await;
    let user = t.user_with_policy(Some(&allow(r#""s3:*""#, "*"))).await;
    let denier = t
        .user_with_policy(Some(
            &[
                statement(
                    "Deny",
                    r#""s3:GetObject""#,
                    &format!("arn:aws:s3:::{bucket}/*"),
                    "",
                ),
                allow(r#""s3:ListBucket""#, &format!("arn:aws:s3:::{bucket}")),
            ]
            .join(","),
        ))
        .await;
    let policy = put_bucket_policy(
        &t,
        &bucket,
        &format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Deny","Principal":{{"AWS":"{}"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/secret/*"}},{{"Effect":"Allow","Principal":{{"AWS":"{}"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/*"}}]}}"#,
            user_arn(&t, &user.name),
            user_arn(&t, &denier.name)
        ),
    )
    .await;
    let raw = t.raw_as(&user.creds);
    let open = expect(
        &t,
        &raw,
        Method::GET,
        &format!("/{bucket}/open/a"),
        StatusCode::OK,
    )
    .await;
    let secret = expect(
        &t,
        &raw,
        Method::GET,
        &format!("/{bucket}/secret/a"),
        StatusCode::FORBIDDEN,
    )
    .await;
    let denier_raw = t.raw_as(&denier.creds);
    let in_effect = expect(
        &t,
        &denier_raw,
        Method::GET,
        &format!("/{bucket}?list-type=2"),
        StatusCode::OK,
    )
    .await;
    let identity_deny = expect(
        &t,
        &denier_raw,
        Method::GET,
        &format!("/{bucket}/open/a"),
        StatusCode::FORBIDDEN,
    )
    .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&denier.name).await;

    assert_eq!(policy.status, StatusCode::NO_CONTENT, "{:?}", policy.body);
    assert_eq!(&open.body[..], b"open");
    assert_eq!(secret.error_code().as_deref(), Some("AccessDenied"));
    assert_eq!(in_effect.status, StatusCode::OK, "{:?}", in_effect.body);
    assert_eq!(identity_deny.error_code().as_deref(), Some("AccessDenied"));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
#[tokio::test]
async fn user_missing_key_404_needs_list_bucket() {
    let t = case("user_missing_key_404_needs_list_bucket").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let reads = allow(
        r#"["s3:GetObject","s3:GetObjectTagging","s3:GetObjectAttributes"]"#,
        &format!("arn:aws:s3:::{bucket}/*"),
    );
    let user = t.user_with_policy(Some(&reads)).await;
    let lister = t
        .user_with_policy(Some(
            &[
                reads.clone(),
                allow(r#""s3:ListBucket""#, &format!("arn:aws:s3:::{bucket}")),
            ]
            .join(","),
        ))
        .await;
    let nope = format!("/{bucket}/nope");
    let reads_of = |raw: &RawClient| -> Vec<(&'static str, RawRequest)> {
        vec![
            ("GET", raw.request(Method::GET, &nope)),
            ("HEAD", raw.request(Method::HEAD, &nope)),
            (
                "tagging",
                raw.request(Method::GET, &format!("{nope}?tagging")),
            ),
            (
                "attributes",
                raw.request(Method::GET, &format!("{nope}?attributes"))
                    .header("x-amz-object-attributes", "ETag"),
            ),
        ]
    };
    let raw = t.raw_as(&user.creds);
    let ready = expect(
        &t,
        &raw,
        Method::GET,
        &format!("/{bucket}/k"),
        StatusCode::OK,
    )
    .await;
    let mut hidden = Vec::new();
    for (what, req) in reads_of(&raw) {
        hidden.push((what, req.send().await));
    }
    let lister_raw = t.raw_as(&lister.creds);
    let listable = expect(&t, &lister_raw, Method::GET, &nope, StatusCode::NOT_FOUND).await;
    let mut shown = Vec::new();
    for (what, req) in reads_of(&lister_raw) {
        shown.push((what, req.send().await));
    }
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&lister.name).await;

    assert_eq!(ready.status, StatusCode::OK, "{:?}", ready.body);
    assert_eq!(
        listable.status,
        StatusCode::NOT_FOUND,
        "{:?}",
        listable.body
    );
    for (what, resp) in &hidden {
        assert!(denied(resp), "{what}: {} {:?}", resp.status, resp.body);
    }
    for (what, resp) in &shown {
        assert_eq!(
            resp.status,
            StatusCode::NOT_FOUND,
            "{what}: {:?}",
            resp.body
        );
        if !resp.body.is_empty() {
            assert_eq!(resp.error_code().as_deref(), Some("NoSuchKey"), "{what}");
        }
    }
}

// unverified: GetObjectTagging of a key whose latest version is a delete marker is 403 AccessDenied, with no delete-marker headers, for a caller without s3:ListBucket (the GetObject rule, research 11); with s3:ListBucket it is the 405 AWS run 2 showed to the bucket owner
#[tokio::test]
async fn delete_marker_tagging_needs_list_bucket() {
    let t = case("delete_marker_tagging_needs_list_bucket").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"data").await;
    put(&t, &bucket, "live", b"data").await;
    t.raw()
        .request(Method::DELETE, &format!("/{bucket}/k"))
        .send()
        .await;
    let reads = allow(
        r#"["s3:GetObject","s3:GetObjectTagging"]"#,
        &format!("arn:aws:s3:::{bucket}/*"),
    );
    let user = t.user_with_policy(Some(&reads)).await;
    let lister = t
        .user_with_policy(Some(
            &[
                reads.clone(),
                allow(r#""s3:ListBucket""#, &format!("arn:aws:s3:::{bucket}")),
            ]
            .join(","),
        ))
        .await;
    let tagging = format!("/{bucket}/k?tagging");
    let lister_raw = t.raw_as(&lister.creds);
    let shown = expect(
        &t,
        &lister_raw,
        Method::GET,
        &tagging,
        StatusCode::METHOD_NOT_ALLOWED,
    )
    .await;
    let raw = t.raw_as(&user.creds);
    let ready = expect(
        &t,
        &raw,
        Method::GET,
        &format!("/{bucket}/live?tagging"),
        StatusCode::OK,
    )
    .await;
    let hidden = raw.request(Method::GET, &tagging).send().await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&lister.name).await;

    assert_eq!(ready.status, StatusCode::OK, "{:?}", ready.body);
    assert_eq!(
        shown.status,
        StatusCode::METHOD_NOT_ALLOWED,
        "{:?}",
        shown.body
    );
    assert_eq!(shown.header("x-amz-delete-marker"), Some("true"));
    assert!(denied(&hidden), "{} {:?}", hidden.status, hidden.body);
    for name in ["x-amz-delete-marker", "x-amz-version-id", "last-modified"] {
        assert_eq!(hidden.header(name), None, "{name}");
    }
}

// unverified: PutObjectTagging of a key whose latest version is a delete marker is 403 AccessDenied, with no delete-marker headers, for a caller without s3:ListBucket; with s3:ListBucket it is the 405 AWS run 3 showed to the bucket owner
#[tokio::test]
async fn delete_marker_put_tagging_needs_list_bucket() {
    let t = case("delete_marker_put_tagging_needs_list_bucket").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"data").await;
    put(&t, &bucket, "live", b"data").await;
    t.raw()
        .request(Method::DELETE, &format!("/{bucket}/k"))
        .send()
        .await;
    let writes = allow(
        r#"["s3:PutObject","s3:PutObjectTagging"]"#,
        &format!("arn:aws:s3:::{bucket}/*"),
    );
    let user = t.user_with_policy(Some(&writes)).await;
    let lister = t
        .user_with_policy(Some(
            &[
                writes.clone(),
                allow(r#""s3:ListBucket""#, &format!("arn:aws:s3:::{bucket}")),
            ]
            .join(","),
        ))
        .await;
    let body = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";
    let md5 = BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5);
    let put_tagging = |raw: &RawClient, key: &str| {
        raw.request(Method::PUT, &format!("/{bucket}/{key}?tagging"))
            .header("content-md5", &md5)
            .body(body)
    };
    let lister_raw = t.raw_as(&lister.creds);
    let shown = until(
        &t,
        || put_tagging(&lister_raw, "k"),
        |r| r.status == StatusCode::METHOD_NOT_ALLOWED,
    )
    .await;
    let raw = t.raw_as(&user.creds);
    let ready = until(
        &t,
        || put_tagging(&raw, "live"),
        |r| r.status == StatusCode::OK,
    )
    .await;
    let hidden = put_tagging(&raw, "k").send().await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&lister.name).await;

    assert_eq!(ready.status, StatusCode::OK, "{:?}", ready.body);
    assert_eq!(
        shown.status,
        StatusCode::METHOD_NOT_ALLOWED,
        "{:?}",
        shown.body
    );
    assert_eq!(shown.header("x-amz-delete-marker"), Some("true"));
    assert!(denied(&hidden), "{} {:?}", hidden.status, hidden.body);
    for name in ["x-amz-delete-marker", "x-amz-version-id", "last-modified"] {
        assert_eq!(hidden.header(name), None, "{name}");
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
#[tokio::test]
async fn version_actions_are_separate() {
    let t = case("version_actions_are_separate").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let v2 = put_version(&t, &bucket, "k", b"two").await;
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let base = allow(
        r#"["s3:GetObject","s3:DeleteObject","s3:GetObjectTagging"]"#,
        &objects,
    );
    let user = t.user_with_policy(Some(&base)).await;
    let version_reader = t
        .user_with_policy(Some(
            &[
                base,
                statement(
                    "Allow",
                    r#""s3:GetObjectVersion""#,
                    &objects,
                    &format!(r#"{{"StringEquals":{{"s3:VersionId":"{v1}"}}}}"#),
                ),
            ]
            .join(","),
        ))
        .await;
    let raw = t.raw_as(&user.creds);
    let object = format!("/{bucket}/k");
    let latest = expect(&t, &raw, Method::GET, &object, StatusCode::OK).await;
    let get_v1 = raw
        .request(Method::GET, &format!("{object}?versionId={v1}"))
        .send()
        .await;
    let delete_v1 = raw
        .request(Method::DELETE, &format!("{object}?versionId={v1}"))
        .send()
        .await;
    let tagging_v1 = raw
        .request(Method::GET, &format!("{object}?tagging&versionId={v1}"))
        .send()
        .await;
    let put_tagging_v1 = raw
        .request(Method::PUT, &format!("{object}?tagging&versionId={v1}"))
        .body(
            r#"<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>"#,
        )
        .send()
        .await;
    let listed = all_versions(&t, &bucket).await;
    let raw = t.raw_as(&version_reader.creds);
    let granted_v1 = expect(
        &t,
        &raw,
        Method::GET,
        &format!("{object}?versionId={v1}"),
        StatusCode::OK,
    )
    .await;
    let get_v2 = raw
        .request(Method::GET, &format!("{object}?versionId={v2}"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&version_reader.name).await;

    assert_eq!(&latest.body[..], b"two");
    for (what, resp) in [
        ("GET V1", &get_v1),
        ("DELETE V1", &delete_v1),
        ("tagging V1", &tagging_v1),
        ("put tagging V1", &put_tagging_v1),
        ("GET V2 under a V1 condition", &get_v2),
    ] {
        assert!(denied(resp), "{what}: {} {:?}", resp.status, resp.body);
    }
    assert!(
        listed.iter().any(|v| v.version_id == v1),
        "V1 still listed: {listed:?}"
    );
    assert_eq!(&granted_v1.body[..], b"one");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
#[tokio::test]
async fn write_sub_permissions() {
    let t = case("write_sub_permissions").await;
    let bucket = t.fresh_bucket().await;
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let base = allow(r#"["s3:PutObject","s3:GetObject"]"#, &objects);
    let with_tagging = [base.clone(), allow(r#""s3:PutObjectTagging""#, &objects)].join(",");
    let with_tag_read = [
        with_tagging.clone(),
        allow(r#""s3:GetObjectTagging""#, &objects),
    ]
    .join(",");
    let classed_only = statement(
        "Allow",
        r#""s3:PutObject""#,
        &objects,
        r#"{"StringEquals":{"s3:x-amz-storage-class":"STANDARD_IA"}}"#,
    );
    let user = t.user_with_policy(Some(&base)).await;
    let tagger = t.user_with_policy(Some(&with_tagging)).await;
    let tag_reader = t.user_with_policy(Some(&with_tag_read)).await;
    let classer = t.user_with_policy(Some(&classed_only)).await;
    let tagged_put = |raw: &RawClient| {
        raw.request(Method::PUT, &format!("/{bucket}/tagged"))
            .header("x-amz-tagging", "a=1")
            .body("t")
    };
    let tagged_upload = |raw: &RawClient| {
        raw.request(Method::POST, &format!("/{bucket}/upload?uploads"))
            .header("x-amz-tagging", "a=1")
    };
    let raw = t.raw_as(&user.creds);
    let plain = until(
        &t,
        || {
            raw.request(Method::PUT, &format!("/{bucket}/plain"))
                .body("p")
        },
        is(StatusCode::OK),
    )
    .await;
    let tagged_without = tagged_put(&raw).send().await;
    let upload_without = tagged_upload(&raw).send().await;
    let tagger_raw = t.raw_as(&tagger.creds);
    let tagged_with = until(&t, || tagged_put(&tagger_raw), is(StatusCode::OK)).await;
    let upload_with = tagged_upload(&tagger_raw).send().await;
    let count_hidden = tagger_raw
        .request(Method::GET, &format!("/{bucket}/tagged"))
        .send()
        .await;
    let reader_raw = t.raw_as(&tag_reader.creds);
    let count_shown = until(
        &t,
        || reader_raw.request(Method::GET, &format!("/{bucket}/tagged")),
        |r| r.header("x-amz-tagging-count").is_some(),
    )
    .await;
    let classer_raw = t.raw_as(&classer.creds);
    let classed = |class: Option<&'static str>| {
        let req = classer_raw
            .request(Method::PUT, &format!("/{bucket}/classed"))
            .body("c");
        match class {
            Some(class) => req.header("x-amz-storage-class", class),
            None => req,
        }
    };
    let standard_ia = until(&t, || classed(Some("STANDARD_IA")), is(StatusCode::OK)).await;
    let glacier = classed(Some("GLACIER")).send().await;
    let no_class = classed(None).send().await;
    t.destroy_bucket(&bucket).await;
    for name in [&user.name, &tagger.name, &tag_reader.name, &classer.name] {
        t.destroy_user(name).await;
    }

    assert_eq!(plain.status, StatusCode::OK);
    assert!(denied(&tagged_without), "{:?}", tagged_without.body);
    assert!(denied(&upload_without), "{:?}", upload_without.body);
    assert_eq!(tagged_with.status, StatusCode::OK);
    assert_eq!(upload_with.status, StatusCode::OK, "{:?}", upload_with.body);
    assert_eq!(count_hidden.status, StatusCode::OK);
    assert_eq!(count_hidden.header("x-amz-tagging-count"), None);
    assert_eq!(count_shown.header("x-amz-tagging-count"), Some("1"));
    assert_eq!(standard_ia.status, StatusCode::OK, "{:?}", standard_ia.body);
    assert!(denied(&glacier), "GLACIER: {:?}", glacier.body);
    assert!(denied(&no_class), "no class: {:?}", no_class.body);
}

type Outcome = Result<(), Failure>;

fn done<T>(r: Result<T, Failure>) -> Outcome {
    r.map(|_| ())
}

fn sdk_denied(o: &Outcome) -> bool {
    matches!(o, Err(f) if f.status == Some(403) && f.code.as_deref().is_none_or(|c| c == "AccessDenied"))
}

const NO_SUCH_UPLOAD: &str = "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.";

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html (the initiator may list the parts of its upload)
// unverified: only an IAM user's long-term key is exempt as initiator, and only such a caller gets NoSuchUpload for a missing upload before the denial (role sessions, GetSessionToken credentials and session-policy callers keep the 403); a user deleted and recreated under the same name is the initiator of the old user's uploads
// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
// source: observed on AWS 2026-11-30 run 3 (200: ListParts by the upload's initiator without s3:ListMultipartUploadParts)
// source: observed on AWS 2026-12-01 run 4 (404 NoSuchUpload: ListParts of a missing upload by an IAM user without s3:ListMultipartUploadParts)
// source: observed on AWS 2026-12-02 run 5 (403 AccessDenied: ListParts without s3:ListMultipartUploadParts of another caller's upload)
#[tokio::test]
async fn bucket_level_actions_for_user() {
    use aws_sdk_s3::Client;

    fn tag_set(value: &str) -> Tagging {
        Tagging::builder()
            .tag_set(Tag::builder().key("k").value(value).build().unwrap())
            .build()
            .unwrap()
    }
    async fn list_buckets(s3: &Client) -> Outcome {
        done(s3_outcome(s3.list_buckets().send().await))
    }
    async fn get_location(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(s3.get_bucket_location().bucket(b).send().await))
    }
    async fn get_versioning(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(
            s3.get_bucket_versioning().bucket(b).send().await,
        ))
    }
    async fn enable_versioning(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(
            s3.put_bucket_versioning()
                .bucket(b)
                .versioning_configuration(
                    VersioningConfiguration::builder()
                        .status(BucketVersioningStatus::Enabled)
                        .build(),
                )
                .send()
                .await,
        ))
    }
    async fn get_tags(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(s3.get_bucket_tagging().bucket(b).send().await))
    }
    async fn put_tags(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(
            s3.put_bucket_tagging()
                .bucket(b)
                .tagging(tag_set("w"))
                .send()
                .await,
        ))
    }
    async fn delete_tags(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(
            s3.delete_bucket_tagging().bucket(b).send().await,
        ))
    }
    async fn list_uploads(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(
            s3.list_multipart_uploads().bucket(b).send().await,
        ))
    }
    async fn create(s3: &Client, b: &str, key: &str) -> Result<String, Failure> {
        s3_outcome(s3.create_multipart_upload().bucket(b).key(key).send().await)
            .map(|out| out.upload_id().unwrap_or_default().to_owned())
    }
    async fn list_parts(s3: &Client, b: &str, id: &str) -> Outcome {
        done(s3_outcome(
            s3.list_parts()
                .bucket(b)
                .key("open")
                .upload_id(id)
                .send()
                .await,
        ))
    }
    async fn abort(s3: &Client, b: &str, id: &str) -> Outcome {
        done(s3_outcome(
            s3.abort_multipart_upload()
                .bucket(b)
                .key("open")
                .upload_id(id)
                .send()
                .await,
        ))
    }
    async fn get_policy(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(s3.get_bucket_policy().bucket(b).send().await))
    }
    async fn get_pab(s3: &Client, b: &str) -> Outcome {
        done(s3_outcome(
            s3.get_public_access_block().bucket(b).send().await,
        ))
    }

    let t = case("bucket_level_actions_for_user").await;
    let bucket = t.fresh_bucket().await;
    let root_tags = done(s3_outcome(
        t.client
            .put_bucket_tagging()
            .bucket(&bucket)
            .tagging(tag_set("v"))
            .send()
            .await,
    ));
    let bucket_arn = format!("arn:aws:s3:::{bucket}");
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let grants = |list: &[(&str, &str)]| {
        list.iter()
            .map(|(action, resource)| allow(&format!(r#""{action}""#), resource))
            .collect::<Vec<_>>()
            .join(",")
    };
    let user_a = t
        .user_with_policy(Some(&grants(&[
            ("s3:ListAllMyBuckets", "*"),
            ("s3:GetBucketVersioning", &bucket_arn),
            ("s3:GetBucketTagging", &bucket_arn),
            ("s3:ListBucketMultipartUploads", &bucket_arn),
            ("s3:ListMultipartUploadParts", &objects),
            ("s3:GetBucketPolicy", &bucket_arn),
        ])))
        .await;
    let user_b = t
        .user_with_policy(Some(&grants(&[
            ("s3:GetBucketLocation", &bucket_arn),
            ("s3:PutBucketVersioning", &bucket_arn),
            ("s3:PutBucketTagging", &bucket_arn),
            ("s3:AbortMultipartUpload", &objects),
            ("s3:GetBucketPublicAccessBlock", &bucket_arn),
            ("s3:PutObject", &objects),
        ])))
        .await;
    let (a, b) = (&t.s3_as(&user_a.creds), &t.s3_as(&user_b.creds));
    let name = bucket.as_str();
    let mut before: Vec<(&str, Outcome)> = Vec::new();
    let mut after: Vec<(&str, Outcome)> = Vec::new();

    after.push(("ListBuckets", t.settle(|| list_buckets(a)).await));
    after.push((
        "GetBucketLocation",
        t.settle(|| get_location(b, name)).await,
    ));

    before.push(("ListBuckets", list_buckets(b).await));
    before.push(("GetBucketLocation", get_location(a, name).await));
    before.push(("GetBucketVersioning", get_versioning(b, name).await));
    before.push(("PutBucketVersioning", enable_versioning(a, name).await));
    before.push(("GetBucketTagging", get_tags(b, name).await));
    before.push(("PutBucketTagging", put_tags(a, name).await));
    before.push(("DeleteBucketTagging", delete_tags(a, name).await));
    before.push(("ListMultipartUploads", list_uploads(b, name).await));
    before.push(("CreateMultipartUpload", done(create(a, name, "m").await)));
    before.push(("GetBucketPolicy", get_policy(b, name).await));
    before.push(("GetPublicAccessBlock", get_pab(a, name).await));

    after.push((
        "GetBucketVersioning",
        t.settle(|| get_versioning(a, name)).await,
    ));
    after.push((
        "PutBucketVersioning",
        t.settle(|| enable_versioning(b, name)).await,
    ));
    after.push(("GetBucketTagging", t.settle(|| get_tags(a, name)).await));
    after.push(("PutBucketTagging", t.settle(|| put_tags(b, name)).await));
    after.push((
        "DeleteBucketTagging",
        t.settle(|| delete_tags(b, name)).await,
    ));
    after.push((
        "ListMultipartUploads",
        t.settle(|| list_uploads(a, name)).await,
    ));

    let upload_id = t.settle(|| create(b, name, "m")).await;
    let part = match &upload_id {
        Ok(id) => s3_outcome(
            b.upload_part()
                .bucket(name)
                .key("m")
                .upload_id(id)
                .part_number(1)
                .body(ByteStream::from_static(b"part"))
                .send()
                .await,
        )
        .map(|out| out.e_tag().unwrap_or_default().to_owned()),
        Err(e) => Err(e.clone()),
    };
    let completed = match (&upload_id, &part) {
        (Ok(id), Ok(etag)) => done(s3_outcome(
            b.complete_multipart_upload()
                .bucket(name)
                .key("m")
                .upload_id(id)
                .multipart_upload(
                    CompletedMultipartUpload::builder()
                        .parts(CompletedPart::builder().part_number(1).e_tag(etag).build())
                        .build(),
                )
                .send()
                .await,
        )),
        (Err(e), _) | (_, Err(e)) => Err(e.clone()),
    };
    after.push(("CreateMultipartUpload", done(upload_id)));
    after.push(("UploadPart", done(part)));
    after.push(("CompleteMultipartUpload", completed));

    let open_id = t.settle(|| create(b, name, "open")).await;
    let open = open_id.as_deref().unwrap_or_default();
    let foreign_id = create(&t.client, name, "open").await;
    let foreign = foreign_id.as_deref().unwrap_or_default();
    before.push(("ListParts", list_parts(b, name, foreign).await));
    let missing_upload = list_parts(b, name, "missing").await;
    let by_initiator = list_parts(b, name, open).await;
    after.push(("ListParts", t.settle(|| list_parts(a, name, open)).await));
    before.push(("AbortMultipartUpload", abort(a, name, open).await));
    after.push((
        "AbortMultipartUpload",
        t.settle(|| abort(b, name, open)).await,
    ));

    let no_policy = t
        .settle(|| async {
            match get_policy(a, name).await {
                Err(f) if f.is(404, "NoSuchBucketPolicy") => Ok(()),
                other => Err(other),
            }
        })
        .await;
    after.push(("GetPublicAccessBlock", t.settle(|| get_pab(b, name)).await));

    let versioning = s3_outcome(t.client.get_bucket_versioning().bucket(name).send().await);
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user_a.name).await;
    t.destroy_user(&user_b.name).await;

    root_tags.expect("root PutBucketTagging");
    for (what, outcome) in &before {
        assert!(sdk_denied(outcome), "{what} without its grant: {outcome:?}");
    }
    for (what, outcome) in &after {
        assert!(outcome.is_ok(), "{what} with its grant: {outcome:?}");
    }
    assert_eq!(
        missing_upload,
        Err(Failure {
            status: Some(404),
            code: Some("NoSuchUpload".to_owned()),
            message: Some(NO_SUCH_UPLOAD.to_owned()),
        }),
        "ListParts of a missing upload without its grant"
    );
    open_id.expect("second CreateMultipartUpload");
    foreign_id.expect("CreateMultipartUpload by another caller");
    assert!(
        by_initiator.is_ok(),
        "ListParts by the upload's initiator without the grant: {by_initiator:?}"
    );
    no_policy.expect("GetBucketPolicy answering NoSuchBucketPolicy");
    assert_eq!(
        versioning.expect("root GetBucketVersioning").status(),
        Some(&BucketVersioningStatus::Enabled)
    );
}

// unverified: a deleted access key answers 403 InvalidAccessKeyId (on AWS after propagation)
#[tokio::test]
async fn deleted_access_key_stops_working() {
    let t = case("deleted_access_key_stops_working").await;
    let user = t
        .user_with_policy(Some(&allow(r#""s3:ListAllMyBuckets""#, "*")))
        .await;
    let raw = t.raw_as(&user.creds);
    let before = expect(&t, &raw, Method::GET, "/", StatusCode::OK).await;
    let deleted = t
        .iam
        .delete_access_key()
        .user_name(&user.name)
        .access_key_id(&user.creds.access_key)
        .send()
        .await;
    let after = until_change(
        &t,
        || raw.request(Method::GET, "/"),
        |r| r.error_code().as_deref() == Some("InvalidAccessKeyId"),
    )
    .await;
    t.destroy_user(&user.name).await;

    assert_eq!(before.status, StatusCode::OK, "{:?}", before.body);
    deleted.expect("DeleteAccessKey");
    assert_eq!(after.status, StatusCode::FORBIDDEN, "{:?}", after.body);
    assert_eq!(after.error_code().as_deref(), Some("InvalidAccessKeyId"));
}

/// `attempt()` through `Target::settle` until `ok` holds; the last outcome either way.
async fn settled<T, Fut: Future<Output = Result<T, Failure>>>(
    t: &Target,
    attempt: impl Fn() -> Fut,
    ok: impl Fn(&Result<T, Failure>) -> bool,
) -> Result<T, Failure> {
    let settled = t
        .settle(|| {
            let fut = attempt();
            let ok = &ok;
            async move {
                let r = fut.await;
                if ok(&r) { Ok(r) } else { Err(r) }
            }
        })
        .await;
    match settled {
        Ok(r) | Err(r) => r,
    }
}

/// `settled` through `Target::settle_change`, for a change to a policy already evaluated for
/// this caller.
async fn settled_change<T, Fut: Future<Output = Result<T, Failure>>>(
    t: &Target,
    attempt: impl Fn() -> Fut,
    ok: impl Fn(&Result<T, Failure>) -> bool,
) -> Result<T, Failure> {
    let settled = t
        .settle_change(|| {
            let fut = attempt();
            let ok = &ok;
            async move {
                let r = fut.await;
                if ok(&r) { Ok(r) } else { Err(r) }
            }
        })
        .await;
    match settled {
        Ok(r) | Err(r) => r,
    }
}

/// A DeleteObjects answer: `(Key, VersionId, DeleteMarker)` of each `Deleted` and
/// `(Key, VersionId, Code, Message)` of each `Error`, each sorted (AWS reports the entries in no
/// fixed order).
#[derive(Debug, Default, PartialEq)]
struct DeleteReport {
    deleted: Vec<(String, Option<String>, bool)>,
    errors: Vec<(String, Option<String>, String, String)>,
}

/// The kind of policy AWS's `AccessDenied` message names as the reason.
#[derive(Clone, Copy)]
enum Why {
    NoIdentityAllow,
    ResourceDeny,
    IdentityDeny,
}

/// The end of AWS's `AccessDenied` message: why `action` was refused.
fn denial_reason(action: &str, why: Why) -> String {
    match why {
        Why::NoIdentityAllow => {
            format!("because no identity-based policy allows the {action} action")
        }
        Why::ResourceDeny => "with an explicit deny in a resource-based policy".to_owned(),
        Why::IdentityDeny => "with an explicit deny in an identity-based policy".to_owned(),
    }
}

/// AWS's `AccessDenied` message for an IAM caller refused `action` on `resource`.
fn not_authorized(caller: &str, action: &str, resource: &str, why: Why) -> String {
    let reason = denial_reason(action, why);
    format!(
        "User: {caller} is not authorized to perform: {action} on resource: \"{resource}\" {reason}"
    )
}

/// The `Error` entry of `user` refused `action` on `bucket/key` (the resource never names the
/// version).
fn denied_entry(
    t: &Target,
    user: &str,
    bucket: &str,
    (key, version_id): (&str, Option<&str>),
    action: &str,
    why: Why,
) -> (String, Option<String>, String, String) {
    (
        key.to_owned(),
        version_id.map(str::to_owned),
        "AccessDenied".to_owned(),
        not_authorized(
            &user_arn(t, user),
            action,
            &format!("arn:aws:s3:::{bucket}/{key}"),
            why,
        ),
    )
}

const DELETE: &str = "s3:DeleteObject";
const DELETE_VERSION: &str = "s3:DeleteObjectVersion";

fn deleted_entry(key: &str) -> (String, Option<String>, bool) {
    (key.to_owned(), None, false)
}

async fn delete_entries(
    s3: &aws_sdk_s3::Client,
    bucket: &str,
    entries: &[(&str, Option<&str>)],
    quiet: bool,
) -> Result<DeleteReport, Failure> {
    let objects = entries
        .iter()
        .map(|(key, version_id)| {
            ObjectIdentifier::builder()
                .key(*key)
                .set_version_id(version_id.map(str::to_owned))
                .build()
                .unwrap()
        })
        .collect();
    let out = s3_outcome(
        s3.delete_objects()
            .bucket(bucket)
            .delete(
                Delete::builder()
                    .set_objects(Some(objects))
                    .quiet(quiet)
                    .build()
                    .unwrap(),
            )
            .send()
            .await,
    )?;
    let mut report = DeleteReport {
        deleted: out
            .deleted()
            .iter()
            .map(|d| {
                (
                    d.key().unwrap_or_default().to_owned(),
                    d.version_id().map(str::to_owned),
                    d.delete_marker().unwrap_or(false),
                )
            })
            .collect(),
        errors: out
            .errors()
            .iter()
            .map(|e| {
                (
                    e.key().unwrap_or_default().to_owned(),
                    e.version_id().map(str::to_owned),
                    e.code().unwrap_or_default().to_owned(),
                    e.message().unwrap_or_default().to_owned(),
                )
            })
            .collect(),
    };
    report.deleted.sort();
    report.errors.sort();
    Ok(report)
}

/// Whether root still finds `key` in `bucket`.
async fn exists(t: &Target, bucket: &str, key: &str) -> bool {
    t.client
        .head_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .is_ok()
}

// unverified: a denied entry is not deleted; a Quiet answer lists only the denied entries
// source: observed on AWS 2026-11-30 run 2 (200 AccessDenied)
#[tokio::test]
async fn delete_objects_denies_per_key() {
    let t = case("delete_objects_denies_per_key").await;
    let bucket = t.fresh_bucket().await;
    for key in ["a/1", "a/2", "a/3", "b/1", "b/2"] {
        put(&t, &bucket, key, b"data").await;
    }
    let user = t
        .user_with_policy(Some(&allow(
            r#""s3:DeleteObject""#,
            &format!("arn:aws:s3:::{bucket}/a/*"),
        )))
        .await;
    let s3 = t.s3_as(&user.creds);
    let mixed = settled(
        &t,
        || {
            delete_entries(
                &s3,
                &bucket,
                &[
                    ("a/1", None),
                    ("b/1", None),
                    ("a/2", None),
                    ("a/nope", None),
                    ("b/nope", None),
                ],
                false,
            )
        },
        |r| matches!(r, Ok(report) if report.errors.len() == 2),
    )
    .await;
    let quiet = delete_entries(&s3, &bucket, &[("b/2", None), ("a/3", None)], true).await;
    let mut left = Vec::new();
    for key in ["a/1", "a/2", "a/3", "b/1", "b/2"] {
        left.push((key, exists(&t, &bucket, key).await));
    }
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(
        mixed,
        Ok(DeleteReport {
            deleted: vec![
                deleted_entry("a/1"),
                deleted_entry("a/2"),
                deleted_entry("a/nope")
            ],
            errors: vec![
                denied_entry(
                    &t,
                    &user.name,
                    &bucket,
                    ("b/1", None),
                    DELETE,
                    Why::NoIdentityAllow
                ),
                denied_entry(
                    &t,
                    &user.name,
                    &bucket,
                    ("b/nope", None),
                    DELETE,
                    Why::NoIdentityAllow
                ),
            ],
        })
    );
    assert_eq!(
        quiet,
        Ok(DeleteReport {
            deleted: vec![],
            errors: vec![denied_entry(
                &t,
                &user.name,
                &bucket,
                ("b/2", None),
                DELETE,
                Why::NoIdentityAllow
            )],
        })
    );
    assert_eq!(
        left,
        [
            ("a/1", false),
            ("a/2", false),
            ("a/3", false),
            ("b/1", true),
            ("b/2", true)
        ]
    );
}

// unverified: the denied entries are not deleted
// source: observed on AWS 2026-11-30 run 2 (200 AccessDenied)
#[tokio::test]
async fn delete_objects_all_denied_is_200() {
    let t = case("delete_objects_all_denied_is_200").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "x", b"x").await;
    put(&t, &bucket, "y", b"y").await;
    let user = t
        .user_with_policy(Some(&allow(
            r#""s3:GetObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
        )))
        .await;
    let s3 = t.s3_as(&user.creds);
    let report = settled(
        &t,
        || delete_entries(&s3, &bucket, &[("x", None), ("y", None)], false),
        Result::is_ok,
    )
    .await;
    let left = (
        exists(&t, &bucket, "x").await,
        exists(&t, &bucket, "y").await,
    );
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(
        report,
        Ok(DeleteReport {
            deleted: vec![],
            errors: vec![
                denied_entry(
                    &t,
                    &user.name,
                    &bucket,
                    ("x", None),
                    DELETE,
                    Why::NoIdentityAllow
                ),
                denied_entry(
                    &t,
                    &user.name,
                    &bucket,
                    ("y", None),
                    DELETE,
                    Why::NoIdentityAllow
                ),
            ],
        })
    );
    assert_eq!(left, (true, true));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
// source: observed on AWS 2026-11-30 run 2 (200 AccessDenied)
#[tokio::test]
async fn delete_objects_version_entries_need_their_own_action() {
    let t = case("delete_objects_version_entries_need_their_own_action").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let v2 = put_version(&t, &bucket, "k", b"two").await;
    put(&t, &bucket, "k2", b"k2").await;
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let plain = allow(r#""s3:DeleteObject""#, &objects);
    let user = t.user_with_policy(Some(&plain)).await;
    let versioner = t
        .user_with_policy(Some(
            &[plain, allow(r#""s3:DeleteObjectVersion""#, &objects)].join(","),
        ))
        .await;
    let s3 = t.s3_as(&user.creds);
    let mixed = [("k", Some(v1.as_str())), ("k2", None)];
    let version_only = [("k", Some(v1.as_str()))];
    let without = settled(
        &t,
        || delete_entries(&s3, &bucket, &mixed, false),
        |r| matches!(r, Ok(report) if report.deleted.len() == 1),
    )
    .await;
    let versioner_s3 = t.s3_as(&versioner.creds);
    let with = settled(
        &t,
        || delete_entries(&versioner_s3, &bucket, &version_only, false),
        |r| matches!(r, Ok(report) if report.errors.is_empty()),
    )
    .await;
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&versioner.name).await;

    assert_eq!(
        without,
        Ok(DeleteReport {
            deleted: vec![("k2".to_owned(), None, true)],
            errors: vec![denied_entry(
                &t,
                &user.name,
                &bucket,
                ("k", Some(&v1)),
                DELETE_VERSION,
                Why::NoIdentityAllow
            )],
        })
    );
    assert_eq!(
        with,
        Ok(DeleteReport {
            deleted: vec![("k".to_owned(), Some(v1.clone()), false)],
            errors: vec![],
        })
    );
    let of_k: Vec<&str> = listed
        .iter()
        .filter(|v| v.key == "k")
        .map(|v| v.version_id.as_str())
        .collect();
    assert_eq!(of_k, [v2.as_str()]);
    assert!(
        listed.iter().any(|v| v.key == "k2" && v.is_delete_marker),
        "k2 has a delete marker: {listed:?}"
    );
}

fn delete_xml(keys: &[&str]) -> String {
    let objects: String = keys
        .iter()
        .map(|k| format!("<Object><Key>{k}</Key></Object>"))
        .collect();
    format!("<Delete>{objects}</Delete>")
}

/// `Deleted/Key` and `(Error/Key, Error/Code)` of a raw DeleteObjects answer.
fn delete_result(body: &[u8]) -> (Vec<String>, Vec<(String, String)>) {
    let text = std::str::from_utf8(body).unwrap_or_default();
    let Ok(doc) = roxmltree::Document::parse(text) else {
        return Default::default();
    };
    let child = |node: roxmltree::Node, name: &str| {
        node.children()
            .find(|n| n.tag_name().name() == name)
            .and_then(|n| n.text())
            .unwrap_or_default()
            .to_owned()
    };
    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    for node in doc.root_element().children() {
        match node.tag_name().name() {
            "Deleted" => deleted.push(child(node, "Key")),
            "Error" => errors.push((child(node, "Key"), child(node, "Code"))),
            _ => {}
        }
    }
    (deleted, errors)
}

// unverified: under a public grant each entry is decided on its own
// source: observed on AWS 2026-11-30 run 2 (200 AccessDenied: anonymous DeleteObjects without a bucket policy)
#[tokio::test]
async fn anonymous_delete_objects() {
    let t = case("anonymous_delete_objects").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put(&t, &bucket, "drop/x", b"x").await;
    put(&t, &bucket, "y", b"y").await;
    let anonymous_delete = |keys: &[&str]| {
        let body = delete_xml(keys);
        let md5 = BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5);
        t.raw()
            .request(Method::POST, &format!("/{bucket}?delete"))
            .header("content-md5", &md5)
            .body(body)
            .unsigned()
    };
    let no_policy = anonymous_delete(&["drop/x"]).send().await;
    let policy = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::{bucket}/drop/*"}}]}}"#
    );
    let put_policy = put_bucket_policy(&t, &bucket, &policy).await;
    let public = until(
        &t,
        || anonymous_delete(&["drop/x", "y"]),
        |r| r.status == StatusCode::OK && !delete_result(&r.body).0.is_empty(),
    )
    .await;
    let left = (
        exists(&t, &bucket, "drop/x").await,
        exists(&t, &bucket, "y").await,
    );
    t.destroy_bucket(&bucket).await;

    assert_eq!(no_policy.status, StatusCode::OK, "{:?}", no_policy.body);
    assert_eq!(
        delete_result(&no_policy.body),
        (
            vec![],
            vec![("drop/x".to_owned(), "AccessDenied".to_owned())]
        )
    );
    assert!(
        String::from_utf8_lossy(&no_policy.body).contains("<Message>Access Denied</Message>"),
        "{:?}",
        no_policy.body
    );
    assert_eq!(
        put_policy.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        put_policy.body
    );
    assert_eq!(public.status, StatusCode::OK, "{:?}", public.body);
    assert_eq!(
        delete_result(&public.body),
        (
            vec!["drop/x".to_owned()],
            vec![("y".to_owned(), "AccessDenied".to_owned())]
        )
    );
    assert_eq!(left, (false, true));
}

/// CopyObject of `source` (`<bucket>/<key>[?versionId=…]`) to `bucket/key` as `s3`.
async fn copy(
    s3: &aws_sdk_s3::Client,
    source: &str,
    bucket: &str,
    key: &str,
    tagging: Option<TaggingDirective>,
) -> Result<(), Failure> {
    done(s3_outcome(
        s3.copy_object()
            .copy_source(source)
            .bucket(bucket)
            .key(key)
            .set_tagging_directive(tagging)
            .send()
            .await,
    ))
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
// source: observed on AWS 2026-12-02 run 6 (200: CopyObject by a user whose s3:GetObject on the source comes only from a bucket-policy statement naming its ARN, once a direct GET by that user succeeded; runs 3-5 refused it within 60 s of PutBucketPolicy: propagation)
// source: observed on AWS 2026-12-03 (run 9), 2026-12-07 (run 10), 2026-12-07 (run 11) and 2026-12-07 (run 12) (200: direct GET, and 403 AccessDenied "…because no identity-based policy allows the s3:GetObject action": CopyObject, both by a user whose s3:GetObject on the source comes only from a bucket-policy statement naming its user ARN; Mucket answers both 200)
// source: observed on AWS 2026-12-07 (run 11) (direct GET and CopyObject by that user: 403 AccessDenied both under a bucket policy whose Principal is the account root ARN, 200 both under Principal * with StringEquals aws:PrincipalArn the user; direct GET 200 with an identity-policy grant only)
// source: observed on AWS 2026-12-07 (run 12) (the grant variants and the identity-only GET, asserted on both targets, allowed rows settled, refusals single-shot, each variant the first policy of a bucket of its own: direct GET and CopyObject 403 AccessDenied both under the account root ARN Principal, 200 both under Principal * with StringEquals aws:PrincipalArn the user, 200 both with an identity-policy grant only)
// unverified: the direct GET under the user-ARN grant (settled, asserted on Mucket only, an AWS-PROBE line on AWS): runs 6 to 8 answered the user-ARN grant inconsistently (run 6 200 once a direct GET succeeded, run 7 403 AccessDenied on the direct GET after 60 s of settling, run 8 403 AccessDenied "…because no identity-based policy allows the s3:GetObject action" on the direct GET after 300 s), the same user having been refused a copy of that source earlier in the test; the copy under that grant stays an AWS-PROBE line (Mucket: 200, asserted on Mucket only, deviation copy-source-bucket-policy-grant); the Deny rows also pass on AWS when the grant never took effect, so they show Deny precedence only in a run whose direct GET under the grant answered 200 (runs 9 to 12 did)
#[tokio::test]
async fn copy_requires_read_on_source() {
    let t = case("copy_requires_read_on_source").await;
    let src = versioned_bucket(&t).await;
    let dst = t.fresh_bucket().await;
    let v1 = put_version(&t, &src, "k", b"one").await;
    put_version(&t, &src, "k", b"two").await;
    let write = allow(r#""s3:PutObject""#, &format!("arn:aws:s3:::{dst}/*"));
    let src_objects = format!("arn:aws:s3:::{src}/*");
    let user = t.user_with_policy(Some(&write)).await;
    let reader = t
        .user_with_policy(Some(
            &[write.clone(), allow(r#""s3:GetObject""#, &src_objects)].join(","),
        ))
        .await;
    let version_reader = t
        .user_with_policy(Some(
            &[
                write.clone(),
                allow(r#"["s3:GetObject","s3:GetObjectVersion"]"#, &src_objects),
            ]
            .join(","),
        ))
        .await;
    // Grant variants, each the first policy of a bucket of its own, put early so that they have
    // propagated by the time they are probed: the account root ARN as Principal, and Principal *
    // narrowed to the user by aws:PrincipalArn.
    let user_principal = user_arn(&t, &user.name);
    let mut variants = Vec::new();
    for (what, principal, condition) in [
        (
            "Principal the account root ARN",
            format!(r#"{{"AWS":"arn:aws:iam::{}:root"}}"#, t.account_id),
            String::new(),
        ),
        (
            "Principal * with StringEquals aws:PrincipalArn the user",
            r#""*""#.to_owned(),
            format!(r#","Condition":{{"StringEquals":{{"aws:PrincipalArn":"{user_principal}"}}}}"#),
        ),
    ] {
        let bucket = t.fresh_bucket().await;
        put(&t, &bucket, "k", b"variant").await;
        let policy = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{principal},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/*"{condition}}}]}}"#
        );
        // One attempt: no new principal, and neither policy is public for Block Public Access.
        let put_policy = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}?policy"))
            .body(policy)
            .send()
            .await;
        variants.push((what, bucket, put_policy));
    }
    let s3 = t.s3_as(&user.creds);
    let source = format!("{src}/k");
    let unreadable = settled(&t, || copy(&s3, &source, &dst, "k", None), sdk_denied).await;
    let absent = exists(&t, &dst, "k").await;
    let reader_s3 = t.s3_as(&reader.creds);
    let readable = settled(
        &t,
        || copy(&reader_s3, &source, &dst, "k", None),
        Result::is_ok,
    )
    .await;
    let versioned_source = format!("{src}/k?versionId={v1}");
    let version_without = copy(&reader_s3, &versioned_source, &dst, "v", None).await;
    let version_written = exists(&t, &dst, "v").await;
    let version_s3 = t.s3_as(&version_reader.creds);
    let version_with = settled(
        &t,
        || copy(&version_s3, &versioned_source, &dst, "v", None),
        Result::is_ok,
    )
    .await;
    let copied_v1 = get_body(&t, &dst, "v").await;

    let principal = format!(r#"{{"AWS":"{}"}}"#, user_arn(&t, &user.name));
    let grant = format!(
        r#"{{"Effect":"Allow","Principal":{principal},"Action":"s3:GetObject","Resource":"{src_objects}"}}"#
    );
    let by_bucket_policy = put_bucket_policy(
        &t,
        &src,
        &format!(r#"{{"Version":"2012-10-17","Statement":[{grant}]}}"#),
    )
    .await;
    let direct_get = || {
        let req = s3.get_object().bucket(&src).key("k");
        async move { done(s3_outcome(req.send().await)) }
    };
    // Runs 6-8 disagree on the GET (403 after 300 s in run 8); runs 9-11 GET 200, copy 403. The
    // copy is single-shot: it is the deviation's evidence.
    let direct_read = settled(&t, direct_get, Result::is_ok).await;
    let through_policy = copy(&s3, &source, &dst, "p", None).await;
    // Allowed rows are settled (a retried copy rewrites the same key); refusals are single-shot.
    let mut variant_answers = Vec::new();
    for (i, (what, bucket, put_policy)) in variants.iter().enumerate() {
        let allowed = !what.contains("root");
        let get = || {
            let req = s3.get_object().bucket(bucket).key("k");
            async move { done(s3_outcome(req.send().await)) }
        };
        let source = format!("{bucket}/k");
        let key = format!("v{i}");
        let copy_it = || copy(&s3, &source, &dst, &key, None);
        let (get, copied) = if allowed {
            (
                settled(&t, get, Result::is_ok).await,
                settled(&t, copy_it, Result::is_ok).await,
            )
        } else {
            (get().await, copy_it().await)
        };
        variant_answers.push((*what, put_policy.status, get, copied));
    }
    let identity_get = settled(
        &t,
        || {
            let req = reader_s3.get_object().bucket(&src).key("k");
            async move { done(s3_outcome(req.send().await)) }
        },
        Result::is_ok,
    )
    .await;
    let deny = format!(
        r#"{{"Effect":"Deny","Principal":{principal},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{src}/k"}}"#
    );
    let with_deny = put_bucket_policy(
        &t,
        &src,
        &format!(r#"{{"Version":"2012-10-17","Statement":[{grant},{deny}]}}"#),
    )
    .await;
    // Settled on the direct GET, which writes nothing: a copy retried while the Deny propagates
    // can succeed and write the destination.
    let direct_denied = settled_change(&t, direct_get, sdk_denied).await;
    let denied_by_policy = copy(&s3, &source, &dst, "d", None).await;
    let denied_absent = exists(&t, &dst, "d").await;
    delete_bucket_policy(&t, &src).await;
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&dst).await;
    for (_, bucket, _) in &variants {
        delete_bucket_policy(&t, bucket).await;
        t.destroy_bucket(bucket).await;
    }
    for name in [&user.name, &reader.name, &version_reader.name] {
        t.destroy_user(name).await;
    }
    if t.is_aws {
        eprintln!("AWS-PROBE: direct GET under the bucket-policy grant (settled): {direct_read:?}");
        eprintln!("AWS-PROBE: CopyObject under the bucket-policy grant: {through_policy:?}");
        for (what, put_policy, get, copied) in &variant_answers {
            eprintln!(
                "AWS-PROBE: bucket-policy grant variant, {what} (PutBucketPolicy {put_policy}): direct GET {get:?}; CopyObject {copied:?}"
            );
        }
        eprintln!(
            "AWS-PROBE: identity policy only: direct GET {identity_get:?}; CopyObject (settled) {readable:?}"
        );
    }

    assert!(sdk_denied(&unreadable), "without read: {unreadable:?}");
    assert!(!absent, "a denied copy wrote the destination");
    assert_eq!(readable, Ok(()));
    assert!(
        sdk_denied(&version_without),
        "versionId with s3:GetObject only: {version_without:?}"
    );
    assert!(
        !version_written,
        "a denied versioned copy wrote the destination"
    );
    assert_eq!(version_with, Ok(()));
    assert_eq!(copied_v1, b"one");
    assert_eq!(by_bucket_policy.status, StatusCode::NO_CONTENT);
    if !t.is_aws {
        assert_eq!(
            direct_read,
            Ok(()),
            "direct GET under the bucket-policy grant"
        );
        assert_eq!(through_policy, Ok(()));
    }
    assert_eq!(identity_get, Ok(()));
    // The root ARN delegates to the account's identity policies; aws:PrincipalArn names the user.
    let [
        (root, root_put, root_get, root_copy),
        (arn, arn_put, arn_get, arn_copy),
    ] = &variant_answers[..]
    else {
        unreachable!()
    };
    assert_eq!(*root_put, StatusCode::NO_CONTENT, "{root}");
    assert!(sdk_denied(root_get), "{root}: {root_get:?}");
    assert!(sdk_denied(root_copy), "{root}: {root_copy:?}");
    assert_eq!(*arn_put, StatusCode::NO_CONTENT, "{arn}");
    assert_eq!(*arn_get, Ok(()), "{arn}");
    assert_eq!(*arn_copy, Ok(()), "{arn}");
    assert_eq!(with_deny.status, StatusCode::NO_CONTENT);
    assert!(
        sdk_denied(&direct_denied),
        "direct GET under the bucket-policy Deny: {direct_denied:?}"
    );
    assert!(
        sdk_denied(&denied_by_policy),
        "bucket-policy Deny: {denied_by_policy:?}"
    );
    assert!(!denied_absent, "a denied copy wrote the destination");
}

// unverified: copying the source's tags (tagging directive COPY, the default) of a tagged source also needs s3:GetObjectTagging (s3:GetObjectVersionTagging with a versionId) on the source and s3:PutObjectTagging on the destination; REPLACE without x-amz-tagging and an untagged source need neither; an explicit Deny of s3:PutObjectTagging on the destination blocks both copying tags and REPLACE with x-amz-tagging; the tag checks run after the source read is authorized, so the 403 tells a caller without tag read that the source has tags
#[tokio::test]
async fn copy_of_tags_needs_tag_read_on_source() {
    let t = case("copy_of_tags_needs_tag_read_on_source").await;
    let src = versioned_bucket(&t).await;
    let dst = t.fresh_bucket().await;
    let tagged_version = t
        .client
        .put_object()
        .bucket(&src)
        .key("tagged")
        .tagging("a=1")
        .body(ByteStream::from_static(b"tagged"))
        .send()
        .await
        .expect("tagged PutObject")
        .version_id()
        .unwrap_or_default()
        .to_owned();
    put(&t, &src, "plain", b"plain").await;
    let dst_objects = format!("arn:aws:s3:::{dst}/*");
    let src_objects = format!("arn:aws:s3:::{src}/*");
    let base = [
        allow(r#""s3:PutObject""#, &dst_objects),
        allow(r#"["s3:GetObject","s3:GetObjectVersion"]"#, &src_objects),
    ]
    .join(",");
    let tag_read = allow(r#""s3:GetObjectTagging""#, &src_objects);
    let tag_write = allow(r#""s3:PutObjectTagging""#, &dst_objects);
    let version_tag_read = allow(
        r#"["s3:GetObjectTagging","s3:GetObjectVersionTagging"]"#,
        &src_objects,
    );
    let deny_tag_write = statement("Deny", r#""s3:PutObjectTagging""#, &dst_objects, "");
    let mut users = Vec::new();
    for policy in [
        vec![&base],
        vec![&base, &tag_read],
        vec![&base, &tag_write],
        vec![&base, &tag_read, &tag_write],
        vec![&base, &tag_write, &version_tag_read],
        vec![&base, &tag_read, &tag_write, &deny_tag_write],
    ] {
        let statements: Vec<&str> = policy.into_iter().map(String::as_str).collect();
        users.push(t.user_with_policy(Some(&statements.join(","))).await);
    }
    let clients: Vec<aws_sdk_s3::Client> = users.iter().map(|u| t.s3_as(&u.creds)).collect();
    let [s3, read_s3, write_s3, read_write_s3, version_s3, deny_s3] = &clients[..] else {
        unreachable!("six users")
    };
    let tagged = format!("{src}/tagged");
    let plain = format!("{src}/plain");
    let untagged = settled(&t, || copy(s3, &plain, &dst, "plain", None), Result::is_ok).await;
    let default_directive = copy(s3, &tagged, &dst, "default", None).await;
    let copy_directive = copy(s3, &tagged, &dst, "copy", Some(TaggingDirective::Copy)).await;
    let replace = copy(
        s3,
        &tagged,
        &dst,
        "replace",
        Some(TaggingDirective::Replace),
    )
    .await;
    let denied_left = (
        exists(&t, &dst, "default").await,
        exists(&t, &dst, "copy").await,
    );
    let read_only = settled(
        &t,
        || copy(read_s3, &tagged, &dst, "read-only", None),
        |r| !sdk_denied(r),
    )
    .await;
    let read_only_left = exists(&t, &dst, "read-only").await;
    let write_only = settled(
        &t,
        || copy(write_s3, &tagged, &dst, "write-only", None),
        |r| !sdk_denied(r),
    )
    .await;
    let with_tag_read = settled(
        &t,
        || copy(read_write_s3, &tagged, &dst, "default", None),
        Result::is_ok,
    )
    .await;
    let copied_tags = s3_outcome(
        t.client
            .get_object_tagging()
            .bucket(&dst)
            .key("default")
            .send()
            .await,
    )
    .map(|out| {
        out.tag_set()
            .iter()
            .map(|tag| (tag.key().to_owned(), tag.value().to_owned()))
            .collect::<Vec<_>>()
    });
    let versioned_source = format!("{src}/tagged?versionId={tagged_version}");
    let version_without = copy(read_write_s3, &versioned_source, &dst, "version", None).await;
    let version_with = settled(
        &t,
        || copy(version_s3, &versioned_source, &dst, "version", None),
        Result::is_ok,
    )
    .await;
    let deny_copy = settled(
        &t,
        || copy(deny_s3, &tagged, &dst, "deny-copy", None),
        sdk_denied,
    )
    .await;
    let deny_replace = done(s3_outcome(
        deny_s3
            .copy_object()
            .copy_source(&tagged)
            .bucket(&dst)
            .key("deny-replace")
            .tagging_directive(TaggingDirective::Replace)
            .tagging("b=2")
            .send()
            .await,
    ));
    let deny_left = (
        exists(&t, &dst, "deny-copy").await,
        exists(&t, &dst, "deny-replace").await,
    );
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&dst).await;
    for user in &users {
        t.destroy_user(&user.name).await;
    }

    assert_eq!(untagged, Ok(()));
    assert!(
        sdk_denied(&default_directive),
        "default directive: {default_directive:?}"
    );
    assert!(sdk_denied(&copy_directive), "COPY: {copy_directive:?}");
    assert_eq!(replace, Ok(()));
    assert_eq!(denied_left, (false, false));
    assert!(
        sdk_denied(&read_only),
        "tag read without tag write: {read_only:?}"
    );
    assert!(!read_only_left, "a denied copy wrote the destination");
    assert!(
        sdk_denied(&write_only),
        "tag write without tag read: {write_only:?}"
    );
    assert_eq!(with_tag_read, Ok(()));
    assert_eq!(copied_tags, Ok(vec![("a".to_owned(), "1".to_owned())]));
    assert!(
        sdk_denied(&version_without),
        "versionId without s3:GetObjectVersionTagging: {version_without:?}"
    );
    assert_eq!(version_with, Ok(()));
    assert!(sdk_denied(&deny_copy), "Deny, COPY: {deny_copy:?}");
    assert!(sdk_denied(&deny_replace), "Deny, REPLACE: {deny_replace:?}");
    assert_eq!(deny_left, (false, false));
}

// unverified: with tag read (and tag write) a copy of a tagged source onto itself also answers the self-copy 400 InvalidRequest; neither changes the object
// source: observed on AWS 2026-11-30 run 2 (400 InvalidRequest: self-copy of a tagged source without tag read)
#[tokio::test]
async fn self_copy_of_tagged_source_without_tag_read() {
    let t = case("self_copy_of_tagged_source_without_tag_read").await;
    let bucket = t.fresh_bucket().await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("tagged")
        .tagging("a=1")
        .body(ByteStream::from_static(b"tagged"))
        .send()
        .await
        .expect("tagged PutObject");
    put(&t, &bucket, "plain", b"plain").await;
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let base = allow(r#"["s3:PutObject","s3:GetObject"]"#, &objects);
    let user = t.user_with_policy(Some(&base)).await;
    let tagger = t
        .user_with_policy(Some(
            &[
                base,
                allow(r#"["s3:GetObjectTagging","s3:PutObjectTagging"]"#, &objects),
            ]
            .join(","),
        ))
        .await;
    let s3 = t.s3_as(&user.creds);
    let tagged = format!("{bucket}/tagged");
    let plain = format!("{bucket}/plain");
    let warmup = settled(
        &t,
        || copy(&s3, &plain, &bucket, "copy", None),
        Result::is_ok,
    )
    .await;
    let without_tag_read = copy(&s3, &tagged, &bucket, "tagged", None).await;
    let tagger_s3 = t.s3_as(&tagger.creds);
    let with_tag_read = settled(
        &t,
        || copy(&tagger_s3, &tagged, &bucket, "tagged", None),
        |r| !sdk_denied(r),
    )
    .await;
    let body = get_body(&t, &bucket, "tagged").await;
    let tags = s3_outcome(
        t.client
            .get_object_tagging()
            .bucket(&bucket)
            .key("tagged")
            .send()
            .await,
    )
    .map(|out| {
        out.tag_set()
            .iter()
            .map(|tag| (tag.key().to_owned(), tag.value().to_owned()))
            .collect::<Vec<_>>()
    });
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&tagger.name).await;

    assert_eq!(body, b"tagged");
    assert_eq!(tags, Ok(vec![("a".to_owned(), "1".to_owned())]));
    assert_eq!(warmup, Ok(()));
    assert!(
        matches!(&without_tag_read, Err(f) if f.is(400, "InvalidRequest")),
        "without tag read: {without_tag_read:?}"
    );
    assert!(
        matches!(&with_tag_read, Err(f) if f.is(400, "InvalidRequest")),
        "{with_tag_read:?}"
    );
}

/// The R17 Deny rows for a caller allowed both version actions on `k` but denied them by a Deny
/// conditioned on `s3:VersionId = w1`: direct GETs of w2 (control) and w1, copies of w1 and w2,
/// then DeleteObjects `[k@w1, k@w2]`.
struct VersionDenyRows {
    w1: String,
    w2: String,
    direct_w2: Outcome,
    direct_w1: Outcome,
    copy_w1: Outcome,
    copy_w2: Outcome,
    delete: Result<DeleteReport, Failure>,
}

impl VersionDenyRows {
    /// Records AWS's answers as `AWS-PROBE:` lines (R17: a refused w1 copy or entry means the key
    /// is in that request context).
    fn probe(&self, setup: &str) {
        let Self {
            w1,
            w2,
            direct_w2,
            direct_w1,
            copy_w1,
            copy_w2,
            delete,
        } = self;
        eprintln!("AWS-PROBE: R17 control, direct GET k?versionId=w2 ({setup}): {direct_w2:?}");
        eprintln!("AWS-PROBE: R17 control, direct GET k?versionId=w1 ({setup}): {direct_w1:?}");
        eprintln!(
            "AWS-PROBE: R17 copy source k?versionId=w1 ({setup}; denied = key present): {copy_w1:?}"
        );
        eprintln!("AWS-PROBE: R17 copy source k?versionId=w2 ({setup}): {copy_w2:?}");
        eprintln!(
            "AWS-PROBE: R17 DeleteObjects [k@w1, k@w2] ({setup}; k@w1 refused = key present; w1={w1}, w2={w2}): {delete:?}"
        );
    }

    /// AWS leaves `s3:VersionId` out of a copy source's and a DeleteObjects entry's request context
    /// (observed, run 5): the Deny refuses only the direct GET of w1, with the explicit-deny message
    /// of `why` (`ResourceDeny` or `IdentityDeny`).
    fn assert_aws_rows(&self, why: Why) {
        let reason = denial_reason("s3:GetObjectVersion", why);
        assert_eq!(self.direct_w2, Ok(()));
        assert!(
            matches!(&self.direct_w1, Err(f) if sdk_denied(&self.direct_w1)
                && f.message.as_deref().is_some_and(|m| m.contains(&reason))),
            "direct GET of w1: {:?}",
            self.direct_w1
        );
        assert_eq!(self.copy_w1, Ok(()), "copy of w1");
        assert_eq!(self.copy_w2, Ok(()), "copy of w2");
        let mut want = vec![
            ("k".to_owned(), Some(self.w1.clone()), false),
            ("k".to_owned(), Some(self.w2.clone()), false),
        ];
        want.sort();
        assert_eq!(
            self.delete,
            Ok(DeleteReport {
                deleted: want,
                errors: vec![],
            })
        );
    }

    /// Mucket keeps `s3:VersionId` in both contexts, so the Deny applies to w1 everywhere.
    fn assert_denied_on_w1(&self, t: &Target, user: &str, bucket: &str, why: Why) {
        assert_eq!(self.direct_w2, Ok(()));
        assert!(
            sdk_denied(&self.direct_w1),
            "direct GET of w1: {:?}",
            self.direct_w1
        );
        assert!(sdk_denied(&self.copy_w1), "copy of w1: {:?}", self.copy_w1);
        assert_eq!(self.copy_w2, Ok(()));
        assert_eq!(
            self.delete,
            Ok(DeleteReport {
                deleted: vec![("k".to_owned(), Some(self.w2.clone()), false)],
                errors: vec![denied_entry(
                    t,
                    user,
                    bucket,
                    ("k", Some(&self.w1)),
                    DELETE_VERSION,
                    why
                )],
            })
        );
    }
}

async fn version_deny_rows(
    t: &Target,
    s3: &aws_sdk_s3::Client,
    src: &str,
    dst: &str,
    (w1, w2): (&str, &str),
    after_change: bool,
) -> VersionDenyRows {
    let get_version = |id: &str| {
        let req = s3.get_object().bucket(src).key("k").version_id(id);
        async move { done(s3_outcome(req.send().await)) }
    };
    let direct_w2 = settled(t, || get_version(w2), Result::is_ok).await;
    let direct_w1 = if after_change {
        settled_change(t, || get_version(w1), Result::is_err).await
    } else {
        settled(t, || get_version(w1), Result::is_err).await
    };
    let copy_w1 = copy(s3, &format!("{src}/k?versionId={w1}"), dst, "d1", None).await;
    let copy_w2 = copy(s3, &format!("{src}/k?versionId={w2}"), dst, "d2", None).await;
    let delete = delete_entries(s3, src, &[("k", Some(w1)), ("k", Some(w2))], false).await;
    VersionDenyRows {
        w1: w1.to_owned(),
        w2: w2.to_owned(),
        direct_w2,
        direct_w1,
        copy_w1,
        copy_w2,
        delete,
    }
}

// source: observed on AWS 2026-11-30 run 3 (403 AccessDenied: copy of v1 under a grant of s3:GetObjectVersion conditioned on s3:VersionId = v1)
// source: observed on AWS 2026-12-01 run 4 (AccessDenied for both DeleteObjects entries k@v1 and k@v2 under a grant of s3:DeleteObjectVersion conditioned on s3:VersionId = v1)
// source: observed on AWS 2026-12-02 run 5 (copy from w1 and DeleteObjects entry k@w1 succeed under an unconditioned Allow and a Deny conditioned on StringEquals s3:VersionId = w1, bucket- and identity-policy; direct GET ?versionId=w1 403 AccessDenied "explicit deny")
#[tokio::test]
async fn version_id_condition_on_delete_entries_and_copy_sources() {
    let t = case("version_id_condition_on_delete_entries_and_copy_sources").await;
    let src = versioned_bucket(&t).await;
    let dst = t.fresh_bucket().await;
    let v1 = put_version(&t, &src, "k", b"one").await;
    let v2 = put_version(&t, &src, "k", b"two").await;
    let only_v1 = format!(r#"{{"StringEquals":{{"s3:VersionId":"{v1}"}}}}"#);
    let user = t
        .user_with_policy(Some(
            &[
                allow(r#""s3:PutObject""#, &format!("arn:aws:s3:::{dst}/*")),
                statement(
                    "Allow",
                    r#"["s3:GetObjectVersion","s3:DeleteObjectVersion"]"#,
                    &format!("arn:aws:s3:::{src}/*"),
                    &only_v1,
                ),
            ]
            .join(","),
        ))
        .await;
    let s3 = t.s3_as(&user.creds);
    let from_v1 = format!("{src}/k?versionId={v1}");
    let from_v2 = format!("{src}/k?versionId={v2}");
    // The direct GET of v1, allowed on both targets, shows the policy has propagated; the copy
    // of v1 is then tried once (AWS refuses it, so waiting on it would only burn the settle).
    let direct_v1 = settled(
        &t,
        || async {
            let req = s3.get_object().bucket(&src).key("k").version_id(&v1);
            done(s3_outcome(req.send().await))
        },
        Result::is_ok,
    )
    .await;
    let copy_v1 = copy(&s3, &from_v1, &dst, "c1", None).await;
    let copy_v2 = copy(&s3, &from_v2, &dst, "c2", None).await;
    let copied = (exists(&t, &dst, "c1").await, exists(&t, &dst, "c2").await);
    let report = delete_entries(
        &s3,
        &src,
        &[("k", Some(v1.as_str())), ("k", Some(v2.as_str()))],
        false,
    )
    .await;
    let listed = all_versions(&t, &src).await;

    let version_actions = r#"["s3:GetObjectVersion","s3:DeleteObjectVersion"]"#;
    let write_dst = allow(r#""s3:PutObject""#, &format!("arn:aws:s3:::{dst}/*"));
    let only = |id: &str| format!(r#"{{"StringEquals":{{"s3:VersionId":"{id}"}}}}"#);

    let by_bucket = versioned_bucket(&t).await;
    let b1 = put_version(&t, &by_bucket, "k", b"one").await;
    let b2 = put_version(&t, &by_bucket, "k", b"two").await;
    let by_bucket_objects = format!("arn:aws:s3:::{by_bucket}/*");
    let bucket_denied = t
        .user_with_policy(Some(
            &[
                write_dst.clone(),
                allow(version_actions, &by_bucket_objects),
            ]
            .join(","),
        ))
        .await;
    let principal = format!(r#"{{"AWS":"{}"}}"#, user_arn(&t, &bucket_denied.name));
    let bucket_deny = put_bucket_policy(
        &t,
        &by_bucket,
        &format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{principal},"Action":{version_actions},"Resource":"{by_bucket_objects}"}},{{"Effect":"Deny","Principal":{principal},"Action":{version_actions},"Resource":"{by_bucket_objects}","Condition":{}}}]}}"#,
            only(&b1)
        ),
    )
    .await;
    let by_bucket_rows = version_deny_rows(
        &t,
        &t.s3_as(&bucket_denied.creds),
        &by_bucket,
        &dst,
        (&b1, &b2),
        false,
    )
    .await;

    let by_identity = versioned_bucket(&t).await;
    let i1 = put_version(&t, &by_identity, "k", b"one").await;
    let i2 = put_version(&t, &by_identity, "k", b"two").await;
    let by_identity_objects = format!("arn:aws:s3:::{by_identity}/*");
    let identity_denied = t
        .user_with_policy(Some(
            &[
                write_dst,
                allow(version_actions, &by_identity_objects),
                statement("Deny", version_actions, &by_identity_objects, &only(&i1)),
            ]
            .join(","),
        ))
        .await;
    let by_identity_rows = version_deny_rows(
        &t,
        &t.s3_as(&identity_denied.creds),
        &by_identity,
        &dst,
        (&i1, &i2),
        true,
    )
    .await;
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&by_bucket).await;
    t.destroy_bucket(&by_identity).await;
    t.destroy_bucket(&dst).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&bucket_denied.name).await;
    t.destroy_user(&identity_denied.name).await;

    if t.is_aws {
        by_bucket_rows.probe(&format!(
            "unconditioned Allow (identity and bucket policy), bucket-policy Deny naming the user with StringEquals s3:VersionId = w1; PutBucketPolicy {}",
            bucket_deny.status
        ));
        by_identity_rows.probe(
            "unconditioned identity Allow, identity-policy Deny with StringEquals s3:VersionId = w1",
        );
    }
    assert_eq!(
        bucket_deny.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        bucket_deny.body
    );
    if t.is_aws {
        by_bucket_rows.assert_aws_rows(Why::ResourceDeny);
        by_identity_rows.assert_aws_rows(Why::IdentityDeny);
    } else {
        for (rows, denied, bucket, why) in [
            (
                &by_bucket_rows,
                &bucket_denied.name,
                &by_bucket,
                Why::ResourceDeny,
            ),
            (
                &by_identity_rows,
                &identity_denied.name,
                &by_identity,
                Why::IdentityDeny,
            ),
        ] {
            rows.assert_denied_on_w1(&t, denied, bucket, why);
        }
    }

    assert_eq!(direct_v1, Ok(()), "direct GET of v1");
    let mut denied_copies = vec![("V2", &copy_v2)];
    if t.is_aws {
        denied_copies.push(("V1", &copy_v1));
        assert_eq!(copied, (false, false));
    } else {
        assert_eq!(copy_v1, Ok(()));
        assert_eq!(copied, (true, false));
    }
    for (what, copied) in denied_copies {
        assert!(sdk_denied(copied), "copy of {what}: {copied:?}");
        if let Err(failure) = copied {
            let message = failure.message.as_deref().unwrap_or("Access Denied");
            assert!(
                message == "Access Denied"
                    || message.ends_with(
                        "because no identity-based policy allows the s3:GetObjectVersion action"
                    ),
                "copy of {what}: {message}"
            );
        }
    }
    let refused = |id: &str| {
        denied_entry(
            &t,
            &user.name,
            &src,
            ("k", Some(id)),
            DELETE_VERSION,
            Why::NoIdentityAllow,
        )
    };
    let (want, mut left) = if t.is_aws {
        let mut errors = vec![refused(&v1), refused(&v2)];
        errors.sort();
        (
            DeleteReport {
                deleted: vec![],
                errors,
            },
            vec![v1.as_str(), v2.as_str()],
        )
    } else {
        (
            DeleteReport {
                deleted: vec![("k".to_owned(), Some(v1.clone()), false)],
                errors: vec![refused(&v2)],
            },
            vec![v2.as_str()],
        )
    };
    assert_eq!(report, Ok(want));
    let mut of_k: Vec<&str> = listed
        .iter()
        .filter(|v| v.key == "k")
        .map(|v| v.version_id.as_str())
        .collect();
    of_k.sort_unstable();
    left.sort_unstable();
    assert_eq!(of_k, left);
}

// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html
// unverified: the denied entry is not deleted
// source: observed on AWS 2026-11-30 run 2 (200 AccessDenied)
#[tokio::test]
async fn delete_objects_explicit_deny_on_one_key() {
    let t = case("delete_objects_explicit_deny_on_one_key").await;
    let bucket = t.fresh_bucket().await;
    for key in ["j", "k", "l"] {
        put(&t, &bucket, key, b"data").await;
    }
    let user = t
        .user_with_policy(Some(&allow(
            r#""s3:DeleteObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
        )))
        .await;
    let principal = format!(r#"{{"AWS":"{}"}}"#, user_arn(&t, &user.name));
    let deny = put_bucket_policy(
        &t,
        &bucket,
        &bucket_policy(
            "Deny",
            &principal,
            "s3:DeleteObject",
            &format!("arn:aws:s3:::{bucket}/k"),
        ),
    )
    .await;
    let s3 = t.s3_as(&user.creds);
    let warmup = settled(
        &t,
        || delete_entries(&s3, &bucket, &[("j", None)], false),
        |r| matches!(r, Ok(report) if report.errors.is_empty()),
    )
    .await;
    let batch = delete_entries(&s3, &bucket, &[("k", None), ("l", None)], false).await;
    let left = (
        exists(&t, &bucket, "k").await,
        exists(&t, &bucket, "l").await,
    );
    delete_bucket_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(deny.status, StatusCode::NO_CONTENT, "{:?}", deny.body);
    assert_eq!(
        warmup,
        Ok(DeleteReport {
            deleted: vec![deleted_entry("j")],
            errors: vec![],
        })
    );
    assert_eq!(
        batch,
        Ok(DeleteReport {
            deleted: vec![deleted_entry("l")],
            errors: vec![denied_entry(
                &t,
                &user.name,
                &bucket,
                ("k", None),
                DELETE,
                Why::ResourceDeny
            )],
        })
    );
    assert_eq!(left, (true, false));
}

// unverified: UploadPartCopy does not carry tags, so a tagged source needs no tag permission
// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
#[tokio::test]
async fn upload_part_copy_requires_read_on_source() {
    let t = case("upload_part_copy_requires_read_on_source").await;
    let src = versioned_bucket(&t).await;
    let dst = t.fresh_bucket().await;
    let v1 = t
        .client
        .put_object()
        .bucket(&src)
        .key("k")
        .tagging("a=1")
        .body(ByteStream::from_static(b"one"))
        .send()
        .await
        .expect("tagged PutObject")
        .version_id()
        .unwrap_or_default()
        .to_owned();
    put_version(&t, &src, "k", b"two").await;
    let upload_id = t
        .client
        .create_multipart_upload()
        .bucket(&dst)
        .key("m")
        .send()
        .await
        .expect("CreateMultipartUpload")
        .upload_id()
        .unwrap_or_default()
        .to_owned();
    let write = allow(r#""s3:PutObject""#, &format!("arn:aws:s3:::{dst}/*"));
    let read = allow(r#""s3:GetObject""#, &format!("arn:aws:s3:::{src}/*"));
    let read_version = allow(r#""s3:GetObjectVersion""#, &format!("arn:aws:s3:::{src}/*"));
    let writer = t.user_with_policy(Some(&write)).await;
    let reader = t
        .user_with_policy(Some(&[write.clone(), read.clone()].join(",")))
        .await;
    let version_reader = t
        .user_with_policy(Some(&[write, read, read_version].join(",")))
        .await;
    let part_copy = |s3: aws_sdk_s3::Client, source: String, part: i32| {
        let (dst, upload_id) = (&dst, &upload_id);
        async move {
            done(s3_outcome(
                s3.upload_part_copy()
                    .bucket(dst)
                    .key("m")
                    .upload_id(upload_id)
                    .part_number(part)
                    .copy_source(source)
                    .send()
                    .await,
            ))
        }
    };
    let (writer_s3, reader_s3, version_s3) = (
        t.s3_as(&writer.creds),
        t.s3_as(&reader.creds),
        t.s3_as(&version_reader.creds),
    );
    let source = format!("{src}/k");
    let versioned_source = format!("{src}/k?versionId={v1}");
    let unreadable = settled(
        &t,
        || part_copy(writer_s3.clone(), source.clone(), 1),
        sdk_denied,
    )
    .await;
    let parts_after_denial = s3_outcome(
        t.client
            .list_parts()
            .bucket(&dst)
            .key("m")
            .upload_id(&upload_id)
            .send()
            .await,
    )
    .map(|out| out.parts().len());
    let readable = settled(
        &t,
        || part_copy(reader_s3.clone(), source.clone(), 1),
        Result::is_ok,
    )
    .await;
    let version_without = part_copy(reader_s3.clone(), versioned_source.clone(), 2).await;
    let version_with = settled(
        &t,
        || part_copy(version_s3.clone(), versioned_source.clone(), 2),
        Result::is_ok,
    )
    .await;
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&dst).await;
    for name in [&writer.name, &reader.name, &version_reader.name] {
        t.destroy_user(name).await;
    }

    assert!(sdk_denied(&unreadable), "without read: {unreadable:?}");
    assert_eq!(parts_after_denial, Ok(0));
    assert_eq!(readable, Ok(()));
    assert!(
        sdk_denied(&version_without),
        "versionId with s3:GetObject only: {version_without:?}"
    );
    assert_eq!(version_with, Ok(()));
}

// unverified: the 403-without-s3:ListBucket rule of GetObject (research 11) applied to a copy source, decided on the source bucket
#[tokio::test]
async fn copy_of_missing_source_hides_absence() {
    let t = case("copy_of_missing_source_hides_absence").await;
    let src = t.fresh_bucket().await;
    let dst = t.fresh_bucket().await;
    put(&t, &src, "k", b"data").await;
    let base = [
        allow(r#""s3:GetObject""#, &format!("arn:aws:s3:::{src}/*")),
        allow(r#""s3:PutObject""#, &format!("arn:aws:s3:::{dst}/*")),
    ]
    .join(",");
    let user = t.user_with_policy(Some(&base)).await;
    let lister = t
        .user_with_policy(Some(
            &[
                base.clone(),
                allow(r#""s3:ListBucket""#, &format!("arn:aws:s3:::{src}")),
            ]
            .join(","),
        ))
        .await;
    let s3 = t.s3_as(&user.creds);
    let missing = format!("{src}/nope");
    let present = format!("{src}/k");
    let ready = settled(&t, || copy(&s3, &present, &dst, "k", None), Result::is_ok).await;
    let hidden = copy(&s3, &missing, &dst, "nope", None).await;
    let lister_s3 = t.s3_as(&lister.creds);
    let shown = settled(
        &t,
        || copy(&lister_s3, &missing, &dst, "nope", None),
        |r| matches!(r, Err(f) if f.status == Some(404)),
    )
    .await;
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&dst).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&lister.name).await;

    assert_eq!(ready, Ok(()));
    assert!(sdk_denied(&hidden), "without s3:ListBucket: {hidden:?}");
    assert!(
        matches!(&shown, Err(f) if f.is(404, "NoSuchKey")),
        "with s3:ListBucket: {shown:?}"
    );
}

// unverified: a + in x-amz-copy-source is a space for the source read's authorization too, so a grant on key "a b" covers bkt/a+b and not bkt/a%2Bb (AWS run 2 showed bkt/a+b does not read key a+b)
#[tokio::test]
async fn copy_source_plus_is_authorized_as_space() {
    let t = case("copy_source_plus_is_authorized_as_space").await;
    let src = t.fresh_bucket().await;
    let dst = t.fresh_bucket().await;
    put(&t, &src, "a b", b"space").await;
    put(&t, &src, "a+b", b"plus").await;
    let policy = [
        allow(r#""s3:GetObject""#, &format!("arn:aws:s3:::{src}/a b")),
        allow(r#""s3:PutObject""#, &format!("arn:aws:s3:::{dst}/*")),
    ]
    .join(",");
    let user = t.user_with_policy(Some(&policy)).await;
    let s3 = t.s3_as(&user.creds);
    let space_source = format!("{src}/a+b");
    let spaced = settled(
        &t,
        || copy(&s3, &space_source, &dst, "spaced", None),
        Result::is_ok,
    )
    .await;
    let copied = get_body(&t, &dst, "spaced").await;
    let plus = copy(&s3, &format!("{src}/a%2Bb"), &dst, "plus", None).await;
    let plus_written = exists(&t, &dst, "plus").await;
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&dst).await;
    t.destroy_user(&user.name).await;

    assert_eq!(spaced, Ok(()));
    assert_eq!(copied, b"space");
    assert!(sdk_denied(&plus), "key a+b without a grant: {plus:?}");
    assert!(!plus_written, "a denied copy wrote the destination");
}

/// `Initiator` and `Owner` IDs of an upload `s3` creates in `bucket`, as ListParts and
/// ListMultipartUploads report them to root. `after_change`: the caller's policy was changed
/// while its key was in use, so CreateMultipartUpload is retried through `settled_change`.
async fn initiator_of_upload(
    t: &Target,
    bucket: &str,
    s3: &aws_sdk_s3::Client,
    after_change: bool,
) -> [(Option<String>, Option<String>); 2] {
    let create = || async {
        s3_outcome(
            s3.create_multipart_upload()
                .bucket(bucket)
                .key("mp")
                .send()
                .await,
        )
    };
    let upload = if after_change {
        settled_change(t, create, Result::is_ok).await
    } else {
        settled(t, create, Result::is_ok).await
    };
    let upload = upload
        .expect("CreateMultipartUpload")
        .upload_id()
        .unwrap()
        .to_owned();
    let parts = t
        .client
        .list_parts()
        .bucket(bucket)
        .key("mp")
        .upload_id(&upload)
        .send()
        .await
        .unwrap();
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(bucket)
        .send()
        .await
        .unwrap();
    let listed = uploads
        .uploads()
        .iter()
        .find(|u| u.upload_id() == Some(upload.as_str()))
        .expect("upload listed")
        .clone();
    t.client
        .abort_multipart_upload()
        .bucket(bucket)
        .key("mp")
        .upload_id(&upload)
        .send()
        .await
        .unwrap();
    let id = |p: Option<&aws_sdk_s3::types::Initiator>| p.and_then(|p| p.id()).map(str::to_owned);
    let owner = |p: Option<&aws_sdk_s3::types::Owner>| p.and_then(|p| p.id()).map(str::to_owned);
    [
        (id(parts.initiator()), owner(parts.owner())),
        (id(listed.initiator()), owner(listed.owner())),
    ]
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html
// source: observed on AWS 2026-12-02 run 5 (an assumed-role session's upload reports the session's assumed-role ARN as the Initiator ID)
// unverified: a root upload reports the account's canonical id as Initiator and Owner
#[tokio::test]
async fn multipart_initiator() {
    let t = case("multipart_initiator").await;
    let bucket = t.fresh_bucket().await;
    let user = t.fresh_user().await;
    let put = allow(r#""s3:PutObject""#, &format!("arn:aws:s3:::{bucket}/*"));
    let role = t
        .fresh_role(&format!(
            r#"{{"Effect":"Allow","Principal":{{"AWS":"{}"}},"Action":"sts:AssumeRole"}}"#,
            user_arn(&t, &user.name)
        ))
        .await;
    t.put_role_policy(&role, &put).await;
    t.put_user_policy(
        &user.name,
        &format!(
            r#"{put},{{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"{}"}}"#,
            t.role_arn(&role)
        ),
    )
    .await;
    let session = t
        .settle(|| t.assume_role(&user.creds, &role, "mp-session", None))
        .await
        .expect("AssumeRole");
    let by_user = initiator_of_upload(&t, &bucket, &t.s3_as(&user.creds), true).await;
    let by_session = initiator_of_upload(&t, &bucket, &t.s3_as(&session), false).await;
    let by_caller = initiator_of_upload(&t, &bucket, &t.client, false).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_role(&role).await;
    t.destroy_user(&user.name).await;

    let session_arn = format!(
        "arn:aws:sts::{}:assumed-role/{role}/mp-session",
        t.account_id
    );
    let (_, root_owner) = by_caller[0].clone();
    let caller = t
        .initiator_id(root_owner.as_deref().expect("upload owner"))
        .await;
    for (initiator, owner) in by_caller {
        assert_eq!(initiator.as_deref(), Some(caller.as_str()), "caller upload");
        assert_eq!(owner, root_owner);
    }
    for (initiator, owner) in by_user {
        assert_eq!(
            initiator.as_deref(),
            Some(user_arn(&t, &user.name).as_str())
        );
        assert_eq!(owner, root_owner, "user upload owner");
    }
    for (initiator, owner) in by_session {
        assert_eq!(initiator.as_deref(), Some(session_arn.as_str()));
        assert_eq!(owner, root_owner, "session upload owner");
    }
}

const ANONYMOUS_UPLOAD: &str =
    "Anonymous users cannot initiate multipart uploads.  Please authenticate.";

// source: observed on AWS 2026-11-30 run 2 (403 AccessDenied: anonymous CreateMultipartUpload under a bucket policy naming "*")
// unverified: the refused CreateMultipartUpload leaves no upload behind
#[tokio::test]
async fn multipart_initiator_anonymous() {
    let t = case("multipart_initiator_anonymous").await;
    let bucket = t.fresh_bucket().await;
    t.public_read(&bucket, &["s3:PutObject"]).await;
    let created = until(
        &t,
        || {
            t.raw()
                .request(Method::POST, &format!("/{bucket}/mp?uploads"))
                .unsigned()
        },
        |r| r.error_field("Message").as_deref() == Some(ANONYMOUS_UPLOAD),
    )
    .await;
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .send()
        .await
        .expect("ListMultipartUploads");
    for upload in uploads.uploads() {
        t.client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key(upload.key().unwrap_or_default())
            .upload_id(upload.upload_id().unwrap_or_default())
            .send()
            .await
            .unwrap();
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(created.status, StatusCode::FORBIDDEN, "{:?}", created.body);
    assert_eq!(created.error_code().as_deref(), Some("AccessDenied"));
    assert_eq!(
        created.error_field("Message").as_deref(),
        Some(ANONYMOUS_UPLOAD)
    );
    assert!(uploads.uploads().is_empty(), "{uploads:?}");
}
