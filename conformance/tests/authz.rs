use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, Tag, Tagging,
    VersioningConfiguration,
};
use conformance::{
    RawClient, RawRequest, RawResponse, Target, all_versions, case, put, put_version,
    versioned_bucket,
};
use http::{Method, StatusCode};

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
async fn put_bucket_policy(t: &Target, bucket: &str, document: &str) {
    until(
        t,
        &format!("PutBucketPolicy on {bucket}"),
        || {
            t.raw()
                .request(Method::PUT, &format!("/{bucket}?policy"))
                .body(document.to_owned())
        },
        |r| r.status == StatusCode::NO_CONTENT,
    )
    .await;
}

async fn delete_bucket_policy(t: &Target, bucket: &str) {
    let resp = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}?policy"))
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT, "{:?}", resp.body);
}

/// Sends a fresh `make()` through `Target::eventually` until `ok` holds and returns that response.
async fn until(
    t: &Target,
    what: &str,
    make: impl Fn() -> RawRequest,
    ok: impl Fn(&RawResponse) -> bool,
) -> RawResponse {
    t.eventually(what, || {
        let req = make();
        let ok = &ok;
        async move {
            let resp = req.send().await;
            if ok(&resp) {
                Ok(resp)
            } else {
                Err((
                    resp.status,
                    String::from_utf8_lossy(&resp.body).into_owned(),
                ))
            }
        }
    })
    .await
}

fn is(status: StatusCode) -> impl Fn(&RawResponse) -> bool {
    move |r| r.status == status
}

/// 403 `AccessDenied`; a HEAD response has no body to name the code.
fn denied(r: &RawResponse) -> bool {
    r.status == StatusCode::FORBIDDEN
        && (r.body.is_empty() || r.error_code().as_deref() == Some("AccessDenied"))
}

/// `method path` as `raw` answering `status` (`FORBIDDEN` means `denied`), through `until`.
async fn expect(
    t: &Target,
    raw: &RawClient,
    method: Method,
    path: &str,
    status: StatusCode,
) -> RawResponse {
    let what = format!("{method} {path} answering {status}");
    let make = || raw.request(method.clone(), path);
    if status == StatusCode::FORBIDDEN {
        until(t, &what, make, denied).await
    } else {
        until(t, &what, make, is(status)).await
    }
}

fn s3_outcome<T, E: ProvideErrorMetadata>(
    r: Result<T, SdkError<E, aws_sdk_s3::config::http::HttpResponse>>,
) -> Result<T, (Option<u16>, Option<String>)> {
    r.map_err(|e| {
        (
            e.raw_response().map(|r| r.status().as_u16()),
            e.as_service_error()
                .and_then(ProvideErrorMetadata::code)
                .map(str::to_owned),
        )
    })
}

fn assert_sdk_denied<T: std::fmt::Debug>(r: Result<T, (Option<u16>, Option<String>)>, what: &str) {
    match r {
        Ok(v) => panic!("{what} succeeded: {v:?}"),
        Err((status, code)) => {
            assert_eq!(status, Some(403), "{what}: {code:?}");
            if let Some(code) = code {
                assert_eq!(code, "AccessDenied", "{what}");
            }
        }
    }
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
    let body = conformance::get_body(&t, &bucket, "k").await;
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
    assert_eq!(body, b"data");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
#[tokio::test]
async fn user_identity_policy_grants() {
    let t = case("user_identity_policy_grants").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "read/a", b"readable").await;
    put(&t, &bucket, "write/a", b"writable").await;
    let user = t.fresh_user().await;
    t.put_user_policy(
        &user.name,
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
    )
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
    let written = conformance::get_body(&t, &bucket, "write/b").await;
    let kept = conformance::get_body(&t, &bucket, "read/a").await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(&get.body[..], b"readable");
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(put_write.status, StatusCode::OK, "{:?}", put_write.body);
    assert_eq!(written, b"b");
    for (what, resp) in [
        ("GET write/a", &get_write),
        ("PUT read/b", &put_read),
        ("DELETE read/a", &delete),
        ("list", &list),
    ] {
        assert!(denied(resp), "{what}: {} {:?}", resp.status, resp.body);
    }
    assert_eq!(kept, b"readable");
}

// unverified: DeleteUserPolicy revokes what the policy granted (on AWS after propagation)
#[tokio::test]
async fn deleted_user_policy_revokes() {
    let t = case("deleted_user_policy_revokes").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let user = t.fresh_user().await;
    t.put_user_policy(
        &user.name,
        &allow(r#""s3:GetObject""#, &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let raw = t.raw_as(&user.creds);
    let object = format!("/{bucket}/k");
    let before = expect(&t, &raw, Method::GET, &object, StatusCode::OK).await;
    t.iam
        .delete_user_policy()
        .user_name(&user.name)
        .policy_name("p")
        .send()
        .await
        .expect("DeleteUserPolicy");
    let after = expect(&t, &raw, Method::GET, &object, StatusCode::FORBIDDEN).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(&before.body[..], b"data");
    assert_eq!(after.error_code().as_deref(), Some("AccessDenied"));
}

// unverified: no prefix parameter → the key is absent → denied
#[tokio::test]
async fn user_list_with_prefix_condition() {
    let t = case("user_list_with_prefix_condition").await;
    let bucket = t.fresh_bucket().await;
    let user = t.fresh_user().await;
    let home = format!("home/{}/", user.name);
    put(&t, &bucket, "home/other/x", b"x").await;
    let condition = r#"{"StringLike":{"s3:prefix":"home/${aws:username}/*"}}"#;
    let bucket_arn = format!("arn:aws:s3:::{bucket}");
    t.put_user_policy(
        &user.name,
        &statement("Allow", r#""s3:ListBucket""#, &bucket_arn, condition),
    )
    .await;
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
    t.put_user_policy(
        &user.name,
        &statement(
            "Allow",
            r#"["s3:ListBucket","s3:ListBucketVersions"]"#,
            &bucket_arn,
            condition,
        ),
    )
    .await;
    let versions = expect(
        &t,
        &raw,
        Method::GET,
        &format!("/{bucket}?versions&prefix={home}"),
        StatusCode::OK,
    )
    .await;
    let other_versions = raw
        .request(
            Method::GET,
            &format!("/{bucket}?versions&prefix=home/other/"),
        )
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(own.status, StatusCode::OK);
    for (path, status, resp) in &results {
        if *status == StatusCode::FORBIDDEN {
            assert!(denied(resp), "{path}: {} {:?}", resp.status, resp.body);
        } else {
            assert_eq!(resp.status, *status, "{path}: {:?}", resp.body);
        }
    }
    assert_eq!(versions.status, StatusCode::OK);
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
    let user = t.fresh_user().await;
    t.put_user_policy(
        &user.name,
        &allow(
            r#"["s3:GetObject","s3:PutObject"]"#,
            &format!("arn:aws:s3:::{bucket}/home/${{aws:username}}/*"),
        ),
    )
    .await;
    let raw = t.raw_as(&user.creds);
    let own = format!("/{bucket}/home/{}/f", user.name);
    let put_own = until(
        &t,
        &format!("PUT {own}"),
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
    let user = t.fresh_user().await;
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let with_ip = |operator: &str, cidr: &str| {
        statement(
            "Allow",
            r#""s3:GetObject""#,
            &objects,
            &format!(r#"{{"{operator}":{{"aws:SourceIp":"{cidr}"}}}}"#),
        )
    };
    let raw = t.raw_as(&user.creds);
    let object = format!("/{bucket}/k");
    t.put_user_policy(&user.name, &with_ip("NotIpAddress", "192.0.2.0/24"))
        .await;
    let outside = expect(&t, &raw, Method::GET, &object, StatusCode::OK).await;
    t.put_user_policy(&user.name, &with_ip("IpAddress", "192.0.2.0/24"))
        .await;
    let inside = expect(&t, &raw, Method::GET, &object, StatusCode::FORBIDDEN).await;
    let loopback = if t.is_aws {
        None
    } else {
        t.put_user_policy(&user.name, &with_ip("IpAddress", "127.0.0.0/8"))
            .await;
        Some(raw.request(Method::GET, &object).send().await)
    };
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(outside.status, StatusCode::OK);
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
    put_bucket_policy(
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
    delete_bucket_policy(&t, &bucket).await;
    let revoked = expect(&t, &raw, Method::GET, &object, StatusCode::FORBIDDEN).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(&granted.body[..], b"data");
    assert_eq!(revoked.error_code().as_deref(), Some("AccessDenied"));
}

// unverified: a bucket policy naming the account only delegates to the account's identity policies (controller ruling; research 5 infers a grant)
#[tokio::test]
async fn user_account_principal_only_delegates() {
    let t = case("user_account_principal_only_delegates").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let user = t.fresh_user().await;
    put_bucket_policy(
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
    let raw = t.raw_as(&user.creds);
    let object = format!("/{bucket}/k");
    let account_only = expect(&t, &raw, Method::GET, &object, StatusCode::FORBIDDEN).await;
    t.put_user_policy(
        &user.name,
        &allow(r#""s3:GetObject""#, &format!("arn:aws:s3:::{bucket}/*")),
    )
    .await;
    let with_identity = expect(&t, &raw, Method::GET, &object, StatusCode::OK).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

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
    let user = t.fresh_user().await;
    let arn = format!(r#"{{"AWS":"{}"}}"#, user_arn(&t, &user.name));
    t.put_user_policy(&user.name, &allow(r#""s3:*""#, "*"))
        .await;
    put_bucket_policy(
        &t,
        &bucket,
        &bucket_policy(
            "Deny",
            &arn,
            "s3:GetObject",
            &format!("arn:aws:s3:::{bucket}/secret/*"),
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
    put_bucket_policy(
        &t,
        &bucket,
        &bucket_policy(
            "Allow",
            &arn,
            "s3:GetObject",
            &format!("arn:aws:s3:::{bucket}/*"),
        ),
    )
    .await;
    t.put_user_policy(
        &user.name,
        &statement(
            "Deny",
            r#""s3:GetObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
            "",
        ),
    )
    .await;
    let identity_deny = expect(
        &t,
        &raw,
        Method::GET,
        &format!("/{bucket}/open/a"),
        StatusCode::FORBIDDEN,
    )
    .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(&open.body[..], b"open");
    assert_eq!(secret.error_code().as_deref(), Some("AccessDenied"));
    assert_eq!(identity_deny.error_code().as_deref(), Some("AccessDenied"));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
#[tokio::test]
async fn user_missing_key_404_needs_list_bucket() {
    let t = case("user_missing_key_404_needs_list_bucket").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let user = t.fresh_user().await;
    let reads = allow(
        r#"["s3:GetObject","s3:GetObjectTagging","s3:GetObjectAttributes"]"#,
        &format!("arn:aws:s3:::{bucket}/*"),
    );
    t.put_user_policy(&user.name, &reads).await;
    let raw = t.raw_as(&user.creds);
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
    expect(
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
    t.put_user_policy(
        &user.name,
        &[
            reads,
            allow(r#""s3:ListBucket""#, &format!("arn:aws:s3:::{bucket}")),
        ]
        .join(","),
    )
    .await;
    expect(&t, &raw, Method::GET, &nope, StatusCode::NOT_FOUND).await;
    let mut shown = Vec::new();
    for (what, req) in reads_of(&raw) {
        shown.push((what, req.send().await));
    }
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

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

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
#[tokio::test]
async fn version_actions_are_separate() {
    let t = case("version_actions_are_separate").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let v2 = put_version(&t, &bucket, "k", b"two").await;
    let user = t.fresh_user().await;
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let base = allow(
        r#"["s3:GetObject","s3:DeleteObject","s3:GetObjectTagging"]"#,
        &objects,
    );
    t.put_user_policy(&user.name, &base).await;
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
    t.put_user_policy(
        &user.name,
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
    )
    .await;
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
    let user = t.fresh_user().await;
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let base = allow(r#"["s3:PutObject","s3:GetObject"]"#, &objects);
    t.put_user_policy(&user.name, &base).await;
    let raw = t.raw_as(&user.creds);
    let plain = until(
        &t,
        "plain PUT",
        || {
            raw.request(Method::PUT, &format!("/{bucket}/plain"))
                .body("p")
        },
        is(StatusCode::OK),
    )
    .await;
    let tagged_put = || {
        raw.request(Method::PUT, &format!("/{bucket}/tagged"))
            .header("x-amz-tagging", "a=1")
            .body("t")
    };
    let tagged_upload = || {
        raw.request(Method::POST, &format!("/{bucket}/upload?uploads"))
            .header("x-amz-tagging", "a=1")
    };
    let tagged_without = tagged_put().send().await;
    let upload_without = tagged_upload().send().await;
    let with_tagging = [base.clone(), allow(r#""s3:PutObjectTagging""#, &objects)].join(",");
    t.put_user_policy(&user.name, &with_tagging).await;
    let tagged_with = until(&t, "tagged PUT", tagged_put, is(StatusCode::OK)).await;
    let upload_with = tagged_upload().send().await;
    let count_hidden = raw
        .request(Method::GET, &format!("/{bucket}/tagged"))
        .send()
        .await;
    t.put_user_policy(
        &user.name,
        &[with_tagging, allow(r#""s3:GetObjectTagging""#, &objects)].join(","),
    )
    .await;
    let count_shown = until(
        &t,
        "GET with tag read",
        || raw.request(Method::GET, &format!("/{bucket}/tagged")),
        |r| r.header("x-amz-tagging-count").is_some(),
    )
    .await;
    t.put_user_policy(
        &user.name,
        &statement(
            "Allow",
            r#""s3:PutObject""#,
            &objects,
            r#"{"StringEquals":{"s3:x-amz-storage-class":"STANDARD_IA"}}"#,
        ),
    )
    .await;
    let classed = |class: Option<&'static str>| {
        let req = raw
            .request(Method::PUT, &format!("/{bucket}/classed"))
            .body("c");
        match class {
            Some(class) => req.header("x-amz-storage-class", class),
            None => req,
        }
    };
    let standard_ia = until(
        &t,
        "PUT STANDARD_IA",
        || classed(Some("STANDARD_IA")),
        is(StatusCode::OK),
    )
    .await;
    let glacier = classed(Some("GLACIER")).send().await;
    let no_class = classed(None).send().await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(plain.status, StatusCode::OK);
    assert!(denied(&tagged_without), "{:?}", tagged_without.body);
    assert!(denied(&upload_without), "{:?}", upload_without.body);
    assert_eq!(tagged_with.status, StatusCode::OK);
    assert_eq!(upload_with.status, StatusCode::OK, "{:?}", upload_with.body);
    assert_eq!(count_hidden.status, StatusCode::OK);
    assert_eq!(count_hidden.header("x-amz-tagging-count"), None);
    assert_eq!(count_shown.header("x-amz-tagging-count"), Some("1"));
    assert_eq!(standard_ia.status, StatusCode::OK);
    assert!(denied(&glacier), "GLACIER: {:?}", glacier.body);
    assert!(denied(&no_class), "no class: {:?}", no_class.body);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
#[tokio::test]
async fn bucket_level_actions_for_user() {
    let t = case("bucket_level_actions_for_user").await;
    let bucket = t.fresh_bucket().await;
    t.client
        .put_bucket_tagging()
        .bucket(&bucket)
        .tagging(
            Tagging::builder()
                .tag_set(Tag::builder().key("k").value("v").build().unwrap())
                .build()
                .unwrap(),
        )
        .send()
        .await
        .expect("root PutBucketTagging");
    let user = t.fresh_user().await;
    let s3 = t.s3_as(&user.creds);
    let (s3, b) = (&s3, bucket.as_str());
    let bucket_arn = format!("arn:aws:s3:::{bucket}");
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let mut statements: Vec<String> = Vec::new();
    let mut grant = async |action: &str, resource: &str| {
        statements.push(allow(&format!(r#""{action}""#), resource));
        t.put_user_policy(&user.name, &statements.join(",")).await;
    };
    let tags = || {
        Tagging::builder()
            .tag_set(Tag::builder().key("k").value("w").build().unwrap())
            .build()
            .unwrap()
    };

    let before = s3_outcome(s3.list_buckets().send().await);
    assert_sdk_denied(before, "ListBuckets before");
    grant("s3:ListAllMyBuckets", "*").await;
    t.eventually("ListBuckets", || async {
        s3_outcome(s3.list_buckets().send().await)
    })
    .await;

    assert_sdk_denied(
        s3_outcome(s3.get_bucket_location().bucket(b).send().await),
        "GetBucketLocation before",
    );
    grant("s3:GetBucketLocation", &bucket_arn).await;
    t.eventually("GetBucketLocation", || async {
        s3_outcome(s3.get_bucket_location().bucket(b).send().await)
    })
    .await;

    assert_sdk_denied(
        s3_outcome(s3.get_bucket_versioning().bucket(b).send().await),
        "GetBucketVersioning before",
    );
    grant("s3:GetBucketVersioning", &bucket_arn).await;
    t.eventually("GetBucketVersioning", || async {
        s3_outcome(s3.get_bucket_versioning().bucket(b).send().await)
    })
    .await;

    let enable = || {
        s3.put_bucket_versioning()
            .bucket(b)
            .versioning_configuration(
                VersioningConfiguration::builder()
                    .status(BucketVersioningStatus::Enabled)
                    .build(),
            )
            .send()
    };
    assert_sdk_denied(s3_outcome(enable().await), "PutBucketVersioning before");
    grant("s3:PutBucketVersioning", &bucket_arn).await;
    t.eventually("PutBucketVersioning", || async {
        s3_outcome(enable().await)
    })
    .await;

    assert_sdk_denied(
        s3_outcome(s3.get_bucket_tagging().bucket(b).send().await),
        "GetBucketTagging before",
    );
    grant("s3:GetBucketTagging", &bucket_arn).await;
    t.eventually("GetBucketTagging", || async {
        s3_outcome(s3.get_bucket_tagging().bucket(b).send().await)
    })
    .await;

    let put_tags = || s3.put_bucket_tagging().bucket(b).tagging(tags()).send();
    assert_sdk_denied(s3_outcome(put_tags().await), "PutBucketTagging before");
    assert_sdk_denied(
        s3_outcome(s3.delete_bucket_tagging().bucket(b).send().await),
        "DeleteBucketTagging before",
    );
    grant("s3:PutBucketTagging", &bucket_arn).await;
    t.eventually("PutBucketTagging", || async {
        s3_outcome(put_tags().await)
    })
    .await;
    s3_outcome(s3.delete_bucket_tagging().bucket(b).send().await).expect("DeleteBucketTagging");

    assert_sdk_denied(
        s3_outcome(s3.list_multipart_uploads().bucket(b).send().await),
        "ListMultipartUploads before",
    );
    grant("s3:ListBucketMultipartUploads", &bucket_arn).await;
    t.eventually("ListMultipartUploads", || async {
        s3_outcome(s3.list_multipart_uploads().bucket(b).send().await)
    })
    .await;

    let create = |key: &'static str| s3.create_multipart_upload().bucket(b).key(key).send();
    assert_sdk_denied(
        s3_outcome(create("m").await),
        "CreateMultipartUpload before",
    );
    grant("s3:PutObject", &objects).await;
    let upload = t
        .eventually("CreateMultipartUpload", || async {
            s3_outcome(create("m").await)
        })
        .await;
    let upload_id = upload.upload_id().expect("upload id").to_owned();
    let part = s3_outcome(
        s3.upload_part()
            .bucket(b)
            .key("m")
            .upload_id(&upload_id)
            .part_number(1)
            .body(ByteStream::from_static(b"part"))
            .send()
            .await,
    )
    .expect("UploadPart");
    s3_outcome(
        s3.complete_multipart_upload()
            .bucket(b)
            .key("m")
            .upload_id(&upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .parts(
                        CompletedPart::builder()
                            .part_number(1)
                            .e_tag(part.e_tag().expect("part etag"))
                            .build(),
                    )
                    .build(),
            )
            .send()
            .await,
    )
    .expect("CompleteMultipartUpload");

    let open_id = s3_outcome(create("open").await)
        .expect("second CreateMultipartUpload")
        .upload_id()
        .expect("upload id")
        .to_owned();
    let list_parts = || {
        s3.list_parts()
            .bucket(b)
            .key("open")
            .upload_id(&open_id)
            .send()
    };
    assert_sdk_denied(s3_outcome(list_parts().await), "ListParts before");
    grant("s3:ListMultipartUploadParts", &objects).await;
    t.eventually("ListParts", || async { s3_outcome(list_parts().await) })
        .await;

    let abort = || {
        s3.abort_multipart_upload()
            .bucket(b)
            .key("open")
            .upload_id(&open_id)
            .send()
    };
    assert_sdk_denied(s3_outcome(abort().await), "AbortMultipartUpload before");
    grant("s3:AbortMultipartUpload", &objects).await;
    t.eventually("AbortMultipartUpload", || async {
        s3_outcome(abort().await)
    })
    .await;

    assert_sdk_denied(
        s3_outcome(s3.get_bucket_policy().bucket(b).send().await),
        "GetBucketPolicy before",
    );
    grant("s3:GetBucketPolicy", &bucket_arn).await;
    t.eventually("GetBucketPolicy answering NoSuchBucketPolicy", || async {
        match s3_outcome(s3.get_bucket_policy().bucket(b).send().await) {
            Err((Some(404), Some(code))) if code == "NoSuchBucketPolicy" => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;

    assert_sdk_denied(
        s3_outcome(s3.get_public_access_block().bucket(b).send().await),
        "GetPublicAccessBlock before",
    );
    grant("s3:GetBucketPublicAccessBlock", &bucket_arn).await;
    t.eventually("GetPublicAccessBlock", || async {
        s3_outcome(s3.get_public_access_block().bucket(b).send().await)
    })
    .await;

    let versioning = s3_outcome(t.client.get_bucket_versioning().bucket(b).send().await);
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(
        versioning.expect("root GetBucketVersioning").status(),
        Some(&BucketVersioningStatus::Enabled)
    );
}

// unverified: a deleted access key answers 403 InvalidAccessKeyId (on AWS after propagation)
#[tokio::test]
async fn deleted_access_key_stops_working() {
    let t = case("deleted_access_key_stops_working").await;
    let user = t.fresh_user().await;
    t.put_user_policy(&user.name, &allow(r#""s3:ListAllMyBuckets""#, "*"))
        .await;
    let raw = t.raw_as(&user.creds);
    let before = expect(&t, &raw, Method::GET, "/", StatusCode::OK).await;
    t.iam
        .delete_access_key()
        .user_name(&user.name)
        .access_key_id(&user.creds.access_key)
        .send()
        .await
        .expect("DeleteAccessKey");
    let after = until(
        &t,
        "ListBuckets with a deleted key",
        || raw.request(Method::GET, "/"),
        |r| r.error_code().as_deref() == Some("InvalidAccessKeyId"),
    )
    .await;
    t.destroy_user(&user.name).await;

    assert_eq!(before.status, StatusCode::OK);
    assert_eq!(after.status, StatusCode::FORBIDDEN, "{:?}", after.body);
}
