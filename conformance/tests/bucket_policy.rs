use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawResponse, Target, case, random_bucket_name};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;
use serde_json::Value;

fn policy(statements: &[String]) -> String {
    format!(
        r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
        statements.join(",")
    )
}

fn root_arn(t: &Target) -> String {
    format!("arn:aws:iam::{}:root", t.account_id)
}

fn statement(principal: &str, resource: &str, extra: &str) -> String {
    format!(
        r#"{{"Effect":"Allow","Principal":{principal},"Action":"s3:GetObject","Resource":"{resource}"{extra}}}"#
    )
}

fn account_statement(t: &Target, bucket: &str) -> String {
    statement(
        &format!(r#"{{"AWS":"{}"}}"#, root_arn(t)),
        &format!("arn:aws:s3:::{bucket}/*"),
        "",
    )
}

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

async fn put_policy(t: &Target, bucket: &str, body: &str) -> RawResponse {
    put_policy_with(t, bucket, body, &[]).await
}

async fn put_policy_with(
    t: &Target,
    bucket: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> RawResponse {
    let mut req = t.raw().request(Method::PUT, &format!("/{bucket}?policy"));
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.body(body.to_owned()).send().await
}

async fn get_policy(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::GET, &format!("/{bucket}?policy"))
        .send()
        .await
}

async fn delete_policy(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::DELETE, &format!("/{bucket}?policy"))
        .send()
        .await
}

async fn get_policy_status(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::GET, &format!("/{bucket}?policyStatus"))
        .send()
        .await
}

fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, name: &str) {
    assert_eq!(resp.status, status, "{name}: {:?}", resp.body);
    assert_eq!(resp.error_code().as_deref(), Some(code), "{name}");
}

fn assert_no_content(resp: &RawResponse, name: &str) {
    assert_eq!(
        resp.status,
        StatusCode::NO_CONTENT,
        "{name}: {:?}",
        resp.body
    );
    assert!(resp.body.is_empty(), "{name}: {:?}", resp.body);
}

fn single_string<'a>(value: &'a Value, name: &str) -> &'a str {
    match value {
        Value::String(s) => s,
        Value::Array(items) if items.len() == 1 => items[0].as_str().expect(name),
        other => panic!("{name}: {other:?}"),
    }
}

fn pretty_account_policy(t: &Target, bucket: &str) -> String {
    format!(
        "{{\n  \"Version\": \"2012-10-17\",\n  \"Statement\": [\n    {{\n      \"Effect\": \"Allow\",\n      \"Principal\": {{ \"AWS\": \"{}\" }},\n      \"Action\": [\"s3:GetObject\"],\n      \"Resource\": \"arn:aws:s3:::{bucket}/*\"\n    }}\n  ]\n}}\n",
        root_arn(t)
    )
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketPolicy.html
#[tokio::test]
async fn put_get_delete_bucket_policy() {
    let t = case("put_get_delete_bucket_policy").await;
    let bucket = t.fresh_bucket().await;
    let before = get_policy(&t, &bucket).await;
    let delete_none = delete_policy(&t, &bucket).await;
    let put = put_policy(&t, &bucket, &pretty_account_policy(&t, &bucket)).await;
    let got = get_policy(&t, &bucket).await;
    let second = policy(&[statement(
        &format!(r#"{{"AWS":"{}"}}"#, root_arn(&t)),
        &format!("arn:aws:s3:::{bucket}/second/*"),
        "",
    )]);
    let put_second = put_policy(&t, &bucket, &second).await;
    let got_second = get_policy(&t, &bucket).await;
    let delete = delete_policy(&t, &bucket).await;
    let after = get_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &before,
        StatusCode::NOT_FOUND,
        "NoSuchBucketPolicy",
        "Get before",
    );
    assert_no_content(&delete_none, "Delete without a policy");
    assert_no_content(&put, "Put");
    assert_eq!(got.status, StatusCode::OK, "{:?}", got.body);
    let doc: Value = serde_json::from_slice(&got.body).expect("policy is JSON");
    assert_eq!(doc["Version"], "2012-10-17");
    let statements = doc["Statement"].as_array().expect("Statement array");
    assert_eq!(statements.len(), 1, "{doc}");
    let s = &statements[0];
    assert_eq!(s["Effect"], "Allow");
    assert_eq!(single_string(&s["Action"], "Action"), "s3:GetObject");
    assert_eq!(
        single_string(&s["Resource"], "Resource"),
        format!("arn:aws:s3:::{bucket}/*")
    );
    let principal = single_string(&s["Principal"]["AWS"], "Principal");
    assert!(
        principal == root_arn(&t) || principal == t.account_id,
        "{principal}"
    );
    assert_no_content(&put_second, "Put second");
    let doc: Value = serde_json::from_slice(&got_second.body).expect("policy is JSON");
    assert_eq!(
        single_string(&doc["Statement"][0]["Resource"], "Resource"),
        format!("arn:aws:s3:::{bucket}/second/*")
    );
    assert_no_content(&delete, "Delete");
    assert_error(
        &after,
        StatusCode::NOT_FOUND,
        "NoSuchBucketPolicy",
        "Get after",
    );
}

// unverified: MalformedPolicy for each listed document
#[tokio::test]
async fn put_bucket_policy_rejects_malformed() {
    let t = case("put_bucket_policy_rejects_malformed").await;
    let bucket = t.fresh_bucket().await;
    let principal = format!(r#"{{"AWS":"{}"}}"#, root_arn(&t));
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let documents = [
        ("not JSON", "not json".to_owned()),
        ("array", "[]".to_owned()),
        (
            "another bucket",
            policy(&[statement(
                &principal,
                &format!("arn:aws:s3:::{}/*", random_bucket_name()),
                "",
            )]),
        ),
        (
            "no Principal",
            policy(&[format!(
                r#"{{"Effect":"Allow","Action":"s3:GetObject","Resource":"{objects}"}}"#
            )]),
        ),
        (
            "ec2 action",
            policy(&[format!(
                r#"{{"Effect":"Allow","Principal":{principal},"Action":"ec2:RunInstances","Resource":"{objects}"}}"#
            )]),
        ),
        (
            "Effect Permit",
            policy(&[format!(
                r#"{{"Effect":"Permit","Principal":{principal},"Action":"s3:GetObject","Resource":"{objects}"}}"#
            )]),
        ),
        (
            "unknown user",
            policy(&[statement(
                &format!(
                    r#"{{"AWS":"arn:aws:iam::{}:user/mucket-u-doesnotexist"}}"#,
                    t.account_id
                ),
                &objects,
                "",
            )]),
        ),
    ];
    let mut results = Vec::new();
    for (name, body) in &documents {
        results.push((*name, put_policy(&t, &bucket, body).await));
    }
    let after = get_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in &results {
        assert_error(resp, StatusCode::BAD_REQUEST, "MalformedPolicy", name);
    }
    assert_error(&after, StatusCode::NOT_FOUND, "NoSuchBucketPolicy", "Get");
}

// unverified: Mucket rejects these documents at write (deviation policy-reduced-language); AWS accepts them
#[tokio::test]
async fn put_bucket_policy_rejects_unsupported() {
    let t = case("put_bucket_policy_rejects_unsupported").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let principal = format!(r#"{{"AWS":"{}"}}"#, root_arn(&t));
    let objects = format!("arn:aws:s3:::{bucket}/*");
    let with_condition = |condition: &str| {
        policy(&[statement(
            &principal,
            &objects,
            &format!(r#","Condition":{condition}"#),
        )])
    };
    let documents = [
        (
            "aws:Referer",
            with_condition(r#"{"StringEquals":{"aws:Referer":"x"}}"#),
        ),
        (
            "ForAnyValue",
            with_condition(r#"{"ForAnyValue:StringLike":{"aws:username":"a*"}}"#),
        ),
        (
            "DateLessThan",
            with_condition(r#"{"DateLessThan":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#),
        ),
        (
            "ArnLike",
            with_condition(&format!(
                r#"{{"ArnLike":{{"aws:PrincipalArn":"arn:aws:iam::{}:user/*"}}}}"#,
                t.account_id
            )),
        ),
        (
            "Service principal",
            policy(&[statement(
                r#"{"Service":"cloudtrail.amazonaws.com"}"#,
                &objects,
                "",
            )]),
        ),
        (
            "other account",
            policy(&[statement(
                r#"{"AWS":"arn:aws:iam::999999999999:root"}"#,
                &objects,
                "",
            )]),
        ),
        (
            "aws:userid variable",
            policy(&[statement(
                &principal,
                &format!("arn:aws:s3:::{bucket}/${{aws:userid}}/*"),
                "",
            )]),
        ),
        (
            "NotPrincipal with Allow",
            policy(&[format!(
                r#"{{"Effect":"Allow","NotPrincipal":{principal},"Action":"s3:GetObject","Resource":"{objects}"}}"#
            )]),
        ),
    ];
    let mut results = Vec::new();
    for (name, body) in &documents {
        results.push((*name, put_policy(&t, &bucket, body).await));
    }
    let after = get_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in &results {
        assert_error(resp, StatusCode::BAD_REQUEST, "MalformedPolicy", name);
    }
    assert_error(&after, StatusCode::NOT_FOUND, "NoSuchBucketPolicy", "Get");
}

/// A valid policy of exactly `len` bytes: the account statement followed by Deny statements, the
/// last one's `Sid` sized to fill the remainder.
fn padded_policy(t: &Target, bucket: &str, len: usize) -> String {
    let deny = |sid: &str| {
        format!(
            r#"{{"Sid":"{sid}","Effect":"Deny","Principal":{{"AWS":"{}"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/pad"}}"#,
            root_arn(t)
        )
    };
    let mut statements = vec![account_statement(t, bucket)];
    while policy(&statements).len() + 2 * deny("s0000").len() < len {
        statements.push(deny(&format!("s{:04}", statements.len())));
    }
    statements.push(deny("z"));
    let short = policy(&statements).len();
    assert!(short <= len, "{short} > {len}");
    statements.pop();
    statements.push(deny(&"z".repeat(1 + len - short)));
    let text = policy(&statements);
    assert_eq!(text.len(), len);
    text
}

// unverified: AWS's limit is unknown: it accepted a compact 20,481-byte policy in runs 2 to 5; Mucket refuses a parsed policy over 20,480 bytes with MaxMessageLengthExceeded (deviation xml-body-caps, asserted on Mucket only; the 20,600-byte answer on AWS is recorded as an AWS-PROBE line)
// source: observed on AWS 2026-11-30 run 3 (204: PutBucketPolicy of 20,481 bytes)
// source: observed on AWS 2026-12-01 run 4 (204: PutBucketPolicy of 20,481 bytes, a third time)
// source: observed on AWS 2026-12-02 run 5 (204: PutBucketPolicy of 20,481 bytes, a fourth time; AWS-PROBE: 20,600 bytes 204)
#[tokio::test]
async fn bucket_policy_size_limit() {
    let t = case("bucket_policy_size_limit").await;
    let bucket = t.fresh_bucket().await;
    let fits = put_policy(&t, &bucket, &padded_policy(&t, &bucket, 20_400)).await;
    let at_limit = padded_policy(&t, &bucket, 20_480);
    let exact = put_policy(&t, &bucket, &at_limit).await;
    let stored = get_policy(&t, &bucket).await;
    let over_by_one = put_policy(&t, &bucket, &padded_policy(&t, &bucket, 20_481)).await;
    let too_big = put_policy(&t, &bucket, &padded_policy(&t, &bucket, 20_600)).await;
    let still = get_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    if t.is_aws {
        eprintln!(
            "AWS-PROBE: PutBucketPolicy of 20,600 bytes: {} {:?}",
            too_big.status,
            too_big.error_code()
        );
    }
    assert_no_content(&fits, "20,400 bytes");
    assert_no_content(&exact, "20,480 bytes");
    assert_eq!(stored.status, StatusCode::OK, "{:?}", stored.body);
    let expected: Value = serde_json::from_str(&at_limit).unwrap();
    let got: Value = serde_json::from_slice(&stored.body).expect("policy is JSON");
    assert_eq!(
        got["Statement"].as_array().map(Vec::len),
        expected["Statement"].as_array().map(Vec::len)
    );
    if t.is_aws {
        assert_no_content(&over_by_one, "20,481 bytes");
        return;
    }
    for (resp, name) in [(&over_by_one, "20,481 bytes"), (&too_big, "20,600 bytes")] {
        assert_error(
            resp,
            StatusCode::BAD_REQUEST,
            "MaxMessageLengthExceeded",
            name,
        );
    }
    assert_eq!(still.body, stored.body, "a rejected put changed the policy");
}

// unverified: validation order on PutBucketPolicy: Content-MD5 (BadDigest) before the document (MalformedPolicy, unknown principals included) before the size of a parsed policy (MaxMessageLengthExceeded) before BlockPublicPolicy (403 AccessDenied)
// source: observed on AWS 2026-11-30 runs 2 and 3 (400 MalformedPolicy: 20,481 bytes that do not parse)
#[tokio::test]
async fn put_bucket_policy_validation_order() {
    let t = case("put_bucket_policy_validation_order").await;
    let bucket = t.fresh_bucket().await;
    let oversized_garbage = "x".repeat(20_481);
    let wrong_md5 = content_md5("something else");
    let public_with_unknown_user = policy(&[
        statement(r#""*""#, &format!("arn:aws:s3:::{bucket}/*"), ""),
        statement(
            &format!(
                r#"{{"AWS":"arn:aws:iam::{}:user/mucket-u-doesnotexist"}}"#,
                t.account_id
            ),
            &format!("arn:aws:s3:::{bucket}/*"),
            "",
        ),
    ]);
    let public = policy(&[statement(r#""*""#, &format!("arn:aws:s3:::{bucket}/*"), "")]);
    let rows = [
        (
            "oversized and unparseable",
            put_policy(&t, &bucket, &oversized_garbage).await,
            StatusCode::BAD_REQUEST,
            "MalformedPolicy",
        ),
        (
            "oversized with a wrong Content-MD5",
            put_policy_with(
                &t,
                &bucket,
                &oversized_garbage,
                &[("content-md5", &wrong_md5)],
            )
            .await,
            StatusCode::BAD_REQUEST,
            "BadDigest",
        ),
        (
            "unparseable with a wrong Content-MD5",
            put_policy_with(&t, &bucket, "not json", &[("content-md5", &wrong_md5)]).await,
            StatusCode::BAD_REQUEST,
            "BadDigest",
        ),
        (
            "public with an unknown principal",
            put_policy(&t, &bucket, &public_with_unknown_user).await,
            StatusCode::BAD_REQUEST,
            "MalformedPolicy",
        ),
        (
            "public under BlockPublicPolicy",
            put_policy(&t, &bucket, &public).await,
            StatusCode::FORBIDDEN,
            "AccessDenied",
        ),
    ];
    let after = get_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp, status, code) in &rows {
        assert_error(resp, *status, code, name);
    }
    assert_error(&after, StatusCode::NOT_FOUND, "NoSuchBucketPolicy", "Get");
}

// unverified: a bucket recreated under the same name starts without the old bucket's policy
#[tokio::test]
async fn recreated_bucket_has_no_policy() {
    let t = case("recreated_bucket_has_no_policy").await;
    let bucket = t.fresh_bucket().await;
    let put = put_policy(&t, &bucket, &policy(&[account_statement(&t, &bucket)])).await;
    t.client
        .delete_bucket()
        .bucket(&bucket)
        .send()
        .await
        .expect("DeleteBucket");
    let mut create = t.client.create_bucket().bucket(&bucket);
    if t.region != "us-east-1" {
        create = create.create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(BucketLocationConstraint::from(t.region.as_str()))
                .build(),
        );
    }
    create.send().await.expect("CreateBucket again");
    let after = get_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_no_content(&put, "Put");
    assert_error(
        &after,
        StatusCode::NOT_FOUND,
        "NoSuchBucketPolicy",
        "Get after recreate",
    );
}

// unverified: Content-MD5 is optional on PutBucketPolicy and checked when sent (400 BadDigest)
#[tokio::test]
async fn bucket_policy_content_md5() {
    let t = case("bucket_policy_content_md5").await;
    let bucket = t.fresh_bucket().await;
    let body = policy(&[account_statement(&t, &bucket)]);
    let wrong = put_policy_with(
        &t,
        &bucket,
        &body,
        &[("content-md5", &content_md5("something else"))],
    )
    .await;
    let after_wrong = get_policy(&t, &bucket).await;
    let right = put_policy_with(&t, &bucket, &body, &[("content-md5", &content_md5(&body))]).await;
    let without = put_policy(&t, &bucket, &body).await;
    t.destroy_bucket(&bucket).await;

    assert_error(&wrong, StatusCode::BAD_REQUEST, "BadDigest", "wrong MD5");
    assert_error(
        &after_wrong,
        StatusCode::NOT_FOUND,
        "NoSuchBucketPolicy",
        "Get after wrong MD5",
    );
    assert_no_content(&right, "right MD5");
    assert_no_content(&without, "no MD5");
}

fn is_public(resp: &RawResponse) -> Option<String> {
    let text = std::str::from_utf8(&resp.body).ok()?;
    let doc = roxmltree::Document::parse(text).ok()?;
    let root = doc.root_element();
    if root.tag_name().name() != "PolicyStatus" {
        return None;
    }
    root.children()
        .find(|n| n.tag_name().name() == "IsPublic")
        .and_then(|n| n.text())
        .map(str::to_owned)
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-control-block-public-access.html
// unverified: 404 NoSuchBucketPolicy from GetBucketPolicyStatus on a bucket without a policy
#[tokio::test]
async fn bucket_policy_status() {
    let t = case("bucket_policy_status").await;
    let bucket = t.fresh_bucket().await;
    let none = get_policy_status(&t, &bucket).await;
    let put_account = put_policy(&t, &bucket, &policy(&[account_statement(&t, &bucket)])).await;
    let account = get_policy_status(&t, &bucket).await;
    let narrow = policy(&[statement(
        r#""*""#,
        &format!("arn:aws:s3:::{bucket}/*"),
        r#","Condition":{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#,
    )]);
    let put_narrow = put_policy(&t, &bucket, &narrow).await;
    let narrowed = get_policy_status(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &none,
        StatusCode::NOT_FOUND,
        "NoSuchBucketPolicy",
        "no policy",
    );
    assert_no_content(&put_account, "Put account policy");
    assert_eq!(account.status, StatusCode::OK, "{:?}", account.body);
    assert_eq!(is_public(&account).as_deref(), Some("false"));
    assert_no_content(&put_narrow, "Put SourceIp policy");
    assert_eq!(narrowed.status, StatusCode::OK, "{:?}", narrowed.body);
    assert_eq!(is_public(&narrowed).as_deref(), Some("false"));
}

// unverified: 404 NoSuchBucket from every bucket-policy operation on a missing bucket
#[tokio::test]
async fn bucket_policy_missing_bucket() {
    let t = case("bucket_policy_missing_bucket").await;
    let bucket = random_bucket_name();
    let body = policy(&[account_statement(&t, &bucket)]);
    let put = put_policy(&t, &bucket, &body).await;
    let get = get_policy(&t, &bucket).await;
    let delete = delete_policy(&t, &bucket).await;
    let status = get_policy_status(&t, &bucket).await;
    let sdk = t
        .client
        .get_bucket_policy()
        .bucket(&bucket)
        .send()
        .await
        .unwrap_err();

    for (name, resp) in [
        ("Put", &put),
        ("Get", &get),
        ("Delete", &delete),
        ("Status", &status),
    ] {
        assert_error(resp, StatusCode::NOT_FOUND, "NoSuchBucket", name);
    }
    assert_eq!(sdk.code(), Some("NoSuchBucket"), "{sdk:?}");
}

// unverified: Mucket answers 501 (deviation bucket-policy-unsupported-inputs)
#[tokio::test]
async fn bucket_policy_unsupported_inputs_are_501() {
    let t = case("bucket_policy_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let body = policy(&[account_statement(&t, &bucket)]);
    let confirm = put_policy_with(
        &t,
        &bucket,
        &body,
        &[("x-amz-confirm-remove-self-bucket-access", "true")],
    )
    .await;
    let after = get_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &confirm,
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
        "x-amz-confirm-remove-self-bucket-access",
    );
    assert_error(&after, StatusCode::NOT_FOUND, "NoSuchBucketPolicy", "Get");
}

// unverified: Mucket's canonical form (deviation policy-canonical-form); AWS's normalization is unknown
#[tokio::test]
async fn bucket_policy_is_canonical_current_behavior() {
    let t = case("bucket_policy_is_canonical_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let pretty = format!(
        "{{\n  \"Statement\": [\n    {{\n      \"Resource\": \"arn:aws:s3:::{bucket}/*\",\n      \"Action\": [\"s3:GetObject\"],\n      \"Principal\": {{ \"AWS\": [\"{}\"] }},\n      \"Effect\": \"Allow\"\n    }}\n  ],\n  \"Version\": \"2012-10-17\"\n}}\n",
        t.account_id
    );
    let put = put_policy(&t, &bucket, &pretty).await;
    let got = get_policy(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_no_content(&put, "Put");
    assert_eq!(got.status, StatusCode::OK, "{:?}", got.body);
    assert_eq!(
        std::str::from_utf8(&got.body).unwrap(),
        format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{}:root"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/*"}}]}}"#,
            t.account_id
        )
    );
}
