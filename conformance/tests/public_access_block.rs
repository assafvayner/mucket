use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawResponse, Target, case, random_bucket_name};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

const FLAGS: [&str; 4] = [
    "BlockPublicAcls",
    "IgnorePublicAcls",
    "BlockPublicPolicy",
    "RestrictPublicBuckets",
];

fn configuration(flags: &[(&str, bool)]) -> String {
    let elements: String = flags
        .iter()
        .map(|(name, value)| format!("<{name}>{value}</{name}>"))
        .collect();
    format!(
        r#"<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{elements}</PublicAccessBlockConfiguration>"#
    )
}

fn all_four(acls: bool, ignore: bool, policy: bool, restrict: bool) -> String {
    configuration(&[
        ("BlockPublicAcls", acls),
        ("IgnorePublicAcls", ignore),
        ("BlockPublicPolicy", policy),
        ("RestrictPublicBuckets", restrict),
    ])
}

async fn put_pab(t: &Target, bucket: &str, body: &str) -> RawResponse {
    put_pab_with(t, bucket, body, &[]).await
}

async fn put_pab_with(
    t: &Target,
    bucket: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> RawResponse {
    let mut req = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}?publicAccessBlock"));
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.body(body.to_owned()).send().await
}

async fn get_pab(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::GET, &format!("/{bucket}?publicAccessBlock"))
        .send()
        .await
}

async fn delete_pab(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::DELETE, &format!("/{bucket}?publicAccessBlock"))
        .send()
        .await
}

async fn put_policy(t: &Target, bucket: &str, body: &str) -> RawResponse {
    t.raw()
        .request(Method::PUT, &format!("/{bucket}?policy"))
        .body(body.to_owned())
        .send()
        .await
}

async fn get_policy(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::GET, &format!("/{bucket}?policy"))
        .send()
        .await
}

async fn get_policy_status(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::GET, &format!("/{bucket}?policyStatus"))
        .send()
        .await
}

fn flags(resp: &RawResponse, name: &str) -> BTreeMap<String, String> {
    assert_eq!(resp.status, StatusCode::OK, "{name}: {:?}", resp.body);
    let text = std::str::from_utf8(&resp.body).expect(name);
    let doc = roxmltree::Document::parse(text).expect(name);
    let root = doc.root_element();
    assert_eq!(
        root.tag_name().name(),
        "PublicAccessBlockConfiguration",
        "{name}"
    );
    root.children()
        .filter(|n| n.is_element())
        .map(|n| {
            (
                n.tag_name().name().to_owned(),
                n.text().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

fn expected(values: [bool; 4]) -> BTreeMap<String, String> {
    FLAGS
        .iter()
        .zip(values)
        .map(|(name, value)| ((*name).to_owned(), value.to_string()))
        .collect()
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

fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, name: &str) {
    assert_eq!(resp.status, status, "{name}: {:?}", resp.body);
    assert_eq!(resp.error_code().as_deref(), Some(code), "{name}");
}

fn assert_status(resp: &RawResponse, status: StatusCode, name: &str) {
    assert_eq!(resp.status, status, "{name}: {:?}", resp.body);
}

fn policy(statements: &[String]) -> String {
    format!(
        r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
        statements.join(",")
    )
}

fn statement(effect: &str, principal: &str, action: &str, resource: &str, extra: &str) -> String {
    format!(
        r#"{{"Effect":"{effect}","Principal":{principal},"Action":"{action}","Resource":"{resource}"{extra}}}"#
    )
}

fn objects(bucket: &str) -> String {
    format!("arn:aws:s3:::{bucket}/*")
}

fn public_get(bucket: &str, extra: &str) -> String {
    statement("Allow", r#""*""#, "s3:GetObject", &objects(bucket), extra)
}

fn account_get(t: &Target, bucket: &str) -> String {
    statement(
        "Allow",
        &format!(r#"{{"AWS":"arn:aws:iam::{}:root"}}"#, t.account_id),
        "s3:GetObject",
        &objects(bucket),
        "",
    )
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-control-block-public-access.html
#[tokio::test]
async fn new_bucket_blocks_public_access() {
    let t = case("new_bucket_blocks_public_access").await;
    let bucket = t.fresh_bucket().await;
    let got = get_pab(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(flags(&got, "Get"), expected([true; 4]));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetPublicAccessBlock.html
// unverified: 404 NoSuchPublicAccessBlockConfiguration after Delete; absent elements read back false
#[tokio::test]
async fn put_get_delete_public_access_block() {
    let t = case("put_get_delete_public_access_block").await;
    let bucket = t.fresh_bucket().await;
    let put = put_pab(&t, &bucket, &all_four(true, false, true, false)).await;
    let got = get_pab(&t, &bucket).await;
    let put_partial = put_pab(&t, &bucket, &configuration(&[("BlockPublicPolicy", true)])).await;
    let got_partial = get_pab(&t, &bucket).await;
    let delete = delete_pab(&t, &bucket).await;
    let after = get_pab(&t, &bucket).await;
    let delete_again = delete_pab(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_status(&put, StatusCode::OK, "Put");
    assert_eq!(flags(&got, "Get"), expected([true, false, true, false]));
    assert_status(&put_partial, StatusCode::OK, "Put partial");
    assert_eq!(
        flags(&got_partial, "Get partial"),
        expected([false, false, true, false])
    );
    assert_status(&delete, StatusCode::NO_CONTENT, "Delete");
    assert!(delete.body.is_empty(), "{:?}", delete.body);
    assert_error(
        &after,
        StatusCode::NOT_FOUND,
        "NoSuchPublicAccessBlockConfiguration",
        "Get after Delete",
    );
    assert_eq!(
        after.error_field("Message").as_deref(),
        Some("The public access block configuration was not found")
    );
    assert_status(&delete_again, StatusCode::NO_CONTENT, "Delete again");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-control-block-public-access.html
// unverified: the rejection is 403 AccessDenied
#[tokio::test]
async fn block_public_policy_rejects_public_policy() {
    let t = case("block_public_policy_rejects_public_policy").await;
    let bucket = t.fresh_bucket().await;
    let public = policy(&[public_get(&bucket, "")]);
    let rejected = put_policy(&t, &bucket, &public).await;
    let none = get_policy(&t, &bucket).await;
    let account = put_policy(&t, &bucket, &policy(&[account_get(&t, &bucket)])).await;
    let wide = policy(&[public_get(
        &bucket,
        r#","Condition":{"IpAddress":{"aws:SourceIp":"0.0.0.0/1"}}"#,
    )]);
    let wide_rejected = put_policy(&t, &bucket, &wide).await;
    let still_account = get_policy(&t, &bucket).await;
    let relax = put_pab(&t, &bucket, &all_four(true, true, false, true)).await;
    let accepted = t.put_public_policy(&bucket, &public).await;
    let block = put_pab(&t, &bucket, &all_four(true, true, true, true)).await;
    let kept = get_policy(&t, &bucket).await;
    let kept_status = get_policy_status(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &rejected,
        StatusCode::FORBIDDEN,
        "AccessDenied",
        "public policy",
    );
    assert_error(
        &none,
        StatusCode::NOT_FOUND,
        "NoSuchBucketPolicy",
        "Get after rejection",
    );
    assert_status(&account, StatusCode::NO_CONTENT, "account policy");
    assert_error(
        &wide_rejected,
        StatusCode::FORBIDDEN,
        "AccessDenied",
        "0.0.0.0/1 policy",
    );
    assert_status(&still_account, StatusCode::OK, "Get after /1 rejection");
    assert!(
        !String::from_utf8_lossy(&still_account.body).contains("0.0.0.0/1"),
        "{:?}",
        still_account.body
    );
    assert_status(&relax, StatusCode::OK, "Put BlockPublicPolicy false");
    assert_status(&accepted, StatusCode::NO_CONTENT, "public policy unblocked");
    assert_status(&block, StatusCode::OK, "Put all four true");
    assert_status(&kept, StatusCode::OK, "Get after re-block");
    let doc: serde_json::Value = serde_json::from_slice(&kept.body).expect("policy is JSON");
    assert_eq!(doc["Statement"][0]["Principal"], "*", "{doc}");
    assert_eq!(is_public(&kept_status).as_deref(), Some("true"));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-control-block-public-access.html
#[tokio::test]
async fn public_policy_status() {
    let t = case("public_policy_status").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    let mut results = Vec::new();
    let documents = [
        ("public", policy(&[public_get(&bucket, "")]), "true"),
        (
            "SourceIp /24",
            policy(&[public_get(
                &bucket,
                r#","Condition":{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#,
            )]),
            "false",
        ),
        (
            "account plus public ListBucket",
            policy(&[
                account_get(&t, &bucket),
                statement(
                    "Allow",
                    r#""*""#,
                    "s3:ListBucket",
                    &format!("arn:aws:s3:::{bucket}"),
                    "",
                ),
            ]),
            "true",
        ),
        (
            "account plus Deny *",
            policy(&[
                account_get(&t, &bucket),
                statement("Deny", r#""*""#, "s3:GetObject", &objects(&bucket), ""),
            ]),
            "false",
        ),
    ];
    for (name, document, want) in &documents {
        let put = t.put_public_policy(&bucket, document).await;
        let status = get_policy_status(&t, &bucket).await;
        results.push((*name, put, status, *want));
    }
    t.destroy_bucket(&bucket).await;

    for (name, put, status, want) in results {
        assert_status(&put, StatusCode::NO_CONTENT, name);
        assert_status(&status, StatusCode::OK, name);
        assert_eq!(is_public(&status).as_deref(), Some(want), "{name}");
    }
}

// unverified: 404 NoSuchBucket from each operation on a missing bucket; 400 MalformedXML for a body that is not XML; 400 BadDigest for a wrong Content-MD5
#[tokio::test]
async fn public_access_block_errors() {
    let t = case("public_access_block_errors").await;
    let missing = random_bucket_name();
    let body = all_four(true, true, true, true);
    let put_missing = put_pab(&t, &missing, &body).await;
    let get_missing = get_pab(&t, &missing).await;
    let delete_missing = delete_pab(&t, &missing).await;
    let bucket = t.fresh_bucket().await;
    let not_xml = put_pab(&t, &bucket, "not xml").await;
    let wrong_md5 = BASE64.encode(digest_body(&HeaderMap::new(), b"other").md5);
    let bad_digest = put_pab_with(
        &t,
        &bucket,
        &all_four(false, false, false, false),
        &[("content-md5", &wrong_md5)],
    )
    .await;
    let after = get_pab(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in [
        ("Put", &put_missing),
        ("Get", &get_missing),
        ("Delete", &delete_missing),
    ] {
        assert_error(resp, StatusCode::NOT_FOUND, "NoSuchBucket", name);
    }
    assert_error(&not_xml, StatusCode::BAD_REQUEST, "MalformedXML", "not xml");
    assert_error(
        &bad_digest,
        StatusCode::BAD_REQUEST,
        "BadDigest",
        "wrong Content-MD5",
    );
    assert_eq!(flags(&after, "Get after errors"), expected([true; 4]));
}
