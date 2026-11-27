use std::collections::BTreeSet;

use aws_sdk_s3::types::{Delete, ObjectIdentifier};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawResponse, Target, case, put};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

fn identifiers(keys: &[&str]) -> Vec<ObjectIdentifier> {
    keys.iter()
        .map(|k| ObjectIdentifier::builder().key(*k).build().unwrap())
        .collect()
}

async fn sdk_delete(
    t: &Target,
    bucket: &str,
    keys: &[&str],
    quiet: bool,
) -> aws_sdk_s3::operation::delete_objects::DeleteObjectsOutput {
    t.client
        .delete_objects()
        .bucket(bucket)
        .delete(
            Delete::builder()
                .set_objects(Some(identifiers(keys)))
                .quiet(quiet)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .expect("DeleteObjects")
}

fn escape(key: &str) -> String {
    key.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn delete_xml(objects: &str) -> String {
    format!("<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{objects}</Delete>")
}

fn keys_xml(keys: &[String]) -> String {
    delete_xml(
        &keys
            .iter()
            .map(|k| format!("<Object><Key>{}</Key></Object>", escape(k)))
            .collect::<String>(),
    )
}

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

async fn raw_delete(t: &Target, bucket: &str, body: &str, extra: &[(&str, &str)]) -> RawResponse {
    let mut req = t
        .raw()
        .request(Method::POST, &format!("/{bucket}?delete"))
        .header("content-md5", &content_md5(body));
    for (name, value) in extra {
        req = req.header(name, value);
    }
    req.body(body.to_owned()).send().await
}

async fn exists(t: &Target, bucket: &str, key: &str) -> bool {
    t.client
        .head_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .is_ok()
}

fn deleted_keys(
    out: &aws_sdk_s3::operation::delete_objects::DeleteObjectsOutput,
) -> BTreeSet<String> {
    out.deleted()
        .iter()
        .map(|d| d.key().unwrap_or_default().to_owned())
        .collect()
}

fn set(keys: &[&str]) -> BTreeSet<String> {
    keys.iter().map(|k| (*k).to_owned()).collect()
}

fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, what: &str) {
    assert_eq!(resp.status, status, "{what}");
    assert_eq!(resp.error_code().as_deref(), Some(code), "{what}");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
#[tokio::test]
async fn delete_objects_reports_each_key() {
    let t = case("delete_objects_reports_each_key").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "a", b"1").await;
    put(&t, &bucket, "b", b"2").await;
    let out = sdk_delete(&t, &bucket, &["a", "b", "missing"], false).await;
    let a = exists(&t, &bucket, "a").await;
    let b = exists(&t, &bucket, "b").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(deleted_keys(&out), set(&["a", "b", "missing"]));
    assert!(out.errors().is_empty());
    assert!(!a && !b);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
#[tokio::test]
async fn quiet_mode_reports_only_errors() {
    let t = case("quiet_mode_reports_only_errors").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "a", b"1").await;
    let out = sdk_delete(&t, &bucket, &["a", "missing"], true).await;
    let a = exists(&t, &bucket, "a").await;
    t.destroy_bucket(&bucket).await;

    assert!(out.deleted().is_empty());
    assert!(out.errors().is_empty());
    assert!(!a);
}

#[tokio::test]
async fn more_than_1000_keys_is_malformed_xml() {
    let t = case("more_than_1000_keys_is_malformed_xml").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k0", b"1").await;
    let keys: Vec<String> = (0..1001).map(|i| format!("k{i}")).collect();
    let resp = raw_delete(&t, &bucket, &keys_xml(&keys), &[]).await;
    let kept = exists(&t, &bucket, "k0").await;
    let at_limit = raw_delete(&t, &bucket, &keys_xml(&keys[..1000]), &[]).await;
    t.destroy_bucket(&bucket).await;

    assert_error(&resp, StatusCode::BAD_REQUEST, "MalformedXML", "1001 keys");
    assert!(kept);
    assert_eq!(at_limit.status, StatusCode::OK);
}

#[tokio::test]
async fn empty_delete_is_malformed_xml() {
    let t = case("empty_delete_is_malformed_xml").await;
    let bucket = t.fresh_bucket().await;
    let resp = raw_delete(&t, &bucket, "<Delete></Delete>", &[]).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &resp,
        StatusCode::BAD_REQUEST,
        "MalformedXML",
        "empty Delete",
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
#[tokio::test]
async fn delete_objects_requires_content_md5() {
    let t = case("delete_objects_requires_content_md5").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "a", b"1").await;
    let body = keys_xml(&["a".to_owned()]);
    let path = format!("/{bucket}?delete");
    let send = |header: Option<(&str, String)>| {
        let mut req = t.raw().request(Method::POST, &path);
        if let Some((name, value)) = header {
            req = req.header(name, &value);
        }
        req.body(body.clone()).send()
    };
    let missing = send(None).await;
    let wrong = send(Some(("content-md5", BASE64.encode([0u8; 16])))).await;
    let wrong_checksum = send(Some(("x-amz-checksum-crc32", "AAAAAA==".to_owned()))).await;
    let kept = exists(&t, &bucket, "a").await;
    let good = send(Some(("content-md5", content_md5(&body)))).await;
    let gone = !exists(&t, &bucket, "a").await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &missing,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "missing",
    );
    assert_error(&wrong, StatusCode::BAD_REQUEST, "BadDigest", "wrong md5");
    assert_error(
        &wrong_checksum,
        StatusCode::BAD_REQUEST,
        "BadDigest",
        "wrong crc32",
    );
    assert!(kept);
    assert_eq!(good.status, StatusCode::OK);
    assert!(gone);
}

#[tokio::test]
async fn delete_objects_awkward_keys() {
    let t = case("delete_objects_awkward_keys").await;
    let bucket = t.fresh_bucket().await;
    let long = "x".repeat(1024);
    let keys = ["a&b", "<x>", "sp ace", "ünï", long.as_str()];
    for key in keys {
        t.client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(aws_sdk_s3::primitives::ByteStream::from_static(b"d"))
            .send()
            .await
            .unwrap_or_else(|e| panic!("put {key:?}: {e:?}"));
    }
    let out = sdk_delete(&t, &bucket, &keys, false).await;
    let mut remaining = Vec::new();
    for key in keys {
        if exists(&t, &bucket, key).await {
            remaining.push(key);
        }
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        deleted_keys(&out),
        keys.iter().map(|k| (*k).to_owned()).collect()
    );
    assert!(out.errors().is_empty());
    assert!(remaining.is_empty(), "still present: {remaining:?}");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
#[tokio::test]
async fn delete_objects_key_too_long_is_a_per_key_error() {
    let t = case("delete_objects_key_too_long_is_a_per_key_error").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "a", b"1").await;
    put(&t, &bucket, "b", b"2").await;
    let long = "x".repeat(1025);
    let out = sdk_delete(&t, &bucket, &["a", long.as_str(), "b"], false).await;
    let a = exists(&t, &bucket, "a").await;
    let b = exists(&t, &bucket, "b").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(deleted_keys(&out), set(&["a", "b"]));
    assert_eq!(out.errors().len(), 1);
    let error = &out.errors()[0];
    assert_eq!(error.code(), Some("KeyTooLongError"));
    assert_eq!(error.key(), Some(long.as_str()));
    assert!(!a && !b);
}

#[tokio::test]
async fn delete_objects_unsupported_inputs_are_501() {
    let t = case("delete_objects_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "a", b"1").await;
    let mut results = Vec::new();
    for (name, object) in [
        ("VersionId", "<VersionId>null</VersionId>"),
        ("ETag", "<ETag>\"abc\"</ETag>"),
        (
            "LastModifiedTime",
            "<LastModifiedTime>Wed, 01 Jan 2020 00:00:00 GMT</LastModifiedTime>",
        ),
        ("Size", "<Size>1</Size>"),
    ] {
        let body = delete_xml(&format!("<Object><Key>a</Key>{object}</Object>"));
        results.push((name, raw_delete(&t, &bucket, &body, &[]).await));
    }
    let body = keys_xml(&["a".to_owned()]);
    for (name, value) in [
        ("x-amz-mfa", "123456 654321"),
        ("x-amz-bypass-governance-retention", "true"),
        ("x-amz-request-payer", "requester"),
        ("x-amz-expected-bucket-owner", "123456789012"),
    ] {
        results.push((name, raw_delete(&t, &bucket, &body, &[(name, value)]).await));
    }
    let kept = exists(&t, &bucket, "a").await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", name);
    }
    assert!(kept);
}
