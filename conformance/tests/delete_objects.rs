use std::collections::BTreeSet;

use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::operation::delete_objects::DeleteObjectsOutput;
use aws_sdk_s3::types::{BucketVersioningStatus, Delete, ObjectIdentifier};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    Listed, RawResponse, Target, all_versions, case, put, put_version, set_versioning,
    versioned_bucket,
};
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

async fn sdk_delete_versions(
    t: &Target,
    bucket: &str,
    entries: &[(&str, Option<&str>)],
) -> DeleteObjectsOutput {
    sdk_delete_entries(t, bucket, entries, false).await
}

async fn sdk_delete_entries(
    t: &Target,
    bucket: &str,
    entries: &[(&str, Option<&str>)],
    quiet: bool,
) -> DeleteObjectsOutput {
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
    t.client
        .delete_objects()
        .bucket(bucket)
        .delete(
            Delete::builder()
                .set_objects(Some(objects))
                .quiet(quiet)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .expect("DeleteObjects")
}

/// `(Key, VersionId, DeleteMarker, DeleteMarkerVersionId)` of a `Deleted` entry.
type DeletedEntry = (String, Option<String>, Option<bool>, Option<String>);

/// The `Deleted` entries, sorted on AWS only: its result order differs between runs (request order
/// in run 2, reversed in run 3), while Mucket answers in request order.
fn deleted_entries(t: &Target, out: &DeleteObjectsOutput) -> Vec<DeletedEntry> {
    aws_sorted(
        t,
        out.deleted()
            .iter()
            .map(|d| {
                (
                    d.key().unwrap_or_default().to_owned(),
                    d.version_id().map(str::to_owned),
                    d.delete_marker(),
                    d.delete_marker_version_id().map(str::to_owned),
                )
            })
            .collect(),
    )
}

fn sorted<T: Ord>(mut entries: Vec<T>) -> Vec<T> {
    entries.sort();
    entries
}

fn aws_sorted<T: Ord>(t: &Target, entries: Vec<T>) -> Vec<T> {
    if t.is_aws { sorted(entries) } else { entries }
}

fn entry(
    key: &str,
    version_id: Option<&str>,
    delete_marker: Option<bool>,
    marker_id: Option<&str>,
) -> DeletedEntry {
    (
        key.to_owned(),
        version_id.map(str::to_owned),
        delete_marker,
        marker_id.map(str::to_owned),
    )
}

/// `(key, version id, IsLatest, is a delete marker)` of every listed entry, sorted by key and
/// version id.
fn shape(listed: &[Listed]) -> Vec<(String, String, bool, bool)> {
    let mut shape: Vec<_> = listed
        .iter()
        .map(|l| {
            (
                l.key.clone(),
                l.version_id.clone(),
                l.is_latest,
                l.is_delete_marker,
            )
        })
        .collect();
    shape.sort();
    shape
}

fn latest_marker(listed: &[Listed], key: &str) -> Option<String> {
    listed
        .iter()
        .find(|l| l.key == key && l.is_latest && l.is_delete_marker)
        .map(|l| l.version_id.clone())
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
// source: observed on AWS 2026-11-30 run 2 (400 KeyTooLongError "Your key is too long", <Size>1025</Size><MaxSizeAllowed>1024</MaxSizeAllowed>: one key of 1025 bytes among two others)
// unverified: the other keys are left in place; Size is that of the first key over the limit
#[tokio::test]
async fn delete_objects_key_too_long_fails_the_request() {
    let t = case("delete_objects_key_too_long_fails_the_request").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "a", b"1").await;
    put(&t, &bucket, "b", b"2").await;
    let long = "x".repeat(1025);
    let out = t
        .client
        .delete_objects()
        .bucket(&bucket)
        .delete(
            Delete::builder()
                .set_objects(Some(identifiers(&["a", long.as_str(), "b"])))
                .build()
                .unwrap(),
        )
        .send()
        .await;
    let a = exists(&t, &bucket, "a").await;
    let b = exists(&t, &bucket, "b").await;
    t.destroy_bucket(&bucket).await;

    let err = out.expect_err("DeleteObjects with a key over 1024 bytes");
    assert_eq!(err.raw_response().map(|r| r.status().as_u16()), Some(400));
    assert_eq!(err.code(), Some("KeyTooLongError"));
    assert_eq!(err.message(), Some("Your key is too long"));
    let body = err
        .raw_response()
        .and_then(|r| r.body().bytes())
        .map(String::from_utf8_lossy)
        .unwrap_or_default();
    assert!(
        body.contains("<Size>1025</Size><MaxSizeAllowed>1024</MaxSizeAllowed>"),
        "{body}"
    );
    assert!(a && b);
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

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
#[tokio::test]
async fn delete_objects_creates_markers_in_versioned_bucket() {
    let t = case("delete_objects_creates_markers_in_versioned_bucket").await;
    let bucket = versioned_bucket(&t).await;
    let a = put_version(&t, &bucket, "a", b"1").await;
    let b = put_version(&t, &bucket, "b", b"2").await;
    let out =
        sdk_delete_versions(&t, &bucket, &[("a", None), ("b", None), ("missing", None)]).await;
    let listed = all_versions(&t, &bucket).await;
    let current = t.client.list_objects_v2().bucket(&bucket).send().await;
    t.destroy_bucket(&bucket).await;

    let markers: Vec<Option<String>> = ["a", "b", "missing"]
        .iter()
        .map(|key| latest_marker(&listed, key))
        .collect();
    assert!(markers.iter().all(Option::is_some), "{listed:?}");
    let want: Vec<DeletedEntry> = ["a", "b", "missing"]
        .iter()
        .zip(&markers)
        .map(|(key, marker)| entry(key, None, Some(true), marker.as_deref()))
        .collect();
    assert_eq!(deleted_entries(&t, &out), aws_sorted(&t, want));
    assert!(out.errors().is_empty());
    for (key, id) in [("a", &a), ("b", &b)] {
        assert!(
            listed
                .iter()
                .any(|l| l.key == key && l.version_id == *id && !l.is_latest),
            "{key}: {listed:?}"
        );
    }
    assert!(current.expect("ListObjectsV2").contents().is_empty());
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
#[tokio::test]
async fn delete_objects_by_version_id() {
    let t = case("delete_objects_by_version_id").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let v2 = put_version(&t, &bucket, "k", b"two").await;
    let out = sdk_delete_versions(&t, &bucket, &[("k", Some(&v1))]).await;
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        deleted_entries(&t, &out),
        [entry("k", Some(&v1), None, None)]
    );
    assert!(out.errors().is_empty());
    assert_eq!(shape(&listed), [("k".to_owned(), v2, true, false)]);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
#[tokio::test]
async fn delete_objects_removing_a_marker() {
    let t = case("delete_objects_removing_a_marker").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"x").await;
    let marker = t
        .client
        .delete_object()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .expect("DeleteObject")
        .version_id()
        .expect("delete marker id")
        .to_owned();
    let out = sdk_delete_versions(&t, &bucket, &[("k", Some(&marker))]).await;
    let get = t.client.get_object().bucket(&bucket).key("k").send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        deleted_entries(&t, &out),
        [entry("k", Some(&marker), Some(true), Some(&marker))]
    );
    assert!(out.errors().is_empty());
    assert!(get.is_ok(), "{get:?}");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
// source: observed on AWS 2026-11-30 run 2 (200 with one result per distinct (key, VersionId); result order differs between runs: request order in run 2, reversed in run 3)
// unverified: the listing after it
#[tokio::test]
async fn delete_objects_mixed_entries() {
    let t = case("delete_objects_mixed_entries").await;
    let bucket = versioned_bucket(&t).await;
    let a1 = put_version(&t, &bucket, "a", b"a1").await;
    let b1 = put_version(&t, &bucket, "b", b"b1").await;
    let b2 = put_version(&t, &bucket, "b", b"b2").await;
    let out = sdk_delete_versions(
        &t,
        &bucket,
        &[
            ("b", Some(&b1)),
            ("a", None),
            ("b", Some(&b1)),
            ("a", Some(&b2)),
        ],
    )
    .await;
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    let marker = latest_marker(&listed, "a").expect("a's delete marker is listed");
    assert_eq!(
        deleted_entries(&t, &out),
        aws_sorted(
            &t,
            vec![
                entry("b", Some(&b1), None, None),
                entry("a", None, Some(true), Some(&marker)),
                entry("a", Some(&b2), None, None),
            ]
        ),
    );
    assert!(out.errors().is_empty());
    let mut want = vec![
        ("b".to_owned(), b2, true, false),
        ("a".to_owned(), marker, true, true),
        ("a".to_owned(), a1, false, false),
    ];
    want.sort();
    assert_eq!(shape(&listed), want);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
#[tokio::test]
async fn delete_objects_suspended_and_unversioned() {
    let t = case("delete_objects_suspended_and_unversioned").await;
    let plain = t.fresh_bucket().await;
    put(&t, &plain, "k", b"x").await;
    let unversioned = sdk_delete_versions(&t, &plain, &[("k", None)]).await;
    let suspended_bucket = versioned_bucket(&t).await;
    put(&t, &suspended_bucket, "k", b"x").await;
    set_versioning(&t, &suspended_bucket, BucketVersioningStatus::Suspended).await;
    let suspended = sdk_delete_versions(&t, &suspended_bucket, &[("k", None)]).await;
    t.destroy_bucket(&plain).await;
    t.destroy_bucket(&suspended_bucket).await;

    assert_eq!(
        deleted_entries(&t, &unversioned),
        [entry("k", None, None, None)]
    );
    assert!(unversioned.errors().is_empty());
    assert_eq!(
        deleted_entries(&t, &suspended),
        [entry("k", None, Some(true), Some("null"))]
    );
    assert!(suspended.errors().is_empty());
}

// unverified: per-entry NoSuchVersion error for a malformed or empty VersionId; the other entries proceed. NoSuchVersion for an empty VersionId is this server's extension of the research row (single-object operations answer InvalidArgument for an empty id)
#[tokio::test]
async fn delete_objects_bad_version_id() {
    let t = case("delete_objects_bad_version_id").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "a", b"1").await;
    put(&t, &bucket, "b", b"2").await;
    let before = all_versions(&t, &bucket).await;
    let out = sdk_delete_versions(
        &t,
        &bucket,
        &[("a", Some("abc")), ("b", None), ("a", Some(""))],
    )
    .await;
    let after = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    let errors = sorted(
        out.errors()
            .iter()
            .map(|e| (e.key(), e.version_id(), e.code(), e.message()))
            .collect(),
    );
    let missing = Some("The specified version does not exist.");
    assert_eq!(
        errors,
        sorted(vec![
            (Some("a"), Some("abc"), Some("NoSuchVersion"), missing),
            (Some("a"), Some(""), Some("NoSuchVersion"), missing),
        ])
    );
    let marker = latest_marker(&after, "b");
    assert!(marker.is_some(), "{after:?}");
    assert_eq!(
        deleted_entries(&t, &out),
        [entry("b", None, Some(true), marker.as_deref())]
    );
    let of_a = |listed: &[Listed]| -> Vec<Listed> {
        listed.iter().filter(|l| l.key == "a").cloned().collect()
    };
    assert_eq!(of_a(&after), of_a(&before));
}

// unverified: a nonexistent version is reported Deleted
#[tokio::test]
async fn delete_objects_nonexistent_version_id() {
    let t = case("delete_objects_nonexistent_version_id").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "a", b"1").await;
    let other_id = put_version(&t, &bucket, "other", b"2").await;
    let before = all_versions(&t, &bucket).await;
    let out = sdk_delete_versions(&t, &bucket, &[("a", Some(&other_id))]).await;
    let after = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        deleted_entries(&t, &out),
        [entry("a", Some(&other_id), None, None)]
    );
    assert!(out.errors().is_empty());
    assert_eq!(shape(&after), shape(&before));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
#[tokio::test]
async fn delete_objects_quiet_with_version_ids() {
    let t = case("delete_objects_quiet_with_version_ids").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let v2 = put_version(&t, &bucket, "k", b"two").await;
    let out = sdk_delete_entries(&t, &bucket, &[("k", Some(&v1)), ("k", Some("abc"))], true).await;
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert!(out.deleted().is_empty());
    let errors: Vec<_> = out
        .errors()
        .iter()
        .map(|e| (e.key(), e.version_id(), e.code()))
        .collect();
    assert_eq!(errors, [(Some("k"), Some("abc"), Some("NoSuchVersion"))]);
    assert_eq!(shape(&listed), [("k".to_owned(), v2, true, false)]);
}

// unverified: VersionId null in a never-versioned bucket deletes the object and is reported Deleted with VersionId null
#[tokio::test]
async fn delete_objects_null_version_in_unversioned_bucket() {
    let t = case("delete_objects_null_version_in_unversioned_bucket").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"x").await;
    let out = sdk_delete_versions(&t, &bucket, &[("k", Some("null"))]).await;
    let kept = exists(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        deleted_entries(&t, &out),
        [entry("k", Some("null"), None, None)]
    );
    assert!(out.errors().is_empty());
    assert!(!kept);
}

// source: observed on AWS 2026-11-30 run 2 (200 with one delete-marker result for a key listed twice without VersionId)
// unverified: the listing shows that one marker only
#[tokio::test]
async fn delete_objects_same_key_twice_creates_one_marker() {
    let t = case("delete_objects_same_key_twice_creates_one_marker").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"x").await;
    let out = sdk_delete_versions(&t, &bucket, &[("k", None), ("k", None)]).await;
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    let entries = deleted_entries(&t, &out);
    assert!(out.errors().is_empty());
    assert_eq!(entries.len(), 1, "{entries:?}");
    let (key, version_id, delete_marker, marker_id) = &entries[0];
    assert_eq!(
        (key.as_str(), version_id, delete_marker),
        ("k", &None, &Some(true))
    );
    let marker = marker_id.clone().expect("DeleteMarkerVersionId");
    assert_eq!(latest_marker(&listed, "k").as_ref(), Some(&marker));
    let mut want = vec![
        ("k".to_owned(), v1, false, false),
        ("k".to_owned(), marker, true, true),
    ];
    want.sort();
    assert_eq!(shape(&listed), want);
}
