use std::collections::BTreeSet;

use aws_sdk_s3::types::{BucketVersioningStatus, Tag, Tagging};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    Listed, RawResponse, Target, all_versions, case, put, put_version, set_versioning,
    versioned_bucket,
};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

fn tagging_xml(tags: &[(&str, &str)]) -> String {
    let tags: String = tags
        .iter()
        .map(|(k, v)| format!("<Tag><Key>{k}</Key><Value>{v}</Value></Tag>"))
        .collect();
    format!(
        "<Tagging xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><TagSet>{tags}</TagSet></Tagging>"
    )
}

fn numbered(n: usize) -> Vec<(String, String)> {
    (0..n).map(|i| (format!("k{i}"), "v".to_owned())).collect()
}

fn borrowed(tags: &[(String, String)]) -> Vec<(&str, &str)> {
    tags.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect()
}

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

async fn put_tagging(t: &Target, path: &str, tags: &[(&str, &str)]) -> RawResponse {
    let body = tagging_xml(tags);
    t.raw()
        .request(Method::PUT, path)
        .header("content-md5", &content_md5(&body))
        .body(body)
        .send()
        .await
}

async fn object_tags(t: &Target, bucket: &str, key: &str) -> BTreeSet<(String, String)> {
    let out = t
        .client
        .get_object_tagging()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("getting tags of {bucket}/{key}: {e:?}"));
    out.tag_set()
        .iter()
        .map(|tag| (tag.key().to_owned(), tag.value().to_owned()))
        .collect()
}

fn pairs(tags: &[(&str, &str)]) -> BTreeSet<(String, String)> {
    tags.iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-tagging.html
// source: observed on AWS 2026-11-30 run 2 (200 with x-amz-tagging-count: 2 on HeadObject)
// unverified: the rows after it
#[tokio::test]
async fn put_get_delete_object_tagging() {
    let t = case("put_get_delete_object_tagging").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let path = format!("/{bucket}/k");
    let head_before = t.raw().request(Method::HEAD, &path).send().await;
    t.client
        .put_object_tagging()
        .bucket(&bucket)
        .key("k")
        .tagging(
            Tagging::builder()
                .tag_set(Tag::builder().key("a").value("1").build().unwrap())
                .tag_set(Tag::builder().key("b").value("2").build().unwrap())
                .build()
                .unwrap(),
        )
        .send()
        .await
        .expect("PutObjectTagging");
    let tags = object_tags(&t, &bucket, "k").await;
    let get = t.raw().request(Method::GET, &path).send().await;
    let head = t.raw().request(Method::HEAD, &path).send().await;
    let delete = t
        .raw()
        .request(Method::DELETE, &format!("{path}?tagging"))
        .send()
        .await;
    let tags_after = object_tags(&t, &bucket, "k").await;
    let get_after = t.raw().request(Method::GET, &path).send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(tags, pairs(&[("a", "1"), ("b", "2")]));
    assert_eq!(get.header("x-amz-tagging-count"), Some("2"));
    assert_eq!(head.header("x-amz-tagging-count"), Some("2"));
    for after in [&get, &head] {
        assert_eq!(after.header("etag"), head_before.header("etag"));
        assert_eq!(
            after.header("last-modified"),
            head_before.header("last-modified")
        );
    }
    assert_eq!(delete.status, StatusCode::NO_CONTENT);
    assert!(tags_after.is_empty());
    assert_eq!(get_after.header("x-amz-tagging-count"), None);
}

#[tokio::test]
async fn tagging_header_on_put() {
    let t = case("tagging_header_on_put").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}/k");
    let put_tagged = t
        .raw()
        .request(Method::PUT, &path)
        .header("x-amz-tagging", "a=1&b=x%20y")
        .body("data")
        .send()
        .await;
    let tags = object_tags(&t, &bucket, "k").await;
    let put_plain = t
        .raw()
        .request(Method::PUT, &path)
        .body("data")
        .send()
        .await;
    let tags_after = object_tags(&t, &bucket, "k").await;
    let eleven = (0..11)
        .map(|i| format!("k{i}=v"))
        .collect::<Vec<_>>()
        .join("&");
    let too_many = t
        .raw()
        .request(Method::PUT, &path)
        .header("x-amz-tagging", &eleven)
        .body("data")
        .send()
        .await;
    let duplicate = t
        .raw()
        .request(Method::PUT, &path)
        .header("x-amz-tagging", "a=1&a=2")
        .body("data")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put_tagged.status, StatusCode::OK);
    assert_eq!(tags, pairs(&[("a", "1"), ("b", "x y")]));
    assert_eq!(put_plain.status, StatusCode::OK);
    assert!(tags_after.is_empty());
    assert_eq!(too_many.status, StatusCode::BAD_REQUEST);
    assert_eq!(too_many.error_code().as_deref(), Some("BadRequest"));
    assert_eq!(duplicate.status, StatusCode::BAD_REQUEST);
    assert_eq!(duplicate.error_code().as_deref(), Some("InvalidArgument"));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-tagging.html
// source: observed on AWS 2026-11-30 run 2 (400 BadRequest: PutObjectTagging with eleven tags)
// unverified: the BadRequest message; the rows after it
#[tokio::test]
async fn object_tag_limits() {
    let t = case("object_tag_limits").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let path = format!("/{bucket}/k?tagging");
    let long_key = "k".repeat(129);
    let long_value = "v".repeat(257);
    let eleven = numbered(11);
    let mut rejected = Vec::new();
    for (name, tags) in [
        ("eleven tags", borrowed(&eleven)),
        ("129-character key", vec![(long_key.as_str(), "v")]),
        ("257-character value", vec![("k", long_value.as_str())]),
        ("aws: prefix", vec![("aws:x", "v")]),
        ("duplicate keys", vec![("a", "1"), ("a", "2")]),
        ("invalid character", vec![("a*b", "v")]),
    ] {
        rejected.push((name, put_tagging(&t, &path, &tags).await));
    }
    let max_key = "k".repeat(128);
    let max_value = "v".repeat(256);
    let at_limit = put_tagging(&t, &path, &[(max_key.as_str(), max_value.as_str())]).await;
    let ten = numbered(10);
    let ten_tags = put_tagging(&t, &path, &borrowed(&ten)).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in rejected {
        let code = if name == "eleven tags" {
            "BadRequest"
        } else {
            "InvalidTag"
        };
        assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{name}");
        assert_eq!(resp.error_code().as_deref(), Some(code), "{name}");
    }
    assert_eq!(at_limit.status, StatusCode::OK);
    assert_eq!(ten_tags.status, StatusCode::OK);
}

#[tokio::test]
async fn object_tagging_missing_key() {
    let t = case("object_tagging_missing_key").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}/missing?tagging");
    let get = t.raw().request(Method::GET, &path).send().await;
    let put = put_tagging(&t, &path, &[("a", "1")]).await;
    t.destroy_bucket(&bucket).await;

    for resp in [get, put] {
        assert_eq!(resp.status, StatusCode::NOT_FOUND);
        assert_eq!(resp.error_code().as_deref(), Some("NoSuchKey"));
    }
}

#[tokio::test]
async fn object_tagging_bad_content_md5() {
    let t = case("object_tagging_bad_content_md5").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let path = format!("/{bucket}/k?tagging");
    let wrong = t
        .raw()
        .request(Method::PUT, &path)
        .header("content-md5", &BASE64.encode([0u8; 16]))
        .body(tagging_xml(&[("a", "1")]))
        .send()
        .await;
    let tags = object_tags(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(wrong.status, StatusCode::BAD_REQUEST);
    assert_eq!(wrong.error_code().as_deref(), Some("BadDigest"));
    assert!(tags.is_empty());
}

// source: observed on AWS 2026-11-30 run 2 (204: PutBucketTagging with an empty TagSet)
// unverified: GetBucketTagging after the empty PUT is 404 NoSuchTagSet; the rows after it
#[tokio::test]
async fn put_get_delete_bucket_tagging() {
    let t = case("put_get_delete_bucket_tagging").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}?tagging");
    let fresh = t.raw().request(Method::GET, &path).send().await;
    let put = put_tagging(&t, &path, &[("a", "1"), ("b", "2")]).await;
    t.client
        .put_bucket_tagging()
        .bucket(&bucket)
        .tagging(
            Tagging::builder()
                .tag_set(Tag::builder().key("a").value("1").build().unwrap())
                .tag_set(Tag::builder().key("b").value("2").build().unwrap())
                .build()
                .unwrap(),
        )
        .send()
        .await
        .expect("PutBucketTagging through the SDK");
    let got = t
        .client
        .get_bucket_tagging()
        .bucket(&bucket)
        .send()
        .await
        .expect("GetBucketTagging");
    let tags: BTreeSet<(String, String)> = got
        .tag_set()
        .iter()
        .map(|tag| (tag.key().to_owned(), tag.value().to_owned()))
        .collect();
    let fifty_one = numbered(51);
    let too_many = put_tagging(&t, &path, &borrowed(&fifty_one)).await;
    let empty = put_tagging(&t, &path, &[]).await;
    let after_empty = t.raw().request(Method::GET, &path).send().await;
    let delete = t.raw().request(Method::DELETE, &path).send().await;
    let after = t.raw().request(Method::GET, &path).send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(fresh.status, StatusCode::NOT_FOUND);
    assert_eq!(fresh.error_code().as_deref(), Some("NoSuchTagSet"));
    assert_eq!(put.status, StatusCode::NO_CONTENT);
    assert_eq!(tags, pairs(&[("a", "1"), ("b", "2")]));
    assert_eq!(too_many.status, StatusCode::BAD_REQUEST);
    assert_eq!(too_many.error_code().as_deref(), Some("BadRequest"));
    assert_eq!(empty.status, StatusCode::NO_CONTENT);
    assert_eq!(after_empty.status, StatusCode::NOT_FOUND);
    assert_eq!(after_empty.error_code().as_deref(), Some("NoSuchTagSet"));
    assert_eq!(delete.status, StatusCode::NO_CONTENT);
    assert_eq!(after.status, StatusCode::NOT_FOUND);
    assert_eq!(after.error_code().as_deref(), Some("NoSuchTagSet"));
}

#[tokio::test]
async fn bucket_tagging_requires_content_md5() {
    let t = case("bucket_tagging_requires_content_md5").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}?tagging");
    let body = tagging_xml(&[("a", "1")]);
    let send = |header: Option<(&str, String)>| {
        let mut req = t.raw().request(Method::PUT, &path);
        if let Some((name, value)) = header {
            req = req.header(name, &value);
        }
        req.body(body.clone()).send()
    };
    let missing = send(None).await;
    let wrong = send(Some(("content-md5", BASE64.encode([0u8; 16])))).await;
    let malformed = send(Some(("content-md5", "not base64!".to_owned()))).await;
    let wrong_checksum = send(Some(("x-amz-checksum-crc32", "AAAAAA==".to_owned()))).await;
    let good_md5 = send(Some(("content-md5", content_md5(&body)))).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(missing.status, StatusCode::BAD_REQUEST);
    assert_eq!(missing.error_code().as_deref(), Some("InvalidRequest"));
    assert_eq!(wrong.status, StatusCode::BAD_REQUEST);
    assert_eq!(wrong.error_code().as_deref(), Some("BadDigest"));
    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    assert_eq!(malformed.error_code().as_deref(), Some("InvalidDigest"));
    assert_eq!(wrong_checksum.status, StatusCode::BAD_REQUEST);
    assert_eq!(wrong_checksum.error_code().as_deref(), Some("BadDigest"));
    assert_eq!(good_md5.status, StatusCode::NO_CONTENT);
}

// unverified: x-amz-sdk-checksum-algorithm must name the checksum header sent (400 InvalidRequest), as on PutObject
#[tokio::test]
async fn bucket_tagging_sdk_checksum_algorithm() {
    let t = case("bucket_tagging_sdk_checksum_algorithm").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}?tagging");
    let body = tagging_xml(&[("a", "1")]);
    let mut crc_headers = HeaderMap::new();
    crc_headers.insert("x-amz-checksum-crc32", "AAAAAA==".parse().unwrap());
    let crc = digest_body(&crc_headers, body.as_bytes())
        .checksum
        .expect("crc32 digest")
        .1;
    let md5_only = t
        .raw()
        .request(Method::PUT, &path)
        .header("content-md5", &content_md5(&body))
        .header("x-amz-sdk-checksum-algorithm", "CRC32")
        .body(body.clone())
        .send()
        .await;
    let tags_after_error = t.client.get_bucket_tagging().bucket(&bucket).send().await;
    let matching = t
        .raw()
        .request(Method::PUT, &path)
        .header("x-amz-sdk-checksum-algorithm", "CRC32")
        .header("x-amz-checksum-crc32", &crc)
        .body(body.clone())
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(md5_only.status, StatusCode::BAD_REQUEST);
    assert_eq!(md5_only.error_code().as_deref(), Some("InvalidRequest"));
    assert!(tags_after_error.is_err(), "{tags_after_error:?}");
    assert_eq!(matching.status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn tagging_unsupported_inputs_are_501() {
    let t = case("tagging_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let object = format!("/{bucket}/k?tagging");
    let body = tagging_xml(&[("a", "1")]);
    let md5 = content_md5(&body);
    let mut results = Vec::new();
    for method in [Method::GET, Method::PUT, Method::DELETE] {
        let mut req = t
            .raw()
            .request(method.clone(), &object)
            .header("content-md5", &md5)
            .header("x-amz-request-payer", "requester");
        if method == Method::PUT {
            req = req.body(body.clone());
        }
        results.push((format!("{method} {object}"), req.send().await));
    }
    let tags = object_tags(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in results {
        assert_eq!(resp.status, StatusCode::NOT_IMPLEMENTED, "{name}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("NotImplemented"),
            "{name}"
        );
    }
    assert!(tags.is_empty());
}

async fn tagging_raw(t: &Target, method: Method, path: &str) -> RawResponse {
    if method == Method::PUT {
        return put_tagging(t, path, &[("a", "1")]).await;
    }
    t.raw().request(method, path).send().await
}

async fn version_tags(
    t: &Target,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> (BTreeSet<(String, String)>, Option<String>) {
    let out = t
        .client
        .get_object_tagging()
        .bucket(bucket)
        .key(key)
        .set_version_id(version_id.map(str::to_owned))
        .send()
        .await
        .unwrap_or_else(|e| panic!("getting tags of {bucket}/{key} {version_id:?}: {e:?}"));
    let tags = out
        .tag_set()
        .iter()
        .map(|tag| (tag.key().to_owned(), tag.value().to_owned()))
        .collect();
    (tags, out.version_id().map(str::to_owned))
}

fn sorted(listed: &[Listed]) -> Vec<Listed> {
    let mut listed = listed.to_vec();
    listed.sort_by(|a, b| (&a.key, &a.version_id).cmp(&(&b.key, &b.version_id)));
    listed
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/versioning-workflows.html
// source: observed on AWS 2026-11-30 run 2 (200 with x-amz-tagging-count: 1 on HeadObject ?versionId=<v1>)
// unverified: the rows after it
#[tokio::test]
async fn tagging_addresses_a_version() {
    let t = case("tagging_addresses_a_version").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let v2 = put_version(&t, &bucket, "k", b"two").await;
    let before = all_versions(&t, &bucket).await;
    let v1_path = format!("/{bucket}/k?versionId={v1}");
    let head_before = t.raw().request(Method::HEAD, &v1_path).send().await;
    tokio::time::sleep(t.next_second()).await;
    let tagging_v1 = format!("/{bucket}/k?tagging&versionId={v1}");
    let put = put_tagging(&t, &tagging_v1, &[("a", "1")]).await;
    let head_after = t.raw().request(Method::HEAD, &v1_path).send().await;
    let tagged_v1 = version_tags(&t, &bucket, "k", Some(&v1)).await;
    let latest = version_tags(&t, &bucket, "k", None).await;
    let get_v1 = t.raw().request(Method::GET, &v1_path).send().await;
    let get_latest = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k"))
        .send()
        .await;
    let delete = t.raw().request(Method::DELETE, &tagging_v1).send().await;
    let untagged_v1 = version_tags(&t, &bucket, "k", Some(&v1)).await;
    let after = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::OK);
    assert_eq!(put.header("x-amz-version-id"), Some(v1.as_str()));
    assert_eq!(tagged_v1, (pairs(&[("a", "1")]), Some(v1.clone())));
    assert_eq!(latest, (BTreeSet::new(), Some(v2.clone())));
    assert_eq!(get_v1.header("x-amz-tagging-count"), Some("1"));
    assert_eq!(head_after.status, StatusCode::OK);
    assert_eq!(
        head_after.header("x-amz-tagging-count"),
        Some("1"),
        "HeadObject has the tag count"
    );
    assert!(head_before.header("last-modified").is_some());
    assert_eq!(
        head_after.header("last-modified"),
        head_before.header("last-modified")
    );
    assert_eq!(get_latest.header("x-amz-tagging-count"), None);
    assert_eq!(delete.status, StatusCode::NO_CONTENT);
    assert_eq!(delete.header("x-amz-version-id"), Some(v1.as_str()));
    assert_eq!(untagged_v1, (BTreeSet::new(), Some(v1.clone())));
    let mut expected_ids = vec![v1, v2];
    expected_ids.sort();
    let after = sorted(&after);
    assert_eq!(
        after
            .iter()
            .map(|v| v.version_id.clone())
            .collect::<Vec<_>>(),
        expected_ids
    );
    assert_eq!(after, sorted(&before));
}

// source: observed on AWS 2026-11-30 run 2 (405: GetObjectTagging without versionId when the latest is a delete marker)
// source: observed on AWS 2026-11-30 run 3 (405: PutObjectTagging without versionId when the latest is a delete marker; GET's rows passed)
// unverified: the PUT 405's code and headers; 404 NoSuchKey for DeleteObjectTagging without versionId, where Get and PutObjectTagging answer 405 (AWS has not shown it); 405 MethodNotAllowed for PUT and DELETE with a marker's versionId
#[tokio::test]
async fn tagging_on_delete_marker() {
    let t = case("tagging_on_delete_marker").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"data").await;
    let marker = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}/k"))
        .send()
        .await
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let latest_path = format!("/{bucket}/k?tagging");
    let marker_path = format!("/{bucket}/k?tagging&versionId={marker}");
    let mut results = Vec::new();
    for method in [Method::GET, Method::PUT, Method::DELETE] {
        let latest = tagging_raw(&t, method.clone(), &latest_path).await;
        let by_id = tagging_raw(&t, method.clone(), &marker_path).await;
        results.push((method, latest, by_id));
    }
    t.destroy_bucket(&bucket).await;

    assert!(!marker.is_empty());
    for (method, latest, by_id) in results {
        let (status, code) = if method == Method::DELETE {
            (StatusCode::NOT_FOUND, "NoSuchKey")
        } else {
            (StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed")
        };
        assert_eq!(latest.status, status, "{method}");
        assert_eq!(latest.error_code().as_deref(), Some(code), "{method}");
        assert_eq!(
            latest.header("x-amz-delete-marker"),
            Some("true"),
            "{method}"
        );
        assert_eq!(by_id.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert_eq!(
            by_id.error_code().as_deref(),
            Some("MethodNotAllowed"),
            "{method}"
        );
        assert_eq!(
            by_id.header("x-amz-delete-marker"),
            Some("true"),
            "{method}"
        );
    }
}

// unverified: a malformed or empty versionId is 400 InvalidArgument; another key's version id is 404 NoSuchVersion
#[tokio::test]
async fn tagging_version_id_errors() {
    let t = case("tagging_version_id_errors").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"data").await;
    let other_id = put_version(&t, &bucket, "other", b"y").await;
    let malformed = format!("/{bucket}/k?tagging&versionId=abc");
    let empty = format!("/{bucket}/k?tagging&versionId=");
    let foreign = format!("/{bucket}/k?tagging&versionId={other_id}");
    let mut results = Vec::new();
    for method in [Method::GET, Method::PUT, Method::DELETE] {
        let bad = tagging_raw(&t, method.clone(), &malformed).await;
        let blank = tagging_raw(&t, method.clone(), &empty).await;
        let unknown = tagging_raw(&t, method.clone(), &foreign).await;
        results.push((method, bad, blank, unknown));
    }
    t.destroy_bucket(&bucket).await;

    for (method, bad, blank, unknown) in results {
        assert_eq!(bad.status, StatusCode::BAD_REQUEST, "{method}");
        assert_eq!(
            bad.error_code().as_deref(),
            Some("InvalidArgument"),
            "{method}"
        );
        assert_eq!(blank.status, StatusCode::BAD_REQUEST, "{method}");
        assert_eq!(
            blank.error_code().as_deref(),
            Some("InvalidArgument"),
            "{method}"
        );
        assert_eq!(unknown.status, StatusCode::NOT_FOUND, "{method}");
        assert_eq!(
            unknown.error_code().as_deref(),
            Some("NoSuchVersion"),
            "{method}"
        );
    }
}

// source: observed on AWS 2026-11-30 run 2 (200 without x-amz-version-id: PutObjectTagging ?versionId=null in a never-versioned bucket)
// source: observed on AWS 2026-11-30 run 3 (200 without x-amz-version-id: GetObjectTagging ?versionId=null in a never-versioned bucket)
// unverified: DeleteObjectTagging with versionId=null answers x-amz-version-id: null
#[tokio::test]
async fn tagging_in_unversioned_bucket_with_null() {
    let t = case("tagging_in_unversioned_bucket_with_null").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let plain = put_tagging(&t, &format!("/{bucket}/k?tagging"), &[("a", "1")]).await;
    let null_path = format!("/{bucket}/k?tagging&versionId=null");
    let null = put_tagging(&t, &null_path, &[("b", "2")]).await;
    let tags = object_tags(&t, &bucket, "k").await;
    let get_null = version_tags(&t, &bucket, "k", Some("null")).await;
    let delete_null = t.raw().request(Method::DELETE, &null_path).send().await;
    let after_delete = object_tags(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(plain.status, StatusCode::OK);
    assert_eq!(plain.header("x-amz-version-id"), None);
    assert_eq!(null.status, StatusCode::OK);
    assert_eq!(null.header("x-amz-version-id"), None);
    assert_eq!(tags, pairs(&[("b", "2")]));
    assert_eq!(get_null, (pairs(&[("b", "2")]), None));
    assert_eq!(delete_null.status, StatusCode::NO_CONTENT);
    assert_eq!(delete_null.header("x-amz-version-id"), Some("null"));
    assert!(after_delete.is_empty());
}

// unverified: in a Suspended bucket every tagging response on the null version carries x-amz-version-id: null, with or without versionId=null
#[tokio::test]
async fn tagging_null_version_in_suspended_bucket() {
    let t = case("tagging_null_version_in_suspended_bucket").await;
    let bucket = t.fresh_bucket().await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Suspended).await;
    put(&t, &bucket, "k", b"data").await;
    let mut results = Vec::new();
    for path in [
        format!("/{bucket}/k?tagging"),
        format!("/{bucket}/k?tagging&versionId=null"),
    ] {
        for method in [Method::PUT, Method::GET, Method::DELETE] {
            let resp = tagging_raw(&t, method.clone(), &path).await;
            results.push((format!("{method} {path}"), resp));
        }
    }
    t.destroy_bucket(&bucket).await;

    for (what, resp) in results {
        assert!(resp.status.is_success(), "{what}: {}", resp.status);
        assert_eq!(resp.header("x-amz-version-id"), Some("null"), "{what}");
    }
}
