use std::collections::HashMap;
use std::time::{Duration, SystemTime};

use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumType, MetadataDirective, ServerSideEncryption, StorageClass,
    TaggingDirective,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{MIB, RawResponse, Target, case, filled, get_body, multipart_put};
use http::{Method, StatusCode};
use md5::{Digest as _, Md5};

const BODY: &[u8] = b"copy me, byte for byte";

type Headers = Vec<(String, String)>;

fn etag_of(bytes: &[u8]) -> String {
    format!("\"{:x}\"", Md5::digest(bytes))
}

fn digest_of(algo: aws_smithy_checksums::ChecksumAlgorithm, bytes: &[u8]) -> String {
    let mut hasher = algo.into_impl();
    hasher.update(bytes);
    hasher.header_value().to_str().unwrap().to_owned()
}

fn failure<T, E: ProvideErrorMetadata>(
    result: &Result<T, SdkError<E>>,
) -> (Option<u16>, Option<String>) {
    match result {
        Ok(_) => (Some(200), None),
        Err(e) => (
            e.raw_response().map(|r| r.status().as_u16()),
            e.code().map(str::to_owned),
        ),
    }
}

fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, what: &str) {
    assert_eq!(resp.status, status, "{what}");
    assert_eq!(resp.error_code().as_deref(), Some(code), "{what}");
}

/// `x-amz-copy-source` for `bucket/key`, every byte but unreserved ones and `/` percent-encoded.
fn copy_source(bucket: &str, key: &str) -> String {
    let mut out = format!("{bucket}/");
    for b in key.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~/".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

async fn put_body(t: &Target, bucket: &str, key: &str, body: &'static [u8]) -> String {
    t.client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from_static(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key}: {e:?}"))
        .e_tag()
        .expect("etag")
        .to_owned()
}

async fn tags_of(t: &Target, bucket: &str, key: &str) -> HashMap<String, String> {
    t.client
        .get_object_tagging()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("tags of {bucket}/{key}: {e:?}"))
        .tag_set()
        .iter()
        .map(|tag| (tag.key().to_owned(), tag.value().to_owned()))
        .collect()
}

fn pairs(items: &[(&str, &str)]) -> HashMap<String, String> {
    items
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[tokio::test]
async fn copy_copies_bytes_metadata_and_tags() {
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
    let t = case("copy_copies_bytes_metadata_and_tags").await;
    let src = t.fresh_bucket().await;
    let dst = t.fresh_bucket().await;
    let put = t
        .client
        .put_object()
        .bucket(&src)
        .key("k")
        .content_type("text/plain")
        .cache_control("max-age=60")
        .metadata("color", "blue")
        .tagging("a=1")
        .storage_class(StorageClass::StandardIa)
        .body(ByteStream::from_static(BODY))
        .send()
        .await
        .unwrap();
    let copy = t
        .client
        .copy_object()
        .bucket(&dst)
        .key("copied")
        .copy_source(copy_source(&src, "k"))
        .send()
        .await;
    let get = t
        .client
        .get_object()
        .bucket(&dst)
        .key("copied")
        .send()
        .await;
    let tags = tags_of(&t, &dst, "copied").await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{dst}/copied"))
        .send()
        .await;
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&dst).await;

    let result = copy.unwrap().copy_object_result.expect("CopyObjectResult");
    assert_eq!(result.e_tag(), put.e_tag());
    let get = get.unwrap();
    assert_eq!(result.last_modified(), get.last_modified());
    assert!(result.last_modified().is_some());
    assert_eq!(get.content_type(), Some("text/plain"));
    assert_eq!(get.cache_control(), Some("max-age=60"));
    assert_eq!(get.metadata().unwrap(), &pairs(&[("color", "blue")]));
    assert_eq!(get.body.collect().await.unwrap().to_vec(), BODY);
    assert_eq!(tags, pairs(&[("a", "1")]));
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(head.header("x-amz-storage-class"), None);
}

#[tokio::test]
async fn metadata_directive_replace() {
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
    let t = case("metadata_directive_replace").await;
    let bucket = t.fresh_bucket().await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .content_type("text/plain")
        .cache_control("max-age=60")
        .metadata("color", "blue")
        .body(ByteStream::from_static(BODY))
        .send()
        .await
        .unwrap();
    let copy = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("replaced")
        .copy_source(copy_source(&bucket, "k"))
        .metadata_directive(MetadataDirective::Replace)
        .content_type("application/json")
        .metadata("x", "1")
        .send()
        .await;
    let head = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("replaced")
        .send()
        .await;
    let body = get_body(&t, &bucket, "replaced").await;
    let unknown = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/unknown"))
        .header("x-amz-copy-source", &copy_source(&bucket, "k"))
        .header("x-amz-metadata-directive", "FOO")
        .send()
        .await;
    let unknown_head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/unknown"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    copy.unwrap();
    let head = head.unwrap();
    assert_eq!(head.content_type(), Some("application/json"));
    assert_eq!(head.metadata().unwrap(), &pairs(&[("x", "1")]));
    assert_eq!(head.cache_control(), None);
    assert_eq!(body, BODY);
    assert_error(
        &unknown,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "metadata directive FOO",
    );
    assert_eq!(unknown_head.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn tagging_directive() {
    // unverified: x-amz-tagging is ignored under the default COPY directive, REPLACE without
    // x-amz-tagging leaves no tags, and an unknown directive is 400 InvalidArgument.
    let t = case("tagging_directive").await;
    let bucket = t.fresh_bucket().await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .tagging("a=1")
        .body(ByteStream::from_static(BODY))
        .send()
        .await
        .unwrap();
    let source = copy_source(&bucket, "k");
    let copy = |key: &'static str| {
        t.client
            .copy_object()
            .bucket(&bucket)
            .key(key)
            .copy_source(&source)
    };
    let replaced = copy("replaced")
        .tagging_directive(TaggingDirective::Replace)
        .tagging("b=2")
        .send()
        .await;
    let cleared = copy("cleared")
        .tagging_directive(TaggingDirective::Replace)
        .send()
        .await;
    let default = copy("default").tagging("b=2").send().await;
    let explicit = copy("explicit")
        .tagging_directive(TaggingDirective::Copy)
        .tagging("b=2")
        .send()
        .await;
    let unknown = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/unknown"))
        .header("x-amz-copy-source", &source)
        .header("x-amz-tagging-directive", "FOO")
        .send()
        .await;
    let mut tags = Vec::new();
    for key in ["replaced", "cleared", "default", "explicit"] {
        tags.push((key, tags_of(&t, &bucket, key).await));
    }
    t.destroy_bucket(&bucket).await;

    replaced.unwrap();
    cleared.unwrap();
    default.unwrap();
    explicit.unwrap();
    for (key, tags) in tags {
        let expected = match key {
            "replaced" => pairs(&[("b", "2")]),
            "cleared" => HashMap::new(),
            _ => pairs(&[("a", "1")]),
        };
        assert_eq!(tags, expected, "{key}");
    }
    assert_error(
        &unknown,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "tagging directive FOO",
    );
}

#[tokio::test]
async fn copy_to_self() {
    // source: https://github.com/ceph/s3-tests/blob/master/s3tests/functional/test_s3.py
    // unverified: the 200s for a storage class or x-amz-server-side-encryption header are
    // inferred from the error message.
    let t = case("copy_to_self").await;
    let bucket = t.fresh_bucket().await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .metadata("old", "1")
        .body(ByteStream::from_static(BODY))
        .send()
        .await
        .unwrap();
    let source = copy_source(&bucket, "k");
    let copy = || {
        t.client
            .copy_object()
            .bucket(&bucket)
            .key("k")
            .copy_source(&source)
    };
    let unchanged = copy().send().await;
    let replaced = copy()
        .metadata_directive(MetadataDirective::Replace)
        .metadata("new", "2")
        .send()
        .await;
    let replaced_head = t.client.head_object().bucket(&bucket).key("k").send().await;
    let class = copy().storage_class(StorageClass::GlacierIr).send().await;
    let class_head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    let sse = copy()
        .server_side_encryption(ServerSideEncryption::Aes256)
        .send()
        .await;
    let body = get_body(&t, &bucket, "k").await;
    let final_head = t.client.head_object().bucket(&bucket).key("k").send().await;
    t.destroy_bucket(&bucket).await;

    let (status, code) = failure(&unchanged);
    assert_eq!(status, Some(400));
    assert_eq!(code.as_deref(), Some("InvalidRequest"));
    replaced.unwrap();
    assert_eq!(
        replaced_head.unwrap().metadata().unwrap(),
        &pairs(&[("new", "2")])
    );
    class.unwrap();
    assert_eq!(class_head.header("x-amz-storage-class"), Some("GLACIER_IR"));
    sse.unwrap();
    assert_eq!(body, BODY);
    let final_head = final_head.unwrap();
    assert_eq!(final_head.metadata().unwrap(), &pairs(&[("new", "2")]));
    assert_eq!(final_head.storage_class(), None);
}

#[tokio::test]
async fn copy_multipart_source() {
    // unverified: a copy of a multipart object is one object whose ETag is the MD5 of its bytes.
    let t = case("copy_multipart_source").await;
    let bucket = t.fresh_bucket().await;
    let parts = vec![filled(5 * MIB, 0x31), filled(5 * MIB + 1, 0x7a)];
    let whole = parts.concat();
    let source_etag = multipart_put(&t, &bucket, "mp", &parts).await;
    let copy = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("copied")
        .copy_source(copy_source(&bucket, "mp"))
        .send()
        .await;
    let body = get_body(&t, &bucket, "copied").await;
    t.destroy_bucket(&bucket).await;

    assert!(source_etag.ends_with("-2\""), "{source_etag}");
    let result = copy.unwrap().copy_object_result.expect("CopyObjectResult");
    assert_eq!(result.e_tag(), Some(etag_of(&whole).as_str()));
    assert_eq!(body.len(), whole.len());
    assert_eq!(etag_of(&body), etag_of(&whole));
}

#[tokio::test]
async fn copy_source_conditionals() {
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
    let t = case("copy_source_conditionals").await;
    let bucket = t.fresh_bucket().await;
    let etag = put_body(&t, &bucket, "k", BODY).await;
    let hour_ago = DateTime::from(SystemTime::now() - Duration::from_secs(3600));
    let hour_ahead = DateTime::from(SystemTime::now() + Duration::from_secs(3600));
    let source = copy_source(&bucket, "k");
    let copy = |key: &'static str| {
        t.client
            .copy_object()
            .bucket(&bucket)
            .key(key)
            .copy_source(&source)
    };
    let mut results = vec![
        (
            "if-match wrong",
            "d1",
            copy("d1").copy_source_if_match("\"0123\"").send().await,
            412,
        ),
        (
            "if-none-match etag",
            "d2",
            copy("d2").copy_source_if_none_match(&etag).send().await,
            412,
        ),
        (
            "if-unmodified-since hour ago",
            "d3",
            copy("d3")
                .copy_source_if_unmodified_since(hour_ago)
                .send()
                .await,
            412,
        ),
        (
            "if-modified-since hour ahead",
            "d4",
            copy("d4")
                .copy_source_if_modified_since(hour_ahead)
                .send()
                .await,
            412,
        ),
        (
            "if-match right, if-unmodified-since hour ago",
            "d5",
            copy("d5")
                .copy_source_if_match(&etag)
                .copy_source_if_unmodified_since(hour_ago)
                .send()
                .await,
            200,
        ),
        (
            "if-none-match etag, if-modified-since hour ago",
            "d6",
            copy("d6")
                .copy_source_if_none_match(&etag)
                .copy_source_if_modified_since(hour_ago)
                .send()
                .await,
            412,
        ),
    ];
    let mut heads = Vec::new();
    for (_, key, _, _) in &results {
        heads.push(
            t.raw()
                .request(Method::HEAD, &format!("/{bucket}/{key}"))
                .send()
                .await
                .status,
        );
    }
    t.destroy_bucket(&bucket).await;

    for ((what, _, result, expected), head) in results.drain(..).zip(heads) {
        let (status, code) = failure(&result);
        assert_eq!(status, Some(expected), "{what}");
        if expected == 412 {
            assert_eq!(code.as_deref(), Some("PreconditionFailed"), "{what}");
            assert_eq!(head, StatusCode::NOT_FOUND, "{what}");
        } else {
            assert_eq!(head, StatusCode::OK, "{what}");
        }
    }
}

#[tokio::test]
async fn copy_missing_source() {
    // unverified: a copy source without a key is rejected with 400 InvalidArgument.
    let t = case("copy_missing_source").await;
    let bucket = t.fresh_bucket().await;
    let missing_key = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("d")
        .copy_source(copy_source(&bucket, "missing"))
        .send()
        .await;
    let missing_bucket = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("d")
        .copy_source(copy_source(&conformance::random_bucket_name(), "k"))
        .send()
        .await;
    let malformed = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/d"))
        .header("x-amz-copy-source", "nobucket")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        failure(&missing_key),
        (Some(404), Some("NoSuchKey".to_owned()))
    );
    assert_eq!(
        failure(&missing_bucket),
        (Some(404), Some("NoSuchBucket".to_owned()))
    );
    assert_error(
        &malformed,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "x-amz-copy-source: nobucket",
    );
}

#[tokio::test]
async fn copy_awkward_source_key() {
    let t = case("copy_awkward_source_key").await;
    let bucket = t.fresh_bucket().await;
    let key = "sp ace/pl+us/ünï";
    put_body(&t, &bucket, key, BODY).await;
    let copy = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("copied")
        .copy_source(copy_source(&bucket, key))
        .send()
        .await;
    let body = get_body(&t, &bucket, "copied").await;
    t.destroy_bucket(&bucket).await;

    copy.unwrap();
    assert_eq!(body, BODY);
}

#[tokio::test]
async fn copy_checksum_algorithm() {
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
    let t = case("copy_checksum_algorithm").await;
    let bucket = t.fresh_bucket().await;
    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(BODY))
        .send()
        .await
        .unwrap();
    let source = copy_source(&bucket, "k");
    let plain = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("plain")
        .copy_source(&source)
        .send()
        .await;
    let sha256 = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("sha256")
        .copy_source(&source)
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let crc32 = put
        .checksum_crc32()
        .expect("SDK default CRC32 on PutObject");
    assert_eq!(
        crc32,
        digest_of(aws_smithy_checksums::ChecksumAlgorithm::Crc32, BODY)
    );
    let plain = plain.unwrap().copy_object_result.expect("CopyObjectResult");
    assert_eq!(plain.checksum_crc32(), Some(crc32));
    assert_eq!(plain.checksum_type(), Some(&ChecksumType::FullObject));
    let sha256 = sha256
        .unwrap()
        .copy_object_result
        .expect("CopyObjectResult");
    assert_eq!(
        sha256.checksum_sha256(),
        Some(digest_of(aws_smithy_checksums::ChecksumAlgorithm::Sha256, BODY).as_str())
    );
    assert_eq!(sha256.checksum_crc32(), None);
}

#[tokio::test]
async fn copy_unsupported_inputs_are_501() {
    let t = case("copy_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put_body(&t, &bucket, "src", BODY).await;
    let source = copy_source(&bucket, "src");
    let sse_key = BASE64.encode([7u8; 32]);
    let sse_key_md5 = BASE64.encode(Md5::digest([7u8; 32]));
    let sse_c = |prefix: &str| -> Headers {
        vec![
            (
                format!("{prefix}-server-side-encryption-customer-algorithm"),
                "AES256".to_owned(),
            ),
            (
                format!("{prefix}-server-side-encryption-customer-key"),
                sse_key.clone(),
            ),
            (
                format!("{prefix}-server-side-encryption-customer-key-md5"),
                sse_key_md5.clone(),
            ),
        ]
    };
    let one = |name: &str, value: &str| vec![(name.to_owned(), value.to_owned())];
    let versioned = format!("{source}?versionId=null");
    let cases: Vec<(&str, Option<&str>, Headers)> = vec![
        ("source versionId", Some(versioned.as_str()), vec![]),
        (
            "access point source",
            Some("arn:aws:s3:us-east-1:123456789012:accesspoint/my-ap/object/src"),
            vec![],
        ),
        (
            "outposts source",
            Some(
                "arn:aws:s3-outposts:us-east-1:123456789012:outpost/op-01234567890123456/object/src",
            ),
            vec![],
        ),
        (
            "SSE aws:kms",
            None,
            one("x-amz-server-side-encryption", "aws:kms"),
        ),
        (
            "KMS key id",
            None,
            one("x-amz-server-side-encryption-aws-kms-key-id", "key"),
        ),
        (
            "KMS context",
            None,
            one("x-amz-server-side-encryption-context", "e30="),
        ),
        (
            "bucket key",
            None,
            one("x-amz-server-side-encryption-bucket-key-enabled", "true"),
        ),
        ("SSE-C", None, sse_c("x-amz")),
        ("copy-source SSE-C", None, sse_c("x-amz-copy-source")),
        (
            "object-lock mode",
            None,
            one("x-amz-object-lock-mode", "GOVERNANCE"),
        ),
        (
            "object-lock retain-until",
            None,
            one(
                "x-amz-object-lock-retain-until-date",
                "2030-01-01T00:00:00Z",
            ),
        ),
        (
            "object-lock legal hold",
            None,
            one("x-amz-object-lock-legal-hold", "ON"),
        ),
        ("x-amz-acl", None, one("x-amz-acl", "public-read")),
        (
            "x-amz-grant-read",
            None,
            one(
                "x-amz-grant-read",
                "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"",
            ),
        ),
        (
            "website redirect",
            None,
            one("x-amz-website-redirect-location", "/other"),
        ),
        ("If-Match", None, one("If-Match", "\"0123\"")),
        ("If-None-Match", None, one("If-None-Match", "*")),
        (
            "expected bucket owner",
            None,
            one("x-amz-expected-bucket-owner", "123456789012"),
        ),
        (
            "source expected bucket owner",
            None,
            one("x-amz-source-expected-bucket-owner", "123456789012"),
        ),
        (
            "request payer",
            None,
            one("x-amz-request-payer", "requester"),
        ),
        (
            "checksum algorithm MD5",
            None,
            one("x-amz-checksum-algorithm", "MD5"),
        ),
        (
            "annotation directive",
            None,
            one("x-amz-object-annotation-directive", "FOO"),
        ),
    ];
    let mut results = Vec::new();
    for (what, copy_source_value, headers) in cases {
        let mut req = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/dest"))
            .header("x-amz-copy-source", copy_source_value.unwrap_or(&source));
        for (name, value) in &headers {
            req = req.header(name, value);
        }
        results.push((what, req.send().await));
    }
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/dest"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    for (what, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", what);
    }
    assert_eq!(head.status, StatusCode::NOT_FOUND);
}
