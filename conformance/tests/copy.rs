use std::collections::HashMap;
use std::time::{Duration, SystemTime};

use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{
    BucketVersioningStatus, ChecksumAlgorithm, ChecksumType, CompletedMultipartUpload,
    CompletedPart, MetadataDirective, ServerSideEncryption, StorageClass, TaggingDirective,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    Listed, MIB, RawResponse, Target, all_versions, case, filled, get_body, multipart_put,
    put_version, set_versioning, versioned_bucket,
};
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

const EXPIRES: &str = "Wed, 21 Oct 2037 07:28:00 GMT";
const SYSTEM_HEADERS: [&str; 5] = [
    "cache-control",
    "content-disposition",
    "content-encoding",
    "content-language",
    "expires",
];

#[tokio::test]
async fn metadata_directive_replace() {
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
    let t = case("metadata_directive_replace").await;
    let bucket = t.fresh_bucket().await;
    let source_headers = [
        ("content-type", "text/plain"),
        ("cache-control", "max-age=60"),
        ("content-disposition", "attachment"),
        ("content-encoding", "identity"),
        ("content-language", "en"),
        ("expires", EXPIRES),
        ("x-amz-meta-color", "blue"),
    ];
    let mut put = t.raw().request(Method::PUT, &format!("/{bucket}/k"));
    for (name, value) in source_headers {
        put = put.header(name, value);
    }
    assert_eq!(put.body(BODY).send().await.status, StatusCode::OK);
    let source = copy_source(&bucket, "k");
    let copy = |dest: &str, headers: &[(&str, &str)]| {
        let mut req = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/{dest}"))
            .header("x-amz-copy-source", &source);
        for (name, value) in headers {
            req = req.header(name, value);
        }
        req.send()
    };
    let request_headers = [
        ("content-type", "application/json"),
        ("content-language", "fr"),
        ("x-amz-meta-x", "1"),
    ];
    let copied = copy("copied", &request_headers).await;
    let mut replace_headers = request_headers.to_vec();
    replace_headers.push(("x-amz-metadata-directive", "REPLACE"));
    let replaced = copy("replaced", &replace_headers).await;
    let head = |key: &'static str| {
        t.raw()
            .request(Method::HEAD, &format!("/{bucket}/{key}"))
            .send()
    };
    let copied_head = head("copied").await;
    let replaced_head = head("replaced").await;
    let body = get_body(&t, &bucket, "replaced").await;
    let unknown = copy("unknown", &[("x-amz-metadata-directive", "FOO")]).await;
    let unknown_head = head("unknown").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(copied.status, StatusCode::OK);
    for (name, value) in source_headers {
        assert_eq!(copied_head.header(name), Some(value), "COPY {name}");
    }
    assert_eq!(copied_head.header("x-amz-meta-x"), None);
    assert_eq!(replaced.status, StatusCode::OK);
    assert_eq!(
        replaced_head.header("content-type"),
        Some("application/json")
    );
    assert_eq!(replaced_head.header("content-language"), Some("fr"));
    assert_eq!(replaced_head.header("x-amz-meta-x"), Some("1"));
    assert_eq!(replaced_head.header("x-amz-meta-color"), None);
    for name in SYSTEM_HEADERS
        .into_iter()
        .filter(|n| *n != "content-language")
    {
        assert_eq!(replaced_head.header(name), None, "REPLACE {name}");
    }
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

// source: observed on AWS 2026-11-30 run 2 (400 InvalidRequest: self-copy that only sets x-amz-checksum-algorithm)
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
    let tags_only = copy()
        .tagging_directive(TaggingDirective::Replace)
        .tagging("t=1")
        .send()
        .await;
    let checksum_only = copy()
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .send()
        .await;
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
    let (status, code) = failure(&tags_only);
    assert_eq!(status, Some(400), "tagging directive REPLACE only");
    assert_eq!(code.as_deref(), Some("InvalidRequest"));
    let (status, code) = failure(&checksum_only);
    assert_eq!(status, Some(400), "x-amz-checksum-algorithm only");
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

// source: observed on AWS 2026-11-30 run 2 (200: x-amz-copy-source-if-modified-since an hour ahead)
// unverified: the rows after it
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
            200,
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
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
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

// source: observed on AWS 2026-11-30 run 2 (404: x-amz-copy-source bucket/a+b when only key a+b exists)
// unverified: the 404's code; bucket/a+b copies key "a b"; bucket/a%2Bb copies key a+b; the
// `/bucket/key` form is accepted; a percent-encoded `?versionId=` belongs to the key rather than
// selecting a version.
#[tokio::test]
async fn copy_source_key_encoding() {
    let t = case("copy_source_key_encoding").await;
    let bucket = t.fresh_bucket().await;
    let cases = [
        ("per%cent", format!("{bucket}/per%25cent"), StatusCode::OK),
        ("que?stion", format!("{bucket}/que%3Fstion"), StatusCode::OK),
        ("a+b", format!("{bucket}/a+b"), StatusCode::NOT_FOUND),
        ("a b", format!("{bucket}/a+b"), StatusCode::OK),
        ("a+b", format!("{bucket}/a%2Bb"), StatusCode::OK),
        ("lead", format!("/{bucket}/lead"), StatusCode::OK),
        (
            "k?versionId=abc",
            format!("{bucket}/k%3FversionId%3Dabc"),
            StatusCode::OK,
        ),
    ];
    let mut results = Vec::new();
    for (i, (key, header, expected)) in cases.iter().enumerate() {
        put_body(&t, &bucket, key, key.as_bytes()).await;
        let dest = format!("dest{i}");
        let copy = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/{dest}"))
            .header("x-amz-copy-source", header)
            .send()
            .await;
        let got = t
            .raw()
            .request(Method::GET, &format!("/{bucket}/{dest}"))
            .send()
            .await;
        results.push((*key, header.clone(), *expected, copy, got));
    }
    t.destroy_bucket(&bucket).await;

    for (key, header, expected, copy, got) in results {
        assert_eq!(copy.status, expected, "{header}");
        assert_eq!(got.status, expected, "{header}");
        if expected == StatusCode::OK {
            assert_eq!(&got.body[..], key.as_bytes(), "{header} copies key {key:?}");
        }
    }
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
    let cases: Vec<(&str, Option<&str>, Headers)> = vec![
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
        ("If-Match", None, one("If-Match", "\"0123\"")),
        ("If-None-Match", None, one("If-None-Match", "*")),
        (
            "request payer",
            None,
            one("x-amz-request-payer", "requester"),
        ),
        (
            "annotation directive",
            None,
            one("x-amz-object-annotation-directive", "FOO"),
        ),
    ];
    let mut cases: Vec<(String, Option<&str>, Headers)> = cases
        .into_iter()
        .map(|(what, source, headers)| (what.to_owned(), source, headers))
        .collect();
    cases.push((
        "SSE aws:kms:dsse".to_owned(),
        None,
        one("x-amz-server-side-encryption", "aws:kms:dsse"),
    ));
    for algorithm in ["MD5", "SHA512", "XXHASH64", "XXHASH3", "XXHASH128"] {
        cases.push((
            format!("checksum algorithm {algorithm}"),
            None,
            one("x-amz-checksum-algorithm", algorithm),
        ));
    }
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
    let mut annotations = Vec::new();
    for directive in ["COPY", "EXCLUDE"] {
        let resp = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/annotated-{directive}"))
            .header("x-amz-copy-source", &source)
            .header("x-amz-object-annotation-directive", directive)
            .send()
            .await;
        annotations.push((directive, resp));
    }
    t.destroy_bucket(&bucket).await;

    for (what, resp) in &results {
        assert_error(resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", what);
    }
    assert_eq!(head.status, StatusCode::NOT_FOUND);
    // No Mucket object can carry annotations (PutObjectAnnotation is 501), so COPY and EXCLUDE
    // both copy none: accepting them ignores nothing.
    for (directive, resp) in annotations {
        assert_eq!(
            resp.status,
            StatusCode::OK,
            "annotation directive {directive}"
        );
    }
}

fn part_pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

async fn put_bytes(t: &Target, bucket: &str, key: &str, body: Vec<u8>) -> String {
    t.client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key}: {e:?}"))
        .e_tag()
        .expect("etag")
        .to_owned()
}

async fn create_upload(t: &Target, bucket: &str, algo: Option<ChecksumAlgorithm>) -> String {
    t.client
        .create_multipart_upload()
        .bucket(bucket)
        .key("dest")
        .set_checksum_algorithm(algo)
        .send()
        .await
        .unwrap_or_else(|e| panic!("creating upload: {e:?}"))
        .upload_id()
        .expect("upload id")
        .to_owned()
}

fn part_copy(
    t: &Target,
    bucket: &str,
    id: &str,
    n: i32,
    source: &str,
) -> aws_sdk_s3::operation::upload_part_copy::builders::UploadPartCopyFluentBuilder {
    t.client
        .upload_part_copy()
        .bucket(bucket)
        .key("dest")
        .upload_id(id)
        .part_number(n)
        .copy_source(source)
}

async fn complete_parts(
    t: &Target,
    bucket: &str,
    id: &str,
    parts: Vec<CompletedPart>,
) -> Result<aws_sdk_s3::operation::complete_multipart_upload::CompleteMultipartUploadOutput, String>
{
    t.client
        .complete_multipart_upload()
        .bucket(bucket)
        .key("dest")
        .upload_id(id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
        .send()
        .await
        .map_err(|e| format!("{:?}", failure(&Err::<(), _>(e))))
}

fn completed(n: i32, etag: &str) -> CompletedPart {
    CompletedPart::builder().part_number(n).e_tag(etag).build()
}

#[tokio::test]
async fn upload_part_copy_whole_and_ranges() {
    let t = case("upload_part_copy_whole_and_ranges").await;
    let bucket = t.fresh_bucket().await;
    let src = part_pattern(6 * MIB, 9);
    put_bytes(&t, &bucket, "src", src.clone()).await;
    let source = copy_source(&bucket, "src");
    let id = create_upload(&t, &bucket, None).await;
    let first_5_mib = format!("bytes=0-{}", 5 * MIB - 1);
    let last_mib = format!("bytes={}-{}", 5 * MIB, 6 * MIB - 1);
    let whole = part_copy(&t, &bucket, &id, 1, &source).send().await;
    let head = part_copy(&t, &bucket, &id, 2, &source)
        .copy_source_range(&first_5_mib)
        .send()
        .await;
    let tail = part_copy(&t, &bucket, &id, 3, &source)
        .copy_source_range(&last_mib)
        .send()
        .await;
    let (whole, head, tail) = (whole.unwrap(), head.unwrap(), tail.unwrap());
    let results = [
        (whole.copy_part_result().unwrap(), &src[..]),
        (head.copy_part_result().unwrap(), &src[..5 * MIB]),
        (tail.copy_part_result().unwrap(), &src[5 * MIB..]),
    ];
    for (result, bytes) in &results {
        assert_eq!(result.e_tag(), Some(etag_of(bytes).as_str()));
        assert!(result.last_modified().is_some());
    }
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("dest")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    let sizes: Vec<_> = listed.parts().iter().map(|p| p.size().unwrap()).collect();
    let etags: Vec<_> = listed.parts().iter().map(|p| p.e_tag().unwrap()).collect();
    let parts = results
        .iter()
        .zip(1..)
        .map(|((result, _), n)| completed(n, result.e_tag().unwrap()))
        .collect();
    let done = complete_parts(&t, &bucket, &id, parts).await;
    let body = get_body(&t, &bucket, "dest").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(sizes, [6 * MIB as i64, 5 * MIB as i64, MIB as i64]);
    assert_eq!(
        etags,
        results
            .iter()
            .map(|(r, _)| r.e_tag().unwrap())
            .collect::<Vec<_>>()
    );
    done.unwrap();
    let expected = [&src[..], &src[..5 * MIB], &src[5 * MIB..]].concat();
    assert_eq!(body.len(), expected.len());
    assert!(body == expected, "completed object differs from the copies");
}

// source: observed on AWS 2026-11-30 run 2 (400 InvalidRequest: x-amz-copy-source-range bytes=27-31 of a 22-byte source; bytes=0-22 and bytes=22-22 were InvalidArgument)
// unverified: the InvalidRequest message; where InvalidArgument stops (first byte 23 to 26); the rows after it
#[tokio::test]
async fn upload_part_copy_bad_ranges() {
    let t = case("upload_part_copy_bad_ranges").await;
    let bucket = t.fresh_bucket().await;
    put_body(&t, &bucket, "src", BODY).await;
    let source = copy_source(&bucket, "src");
    let id = create_upload(&t, &bucket, None).await;
    let size = BODY.len();
    let ranges = [
        "bytes=5-".to_owned(),
        "bytes=-5".to_owned(),
        "0-4".to_owned(),
        "bytes=4-3".to_owned(),
        "bytes=0-1,3-4".to_owned(),
        "bytes=a-b".to_owned(),
        "bytes=+1-2".to_owned(),
        "bytes= 1-2".to_owned(),
        format!("bytes=0-{size}"),
        format!("bytes={size}-{size}"),
        format!("bytes={}-{}", size + 5, size + 9),
    ];
    let mut results = Vec::new();
    for range in &ranges {
        results.push((
            range,
            part_copy(&t, &bucket, &id, 1, &source)
                .copy_source_range(range)
                .send()
                .await,
        ));
    }
    let last_byte = part_copy(&t, &bucket, &id, 2, &source)
        .copy_source_range(format!("bytes={}-{}", size - 1, size - 1))
        .send()
        .await;
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("dest")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    let past_end = format!("bytes={}-{}", size + 5, size + 9);
    for (range, result) in &results {
        let code = if **range == past_end {
            "InvalidRequest"
        } else {
            "InvalidArgument"
        };
        assert_eq!(
            failure(result),
            (Some(400), Some(code.to_owned())),
            "range {range:?}"
        );
    }
    assert_eq!(
        last_byte.unwrap().copy_part_result().unwrap().e_tag(),
        Some(etag_of(&BODY[size - 1..]).as_str())
    );
    assert_eq!(listed.parts().len(), 1);
}

// source: observed on AWS 2026-11-30 run 2 (200: x-amz-copy-source-if-modified-since an hour ahead)
// unverified: the rows after it and the listed parts
#[tokio::test]
async fn upload_part_copy_conditionals() {
    let t = case("upload_part_copy_conditionals").await;
    let bucket = t.fresh_bucket().await;
    let etag = put_body(&t, &bucket, "src", BODY).await;
    let hour_ago = DateTime::from(SystemTime::now() - Duration::from_secs(3600));
    let hour_ahead = DateTime::from(SystemTime::now() + Duration::from_secs(3600));
    let source = copy_source(&bucket, "src");
    let id = create_upload(&t, &bucket, None).await;
    let copy = |n: i32| part_copy(&t, &bucket, &id, n, &source);
    let results = vec![
        (
            "if-match wrong",
            copy(1).copy_source_if_match("\"0123\"").send().await,
            412,
        ),
        (
            "if-none-match etag",
            copy(2).copy_source_if_none_match(&etag).send().await,
            412,
        ),
        (
            "if-modified-since future",
            copy(3)
                .copy_source_if_modified_since(hour_ahead)
                .send()
                .await,
            200,
        ),
        (
            "if-unmodified-since past",
            copy(4)
                .copy_source_if_unmodified_since(hour_ago)
                .send()
                .await,
            412,
        ),
        (
            "if-match right",
            copy(5).copy_source_if_match(&etag).send().await,
            200,
        ),
        (
            "if-none-match other",
            copy(6).copy_source_if_none_match("\"0123\"").send().await,
            200,
        ),
    ];
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("dest")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    for (what, result, status) in &results {
        let expected = (*status == 412).then(|| "PreconditionFailed".to_owned());
        assert_eq!(failure(result), (Some(*status), expected), "{what}");
    }
    let numbers: Vec<_> = listed.parts().iter().map(|p| p.part_number()).collect();
    assert_eq!(numbers, [Some(3), Some(5), Some(6)]);
}

#[tokio::test]
async fn upload_part_copy_from_multipart_source() {
    // unverified: ranges of a multipart source address its concatenated bytes
    let t = case("upload_part_copy_from_multipart_source").await;
    let bucket = t.fresh_bucket().await;
    let parts = vec![filled(5 * MIB, 0x31), filled(5 * MIB + 1, 0x7a)];
    let whole = parts.concat();
    multipart_put(&t, &bucket, "mp", &parts).await;
    let source = copy_source(&bucket, "mp");
    let id = create_upload(&t, &bucket, None).await;
    let (first, last) = (5 * MIB - 100, 5 * MIB + 99);
    let copy = part_copy(&t, &bucket, &id, 1, &source)
        .copy_source_range(format!("bytes={first}-{last}"))
        .send()
        .await;
    let etag = copy
        .unwrap()
        .copy_part_result()
        .unwrap()
        .e_tag()
        .unwrap()
        .to_owned();
    let done = complete_parts(&t, &bucket, &id, vec![completed(1, &etag)]).await;
    let body = get_body(&t, &bucket, "dest").await;
    t.destroy_bucket(&bucket).await;

    done.unwrap();
    assert_eq!(body, &whole[first..=last]);
    assert_eq!(etag, etag_of(&whole[first..=last]));
}

#[tokio::test]
async fn upload_part_copy_errors() {
    // unverified: NoSuchUpload, NoSuchKey and NoSuchBucket for the destination upload and the source; part number outside 1..=10000 is 400 InvalidArgument
    let t = case("upload_part_copy_errors").await;
    let bucket = t.fresh_bucket().await;
    put_body(&t, &bucket, "src", BODY).await;
    let source = copy_source(&bucket, "src");
    let id = create_upload(&t, &bucket, None).await;
    let unknown_upload = part_copy(&t, &bucket, "no-such-upload", 1, &source)
        .send()
        .await;
    let missing_key = part_copy(&t, &bucket, &id, 1, &copy_source(&bucket, "nokey"))
        .send()
        .await;
    let missing_bucket = part_copy(
        &t,
        &bucket,
        &id,
        1,
        &copy_source(&conformance::random_bucket_name(), "src"),
    )
    .send()
    .await;
    let part_zero = part_copy(&t, &bucket, &id, 0, &source).send().await;
    let part_too_big = part_copy(&t, &bucket, &id, 10_001, &source).send().await;
    let malformed = t
        .raw()
        .request(
            Method::PUT,
            &format!("/{bucket}/dest?partNumber=1&uploadId={id}"),
        )
        .header("x-amz-copy-source", "nobucket")
        .send()
        .await;
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("dest")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    let err = |status: u16, code: &str| (Some(status), Some(code.to_owned()));
    assert_eq!(failure(&unknown_upload), err(404, "NoSuchUpload"));
    assert_eq!(failure(&missing_key), err(404, "NoSuchKey"));
    assert_eq!(failure(&missing_bucket), err(404, "NoSuchBucket"));
    assert_eq!(failure(&part_zero), err(400, "InvalidArgument"));
    assert_eq!(failure(&part_too_big), err(400, "InvalidArgument"));
    assert_error(
        &malformed,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "x-amz-copy-source: nobucket",
    );
    assert!(listed.parts().is_empty());
}

#[tokio::test]
async fn upload_part_copy_with_checksum_algorithm() {
    // unverified: a part copied into an upload with a checksum algorithm carries a checksum in it, returned in CopyPartResult and by ListParts
    let t = case("upload_part_copy_with_checksum_algorithm").await;
    let bucket = t.fresh_bucket().await;
    let part1 = part_pattern(5 * MIB, 3);
    let src = part_pattern(700, 8);
    put_bytes(&t, &bucket, "src", src.clone()).await;
    let id = create_upload(&t, &bucket, Some(ChecksumAlgorithm::Crc32)).await;
    let uploaded = t
        .client
        .upload_part()
        .bucket(&bucket)
        .key("dest")
        .upload_id(&id)
        .part_number(1)
        .checksum_algorithm(ChecksumAlgorithm::Crc32)
        .body(ByteStream::from(part1.clone()))
        .send()
        .await
        .unwrap();
    let range = &src[100..600];
    let copied = part_copy(&t, &bucket, &id, 2, &copy_source(&bucket, "src"))
        .copy_source_range("bytes=100-599")
        .send()
        .await
        .unwrap();
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("dest")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    let crc32 = |bytes: &[u8]| digest_of(aws_smithy_checksums::ChecksumAlgorithm::Crc32, bytes);
    let (c1, c2) = (crc32(&part1), crc32(range));
    let parts = vec![
        CompletedPart::builder()
            .part_number(1)
            .e_tag(uploaded.e_tag().unwrap())
            .checksum_crc32(&c1)
            .build(),
        CompletedPart::builder()
            .part_number(2)
            .e_tag(copied.copy_part_result().unwrap().e_tag().unwrap())
            .checksum_crc32(&c2)
            .build(),
    ];
    let done = complete_parts(&t, &bucket, &id, parts).await;
    let body = get_body(&t, &bucket, "dest").await;
    t.destroy_bucket(&bucket).await;

    let result = copied.copy_part_result().unwrap();
    assert_eq!(result.checksum_crc32(), Some(c2.as_str()));
    let listed_crc: Vec<_> = listed.parts().iter().map(|p| p.checksum_crc32()).collect();
    assert_eq!(listed_crc, [Some(c1.as_str()), Some(c2.as_str())]);
    let mut concat = BASE64.decode(&c1).unwrap();
    concat.extend(BASE64.decode(&c2).unwrap());
    let expected = format!("{}-2", crc32(&concat));
    let done = done.unwrap();
    assert_eq!(done.checksum_crc32(), Some(expected.as_str()));
    assert_eq!(done.checksum_type(), Some(&ChecksumType::Composite));
    assert_eq!(body, [part1.as_slice(), range].concat());
}

#[tokio::test]
async fn upload_part_copy_unsupported_inputs_are_501() {
    let t = case("upload_part_copy_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put_body(&t, &bucket, "src", BODY).await;
    let source = copy_source(&bucket, "src");
    let id = create_upload(&t, &bucket, None).await;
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
    let cases: Vec<(&str, Option<&str>, Headers)> = vec![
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
        ("SSE-C", None, sse_c("x-amz")),
        ("copy-source SSE-C", None, sse_c("x-amz-copy-source")),
        (
            "request payer",
            None,
            one("x-amz-request-payer", "requester"),
        ),
    ];
    let mut results = Vec::new();
    for (what, copy_source_value, headers) in cases {
        let mut req = t
            .raw()
            .request(
                Method::PUT,
                &format!("/{bucket}/dest?partNumber=1&uploadId={id}"),
            )
            .header("x-amz-copy-source", copy_source_value.unwrap_or(&source));
        for (name, value) in &headers {
            req = req.header(name, value);
        }
        results.push((what, req.send().await));
    }
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("dest")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    for (what, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", what);
    }
    assert!(listed.parts().is_empty());
}

#[tokio::test]
async fn upload_part_copy_empty_source_and_replacement() {
    let t = case("upload_part_copy_empty_source_and_replacement").await;
    let bucket = t.fresh_bucket().await;
    put_bytes(&t, &bucket, "empty", Vec::new()).await;
    put_body(&t, &bucket, "src", BODY).await;
    let id = create_upload(&t, &bucket, None).await;
    let empty = part_copy(&t, &bucket, &id, 1, &copy_source(&bucket, "empty"))
        .send()
        .await;
    let done_empty = match &empty {
        Ok(out) => {
            let etag = out.copy_part_result().unwrap().e_tag().unwrap();
            Some(complete_parts(&t, &bucket, &id, vec![completed(1, etag)]).await)
        }
        Err(_) => None,
    };
    let empty_body = match &done_empty {
        Some(Ok(_)) => Some(get_body(&t, &bucket, "dest").await),
        _ => None,
    };

    let id2 = create_upload(&t, &bucket, None).await;
    let source = copy_source(&bucket, "src");
    let first = part_copy(&t, &bucket, &id2, 1, &source)
        .copy_source_range("bytes=0-4")
        .send()
        .await
        .unwrap();
    let second = part_copy(&t, &bucket, &id2, 1, &source)
        .copy_source_range("bytes=5-9")
        .send()
        .await
        .unwrap();
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("dest")
        .upload_id(&id2)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    empty.unwrap();
    done_empty.unwrap().unwrap();
    assert!(empty_body.unwrap().is_empty());
    let first = first
        .copy_part_result()
        .unwrap()
        .e_tag()
        .unwrap()
        .to_owned();
    let second = second
        .copy_part_result()
        .unwrap()
        .e_tag()
        .unwrap()
        .to_owned();
    assert_eq!(first, etag_of(&BODY[..5]));
    assert_eq!(second, etag_of(&BODY[5..10]));
    assert_eq!(listed.parts().len(), 1);
    assert_eq!(listed.parts()[0].e_tag(), Some(second.as_str()));
    assert_eq!(listed.parts()[0].size(), Some(5));
}

async fn copy_raw(t: &Target, bucket: &str, key: &str, source: &str) -> RawResponse {
    t.raw()
        .request(Method::PUT, &format!("/{bucket}/{key}"))
        .header("x-amz-copy-source", source)
        .send()
        .await
}

async fn put_bytes_version(t: &Target, bucket: &str, key: &str, body: Vec<u8>) -> String {
    t.client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key}: {e:?}"))
        .version_id()
        .unwrap_or_else(|| panic!("putting {bucket}/{key} returned no version id"))
        .to_owned()
}

fn listed(key: &str, version_id: &str, is_latest: bool, body: &[u8]) -> Listed {
    Listed {
        key: key.to_owned(),
        version_id: version_id.to_owned(),
        is_latest,
        is_delete_marker: false,
        etag: Some(etag_of(body)),
    }
}

fn sorted(mut listed: Vec<Listed>) -> Vec<Listed> {
    listed.sort_by(|a, b| (&a.key, &a.version_id).cmp(&(&b.key, &b.version_id)));
    listed
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
// source: observed on AWS 2026-11-30 run 2 (400: x-amz-copy-source bkt/k?x=1&versionId=V)
// unverified: the 400's code (InvalidArgument assumed); on UploadPartCopy that 400 comes before the part-number check (InvalidArgument) and the upload lookup (NoSuchUpload); x-amz-copy-source-version-id is sent without a source versionId when the source bucket is versioned
#[tokio::test]
async fn copy_specific_source_version() {
    let t = case("copy_specific_source_version").await;
    let src = versioned_bucket(&t).await;
    let v1 = put_version(&t, &src, "k", b"one").await;
    let v2 = put_version(&t, &src, "k", b"second").await;
    let dest = t.fresh_bucket().await;
    let source = copy_source(&src, "k");
    let old = copy_raw(&t, &dest, "old", &format!("{source}?versionId={v1}")).await;
    let old_body = get_body(&t, &dest, "old").await;
    let latest = copy_raw(&t, &dest, "latest", &source).await;
    let latest_body = get_body(&t, &dest, "latest").await;
    let not_first = copy_raw(&t, &dest, "odd", &format!("{source}?x=1&versionId={v1}")).await;
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&dest).await;

    assert_eq!(old.status, StatusCode::OK);
    assert_eq!(
        old.header("x-amz-copy-source-version-id"),
        Some(v1.as_str())
    );
    assert_eq!(old.header("x-amz-version-id"), None);
    assert_eq!(old_body, b"one");
    assert_eq!(latest.status, StatusCode::OK);
    assert_eq!(
        latest.header("x-amz-copy-source-version-id"),
        Some(v2.as_str())
    );
    assert_eq!(latest.header("x-amz-version-id"), None);
    assert_eq!(latest_body, b"second");
    assert_eq!(
        not_first.status,
        StatusCode::BAD_REQUEST,
        "versionId not first after the key"
    );
}

// unverified: x-amz-copy-source-if-match is checked against the version named by the source versionId, not the latest
#[tokio::test]
async fn copy_source_conditionals_use_the_addressed_version() {
    let t = case("copy_source_conditionals_use_the_addressed_version").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    put_version(&t, &bucket, "k", b"second").await;
    let source = format!("{}?versionId={v1}", copy_source(&bucket, "k"));
    let copy_if_match = |etag: String| {
        t.raw()
            .request(Method::PUT, &format!("/{bucket}/dest"))
            .header("x-amz-copy-source", &source)
            .header("x-amz-copy-source-if-match", &etag)
            .send()
    };
    let v1_etag = copy_if_match(etag_of(b"one")).await;
    let dest = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/dest"))
        .send()
        .await;
    let v2_etag = copy_if_match(etag_of(b"second")).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(v1_etag.status, StatusCode::OK, "{:?}", v1_etag.error_code());
    assert_eq!(
        v1_etag.header("x-amz-copy-source-version-id"),
        Some(v1.as_str())
    );
    assert_eq!(dest.status, StatusCode::OK);
    assert_eq!(&dest.body[..], b"one");
    assert_error(
        &v2_etag,
        StatusCode::PRECONDITION_FAILED,
        "PreconditionFailed",
        "latest's etag",
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
// source: observed on AWS 2026-11-30 run 2 (x-amz-version-id: null from CopyObject into a never-versioned bucket set to Suspended; PutObject there omits it, run 4)
#[tokio::test]
async fn copy_into_versioned_bucket() {
    let t = case("copy_into_versioned_bucket").await;
    let src = t.fresh_bucket().await;
    put_body(&t, &src, "k", BODY).await;
    let source = copy_source(&src, "k");
    let enabled = versioned_bucket(&t).await;
    let first = copy_raw(&t, &enabled, "k", &source).await;
    let second = copy_raw(&t, &enabled, "k", &source).await;
    let versions = all_versions(&t, &enabled).await;
    let suspended = t.fresh_bucket().await;
    set_versioning(&t, &suspended, BucketVersioningStatus::Suspended).await;
    let into_suspended = copy_raw(&t, &suspended, "k", &source).await;
    t.destroy_bucket(&src).await;
    t.destroy_bucket(&enabled).await;
    t.destroy_bucket(&suspended).await;

    for (what, resp) in [
        ("first", &first),
        ("second", &second),
        ("suspended", &into_suspended),
    ] {
        assert_eq!(resp.status, StatusCode::OK, "{what}");
        assert_eq!(resp.header("x-amz-copy-source-version-id"), None, "{what}");
    }
    let d1 = first.header("x-amz-version-id").expect("first version id");
    let d2 = second
        .header("x-amz-version-id")
        .expect("second version id");
    assert_ne!(d1, d2);
    assert_ne!(d1, "null");
    assert_eq!(
        sorted(versions),
        sorted(vec![
            listed("k", d2, true, BODY),
            listed("k", d1, false, BODY)
        ])
    );
    // Unlike PutObject into the same kind of bucket, which omits it (versioning.rs, run 4).
    assert_eq!(into_suspended.header("x-amz-version-id"), Some("null"));
}

// unverified: a source versionId exempts the copy from the copy-to-itself rejection
#[tokio::test]
async fn copy_restores_old_version_onto_same_key() {
    let t = case("copy_restores_old_version_onto_same_key").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let v2 = put_version(&t, &bucket, "k", b"second").await;
    let restore = copy_raw(
        &t,
        &bucket,
        "k",
        &format!("{}?versionId={v1}", copy_source(&bucket, "k")),
    )
    .await;
    let body = get_body(&t, &bucket, "k").await;
    let versions = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(restore.status, StatusCode::OK, "{:?}", restore.error_code());
    assert_eq!(
        restore.header("x-amz-copy-source-version-id"),
        Some(v1.as_str())
    );
    let v3 = restore.header("x-amz-version-id").expect("new version id");
    assert_eq!(body, b"one");
    assert_eq!(
        sorted(versions),
        sorted(vec![
            listed("k", v3, true, b"one"),
            listed("k", &v2, false, b"second"),
            listed("k", &v1, false, b"one"),
        ])
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectCOPY.html
// source: observed on AWS 2026-11-30 run 2 (404 NoSuchKey with x-amz-delete-marker: true: copy from a key whose latest is a delete marker)
// source: observed on AWS 2026-11-30 run 3 (400 InvalidRequest: x-amz-copy-source with versionId=abc; the rows before it passed)
// unverified: the malformed versionId's message; 400 InvalidArgument for an empty versionId
#[tokio::test]
async fn copy_source_delete_marker() {
    let t = case("copy_source_delete_marker").await;
    let bucket = versioned_bucket(&t).await;
    put_version(&t, &bucket, "k", b"one").await;
    let deleted = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}/k"))
        .send()
        .await;
    let marker = deleted
        .header("x-amz-version-id")
        .expect("marker version id")
        .to_owned();
    let other = put_version(&t, &bucket, "other", b"other").await;
    let source = copy_source(&bucket, "k");
    let latest = copy_raw(&t, &bucket, "dest", &source).await;
    let by_marker = copy_raw(&t, &bucket, "dest", &format!("{source}?versionId={marker}")).await;
    let foreign = copy_raw(&t, &bucket, "dest", &format!("{source}?versionId={other}")).await;
    let malformed = copy_raw(&t, &bucket, "dest", &format!("{source}?versionId=abc")).await;
    let empty = copy_raw(&t, &bucket, "dest", &format!("{source}?versionId=")).await;
    let dest = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/dest"))
        .send()
        .await;
    let versions = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(&latest, StatusCode::NOT_FOUND, "NoSuchKey", "latest");
    assert_eq!(latest.header("x-amz-delete-marker"), Some("true"));
    assert_eq!(latest.header("x-amz-version-id"), Some(marker.as_str()));
    assert_error(
        &by_marker,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "marker versionId",
    );
    assert_eq!(
        by_marker.error_field("Message").as_deref(),
        Some(
            "The source of a copy request may not specifically refer to a delete marker by version id."
        )
    );
    assert_error(
        &foreign,
        StatusCode::NOT_FOUND,
        "NoSuchVersion",
        "another key's versionId",
    );
    assert_error(
        &malformed,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "malformed versionId",
    );
    assert_error(
        &empty,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "empty versionId",
    );
    assert_eq!(dest.status, StatusCode::NOT_FOUND);
    assert!(
        versions.iter().all(|v| v.key != "dest"),
        "destination written: {versions:?}"
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
#[tokio::test]
async fn copy_source_null_version() {
    let t = case("copy_source_null_version").await;
    let bucket = t.fresh_bucket().await;
    put_body(&t, &bucket, "k", b"old").await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Enabled).await;
    put_version(&t, &bucket, "k", b"new").await;
    let copy = copy_raw(
        &t,
        &bucket,
        "copy",
        &format!("{}?versionId=null", copy_source(&bucket, "k")),
    )
    .await;
    let body = get_body(&t, &bucket, "copy").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(copy.status, StatusCode::OK);
    assert_eq!(copy.header("x-amz-copy-source-version-id"), Some("null"));
    assert_eq!(body, b"old");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
// unverified: UploadPartCopy takes a source versionId as CopyObject does, with the same errors
#[tokio::test]
async fn upload_part_copy_from_version() {
    let t = case("upload_part_copy_from_version").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_bytes_version(&t, &bucket, "src", filled(6 * MIB, b'a')).await;
    let v2 = put_bytes_version(&t, &bucket, "src", filled(MIB, b'b')).await;
    let gone = put_version(&t, &bucket, "gone", b"gone").await;
    let deleted = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}/gone"))
        .send()
        .await;
    let marker = deleted
        .header("x-amz-version-id")
        .expect("marker version id")
        .to_owned();
    let source = copy_source(&bucket, "src");
    let id = create_upload(&t, &bucket, None).await;
    let first = part_copy(&t, &bucket, &id, 1, &format!("{source}?versionId={v1}"))
        .copy_source_range(format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    let second = part_copy(&t, &bucket, &id, 2, &source)
        .copy_source_range("bytes=0-0")
        .send()
        .await
        .unwrap();
    let gone_source = copy_source(&bucket, "gone");
    let from_marker = part_copy(
        &t,
        &bucket,
        &id,
        3,
        &format!("{gone_source}?versionId={marker}"),
    )
    .send()
    .await;
    let unknown = part_copy(&t, &bucket, &id, 3, &format!("{source}?versionId={gone}"))
        .send()
        .await;
    let parts = [&first, &second]
        .iter()
        .zip(1..)
        .map(|(out, n)| completed(n, out.copy_part_result().unwrap().e_tag().unwrap()))
        .collect();
    let done = complete_parts(&t, &bucket, &id, parts).await;
    let body = get_body(&t, &bucket, "dest").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(first.copy_source_version_id(), Some(v1.as_str()));
    assert_eq!(second.copy_source_version_id(), Some(v2.as_str()));
    let (status, code) = failure(&from_marker);
    assert_eq!(status, Some(400), "marker versionId");
    assert_eq!(code.as_deref(), Some("InvalidRequest"), "marker versionId");
    assert_eq!(
        from_marker.as_ref().err().and_then(|e| e.message()),
        Some(
            "The source of a copy request may not specifically refer to a delete marker by version id."
        )
    );
    assert_eq!(
        failure(&unknown),
        (Some(404), Some("NoSuchVersion".to_owned()))
    );
    done.unwrap();
    let expected = [filled(5 * MIB, b'a'), b"b".to_vec()].concat();
    assert_eq!(body.len(), expected.len());
    assert!(body == expected, "completed object differs from the copies");
}
