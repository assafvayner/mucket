use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{
    RequestChecksumCalculation, ResponseChecksumValidation, StalledStreamProtectionConfig,
};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::complete_multipart_upload::builders::CompleteMultipartUploadFluentBuilder;
use aws_sdk_s3::primitives::{ByteStream, SdkBody};
use aws_sdk_s3::types::{
    BucketVersioningStatus, ChecksumMode, ChecksumType, CompletedMultipartUpload, CompletedPart,
    EncodingType, StorageClass,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use conformance::{
    MIB, RawResponse, Target, all_versions, case, filled, get_body, multipart_put, put,
    put_version, set_versioning, versioned_bucket,
};
use http::{Method, StatusCode};
use http_body::{Body, Frame, SizeHint};
use md5::{Digest as _, Md5};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;

fn etag_of(bytes: &[u8]) -> String {
    format!("\"{:x}\"", Md5::digest(bytes))
}

fn crc32_of(bytes: &[u8]) -> String {
    let mut hasher = aws_smithy_checksums::ChecksumAlgorithm::Crc32.into_impl();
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

/// An SDK answer as an `AWS-PROBE:` line records it: `200`, or status, code and message.
fn sdk_probe<T, E: ProvideErrorMetadata>(result: &Result<T, SdkError<E>>) -> String {
    match result {
        Ok(_) => "200".to_owned(),
        Err(e) => format!(
            "{:?} {:?} {:?}",
            e.raw_response().map(|r| r.status().as_u16()),
            e.code(),
            e.message()
        ),
    }
}

fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, what: &str) {
    assert_eq!(resp.status, status, "{what}");
    assert_eq!(resp.error_code().as_deref(), Some(code), "{what}");
}

async fn create(t: &Target, bucket: &str, key: &str) -> String {
    t.client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("creating upload for {bucket}/{key}: {e:?}"))
        .upload_id()
        .expect("upload id")
        .to_owned()
}

async fn upload_part(
    t: &Target,
    bucket: &str,
    key: &str,
    id: &str,
    n: i32,
    body: Vec<u8>,
) -> String {
    t.client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(id)
        .part_number(n)
        .body(ByteStream::from(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("uploading part {n} of {bucket}/{key}: {e:?}"))
        .e_tag()
        .expect("part etag")
        .to_owned()
}

async fn abort(t: &Target, bucket: &str, key: &str, id: &str) {
    t.client
        .abort_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(id)
        .send()
        .await
        .unwrap_or_else(|e| panic!("aborting upload of {bucket}/{key}: {e:?}"));
}

fn part_path(bucket: &str, key: &str, id: &str, n: i32) -> String {
    format!("/{bucket}/{key}?partNumber={n}&uploadId={id}")
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html
// source: observed on AWS 2026-11-30 run 3 (204: AbortMultipartUpload of an already-aborted upload)
// unverified: abort of a never-issued upload id → 404 NoSuchUpload; Mucket remembers an aborted id for 7 days, so a repeated abort after that answers 404 NoSuchUpload again
#[tokio::test]
async fn create_upload_part_abort() {
    let t = case("create_upload_part_abort").await;
    let bucket = t.fresh_bucket().await;
    let created = t
        .client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .unwrap();
    let id = created.upload_id().unwrap().to_owned();
    let part = filled(5 * MIB, b'a');
    let etag = upload_part(&t, &bucket, "k", &id, 1, part.clone()).await;
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    let head = t.client.head_object().bucket(&bucket).key("k").send().await;
    let aborted = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}/k?uploadId={id}"))
        .send()
        .await;
    let list_after = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await;
    let upload_after = t
        .client
        .upload_part()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .part_number(1)
        .body(ByteStream::from_static(b"x"))
        .send()
        .await;
    let abort_again = t
        .client
        .abort_multipart_upload()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await;
    let abort_never_issued = t
        .client
        .abort_multipart_upload()
        .bucket(&bucket)
        .key("k")
        .upload_id(format!("{id}x"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert!(!id.is_empty());
    assert_eq!(created.bucket(), Some(bucket.as_str()));
    assert_eq!(created.key(), Some("k"));
    assert_eq!(etag, etag_of(&part));
    let parts = listed.parts();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].part_number(), Some(1));
    assert_eq!(parts[0].size(), Some(5_242_880));
    assert_eq!(parts[0].e_tag(), Some(etag.as_str()));
    assert!(parts[0].last_modified().is_some());
    assert_eq!(listed.storage_class().map(|c| c.as_str()), Some("STANDARD"));
    let owner = listed.owner().and_then(|o| o.id()).expect("Owner.ID");
    assert_eq!(
        listed.initiator().and_then(|i| i.id()),
        Some(t.initiator_id(owner).await.as_str())
    );
    assert_eq!(listed.max_parts(), Some(1000));
    assert_eq!(listed.is_truncated(), Some(false));
    assert_eq!(failure(&head).0, Some(404));
    assert_eq!(aborted.status, StatusCode::NO_CONTENT);
    for (what, result) in [
        ("list after abort", failure(&list_after)),
        ("upload after abort", failure(&upload_after)),
    ] {
        assert_eq!(
            result,
            (Some(404), Some("NoSuchUpload".to_owned())),
            "{what}"
        );
    }
    assert!(abort_again.is_ok(), "abort again: {abort_again:?}");
    assert_eq!(
        failure(&abort_never_issued),
        (Some(404), Some("NoSuchUpload".to_owned())),
        "abort of a never-issued id"
    );
}

#[tokio::test]
async fn upload_part_number_bounds() {
    let t = case("upload_part_number_bounds").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let mut results = Vec::new();
    for n in [0, 10001, 1, 10000] {
        let r = t
            .raw()
            .request(Method::PUT, &part_path(&bucket, "k", &id, n))
            .body("x")
            .send()
            .await;
        results.push((n, r));
    }
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    for (n, r) in &results {
        if *n == 1 || *n == 10000 {
            assert_eq!(r.status, StatusCode::OK, "part {n}");
            assert_eq!(r.header("etag"), Some(etag_of(b"x").as_str()), "part {n}");
        } else {
            assert_error(
                r,
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                &format!("part {n}"),
            );
        }
    }
}

#[tokio::test]
async fn upload_to_wrong_key_or_id() {
    let t = case("upload_to_wrong_key_or_id").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let random_id = "0123456789abcdef".repeat(3);
    let mut results = Vec::new();
    for (key, upload_id) in [("other", id.as_str()), ("k", random_id.as_str())] {
        let r = t
            .client
            .upload_part()
            .bucket(&bucket)
            .key(key)
            .upload_id(upload_id)
            .part_number(1)
            .body(ByteStream::from_static(b"x"))
            .send()
            .await;
        results.push((key, failure(&r)));
    }
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    for (key, result) in results {
        assert_eq!(
            result,
            (Some(404), Some("NoSuchUpload".to_owned())),
            "{key}"
        );
    }
}

#[tokio::test]
async fn upload_part_digests() {
    let t = case("upload_part_digests").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let path = part_path(&bucket, "k", &id, 1);
    let wrong_md5 = t
        .raw()
        .request(Method::PUT, &path)
        .header("content-md5", &BASE64.encode(Md5::digest(b"other")))
        .body("hello")
        .send()
        .await;
    let wrong_crc = t
        .raw()
        .request(Method::PUT, &path)
        .header("x-amz-checksum-crc32", "AAAAAA==")
        .body("hello")
        .send()
        .await;
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &wrong_md5,
        StatusCode::BAD_REQUEST,
        "BadDigest",
        "content-md5",
    );
    assert_error(&wrong_crc, StatusCode::BAD_REQUEST, "BadDigest", "crc32");
    assert!(listed.parts().is_empty());
}

// unverified: an empty Content-MD5 on UploadPart is 400 InvalidDigest and stores no part
// source: s3-tests test_object_create_bad_md5_empty (PutObject), not marked fails_on_aws; UploadPart shares PutObject's Content-MD5 check
#[tokio::test]
async fn upload_part_empty_content_md5_is_invalid_digest() {
    let t = case("upload_part_empty_content_md5_is_invalid_digest").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let empty_md5 = t
        .raw()
        .request(Method::PUT, &part_path(&bucket, "k", &id, 1))
        .header("content-md5", "")
        .body("hello")
        .send()
        .await;
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &empty_md5,
        StatusCode::BAD_REQUEST,
        "InvalidDigest",
        "empty content-md5",
    );
    assert!(listed.parts().is_empty());
}

#[tokio::test]
async fn sdk_default_upload_part_checksum() {
    let t = case("sdk_default_upload_part_checksum").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let part = filled(MIB, b'c');
    let out = t
        .client
        .upload_part()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .part_number(1)
        .body(ByteStream::from(part.clone()))
        .send()
        .await;
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    let out = out.unwrap();
    assert_eq!(out.e_tag(), Some(etag_of(&part).as_str()));
    assert_eq!(out.checksum_crc32(), Some(crc32_of(&part).as_str()));
}

#[tokio::test]
async fn list_parts_pagination() {
    let t = case("list_parts_pagination").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    for n in 1..=3 {
        upload_part(&t, &bucket, "k", &id, n, vec![b'0' + n as u8]).await;
    }
    let list = |max: Option<i32>, marker: Option<&str>| {
        t.client
            .list_parts()
            .bucket(&bucket)
            .key("k")
            .upload_id(&id)
            .set_max_parts(max)
            .set_part_number_marker(marker.map(str::to_owned))
            .send()
    };
    let first = list(Some(2), None).await.unwrap();
    let second = list(None, Some("2")).await.unwrap();
    let capped = list(Some(5000), None).await.unwrap();
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    let numbers = |parts: &[aws_sdk_s3::types::Part]| -> Vec<i32> {
        parts.iter().filter_map(|p| p.part_number()).collect()
    };
    assert_eq!(numbers(first.parts()), [1, 2]);
    assert_eq!(first.is_truncated(), Some(true));
    assert_eq!(first.next_part_number_marker(), Some("2"));
    assert_eq!(numbers(second.parts()), [3]);
    assert_eq!(second.is_truncated(), Some(false));
    assert_eq!(numbers(capped.parts()), [1, 2, 3]);
    assert_eq!(capped.max_parts(), Some(1000));
}

#[tokio::test]
async fn truncated_upload_part_keeps_previous_part() {
    let t = case("truncated_upload_part_keeps_previous_part").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let old_etag = upload_part(&t, &bucket, "k", &id, 1, b"old".to_vec()).await;

    let full = filled(MIB, b'n');
    let req = t
        .raw()
        .request(Method::PUT, &part_path(&bucket, "k", &id, 1))
        .body(full.clone())
        .into_http();
    let host = req.uri().host().expect("endpoint has a host").to_owned();
    let port = if t.is_aws {
        80
    } else {
        req.uri().port_u16().unwrap_or(80)
    };
    let target = req
        .uri()
        .path_and_query()
        .expect("path")
        .as_str()
        .to_owned();
    let mut head = format!("PUT {target} HTTP/1.1\r\n");
    for (name, value) in req.headers() {
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    head.push_str(&format!("content-length: {}\r\n\r\n", full.len()));
    let mut socket = TcpStream::connect((host.as_str(), port)).await.unwrap();
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(&full[..1000]).await.unwrap();
    socket.shutdown().await.unwrap();
    let mut response = Vec::new();
    let read =
        tokio::time::timeout(Duration::from_secs(10), socket.read_to_end(&mut response)).await;
    drop(socket);

    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    assert!(read.is_ok(), "server did not close the connection");
    let response = String::from_utf8_lossy(&response);
    let status_line = response.lines().next().unwrap_or_default();
    assert!(!status_line.starts_with("HTTP/1.1 200"), "{response}");
    let parts = listed.parts();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].e_tag(), Some(old_etag.as_str()));
    assert_eq!(parts[0].size(), Some(3));
}

#[tokio::test]
async fn delete_bucket_with_upload_in_progress() {
    let t = case("delete_bucket_with_upload_in_progress").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    upload_part(&t, &bucket, "k", &id, 1, b"x".to_vec()).await;
    let deleted = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}"))
        .send()
        .await;
    if deleted.status != StatusCode::NO_CONTENT {
        abort(&t, &bucket, "k", &id).await;
        t.destroy_bucket(&bucket).await;
    }
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
}

// source: observed on AWS 2026-11-30 run 2 (200 with NextPartNumberMarker 0 on an empty max-parts=0 page)
#[tokio::test]
async fn list_parts_max_parts_zero() {
    let t = case("list_parts_max_parts_zero").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    upload_part(&t, &bucket, "k", &id, 1, b"x".to_vec()).await;
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .max_parts(0)
        .send()
        .await;
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    assert!(listed.parts().is_empty());
    assert_eq!(listed.max_parts(), Some(0));
    assert_eq!(listed.is_truncated(), Some(false));
    assert_eq!(listed.next_part_number_marker(), Some("0"));
}

#[tokio::test]
async fn multipart_unsupported_inputs_are_501() {
    let t = case("multipart_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let mut results = Vec::new();
    for (name, value) in [
        ("x-amz-server-side-encryption", "aws:kms"),
        ("x-amz-object-lock-mode", "GOVERNANCE"),
        ("x-amz-request-payer", "requester"),
    ] {
        let r = t
            .raw()
            .request(Method::POST, &format!("/{bucket}/k?uploads"))
            .header(name, value)
            .send()
            .await;
        results.push((format!("create {name}"), r));
    }
    let key = BASE64.encode([7u8; 32]);
    let key_md5 = BASE64.encode(Md5::digest([7u8; 32]));
    let sse_c = [
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-server-side-encryption-customer-key", key.as_str()),
        (
            "x-amz-server-side-encryption-customer-key-md5",
            key_md5.as_str(),
        ),
    ];
    let mut sse_c_part = t
        .raw()
        .request(Method::PUT, &part_path(&bucket, "k", &id, 1));
    for (name, value) in sse_c {
        sse_c_part = sse_c_part.header(name, value);
    }
    results.push((
        "upload part SSE-C".to_owned(),
        sse_c_part.body("x").send().await,
    ));
    let payer = t
        .raw()
        .request(Method::PUT, &part_path(&bucket, "k", &id, 1))
        .header("x-amz-request-payer", "requester")
        .body("x")
        .send()
        .await;
    results.push(("upload part x-amz-request-payer".to_owned(), payer));
    let x_etag = etag_of(b"x");
    let plain = complete_xml(&[(1, &x_etag)]);
    let complete_path = format!("/{bucket}/k?uploadId={id}");
    let mut sse_c_complete = t.raw().request(Method::POST, &complete_path);
    for (name, value) in sse_c {
        sse_c_complete = sse_c_complete.header(name, value);
    }
    results.push((
        "complete SSE-C".to_owned(),
        sse_c_complete.body(plain.clone()).send().await,
    ));
    let payer_complete = t
        .raw()
        .request(Method::POST, &complete_path)
        .header("x-amz-request-payer", "requester")
        .body(plain.clone())
        .send()
        .await;
    results.push(("complete x-amz-request-payer".to_owned(), payer_complete));
    let upload_path = format!("/{bucket}/k?uploadId={id}");
    let mut sse_c_list = t.raw().request(Method::GET, &upload_path);
    for (name, value) in sse_c {
        sse_c_list = sse_c_list.header(name, value);
    }
    results.push(("list parts SSE-C".to_owned(), sse_c_list.send().await));
    let payer_list = t
        .raw()
        .request(Method::GET, &upload_path)
        .header("x-amz-request-payer", "requester")
        .send()
        .await;
    results.push(("list parts x-amz-request-payer".to_owned(), payer_list));
    for (name, value) in [
        (
            "x-amz-if-match-initiated-time",
            "Wed, 21 Oct 2015 07:28:00 GMT",
        ),
        ("x-amz-request-payer", "requester"),
    ] {
        let r = t
            .raw()
            .request(Method::DELETE, &upload_path)
            .header(name, value)
            .send()
            .await;
        results.push((format!("abort {name}"), r));
    }
    for (name, value) in [("x-amz-request-payer", "requester")] {
        let r = t
            .raw()
            .request(Method::GET, &format!("/{bucket}?uploads"))
            .header(name, value)
            .send()
            .await;
        results.push((format!("list uploads {name}"), r));
    }
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    for (what, r) in &results {
        assert_error(r, StatusCode::NOT_IMPLEMENTED, "NotImplemented", what);
    }
    assert!(listed.parts().is_empty());
}

/// The ETag S3 gives a multipart object: the MD5 of the parts' binary MD5s, then the part count.
fn multipart_etag(parts: &[&[u8]]) -> String {
    let mut md5s = Vec::new();
    for part in parts {
        md5s.extend_from_slice(&Md5::digest(part));
    }
    format!("\"{:x}-{}\"", Md5::digest(&md5s), parts.len())
}

fn crc64nvme_of(bytes: &[u8]) -> String {
    let mut hasher = aws_smithy_checksums::ChecksumAlgorithm::Crc64Nvme.into_impl();
    hasher.update(bytes);
    hasher.header_value().to_str().unwrap().to_owned()
}

fn complete_request(
    t: &Target,
    bucket: &str,
    key: &str,
    id: &str,
    parts: &[(i32, &str)],
) -> CompleteMultipartUploadFluentBuilder {
    let parts = parts
        .iter()
        .map(|(n, etag)| {
            CompletedPart::builder()
                .part_number(*n)
                .e_tag(*etag)
                .build()
        })
        .collect();
    t.client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
}

fn complete_xml(parts: &[(i32, &str)]) -> String {
    let mut xml = String::from("<CompleteMultipartUpload>");
    for (n, etag) in parts {
        xml.push_str(&format!(
            "<Part><PartNumber>{n}</PartNumber><ETag>{etag}</ETag></Part>"
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    xml
}

async fn complete_raw(t: &Target, bucket: &str, key: &str, id: &str, xml: String) -> RawResponse {
    t.raw()
        .request(Method::POST, &format!("/{bucket}/{key}?uploadId={id}"))
        .body(xml)
        .send()
        .await
}

async fn list_parts_status(t: &Target, bucket: &str, key: &str, id: &str) -> Option<u16> {
    let r = t
        .client
        .list_parts()
        .bucket(bucket)
        .key(key)
        .upload_id(id)
        .send()
        .await;
    failure(&r).0
}

#[tokio::test]
async fn complete_and_read_back() {
    let t = case("complete_and_read_back").await;
    let bucket = t.fresh_bucket().await;
    let parts = [filled(5 * MIB, b'a'), filled(5 * MIB, b'b'), vec![b'c']];
    let id = create(&t, &bucket, "k").await;
    let mut etags = Vec::new();
    for (i, body) in parts.iter().enumerate() {
        etags.push(upload_part(&t, &bucket, "k", &id, i as i32 + 1, body.clone()).await);
    }
    let listed: Vec<(i32, &str)> = etags
        .iter()
        .enumerate()
        .map(|(i, e)| (i as i32 + 1, e.as_str()))
        .collect();
    let done = complete_request(&t, &bucket, "k", &id, &listed)
        .send()
        .await;
    let get = t.client.get_object().bucket(&bucket).key("k").send().await;
    let (get_etag, get_len, body) = match get {
        Ok(out) => (
            out.e_tag().map(str::to_owned),
            out.content_length(),
            out.body.collect().await.unwrap().to_vec(),
        ),
        Err(e) => panic!("get: {e:?}"),
    };
    let head = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .unwrap();
    let list = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    let parts_after = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let expected = multipart_etag(&[&parts[0], &parts[1], &parts[2]]);
    let done = done.unwrap();
    assert_eq!(done.e_tag(), Some(expected.as_str()));
    assert!(done.location().is_some_and(|l| !l.is_empty()));
    assert_eq!(done.bucket(), Some(bucket.as_str()));
    assert_eq!(done.key(), Some("k"));
    assert_eq!(get_etag.as_deref(), Some(expected.as_str()));
    assert_eq!(get_len, Some(10_485_761));
    assert!(body == parts.concat(), "GET body differs from the parts");
    assert_eq!(head.e_tag(), Some(expected.as_str()));
    assert_eq!(head.content_length(), Some(10_485_761));
    let listed = list.contents();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].size(), Some(10_485_761));
    assert_eq!(listed[0].e_tag(), Some(expected.as_str()));
    assert_eq!(
        failure(&parts_after),
        (Some(404), Some("NoSuchUpload".to_owned()))
    );
}

#[tokio::test]
async fn create_metadata_applies_to_object() {
    let t = case("create_metadata_applies_to_object").await;
    let bucket = t.fresh_bucket().await;
    let id = t
        .client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("k")
        .content_type("text/plain")
        .cache_control("max-age=60")
        .metadata("color", "blue")
        .storage_class(StorageClass::StandardIa)
        .tagging("a=1")
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned();
    let etag = upload_part(&t, &bucket, "k", &id, 1, b"body".to_vec()).await;
    complete_request(&t, &bucket, "k", &id, &[(1, &etag)])
        .send()
        .await
        .unwrap();
    let head = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .unwrap();
    let tags = t
        .client
        .get_object_tagging()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    assert_eq!(head.content_type(), Some("text/plain"));
    assert_eq!(head.cache_control(), Some("max-age=60"));
    assert_eq!(
        head.metadata()
            .and_then(|m| m.get("color"))
            .map(String::as_str),
        Some("blue")
    );
    assert_eq!(head.storage_class(), Some(&StorageClass::StandardIa));
    let tags: Vec<(&str, &str)> = tags
        .tag_set()
        .iter()
        .map(|t| (t.key(), t.value()))
        .collect();
    assert_eq!(tags, [("a", "1")]);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
// source: observed on AWS 2026-11-30 run 2 (400 EntityTooSmall: a 1 MiB part 1 listed before a never-uploaded part 7)
// unverified: the order rule beyond this row (a missing part before a small one); the empty-body row
#[tokio::test]
async fn complete_validation() {
    let t = case("complete_validation").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let e1 = upload_part(&t, &bucket, "k", &id, 1, filled(MIB, b'a')).await;
    let e2 = upload_part(&t, &bucket, "k", &id, 2, vec![b'b']).await;
    let wrong = etag_of(b"other");
    let mut results = Vec::new();
    for (what, parts, code) in [
        (
            "small first part",
            vec![(1, e1.as_str()), (2, e2.as_str())],
            "EntityTooSmall",
        ),
        (
            "descending",
            vec![(2, e2.as_str()), (1, e1.as_str())],
            "InvalidPartOrder",
        ),
        (
            "repeated",
            vec![(1, e1.as_str()), (1, e1.as_str())],
            "InvalidPartOrder",
        ),
        ("wrong etag", vec![(1, wrong.as_str())], "InvalidPart"),
        (
            "small part before a never-uploaded one",
            vec![(1, e1.as_str()), (7, e2.as_str())],
            "EntityTooSmall",
        ),
    ] {
        let r = complete_raw(&t, &bucket, "k", &id, complete_xml(&parts)).await;
        let listed = list_parts_status(&t, &bucket, "k", &id).await;
        results.push((what, r, code, listed));
    }
    let empty = complete_raw(
        &t,
        &bucket,
        "k",
        &id,
        "<CompleteMultipartUpload/>".to_owned(),
    )
    .await;
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    for (what, r, code, listed) in &results {
        assert_error(r, StatusCode::BAD_REQUEST, code, what);
        assert_eq!(*listed, Some(200), "{what}: upload still listable");
    }
    assert_error(&empty, StatusCode::BAD_REQUEST, "MalformedXML", "empty");
}

#[tokio::test]
async fn single_small_part_completes() {
    let t = case("single_small_part_completes").await;
    let bucket = t.fresh_bucket().await;
    let etag = multipart_put(&t, &bucket, "k", &[b"x".to_vec()]).await;
    let body = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(etag, multipart_etag(&[b"x"]));
    assert!(etag.ends_with("-1\""), "{etag}");
    assert_eq!(body, b"x");
}

#[tokio::test]
async fn complete_subset_of_parts() {
    let t = case("complete_subset_of_parts").await;
    let bucket = t.fresh_bucket().await;
    let parts = [filled(5 * MIB, b'1'), filled(5 * MIB, b'2'), vec![b'3']];
    let id = create(&t, &bucket, "k").await;
    let mut etags = Vec::new();
    for (i, body) in parts.iter().enumerate() {
        etags.push(upload_part(&t, &bucket, "k", &id, i as i32 + 1, body.clone()).await);
    }
    let done = complete_request(&t, &bucket, "k", &id, &[(1, &etags[0]), (3, &etags[2])])
        .send()
        .await;
    let body = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    let etag = done.unwrap().e_tag().unwrap().to_owned();
    assert_eq!(etag, multipart_etag(&[&parts[0], &parts[2]]));
    assert!(etag.ends_with("-2\""), "{etag}");
    assert!(body == [parts[0].as_slice(), &parts[2]].concat());
}

#[tokio::test]
async fn complete_is_idempotent_for_retries() {
    let t = case("complete_is_idempotent_for_retries").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let etag = upload_part(&t, &bucket, "k", &id, 1, b"data".to_vec()).await;
    let first = complete_request(&t, &bucket, "k", &id, &[(1, &etag)])
        .send()
        .await;
    let second = complete_request(&t, &bucket, "k", &id, &[(1, &etag)])
        .send()
        .await;
    let body = get_body(&t, &bucket, "k").await;
    put(&t, &bucket, "k", b"plain").await;
    let after_put = complete_request(&t, &bucket, "k", &id, &[(1, &etag)])
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(first.e_tag(), Some(multipart_etag(&[b"data"]).as_str()));
    assert_eq!(second.e_tag(), first.e_tag());
    assert_eq!(body, b"data");
    assert_eq!(
        failure(&after_put),
        (Some(404), Some("NoSuchUpload".to_owned()))
    );
}

// source: observed on AWS 2026-11-30 run 2 (404 NoSuchUpload: a retry listing a subset of the completed parts)
// unverified: the retry listing the same parts after it
#[tokio::test]
async fn complete_retry_with_other_parts_is_no_such_upload() {
    let t = case("complete_retry_with_other_parts_is_no_such_upload").await;
    let bucket = t.fresh_bucket().await;
    let parts = [filled(5 * MIB, b'a'), b"b".to_vec()];
    let id = create(&t, &bucket, "k").await;
    let e1 = upload_part(&t, &bucket, "k", &id, 1, parts[0].clone()).await;
    let e2 = upload_part(&t, &bucket, "k", &id, 2, parts[1].clone()).await;
    let done = complete_request(&t, &bucket, "k", &id, &[(1, &e1), (2, &e2)])
        .send()
        .await;
    let subset = complete_request(&t, &bucket, "k", &id, &[(1, &e1)])
        .send()
        .await;
    let same = complete_request(&t, &bucket, "k", &id, &[(1, &e1), (2, &e2)])
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let expected = multipart_etag(&[&parts[0], &parts[1]]);
    assert_eq!(done.unwrap().e_tag(), Some(expected.as_str()));
    assert_eq!(
        failure(&subset),
        (Some(404), Some("NoSuchUpload".to_owned()))
    );
    assert_eq!(same.unwrap().e_tag(), Some(expected.as_str()));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
#[tokio::test]
async fn complete_conditional_writes() {
    let t = case("complete_conditional_writes").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"old").await;
    let current = etag_of(b"old");
    let id = create(&t, &bucket, "k").await;
    let etag = upload_part(&t, &bucket, "k", &id, 1, b"new".to_vec()).await;
    let parts = [(1, etag.as_str())];
    let if_none_match = complete_request(&t, &bucket, "k", &id, &parts)
        .if_none_match("*")
        .send()
        .await;
    let listed_after_412 = list_parts_status(&t, &bucket, "k", &id).await;
    let wrong_if_match = complete_request(&t, &bucket, "k", &id, &parts)
        .if_match("\"0\"")
        .send()
        .await;
    let right_if_match = complete_request(&t, &bucket, "k", &id, &parts)
        .if_match(&current)
        .send()
        .await;
    let body = get_body(&t, &bucket, "k").await;

    let new_id = create(&t, &bucket, "new").await;
    let new_etag = upload_part(&t, &bucket, "new", &new_id, 1, b"n".to_vec()).await;
    let new_key = complete_request(&t, &bucket, "new", &new_id, &[(1, &new_etag)])
        .if_none_match("*")
        .send()
        .await;

    let absent_id = create(&t, &bucket, "absent").await;
    let absent_etag = upload_part(&t, &bucket, "absent", &absent_id, 1, b"a".to_vec()).await;
    let absent = complete_request(&t, &bucket, "absent", &absent_id, &[(1, &absent_etag)])
        .if_match(&current)
        .send()
        .await;
    abort(&t, &bucket, "absent", &absent_id).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        failure(&if_none_match),
        (Some(412), Some("PreconditionFailed".to_owned()))
    );
    assert_eq!(listed_after_412, Some(200));
    assert_eq!(
        failure(&wrong_if_match),
        (Some(412), Some("PreconditionFailed".to_owned()))
    );
    assert_eq!(failure(&right_if_match), (Some(200), None));
    assert_eq!(body, b"new");
    assert_eq!(failure(&new_key), (Some(200), None));
    assert_eq!(failure(&absent), (Some(404), Some("NoSuchKey".to_owned())));
}

#[tokio::test]
async fn complete_conditional_etag_forms_are_501() {
    let t = case("complete_conditional_etag_forms_are_501").await;
    let bucket = t.fresh_bucket().await;
    let mut present = Vec::new();
    for key in ["present", "both"] {
        let put = t
            .client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"old"))
            .send()
            .await;
        present.push(put.map(|out| out.e_tag().unwrap_or_default().to_owned()));
    }
    let present_etag = present[0].as_deref().unwrap_or("\"abc\"").to_owned();
    let mut rows = Vec::new();
    for (what, key, if_match, if_none_match) in [
        ("If-None-Match: \"abc\", key absent", "k", None, "\"abc\""),
        (
            "If-None-Match: <the object's ETag>, key present",
            "present",
            None,
            present_etag.as_str(),
        ),
        (
            "If-Match: <the object's ETag> with If-None-Match: *",
            "both",
            Some(present_etag.as_str()),
            "*",
        ),
        (
            "If-Match: \"abc\" with If-None-Match: *, key absent",
            "k2",
            Some("\"abc\""),
            "*",
        ),
    ] {
        let id = create(&t, &bucket, key).await;
        let etag = upload_part(&t, &bucket, key, &id, 1, b"x".to_vec()).await;
        let completed = complete_request(&t, &bucket, key, &id, &[(1, &etag)])
            .set_if_match(if_match.map(str::to_owned))
            .if_none_match(if_none_match)
            .send()
            .await;
        let listed = list_parts_status(&t, &bucket, key, &id).await;
        rows.push((what, completed, listed));
    }
    let head = |key: &'static str| {
        t.raw()
            .request(Method::HEAD, &format!("/{bucket}/{key}"))
            .send()
    };
    let heads = [
        head("k").await,
        head("present").await,
        head("both").await,
        head("k2").await,
    ];
    t.destroy_bucket(&bucket).await;

    for put in present {
        put.expect("PutObject");
    }
    if t.is_aws {
        for (what, completed, listed) in &rows {
            eprintln!(
                "AWS-PROBE: CompleteMultipartUpload with {what}: {}; ListParts after {listed:?}",
                sdk_probe(completed)
            );
        }
        for (key, head) in ["k", "present", "both", "k2"].iter().zip(&heads) {
            eprintln!(
                "AWS-PROBE: HEAD {key} after the conditional completes: {} ETag {:?} (before: {present_etag})",
                head.status.as_u16(),
                head.header("etag")
            );
        }
        return;
    }
    for (what, completed, listed) in &rows {
        assert_eq!(
            failure(completed),
            (Some(501), Some("NotImplemented".to_owned())),
            "{what}"
        );
        assert_eq!(*listed, Some(200), "{what}");
    }
    let [absent, present, both, absent2] = &heads;
    assert_eq!(absent.status, StatusCode::NOT_FOUND);
    assert_eq!(absent2.status, StatusCode::NOT_FOUND);
    assert_eq!(present.header("etag"), Some(present_etag.as_str()));
    assert_eq!(both.header("etag"), Some(present_etag.as_str()));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
// unverified: the message (AWS's error-code table); Mucket keeps the upload, so a retry with If-None-Match: * conflicts again and one without it completes; a successful delete of the key counts even when no object existed (AWS-PROBE lines from run 11: the answers, ListParts after the 409, the two retries, the delete of a key with no object)
#[tokio::test]
async fn complete_if_none_match_after_delete_is_conflict() {
    let t = case("complete_if_none_match_after_delete_is_conflict").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"old").await;
    let id = create(&t, &bucket, "k").await;
    let etag = upload_part(&t, &bucket, "k", &id, 1, b"uploaded".to_vec()).await;
    let deleted = t
        .client
        .delete_object()
        .bucket(&bucket)
        .key("k")
        .send()
        .await;
    let parts = [(1, etag.as_str())];
    let conflict = complete_request(&t, &bucket, "k", &id, &parts)
        .if_none_match("*")
        .send()
        .await;
    let listed_after = list_parts_status(&t, &bucket, "k", &id).await;
    let retried = complete_request(&t, &bucket, "k", &id, &parts)
        .if_none_match("*")
        .send()
        .await;
    let unconditional = complete_request(&t, &bucket, "k", &id, &parts).send().await;
    // A delete of a key that has no object, while an upload of it is in progress.
    let absent_id = create(&t, &bucket, "absent").await;
    let absent_etag = upload_part(&t, &bucket, "absent", &absent_id, 1, b"x".to_vec()).await;
    let absent_deleted = t
        .client
        .delete_object()
        .bucket(&bucket)
        .key("absent")
        .send()
        .await;
    let absent = complete_request(&t, &bucket, "absent", &absent_id, &[(1, &absent_etag)])
        .if_none_match("*")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    deleted.expect("DeleteObject k");
    absent_deleted.expect("DeleteObject absent");
    if t.is_aws {
        for (what, result) in [
            (
                "Complete with If-None-Match: * after DeleteObject",
                &conflict,
            ),
            ("its retry with If-None-Match: *", &retried),
            ("then its retry without a condition", &unconditional),
            (
                "Complete with If-None-Match: * after DeleteObject of a key with no object",
                &absent,
            ),
        ] {
            eprintln!("AWS-PROBE: {what}: {}", sdk_probe(result));
        }
        eprintln!("AWS-PROBE: ListParts after the 409: {listed_after:?}");
    }
    assert_eq!(
        failure(&conflict),
        (Some(409), Some("ConditionalRequestConflict".to_owned()))
    );
    if t.is_aws {
        return;
    }
    assert_eq!(listed_after, Some(200));
    assert_eq!(
        failure(&retried),
        (Some(409), Some("ConditionalRequestConflict".to_owned()))
    );
    assert_eq!(failure(&unconditional), (Some(200), None));
    assert_eq!(
        failure(&absent),
        (Some(409), Some("ConditionalRequestConflict".to_owned()))
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
#[tokio::test]
async fn mp_object_size_header() {
    let t = case("mp_object_size_header").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let etag = upload_part(&t, &bucket, "k", &id, 1, b"12345".to_vec()).await;
    let wrong = complete_request(&t, &bucket, "k", &id, &[(1, &etag)])
        .mpu_object_size(4)
        .send()
        .await;
    let right = complete_request(&t, &bucket, "k", &id, &[(1, &etag)])
        .mpu_object_size(5)
        .send()
        .await;
    if right.is_err() {
        abort(&t, &bucket, "k", &id).await;
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        failure(&wrong),
        (Some(400), Some("InvalidRequest".to_owned()))
    );
    assert_eq!(failure(&right), (Some(200), None));
}

#[tokio::test]
async fn ranged_get_across_parts() {
    let t = case("ranged_get_across_parts").await;
    let bucket = t.fresh_bucket().await;
    let parts = [
        filled(5 * MIB, b'a'),
        filled(5 * MIB, b'b'),
        filled(5 * MIB, b'c'),
    ];
    multipart_put(&t, &bucket, "k", &parts).await;
    let mut bodies = Vec::new();
    for range in [
        "bytes=5242879-5242880",
        "bytes=5242879-10485760",
        "bytes=-5242881",
    ] {
        let out = t
            .client
            .get_object()
            .bucket(&bucket)
            .key("k")
            .range(range)
            .send()
            .await
            .unwrap_or_else(|e| panic!("{range}: {e:?}"));
        bodies.push((range, out.body.collect().await.unwrap().to_vec()));
    }
    t.destroy_bucket(&bucket).await;

    let expected = [
        b"ab".to_vec(),
        [vec![b'a'], filled(5 * MIB, b'b'), vec![b'c']].concat(),
        [vec![b'b'], filled(5 * MIB, b'c')].concat(),
    ];
    for ((range, body), expected) in bodies.iter().zip(expected) {
        assert_eq!(body.len(), expected.len(), "{range}");
        assert!(*body == expected, "{range}");
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html
#[tokio::test]
async fn last_modified_is_initiation_time() {
    let t = case("last_modified_is_initiation_time").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    tokio::time::sleep(t.next_second()).await;
    let etag = upload_part(&t, &bucket, "k", &id, 1, b"x".to_vec()).await;
    complete_request(&t, &bucket, "k", &id, &[(1, &etag)])
        .send()
        .await
        .unwrap();
    let head = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .unwrap();
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    let initiated = *uploads.uploads()[0].initiated().expect("Initiated");
    let last_modified = *listed.contents()[0].last_modified().expect("LastModified");
    assert_eq!(last_modified, initiated);
    assert_eq!(
        head.last_modified().expect("last-modified").secs(),
        initiated.secs()
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html
#[tokio::test]
async fn default_checksum_of_multipart_object() {
    let t = case("default_checksum_of_multipart_object").await;
    let bucket = t.fresh_bucket().await;
    let parts = [filled(5 * MIB, b'x'), b"tail".to_vec()];
    multipart_put(&t, &bucket, "k", &parts).await;
    let head = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        head.checksum_crc64_nvme(),
        Some(crc64nvme_of(&parts.concat()).as_str())
    );
    assert_eq!(head.checksum_type(), Some(&ChecksumType::FullObject));
}

type Listed = aws_sdk_s3::operation::list_multipart_uploads::ListMultipartUploadsOutput;

async fn list_uploads(
    t: &Target,
    bucket: &str,
    prefix: Option<&str>,
    delimiter: Option<&str>,
    key_marker: Option<&str>,
    upload_id_marker: Option<&str>,
    max: Option<i32>,
) -> Listed {
    t.client
        .list_multipart_uploads()
        .bucket(bucket)
        .set_prefix(prefix.map(str::to_owned))
        .set_delimiter(delimiter.map(str::to_owned))
        .set_key_marker(key_marker.map(str::to_owned))
        .set_upload_id_marker(upload_id_marker.map(str::to_owned))
        .set_max_uploads(max)
        .send()
        .await
        .unwrap_or_else(|e| panic!("listing uploads of {bucket}: {e:?}"))
}

fn upload_pairs(listed: &Listed) -> Vec<(String, String)> {
    listed
        .uploads()
        .iter()
        .map(|u| {
            (
                u.key().expect("key").to_owned(),
                u.upload_id().expect("upload id").to_owned(),
            )
        })
        .collect()
}

fn upload_keys(listed: &Listed) -> Vec<String> {
    upload_pairs(listed).into_iter().map(|(k, _)| k).collect()
}

fn common_prefixes(listed: &Listed) -> Vec<&str> {
    listed
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect()
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
// source: observed on AWS 2026-11-30 run 2 (200 with NextKeyMarker b, the last listed key, on an untruncated page)
// source: observed on AWS 2026-11-30 run 3 (200 with NextUploadIdMarker the last listed upload's id on an untruncated page)
#[tokio::test]
async fn list_uploads_order_and_shape() {
    let t = case("list_uploads_order_and_shape").await;
    let bucket = t.fresh_bucket().await;
    let b = create(&t, &bucket, "b").await;
    let a1 = create(&t, &bucket, "a").await;
    let a2 = create(&t, &bucket, "a").await;
    let listed = list_uploads(&t, &bucket, None, None, None, None, None).await;
    for (key, id) in [("b", &b), ("a", &a1), ("a", &a2)] {
        abort(&t, &bucket, key, id).await;
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        upload_pairs(&listed),
        [
            ("a".to_owned(), a1),
            ("a".to_owned(), a2),
            ("b".to_owned(), b.clone())
        ]
    );
    for upload in listed.uploads() {
        assert!(upload.initiated().is_some());
        assert_eq!(upload.storage_class(), Some(&StorageClass::Standard));
        assert!(upload.owner().and_then(|o| o.id()).is_some());
        assert!(upload.initiator().and_then(|i| i.id()).is_some());
    }
    assert_eq!(listed.bucket(), Some(bucket.as_str()));
    assert_eq!(listed.max_uploads(), Some(1000));
    assert_eq!(listed.is_truncated(), Some(false));
    assert_eq!(listed.next_key_marker(), Some("b"));
    assert_eq!(listed.next_upload_id_marker(), Some(b.as_str()));
}

// Deviation truncated-prefix-page-markers: Mucket only; AWS answered NextKeyMarker "" on a
// truncated CommonPrefix-only page (run 3), so its markers would restart the listing.
#[tokio::test]
async fn list_uploads_pages_through_common_prefixes() {
    let t = case("list_uploads_pages_through_common_prefixes").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut created = Vec::new();
    for key in ["a/1", "a/2", "b", "c/1", "d"] {
        created.push((key, create(&t, &bucket, key).await));
    }
    let (mut prefixes, mut keys, mut pages) = (Vec::new(), Vec::new(), 0);
    let (mut key_marker, mut id_marker): (Option<String>, Option<String>) = (None, None);
    loop {
        pages += 1;
        assert!(
            pages <= created.len(),
            "markers do not advance: {key_marker:?}"
        );
        let page = list_uploads(
            &t,
            &bucket,
            None,
            Some("/"),
            key_marker.as_deref(),
            id_marker.as_deref(),
            Some(1),
        )
        .await;
        prefixes.extend(common_prefixes(&page).into_iter().map(str::to_owned));
        keys.extend(upload_keys(&page));
        if page.is_truncated() != Some(true) {
            break;
        }
        key_marker = page.next_key_marker().map(str::to_owned);
        id_marker = page.next_upload_id_marker().map(str::to_owned);
    }
    for (key, id) in &created {
        abort(&t, &bucket, key, id).await;
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(prefixes, ["a/", "c/"]);
    assert_eq!(keys, ["b", "d"]);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
#[tokio::test]
async fn list_uploads_pagination() {
    let t = case("list_uploads_pagination").await;
    let bucket = t.fresh_bucket().await;
    let mut created = Vec::new();
    for key in ["b", "a", "a"] {
        created.push((key.to_owned(), create(&t, &bucket, key).await));
    }
    let mut seen = Vec::new();
    let mut truncated = Vec::new();
    let (mut key_marker, mut id_marker): (Option<String>, Option<String>) = (None, None);
    loop {
        let page = list_uploads(
            &t,
            &bucket,
            None,
            None,
            key_marker.as_deref(),
            id_marker.as_deref(),
            Some(1),
        )
        .await;
        assert_eq!(page.max_uploads(), Some(1));
        seen.extend(upload_pairs(&page));
        truncated.push(page.is_truncated());
        if page.is_truncated() != Some(true) {
            break;
        }
        key_marker = page.next_key_marker().map(str::to_owned);
        id_marker = page.next_upload_id_marker().map(str::to_owned);
    }
    let capped = list_uploads(&t, &bucket, None, None, None, None, Some(5000)).await;
    for (key, id) in &created {
        abort(&t, &bucket, key, id).await;
    }
    t.destroy_bucket(&bucket).await;

    let expected = vec![created[1].clone(), created[2].clone(), created[0].clone()];
    assert_eq!(seen, expected);
    assert_eq!(truncated, [Some(true), Some(true), Some(false)]);
    assert_eq!(capped.max_uploads(), Some(1000));
}

// source: observed on AWS 2026-11-30 run 2 (200 with an empty NextKeyMarker on an empty max-uploads=0 page)
// source: observed on AWS 2026-11-30 run 3 (200 with an empty NextUploadIdMarker on an empty max-uploads=0 page)
#[tokio::test]
async fn list_uploads_max_uploads_zero() {
    let t = case("list_uploads_max_uploads_zero").await;
    let bucket = t.fresh_bucket().await;
    let id = create(&t, &bucket, "k").await;
    let listed = list_uploads(&t, &bucket, None, None, None, None, Some(0)).await;
    abort(&t, &bucket, "k", &id).await;
    t.destroy_bucket(&bucket).await;

    assert!(listed.uploads().is_empty());
    assert_eq!(listed.max_uploads(), Some(0));
    assert_eq!(listed.is_truncated(), Some(false));
    assert_eq!(listed.next_key_marker(), Some(""));
    assert_eq!(listed.next_upload_id_marker(), Some(""));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
#[tokio::test]
async fn list_uploads_prefix_and_delimiter() {
    let t = case("list_uploads_prefix_and_delimiter").await;
    let bucket = t.fresh_bucket().await;
    let mut created = Vec::new();
    for key in ["x/1", "x/2", "y"] {
        created.push((key, create(&t, &bucket, key).await));
    }
    let grouped = list_uploads(&t, &bucket, None, Some("/"), None, None, None).await;
    let prefixed = list_uploads(&t, &bucket, Some("x/"), None, None, None, None).await;
    for (key, id) in &created {
        abort(&t, &bucket, key, id).await;
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(common_prefixes(&grouped), ["x/"]);
    assert_eq!(upload_keys(&grouped), ["y"]);
    assert_eq!(grouped.delimiter(), Some("/"));
    assert_eq!(upload_keys(&prefixed), ["x/1", "x/2"]);
    assert_eq!(prefixed.prefix(), Some("x/"));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
#[tokio::test]
async fn key_marker_alone_skips_that_key() {
    let t = case("key_marker_alone_skips_that_key").await;
    let bucket = t.fresh_bucket().await;
    let mut created = Vec::new();
    for key in ["a", "a", "b"] {
        created.push((key, create(&t, &bucket, key).await));
    }
    let alone = list_uploads(&t, &bucket, None, None, Some("a"), None, None).await;
    let with_id = list_uploads(
        &t,
        &bucket,
        None,
        None,
        Some("a"),
        Some(&created[0].1),
        None,
    )
    .await;
    let id_only = list_uploads(&t, &bucket, None, None, None, Some(&created[0].1), None).await;
    for (key, id) in &created {
        abort(&t, &bucket, key, id).await;
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(upload_keys(&alone), ["b"]);
    assert_eq!(alone.key_marker(), Some("a"));
    assert_eq!(upload_keys(&with_id), ["a", "b"]);
    assert_eq!(upload_pairs(&with_id)[0].1, created[1].1);
    assert_eq!(upload_keys(&id_only), ["a", "a", "b"]);
}

// unverified: a common prefix at or before the key-marker is assumed to be skipped, as ListObjectsV2 start-after does
#[tokio::test]
async fn list_uploads_delimiter_skips_prefix_at_key_marker() {
    let t = case("list_uploads_delimiter_skips_prefix_at_key_marker").await;
    let bucket = t.fresh_bucket().await;
    let mut created = Vec::new();
    for key in ["x/1", "x/2", "y"] {
        created.push((key, create(&t, &bucket, key).await));
    }
    let inside = list_uploads(&t, &bucket, None, Some("/"), Some("x/1"), None, None).await;
    let before = list_uploads(&t, &bucket, None, Some("/"), Some("a"), None, None).await;
    for (key, id) in &created {
        abort(&t, &bucket, key, id).await;
    }
    t.destroy_bucket(&bucket).await;

    assert!(common_prefixes(&inside).is_empty());
    assert_eq!(upload_keys(&inside), ["y"]);
    assert_eq!(common_prefixes(&before), ["x/"]);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
// source: observed on AWS 2026-11-30 run 2 (200: Prefix sp+ace/)
// source: observed on AWS 2026-11-30 run 3 (200 with an empty NextKeyMarker on a page whose only entry is a CommonPrefix)
// unverified: KeyMarker, Upload Key, NextKeyMarker, Delimiter and CommonPrefixes use the same encoder as Prefix;
// the CommonPrefix-only page is truncated; NextUploadIdMarker is empty on it on AWS
// Deviation truncated-prefix-page-markers: Mucket keeps the prefix as NextKeyMarker there.
#[tokio::test]
async fn list_uploads_encoding_type_url() {
    let t = case("list_uploads_encoding_type_url").await;
    let bucket = t.fresh_bucket().await;
    let key = "sp ace/\u{fc}+";
    let first = create(&t, &bucket, key).await;
    let second = create(&t, &bucket, key).await;
    let z = create(&t, &bucket, "sp ace/\u{fd}").await;
    let keyed = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .prefix("sp ace/")
        .key_marker("sp ace/")
        .max_uploads(1)
        .encoding_type(EncodingType::Url)
        .send()
        .await
        .unwrap();
    let grouped = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .prefix("sp ace/")
        .delimiter("\u{fc}")
        .max_uploads(1)
        .encoding_type(EncodingType::Url)
        .send()
        .await
        .unwrap();
    for (k, id) in [(key, &first), (key, &second), ("sp ace/\u{fd}", &z)] {
        abort(&t, &bucket, k, id).await;
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(keyed.encoding_type(), Some(&EncodingType::Url));
    assert_eq!(keyed.prefix(), Some("sp+ace/"));
    assert_eq!(keyed.key_marker(), Some("sp+ace/"));
    assert_eq!(
        upload_pairs(&keyed),
        [("sp+ace/%C3%BC%2B".to_owned(), first.clone())]
    );
    assert_eq!(keyed.next_key_marker(), Some("sp+ace/%C3%BC%2B"));
    assert_eq!(keyed.next_upload_id_marker(), Some(first.as_str()));

    assert_eq!(grouped.delimiter(), Some("%C3%BC"));
    assert_eq!(common_prefixes(&grouped), ["sp+ace/%C3%BC"]);
    assert_eq!(grouped.is_truncated(), Some(true));
    let grouped_markers = (grouped.next_key_marker(), grouped.next_upload_id_marker());
    if t.is_aws {
        assert_eq!(grouped_markers, (Some(""), Some("")));
    } else {
        assert_eq!(grouped_markers, (Some("sp+ace/%C3%BC"), None));
    }
}

#[tokio::test]
async fn finished_uploads_are_not_listed() {
    let t = case("finished_uploads_are_not_listed").await;
    let bucket = t.fresh_bucket().await;
    let completed = create(&t, &bucket, "done").await;
    let etag = upload_part(&t, &bucket, "done", &completed, 1, b"x".to_vec()).await;
    t.client
        .complete_multipart_upload()
        .bucket(&bucket)
        .key("done")
        .upload_id(&completed)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .parts(CompletedPart::builder().part_number(1).e_tag(etag).build())
                .build(),
        )
        .send()
        .await
        .unwrap();
    let aborted = create(&t, &bucket, "gone").await;
    abort(&t, &bucket, "gone", &aborted).await;
    let open = create(&t, &bucket, "open").await;
    let listed = list_uploads(&t, &bucket, None, None, None, None, None).await;
    abort(&t, &bucket, "open", &open).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(upload_pairs(&listed), [("open".to_owned(), open)]);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
// unverified: the status and message of partNumber combined with Range, and partNumber=0.
#[tokio::test]
async fn get_and_head_part_number() {
    let t = case("get_and_head_part_number").await;
    let bucket = t.fresh_bucket().await;
    let parts = [filled(5 * MIB, b'a'), filled(5 * MIB, b'b'), b"c".to_vec()];
    let object_etag = multipart_put(&t, &bucket, "k", &parts).await;
    let get = t
        .client
        .get_object()
        .bucket(&bucket)
        .key("k")
        .part_number(2)
        .send()
        .await;
    let head = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .part_number(3)
        .send()
        .await;
    let raw_get = |query: &'static str| {
        t.raw()
            .request(Method::GET, &format!("/{bucket}/k?{query}"))
            .send()
    };
    let beyond = raw_get("partNumber=4").await;
    let zero = raw_get("partNumber=0").await;
    let too_big = raw_get("partNumber=10001").await;
    let with_range = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k?partNumber=1"))
        .header("range", "bytes=0-1")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let get = get.unwrap();
    assert_eq!(get.content_range(), Some("bytes 5242880-10485759/10485761"));
    assert_eq!(get.parts_count(), Some(3));
    assert_eq!(get.e_tag(), Some(object_etag.as_str()));
    assert_eq!(get.content_length(), Some(5 * MIB as i64));
    let body = get.body.collect().await.unwrap().to_vec();
    assert!(body == parts[1], "partNumber=2 body differs from part 2");
    let head = head.unwrap();
    assert_eq!(head.content_length(), Some(1));
    assert_eq!(
        head.content_range(),
        Some("bytes 10485760-10485760/10485761")
    );
    assert_eq!(head.parts_count(), Some(3));
    assert_eq!(head.e_tag(), Some(object_etag.as_str()));
    assert_error(
        &beyond,
        StatusCode::RANGE_NOT_SATISFIABLE,
        "InvalidPartNumber",
        "partNumber=4",
    );
    assert_error(
        &zero,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "partNumber=0",
    );
    assert_error(
        &too_big,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "partNumber=10001",
    );
    assert_error(
        &with_range,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "partNumber with Range",
    );
}

// source: https://bugs.launchpad.net/swift/+bug/1735284
#[tokio::test]
async fn part_number_on_single_part_object() {
    let t = case("part_number_on_single_part_object").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"hello world").await;
    let first = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k?partNumber=1"))
        .send()
        .await;
    let first_head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k?partNumber=1"))
        .send()
        .await;
    let second = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k?partNumber=2"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(first.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(first.body.as_ref(), b"hello world");
    assert_eq!(first.header("content-range"), Some("bytes 0-10/11"));
    assert_eq!(first.header("x-amz-mp-parts-count"), None);
    assert_eq!(first_head.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(first_head.header("content-length"), Some("11"));
    assert_error(
        &second,
        StatusCode::RANGE_NOT_SATISFIABLE,
        "InvalidPartNumber",
        "partNumber=2",
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
#[tokio::test]
async fn get_and_head_unsupported_inputs_are_501() {
    let t = case("get_and_head_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"x").await;
    let mut results = Vec::new();
    for (what, query, header) in [
        (
            "SSE-C",
            "",
            Some(("x-amz-server-side-encryption-customer-algorithm", "AES256")),
        ),
        (
            "request payer",
            "",
            Some(("x-amz-request-payer", "requester")),
        ),
    ] {
        for method in [Method::GET, Method::HEAD] {
            let mut req = t
                .raw()
                .request(method.clone(), &format!("/{bucket}/k?{query}"));
            if let Some((name, value)) = header {
                req = req.header(name, value);
            }
            results.push((what, method, req.send().await));
        }
    }
    t.destroy_bucket(&bucket).await;

    for (what, method, resp) in results {
        assert_eq!(resp.status, StatusCode::NOT_IMPLEMENTED, "{what} {method}");
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
#[tokio::test]
async fn part_number_with_conditionals() {
    let t = case("part_number_with_conditionals").await;
    let bucket = t.fresh_bucket().await;
    let parts = [filled(5 * MIB, b'a'), b"b".to_vec()];
    let etag = multipart_put(&t, &bucket, "k", &parts).await;
    let mut results = Vec::new();
    for method in [Method::GET, Method::HEAD] {
        let send = |name: &str, value: &str| {
            t.raw()
                .request(method.clone(), &format!("/{bucket}/k?partNumber=2"))
                .header(name, value)
                .send()
        };
        let not_modified = send("if-none-match", &etag).await;
        let failed = send("if-match", "\"0123456789abcdef0123456789abcdef\"").await;
        results.push((method.clone(), not_modified, failed));
    }
    t.destroy_bucket(&bucket).await;

    for (method, not_modified, failed) in results {
        assert_eq!(
            not_modified.status,
            StatusCode::NOT_MODIFIED,
            "If-None-Match {method}"
        );
        assert_eq!(
            failed.status,
            StatusCode::PRECONDITION_FAILED,
            "If-Match {method}"
        );
        if method == Method::GET {
            assert_eq!(failed.error_code().as_deref(), Some("PreconditionFailed"));
        }
    }
}

// unverified: AWS answers partNumber=1 on an empty object with 200 and no Content-Range (assumed:
// a 206 needs a satisfiable range)
#[tokio::test]
async fn part_number_on_empty_object() {
    let t = case("part_number_on_empty_object").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"").await;
    let get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k?partNumber=1"))
        .send()
        .await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k?partNumber=1"))
        .send()
        .await;
    let second = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k?partNumber=2"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    for (what, resp) in [("GET", &get), ("HEAD", &head)] {
        assert_eq!(resp.status, StatusCode::OK, "{what}");
        assert_eq!(resp.header("content-range"), None, "{what}");
        assert_eq!(resp.header("content-length"), Some("0"), "{what}");
    }
    assert!(get.body.is_empty());
    assert_error(
        &second,
        StatusCode::RANGE_NOT_SATISFIABLE,
        "InvalidPartNumber",
        "partNumber=2",
    );
}

fn pattern_byte(i: usize) -> u8 {
    (i % 251) as u8
}

/// `len` bytes of `pattern_byte`, produced in 64 KiB frames as they are polled.
struct PatternBody {
    pos: usize,
    len: usize,
}

impl Body for PatternBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let n = (self.len - self.pos).min(64 * 1024);
        if n == 0 {
            return Poll::Ready(None);
        }
        let chunk: Bytes = (self.pos..self.pos + n).map(pattern_byte).collect();
        self.pos += n;
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact((self.len - self.pos) as u64)
    }
}

/// A client configured the way mucket-bench configures its own.
fn bench_client(t: &Target) -> aws_sdk_s3::Client {
    let config = t
        .client
        .config()
        .to_builder()
        .force_path_style(true)
        .retry_config(RetryConfig::disabled())
        .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
        .build();
    aws_sdk_s3::Client::from_conf(config)
}

#[tokio::test]
async fn three_part_8_mib_upload_round_trips() {
    let t = case("three_part_8_mib_upload_round_trips").await;
    let bucket = t.fresh_bucket().await;
    let client = bench_client(&t);
    let sizes = [8 * MIB, 8 * MIB, 4 * MIB];
    let id = client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("bench.bin")
        .send()
        .await
        .unwrap()
        .upload_id()
        .expect("upload id")
        .to_owned();
    let permits = std::sync::Arc::new(Semaphore::new(2));
    let mut uploads = tokio::task::JoinSet::new();
    for (i, len) in sizes.into_iter().enumerate() {
        let number = i as i32 + 1;
        let (client, bucket, id) = (client.clone(), bucket.clone(), id.clone());
        let permits = permits.clone();
        uploads.spawn(async move {
            let _permit = permits.acquire().await.unwrap();
            let body = ByteStream::new(SdkBody::retryable(move || {
                SdkBody::from_body_1_x(PatternBody { pos: 0, len })
            }));
            let out = client
                .upload_part()
                .bucket(bucket)
                .key("bench.bin")
                .upload_id(id)
                .part_number(number)
                .content_length(len as i64)
                .body(body)
                .send()
                .await
                .map_err(|e| format!("part {number}: {e:?}"))?;
            Ok::<_, String>(
                CompletedPart::builder()
                    .part_number(number)
                    .set_e_tag(out.e_tag().map(str::to_owned))
                    .build(),
            )
        });
    }
    let mut parts = Vec::new();
    while let Some(joined) = uploads.join_next().await {
        parts.push(joined.map_err(|e| format!("join: {e}")).and_then(|r| r));
    }
    let completed: Result<Vec<CompletedPart>, String> = parts.into_iter().collect();
    let (mut done, mut read) = (None, None);
    if let Ok(completed) = &completed {
        let mut completed = completed.clone();
        completed.sort_by_key(|p| p.part_number());
        let completion = client
            .complete_multipart_upload()
            .bucket(&bucket)
            .key("bench.bin")
            .upload_id(&id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(completed))
                    .build(),
            )
            .send()
            .await;
        if completion.is_ok() {
            let head = client
                .head_object()
                .bucket(&bucket)
                .key("bench.bin")
                .send()
                .await;
            let body = get_body(&t, &bucket, "bench.bin").await;
            read = Some((head, body));
        }
        done = Some(completion);
    }
    t.destroy_bucket(&bucket).await;

    completed.unwrap();
    let etag = done.unwrap().unwrap().e_tag().unwrap().to_owned();
    let (head, body) = read.unwrap();
    assert!(etag.ends_with("-3\""), "{etag}");
    assert_eq!(head.unwrap().content_length(), Some(20_971_520));
    let expected: Vec<u8> = sizes
        .iter()
        .flat_map(|&len| (0..len).map(pattern_byte))
        .collect();
    assert!(body == expected, "GET body differs from the parts");
}

async fn complete_one_byte(t: &Target, bucket: &str, key: &str, body: &[u8]) -> RawResponse {
    let id = create(t, bucket, key).await;
    let etag = upload_part(t, bucket, key, &id, 1, body.to_vec()).await;
    complete_raw(t, bucket, key, &id, complete_xml(&[(1, &etag)])).await
}

fn listed(key: &str, version_id: &str, is_latest: bool, etag: String) -> conformance::Listed {
    conformance::Listed {
        key: key.to_owned(),
        version_id: version_id.to_owned(),
        is_latest,
        is_delete_marker: false,
        etag: Some(etag),
    }
}

fn completed_etag(resp: &RawResponse) -> Option<String> {
    let text = std::str::from_utf8(&resp.body).ok()?;
    let doc = roxmltree::Document::parse(text).ok()?;
    doc.root_element()
        .children()
        .find(|n| n.tag_name().name() == "ETag")
        .and_then(|n| n.text())
        .map(str::to_owned)
}

fn sorted(mut listed: Vec<conformance::Listed>) -> Vec<conformance::Listed> {
    listed.sort_by(|a, b| (&a.key, &a.version_id).cmp(&(&b.key, &b.version_id)));
    listed
}

// unverified: Complete writes a version as PutObject does in each state: no x-amz-version-id in a never-versioned bucket, a new id when Enabled; when Suspended it replaces only the null version; the second Suspended Complete also answers no x-amz-version-id
// source: observed on AWS 2026-11-30 run 2 (200 without x-amz-version-id: first Complete into a Suspended bucket)
#[tokio::test]
async fn complete_creates_a_version_per_state() {
    let t = case("complete_creates_a_version_per_state").await;
    let plain = t.fresh_bucket().await;
    let plain_done = complete_one_byte(&t, &plain, "k", b"p").await;
    t.destroy_bucket(&plain).await;

    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"plain").await;
    let first = complete_one_byte(&t, &bucket, "k", b"1").await;
    let after_first = all_versions(&t, &bucket).await;
    let second = complete_one_byte(&t, &bucket, "k", b"2").await;
    let after_second = all_versions(&t, &bucket).await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Suspended).await;
    let null_one = complete_one_byte(&t, &bucket, "k", b"3").await;
    let null_two = complete_one_byte(&t, &bucket, "k", b"4").await;
    let after_suspended = all_versions(&t, &bucket).await;
    let body = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(plain_done.status, StatusCode::OK);
    assert_eq!(plain_done.header("x-amz-version-id"), None);
    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(second.status, StatusCode::OK);
    let m1 = first.header("x-amz-version-id").expect("first version id");
    let m2 = second
        .header("x-amz-version-id")
        .expect("second version id");
    assert_ne!(m1, "null");
    assert_ne!(m1, v1);
    assert_ne!(m2, m1);
    assert_ne!(m2, v1);
    let mp = |body: &[u8]| multipart_etag(&[body]);
    let v1_entry = |latest| listed("k", &v1, latest, etag_of(b"plain"));
    assert_eq!(
        sorted(after_first),
        sorted(vec![listed("k", m1, true, mp(b"1")), v1_entry(false)])
    );
    assert_eq!(
        sorted(after_second),
        sorted(vec![
            listed("k", m2, true, mp(b"2")),
            listed("k", m1, false, mp(b"1")),
            v1_entry(false),
        ])
    );
    for (what, resp) in [("first null", &null_one), ("second null", &null_two)] {
        assert_eq!(resp.status, StatusCode::OK, "{what}");
        assert_eq!(resp.header("x-amz-version-id"), None, "{what}");
    }
    assert_eq!(
        sorted(after_suspended),
        sorted(vec![
            listed("k", "null", true, mp(b"4")),
            listed("k", m2, false, mp(b"2")),
            listed("k", m1, false, mp(b"1")),
            v1_entry(false),
        ])
    );
    assert_eq!(body, b"4");
}

// unverified: a retried Complete answers the ETag and version id of the version the first Complete created, even after a newer version, and creates no version
// source: observed on AWS 2026-11-30 run 2 (200 without x-amz-version-id: retried Complete of a null version after versioning was enabled)
#[tokio::test]
async fn retried_complete_in_versioned_bucket() {
    let t = case("retried_complete_in_versioned_bucket").await;
    let bucket = versioned_bucket(&t).await;
    let id = create(&t, &bucket, "k").await;
    let etag = upload_part(&t, &bucket, "k", &id, 1, b"data".to_vec()).await;
    let xml = complete_xml(&[(1, &etag)]);
    let first = complete_raw(&t, &bucket, "k", &id, xml.clone()).await;
    let at_once = complete_raw(&t, &bucket, "k", &id, xml.clone()).await;
    let v2 = put_version(&t, &bucket, "k", b"plain").await;
    let after_put = complete_raw(&t, &bucket, "k", &id, xml).await;
    let versions = all_versions(&t, &bucket).await;
    let body = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    let unversioned = t.fresh_bucket().await;
    let id = create(&t, &unversioned, "k").await;
    let etag = upload_part(&t, &unversioned, "k", &id, 1, b"data".to_vec()).await;
    let xml = complete_xml(&[(1, &etag)]);
    let before_enable = complete_raw(&t, &unversioned, "k", &id, xml.clone()).await;
    set_versioning(&t, &unversioned, BucketVersioningStatus::Enabled).await;
    let after_enable = complete_raw(&t, &unversioned, "k", &id, xml).await;
    t.destroy_bucket(&unversioned).await;

    let expected = multipart_etag(&[b"data"]);
    assert_eq!(first.status, StatusCode::OK);
    let m = first.header("x-amz-version-id").expect("version id");
    assert_ne!(m, "null");
    for (what, resp) in [
        ("first", &first),
        ("at once", &at_once),
        ("after put", &after_put),
    ] {
        assert_eq!(resp.status, StatusCode::OK, "{what}");
        assert_eq!(
            completed_etag(resp).as_deref(),
            Some(expected.as_str()),
            "{what}"
        );
        assert_eq!(resp.header("x-amz-version-id"), Some(m), "{what}");
    }
    assert_eq!(
        sorted(versions),
        sorted(vec![
            listed("k", &v2, true, etag_of(b"plain")),
            listed("k", m, false, expected),
        ])
    );
    assert_eq!(body, b"plain");
    assert_eq!(before_enable.status, StatusCode::OK);
    assert_eq!(before_enable.header("x-amz-version-id"), None);
    assert_eq!(after_enable.status, StatusCode::OK);
    assert_eq!(
        completed_etag(&after_enable),
        completed_etag(&before_enable)
    );
    assert_eq!(after_enable.header("x-amz-version-id"), None);
}

// unverified: partNumber with versionId reads that part of that version
#[tokio::test]
async fn part_number_read_of_a_version() {
    let t = case("part_number_read_of_a_version").await;
    let bucket = versioned_bucket(&t).await;
    multipart_put(
        &t,
        &bucket,
        "k",
        &[filled(5 * MIB, b'a'), filled(5 * MIB, b'b'), b"c".to_vec()],
    )
    .await;
    let m = all_versions(&t, &bucket)
        .await
        .pop()
        .expect("multipart version")
        .version_id;
    put_version(&t, &bucket, "k", b"plain").await;
    let part = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}/k?partNumber=2&versionId={m}"),
        )
        .send()
        .await;
    let latest = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k?partNumber=2"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(part.status, StatusCode::PARTIAL_CONTENT);
    assert!(
        part.body[..] == filled(5 * MIB, b'b')[..],
        "part 2 of the version differs"
    );
    assert_eq!(part.header("x-amz-mp-parts-count"), Some("3"));
    assert_eq!(part.header("x-amz-version-id"), Some(m.as_str()));
    assert_error(
        &latest,
        StatusCode::RANGE_NOT_SATISFIABLE,
        "InvalidPartNumber",
        "partNumber 2 of the single-part latest",
    );
}
