use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{MIB, RawResponse, Target, case, filled};
use http::{Method, StatusCode};
use md5::{Digest as _, Md5};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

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
    let initiator = listed.initiator().and_then(|i| i.id());
    assert!(initiator.is_some());
    assert_eq!(initiator, listed.owner().and_then(|o| o.id()));
    assert_eq!(listed.max_parts(), Some(1000));
    assert_eq!(listed.is_truncated(), Some(false));
    assert_eq!(failure(&head).0, Some(404));
    assert_eq!(aborted.status, StatusCode::NO_CONTENT);
    for (what, result) in [
        ("list after abort", failure(&list_after)),
        ("upload after abort", failure(&upload_after)),
        ("abort again", failure(&abort_again)),
    ] {
        assert_eq!(
            result,
            (Some(404), Some("NoSuchUpload".to_owned())),
            "{what}"
        );
    }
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
    let deleted = t.client.delete_bucket().bucket(&bucket).send().await;
    if deleted.is_err() {
        abort(&t, &bucket, "k", &id).await;
        t.destroy_bucket(&bucket).await;
    }
    assert_eq!(failure(&deleted), (Some(200), None));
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
        ("x-amz-checksum-algorithm", "SHA256"),
        ("x-amz-checksum-type", "FULL_OBJECT"),
        ("x-amz-server-side-encryption", "aws:kms"),
        ("x-amz-object-lock-mode", "GOVERNANCE"),
        ("x-amz-website-redirect-location", "/other"),
        ("x-amz-acl", "public-read"),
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
