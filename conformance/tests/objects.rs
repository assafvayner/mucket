use std::time::{Duration, SystemTime};

use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, MetadataDirective};
use conformance::{RawResponse, case, get_body, put};
use http::{Method, StatusCode};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const HELLO_ETAG: &str = "\"5eb63bbbe01eeed093cb22bb8f5acdc3\"";
const EMPTY_ETAG: &str = "\"d41d8cd98f00b204e9800998ecf8427e\"";

fn status<E: ProvideErrorMetadata>(err: &aws_sdk_s3::error::SdkError<E>) -> Option<u16> {
    err.raw_response().map(|r| r.status().as_u16())
}

/// An SDK answer as an `AWS-PROBE:` line records it: `200`, or status, code and message.
fn sdk_probe<T, E: ProvideErrorMetadata>(r: &Result<T, aws_sdk_s3::error::SdkError<E>>) -> String {
    match r {
        Ok(_) => "200".to_owned(),
        Err(e) => format!("{:?} {:?} {:?}", status(e), e.code(), e.message()),
    }
}

#[tokio::test]
async fn put_get_head_delete() {
    let t = case("put_get_head_delete").await;
    let bucket = t.fresh_bucket().await;
    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(b"hello world"))
        .send()
        .await;
    let get = t.client.get_object().bucket(&bucket).key("k").send().await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    let delete = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}/k"))
        .send()
        .await;
    let after = t.client.get_object().bucket(&bucket).key("k").send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.unwrap().e_tag(), Some(HELLO_ETAG));

    let get = get.unwrap();
    assert_eq!(get.e_tag(), Some(HELLO_ETAG));
    assert_eq!(get.content_length(), Some(11));
    assert_eq!(get.accept_ranges(), Some("bytes"));
    let last_modified = SystemTime::try_from(*get.last_modified().expect("Last-Modified")).unwrap();
    let skew = SystemTime::now()
        .duration_since(last_modified)
        .unwrap_or_else(|e| e.duration());
    assert!(
        skew < Duration::from_secs(60),
        "Last-Modified skew {skew:?}"
    );
    let last_modified_header = DateTime::from(last_modified)
        .fmt(aws_sdk_s3::primitives::DateTimeFormat::HttpDate)
        .unwrap();
    assert_eq!(
        &get.body.collect().await.unwrap().to_vec()[..],
        b"hello world"
    );

    assert_eq!(head.status, StatusCode::OK);
    assert!(head.body.is_empty());
    assert_eq!(head.header("etag"), Some(HELLO_ETAG));
    assert_eq!(head.header("content-length"), Some("11"));
    assert_eq!(head.header("accept-ranges"), Some("bytes"));
    assert_eq!(
        head.header("last-modified"),
        Some(last_modified_header.as_str())
    );

    assert_eq!(delete.status, StatusCode::NO_CONTENT);
    let err = after.unwrap_err();
    assert_eq!(err.code(), Some("NoSuchKey"), "{err:?}");
    assert_eq!(status(&err), Some(404));
}

#[tokio::test]
async fn default_content_type() {
    let t = case("default_content_type").await;
    let bucket = t.fresh_bucket().await;
    let put = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .body("x")
        .send()
        .await;
    let get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::OK);
    assert_eq!(get.status, StatusCode::OK);
    assert_eq!(get.header("content-type"), Some("binary/octet-stream"));
}

#[tokio::test]
async fn system_and_user_metadata_round_trip() {
    let t = case("system_and_user_metadata_round_trip").await;
    let bucket = t.fresh_bucket().await;
    let expires = "Wed, 21 Oct 2037 07:28:00 GMT";
    let put = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .header("content-type", "text/plain")
        .header("cache-control", "max-age=60")
        .header("content-disposition", "attachment; filename=\"a.txt\"")
        .header("content-encoding", "gzip")
        .header("content-language", "en")
        .header("expires", expires)
        .header("x-amz-meta-Color", "blue")
        .body("x")
        .send()
        .await;
    let get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k"))
        .send()
        .await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    let sdk_head = t.client.head_object().bucket(&bucket).key("k").send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::OK);
    for (what, resp) in [("get", &get), ("head", &head)] {
        assert_eq!(resp.status, StatusCode::OK, "{what}");
        assert_eq!(resp.header("content-type"), Some("text/plain"), "{what}");
        assert_eq!(resp.header("cache-control"), Some("max-age=60"), "{what}");
        assert_eq!(
            resp.header("content-disposition"),
            Some("attachment; filename=\"a.txt\""),
            "{what}"
        );
        assert_eq!(resp.header("content-encoding"), Some("gzip"), "{what}");
        assert_eq!(resp.header("content-language"), Some("en"), "{what}");
        assert_eq!(resp.header("expires"), Some(expires), "{what}");
        assert_eq!(resp.header("x-amz-meta-color"), Some("blue"), "{what}");
    }
    let sdk_head = sdk_head.unwrap();
    let metadata = sdk_head.metadata().expect("metadata");
    assert_eq!(metadata.len(), 1, "{metadata:?}");
    assert_eq!(metadata.get("color").map(String::as_str), Some("blue"));
}

// source: observed on AWS 2026-12-07 (run 10): a plain-body PUT with two Content-Encoding headers (deflate, then gzip) is 200 and HeadObject answers Content-Encoding "deflate", the first value only
// unverified: CreateMultipartUpload and CopyObject with MetadataDirective REPLACE (no aws-chunked body) store "gzip, aws-chunked" as sent (also AWS-PROBE lines, printed before any assertion); S3's answer to a signed plain-body PUT with two Content-Encoding headers, aws-chunked then gzip, and the Content-Encoding HEAD returns (AWS-PROBE line; Mucket: 200, "aws-chunked")
#[tokio::test]
async fn content_encoding_list_is_returned_as_sent() {
    let t = case("content_encoding_list_is_returned_as_sent").await;
    let bucket = t.fresh_bucket().await;
    let put = |key: &str, encoding: &str| {
        t.raw()
            .request(Method::PUT, &format!("/{bucket}/{key}"))
            .header("content-encoding", encoding)
            .body("x")
            .send()
    };
    let spaced = put("spaced", "deflate, gzip").await;
    let tight = put("tight", "deflate,gzip").await;
    let chunked = put("chunked", "gzip, aws-chunked").await;
    let twice = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/twice"))
        .header("content-encoding", "deflate")
        .header("content-encoding", "gzip")
        .body("x")
        .send()
        .await;
    let chunked_first = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/chunked-first"))
        .header("content-encoding", "aws-chunked")
        .header("content-encoding", "gzip")
        .body("x")
        .send()
        .await;
    let upload = t
        .client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("multipart")
        .content_encoding("gzip, aws-chunked")
        .send()
        .await
        .unwrap();
    let id = upload.upload_id().unwrap();
    let part = t
        .client
        .upload_part()
        .bucket(&bucket)
        .key("multipart")
        .upload_id(id)
        .part_number(1)
        .body(ByteStream::from_static(b"x"))
        .send()
        .await
        .unwrap();
    let completed = t
        .client
        .complete_multipart_upload()
        .bucket(&bucket)
        .key("multipart")
        .upload_id(id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .parts(
                    CompletedPart::builder()
                        .part_number(1)
                        .set_e_tag(part.e_tag().map(str::to_owned))
                        .build(),
                )
                .build(),
        )
        .send()
        .await;
    let copied = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("copy")
        .copy_source(format!("{bucket}/tight"))
        .metadata_directive(MetadataDirective::Replace)
        .content_encoding("gzip, aws-chunked")
        .send()
        .await;
    let head = |key: &'static str| {
        t.raw()
            .request(Method::HEAD, &format!("/{bucket}/{key}"))
            .send()
    };
    let spaced_head = head("spaced").await;
    let tight_head = head("tight").await;
    let chunked_head = head("chunked").await;
    let twice_head = head("twice").await;
    let chunked_first_head = head("chunked-first").await;
    let multipart_head = head("multipart").await;
    let copy_head = head("copy").await;
    t.destroy_bucket(&bucket).await;

    if t.is_aws {
        eprintln!(
            "AWS-PROBE: PutObject of a plain body with Content-Encoding aws-chunked, then gzip: {}; HEAD {} Content-Encoding {:?}",
            chunked_first.probe(),
            chunked_first_head.status.as_u16(),
            chunked_first_head.header("content-encoding")
        );
        for (what, result, head) in [
            (
                "CreateMultipartUpload",
                sdk_probe(&completed),
                &multipart_head,
            ),
            ("CopyObject REPLACE", sdk_probe(&copied), &copy_head),
        ] {
            eprintln!(
                "AWS-PROBE: {what} with Content-Encoding \"gzip, aws-chunked\": {result}; HEAD {} Content-Encoding {:?}",
                head.status.as_u16(),
                head.header("content-encoding")
            );
        }
    }

    for put in [&spaced, &tight, &chunked] {
        assert_eq!(put.status, StatusCode::OK);
    }
    assert_eq!(
        spaced_head.header("content-encoding"),
        Some("deflate, gzip")
    );
    assert_eq!(tight_head.header("content-encoding"), Some("deflate,gzip"));
    assert_eq!(
        chunked_head.header("content-encoding"),
        Some("gzip, aws-chunked")
    );
    assert_eq!(twice.status, StatusCode::OK, "{:?}", twice.body);
    assert_eq!(twice_head.header("content-encoding"), Some("deflate"));
    if !t.is_aws {
        assert_eq!(
            chunked_first.status,
            StatusCode::OK,
            "{:?}",
            chunked_first.body
        );
        assert_eq!(
            chunked_first_head.header("content-encoding"),
            Some("aws-chunked")
        );
    }
    completed.unwrap();
    copied.unwrap();
    for (what, resp) in [("multipart", &multipart_head), ("copy", &copy_head)] {
        assert_eq!(
            resp.header("content-encoding"),
            Some("gzip, aws-chunked"),
            "{what}"
        );
    }
}

// unverified: on a PUT whose body really is aws-chunked (a raw unsigned-trailer body sent with Content-Encoding "gzip, aws-chunked", and an SDK upload of a file with Content-Encoding gzip and its default CRC32 trailer, which sends Content-Encoding twice: gzip, then aws-chunked; Mucket joins repeated Content-Encoding headers with "," before s3s, which refuses a repeated header), the aws-chunked coding is removed and HeadObject answers Content-Encoding gzip
#[tokio::test]
async fn aws_chunked_coding_is_removed_from_a_chunked_body() {
    let t = case("aws_chunked_coding_is_removed_from_a_chunked_body").await;
    let bucket = t.fresh_bucket().await;
    let raw = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/raw"))
        .header("content-encoding", "gzip, aws-chunked")
        .header("x-amz-decoded-content-length", "11")
        .header("x-amz-trailer", "x-amz-checksum-crc32")
        .payload_hash("STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .body("b\r\nhello world\r\n0\r\nx-amz-checksum-crc32:DUoRhQ==\r\n\r\n")
        .send()
        .await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("body");
    std::fs::write(&path, b"hello world").unwrap();
    let sdk = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("sdk")
        .content_encoding("gzip")
        .body(ByteStream::from_path(&path).await.unwrap())
        .send()
        .await;
    let head = |key: &'static str| {
        t.raw()
            .request(Method::HEAD, &format!("/{bucket}/{key}"))
            .send()
    };
    let raw_head = head("raw").await;
    let sdk_head = head("sdk").await;
    let raw_body = get_body(&t, &bucket, "raw").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(raw.status, StatusCode::OK, "{:?}", raw.body);
    sdk.unwrap();
    assert_eq!(raw_body, b"hello world");
    assert_eq!(raw_head.header("content-encoding"), Some("gzip"));
    assert_eq!(sdk_head.header("content-encoding"), Some("gzip"));
}

#[tokio::test]
async fn empty_content_md5_is_invalid_digest() {
    let t = case("empty_content_md5_is_invalid_digest").await;
    let bucket = t.fresh_bucket().await;
    let put = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .header("content-md5", "")
        .body("bar")
        .send()
        .await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::BAD_REQUEST);
    assert_eq!(put.error_code().as_deref(), Some("InvalidDigest"));
    assert_eq!(head.status, StatusCode::NOT_FOUND);
}

// source: observed on AWS 2026-12-03 run 9 (404: GetObject of the missing key "\u{ae}\u{8a}-", U+008A being a C1 control, sent %C2%AE%C2%8A-)
// source: s3-tests test_object_read_unreadable expects 400 InvalidURI (tagged rgw-specific)
// unverified: the 404 is NoSuchKey and HeadObject of the missing key is 404; PutObject of the key is 200, and GetObject and HeadObject of it then answer 200 with its body
#[tokio::test]
async fn key_with_c1_control_is_an_ordinary_key() {
    let t = case("key_with_c1_control_is_an_ordinary_key").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}/%C2%AE%C2%8A-");
    let request = |method: Method| t.raw().request(method, &path).send();
    let missing_get = request(Method::GET).await;
    let missing_head = request(Method::HEAD).await;
    let put = t.raw().request(Method::PUT, &path).body("x").send().await;
    let get = request(Method::GET).await;
    let head = request(Method::HEAD).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(missing_get.status, StatusCode::NOT_FOUND);
    assert_eq!(missing_get.error_code().as_deref(), Some("NoSuchKey"));
    assert_eq!(missing_head.status, StatusCode::NOT_FOUND);
    assert_eq!(put.status, StatusCode::OK, "{:?}", put.error_code());
    assert_eq!(get.status, StatusCode::OK);
    assert_eq!(&get.body[..], b"x");
    assert_eq!(head.status, StatusCode::OK);
}

#[tokio::test]
async fn delete_missing_key_is_204() {
    let t = case("delete_missing_key_is_204").await;
    let bucket = t.fresh_bucket().await;
    let resp = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}/never-existed"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    assert!(resp.body.is_empty());
}

#[tokio::test]
async fn get_from_missing_bucket() {
    let t = case("get_from_missing_bucket").await;
    let err = t
        .client
        .get_object()
        .bucket(conformance::random_bucket_name())
        .key("k")
        .send()
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some("NoSuchBucket"), "{err:?}");
    assert_eq!(status(&err), Some(404));
}

#[tokio::test]
async fn head_missing_key_has_no_body() {
    let t = case("head_missing_key_has_no_body").await;
    let bucket = t.fresh_bucket().await;
    let resp = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/missing"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
    assert!(resp.body.is_empty());
}

#[tokio::test]
async fn content_md5_is_checked() {
    let t = case("content_md5_is_checked").await;
    let bucket = t.fresh_bucket().await;
    let put_with = |key: &str, md5: &str| {
        t.raw()
            .request(Method::PUT, &format!("/{bucket}/{key}"))
            .header("content-md5", md5)
            .body("hello world")
    };
    let correct = put_with("good", "XrY7u+Ae7tCTyyK7j1rNww==").send().await;
    let wrong = put_with("wrong", "1B2M2Y8AsgTpgAmY7PhCfg==").send().await;
    let malformed = put_with("malformed", "not-base64!").send().await;
    let head = |key: &'static str| {
        t.raw()
            .request(Method::HEAD, &format!("/{bucket}/{key}"))
            .send()
    };
    let wrong_head = head("wrong").await;
    let malformed_head = head("malformed").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(correct.status, StatusCode::OK);
    assert_eq!(wrong.status, StatusCode::BAD_REQUEST);
    assert_eq!(wrong.error_code().as_deref(), Some("BadDigest"));
    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    assert_eq!(malformed.error_code().as_deref(), Some("InvalidDigest"));
    assert_eq!(wrong_head.status, StatusCode::NOT_FOUND);
    assert_eq!(malformed_head.status, StatusCode::NOT_FOUND);
}

// source: observed on AWS 2026-11-30 run 3 (400, empty body: PutObject "../x"; third observation)
// Deviation dot-segment-keys-accepted: Mucket stores "../x"; AWS answered 400 with an empty body.
#[tokio::test]
async fn awkward_keys_round_trip() {
    let t = case("awkward_keys_round_trip").await;
    let bucket = t.fresh_bucket().await;
    let long = "x".repeat(1024);
    let mut keys = vec![
        "a",
        "a/b",
        "/lead",
        "sp ace",
        "pl+us",
        "pct%25",
        "ünï/çødé",
        long.as_str(),
    ];
    let dot_segment = if t.is_aws {
        Some(
            t.client
                .put_object()
                .bucket(&bucket)
                .key("../x")
                .body(ByteStream::from_static(b"x"))
                .send()
                .await,
        )
    } else {
        keys.push("../x");
        None
    };
    let mut results = Vec::new();
    for key in keys {
        let body = format!("body of {key}");
        let put = t
            .client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from(body.clone().into_bytes()))
            .send()
            .await;
        let got = match t.client.get_object().bucket(&bucket).key(key).send().await {
            Ok(out) => Ok(out.body.collect().await.unwrap().to_vec()),
            Err(e) => Err(format!("{e:?}")),
        };
        results.push((key, body, put.map_err(|e| format!("{e:?}")), got));
    }
    t.destroy_bucket(&bucket).await;

    for (key, body, put, got) in results {
        assert!(put.is_ok(), "put {key:?}: {put:?}");
        assert_eq!(got, Ok(body.into_bytes()), "get {key:?}");
    }
    if let Some(put) = dot_segment {
        let err = put.unwrap_err();
        assert_eq!(status(&err), Some(400), "{err:?}");
        let raw = err.raw_response().expect("raw response");
        assert_eq!(raw.body().bytes(), Some(&b""[..]), "{err:?}");
    }
}

#[tokio::test]
async fn key_too_long() {
    let t = case("key_too_long").await;
    let bucket = t.fresh_bucket().await;
    let key = "x".repeat(1025);
    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key(&key)
        .body(ByteStream::from_static(b"x"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    let err = put.unwrap_err();
    assert_eq!(err.code(), Some("KeyTooLongError"), "{err:?}");
    assert_eq!(status(&err), Some(400));
}

#[tokio::test]
async fn zero_byte_object() {
    let t = case("zero_byte_object").await;
    let bucket = t.fresh_bucket().await;
    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("empty")
        .body(ByteStream::from_static(b""))
        .send()
        .await;
    let get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/empty"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.unwrap().e_tag(), Some(EMPTY_ETAG));
    assert_eq!(get.status, StatusCode::OK);
    assert_eq!(get.header("etag"), Some(EMPTY_ETAG));
    assert_eq!(get.header("content-length"), Some("0"));
    assert!(get.body.is_empty());
}

#[tokio::test]
async fn truncated_put_leaves_previous_object() {
    let t = case("truncated_put_leaves_previous_object").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"old").await;

    let full = vec![b'n'; 1 << 20];
    let req = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .body(full.clone())
        .into_http();
    let host = req.uri().host().expect("endpoint has a host").to_owned();
    let port = if t.is_aws {
        80
    } else {
        req.uri().port_u16().unwrap_or(80)
    };
    let mut head = format!("PUT {} HTTP/1.1\r\n", req.uri().path());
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

    let body = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;
    assert!(read.is_ok(), "server did not close the connection");
    let response = String::from_utf8_lossy(&response);
    let status_line = response.lines().next().unwrap_or_default();
    if t.is_aws {
        assert!(
            !status_line.starts_with("HTTP/1.1 403") && !status_line.starts_with("HTTP/1.1 200"),
            "{response}"
        );
    } else {
        assert!(status_line.starts_with("HTTP/1.1 400"), "{response}");
        assert!(
            response.contains("<Code>IncompleteBody</Code>"),
            "{response}"
        );
    }
    assert_eq!(&body[..], b"old");
}

#[tokio::test]
async fn sse_s3_is_reported() {
    let t = case("sse_s3_is_reported").await;
    let bucket = t.fresh_bucket().await;
    let plain_put = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/plain"))
        .body("x")
        .send()
        .await;
    let sse_put = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/sse"))
        .header("x-amz-server-side-encryption", "AES256")
        .body("y")
        .send()
        .await;
    let mut reads = Vec::new();
    for key in ["plain", "sse"] {
        for method in [Method::GET, Method::HEAD] {
            let resp = t
                .raw()
                .request(method.clone(), &format!("/{bucket}/{key}"))
                .send()
                .await;
            reads.push((format!("{method} {key}"), resp));
        }
    }
    t.destroy_bucket(&bucket).await;

    for (what, resp) in [
        ("PUT plain".to_owned(), plain_put),
        ("PUT sse".to_owned(), sse_put),
    ]
    .into_iter()
    .chain(reads)
    {
        assert_eq!(resp.status, StatusCode::OK, "{what}");
        assert_eq!(
            resp.header("x-amz-server-side-encryption"),
            Some("AES256"),
            "{what}"
        );
    }
}

#[tokio::test]
async fn unsupported_headers_are_501() {
    let t = case("unsupported_headers_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for (name, value) in [
        ("x-amz-server-side-encryption", "aws:kms"),
        ("x-amz-server-side-encryption", "aws:kms:dsse"),
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-object-lock-mode", "GOVERNANCE"),
    ] {
        let put = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/k"))
            .header(name, value)
            .body("x")
            .send()
            .await;
        let head = t
            .raw()
            .request(Method::HEAD, &format!("/{bucket}/k"))
            .send()
            .await;
        results.push((name, put, head));
    }
    t.destroy_bucket(&bucket).await;

    for (name, put, head) in results {
        assert_eq!(put.status, StatusCode::NOT_IMPLEMENTED, "{name}");
        assert_eq!(
            put.error_code().as_deref(),
            Some("NotImplemented"),
            "{name}"
        );
        assert_eq!(head.status, StatusCode::NOT_FOUND, "{name}");
    }
}

#[tokio::test]
async fn streaming_chunked_upload() {
    let t = case("streaming_chunked_upload").await;
    let bucket = t.fresh_bucket().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("six-mib");
    let data: Vec<u8> = (0..6 * 1024 * 1024u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    std::fs::write(&path, &data).unwrap();

    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("big")
        .body(ByteStream::from_path(&path).await.unwrap())
        .send()
        .await;
    let got = match &put {
        Ok(_) => Some(get_body(&t, &bucket, "big").await),
        Err(_) => None,
    };
    t.destroy_bucket(&bucket).await;

    put.unwrap();
    let got = got.unwrap();
    assert_eq!(got.len(), data.len());
    assert!(got == data, "downloaded bytes differ from upload");
}

#[tokio::test]
async fn presigned_get_and_put() {
    let t = case("presigned_get_and_put").await;
    let bucket = t.fresh_bucket().await;
    let http = reqwest::Client::new();

    let put_url = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("p")
        .presigned(PresigningConfig::expires_in(Duration::from_secs(300)).unwrap())
        .await
        .unwrap();
    let mut put = http.put(put_url.uri()).body("presigned body");
    for (name, value) in put_url.headers() {
        put = put.header(name, value);
    }
    let put = put.send().await.unwrap();
    let put_status = put.status();
    let put_body = put.text().await.unwrap();

    let get_url = t
        .client
        .get_object()
        .bucket(&bucket)
        .key("p")
        .presigned(PresigningConfig::expires_in(Duration::from_secs(300)).unwrap())
        .await
        .unwrap();
    let get = http.get(get_url.uri()).send().await.unwrap();
    let get_status = get.status();
    let get_body = get.bytes().await.unwrap();

    let short_url = t
        .client
        .get_object()
        .bucket(&bucket)
        .key("p")
        .presigned(PresigningConfig::expires_in(Duration::from_secs(1)).unwrap())
        .await
        .unwrap();
    let short_uri = short_url.uri().to_owned();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let expired = http.get(&short_uri).send().await.unwrap();
    let expired = RawResponse {
        status: expired.status(),
        headers: expired.headers().clone(),
        body: expired.bytes().await.unwrap(),
    };

    t.destroy_bucket(&bucket).await;

    assert_eq!(put_status, StatusCode::OK, "{put_body}");
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(&get_body[..], b"presigned body");
    let expires_param = short_uri
        .split(['?', '&'])
        .find(|p| p.starts_with("X-Amz-Expires="));
    assert_eq!(expires_param, Some("X-Amz-Expires=1"));
    assert_eq!(expired.status, StatusCode::FORBIDDEN);
    assert_eq!(expired.error_code().as_deref(), Some("AccessDenied"));
}

#[tokio::test]
async fn repeated_meta_header_current_behavior() {
    let t = case("repeated_meta_header_current_behavior").await;
    let bucket = t.fresh_bucket().await;
    let put = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .header("x-amz-meta-m", "a")
        .header("x-amz-meta-m", "b")
        .body("x")
        .send()
        .await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    if t.is_aws {
        eprintln!(
            "AWS-PROBE: PutObject with x-amz-meta-m: a and x-amz-meta-m: b: {}; HEAD {} x-amz-meta-m {:?}",
            put.probe(),
            head.status.as_u16(),
            head.headers
                .get_all("x-amz-meta-m")
                .iter()
                .collect::<Vec<_>>()
        );
        return;
    }
    assert_eq!(put.status, StatusCode::BAD_REQUEST);
    assert_eq!(put.error_code().as_deref(), Some("InvalidRequest"));
    assert_eq!(head.status, StatusCode::NOT_FOUND);
}
