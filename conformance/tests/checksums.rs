use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumMode};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawRequest, RawResponse, Target, case, get_body, put};
use http::{Method, StatusCode};
use sha2::{Digest as _, Sha512};
use xxhash_rust::xxh3::{xxh3_64, xxh3_128};
use xxhash_rust::xxh64::xxh64;

const BODY: &[u8] = b"hello world";
const CRC32: &str = "DUoRhQ==";
const CRC32C: &str = "yZRlqg==";
const SHA1: &str = "Kq5sNclPz7QV2+lfQIuc6R7oRu0=";
const SHA256: &str = "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=";
const UNSIGNED_TRAILER: &str = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

fn sdk_crc64nvme(data: &[u8]) -> String {
    let mut hasher = aws_smithy_checksums::ChecksumAlgorithm::Crc64Nvme.into_impl();
    hasher.update(data);
    hasher.header_value().to_str().unwrap().to_owned()
}

fn checksum_headers(resp: &RawResponse) -> Vec<String> {
    resp.headers
        .keys()
        .map(|k| k.as_str().to_owned())
        .filter(|k| k.starts_with("x-amz-checksum-"))
        .collect()
}

async fn head_status(t: &Target, bucket: &str, key: &str) -> StatusCode {
    t.raw()
        .request(Method::HEAD, &format!("/{bucket}/{key}"))
        .send()
        .await
        .status
}

fn raw_put(t: &Target, bucket: &str, key: &str) -> RawRequest {
    t.raw()
        .request(Method::PUT, &format!("/{bucket}/{key}"))
        .body(BODY)
}

/// An unsigned aws-chunked PUT of `BODY` whose trailer block is `trailer` (may be empty).
fn chunked_put(t: &Target, bucket: &str, key: &str, declared: &str, trailer: &str) -> RawRequest {
    let hello = std::str::from_utf8(BODY).unwrap();
    let body = format!("{:x}\r\n{hello}\r\n0\r\n{trailer}\r\n", BODY.len());
    t.raw()
        .request(Method::PUT, &format!("/{bucket}/{key}"))
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", &BODY.len().to_string())
        .header("x-amz-trailer", declared)
        .payload_hash(UNSIGNED_TRAILER)
        .body(body)
}

#[tokio::test]
async fn sdk_default_checksum_round_trips() {
    let t = case("sdk_default_checksum_round_trips").await;
    let bucket = t.fresh_bucket().await;
    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(BODY))
        .send()
        .await;
    let get = t
        .client
        .get_object()
        .bucket(&bucket)
        .key("k")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await;
    let head = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await;
    let plain_get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k"))
        .send()
        .await;
    let plain_head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    let ranged_get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k"))
        .header("x-amz-checksum-mode", "ENABLED")
        .header("range", "bytes=0-4")
        .send()
        .await;
    let ranged_head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .header("x-amz-checksum-mode", "ENABLED")
        .header("range", "bytes=0-4")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let put = put.unwrap();
    assert_eq!(put.checksum_crc32(), Some(CRC32));
    assert_eq!(put.checksum_type().map(|c| c.as_str()), Some("FULL_OBJECT"));
    let get = get.unwrap();
    assert_eq!(get.checksum_crc32(), Some(CRC32));
    assert_eq!(get.checksum_type().map(|c| c.as_str()), Some("FULL_OBJECT"));
    assert_eq!(get.body.collect().await.unwrap().to_vec(), BODY);
    let head = head.unwrap();
    assert_eq!(head.checksum_crc32(), Some(CRC32));
    assert_eq!(
        head.checksum_type().map(|c| c.as_str()),
        Some("FULL_OBJECT")
    );
    for resp in [&plain_get, &plain_head, &ranged_get, &ranged_head] {
        assert!(resp.status.is_success(), "{}", resp.status);
        assert_eq!(checksum_headers(resp), Vec::<String>::new());
    }
    assert_eq!(&ranged_get.body[..], b"hello");
}

#[tokio::test]
async fn each_algorithm() {
    let t = case("each_algorithm").await;
    let bucket = t.fresh_bucket().await;
    let crc64nvme = sdk_crc64nvme(BODY);
    let algorithms = [
        ("crc32c", ChecksumAlgorithm::Crc32C, CRC32C.to_owned()),
        ("sha1", ChecksumAlgorithm::Sha1, SHA1.to_owned()),
        ("sha256", ChecksumAlgorithm::Sha256, SHA256.to_owned()),
        ("crc64nvme", ChecksumAlgorithm::Crc64Nvme, crc64nvme),
    ];
    let mut results = Vec::new();
    for (key, algo, expected) in algorithms {
        let put = t
            .client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .checksum_algorithm(algo)
            .body(ByteStream::from_static(BODY))
            .send()
            .await;
        let head = t
            .client
            .head_object()
            .bucket(&bucket)
            .key(key)
            .checksum_mode(ChecksumMode::Enabled)
            .send()
            .await;
        results.push((key, expected, put, head));
    }
    t.destroy_bucket(&bucket).await;

    for (key, expected, put, head) in results {
        let put = put.unwrap_or_else(|e| panic!("put {key}: {e:?}"));
        let head = head.unwrap_or_else(|e| panic!("head {key}: {e:?}"));
        let (put_value, head_value) = match key {
            "crc32c" => (put.checksum_crc32_c(), head.checksum_crc32_c()),
            "sha1" => (put.checksum_sha1(), head.checksum_sha1()),
            "sha256" => (put.checksum_sha256(), head.checksum_sha256()),
            "crc64nvme" => (put.checksum_crc64_nvme(), head.checksum_crc64_nvme()),
            _ => unreachable!(),
        };
        assert_eq!(put_value, Some(expected.as_str()), "put {key}");
        assert_eq!(head_value, Some(expected.as_str()), "head {key}");
        assert_eq!(put.checksum_crc32(), None, "put {key}");
        assert_eq!(head.checksum_crc32(), None, "head {key}");
    }
}

#[tokio::test]
async fn default_checksum_is_crc64nvme() {
    let t = case("default_checksum_is_crc64nvme").await;
    let bucket = t.fresh_bucket().await;
    let put = raw_put(&t, &bucket, "k").send().await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .header("x-amz-checksum-mode", "ENABLED")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let expected = sdk_crc64nvme(BODY);
    assert_eq!(put.status, StatusCode::OK);
    assert_eq!(
        put.header("x-amz-checksum-crc64nvme"),
        Some(expected.as_str())
    );
    assert_eq!(put.header("x-amz-checksum-type"), Some("FULL_OBJECT"));
    assert_eq!(
        checksum_headers(&put),
        ["x-amz-checksum-crc64nvme", "x-amz-checksum-type"]
    );
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(
        head.header("x-amz-checksum-crc64nvme"),
        Some(expected.as_str())
    );
    assert_eq!(head.header("x-amz-checksum-type"), Some("FULL_OBJECT"));
}

#[tokio::test]
async fn header_checksum_mismatch() {
    let t = case("header_checksum_mismatch").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "existing", b"old").await;
    let good = raw_put(&t, &bucket, "good")
        .header("x-amz-checksum-crc32", CRC32)
        .send()
        .await;
    let fresh = raw_put(&t, &bucket, "fresh")
        .header("x-amz-checksum-crc32", "AAAAAA==")
        .send()
        .await;
    let over = raw_put(&t, &bucket, "existing")
        .header("x-amz-checksum-crc32", "AAAAAA==")
        .send()
        .await;
    let fresh_get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/fresh"))
        .send()
        .await;
    let existing = get_body(&t, &bucket, "existing").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(good.status, StatusCode::OK);
    assert_eq!(good.header("x-amz-checksum-crc32"), Some(CRC32));
    for resp in [&fresh, &over] {
        assert_eq!(resp.status, StatusCode::BAD_REQUEST);
        assert_eq!(resp.error_code().as_deref(), Some("BadDigest"));
    }
    assert_eq!(fresh_get.status, StatusCode::NOT_FOUND);
    assert_eq!(existing, b"old");
}

#[tokio::test]
async fn trailer_checksum_mismatch() {
    let t = case("trailer_checksum_mismatch").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "existing", b"old").await;
    let declared = "x-amz-checksum-crc32";
    let good = chunked_put(
        &t,
        &bucket,
        "good",
        declared,
        &format!("x-amz-checksum-crc32:{CRC32}\r\n"),
    )
    .send()
    .await;
    let wrong = "x-amz-checksum-crc32:AAAAAA==\r\n";
    let fresh = chunked_put(&t, &bucket, "fresh", declared, wrong)
        .send()
        .await;
    let over = chunked_put(&t, &bucket, "existing", declared, wrong)
        .send()
        .await;
    let fresh_get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/fresh"))
        .send()
        .await;
    let good_body = get_body(&t, &bucket, "good").await;
    let existing = get_body(&t, &bucket, "existing").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(good.status, StatusCode::OK);
    assert_eq!(good.header("x-amz-checksum-crc32"), Some(CRC32));
    assert_eq!(good_body, BODY);
    for resp in [&fresh, &over] {
        assert_eq!(resp.status, StatusCode::BAD_REQUEST);
        assert_eq!(resp.error_code().as_deref(), Some("BadDigest"));
    }
    assert_eq!(fresh_get.status, StatusCode::NOT_FOUND);
    assert_eq!(existing, b"old");
}

#[tokio::test]
async fn two_checksum_headers_are_rejected() {
    let t = case("two_checksum_headers_are_rejected").await;
    let bucket = t.fresh_bucket().await;
    let put = raw_put(&t, &bucket, "k")
        .header("x-amz-checksum-crc32", CRC32)
        .header("x-amz-checksum-sha256", SHA256)
        .send()
        .await;
    let head = head_status(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::BAD_REQUEST);
    assert_eq!(put.error_code().as_deref(), Some("InvalidRequest"));
    assert_eq!(head, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn algorithm_header_without_value_is_rejected() {
    let t = case("algorithm_header_without_value_is_rejected").await;
    let bucket = t.fresh_bucket().await;
    let put = raw_put(&t, &bucket, "k")
        .header("x-amz-sdk-checksum-algorithm", "CRC32")
        .send()
        .await;
    let head = head_status(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::BAD_REQUEST);
    assert_eq!(put.error_code().as_deref(), Some("InvalidRequest"));
    assert_eq!(head, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn algorithm_header_disagreeing_with_value_is_rejected() {
    let t = case("algorithm_header_disagreeing_with_value_is_rejected").await;
    let bucket = t.fresh_bucket().await;
    let header = raw_put(&t, &bucket, "header")
        .header("x-amz-sdk-checksum-algorithm", "SHA256")
        .header("x-amz-checksum-crc32", CRC32)
        .send()
        .await;
    let trailer = chunked_put(
        &t,
        &bucket,
        "trailer",
        "x-amz-checksum-crc32",
        &format!("x-amz-checksum-crc32:{CRC32}\r\n"),
    )
    .header("x-amz-sdk-checksum-algorithm", "SHA256")
    .send()
    .await;
    let heads = [
        head_status(&t, &bucket, "header").await,
        head_status(&t, &bucket, "trailer").await,
    ];
    t.destroy_bucket(&bucket).await;

    for resp in [&header, &trailer] {
        assert_eq!(resp.status, StatusCode::BAD_REQUEST);
        assert_eq!(resp.error_code().as_deref(), Some("InvalidRequest"));
    }
    assert_eq!(heads, [StatusCode::NOT_FOUND; 2]);
}

#[tokio::test]
async fn malformed_checksum_value_is_rejected() {
    let t = case("malformed_checksum_value_is_rejected").await;
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for (name, value) in [
        ("x-amz-checksum-crc32", "not-base64!"),
        ("x-amz-checksum-crc32", "AAAA"),
        ("x-amz-checksum-sha256", CRC32),
        ("x-amz-checksum-crc64nvme", CRC32),
    ] {
        let put = raw_put(&t, &bucket, "k").header(name, value).send().await;
        results.push((name, value, put));
    }
    let trailer = chunked_put(
        &t,
        &bucket,
        "k",
        "x-amz-checksum-crc32",
        "x-amz-checksum-crc32:AAAA\r\n",
    )
    .send()
    .await;
    results.push(("trailer x-amz-checksum-crc32", "AAAA", trailer));
    let head = head_status(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    for (name, value, put) in results {
        assert_eq!(put.status, StatusCode::BAD_REQUEST, "{name}: {value}");
        assert_eq!(
            put.error_code().as_deref(),
            Some("InvalidRequest"),
            "{name}: {value}"
        );
    }
    assert_eq!(head, StatusCode::NOT_FOUND);
}

// source: observed on AWS 2026-11-30 run 2 (400 MalformedTrailerError: x-amz-trailer declared, no trailer sent)
// unverified: no object is stored
#[tokio::test]
async fn declared_trailer_missing_is_rejected() {
    let t = case("declared_trailer_missing_is_rejected").await;
    let bucket = t.fresh_bucket().await;
    let put = chunked_put(&t, &bucket, "k", "x-amz-checksum-crc32", "")
        .send()
        .await;
    let head = head_status(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::BAD_REQUEST);
    assert_eq!(put.error_code().as_deref(), Some("MalformedTrailerError"));
    assert_eq!(head, StatusCode::NOT_FOUND);
}

// source: observed on AWS 2026-11-30 run 2 (400 MalformedTrailerError: a trailer not declared in x-amz-trailer)
// unverified: no object is stored
#[tokio::test]
async fn undeclared_trailer_is_rejected() {
    let t = case("undeclared_trailer_is_rejected").await;
    let bucket = t.fresh_bucket().await;
    let put = chunked_put(
        &t,
        &bucket,
        "k",
        "x-amz-checksum-crc32",
        &format!("x-amz-checksum-crc32:{CRC32}\r\nx-amz-checksum-sha256:{SHA256}\r\n"),
    )
    .send()
    .await;
    let head = head_status(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::BAD_REQUEST);
    assert_eq!(put.error_code().as_deref(), Some("MalformedTrailerError"));
    assert_eq!(head, StatusCode::NOT_FOUND);
}

/// Request headers, the PutObject answer (as [`RawResponse::probe`] writes it) and the checksum
/// headers HEAD then returns, `None` when nothing was stored.
type ExtraChecksumRow<'a> = (Vec<(&'a str, &'a str)>, &'a str, Option<Vec<String>>);

// source: observed on AWS 2026-12-07 (run 11): PutObject takes x-amz-checksum-sha512 and x-amz-checksum-md5 (with or without a matching x-amz-sdk-checksum-algorithm) and HEAD with x-amz-checksum-mode ENABLED returns them as x-amz-checksum-type FULL_OBJECT; a SHA512 value of the wrong length is 400 InvalidRequest "Value for x-amz-checksum-sha512 header is invalid."; a wrong x-amz-checksum-xxhash64 is 400 BadDigest; x-amz-sdk-checksum-algorithm MD5, SHA512, XXHASH64 or XXHASH3 alone is 400 InvalidRequest; x-amz-checksum-algorithm (a CreateMultipartUpload header) is ignored and CRC64NVME stored
// source: observed on AWS 2026-12-07 (run 12): PutObject with the correct x-amz-checksum-xxhash64 (XXH64, seed 0), x-amz-checksum-xxhash3 (XXH3-64) and x-amz-checksum-xxhash128 (XXH3-128), each big-endian and base64, is 200 and HEAD with x-amz-checksum-mode ENABLED returns it with x-amz-checksum-type FULL_OBJECT
// unverified: the extra algorithms named in x-amz-trailer on PutObject (Mucket accepts them)
// unverified: CopyObject, GetObjectAttributes and listings keep and report a stored object's extra checksum algorithm (MD5, SHA512, XXHASH64, XXHASH3, XXHASH128), unobserved on AWS
#[tokio::test]
async fn extra_checksum_algorithms_on_put_object() {
    let t = case("extra_checksum_algorithms_on_put_object").await;
    let bucket = t.fresh_bucket().await;
    let sha512 = BASE64.encode(Sha512::digest(BODY));
    let md5 = "XrY7u+Ae7tCTyyK7j1rNww==";
    let xxhash64 = BASE64.encode(xxh64(BODY, 0).to_be_bytes());
    let xxhash3 = BASE64.encode(xxh3_64(BODY).to_be_bytes());
    let xxhash128 = BASE64.encode(xxh3_128(BODY).to_be_bytes());
    let no_value = r#"400 InvalidRequest "x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* or x-amz-trailer headers were found.""#;
    let stored = |name: &'static str, value: &str| {
        let mut headers = vec![
            format!("{name}: {value}"),
            "x-amz-checksum-type: FULL_OBJECT".to_owned(),
        ];
        headers.sort();
        Some(headers)
    };
    let mut rows: Vec<ExtraChecksumRow> = vec![
        (
            vec![("x-amz-checksum-sha512", SHA256)],
            r#"400 InvalidRequest "Value for x-amz-checksum-sha512 header is invalid.""#,
            None,
        ),
        (
            vec![("x-amz-checksum-sha512", &sha512)],
            r#"200 body """#,
            stored("x-amz-checksum-sha512", &sha512),
        ),
        (
            vec![
                ("x-amz-sdk-checksum-algorithm", "SHA512"),
                ("x-amz-checksum-sha512", &sha512),
            ],
            r#"200 body """#,
            stored("x-amz-checksum-sha512", &sha512),
        ),
        (
            vec![("x-amz-checksum-md5", md5)],
            r#"200 body """#,
            stored("x-amz-checksum-md5", md5),
        ),
        (
            vec![
                ("x-amz-sdk-checksum-algorithm", "MD5"),
                ("x-amz-checksum-md5", md5),
            ],
            r#"200 body """#,
            stored("x-amz-checksum-md5", md5),
        ),
        (
            vec![("x-amz-checksum-xxhash64", &xxhash64)],
            r#"200 body """#,
            stored("x-amz-checksum-xxhash64", &xxhash64),
        ),
        (
            vec![("x-amz-checksum-xxhash3", &xxhash3)],
            r#"200 body """#,
            stored("x-amz-checksum-xxhash3", &xxhash3),
        ),
        (
            vec![("x-amz-checksum-xxhash128", &xxhash128)],
            r#"200 body """#,
            stored("x-amz-checksum-xxhash128", &xxhash128),
        ),
        (
            vec![("x-amz-checksum-xxhash64", "AAAAAAAAAAA=")],
            r#"400 BadDigest "The XXHASH64 you specified did not match the calculated checksum.""#,
            None,
        ),
        (
            vec![("x-amz-sdk-checksum-algorithm", "XXHASH3")],
            no_value,
            None,
        ),
    ];
    for algorithm in ["MD5", "SHA512", "XXHASH64"] {
        rows.push((
            vec![("x-amz-sdk-checksum-algorithm", algorithm)],
            no_value,
            None,
        ));
        rows.push((
            vec![("x-amz-checksum-algorithm", algorithm)],
            r#"200 body """#,
            stored("x-amz-checksum-crc64nvme", "jSnVw/bqjr4="),
        ));
    }
    let mut results = Vec::new();
    for (i, (headers, _, _)) in rows.iter().enumerate() {
        let key = format!("k{i}");
        let mut req = raw_put(&t, &bucket, &key);
        for (name, value) in headers {
            req = req.header(name, value);
        }
        let put = req.send().await;
        let head = t
            .raw()
            .request(Method::HEAD, &format!("/{bucket}/{key}"))
            .header("x-amz-checksum-mode", "ENABLED")
            .send()
            .await;
        results.push((put, head));
    }
    t.destroy_bucket(&bucket).await;

    let stored_checksums = |head: &RawResponse| {
        let mut got: Vec<String> = checksum_headers(head)
            .into_iter()
            .map(|name| format!("{name}: {}", head.header(&name).unwrap_or_default()))
            .collect();
        got.sort();
        got
    };
    if t.is_aws {
        for ((headers, _, _), (put, head)) in rows.iter().zip(&results) {
            eprintln!(
                "AWS-PROBE: PutObject with {headers:?}: {}; HEAD (x-amz-checksum-mode ENABLED) {} {:?}",
                put.probe(),
                head.status.as_u16(),
                stored_checksums(head)
            );
        }
    }
    for ((headers, put_answer, checksums), (put, head)) in rows.iter().zip(results) {
        assert_eq!(put.probe(), *put_answer, "{headers:?}");
        let Some(checksums) = checksums else {
            assert_eq!(head.status, StatusCode::NOT_FOUND, "{headers:?}");
            continue;
        };
        assert_eq!(head.status, StatusCode::OK, "{headers:?}");
        assert_eq!(&stored_checksums(&head), checksums, "{headers:?}");
    }
}
