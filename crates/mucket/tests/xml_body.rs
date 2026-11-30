mod common;

use std::net::SocketAddr;
use std::time::{Duration, SystemTime};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
    UriPathNormalizationMode, sign,
};
use aws_sigv4::sign::v4;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::HeaderMap;
use mucket_s3::digest_body;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;

use common::Response;

const ACCESS_KEY: &str = "xmlkey";
const SECRET_KEY: &str = "xmlsecret";
const BUCKET: &str = "mucket-xml";
const XML_LIMIT: usize = 20 * 1024 * 1024;
const TAGGING: &str = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";
const DELETE: &str = "<Delete><Object><Key>k</Key></Object></Delete>";
const WAIT: Duration = Duration::from_secs(5);

async fn start() -> (SocketAddr, TempDir) {
    let data_dir = tempfile::tempdir().unwrap();
    let server = mucket::Server::bind(common::config(data_dir.path(), ACCESS_KEY, SECRET_KEY))
        .await
        .unwrap();
    let addr = common::spawn(server);
    let client = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    (addr, data_dir)
}

/// Header lines (including the signature) for a request; `body: None` signs `UNSIGNED-PAYLOAD`.
fn signed_headers(
    addr: SocketAddr,
    method: &str,
    path_and_query: &str,
    extra: &[(&str, String)],
    body: Option<&[u8]>,
) -> Vec<(String, String)> {
    let mut req = http::Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path_and_query}"))
        .header("host", addr.to_string())
        .body(())
        .unwrap();
    for (name, value) in extra {
        req.headers_mut().insert(
            http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.parse().unwrap(),
        );
    }
    let identity = Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test").into();
    let mut settings = SigningSettings::default();
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region("us-east-1")
        .name("s3")
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .unwrap()
        .into();
    let signable = SignableRequest::new(
        method,
        req.uri().to_string(),
        req.headers()
            .iter()
            .map(|(k, v)| (k.as_str(), v.to_str().unwrap())),
        body.map_or(SignableBody::UnsignedPayload, SignableBody::Bytes),
    )
    .unwrap();
    let (instructions, _) = sign(signable, &params).unwrap().into_parts();
    instructions.apply_to_request_http1x(&mut req);
    req.headers()
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap().to_owned()))
        .collect()
}

fn head(
    method: &str,
    path_and_query: &str,
    headers: &[(String, String)],
    framing: &str,
) -> Vec<u8> {
    let mut head = format!("{method} {path_and_query} HTTP/1.1\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(framing);
    head.push_str("\r\n\r\n");
    head.into_bytes()
}

async fn send_signed(
    addr: SocketAddr,
    method: &str,
    path_and_query: &str,
    extra: &[(&str, String)],
    body: &str,
) -> Response {
    let headers = signed_headers(addr, method, path_and_query, extra, Some(body.as_bytes()));
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut bytes = head(
        method,
        path_and_query,
        &headers,
        &format!("content-length: {}", body.len()),
    );
    bytes.extend_from_slice(body.as_bytes());
    stream.write_all(&bytes).await.unwrap();
    common::read_response(&mut stream, WAIT).await
}

fn code(resp: &Response) -> String {
    let body = String::from_utf8_lossy(&resp.body);
    body.split_once("<Code>")
        .and_then(|(_, rest)| rest.split_once("</Code>"))
        .map(|(code, _)| code.to_owned())
        .unwrap_or_default()
}

fn md5_of(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

fn crc32_of(body: &str) -> String {
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-checksum-crc32", "AAAAAA==".parse().unwrap());
    digest_body(&headers, body.as_bytes()).checksum.unwrap().1
}

#[tokio::test(flavor = "multi_thread")]
async fn unsigned_xml_put_is_rejected_without_reading_the_body() {
    let (addr, _dir) = start().await;
    for (method, query, status, expected) in [
        ("PUT", "tagging", "HTTP/1.1 403 Forbidden", "AccessDenied"),
        (
            "POST",
            "delete",
            "HTTP/1.1 411 Length Required",
            "MissingContentLength",
        ),
    ] {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut bytes = format!(
            "{method} /{BUCKET}?{query} HTTP/1.1\r\nHost: {addr}\r\nTransfer-Encoding: chunked\r\n\r\n"
        )
        .into_bytes();
        bytes.extend_from_slice(b"5\r\nhello\r\n");
        stream.write_all(&bytes).await.unwrap();
        let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
        assert_eq!(resp.status_line, status, "{method}");
        assert_eq!(code(&resp), expected, "{method}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn declared_length_over_the_limit_is_rejected_immediately() {
    let (addr, _dir) = start().await;
    for (method, query) in [
        ("PUT", "tagging"),
        ("POST", "delete"),
        ("PUT", "policy"),
        ("PUT", "publicAccessBlock"),
    ] {
        let path = format!("/{BUCKET}?{query}");
        let headers = signed_headers(addr, method, &path, &[], None);
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let framing = format!("content-length: {}", XML_LIMIT + 1);
        stream
            .write_all(&head(method, &path, &headers, &framing))
            .await
            .unwrap();
        let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
        assert_eq!(resp.status_line, "HTTP/1.1 400 Bad Request", "{method}");
        assert_eq!(code(&resp), "MaxMessageLengthExceeded", "{method}");
        assert_eq!(resp.header("connection"), Some("close"), "{method}");
    }
}

/// `x-amz-decoded-content-length` describes only aws-chunked bodies; on an ordinary body it must not
/// stand in for `Content-Length` when the per-operation cap is checked.
#[tokio::test(flavor = "multi_thread")]
async fn decoded_length_header_does_not_lift_the_cap() {
    let (addr, _dir) = start().await;
    for decoded in ["1", "999999999x"] {
        let path = format!("/{BUCKET}?tagging");
        let extra = [("x-amz-decoded-content-length", decoded.to_owned())];
        let headers = signed_headers(addr, "PUT", &path, &extra, None);
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&head("PUT", &path, &headers, "content-length: 140000"))
            .await
            .unwrap();
        let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
        assert_eq!(resp.status_line, "HTTP/1.1 400 Bad Request", "{decoded}");
        assert_eq!(code(&resp), "MaxMessageLengthExceeded", "{decoded}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn object_put_with_bucket_level_query_is_not_capped() {
    let (addr, _dir) = start().await;
    for query in [
        "delete",
        "versioning",
        "policy",
        "publicAccessBlock",
        "cors",
        "website",
    ] {
        let path = format!("/{BUCKET}/k?{query}");
        let headers = signed_headers(addr, "PUT", &path, &[], None);
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let framing = format!("content-length: {}", XML_LIMIT + 1);
        stream
            .write_all(&head("PUT", &path, &headers, &framing))
            .await
            .unwrap();
        stream.write_all(&vec![b'x'; XML_LIMIT + 1]).await.unwrap();
        let resp = common::read_response(&mut stream, WAIT).await;
        assert_ne!(
            code(&resp),
            "MaxMessageLengthExceeded",
            "{query}: {}",
            resp.status_line
        );
        assert_eq!(resp.status_line, "HTTP/1.1 200 OK", "{query}");
    }
}

/// With SigV4 header auth and an `UNSIGNED-PAYLOAD` or hex payload hash, s3s answers 411 for an
/// XML body without `Content-Length` before reading any of it. Presigned, SigV2 and aws-chunked
/// requests are read after auth up to the 20 MiB cap and then answered 411.
#[tokio::test(flavor = "multi_thread")]
async fn signed_chunked_xml_body_is_refused_without_reading_it() {
    let (addr, _dir) = start().await;
    let path = format!("/{BUCKET}?tagging");
    let headers = signed_headers(addr, "PUT", &path, &[], None);
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut bytes = head("PUT", &path, &headers, "transfer-encoding: chunked");
    bytes.extend_from_slice(b"5\r\nhello\r\n");
    stream.write_all(&bytes).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 411 Length Required");
    assert_eq!(code(&resp), "MissingContentLength");
}

struct Op {
    method: &'static str,
    path: String,
    body: &'static str,
    ok_status: &'static str,
}

fn ops() -> Vec<Op> {
    vec![
        Op {
            method: "PUT",
            path: format!("/{BUCKET}?tagging"),
            body: TAGGING,
            ok_status: "HTTP/1.1 204 No Content",
        },
        Op {
            method: "POST",
            path: format!("/{BUCKET}?delete"),
            body: DELETE,
            ok_status: "HTTP/1.1 200 OK",
        },
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn xml_body_digest_is_checked() {
    let (addr, _dir) = start().await;
    for op in ops() {
        let md5 = |s: &str| ("content-md5", s.to_owned());
        let missing = send_signed(addr, op.method, &op.path, &[], op.body).await;
        let wrong_md5 = send_signed(
            addr,
            op.method,
            &op.path,
            &[md5(&BASE64.encode([0u8; 16]))],
            op.body,
        )
        .await;
        let wrong_crc = send_signed(
            addr,
            op.method,
            &op.path,
            &[("x-amz-checksum-crc32", "AAAAAA==".to_owned())],
            op.body,
        )
        .await;
        let good_md5 =
            send_signed(addr, op.method, &op.path, &[md5(&md5_of(op.body))], op.body).await;
        let good_crc = send_signed(
            addr,
            op.method,
            &op.path,
            &[("x-amz-checksum-crc32", crc32_of(op.body))],
            op.body,
        )
        .await;

        let what = format!("{} {}", op.method, op.path);
        assert_eq!(missing.status_line, "HTTP/1.1 400 Bad Request", "{what}");
        assert_eq!(code(&missing), "InvalidRequest", "{what}");
        assert_eq!(code(&wrong_md5), "BadDigest", "{what}");
        assert_eq!(code(&wrong_crc), "BadDigest", "{what}");
        assert_eq!(good_md5.status_line, op.ok_status, "{what}");
        assert_eq!(good_crc.status_line, op.ok_status, "{what}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn percent_encoded_query_key_still_gets_its_digest_checked() {
    let (addr, _dir) = start().await;
    let path = format!("/{BUCKET}?%74agging");
    let good = send_signed(
        addr,
        "PUT",
        &path,
        &[("content-md5", md5_of(TAGGING))],
        TAGGING,
    )
    .await;
    let wrong = send_signed(
        addr,
        "PUT",
        &path,
        &[("content-md5", BASE64.encode([0u8; 16]))],
        TAGGING,
    )
    .await;
    assert_eq!(good.status_line, "HTTP/1.1 204 No Content");
    assert_eq!(wrong.status_line, "HTTP/1.1 400 Bad Request");
    assert_eq!(code(&wrong), "BadDigest");
}
