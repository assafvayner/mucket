mod common;

use std::net::SocketAddr;
use std::time::{Duration, SystemTime};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    PayloadChecksumKind, SignableBody, SignableRequest, SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use mucket::Server;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const ACCESS_KEY: &str = "hardeningkey";
const SECRET_KEY: &str = "hardeningsecret";

async fn start() -> (SocketAddr, TempDir) {
    start_with(|_| {}).await
}

async fn start_with(tune: impl FnOnce(&mut Server)) -> (SocketAddr, TempDir) {
    let data_dir = tempfile::tempdir().unwrap();
    let mut server = Server::bind(common::config(data_dir.path(), ACCESS_KEY, SECRET_KEY))
        .await
        .unwrap();
    tune(&mut server);
    (common::spawn(server), data_dir)
}

async fn health_request(stream: &mut TcpStream) {
    stream
        .write_all(b"GET /-/health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
}

/// Fails unless the server closes `stream` within `within`, discarding anything it sends first.
async fn assert_closed_by_server(mut stream: TcpStream, within: Duration) {
    let mut sink = Vec::new();
    let _read_result = tokio::time::timeout(within, stream.read_to_end(&mut sink))
        .await
        .expect("server kept the connection open");
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_connection_is_closed_after_header_timeout() {
    let (addr, _data_dir) =
        start_with(|s| s.set_header_read_timeout(Duration::from_millis(200))).await;
    let stream = TcpStream::connect(addr).await.unwrap();
    assert_closed_by_server(stream, Duration::from_secs(3)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partial_request_line_is_closed_after_header_timeout() {
    let (addr, _data_dir) =
        start_with(|s| s.set_header_read_timeout(Duration::from_millis(200))).await;
    for prefix in [&b"GET /-/hea"[..], b"PRI * HT"] {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(prefix).await.unwrap();
        assert_closed_by_server(stream, Duration::from_secs(3)).await;
    }

    let mut kept_alive = TcpStream::connect(addr).await.unwrap();
    health_request(&mut kept_alive).await;
    let resp = common::read_response(&mut kept_alive, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
    kept_alive.write_all(b"GET /-/hea").await.unwrap();
    assert_closed_by_server(kept_alive, Duration::from_secs(3)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn h2c_prior_knowledge_is_refused() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut response))
        .await
        .expect("server kept the h2c connection open");
    if read.is_ok() && !response.is_empty() {
        let text = String::from_utf8_lossy(&response);
        assert!(text.starts_with("HTTP/1.1 4"), "{text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_keep_alive_connection_is_closed_after_header_timeout() {
    let (addr, _data_dir) =
        start_with(|s| s.set_header_read_timeout(Duration::from_millis(200))).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    health_request(&mut stream).await;
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
    assert_closed_by_server(stream, Duration::from_secs(3)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_beyond_the_cap_wait_for_a_free_slot() {
    let (addr, _data_dir) = start_with(|s| s.set_max_connections(2)).await;
    let mut held = Vec::new();
    for _ in 0..2 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        health_request(&mut stream).await;
        let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
        assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
        held.push(stream);
    }

    let mut third = TcpStream::connect(addr).await.unwrap();
    health_request(&mut third).await;
    let mut buf = [0u8; 64];
    let early = tokio::time::timeout(Duration::from_millis(500), third.read(&mut buf)).await;
    assert!(
        early.is_err(),
        "third connection served while two were open"
    );

    drop(held.pop());
    let resp = common::read_response(&mut third, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
}

#[tokio::test(flavor = "multi_thread")]
async fn head_health_is_ok_without_a_body() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"HEAD /-/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut raw))
        .await
        .expect("no response in time")
        .unwrap();
    let raw = String::from_utf8(raw).unwrap();
    assert!(raw.starts_with("HTTP/1.1 200 OK\r\n"), "{raw}");
    assert!(raw.ends_with("\r\n\r\n"), "HEAD response has a body: {raw}");
}

/// Sends only the head of a chunked POST with the given raw `Content-Type`
/// header lines and asserts an immediate 501 S3 error: the server must answer
/// without waiting for any of the body.
async fn assert_post_rejected_unread(content_types: &[&[u8]]) {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut head = format!("POST /nosuchbucketxyz HTTP/1.1\r\nHost: {addr}\r\n").into_bytes();
    for value in content_types {
        head.extend_from_slice(b"Content-Type: ");
        head.extend_from_slice(value);
        head.extend_from_slice(b"\r\n");
    }
    head.extend_from_slice(b"Transfer-Encoding: chunked\r\n\r\n");
    stream.write_all(&head).await.unwrap();

    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 501 Not Implemented");
    let request_id = resp.header("x-amz-request-id").expect("request id");
    assert!(resp.header("x-amz-id-2").is_some());
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains("<Code>NotImplemented</Code>"), "{body}");
    assert!(
        body.contains(&format!("<RequestId>{request_id}</RequestId>")),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_is_rejected_without_reading_the_body() {
    assert_post_rejected_unread(&[b"multipart/form-data; boundary=b0und4ry"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_mixed_case_is_rejected() {
    assert_post_rejected_unread(&[b"Multipart/Form-Data; boundary=b0und4ry"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_with_space_before_semicolon_is_rejected() {
    assert_post_rejected_unread(&[b"multipart/form-data ; boundary=b0und4ry"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_with_extra_parameters_is_rejected() {
    assert_post_rejected_unread(&[b"multipart/form-data; charset=utf-8; boundary=b0und4ry; x=y"])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_with_non_ascii_parameter_is_rejected() {
    assert_post_rejected_unread(&["multipart/form-data; boundary=b; x=\"é\"".as_bytes()]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_with_subtype_suffix_is_rejected() {
    assert_post_rejected_unread(&[b"multipart/form-data+x; boundary=b"]).await;
    assert_post_rejected_unread(&[b"multipart/form-data+"]).await;
}

/// The gate rejects any POST mentioning `multipart`, not only form uploads; no
/// implemented S3 operation sends such a body, so the over-rejection is intended.
#[tokio::test(flavor = "multi_thread")]
async fn any_multipart_post_is_rejected() {
    assert_post_rejected_unread(&[b"Multipart/Mixed; boundary=b"]).await;
    assert_post_rejected_unread(&[b"application/x-multipart-thing"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_in_a_repeated_content_type_is_rejected() {
    assert_post_rejected_unread(&[
        b"application/xml",
        b"multipart/form-data; boundary=b0und4ry",
    ])
    .await;
}

fn health_request_with_headers(total: usize) -> Vec<u8> {
    let mut req = String::from("GET /-/health HTTP/1.1\r\nHost: localhost\r\n");
    let value = "a".repeat(4096);
    for i in 0..total.div_ceil(value.len()) {
        req.push_str(&format!("x-pad-{i}: {value}\r\n"));
    }
    req.push_str("\r\n");
    req.into_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn large_request_head_is_served() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&health_request_with_headers(32 * 1024))
        .await
        .unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
}

#[tokio::test(flavor = "multi_thread")]
async fn request_head_over_64_kib_is_rejected() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&health_request_with_headers(80 * 1024))
        .await
        .unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_eq!(
        resp.status_line,
        "HTTP/1.1 431 Request Header Fields Too Large"
    );
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
}

fn query_head(service: &str, framing: &str) -> Vec<u8> {
    format!(
        "POST / HTTP/1.1\r\nHost: localhost\r\n\
         Authorization: AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/20261127/us-east-1/{service}/aws4_request, SignedHeaders=host;x-amz-date, Signature=00\r\n\
         X-Amz-Date: 20261127T120000Z\r\n\
         Content-Type: application/x-www-form-urlencoded; charset=utf-8\r\n\
         {framing}\r\n\r\n"
    )
    .into_bytes()
}

async fn assert_query_error(stream: &mut TcpStream, status_line: &str, code: &str) {
    let resp = common::read_response(stream, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, status_line);
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains("<ErrorResponse"), "{body}");
    assert!(body.contains(&format!("<Code>{code}</Code>")), "{body}");
    let request_id = resp.header("x-amz-request-id").expect("request id");
    assert_eq!(resp.header("x-amzn-requestid"), Some(request_id));
    assert!(
        body.contains(&format!("<RequestId>{request_id}</RequestId>")),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_iam_body_is_refused() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&query_head("iam", "Content-Length: 50000"))
        .await
        .unwrap();
    assert_query_error(&mut stream, "HTTP/1.1 400 Bad Request", "ValidationError").await;
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_chunked_iam_body_is_refused() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&query_head("sts", "Transfer-Encoding: chunked"))
        .await
        .unwrap();
    let chunk = format!("400\r\n{}\r\n", "a".repeat(1024));
    for _ in 0..41 {
        stream.write_all(chunk.as_bytes()).await.unwrap();
    }
    assert_query_error(&mut stream, "HTTP/1.1 400 Bad Request", "ValidationError").await;
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_iam_body_times_out() {
    let (addr, _data_dir) =
        start_with(|s| s.set_query_body_timeout(Duration::from_millis(200))).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&query_head("iam", "Content-Length: 100"))
        .await
        .unwrap();
    stream.write_all(&[b'a'; 50]).await.unwrap();
    assert_query_error(
        &mut stream,
        "HTTP/1.1 408 Request Timeout",
        "RequestTimeout",
    )
    .await;
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_scoped_form_post_is_not_buffered() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&query_head("s3", "Content-Length: 50000"))
        .await
        .unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains("<Error>"), "{body}");
    assert!(!body.contains("ErrorResponse"), "{body}");
    assert!(resp.header("x-amzn-requestid").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn non_form_query_request_is_refused_before_its_body() {
    let (addr, _data_dir) =
        start_with(|s| s.set_query_body_timeout(Duration::from_millis(200))).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "PUT / HTTP/1.1\r\nHost: localhost\r\n\
         Authorization: AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/20261127/us-east-1/sts/aws4_request, SignedHeaders=host;x-amz-date, Signature=00\r\n\
         X-Amz-Date: 20261127T120000Z\r\n\
         Content-Type: text/plain\r\n\
         Content-Length: 8000\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(b"partial").await.unwrap();
    assert_query_error(&mut stream, "HTTP/1.1 400 Bad Request", "ValidationError").await;
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
}

/// The head of an `iam`-scoped request to `/?Action=ListUsers`, signed with the root key as IAM
/// clients sign (no `x-amz-content-sha256`), plus the unsigned `framing` header lines.
fn signed_iam_head(addr: SocketAddr, method: &str, framing: &[&str]) -> Vec<u8> {
    let path = "/?Action=ListUsers&Version=2010-05-08";
    let mut req = http::Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path}"))
        .header("host", addr.to_string())
        .body(())
        .unwrap();
    let identity = Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test").into();
    let mut settings = SigningSettings::default();
    settings.payload_checksum_kind = PayloadChecksumKind::NoHeader;
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region("us-east-1")
        .name("iam")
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
        SignableBody::Bytes(b""),
    )
    .unwrap();
    let (instructions, _) = sign(signable, &params).unwrap().into_parts();
    instructions.apply_to_request_http1x(&mut req);
    let mut head = format!("{method} {path} HTTP/1.1\r\n");
    for (name, value) in req.headers() {
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    for line in framing {
        head.push_str(&format!("{line}\r\n"));
    }
    head.push_str("\r\n");
    head.into_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn iam_get_with_a_body_is_refused_before_it() {
    let (addr, _data_dir) =
        start_with(|s| s.set_query_body_timeout(Duration::from_millis(200))).await;
    for (framing, partial) in [
        ("Transfer-Encoding: chunked", &b"5\r\nhel"[..]),
        ("Content-Length: 5", &b"hel"[..]),
    ] {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&signed_iam_head(addr, "GET", &[framing]))
            .await
            .unwrap();
        stream.write_all(partial).await.unwrap();
        assert_query_error(&mut stream, "HTTP/1.1 400 Bad Request", "ValidationError").await;
        assert_closed_by_server(stream, Duration::from_secs(2)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn iam_get_with_an_empty_body_reaches_the_route() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&signed_iam_head(addr, "GET", &["Content-Length: 0"]))
        .await
        .unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    let body = String::from_utf8_lossy(&resp.body);
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK", "{body}");
    assert!(body.contains("<ListUsersResponse"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn iam_head_is_refused() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&signed_iam_head(addr, "HEAD", &[]))
        .await
        .unwrap();
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut byte))
            .await
            .expect("no response head in time")
            .unwrap();
        assert_eq!(n, 1, "connection closed before a response head");
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
    assert!(head.starts_with("http/1.1 400 bad request\r\n"), "{head}");
    assert!(head.contains("\r\nconnection: close\r\n"), "{head}");
    assert!(head.contains("\r\ncontent-type: text/xml\r\n"), "{head}");
    assert!(head.contains("\r\nx-amzn-requestid: "), "{head}");
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
}

/// A head s3s would verify under an `sts` scope with the current date, so that without the shim
/// s3s would wait for the withheld body before comparing the signature.
fn sts_scoped_head(
    method: &str,
    path: &str,
    content_type: &str,
    separator: &str,
    signed_headers: &str,
) -> Vec<u8> {
    let amz_date = mucket_iam::query::iso8601(SystemTime::now()).replace(['-', ':'], "");
    let date = &amz_date[..8];
    format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n\
         Authorization: AWS4-HMAC-SHA256{separator}Credential={ACCESS_KEY}/{date}/us-east-1/sts/aws4_request, SignedHeaders={signed_headers}, Signature={}\r\n\
         X-Amz-Date: {amz_date}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: 100\r\n\r\n",
        "0".repeat(64)
    )
    .into_bytes()
}

fn tab_scoped_head(method: &str, path: &str, content_type: &str) -> Vec<u8> {
    sts_scoped_head(method, path, content_type, "\t", "host;x-amz-date")
}

#[tokio::test(flavor = "multi_thread")]
async fn tab_separated_sts_scope_is_not_held_open() {
    let (addr, _data_dir) =
        start_with(|s| s.set_query_body_timeout(Duration::from_millis(200))).await;

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&tab_scoped_head("PUT", "/bkt1/k", "text/plain"))
        .await
        .unwrap();
    assert_query_error(&mut stream, "HTTP/1.1 400 Bad Request", "ValidationError").await;
    assert_closed_by_server(stream, Duration::from_secs(2)).await;

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&tab_scoped_head(
            "POST",
            "/",
            "application/x-www-form-urlencoded",
        ))
        .await
        .unwrap();
    assert_query_error(
        &mut stream,
        "HTTP/1.1 408 Request Timeout",
        "RequestTimeout",
    )
    .await;
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn utf8_in_signed_headers_is_not_held_open() {
    let (addr, _data_dir) =
        start_with(|s| s.set_query_body_timeout(Duration::from_millis(200))).await;
    let utf8 = "host;x-amz-dé";

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&sts_scoped_head("PUT", "/bkt1/k", "text/plain", " ", utf8))
        .await
        .unwrap();
    assert_query_error(&mut stream, "HTTP/1.1 400 Bad Request", "ValidationError").await;
    assert_closed_by_server(stream, Duration::from_secs(2)).await;

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&sts_scoped_head(
            "POST",
            "/",
            "application/x-www-form-urlencoded",
            " ",
            utf8,
        ))
        .await
        .unwrap();
    assert_query_error(
        &mut stream,
        "HTTP/1.1 408 Request Timeout",
        "RequestTimeout",
    )
    .await;
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
}

/// A value that is not UTF-8 is no `Authorization` header to s3s: the request is anonymous and is
/// decided before any body is read.
#[tokio::test(flavor = "multi_thread")]
async fn non_utf8_authorization_is_answered_without_the_body() {
    let (addr, _data_dir) = start().await;
    let mut head = sts_scoped_head("PUT", "/bkt1/k", "text/plain", " ", "host;x-amz-d\u{e9}");
    let at = head.windows(2).position(|w| w == "é".as_bytes()).unwrap();
    head.splice(at..at + 2, [0xff]);
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(&head).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert!(
        resp.status_line.starts_with("HTTP/1.1 4"),
        "{}",
        resp.status_line
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn presigned_parameters_on_a_query_request_are_refused_before_the_body() {
    let (addr, _data_dir) = start_with(|s| s.set_query_body_timeout(Duration::from_secs(30))).await;
    for decoy in ["iam", "sts"] {
        for scope in ["s3", "iam", "sts"] {
            let path = format!(
                "/b/k?uploads&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={ACCESS_KEY}%2F20261127%2Fus-east-1%2F{scope}%2Faws4_request&X-Amz-Date=20261127T120000Z&X-Amz-Expires=600&X-Amz-SignedHeaders=host&X-Amz-Signature={}",
                "0".repeat(64)
            );
            let head = format!(
                "POST {path} HTTP/1.1\r\nHost: localhost\r\n\
                 Authorization: AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/20261127/us-east-1/{decoy}/aws4_request, SignedHeaders=host;x-amz-date, Signature=00\r\n\
                 X-Amz-Date: 20261127T120000Z\r\n\
                 Content-Type: application/x-www-form-urlencoded\r\n\
                 Content-Length: 100\r\n\r\n"
            );
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(head.as_bytes()).await.unwrap();
            assert_query_error(&mut stream, "HTTP/1.1 400 Bad Request", "ValidationError").await;
            assert_closed_by_server(stream, Duration::from_secs(2)).await;
        }
    }
}

/// Without `TCP_NODELAY` each response of a sequential keep-alive GET waited for the client's
/// delayed ACK (about 40 ms): its head and body leave in separate writes.
#[tokio::test(flavor = "multi_thread")]
async fn sequential_keep_alive_gets_are_not_delayed() {
    let (addr, _data_dir) = start().await;
    let s3 = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    s3.create_bucket().bucket("nodelay").send().await.unwrap();
    s3.put_object()
        .bucket("nodelay")
        .key("k")
        .body(vec![b'x'; 5 * 1024].into())
        .send()
        .await
        .unwrap();
    s3.get_object()
        .bucket("nodelay")
        .key("k")
        .send()
        .await
        .unwrap();
    let started = std::time::Instant::now();
    for _ in 0..100 {
        let out = s3
            .get_object()
            .bucket("nodelay")
            .key("k")
            .send()
            .await
            .unwrap();
        assert_eq!(
            out.body.collect().await.unwrap().into_bytes().len(),
            5 * 1024
        );
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "100 GETs took {elapsed:?}"
    );
}
