mod common;

use std::net::SocketAddr;
use std::time::{Duration, SystemTime};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    PayloadChecksumKind, SignableBody, SignableRequest, SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use common::Mucket;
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

fn budget_vars(dir: &std::path::Path) -> Vec<(&'static str, String)> {
    vec![
        ("MUCKET_ROOT_ACCESS_KEY", ACCESS_KEY.to_owned()),
        ("MUCKET_ROOT_SECRET_KEY", SECRET_KEY.to_owned()),
        ("MUCKET_DATA_DIR", dir.join("data").display().to_string()),
        ("MUCKET_FSYNC", "off".to_owned()),
    ]
}

fn field(line: &str, name: &str) -> Option<String> {
    let start = line.find(&format!(" {name}="))? + name.len() + 2;
    line[start..].split(' ').next().map(str::to_owned)
}

#[tokio::test(flavor = "multi_thread")]
async fn listening_line_reports_the_budget() {
    let tmp = tempfile::tempdir().unwrap();
    let mut vars = budget_vars(tmp.path());
    vars.push(("MUCKET_MAX_CONNECTIONS", "7".to_owned()));
    let mut server = Mucket::spawn(tmp.path(), "fixed", vars);
    let line = server
        .wait_for_log("listening", Duration::from_secs(30))
        .await;
    assert_eq!(
        field(&line, "max_connections").as_deref(),
        Some("7"),
        "{line}"
    );
    assert_eq!(
        field(&line, "max_connections_source").as_deref(),
        Some("\"setting\""),
        "{line}"
    );
    drop(server);

    let mut server = Mucket::spawn(tmp.path(), "auto", budget_vars(tmp.path()));
    let line = server
        .wait_for_log("listening", Duration::from_secs(30))
        .await;
    assert_eq!(
        field(&line, "max_connections_source").as_deref(),
        Some("\"auto\""),
        "{line}"
    );
    let max: usize = field(&line, "max_connections").unwrap().parse().unwrap();
    assert!((32..=1024).contains(&max), "{line}");
}

#[tokio::test(flavor = "multi_thread")]
async fn both_listeners_wait_on_one_configured_budget() {
    let tmp = tempfile::tempdir().unwrap();
    let web = common::free_addr();
    let mut vars = budget_vars(tmp.path());
    vars.push(("MUCKET_MAX_CONNECTIONS", "2".to_owned()));
    vars.push(("MUCKET_WEBSITE_ADDR", web.to_string()));
    let mut server = Mucket::spawn(tmp.path(), "budget", vars);
    server.wait_healthy().await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut api = TcpStream::connect(server.addr).await.unwrap();
    health_request(&mut api).await;
    let resp = common::read_response(&mut api, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
    let mut website = TcpStream::connect(web).await.unwrap();
    website
        .write_all(b"GET / HTTP/1.1\r\nHost: nobucket.s3-website.localhost\r\n\r\n")
        .await
        .unwrap();
    let resp = common::read_response(&mut website, Duration::from_secs(2)).await;
    assert!(
        resp.status_line.starts_with("HTTP/1.1 404"),
        "{}",
        resp.status_line
    );

    let mut third = TcpStream::connect(server.addr).await.unwrap();
    health_request(&mut third).await;
    let mut buf = [0u8; 64];
    let early = tokio::time::timeout(Duration::from_millis(500), third.read(&mut buf)).await;
    assert!(
        early.is_err(),
        "third connection served while one API and one website connection were open"
    );

    drop(website);
    let resp = common::read_response(&mut third, Duration::from_secs(5)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
    drop(api);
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

/// Sends only the head of a chunked POST to `path` with the given raw `Content-Type` header
/// lines: the answer must come without any of the body.
async fn post_head_only(addr: SocketAddr, path: &str, content_types: &[&[u8]]) -> common::Response {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut head = format!("POST {path} HTTP/1.1\r\nHost: {addr}\r\n").into_bytes();
    for value in content_types {
        head.extend_from_slice(b"Content-Type: ");
        head.extend_from_slice(value);
        head.extend_from_slice(b"\r\n");
    }
    head.extend_from_slice(b"Transfer-Encoding: chunked\r\n\r\n");
    stream.write_all(&head).await.unwrap();
    common::read_response(&mut stream, Duration::from_secs(2)).await
}

fn assert_s3_error(resp: &common::Response, status_line: &str, code: &str) {
    assert_eq!(resp.status_line, status_line);
    let request_id = resp.header("x-amz-request-id").expect("request id");
    assert!(resp.header("x-amz-id-2").is_some());
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains(&format!("<Code>{code}</Code>")), "{body}");
    assert!(
        body.contains(&format!("<RequestId>{request_id}</RequestId>")),
        "{body}"
    );
    assert_eq!(resp.header("connection"), Some("close"));
}

#[tokio::test(flavor = "multi_thread")]
async fn unusable_form_post_is_412_without_reading_the_body() {
    let (addr, _data_dir) = start().await;
    for content_types in [
        &[&b"multipart/form-data+x; boundary=b"[..]][..],
        &[b"multipart/form-data"],
        &[b"application/xml", b"multipart/form-data; boundary=b"],
        &["multipart/form-data; boundary=b; x=\"\u{e9}\"".as_bytes()],
    ] {
        let resp = post_head_only(addr, "/nosuchbucketxyz", content_types).await;
        assert_s3_error(
            &resp,
            "HTTP/1.1 412 Precondition Failed",
            "RequestIsNotMultiPartContent",
        );
    }
}

/// A form without `Content-Length` is refused from the request head, before its body.
#[tokio::test(flavor = "multi_thread")]
async fn chunked_form_post_is_411_without_reading_the_body() {
    let (addr, _data_dir) = start().await;
    let resp = post_head_only(
        addr,
        "/nosuchbucketxyz",
        &[b"multipart/form-data; boundary=b"],
    )
    .await;
    assert_s3_error(
        &resp,
        "HTTP/1.1 411 Length Required",
        "MissingContentLength",
    );
}

/// A form with an `Authorization` header is refused from the request head, before its body.
#[tokio::test(flavor = "multi_thread")]
async fn form_post_with_authorization_is_refused_without_reading_the_body() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /nosuchbucketxyz HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: multipart/form-data; boundary=b\r\n\
         Authorization: AWS4-HMAC-SHA256 Credential=AKIAX/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00\r\n\
         Transfer-Encoding: chunked\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_s3_error(&resp, "HTTP/1.1 400 Bad Request", "InvalidRequest");
}

/// A form POST to the service root, or to an object URL whose query names no object operation, is
/// refused unread; one whose query names an object operation is that operation.
#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_to_an_object_url_is_405_without_reading_the_body() {
    let (addr, _data_dir) = start().await;
    let form: &[u8] = b"multipart/form-data; boundary=b";
    for path in ["/nosuchbucketxyz/k", "/nosuchbucketxyz/k?acl", "/"] {
        let resp = post_head_only(addr, path, &[form]).await;
        assert_s3_error(&resp, "HTTP/1.1 405 Method Not Allowed", "MethodNotAllowed");
    }
    for path in [
        "/nosuchbucketxyz/k?uploads",
        "/nosuchbucketxyz/k?uploadId=u",
    ] {
        let resp = post_head_only(addr, path, &[form]).await;
        assert_eq!(resp.status_line, "HTTP/1.1 404 Not Found", "{path}");
        let body = String::from_utf8_lossy(&resp.body);
        assert!(body.contains("<Code>NoSuchBucket</Code>"), "{path}: {body}");
    }
    let presigned = "/nosuchbucketxyz/k?uploads&X-Amz-Algorithm=AWS4-HMAC-SHA256\
        &X-Amz-Credential=AKIDEXAMPLE%2F20200101%2Fus-east-1%2Fs3%2Faws4_request\
        &X-Amz-Date=20200101T000000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host\
        &X-Amz-Signature=0000000000000000000000000000000000000000000000000000000000000000";
    let resp = post_head_only(addr, presigned, &[form]).await;
    assert_eq!(resp.status_line, "HTTP/1.1 403 Forbidden");
    let body = String::from_utf8_lossy(&resp.body);
    assert!(
        body.contains("<Message>Request has expired</Message>"),
        "{body}"
    );
}

fn form_body(boundary: &str, fields: &[(&str, &str)], file: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    for (name, value) in fields {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(file);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    body
}

#[tokio::test(flavor = "multi_thread")]
async fn form_variants_are_parsed() {
    let (addr, _data_dir) = start().await;
    let body = form_body("b0und4ry", &[("key", "k")], b"x");
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /nosuchbucketxyz HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: Multipart/Form-Data ; charset=utf-8; boundary=b0und4ry; x=y\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 404 Not Found");
    let text = String::from_utf8_lossy(&resp.body);
    assert!(text.contains("<Code>NoSuchBucket</Code>"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_form_times_out() {
    let (addr, _data_dir) =
        start_with(|s| s.set_post_form_timeout(Duration::from_millis(200))).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /nosuchbucketxyz HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: multipart/form-data; boundary=b\r\nContent-Length: 1000\r\n\r\n\
         --b\r\nContent-Disposition: form-data; name=\"ke"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_s3_error(&resp, "HTTP/1.1 400 Bad Request", "RequestTimeout");
}

/// `<yyyymmdd>T<hhmmss>Z` and RFC 3339 of `time`, whole seconds.
fn form_dates(time: SystemTime) -> (String, String) {
    let rfc3339 = aws_sdk_s3::primitives::DateTime::from(time)
        .fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime)
        .unwrap();
    let rfc3339 = match rfc3339.split_once('.') {
        Some((seconds, _)) => format!("{seconds}Z"),
        None => rfc3339,
    };
    (rfc3339.replace(['-', ':'], ""), rfc3339)
}

/// The fields of a form for `key` in `bucket` signed by the root key, valid for 10 minutes, with
/// `extra` fields covered by `eq` conditions.
fn root_signed_fields(bucket: &str, key: &str, extra: &[(&str, &str)]) -> Vec<(String, String)> {
    use base64::Engine as _;
    let now = SystemTime::now();
    let (amz_date, _) = form_dates(now);
    let (_, expiration) = form_dates(now + Duration::from_secs(600));
    let credential = format!("{ACCESS_KEY}/{}/us-east-1/s3/aws4_request", &amz_date[..8]);
    let mut conditions = vec![
        serde_json::json!({"bucket": bucket}),
        serde_json::json!({"key": key}),
        serde_json::json!({"x-amz-algorithm": "AWS4-HMAC-SHA256"}),
        serde_json::json!({"x-amz-credential": credential}),
        serde_json::json!({"x-amz-date": amz_date}),
    ];
    for (name, value) in extra {
        conditions.push(serde_json::json!(["eq", format!("${name}"), value]));
    }
    let policy = serde_json::json!({"expiration": expiration, "conditions": conditions});
    let policy = base64::engine::general_purpose::STANDARD.encode(policy.to_string());
    let signing_key = v4::generate_signing_key(SECRET_KEY, now, "us-east-1", "s3");
    let signature = v4::calculate_signature(signing_key, policy.as_bytes());
    [
        ("key", key.to_owned()),
        ("x-amz-algorithm", "AWS4-HMAC-SHA256".to_owned()),
        ("x-amz-credential", credential),
        ("x-amz-date", amz_date),
        ("policy", policy),
        ("x-amz-signature", signature),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .chain(
        extra
            .iter()
            .map(|(n, v)| ((*n).to_owned(), (*v).to_owned())),
    )
    .collect()
}

/// A connection dropped in the middle of the file stores nothing and leaves no tmp file.
#[tokio::test(flavor = "multi_thread")]
async fn truncated_form_upload_stores_nothing() {
    let (addr, data_dir) = start().await;
    let client = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    client
        .create_bucket()
        .bucket("post-bucket")
        .send()
        .await
        .unwrap();
    let fields = root_signed_fields("post-bucket", "big", &[]);
    let fields: Vec<(&str, &str)> = fields
        .iter()
        .map(|(n, v)| (n.as_str(), v.as_str()))
        .collect();
    let declared = form_body("b0und4ry", &fields, &vec![b'x'; 64 * 1024 * 1024]).len();
    let prefix = form_body("b0und4ry", &fields, b"");
    let prefix = &prefix[..prefix.len() - "\r\n--b0und4ry--\r\n".len()];

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /post-bucket HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: multipart/form-data; boundary=b0und4ry\r\nContent-Length: {declared}\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(prefix).await.unwrap();
    let chunk = vec![b'x'; 256 * 1024];
    let started = std::time::Instant::now();
    let mut sent = 0;
    while sent < 4 * 1024 * 1024 || !common::has_tmp_data(data_dir.path()) {
        assert!(started.elapsed() < Duration::from_secs(10), "no tmp data");
        stream.write_all(&chunk).await.unwrap();
        sent += chunk.len();
    }
    drop(stream);

    let tmp = data_dir.path().join("tmp");
    common::wait_until("tmp file left behind", Duration::from_secs(5), || {
        std::fs::read_dir(&tmp).unwrap().next().is_none()
    })
    .await;
    let head = client
        .head_object()
        .bucket("post-bucket")
        .key("big")
        .send()
        .await;
    assert!(
        head.unwrap_err().into_service_error().is_not_found(),
        "a truncated upload was stored"
    );
}

/// An anonymous form for a bucket without a policy, and a form with a bad signature, are refused
/// while the client still withholds the file it declared.
#[tokio::test(flavor = "multi_thread")]
async fn refused_form_does_not_wait_for_the_file() {
    let (addr, data_dir) = start().await;
    let client = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    client
        .create_bucket()
        .bucket("post-bucket")
        .send()
        .await
        .unwrap();
    let mut signed = root_signed_fields("post-bucket", "k", &[]);
    for (name, value) in &mut signed {
        if name == "x-amz-signature" {
            *value = "0".repeat(64);
        }
    }
    let anonymous = vec![("key".to_owned(), "k".to_owned())];
    for (fields, status_line, code) in [
        (anonymous, "HTTP/1.1 403 Forbidden", "AccessDenied"),
        (signed, "HTTP/1.1 403 Forbidden", "SignatureDoesNotMatch"),
    ] {
        let fields: Vec<(&str, &str)> = fields
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str()))
            .collect();
        let prefix = form_body("b0und4ry", &fields, b"");
        let prefix = &prefix[..prefix.len() - "\r\n--b0und4ry--\r\n".len()];
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let head = format!(
            "POST /post-bucket HTTP/1.1\r\nHost: {addr}\r\n\
             Content-Type: multipart/form-data; boundary=b0und4ry\r\nContent-Length: {}\r\n\r\n",
            5u64 << 30
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(prefix).await.unwrap();
        let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
        assert_s3_error(&resp, status_line, code);
        assert!(
            std::fs::read_dir(data_dir.path().join("tmp"))
                .unwrap()
                .next()
                .is_none()
        );
    }
}

/// Under `MUCKET_DOMAIN`, a form posted to `/` on `<bucket>.<domain>` is answered with a
/// virtual-host `Location`.
#[tokio::test(flavor = "multi_thread")]
async fn virtual_host_form_location() {
    let data_dir = tempfile::tempdir().unwrap();
    let mut config = common::config(data_dir.path(), ACCESS_KEY, SECRET_KEY);
    config.domain = Some("s3.test".to_owned());
    let addr = common::spawn(Server::bind(config).await.unwrap());
    let client = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    client
        .create_bucket()
        .bucket("post-bucket")
        .send()
        .await
        .unwrap();
    let fields = root_signed_fields("post-bucket", "a b", &[("success_action_status", "201")]);
    let fields: Vec<(&str, &str)> = fields
        .iter()
        .map(|(n, v)| (n.as_str(), v.as_str()))
        .collect();
    let body = form_body("b0und4ry", &fields, b"hello");
    let host = format!("post-bucket.s3.test:{}", addr.port());
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST / HTTP/1.1\r\nHost: {host}\r\n\
         Content-Type: multipart/form-data; boundary=b0und4ry\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    let expected = format!("http://{host}/a%20b");
    assert_eq!(resp.status_line, "HTTP/1.1 201 Created");
    assert_eq!(resp.header("location"), Some(expected.as_str()));
    let text = String::from_utf8_lossy(&resp.body);
    assert!(
        text.contains(&format!("<Location>{expected}</Location>")),
        "{text}"
    );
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

const BUCKET: &str = "idle-bucket";
const BODY_IDLE: Duration = Duration::from_millis(300);
const REQUEST_TIMEOUT_MESSAGE: &str = "Your socket connection to the server was not read from or written to within the timeout period.";

async fn start_with_bucket(
    tune: impl FnOnce(&mut Server),
) -> (SocketAddr, TempDir, aws_sdk_s3::Client) {
    let (addr, data_dir) = start_with(tune).await;
    let client = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    (addr, data_dir, client)
}

fn assert_request_timeout(resp: &common::Response) {
    assert_s3_error(resp, "HTTP/1.1 400 Bad Request", "RequestTimeout");
    let body = String::from_utf8_lossy(&resp.body);
    assert!(
        body.contains(&format!("<Message>{REQUEST_TIMEOUT_MESSAGE}</Message>")),
        "{body}"
    );
}

async fn assert_not_stored(client: &aws_sdk_s3::Client, key: &str) {
    let head = client.head_object().bucket(BUCKET).key(key).send().await;
    assert!(
        head.unwrap_err().into_service_error().is_not_found(),
        "a stalled upload was stored"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_put_body_times_out() {
    let (addr, data_dir, client) = start_with_bucket(|s| s.set_body_idle_timeout(BODY_IDLE)).await;
    let mut stream = common::begin_upload(&client, addr, BUCKET, "k", 1 << 20).await;
    stream.write_all(&[b'x'; 64 * 1024]).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(3)).await;
    assert_request_timeout(&resp);
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
    common::wait_until("tmp data left behind", Duration::from_secs(2), || {
        !common::has_tmp_data(data_dir.path())
    })
    .await;
    assert_not_stored(&client, "k").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_but_moving_body_is_served() {
    let (addr, _data_dir, client) =
        start_with_bucket(|s| s.set_body_idle_timeout(Duration::from_millis(500))).await;
    let body = vec![b'y'; 64 * 1024];
    let mut stream = common::begin_upload(&client, addr, BUCKET, "k", body.len()).await;
    for piece in body.chunks(body.len() / 16) {
        stream.write_all(piece).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let resp = common::read_response(&mut stream, Duration::from_secs(3)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
    let got = client
        .get_object()
        .bucket(BUCKET)
        .key("k")
        .send()
        .await
        .unwrap();
    assert_eq!(got.body.collect().await.unwrap().into_bytes(), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_part_upload_times_out() {
    let (addr, _data_dir, client) = start_with_bucket(|s| s.set_body_idle_timeout(BODY_IDLE)).await;
    let upload = client
        .create_multipart_upload()
        .bucket(BUCKET)
        .key("k")
        .send()
        .await
        .unwrap();
    let upload_id = upload.upload_id().unwrap();
    let mut stream =
        common::begin_upload_part(&client, addr, BUCKET, "k", upload_id, 1, 5 << 20).await;
    stream.write_all(&[b'x'; 64 * 1024]).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(3)).await;
    assert_request_timeout(&resp);
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
    let parts = client
        .list_parts()
        .bucket(BUCKET)
        .key("k")
        .upload_id(upload_id)
        .send()
        .await
        .unwrap();
    assert!(parts.parts().is_empty(), "{:?}", parts.parts());
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_xml_body_times_out() {
    let (addr, _data_dir, client) = start_with_bucket(|s| s.set_body_idle_timeout(BODY_IDLE)).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&signed_s3_head(addr, "PUT", "/idle-bucket?tagging", 500))
        .await
        .unwrap();
    stream.write_all(&[b' '; 100]).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(3)).await;
    assert_request_timeout(&resp);
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
    let tags = client.get_bucket_tagging().bucket(BUCKET).send().await;
    assert!(tags.is_err(), "{tags:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_form_file_times_out() {
    let (addr, data_dir, _client) = start_with_bucket(|s| s.set_body_idle_timeout(BODY_IDLE)).await;
    let client = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    let fields = root_signed_fields(BUCKET, "form", &[]);
    let fields: Vec<(&str, &str)> = fields
        .iter()
        .map(|(n, v)| (n.as_str(), v.as_str()))
        .collect();
    let declared = form_body("b0und4ry", &fields, &vec![b'x'; 1 << 20]).len();
    let prefix = form_body("b0und4ry", &fields, b"");
    let prefix = &prefix[..prefix.len() - "\r\n--b0und4ry--\r\n".len()];
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /idle-bucket HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: multipart/form-data; boundary=b0und4ry\r\nContent-Length: {declared}\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(prefix).await.unwrap();
    stream.write_all(&[b'x'; 64 * 1024]).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(3)).await;
    assert_request_timeout(&resp);
    assert_closed_by_server(stream, Duration::from_secs(2)).await;
    common::wait_until("tmp data left behind", Duration::from_secs(2), || {
        !common::has_tmp_data(data_dir.path())
    })
    .await;
    assert_not_stored(&client, "form").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_complete_request_on_a_kept_alive_connection_is_not_timed() {
    let (addr, _data_dir, client) = start_with_bucket(|s| s.set_body_idle_timeout(BODY_IDLE)).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    for key in ["k1", "k2"] {
        let presigned = client
            .put_object()
            .bucket(BUCKET)
            .key(key)
            .presigned(
                aws_sdk_s3::presigning::PresigningConfig::expires_in(Duration::from_secs(300))
                    .unwrap(),
            )
            .await
            .unwrap();
        stream
            .write_all(&common::presigned_head(&presigned, 5))
            .await
            .unwrap();
        stream.write_all(b"hello").await.unwrap();
        let resp = common::read_response(&mut stream, Duration::from_secs(3)).await;
        assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
        tokio::time::sleep(BODY_IDLE * 2).await;
    }
}

/// The head of an S3 request signed by the root key in its headers, with an unsigned payload of
/// `len` declared bytes.
fn signed_s3_head(addr: SocketAddr, method: &str, path: &str, len: usize) -> Vec<u8> {
    let mut req = http::Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path}"))
        .header("host", addr.to_string())
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
        .body(())
        .unwrap();
    let identity = Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test").into();
    let mut settings = SigningSettings::default();
    settings.payload_checksum_kind = PayloadChecksumKind::NoHeader;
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
        SignableBody::UnsignedPayload,
    )
    .unwrap();
    let (instructions, _) = sign(signable, &params).unwrap().into_parts();
    instructions.apply_to_request_http1x(&mut req);
    let mut head = format!("{method} {path} HTTP/1.1\r\n");
    for (name, value) in req.headers() {
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    head.push_str(&format!("Content-Length: {len}\r\n\r\n"));
    head.into_bytes()
}

/// Puts a public 64 MiB object `big` in `BUCKET`, served as its website's content.
async fn put_public_big_object(client: &aws_sdk_s3::Client) -> usize {
    client
        .delete_public_access_block()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    client
        .put_bucket_policy()
        .bucket(BUCKET)
        .policy(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::idle-bucket/*"}]}"#,
        )
        .send()
        .await
        .unwrap();
    client
        .put_bucket_website()
        .bucket(BUCKET)
        .website_configuration(
            aws_sdk_s3::types::WebsiteConfiguration::builder()
                .index_document(
                    aws_sdk_s3::types::IndexDocument::builder()
                        .suffix("index.html")
                        .build()
                        .unwrap(),
                )
                .build(),
        )
        .send()
        .await
        .unwrap();
    let len = 64 << 20;
    client
        .put_object()
        .bucket(BUCKET)
        .key("big")
        .body(vec![0x42u8; len].into())
        .send()
        .await
        .unwrap();
    len
}

/// A client that requests `big` and never reads loses its connection; the slot it held serves
/// the next connection, on either listener, under a budget of one.
#[tokio::test(flavor = "multi_thread")]
async fn stalled_reader_is_closed_and_frees_its_slot() {
    let data_dir = tempfile::tempdir().unwrap();
    let mut server = Server::bind(common::config(data_dir.path(), ACCESS_KEY, SECRET_KEY))
        .await
        .unwrap();
    server.set_write_stall_timeout(BODY_IDLE);
    server.set_max_connections(1);
    let web = server.website_local_addr();
    let addr = common::spawn(server);
    let client = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    put_public_big_object(&client).await;
    drop(client);
    tokio::time::sleep(Duration::from_millis(100)).await;

    for (target, request) in [
        (
            addr,
            "GET /idle-bucket/big HTTP/1.1\r\nHost: localhost\r\n\r\n",
        ),
        (
            web,
            "GET /big HTTP/1.1\r\nHost: idle-bucket.s3-website.localhost\r\n\r\n",
        ),
    ] {
        let mut stalled = TcpStream::connect(target).await.unwrap();
        stalled.write_all(request.as_bytes()).await.unwrap();
        let mut first = [0u8; 12];
        stalled.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"HTTP/1.1 200");

        let mut next = TcpStream::connect(addr).await.unwrap();
        health_request(&mut next).await;
        let resp = common::read_response(&mut next, Duration::from_secs(5)).await;
        assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
        drop(next);
        assert_closed_by_server(stalled, Duration::from_secs(2)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The head of an unsigned DeleteObjects of `BUCKET` declaring `length` body bytes.
fn anonymous_delete_objects_head(addr: SocketAddr, length: usize) -> Vec<u8> {
    anonymous_delete_objects_head_with_md5(addr, length, "1B2M2Y8AsgTpgAmY7PhCfg==")
}

fn anonymous_delete_objects_head_with_md5(addr: SocketAddr, length: usize, md5: &str) -> Vec<u8> {
    format!(
        "POST /{BUCKET}?delete HTTP/1.1\r\nHost: {addr}\r\nContent-MD5: {md5}\r\nContent-Length: {length}\r\n\r\n"
    )
    .into_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_anonymous_delete_objects_body_is_cut_at_the_deadline() {
    let (addr, _data_dir, client) =
        start_with_bucket(|s| s.set_anonymous_body_timeout(Duration::from_millis(500))).await;
    client
        .put_object()
        .bucket(BUCKET)
        .key("k")
        .body(b"x".to_vec().into())
        .send()
        .await
        .unwrap();
    let body = b"<Delete><Object><Key>k</Key></Object></Delete>";
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&anonymous_delete_objects_head(addr, body.len()))
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let trickle = async {
        for byte in &body[..body.len() - 1] {
            if stream.write_all(&[*byte]).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(2), trickle)
        .await
        .ok();
    let resp = common::read_response(&mut stream, Duration::from_secs(3)).await;
    assert_request_timeout(&resp);
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    let kept = client.head_object().bucket(BUCKET).key("k").send().await;
    assert!(kept.is_ok(), "{kept:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_anonymous_delete_objects_body_is_refused_unread() {
    let (addr, _data_dir, _client) = start_with_bucket(|_| {}).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&anonymous_delete_objects_head(addr, 2_048_001))
        .await
        .unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(3)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 400 Bad Request");
    let body = String::from_utf8_lossy(&resp.body);
    assert!(
        body.contains("<Code>MaxMessageLengthExceeded</Code>"),
        "{body}"
    );
    assert!(
        body.contains("<MaxMessageLengthBytes>2048000</MaxMessageLengthBytes>"),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn anonymous_delete_objects_bodies_share_one_budget() {
    const BODY_MD5: &str = "5DKh5iefM5MSKvRILIuFwQ==";
    let body = b"<Delete><Object><Key>k</Key></Object></Delete>";
    let (addr, _data_dir, client) = start_with_bucket(|s| {
        s.set_anonymous_body_budget(2 * body.len());
        s.set_anonymous_body_timeout(Duration::from_millis(1500));
    })
    .await;
    client
        .put_object()
        .bucket(BUCKET)
        .key("k")
        .body(b"x".to_vec().into())
        .send()
        .await
        .unwrap();
    let mut held = Vec::new();
    for _ in 0..2 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&anonymous_delete_objects_head_with_md5(
                addr,
                body.len(),
                BODY_MD5,
            ))
            .await
            .unwrap();
        stream.write_all(&body[..1]).await.unwrap();
        held.push(stream);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut excess = TcpStream::connect(addr).await.unwrap();
    excess
        .write_all(&anonymous_delete_objects_head_with_md5(
            addr,
            body.len(),
            BODY_MD5,
        ))
        .await
        .unwrap();
    let refused = common::read_response(&mut excess, Duration::from_secs(1)).await;
    assert_eq!(refused.status_line, "HTTP/1.1 503 Service Unavailable");
    let refused = String::from_utf8_lossy(&refused.body);
    assert!(refused.contains("<Code>SlowDown</Code>"), "{refused}");

    let mut stalled = held.pop().unwrap();
    let mut completed = held.pop().unwrap();
    completed.write_all(&body[1..]).await.unwrap();
    let done = common::read_response(&mut completed, Duration::from_secs(3)).await;
    assert_eq!(done.status_line, "HTTP/1.1 200 OK", "{:?}", done.body);
    let timed_out = common::read_response(&mut stalled, Duration::from_secs(3)).await;
    assert_request_timeout(&timed_out);
    drop(stalled);

    let mut after = TcpStream::connect(addr).await.unwrap();
    after
        .write_all(&anonymous_delete_objects_head_with_md5(
            addr,
            body.len(),
            BODY_MD5,
        ))
        .await
        .unwrap();
    after.write_all(body).await.unwrap();
    let accepted = common::read_response(&mut after, Duration::from_secs(3)).await;
    assert_eq!(
        accepted.status_line, "HTTP/1.1 200 OK",
        "{:?}",
        accepted.body
    );

    for _ in 0..2 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&anonymous_delete_objects_head_with_md5(
                addr,
                body.len(),
                BODY_MD5,
            ))
            .await
            .unwrap();
        stream.write_all(&body[..1]).await.unwrap();
        held.push(stream);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    held.clear();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut reconnected = TcpStream::connect(addr).await.unwrap();
    reconnected
        .write_all(&anonymous_delete_objects_head_with_md5(
            addr,
            body.len(),
            BODY_MD5,
        ))
        .await
        .unwrap();
    reconnected.write_all(body).await.unwrap();
    let accepted = common::read_response(&mut reconnected, Duration::from_secs(3)).await;
    assert_eq!(
        accepted.status_line, "HTTP/1.1 200 OK",
        "{:?}",
        accepted.body
    );
}
