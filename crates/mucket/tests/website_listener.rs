mod common;

use std::net::SocketAddr;
use std::time::{Duration, Instant, SystemTime};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
use aws_sigv4::sign::v4;
use common::Mucket;
use mucket::Server;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const ACCESS_KEY: &str = "websitekey";
const SECRET_KEY: &str = "websitesecret";
const SITE_HOST: &str = "x.s3-website.localhost";

struct Running {
    api: SocketAddr,
    web: SocketAddr,
    _data_dir: TempDir,
}

async fn start_with(tune: impl FnOnce(&mut Server)) -> Running {
    let data_dir = tempfile::tempdir().unwrap();
    let mut server = Server::bind(common::config(data_dir.path(), ACCESS_KEY, SECRET_KEY))
        .await
        .unwrap();
    tune(&mut server);
    let web = server.website_local_addr();
    let api = common::spawn(server);
    Running {
        api,
        web,
        _data_dir: data_dir,
    }
}

async fn exchange(addr: SocketAddr, request: &[u8]) -> (common::Response, TcpStream) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request).await.unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    (resp, stream)
}

/// Fails unless the server closes `stream` within `within`, discarding anything it sends first.
async fn assert_closed_by_server(mut stream: TcpStream, within: Duration) {
    let mut sink = Vec::new();
    let _read_result = tokio::time::timeout(within, stream.read_to_end(&mut sink))
        .await
        .expect("server kept the connection open");
}

#[track_caller]
fn assert_page(resp: &common::Response, status_line: &str, code: &str) {
    assert_eq!(resp.status_line, status_line, "{}", resp.head);
    assert_eq!(
        resp.header("content-type"),
        Some("text/html; charset=utf-8")
    );
    let request_id = resp.header("x-amz-request-id").expect("request id");
    let id_2 = resp.header("x-amz-id-2").expect("id 2");
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains(&format!("<li>Code: {code}</li>")), "{body}");
    assert!(
        body.contains(&format!("<li>RequestId: {request_id}</li>")),
        "{body}"
    );
    assert!(body.contains(&format!("<li>HostId: {id_2}</li>")), "{body}");
}

/// The head of a `GET` signed with the root key for `service`, sent with `host`.
fn signed_get(host: &str, path_and_query: &str, service: &str) -> Vec<u8> {
    let mut req = http::Request::builder()
        .method("GET")
        .uri(format!("http://{host}{path_and_query}"))
        .header("host", host)
        .body(())
        .unwrap();
    let identity = Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test").into();
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region("us-east-1")
        .name(service)
        .time(SystemTime::now())
        .settings(SigningSettings::default())
        .build()
        .unwrap()
        .into();
    let signable = SignableRequest::new(
        "GET",
        req.uri().to_string(),
        req.headers()
            .iter()
            .map(|(k, v)| (k.as_str(), v.to_str().unwrap())),
        SignableBody::Bytes(b""),
    )
    .unwrap();
    let (instructions, _) = sign(signable, &params).unwrap().into_parts();
    instructions.apply_to_request_http1x(&mut req);
    let mut head = format!("GET {path_and_query} HTTP/1.1\r\n");
    for (name, value) in req.headers() {
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    head.push_str("\r\n");
    head.into_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn website_has_no_api_surface() {
    let server = start_with(|_| {}).await;
    let web = server.web;

    let (health, _) = exchange(
        web,
        format!("GET /-/health HTTP/1.1\r\nHost: {SITE_HOST}\r\n\r\n").as_bytes(),
    )
    .await;
    assert_page(&health, "HTTP/1.1 404 Not Found", "NoSuchBucket");
    assert_ne!(&health.body[..], b"ok");

    let (list_buckets, _) = exchange(web, &signed_get(&web.to_string(), "/", "s3")).await;
    assert_page(&list_buckets, "HTTP/1.1 404 Not Found", "NoSuchBucket");

    let iam = signed_get(
        &web.to_string(),
        "/?Action=ListUsers&Version=2010-05-08",
        "iam",
    );
    let (list_users, _) = exchange(web, &iam).await;
    assert_page(&list_users, "HTTP/1.1 404 Not Found", "NoSuchBucket");
    assert!(list_users.header("x-amzn-requestid").is_none());

    for (method, content_type) in [
        ("POST", "application/x-www-form-urlencoded"),
        ("POST", "multipart/form-data; boundary=b"),
        ("PUT", "application/octet-stream"),
    ] {
        let started = Instant::now();
        let (resp, stream) = exchange(
            web,
            format!(
                "{method} /k HTTP/1.1\r\nHost: {SITE_HOST}\r\nContent-Type: {content_type}\r\n\
                 Content-Length: 1048576\r\n\r\n"
            )
            .as_bytes(),
        )
        .await;
        assert_page(&resp, "HTTP/1.1 405 Method Not Allowed", "MethodNotAllowed");
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(resp.header("connection"), Some("close"), "{method}");
        assert_closed_by_server(stream, Duration::from_secs(2)).await;
    }

    let (get_with_body, stream) = exchange(
        web,
        format!("GET /k HTTP/1.1\r\nHost: {SITE_HOST}\r\nContent-Length: 5\r\n\r\n").as_bytes(),
    )
    .await;
    assert_page(&get_with_body, "HTTP/1.1 404 Not Found", "NoSuchBucket");
    assert_eq!(get_with_body.header("connection"), Some("close"));
    assert_closed_by_server(stream, Duration::from_secs(2)).await;

    let get = format!("GET /k HTTP/1.1\r\nHost: {SITE_HOST}\r\n\r\n");
    let (first, mut stream) = exchange(web, get.as_bytes()).await;
    assert_eq!(first.header("connection"), None);
    stream.write_all(get.as_bytes()).await.unwrap();
    let second = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_page(&second, "HTTP/1.1 404 Not Found", "NoSuchBucket");
    assert_ne!(
        first.header("x-amz-request-id"),
        second.header("x-amz-request-id")
    );

    let (preflight, _) = exchange(
        web,
        format!("OPTIONS /k HTTP/1.1\r\nHost: {SITE_HOST}\r\n\r\n").as_bytes(),
    )
    .await;
    assert_eq!(preflight.status_line, "HTTP/1.1 400 Bad Request");
    let body = String::from_utf8_lossy(&preflight.body);
    assert!(body.contains("<Code>BadRequest</Code>"), "{body}");
    let request_id = preflight.header("x-amz-request-id").expect("request id");
    let id_2 = preflight.header("x-amz-id-2").expect("id 2");
    assert!(
        body.ends_with(&format!(
            "<RequestId>{request_id}</RequestId><HostId>{id_2}</HostId></Error>"
        )),
        "{body}"
    );

    for method in ["OPTIONS", "GET"] {
        let (bogus, _) = exchange(
            web,
            format!(
                "{method} /k HTTP/1.1\r\nHost: a@b.example\r\nOrigin: https://a.example\r\n\
                 Access-Control-Request-Method: GET\r\n\r\n"
            )
            .as_bytes(),
        )
        .await;
        assert_page(&bogus, "HTTP/1.1 400 Bad Request", "InvalidURI");
        assert!(
            !bogus.head.to_ascii_lowercase().contains("access-control-"),
            "{method}: {}",
            bogus.head
        );
    }

    let (api, _) = exchange(
        server.api,
        b"GET /index.html HTTP/1.1\r\nHost: b.s3-website.localhost\r\n\r\n",
    )
    .await;
    assert_eq!(api.status_line, "HTTP/1.1 404 Not Found");
    assert_eq!(api.header("content-type"), Some("application/xml"));
    let body = String::from_utf8_lossy(&api.body);
    assert!(body.contains("<Code>NoSuchBucket</Code>"), "{body}");
    assert!(!body.contains("<html>"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn website_listener_hardening() {
    let server = start_with(|s| {
        s.set_header_read_timeout(Duration::from_millis(200));
        s.set_max_connections(2);
    })
    .await;
    let web = server.web;

    let mut h2c = TcpStream::connect(web).await.unwrap();
    h2c.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(2), h2c.read_to_end(&mut response))
        .await
        .expect("server kept the h2c connection open");
    if read.is_ok() && !response.is_empty() {
        let text = String::from_utf8_lossy(&response);
        assert!(text.starts_with("HTTP/1.1 4"), "{text}");
    }

    let mut big = format!("GET / HTTP/1.1\r\nHost: {SITE_HOST}\r\n");
    for i in 0..18 {
        big.push_str(&format!("x-pad-{i}: {}\r\n", "a".repeat(4096)));
    }
    big.push_str("\r\n");
    assert!(big.len() > 70 * 1024);
    let (too_big, stream) = exchange(web, big.as_bytes()).await;
    assert_eq!(
        too_big.status_line,
        "HTTP/1.1 431 Request Header Fields Too Large"
    );
    assert_closed_by_server(stream, Duration::from_secs(2)).await;

    let silent = TcpStream::connect(web).await.unwrap();
    assert_closed_by_server(silent, Duration::from_secs(3)).await;

    let started = Instant::now();
    let (_, kept_alive) = exchange(
        web,
        format!("GET / HTTP/1.1\r\nHost: {SITE_HOST}\r\n\r\n").as_bytes(),
    )
    .await;
    assert_closed_by_server(kept_alive, Duration::from_secs(3)).await;
    assert!(started.elapsed() >= Duration::from_millis(200));
}

#[tokio::test(flavor = "multi_thread")]
async fn website_and_api_share_the_connection_budget() {
    let server = start_with(|s| s.set_max_connections(2)).await;
    let mut held = Vec::new();
    for _ in 0..2 {
        let (resp, stream) = exchange(
            server.api,
            b"GET /-/health HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await;
        assert_eq!(resp.status_line, "HTTP/1.1 200 OK");
        held.push(stream);
    }

    let mut website = TcpStream::connect(server.web).await.unwrap();
    website
        .write_all(format!("GET / HTTP/1.1\r\nHost: {SITE_HOST}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut buf = [0u8; 64];
    let early = tokio::time::timeout(Duration::from_millis(500), website.read(&mut buf)).await;
    assert!(
        early.is_err(),
        "website connection served while two API connections were open"
    );

    drop(held.pop());
    let resp = common::read_response(&mut website, Duration::from_secs(2)).await;
    assert_page(&resp, "HTTP/1.1 404 Not Found", "NoSuchBucket");
}

#[tokio::test(flavor = "multi_thread")]
async fn website_requests_are_logged_with_their_ids() {
    let dir = tempfile::tempdir().unwrap();
    let web = common::free_addr();
    let mut server = Mucket::spawn(
        dir.path(),
        "server",
        vec![
            ("MUCKET_ROOT_ACCESS_KEY", ACCESS_KEY.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", SECRET_KEY.to_owned()),
            (
                "MUCKET_DATA_DIR",
                dir.path().join("data").display().to_string(),
            ),
            ("MUCKET_FSYNC", "off".to_owned()),
            ("MUCKET_LOG_FORMAT", "json".to_owned()),
            ("MUCKET_WEBSITE_ADDR", web.to_string()),
        ],
    );
    server.wait_healthy().await;
    let listening = server
        .wait_for_log(r#""listener":"website""#, Duration::from_secs(10))
        .await;
    assert!(
        listening.contains(&format!(r#""addr":"{web}""#)),
        "{listening}"
    );

    let (resp, _) = exchange(
        web,
        format!("GET /logged HTTP/1.1\r\nHost: {SITE_HOST}\r\n\r\n").as_bytes(),
    )
    .await;
    assert_page(&resp, "HTTP/1.1 404 Not Found", "NoSuchBucket");
    let request_id = resp.header("x-amz-request-id").unwrap();
    let line = server
        .wait_for_log(
            &format!(r#""request_id":"{request_id}""#),
            Duration::from_secs(10),
        )
        .await;
    for field in [
        r#""listener":"website""#,
        r#""status":404"#,
        r#""path":"/logged""#,
        r#""method":"GET""#,
    ] {
        assert!(line.contains(field), "{field}: {line}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn website_bind_failure_is_a_startup_error() {
    let dir = tempfile::tempdir().unwrap();
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap();
    let mut server = Mucket::spawn(
        dir.path(),
        "server",
        vec![
            ("MUCKET_ROOT_ACCESS_KEY", ACCESS_KEY.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", SECRET_KEY.to_owned()),
            (
                "MUCKET_DATA_DIR",
                dir.path().join("data").display().to_string(),
            ),
            ("MUCKET_FSYNC", "off".to_owned()),
            ("MUCKET_WEBSITE_ADDR", addr.to_string()),
        ],
    );
    let status = server.wait_exit(Duration::from_secs(30)).await;
    assert_eq!(status.code(), Some(1), "{}", server.stderr());
    let line = server
        .stderr()
        .lines()
        .find(|line| line.starts_with("mucket: "))
        .map(str::to_owned)
        .unwrap_or_else(|| panic!("{}", server.stderr()));
    assert!(
        line.starts_with(&format!("mucket: binding {addr}: ")),
        "{line}"
    );
    assert_eq!(line.matches("in use").count(), 1, "{line}");
    drop(taken);
}
