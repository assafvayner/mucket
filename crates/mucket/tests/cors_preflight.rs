mod common;

use std::net::SocketAddr;
use std::time::Duration;

use aws_sdk_s3::types::{CorsConfiguration, CorsRule};
use mucket::Server;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;

const ACCESS_KEY: &str = "corskey";
const SECRET_KEY: &str = "corssecret";
const DOMAIN: &str = "s3.test";
const BUCKET: &str = "cors-bucket";

async fn start() -> (SocketAddr, TempDir) {
    let data_dir = tempfile::tempdir().unwrap();
    let mut config = common::config(data_dir.path(), ACCESS_KEY, SECRET_KEY);
    config.domain = Some(DOMAIN.to_owned());
    let addr = common::spawn(Server::bind(config).await.unwrap());
    let client = common::client(addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    let rule = CorsRule::builder()
        .allowed_origins("https://a.example")
        .allowed_methods("GET")
        .allowed_methods("PUT")
        .build()
        .unwrap();
    client
        .put_bucket_cors()
        .bucket(BUCKET)
        .cors_configuration(
            CorsConfiguration::builder()
                .cors_rules(rule)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    (addr, data_dir)
}

/// Writes `head` (request line and headers, without the blank line) and reads one response.
async fn options(addr: SocketAddr, head: &str) -> common::Response {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(format!("{head}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    common::read_response(&mut stream, Duration::from_secs(2)).await
}

fn preflight_head(path: &str, host: &str, extra: &str) -> String {
    format!(
        "OPTIONS {path} HTTP/1.1\r\nHost: {host}\r\nOrigin: https://a.example\r\n\
         Access-Control-Request-Method: PUT{extra}"
    )
}

fn assert_ids(resp: &common::Response) {
    assert!(resp.header("x-amz-request-id").is_some(), "{}", resp.head);
    assert!(resp.header("x-amz-id-2").is_some(), "{}", resp.head);
}

#[tokio::test(flavor = "multi_thread")]
async fn preflight_never_reads_the_body() {
    let (addr, _data_dir) = start().await;
    let host = format!("127.0.0.1:{}", addr.port());
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = preflight_head("/cors-bucket/k", &host, "\r\nContent-Length: 1000000");
    stream
        .write_all(format!("{head}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 200 OK", "{}", resp.head);
    assert_eq!(
        resp.header("access-control-allow-origin"),
        Some("https://a.example")
    );
    assert_eq!(resp.header("connection"), Some("close"));
    assert_ids(&resp);
    assert!(resp.body.is_empty());

    let chunked = options(
        addr,
        &preflight_head("/cors-bucket/k", &host, "\r\nTransfer-Encoding: chunked"),
    )
    .await;
    assert_eq!(chunked.status_line, "HTTP/1.1 200 OK");
    assert_eq!(chunked.header("connection"), Some("close"));

    let bodiless = options(
        addr,
        &preflight_head("/cors-bucket/k", &host, "\r\nContent-Length: 0"),
    )
    .await;
    assert_eq!(bodiless.status_line, "HTTP/1.1 200 OK");
    assert_eq!(bodiless.header("connection"), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn preflight_virtual_host() {
    let (addr, _data_dir) = start().await;
    let port = addr.port();
    for path in ["/k", "/"] {
        let resp = options(
            addr,
            &preflight_head(path, &format!("{BUCKET}.{DOMAIN}:{port}"), ""),
        )
        .await;
        assert_eq!(resp.status_line, "HTTP/1.1 200 OK", "{path}: {}", resp.head);
        assert_eq!(
            resp.header("access-control-allow-methods"),
            Some("GET, PUT")
        );
        assert_ids(&resp);
    }

    let missing = options(
        addr,
        &preflight_head("/k", &format!("nope.{DOMAIN}:{port}"), ""),
    )
    .await;
    assert_eq!(missing.status_line, "HTTP/1.1 403 Forbidden");
    let body = String::from_utf8(missing.body.clone()).unwrap();
    assert!(
        body.contains("<Message>CORSResponse: Bucket not found</Message>"),
        "{body}"
    );
    let id = missing.header("x-amz-request-id").unwrap();
    assert!(
        body.contains(&format!("<RequestId>{id}</RequestId>")),
        "{body}"
    );
    assert!(missing.header("access-control-allow-origin").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn preflight_ignores_credentials() {
    let (addr, _data_dir) = start().await;
    let host = format!("127.0.0.1:{}", addr.port());
    for authorization in [
        "garbage",
        "AWS4-HMAC-SHA256 Credential=UNKNOWNKEY/20260101/us-east-1/s3/aws4_request, \
         SignedHeaders=host, Signature=0000000000000000000000000000000000000000000000000000000000000000",
        "AWS4-HMAC-SHA256 Credential=UNKNOWNKEY/20260101/us-east-1/iam/aws4_request, \
         SignedHeaders=host, Signature=0000000000000000000000000000000000000000000000000000000000000000",
    ] {
        let resp = options(
            addr,
            &preflight_head(
                "/cors-bucket/k",
                &host,
                &format!("\r\nAuthorization: {authorization}"),
            ),
        )
        .await;
        assert_eq!(resp.status_line, "HTTP/1.1 200 OK", "{authorization}");
        assert!(resp.header("x-amzn-requestid").is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn preflight_leaves_the_health_endpoint_alone() {
    let (addr, _data_dir) = start().await;
    assert!(common::health_ok(addr).await);
    let resp = options(addr, "OPTIONS /-/health HTTP/1.1\r\nHost: localhost").await;
    assert_eq!(resp.status_line, "HTTP/1.1 400 Bad Request");
    assert_ids(&resp);
}

async fn send_raw(addr: SocketAddr, head: &[u8]) -> common::Response {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(head).await.unwrap();
    stream.write_all(b"\r\n\r\n").await.unwrap();
    common::read_response(&mut stream, Duration::from_secs(2)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn actual_request_headers_follow_the_target() {
    let (addr, _data_dir) = start().await;
    let port = addr.port();
    let host = format!("127.0.0.1:{port}");

    let vhost = send_raw(
        addr,
        format!("GET /k HTTP/1.1\r\nHost: {BUCKET}.{DOMAIN}:{port}\r\nOrigin: https://a.example")
            .as_bytes(),
    )
    .await;
    assert_eq!(
        vhost.status_line, "HTTP/1.1 403 Forbidden",
        "{}",
        vhost.head
    );
    assert_eq!(
        vhost.header("access-control-allow-origin"),
        Some("https://a.example")
    );
    assert_ids(&vhost);

    let iam = send_raw(
        addr,
        format!(
            "GET /cors-bucket HTTP/1.1\r\nHost: {host}\r\nOrigin: https://a.example\r\n\
             Authorization: AWS4-HMAC-SHA256 Credential=UNKNOWNKEY/20260101/us-east-1/iam/aws4_request, \
             SignedHeaders=host, Signature=0000000000000000000000000000000000000000000000000000000000000000"
        )
        .as_bytes(),
    )
    .await;
    assert!(iam.header("x-amzn-requestid").is_some(), "{}", iam.head);
    assert!(
        iam.header("access-control-allow-origin").is_none(),
        "{}",
        iam.head
    );

    let mut opaque =
        format!("GET /cors-bucket/k HTTP/1.1\r\nHost: {host}\r\nOrigin: https://a.example")
            .into_bytes();
    opaque.push(0xff);
    let opaque = send_raw(addr, &opaque).await;
    assert_eq!(
        opaque.status_line, "HTTP/1.1 403 Forbidden",
        "{}",
        opaque.head
    );
    assert!(
        opaque.header("access-control-allow-origin").is_none(),
        "{}",
        opaque.head
    );
    assert!(opaque.header("vary").is_none(), "{}", opaque.head);
}
