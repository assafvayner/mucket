mod common;

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{IndexDocument, WebsiteConfiguration};
use mucket::{Config, LogFormat, MaxConnections, Server};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const ACCESS_KEY: &str = "shutdownkey";
const SECRET_KEY: &str = "shutdownsecret";
const REGION: &str = "us-east-1";

struct Running {
    addr: SocketAddr,
    web: SocketAddr,
    data_dir: TempDir,
    stop: oneshot::Sender<()>,
    serving: JoinHandle<Result<(), mucket::ServerError>>,
}

async fn start() -> Running {
    start_with_drain_timeout(None).await
}

async fn start_with_drain_timeout(drain_timeout: Option<Duration>) -> Running {
    let data_dir = tempfile::tempdir().unwrap();
    let mut server = Server::bind(Config {
        root_access_key: ACCESS_KEY.to_owned(),
        root_secret_key: SECRET_KEY.to_owned(),
        data_dir: data_dir.path().to_path_buf(),
        region: REGION.to_owned(),
        domain: None,
        api_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        website_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        website_domain: "s3-website.localhost".to_owned(),
        fsync: false,
        log_format: LogFormat::Text,
        socket_buffer: 1 << 20,
        account_id: "123456789012".to_owned(),
        trust_forwarded_proto: false,
        default_public_access_block: true,
        log_s3s_debug: false,
        bootstrap: None,
        max_connections: MaxConnections::Auto,
    })
    .await
    .unwrap();
    if let Some(timeout) = drain_timeout {
        server.set_drain_timeout(timeout);
    }
    let addr = server.local_addr();
    let web = server.website_local_addr();
    let (stop, stopped) = oneshot::channel();
    let serving = tokio::spawn(server.serve(async {
        let _ = stopped.await;
    }));
    Running {
        addr,
        web,
        data_dir,
        stop,
        serving,
    }
}

async fn wait_for_tmp_data(data_dir: &Path) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !common::has_tmp_data(data_dir) {
        assert!(Instant::now() < deadline, "upload never reached the store");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_refused(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr).await {
            Err(e) if e.kind() == ErrorKind::ConnectionRefused => break,
            Err(e) if e.kind() != ErrorKind::ConnectionReset => panic!("connecting: {e}"),
            _ => {
                assert!(Instant::now() < deadline, "listener still accepting");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn new_connections_are_refused_while_in_flight_requests_drain() {
    let server = start().await;
    let client = common::client(server.addr, REGION, ACCESS_KEY, SECRET_KEY);
    client.create_bucket().bucket("drain").send().await.unwrap();

    let body = vec![0x42u8; 1 << 20];
    let (first_half, second_half) = body.split_at(body.len() / 2);
    let mut upload = common::begin_upload(&client, server.addr, "drain", "k", body.len()).await;
    upload.write_all(first_half).await.unwrap();
    wait_for_tmp_data(server.data_dir.path()).await;

    server.stop.send(()).unwrap();
    wait_refused(server.addr).await;
    wait_refused(server.web).await;
    assert!(!server.serving.is_finished());

    upload.write_all(second_half).await.unwrap();
    assert_eq!(
        common::read_status_line(&mut upload).await,
        "HTTP/1.1 200 OK"
    );
    tokio::time::timeout(Duration::from_secs(5), server.serving)
        .await
        .expect("serve did not return after draining")
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_keep_alive_connections_do_not_block_shutdown() {
    let server = start().await;
    let mut idle = TcpStream::connect(server.addr).await.unwrap();
    idle.write_all(b"GET /-/health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut buf = [0u8; 512];
    let n = idle.read(&mut buf).await.unwrap();
    assert!(buf[..n].starts_with(b"HTTP/1.1 200"));

    server.stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), server.serving)
        .await
        .expect("idle keep-alive connection blocked shutdown")
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn drain_timeout_drops_stuck_connections() {
    let drain_timeout = Duration::from_millis(500);
    let server = start_with_drain_timeout(Some(drain_timeout)).await;
    let client = common::client(server.addr, REGION, ACCESS_KEY, SECRET_KEY);
    client.create_bucket().bucket("stuck").send().await.unwrap();

    let body = vec![0x42u8; 1 << 20];
    let mut upload = common::begin_upload(&client, server.addr, "stuck", "k", body.len()).await;
    upload.write_all(&body[..body.len() / 2]).await.unwrap();
    wait_for_tmp_data(server.data_dir.path()).await;

    let stopped_at = Instant::now();
    server.stop.send(()).unwrap();
    tokio::time::timeout(drain_timeout + Duration::from_secs(2), server.serving)
        .await
        .expect("serve did not return after the drain timeout")
        .unwrap()
        .unwrap();
    assert!(stopped_at.elapsed() >= drain_timeout);

    let mut buf = [0u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(2), upload.read(&mut buf))
        .await
        .expect("stuck connection still open");
    assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");

    let leftover: Vec<_> = std::fs::read_dir(server.data_dir.path().join("tmp"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(leftover.is_empty(), "aborted upload left {leftover:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn website_connections_drain_on_shutdown() {
    let server = start().await;
    let client = common::client(server.addr, REGION, ACCESS_KEY, SECRET_KEY);
    client.create_bucket().bucket("site").send().await.unwrap();
    client
        .delete_public_access_block()
        .bucket("site")
        .send()
        .await
        .unwrap();
    client
        .put_bucket_policy()
        .bucket("site")
        .policy(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::site/*"}]}"#,
        )
        .send()
        .await
        .unwrap();
    client
        .put_bucket_website()
        .bucket("site")
        .website_configuration(
            WebsiteConfiguration::builder()
                .index_document(
                    IndexDocument::builder()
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
        .bucket("site")
        .key("big")
        .body(ByteStream::from(vec![0x42u8; len]))
        .send()
        .await
        .unwrap();

    let mut download = TcpStream::connect(server.web).await.unwrap();
    download
        .write_all(b"GET /big HTTP/1.1\r\nHost: site.s3-website.localhost\r\n\r\n")
        .await
        .unwrap();
    let mut received = Vec::new();
    let mut chunk = vec![0u8; 64 * 1024];
    let head_end = loop {
        if let Some(pos) = received.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = download.read(&mut chunk).await.unwrap();
        assert!(n > 0, "connection closed before the response head");
        received.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&received[..head_end]).into_owned();
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(
        head.to_ascii_lowercase()
            .contains(&format!("content-length: {len}")),
        "{head}"
    );

    server.stop.send(()).unwrap();
    wait_refused(server.web).await;
    wait_refused(server.addr).await;
    assert!(!server.serving.is_finished());

    let mut body_len = received.len() - head_end;
    while body_len < len {
        let n = tokio::time::timeout(Duration::from_secs(10), download.read(&mut chunk))
            .await
            .expect("download stalled")
            .unwrap();
        assert!(n > 0, "connection closed after {body_len} of {len} bytes");
        assert!(chunk[..n].iter().all(|&b| b == 0x42));
        body_len += n;
        if body_len < len / 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    assert_eq!(body_len, len);
    tokio::time::timeout(Duration::from_secs(5), server.serving)
        .await
        .expect("serve did not return after draining")
        .unwrap()
        .unwrap();
}
