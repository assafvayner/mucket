mod common;

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bucketd::{Config, Server};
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
    data_dir: TempDir,
    stop: oneshot::Sender<()>,
    serving: JoinHandle<Result<(), bucketd::ServerError>>,
}

async fn start() -> Running {
    let data_dir = tempfile::tempdir().unwrap();
    let server = Server::bind(Config {
        root_access_key: ACCESS_KEY.to_owned(),
        root_secret_key: SECRET_KEY.to_owned(),
        data_dir: data_dir.path().to_path_buf(),
        region: REGION.to_owned(),
        domain: None,
        api_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        fsync: false,
    })
    .await
    .unwrap();
    let addr = server.local_addr();
    let (stop, stopped) = oneshot::channel();
    let serving = tokio::spawn(server.serve(async {
        let _ = stopped.await;
    }));
    Running {
        addr,
        data_dir,
        stop,
        serving,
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
    let deadline = Instant::now() + Duration::from_secs(5);
    while !common::has_tmp_data(server.data_dir.path()) {
        assert!(Instant::now() < deadline, "upload never reached the store");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    server.stop.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(server.addr).await {
            Err(e) if e.kind() == ErrorKind::ConnectionRefused => break,
            Err(e) if e.kind() == ErrorKind::ConnectionReset => {}
            Err(e) => panic!("connecting: {e}"),
            Ok(_) => {
                assert!(Instant::now() < deadline, "listener still accepting");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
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
