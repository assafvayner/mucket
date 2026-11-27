#![allow(dead_code, reason = "each test binary uses a subset of the helpers")]

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::presigning::PresigningConfig;
use bucketd::{Config, Server};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

pub fn client(addr: SocketAddr, region: &str, access_key: &str, secret_key: &str) -> Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(format!("http://{addr}"))
        .region(Region::new(region.to_owned()))
        .credentials_provider(Credentials::new(access_key, secret_key, None, None, "test"))
        .force_path_style(true)
        .build();
    Client::from_conf(config)
}

/// Sends the head of a presigned `PutObject` declaring `len` body bytes; the caller writes the body.
pub async fn begin_upload(
    client: &Client,
    addr: SocketAddr,
    bucket: &str,
    key: &str,
    len: usize,
) -> TcpStream {
    let presigned = client
        .put_object()
        .bucket(bucket)
        .key(key)
        .presigned(PresigningConfig::expires_in(Duration::from_secs(300)).unwrap())
        .await
        .unwrap();
    let uri: http::Uri = presigned.uri().parse().unwrap();
    let mut head = format!(
        "PUT {} HTTP/1.1\r\nHost: {}\r\nContent-Length: {len}\r\n",
        uri.path_and_query().unwrap(),
        uri.authority().unwrap(),
    );
    for (name, value) in presigned.headers() {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    stream
}

/// Reads until the server closes the connection and returns the status line.
pub async fn read_status_line(stream: &mut TcpStream) -> String {
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut response))
        .await
        .expect("server did not close the connection")
        .unwrap();
    let response = String::from_utf8_lossy(&response);
    response.lines().next().unwrap_or_default().to_owned()
}

pub fn config(data_dir: &Path, access_key: &str, secret_key: &str) -> Config {
    Config {
        root_access_key: access_key.to_owned(),
        root_secret_key: secret_key.to_owned(),
        data_dir: data_dir.to_path_buf(),
        region: "us-east-1".to_owned(),
        domain: None,
        api_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        fsync: false,
    }
}

/// Serves `server` until the test's runtime shuts down.
pub fn spawn(server: Server) -> SocketAddr {
    let addr = server.local_addr();
    tokio::spawn(server.serve(std::future::pending()));
    addr
}

pub struct Response {
    pub status_line: String,
    pub head: String,
    pub body: Vec<u8>,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().skip(1).find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case(name).then(|| v.trim())
        })
    }
}

/// Reads one response head plus a `Content-Length` body, failing after `timeout`.
pub async fn read_response(stream: &mut TcpStream, timeout: Duration) -> Response {
    tokio::time::timeout(timeout, async {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let head_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "connection closed before a response head");
            buf.extend_from_slice(&chunk[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
        let mut response = Response {
            status_line: head.lines().next().unwrap_or_default().to_owned(),
            head,
            body: buf[head_end + 4..].to_vec(),
        };
        let len: usize = response
            .header("content-length")
            .map_or(0, |v| v.parse().unwrap());
        while response.body.len() < len {
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "connection closed mid-body");
            response.body.extend_from_slice(&chunk[..n]);
        }
        response
    })
    .await
    .expect("no response in time")
}

pub fn has_tmp_data(data_dir: &Path) -> bool {
    std::fs::read_dir(data_dir.join("tmp"))
        .unwrap()
        .any(|entry| entry.unwrap().metadata().unwrap().len() > 0)
}
