#![allow(dead_code, reason = "each test binary uses a subset of the helpers")]

use std::fs::{self, File};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::presigning::{PresignedRequest, PresigningConfig};
use mucket::{Config, LogFormat, MaxConnections, Server};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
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
    send_presigned_head(addr, &presigned, len).await
}

/// Sends the head of a presigned `UploadPart` declaring `len` body bytes; the caller writes the body.
pub async fn begin_upload_part(
    client: &Client,
    addr: SocketAddr,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: i32,
    len: usize,
) -> TcpStream {
    let presigned = client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .part_number(part_number)
        .presigned(PresigningConfig::expires_in(Duration::from_secs(300)).unwrap())
        .await
        .unwrap();
    send_presigned_head(addr, &presigned, len).await
}

async fn send_presigned_head(
    addr: SocketAddr,
    presigned: &PresignedRequest,
    len: usize,
) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&presigned_head(presigned, len))
        .await
        .unwrap();
    stream
}

/// The HTTP/1.1 head of `presigned` declaring `len` body bytes.
pub fn presigned_head(presigned: &PresignedRequest, len: usize) -> Vec<u8> {
    let uri: http::Uri = presigned.uri().parse().unwrap();
    let mut head = format!(
        "{} {} HTTP/1.1\r\nHost: {}\r\nContent-Length: {len}\r\n",
        presigned.method(),
        uri.path_and_query().unwrap(),
        uri.authority().unwrap(),
    );
    for (name, value) in presigned.headers() {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    head.into_bytes()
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

/// Polls `done` every 10 ms until it holds; fails with `what` after `within`.
pub async fn wait_until(what: &str, within: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub fn has_tmp_data(data_dir: &Path) -> bool {
    std::fs::read_dir(data_dir.join("tmp"))
        .unwrap()
        .any(|entry| entry.unwrap().metadata().unwrap().len() > 0)
}

/// An empty config file in `dir`, so a spawned binary never reads the host's `/etc/mucket/mucket.toml`.
pub fn empty_config(dir: &Path) -> PathBuf {
    let path = dir.join("empty.toml");
    fs::write(&path, "").unwrap();
    path
}

/// A loopback address whose port was free a moment ago.
pub fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// A spawned `mucket` process; dropping it kills and reaps the process.
pub struct Mucket {
    child: Child,
    pub addr: SocketAddr,
    stdout: PathBuf,
    stderr: PathBuf,
}

impl Mucket {
    /// Adds `MUCKET_WEBSITE_ADDR=127.0.0.1:0` unless `vars` or the config file they name set the
    /// website address, so two servers never compete for the default port. The API listens on
    /// `MUCKET_API_ADDR` from `vars`, else on a free loopback port.
    pub fn spawn(logs: &Path, name: &str, vars: Vec<(&'static str, String)>) -> Mucket {
        Mucket::spawn_with_args(logs, name, vars, &[])
    }

    /// Like [`Mucket::spawn`] with command-line `args`. `MUCKET_API_ADDR`, `MUCKET_WEBSITE_ADDR`
    /// and `MUCKET_CONFIG` are left unset when `args` carry the matching flag.
    pub fn spawn_with_args(
        logs: &Path,
        name: &str,
        mut vars: Vec<(&'static str, String)>,
        args: &[&str],
    ) -> Mucket {
        let flag = |name: &str| {
            args.iter()
                .position(|a| *a == name)
                .and_then(|i| args.get(i + 1))
        };
        let addr = flag("--api-addr")
            .map(|addr| addr.parse().unwrap())
            .or_else(|| {
                vars.iter()
                    .find(|(var, _)| *var == "MUCKET_API_ADDR")
                    .map(|(_, addr)| addr.parse().unwrap())
            })
            .unwrap_or_else(free_addr);
        let stdout = logs.join(format!("{name}.stdout"));
        let stderr = logs.join(format!("{name}.stderr"));
        let file_sets_website_addr = vars
            .iter()
            .filter(|(var, _)| *var == "MUCKET_CONFIG")
            .filter_map(|(_, path)| fs::read_to_string(path).ok())
            .any(|text| {
                text.lines()
                    .any(|line| line.trim_start().starts_with("website_addr"))
            });
        if !file_sets_website_addr
            && flag("--website-addr").is_none()
            && !vars.iter().any(|(var, _)| *var == "MUCKET_WEBSITE_ADDR")
        {
            vars.push(("MUCKET_WEBSITE_ADDR", "127.0.0.1:0".to_owned()));
        }
        let mut command = Command::new(env!("CARGO_BIN_EXE_mucket"));
        command.env_clear().args(args);
        if flag("--config").is_none() {
            command.env("MUCKET_CONFIG", empty_config(logs));
        }
        command.envs(vars);
        if flag("--api-addr").is_none() {
            command.env("MUCKET_API_ADDR", addr.to_string());
        }
        let child = command
            .stdout(File::create(&stdout).unwrap())
            .stderr(File::create(&stderr).unwrap())
            .spawn()
            .unwrap();
        Mucket {
            child,
            addr,
            stdout,
            stderr,
        }
    }

    pub fn stderr(&self) -> String {
        fs::read_to_string(&self.stderr).unwrap()
    }

    pub fn stdout(&self) -> String {
        fs::read_to_string(&self.stdout).unwrap()
    }

    /// The first complete (newline-terminated) log line containing `needle`, waiting up to `within`
    /// for the process to write it.
    pub async fn wait_for_log(&mut self, needle: &str, within: Duration) -> String {
        let deadline = Instant::now() + within;
        loop {
            let (stdout, stderr) = (fs::read_to_string(&self.stdout).unwrap(), self.stderr());
            let found = [&stdout, &stderr].into_iter().find_map(|logs| {
                logs.split_inclusive('\n')
                    .filter_map(|l| l.strip_suffix('\n'))
                    .find(|l| l.contains(needle))
            });
            if let Some(line) = found {
                return line.trim_end_matches('\r').to_owned();
            }
            let logs = stdout + &stderr;
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("mucket exited with {status} before logging {needle:?}: {logs}");
            }
            assert!(
                Instant::now() < deadline,
                "no {needle:?} in the logs after {within:?}: {logs}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub async fn wait_healthy(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("mucket exited with {status}: {}", self.stderr());
            }
            if health_ok(self.addr).await {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "mucket not healthy: {}",
                self.stderr()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub fn signal(&self, signal: Signal) {
        let pid = Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        kill(pid, signal).unwrap();
    }

    pub async fn wait_exit(&mut self, within: Duration) -> ExitStatus {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "mucket still running after {within:?}: {}",
                self.stderr()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Mucket {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub async fn health_ok(addr: SocketAddr) -> bool {
    let Ok(mut stream) = TcpStream::connect(addr).await else {
        return false;
    };
    let request = format!("GET /-/health HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    let mut response = Vec::new();
    stream.write_all(request.as_bytes()).await.is_ok()
        && stream.read_to_end(&mut response).await.is_ok()
        && response.starts_with(b"HTTP/1.1 200")
}
