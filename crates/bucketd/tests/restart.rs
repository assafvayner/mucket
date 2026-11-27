mod common;

use std::collections::HashMap;
use std::fs::{self, File};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

use aws_sdk_s3::Client;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const ACCESS_KEY: &str = "restartkey";
const SECRET_KEY: &str = "restartsecret";
const MIB: usize = 1 << 20;

struct Settings {
    data_dir: PathBuf,
    region: &'static str,
    access_key: &'static str,
    secret_key: &'static str,
}

impl Settings {
    fn new(data_dir: PathBuf) -> Settings {
        Settings {
            data_dir,
            region: "us-east-1",
            access_key: ACCESS_KEY,
            secret_key: SECRET_KEY,
        }
    }

    fn vars(&self) -> Vec<(&'static str, String)> {
        vec![
            ("BUCKETD_DATA_DIR", self.data_dir.display().to_string()),
            ("BUCKETD_REGION", self.region.to_owned()),
            ("BUCKETD_ROOT_ACCESS_KEY", self.access_key.to_owned()),
            ("BUCKETD_ROOT_SECRET_KEY", self.secret_key.to_owned()),
        ]
    }

    fn start(&self, logs: &Path, name: &str) -> Bucketd {
        Bucketd::spawn(logs, name, self.vars())
    }

    fn client(&self, server: &Bucketd) -> Client {
        common::client(server.addr, self.region, self.access_key, self.secret_key)
    }
}

/// A spawned `bucketd` process; dropping it kills and reaps the process.
struct Bucketd {
    child: Child,
    addr: SocketAddr,
    stderr: PathBuf,
}

impl Bucketd {
    fn spawn(logs: &Path, name: &str, vars: Vec<(&'static str, String)>) -> Bucketd {
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let stdout = logs.join(format!("{name}.stdout"));
        let stderr = logs.join(format!("{name}.stderr"));
        let child = Command::new(env!("CARGO_BIN_EXE_bucketd"))
            .env_clear()
            .envs(vars)
            .env("BUCKETD_API_ADDR", addr.to_string())
            .stdout(File::create(&stdout).unwrap())
            .stderr(File::create(&stderr).unwrap())
            .spawn()
            .unwrap();
        Bucketd {
            child,
            addr,
            stderr,
        }
    }

    fn stderr(&self) -> String {
        fs::read_to_string(&self.stderr).unwrap()
    }

    async fn wait_healthy(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("bucketd exited with {status}: {}", self.stderr());
            }
            if health_ok(self.addr).await {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "bucketd not healthy: {}",
                self.stderr()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn signal(&self, signal: Signal) {
        let pid = Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        kill(pid, signal).unwrap();
    }

    async fn wait_exit(&mut self, within: Duration) -> ExitStatus {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "bucketd still running after {within:?}: {}",
                self.stderr()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Bucketd {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Makes a directory read-only; dropping it restores 0o755 so the temp dir can be removed.
struct ReadOnly(PathBuf);

impl ReadOnly {
    fn set(dir: &Path) -> ReadOnly {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o555)).unwrap();
        ReadOnly(dir.to_path_buf())
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o755));
    }
}

async fn health_ok(addr: SocketAddr) -> bool {
    let Ok(mut stream) = TcpStream::connect(addr).await else {
        return false;
    };
    let request = b"GET /-/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let mut response = Vec::new();
    stream.write_all(request).await.is_ok()
        && stream.read_to_end(&mut response).await.is_ok()
        && response.starts_with(b"HTTP/1.1 200")
}

#[derive(Debug, PartialEq)]
struct Stored {
    key: String,
    body_len: usize,
    e_tag: Option<String>,
    content_type: Option<String>,
    metadata: Option<HashMap<String, String>>,
    last_modified: Option<DateTime>,
}

async fn fetch(client: &Client, bucket: &str, key: &str) -> (Stored, Vec<u8>) {
    let out = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("getting {key}: {e:?}"));
    let e_tag = out.e_tag().map(str::to_owned);
    let content_type = out.content_type().map(str::to_owned);
    let metadata = out.metadata().cloned();
    let last_modified = out.last_modified().copied();
    let body = out.body.collect().await.unwrap().to_vec();
    let stored = Stored {
        key: key.to_owned(),
        body_len: body.len(),
        e_tag,
        content_type,
        metadata,
        last_modified,
    };
    (stored, body)
}

async fn list_keys(client: &Client, bucket: &str) -> Vec<String> {
    client
        .list_objects_v2()
        .bucket(bucket)
        .send()
        .await
        .unwrap()
        .contents()
        .iter()
        .map(|o| o.key().unwrap().to_owned())
        .collect()
}

fn assert_wal_empty(data_dir: &Path) {
    let wal = data_dir.join("meta.sqlite-wal");
    assert_eq!(fs::metadata(wal).map_or(0, |m| m.len()), 0);
}

#[tokio::test]
async fn data_survives_sigterm_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    client.create_bucket().bucket("keep").send().await.unwrap();
    let big: Vec<u8> = (0..8 * MIB).map(|i| (i % 251) as u8).collect();
    client
        .put_object()
        .bucket("keep")
        .key("a.txt")
        .content_type("text/plain")
        .body(ByteStream::from_static(b"alpha"))
        .send()
        .await
        .unwrap();
    client
        .put_object()
        .bucket("keep")
        .key("b.bin")
        .body(ByteStream::from(big.clone()))
        .send()
        .await
        .unwrap();
    client
        .put_object()
        .bucket("keep")
        .key("c/meta")
        .metadata("colour", "blue")
        .metadata("shape", "round")
        .body(ByteStream::from_static(b"with metadata"))
        .send()
        .await
        .unwrap();
    let keys = ["a.txt", "b.bin", "c/meta"];
    let mut before = Vec::new();
    for key in keys {
        before.push(fetch(&client, "keep", key).await);
    }

    first.signal(Signal::SIGTERM);
    let status = first.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(0), "{}", first.stderr());
    drop(client);
    assert_wal_empty(&settings.data_dir);

    let mut second = settings.start(tmp.path(), "second");
    second.wait_healthy().await;
    let client = settings.client(&second);
    assert_eq!(list_keys(&client, "keep").await, keys);
    for (key, (stored, body)) in keys.into_iter().zip(before) {
        let (after, after_body) = fetch(&client, "keep", key).await;
        assert_eq!(after, stored);
        assert!(after_body == body, "{key}: body changed across restart");
    }
    assert_eq!(fetch(&client, "keep", "b.bin").await.1.len(), big.len());
}

#[tokio::test]
async fn data_survives_sigkill_during_upload() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    client.create_bucket().bucket("crash").send().await.unwrap();
    client
        .put_object()
        .bucket("crash")
        .key("safe")
        .body(ByteStream::from_static(b"safe body"))
        .send()
        .await
        .unwrap();
    let (safe, safe_body) = fetch(&client, "crash", "safe").await;

    let mut upload = common::begin_upload(&client, first.addr, "crash", "partial", 64 * MIB).await;
    let chunk = vec![0x5au8; 256 * 1024];
    let mut sent = 0;
    while sent < 4 * MIB || !common::has_tmp_data(&settings.data_dir) {
        assert!(sent < 32 * MIB, "server never started writing the upload");
        upload.write_all(&chunk).await.unwrap();
        sent += chunk.len();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    first.signal(Signal::SIGKILL);
    let status = first.wait_exit(Duration::from_secs(5)).await;
    assert_eq!(status.signal(), Some(Signal::SIGKILL as i32));
    drop(upload);
    drop(client);

    let mut second = settings.start(tmp.path(), "second");
    second.wait_healthy().await;
    let leftover: Vec<_> = fs::read_dir(settings.data_dir.join("tmp"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(leftover.is_empty(), "tmp/ not emptied: {leftover:?}");
    let client = settings.client(&second);
    assert_eq!(fetch(&client, "crash", "safe").await, (safe, safe_body));
    let missing = client
        .get_object()
        .bucket("crash")
        .key("partial")
        .send()
        .await
        .unwrap_err();
    assert!(
        missing
            .as_service_error()
            .is_some_and(|e| e.is_no_such_key()),
        "{missing:?}"
    );
    assert_eq!(list_keys(&client, "crash").await, ["safe"]);
}

#[tokio::test]
async fn volume_moves_between_configurations() {
    let tmp = tempfile::tempdir().unwrap();
    let old = Settings {
        data_dir: tmp.path().join("a"),
        region: "us-east-1",
        access_key: "keyone",
        secret_key: "secretone",
    };
    let mut first = old.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = old.client(&first);
    client
        .create_bucket()
        .bucket("moving")
        .send()
        .await
        .unwrap();
    client
        .put_object()
        .bucket("moving")
        .key("obj")
        .body(ByteStream::from_static(b"travels"))
        .send()
        .await
        .unwrap();
    first.signal(Signal::SIGTERM);
    let status = first.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(0), "{}", first.stderr());
    drop(client);

    let new = Settings {
        data_dir: tmp.path().join("b"),
        region: "eu-west-1",
        access_key: "keytwo",
        secret_key: "secrettwo",
    };
    fs::rename(&old.data_dir, &new.data_dir).unwrap();
    let mut second = new.start(tmp.path(), "second");
    second.wait_healthy().await;

    let client = new.client(&second);
    assert_eq!(fetch(&client, "moving", "obj").await.1, b"travels");

    let stale = common::client(second.addr, new.region, old.access_key, old.secret_key);
    let denied = stale
        .get_object()
        .bucket("moving")
        .key("obj")
        .send()
        .await
        .unwrap_err();
    assert_eq!(
        denied.as_service_error().and_then(|e| e.meta().code()),
        Some("InvalidAccessKeyId"),
        "{denied:?}"
    );

    let location = client
        .get_bucket_location()
        .bucket("moving")
        .send()
        .await
        .unwrap();
    assert_eq!(
        location.location_constraint().map(|c| c.as_str()),
        Some("eu-west-1")
    );
}

#[tokio::test]
async fn second_process_on_same_dir_fails_fast() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;

    let mut second = settings.start(tmp.path(), "second");
    let status = second.wait_exit(Duration::from_secs(5)).await;
    assert_eq!(status.code(), Some(1));
    assert!(
        second.stderr().contains("in use by another process"),
        "{}",
        second.stderr()
    );

    assert!(health_ok(first.addr).await);
    let client = settings.client(&first);
    client
        .create_bucket()
        .bucket("still-serving")
        .send()
        .await
        .unwrap();
}

#[tokio::test]
async fn read_only_data_dir_fails_with_clear_message() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    fs::create_dir(&settings.data_dir).unwrap();
    let _restore = ReadOnly::set(&settings.data_dir);
    if File::create(settings.data_dir.join("probe")).is_ok() {
        eprintln!("skipping: running as root");
        return;
    }

    let mut server = settings.start(tmp.path(), "server");
    let status = server.wait_exit(Duration::from_secs(5)).await;
    assert_eq!(status.code(), Some(1));
    assert!(
        server.stderr().contains("not writable"),
        "{}",
        server.stderr()
    );
}

#[tokio::test]
async fn missing_root_credentials_fail_with_clear_message() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let vars = settings
        .vars()
        .into_iter()
        .filter(|(name, _)| *name != "BUCKETD_ROOT_ACCESS_KEY")
        .collect();

    let mut server = Bucketd::spawn(tmp.path(), "server", vars);
    let status = server.wait_exit(Duration::from_secs(5)).await;
    assert_eq!(status.code(), Some(2));
    assert!(
        server.stderr().contains("BUCKETD_ROOT_ACCESS_KEY"),
        "{}",
        server.stderr()
    );
}
