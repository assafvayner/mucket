mod common;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use aws_sdk_s3::Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, VersioningConfiguration,
};
use common::Mucket;
use md5::{Digest as _, Md5};
use mucket_store::{Store, StoreOptions};
use nix::sys::signal::Signal;
use tokio::io::AsyncWriteExt as _;

const ACCESS_KEY: &str = "versioningkey";
const SECRET_KEY: &str = "versioningsecret";
const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;
const BODY: usize = 64 * KIB;
const CHURN_KEYS: [&str; 4] = ["c0", "c1", "c2", "c3"];
/// Written only by one sequential PUT-only task, so the Suspended check always applies to it.
const SOLO_KEY: &str = "solo";
const CHURN_TASKS: usize = 8;
const CHURN_ACKED_BEFORE_KILL: usize = 200;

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
            ("MUCKET_DATA_DIR", self.data_dir.display().to_string()),
            ("MUCKET_REGION", self.region.to_owned()),
            ("MUCKET_ROOT_ACCESS_KEY", self.access_key.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", self.secret_key.to_owned()),
        ]
    }

    fn start(&self, logs: &Path, name: &str) -> Mucket {
        Mucket::spawn(logs, name, self.vars())
    }

    fn client(&self, server: &Mucket) -> Client {
        common::client(server.addr, self.region, self.access_key, self.secret_key)
    }
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn md5_hex(parts: &[&[u8]]) -> String {
    let mut h = Md5::new();
    for p in parts {
        h.update(p);
    }
    hex(&h.finalize())
}

fn blob_files(data_dir: &Path) -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for e in entries {
            let e = e.unwrap();
            let ft = e.file_type().unwrap();
            if ft.is_dir() {
                walk(&e.path(), out);
            } else if ft.is_file() {
                out.push(e.path());
            }
        }
    }
    let mut out = Vec::new();
    walk(&data_dir.join("blobs"), &mut out);
    out
}

fn age_blobs(data_dir: &Path, by: Duration) {
    let aged = SystemTime::now() - by;
    for f in blob_files(data_dir) {
        File::options()
            .write(true)
            .open(&f)
            .unwrap()
            .set_modified(aged)
            .unwrap();
    }
}

async fn violations(data_dir: &Path) -> u64 {
    let store = Store::open(data_dir, StoreOptions::default()).unwrap();
    store.version_invariant_violations().await.unwrap()
}

async fn restart(
    settings: &Settings,
    mut old: Mucket,
    stop: Signal,
    logs: &Path,
    name: &str,
) -> Mucket {
    old.signal(stop);
    let status = old.wait_exit(Duration::from_secs(10)).await;
    match stop {
        Signal::SIGKILL => assert_eq!(status.signal(), Some(Signal::SIGKILL as i32)),
        _ => assert_eq!(status.code(), Some(0), "{}", old.stderr()),
    }
    drop(old);
    let mut new = settings.start(logs, name);
    new.wait_healthy().await;
    new
}

async fn kill(mut server: Mucket) {
    server.signal(Signal::SIGKILL);
    let status = server.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.signal(), Some(Signal::SIGKILL as i32));
}

async fn shut_down(mut server: Mucket) {
    server.signal(Signal::SIGTERM);
    let status = server.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(0), "{}", server.stderr());
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Entry {
    key: String,
    version_id: String,
    is_latest: bool,
    is_delete_marker: bool,
    etag: Option<String>,
    size: Option<i64>,
}

impl Entry {
    fn version(key: &str, version_id: &str, is_latest: bool, body: &[u8]) -> Entry {
        Entry {
            key: key.to_owned(),
            version_id: version_id.to_owned(),
            is_latest,
            is_delete_marker: false,
            etag: Some(format!("\"{}\"", md5_hex(&[body]))),
            size: Some(body.len() as i64),
        }
    }

    fn marker(key: &str, version_id: &str, is_latest: bool) -> Entry {
        Entry {
            key: key.to_owned(),
            version_id: version_id.to_owned(),
            is_latest,
            is_delete_marker: true,
            etag: None,
            size: None,
        }
    }
}

fn sorted(mut entries: Vec<Entry>) -> Vec<Entry> {
    entries.sort();
    entries
}

/// Every page of `ListObjectVersions`, in response order (each page's versions, then its markers).
async fn listing(client: &Client, bucket: &str) -> Vec<Entry> {
    let mut out = Vec::new();
    let (mut key_marker, mut version_id_marker) = (None, None);
    loop {
        let page = client
            .list_object_versions()
            .bucket(bucket)
            .max_keys(3)
            .set_key_marker(key_marker.clone())
            .set_version_id_marker(version_id_marker.clone())
            .send()
            .await
            .unwrap();
        for v in page.versions() {
            out.push(Entry {
                key: v.key().unwrap().to_owned(),
                version_id: v.version_id().unwrap().to_owned(),
                is_latest: v.is_latest().unwrap(),
                is_delete_marker: false,
                etag: v.e_tag().map(str::to_owned),
                size: v.size(),
            });
        }
        for m in page.delete_markers() {
            out.push(Entry::marker(
                m.key().unwrap(),
                m.version_id().unwrap(),
                m.is_latest().unwrap(),
            ));
        }
        if !page.is_truncated().unwrap_or(false) {
            return out;
        }
        let next = (
            page.next_key_marker().map(str::to_owned),
            page.next_version_id_marker().map(str::to_owned),
        );
        assert_ne!(
            next,
            (key_marker, version_id_marker),
            "{bucket}: listing does not advance: {out:?}"
        );
        (key_marker, version_id_marker) = next;
    }
}

async fn entries(client: &Client, bucket: &str) -> Vec<Entry> {
    sorted(listing(client, bucket).await)
}

async fn set_versioning(client: &Client, bucket: &str, status: BucketVersioningStatus) {
    client
        .put_bucket_versioning()
        .bucket(bucket)
        .versioning_configuration(VersioningConfiguration::builder().status(status).build())
        .send()
        .await
        .unwrap();
}

async fn enable(client: &Client, bucket: &str) {
    set_versioning(client, bucket, BucketVersioningStatus::Enabled).await;
}

async fn suspend(client: &Client, bucket: &str) {
    set_versioning(client, bucket, BucketVersioningStatus::Suspended).await;
}

async fn versioning(client: &Client, bucket: &str) -> Option<BucketVersioningStatus> {
    client
        .get_bucket_versioning()
        .bucket(bucket)
        .send()
        .await
        .unwrap()
        .status()
        .cloned()
}

async fn create(client: &Client, bucket: &str) {
    client.create_bucket().bucket(bucket).send().await.unwrap();
}

async fn put(client: &Client, bucket: &str, key: &str, body: &[u8]) -> String {
    client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(body.to_vec()))
        .send()
        .await
        .unwrap()
        .version_id()
        .unwrap_or("null")
        .to_owned()
}

/// Simple DELETE: the delete marker's version id.
async fn delete(client: &Client, bucket: &str, key: &str) -> String {
    let out = client
        .delete_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap();
    assert_eq!(out.delete_marker(), Some(true));
    out.version_id().unwrap().to_owned()
}

async fn delete_version(client: &Client, bucket: &str, key: &str, version_id: &str) {
    client
        .delete_object()
        .bucket(bucket)
        .key(key)
        .version_id(version_id)
        .send()
        .await
        .unwrap();
}

async fn body_md5(client: &Client, bucket: &str, key: &str, version_id: &str) -> String {
    let out = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .version_id(version_id)
        .send()
        .await
        .unwrap_or_else(|e| panic!("GET {bucket}/{key}?versionId={version_id}: {e:?}"));
    let body = out.body.collect().await.unwrap().to_vec();
    md5_hex(&[&body])
}

async fn latest_md5(client: &Client, bucket: &str, key: &str) -> String {
    let out = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap();
    md5_hex(&[&out.body.collect().await.unwrap().to_vec()])
}

/// The error code of a GET, which must fail.
async fn get_error(client: &Client, bucket: &str, key: &str, version_id: Option<&str>) -> String {
    let err = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .set_version_id(version_id.map(str::to_owned))
        .send()
        .await
        .unwrap_err();
    err.code()
        .unwrap_or_else(|| panic!("no error code: {err:?}"))
        .to_owned()
}

async fn upload_part(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    n: i32,
    body: &[u8],
) -> String {
    client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .part_number(n)
        .body(ByteStream::from(body.to_vec()))
        .send()
        .await
        .unwrap()
        .e_tag()
        .unwrap()
        .to_owned()
}

/// (ETag, version id) of the completed upload.
async fn complete(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: &[(i32, &str)],
) -> (String, String) {
    let parts = parts
        .iter()
        .map(|(n, e)| CompletedPart::builder().part_number(*n).e_tag(*e).build())
        .collect();
    let out = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
        .send()
        .await
        .unwrap();
    (
        out.e_tag().unwrap().to_owned(),
        out.version_id().unwrap().to_owned(),
    )
}

/// A completed two-part upload of `p1 ‖ p2` on `key`: (upload id, part ETags, ETag, version id).
async fn multipart(
    client: &Client,
    bucket: &str,
    key: &str,
    p1: &[u8],
    p2: &[u8],
) -> (String, [String; 2], String, String) {
    let id = client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned();
    let e1 = upload_part(client, bucket, key, &id, 1, p1).await;
    let e2 = upload_part(client, bucket, key, &id, 2, p2).await;
    let (etag, version_id) = complete(client, bucket, key, &id, &[(1, &e1), (2, &e2)]).await;
    (id, [e1, e2], etag, version_id)
}

async fn versions_survive_restart(stop: Signal) {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let bodies: Vec<Vec<u8>> = (1..=6).map(|seed| pattern(BODY, seed)).collect();

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    create(&client, "ver").await;
    enable(&client, "ver").await;
    let v1 = put(&client, "ver", "k", &bodies[0]).await;
    let v2 = put(&client, "ver", "k", &bodies[1]).await;
    let marker = delete(&client, "ver", "k").await;
    let w1 = put(&client, "ver", "k2", &bodies[2]).await;
    create(&client, "pre").await;
    assert_eq!(put(&client, "pre", "n", &bodies[3]).await, "null");
    enable(&client, "pre").await;
    let p1 = put(&client, "pre", "n", &bodies[4]).await;

    let expected_ver = sorted(vec![
        Entry::marker("k", &marker, true),
        Entry::version("k", &v2, false, &bodies[1]),
        Entry::version("k", &v1, false, &bodies[0]),
        Entry::version("k2", &w1, true, &bodies[2]),
    ]);
    let expected_pre = sorted(vec![
        Entry::version("n", &p1, true, &bodies[4]),
        Entry::version("n", "null", false, &bodies[3]),
    ]);
    let before = [listing(&client, "ver").await, listing(&client, "pre").await];
    assert_eq!(sorted(before[0].clone()), expected_ver);
    assert_eq!(sorted(before[1].clone()), expected_pre);
    drop(client);

    let second = restart(&settings, first, stop, tmp.path(), "second").await;
    let client = settings.client(&second);
    for bucket in ["ver", "pre"] {
        assert_eq!(
            versioning(&client, bucket).await,
            Some(BucketVersioningStatus::Enabled)
        );
    }
    let after = [listing(&client, "ver").await, listing(&client, "pre").await];
    assert_eq!(after, before);

    let put_bodies = [
        ("ver", "k", v1.as_str(), &bodies[0]),
        ("ver", "k", &v2, &bodies[1]),
        ("ver", "k2", &w1, &bodies[2]),
        ("pre", "n", "null", &bodies[3]),
        ("pre", "n", &p1, &bodies[4]),
    ];
    for (bucket, key, id, body) in put_bodies {
        assert_eq!(body_md5(&client, bucket, key, id).await, md5_hex(&[body]));
    }
    assert_eq!(get_error(&client, "ver", "k", None).await, "NoSuchKey");

    delete_version(&client, "ver", "k", &marker).await;
    assert_eq!(
        latest_md5(&client, "ver", "k").await,
        md5_hex(&[&bodies[1]])
    );
    let v3 = put(&client, "ver", "k", &bodies[5]).await;
    assert!(
        before.iter().flatten().all(|e| e.version_id != v3),
        "reused version id {v3}"
    );
    assert_eq!(
        entries(&client, "ver").await,
        sorted(vec![
            Entry::version("k", &v3, true, &bodies[5]),
            Entry::version("k", &v2, false, &bodies[1]),
            Entry::version("k", &v1, false, &bodies[0]),
            Entry::version("k2", &w1, true, &bodies[2]),
        ])
    );
    drop(client);

    shut_down(second).await;
    assert_eq!(violations(&settings.data_dir).await, 0);
}

#[tokio::test]
async fn versions_survive_sigkill() {
    versions_survive_restart(Signal::SIGKILL).await;
}

#[tokio::test]
async fn versions_survive_sigterm() {
    versions_survive_restart(Signal::SIGTERM).await;
}

#[tokio::test]
async fn suspended_null_replacement_survives_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (a, b, c) = (pattern(BODY, 1), pattern(BODY, 2), pattern(BODY, 3));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    create(&client, "sus").await;
    enable(&client, "sus").await;
    let va = put(&client, "sus", "k", &a).await;
    suspend(&client, "sus").await;
    assert_eq!(put(&client, "sus", "k", &b).await, "null");
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let client = settings.client(&second);
    assert_eq!(
        versioning(&client, "sus").await,
        Some(BucketVersioningStatus::Suspended)
    );
    assert_eq!(
        entries(&client, "sus").await,
        sorted(vec![
            Entry::version("k", "null", true, &b),
            Entry::version("k", &va, false, &a),
        ])
    );
    assert_eq!(put(&client, "sus", "k", &c).await, "null");
    assert_eq!(
        entries(&client, "sus").await,
        sorted(vec![
            Entry::version("k", "null", true, &c),
            Entry::version("k", &va, false, &a),
        ])
    );
    assert_eq!(body_md5(&client, "sus", "k", "null").await, md5_hex(&[&c]));
    assert_eq!(body_md5(&client, "sus", "k", &va).await, md5_hex(&[&a]));
    assert_eq!(blob_files(&settings.data_dir).len(), 2);

    assert_eq!(delete(&client, "sus", "k").await, "null");
    let expected = sorted(vec![
        Entry::marker("k", "null", true),
        Entry::version("k", &va, false, &a),
    ]);
    assert_eq!(entries(&client, "sus").await, expected);
    assert_eq!(blob_files(&settings.data_dir).len(), 1);
    drop(client);

    let third = restart(&settings, second, Signal::SIGKILL, tmp.path(), "third").await;
    let client = settings.client(&third);
    assert_eq!(entries(&client, "sus").await, expected);
    assert_eq!(get_error(&client, "sus", "k", None).await, "NoSuchKey");
    assert_eq!(blob_files(&settings.data_dir).len(), 1);
    drop(client);

    shut_down(third).await;
    assert_eq!(violations(&settings.data_dir).await, 0);
}

#[tokio::test]
async fn permanent_delete_survives_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let bodies: Vec<Vec<u8>> = (1..=3).map(|seed| pattern(BODY, seed)).collect();

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    create(&client, "perm").await;
    enable(&client, "perm").await;
    let mut ids = Vec::new();
    for body in &bodies {
        ids.push(put(&client, "perm", "k", body).await);
    }
    delete_version(&client, "perm", "k", &ids[2]).await;
    delete_version(&client, "perm", "k", &ids[0]).await;
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let client = settings.client(&second);
    assert_eq!(
        entries(&client, "perm").await,
        [Entry::version("k", &ids[1], true, &bodies[1])]
    );
    assert_eq!(
        latest_md5(&client, "perm", "k").await,
        md5_hex(&[&bodies[1]])
    );
    for gone in [&ids[0], &ids[2]] {
        assert_eq!(
            get_error(&client, "perm", "k", Some(gone)).await,
            "NoSuchVersion"
        );
    }
    assert_eq!(blob_files(&settings.data_dir).len(), 1);
    drop(client);

    shut_down(second).await;
    assert_eq!(violations(&settings.data_dir).await, 0);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OpKind {
    Put,
    Delete,
    DeleteVersion,
}

/// One churn request: `start` and `end` are ticks of the log's clock, taken just before the
/// request is sent and just after its response was read. `end` is `None` for a request that never
/// got a successful response (in flight at the kill).
#[derive(Debug)]
struct Op {
    bucket: &'static str,
    key: &'static str,
    kind: OpKind,
    target: Option<String>,
    start: u64,
    end: Option<u64>,
    version_id: Option<String>,
}

#[derive(Debug, Default)]
struct OpLog {
    clock: u64,
    ops: Vec<Op>,
}

impl OpLog {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn begin(
        log: &Mutex<OpLog>,
        bucket: &'static str,
        key: &'static str,
        kind: OpKind,
        target: Option<String>,
    ) -> usize {
        let mut log = log.lock().unwrap();
        let start = log.tick();
        log.ops.push(Op {
            bucket,
            key,
            kind,
            target,
            start,
            end: None,
            version_id: None,
        });
        log.ops.len() - 1
    }

    fn ack(log: &Mutex<OpLog>, i: usize, version_id: Option<&str>) {
        let mut log = log.lock().unwrap();
        let end = log.tick();
        let op = &mut log.ops[i];
        op.end = Some(end);
        op.version_id = version_id.map(str::to_owned);
    }

    fn acked(&self) -> usize {
        self.ops.iter().filter(|o| o.end.is_some()).count()
    }
}

async fn churn(
    client: Client,
    bucket: &'static str,
    killed: Arc<AtomicBool>,
    log: Arc<Mutex<OpLog>>,
) {
    let versioned = bucket == "churn-e";
    loop {
        let key = CHURN_KEYS[rand::random_range(0..CHURN_KEYS.len())];
        let kind = match rand::random_range(0..if versioned { 3 } else { 2 }) {
            0 => OpKind::Put,
            1 => OpKind::Delete,
            _ => OpKind::DeleteVersion,
        };
        let result = match kind {
            OpKind::Put => {
                let body = pattern(BODY, rand::random());
                let i = OpLog::begin(&log, bucket, key, kind, None);
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from(body))
                    .send()
                    .await
                    .map(|out| OpLog::ack(&log, i, out.version_id()))
                    .map_err(|e| format!("{e:?}"))
            }
            OpKind::Delete => {
                let i = OpLog::begin(&log, bucket, key, kind, None);
                client
                    .delete_object()
                    .bucket(bucket)
                    .key(key)
                    .send()
                    .await
                    .map(|out| OpLog::ack(&log, i, out.version_id()))
                    .map_err(|e| format!("{e:?}"))
            }
            OpKind::DeleteVersion => match client
                .list_object_versions()
                .bucket(bucket)
                .prefix(key)
                .send()
                .await
            {
                Ok(page) => {
                    let mut ids: Vec<(bool, String)> = page
                        .versions()
                        .iter()
                        .map(|v| (v.is_latest(), v.version_id()))
                        .chain(
                            page.delete_markers()
                                .iter()
                                .map(|m| (m.is_latest(), m.version_id())),
                        )
                        .map(|(latest, id)| (latest == Some(true), id.unwrap().to_owned()))
                        .collect();
                    ids.sort_by_key(|(latest, _)| !latest);
                    if ids.is_empty() {
                        Ok(())
                    } else {
                        let pick = if rand::random() {
                            0
                        } else {
                            rand::random_range(0..ids.len())
                        };
                        let target = ids.swap_remove(pick).1;
                        let i = OpLog::begin(&log, bucket, key, kind, Some(target.clone()));
                        client
                            .delete_object()
                            .bucket(bucket)
                            .key(key)
                            .version_id(target)
                            .send()
                            .await
                            .map(|out| OpLog::ack(&log, i, out.version_id()))
                            .map_err(|e| format!("{e:?}"))
                    }
                }
                Err(e) => Err(format!("{e:?}")),
            },
        };
        match result {
            Ok(()) => {}
            Err(_) if killed.load(Ordering::SeqCst) => return,
            Err(e) => panic!("{bucket}/{key} {kind:?} failed before the kill: {e}"),
        }
    }
}

/// PUTs `key` one at a time until the kill.
async fn put_only(
    client: Client,
    bucket: &'static str,
    key: &'static str,
    killed: Arc<AtomicBool>,
    log: Arc<Mutex<OpLog>>,
) {
    loop {
        let i = OpLog::begin(&log, bucket, key, OpKind::Put, None);
        let result = client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(pattern(BODY, rand::random())))
            .send()
            .await;
        match result {
            Ok(out) => OpLog::ack(&log, i, out.version_id()),
            Err(_) if killed.load(Ordering::SeqCst) => return,
            Err(e) => panic!("{bucket}/{key} PUT failed before the kill: {e:?}"),
        }
    }
}

/// Enabled bucket: every acknowledged PUT and delete marker is listed unless a delete by version
/// id (acknowledged or in flight) targeted it; no version acknowledged as deleted is listed.
/// Returns the number of acknowledged writes checked.
fn assert_acked_enabled(log: &OpLog, bucket: &str, listed: &[Entry]) -> usize {
    let ops: Vec<&Op> = log.ops.iter().filter(|o| o.bucket == bucket).collect();
    let listed: HashSet<(&str, &str)> = listed
        .iter()
        .map(|e| (e.key.as_str(), e.version_id.as_str()))
        .collect();
    let targeted: HashSet<&str> = ops.iter().filter_map(|o| o.target.as_deref()).collect();
    let mut checked = 0;
    for op in &ops {
        let Some(_) = op.end else { continue };
        match op.kind {
            OpKind::Put | OpKind::Delete => {
                let id = op.version_id.as_deref().unwrap();
                if !targeted.contains(id) {
                    assert!(
                        listed.contains(&(op.key, id)),
                        "acknowledged {op:?} not listed after restart"
                    );
                    checked += 1;
                }
            }
            OpKind::DeleteVersion => {
                let id = op.target.as_deref().unwrap();
                assert!(
                    !listed.contains(&(op.key, id)),
                    "acknowledged {op:?} undone by restart"
                );
                checked += 1;
            }
        }
    }
    checked
}

/// Suspended bucket: an operation is superseded when an acknowledged operation on the same key
/// started after it was acknowledged; the key's latest entry after restart comes from one of the
/// operations that are not (acknowledged or in flight). When those all have the same kind, the
/// latest entry is a `null` version (PUT) or a `null` delete marker (DELETE). Returns the number
/// of keys checked.
fn assert_acked_suspended(log: &OpLog, bucket: &str, listed: &[Entry]) -> usize {
    let mut checked = 0;
    for key in CHURN_KEYS.into_iter().chain([SOLO_KEY]) {
        let ops: Vec<&Op> = log
            .ops
            .iter()
            .filter(|o| o.bucket == bucket && o.key == key)
            .collect();
        let superseded = |o: &Op| {
            o.end
                .is_some_and(|end| ops.iter().any(|a| a.end.is_some() && a.start > end))
        };
        let candidates: Vec<&&Op> = ops.iter().filter(|o| !superseded(o)).collect();
        let Some(first) = candidates.first() else {
            continue;
        };
        if candidates.iter().any(|o| o.kind != first.kind) {
            continue;
        }
        let latest: Vec<&Entry> = listed
            .iter()
            .filter(|e| e.key == key && e.is_latest)
            .collect();
        assert_eq!(latest.len(), 1, "{bucket}/{key}: {listed:?}");
        assert_eq!(
            latest[0].version_id, "null",
            "{candidates:?} {:?}",
            latest[0]
        );
        assert_eq!(
            latest[0].is_delete_marker,
            first.kind == OpKind::Delete,
            "last writers {candidates:?}, latest after restart {:?}",
            latest[0]
        );
        checked += 1;
    }
    checked
}

/// Checks every listed version of `bucket` against its blob and the version invariant as the
/// listing shows it; returns the number of non-marker entries.
async fn assert_consistent(client: &Client, bucket: &str) -> usize {
    let listed = entries(client, bucket).await;
    let mut per_key: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    let mut objects = 0;
    for e in &listed {
        let (latest, nulls) = per_key.entry(&e.key).or_default();
        *latest += usize::from(e.is_latest);
        *nulls += usize::from(e.version_id == "null");
        if e.is_delete_marker {
            continue;
        }
        objects += 1;
        let out = client
            .get_object()
            .bucket(bucket)
            .key(&e.key)
            .version_id(&e.version_id)
            .send()
            .await
            .unwrap_or_else(|err| panic!("{bucket} {e:?} listed but unreadable: {err:?}"));
        assert_eq!(out.content_length(), e.size, "{bucket} {e:?}");
        let body = out.body.collect().await.unwrap().to_vec();
        assert_eq!(
            Some(format!("\"{}\"", md5_hex(&[&body]))),
            e.etag,
            "{bucket} {e:?}"
        );
    }
    for (key, (latest, nulls)) in per_key {
        assert_eq!(latest, 1, "{bucket}/{key}: {listed:?}");
        assert!(nulls <= 1, "{bucket}/{key}: {listed:?}");
    }
    objects
}

#[tokio::test]
async fn sigkill_during_version_churn_leaves_no_dangling_row() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    create(&client, "churn-e").await;
    enable(&client, "churn-e").await;
    create(&client, "churn-s").await;
    enable(&client, "churn-s").await;
    for (i, key) in CHURN_KEYS.iter().enumerate() {
        put(&client, "churn-s", key, &pattern(BODY, i as u8)).await;
    }
    suspend(&client, "churn-s").await;

    let killed = Arc::new(AtomicBool::new(false));
    let log = Arc::new(Mutex::new(OpLog::default()));
    let solo = OpLog::begin(&log, "churn-s", SOLO_KEY, OpKind::Put, None);
    let id = put(&client, "churn-s", SOLO_KEY, &pattern(BODY, 0xa5)).await;
    OpLog::ack(&log, solo, Some(&id));
    let mut tasks: Vec<_> = (0..CHURN_TASKS)
        .map(|i| {
            let bucket = if i % 2 == 0 { "churn-e" } else { "churn-s" };
            tokio::spawn(churn(client.clone(), bucket, killed.clone(), log.clone()))
        })
        .collect();
    tasks.push(tokio::spawn(put_only(
        client.clone(),
        "churn-s",
        SOLO_KEY,
        killed.clone(),
        log.clone(),
    )));
    let deadline = Instant::now() + Duration::from_secs(60);
    while log.lock().unwrap().acked() < CHURN_ACKED_BEFORE_KILL {
        assert!(Instant::now() < deadline, "churn too slow");
        if let Some(i) = tasks.iter().position(|t| t.is_finished()) {
            match tasks.swap_remove(i).await {
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                other => panic!("a churn task ended before the kill: {other:?}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    killed.store(true, Ordering::SeqCst);
    kill(first).await;
    for task in tasks {
        task.abort();
        if let Err(e) = task.await
            && e.is_panic()
        {
            std::panic::resume_unwind(e.into_panic());
        }
    }
    drop(client);
    assert_eq!(violations(&settings.data_dir).await, 0);

    let mut second = settings.start(tmp.path(), "second");
    second.wait_healthy().await;
    let client = settings.client(&second);
    let mut objects = 0;
    for bucket in ["churn-e", "churn-s"] {
        objects += assert_consistent(&client, bucket).await;
    }
    let log = Arc::try_unwrap(log).unwrap().into_inner().unwrap();
    let checked = assert_acked_enabled(&log, "churn-e", &entries(&client, "churn-e").await);
    assert!(checked > 0, "no acknowledged churn-e operation checked");
    let checked = assert_acked_suspended(&log, "churn-s", &entries(&client, "churn-s").await);
    assert!(checked > 0, "no churn-s key checked");
    assert_eq!(
        versioning(&client, "churn-s").await,
        Some(BucketVersioningStatus::Suspended)
    );
    drop(client);

    shut_down(second).await;
    assert_eq!(violations(&settings.data_dir).await, 0);
    assert!(blob_files(&settings.data_dir).len() >= objects);
}

#[tokio::test]
async fn put_killed_mid_body_adds_no_version() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (b1, b2) = (pattern(BODY, 1), pattern(BODY, 2));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    create(&client, "mid").await;
    enable(&client, "mid").await;
    let v1 = put(&client, "mid", "k", &b1).await;

    let mut stream = common::begin_upload(&client, first.addr, "mid", "k", 16 * MIB).await;
    for chunk in pattern(4 * MIB, 9).chunks(256 * KIB) {
        stream.write_all(chunk).await.unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while !common::has_tmp_data(&settings.data_dir) {
        assert!(
            Instant::now() < deadline,
            "server never started writing the body"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    drop(stream);
    let leftover: Vec<_> = fs::read_dir(settings.data_dir.join("tmp"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(leftover.is_empty(), "tmp/ not emptied: {leftover:?}");
    let client = settings.client(&second);
    assert_eq!(
        entries(&client, "mid").await,
        [Entry::version("k", &v1, true, &b1)]
    );
    assert_eq!(latest_md5(&client, "mid", "k").await, md5_hex(&[&b1]));
    let v2 = put(&client, "mid", "k", &b2).await;
    assert_eq!(
        entries(&client, "mid").await,
        sorted(vec![
            Entry::version("k", &v2, true, &b2),
            Entry::version("k", &v1, false, &b1),
        ])
    );
    drop(client);

    shut_down(second).await;
    assert_eq!(violations(&settings.data_dir).await, 0);
}

#[tokio::test]
async fn startup_gc_keeps_noncurrent_version_blobs() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let bodies: Vec<Vec<u8>> = (1..=5).map(|seed| pattern(BODY, seed)).collect();
    let (p1, p2, plain) = (pattern(5 * MIB, 6), pattern(BODY, 7), pattern(BODY, 8));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    create(&client, "gcb").await;
    enable(&client, "gcb").await;
    let mut expected: HashMap<(String, String), String> = HashMap::new();
    for body in &bodies {
        let id = put(&client, "gcb", "k", body).await;
        expected.insert(("k".to_owned(), id), md5_hex(&[body]));
    }
    delete(&client, "gcb", "k").await;
    let (_, _, _, mpu) = multipart(&client, "gcb", "k2", &p1, &p2).await;
    expected.insert(("k2".to_owned(), mpu), md5_hex(&[&p1, &p2]));
    let id = put(&client, "gcb", "k2", &plain).await;
    expected.insert(("k2".to_owned(), id), md5_hex(&[&plain]));
    let before = entries(&client, "gcb").await;
    let mut kept = blob_files(&settings.data_dir);
    kept.sort();
    assert_eq!(kept.len(), 5 + 2 + 1);
    drop(client);

    kill(first).await;
    assert_eq!(violations(&settings.data_dir).await, 0);

    let prefix = kept[0].parent().unwrap();
    let orphan = prefix.join("0123456789abcdef0123456789abcdef");
    fs::write(&orphan, b"never committed").unwrap();
    age_blobs(&settings.data_dir, Duration::from_secs(2 * 3600));
    let fresh = prefix.join("fedcba9876543210fedcba9876543210");
    fs::write(&fresh, b"written within grace").unwrap();
    kept.push(fresh.clone());
    kept.sort();

    let mut second = settings.start(tmp.path(), "second");
    second.wait_healthy().await;
    let gc = second
        .wait_for_log("garbage collection finished", Duration::from_secs(10))
        .await;
    assert!(gc.contains("blobs_removed=1"), "{gc}");
    assert!(!orphan.exists(), "orphan blob survived GC: {gc}");
    assert!(fresh.exists(), "orphan within grace removed: {gc}");
    let mut remaining = blob_files(&settings.data_dir);
    remaining.sort();
    assert_eq!(remaining, kept, "{gc}");

    let client = settings.client(&second);
    let after = entries(&client, "gcb").await;
    assert_eq!(after, before);
    let objects: Vec<_> = after.iter().filter(|e| !e.is_delete_marker).collect();
    assert_eq!(objects.len(), expected.len());
    for e in objects {
        assert_eq!(
            body_md5(&client, "gcb", &e.key, &e.version_id).await,
            expected[&(e.key.clone(), e.version_id.clone())],
            "{e:?}"
        );
    }
    drop(client);

    shut_down(second).await;
    assert_eq!(violations(&settings.data_dir).await, 0);
}

#[tokio::test]
async fn completed_version_and_retry_survive_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (b1, p1, p2) = (pattern(BODY, 1), pattern(5 * MIB, 2), pattern(1, 3));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    create(&client, "cmp").await;
    enable(&client, "cmp").await;
    let v1 = put(&client, "cmp", "k", &b1).await;
    let (upload_id, [e1, e2], etag, m) = multipart(&client, "cmp", "k", &p1, &p2).await;
    let before = entries(&client, "cmp").await;
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let client = settings.client(&second);
    let mpu = Entry {
        key: "k".to_owned(),
        version_id: m.clone(),
        is_latest: true,
        is_delete_marker: false,
        etag: Some(etag.clone()),
        size: Some((p1.len() + p2.len()) as i64),
    };
    let expected = sorted(vec![mpu, Entry::version("k", &v1, false, &b1)]);
    assert_eq!(before, expected);
    assert_eq!(entries(&client, "cmp").await, expected);
    assert_eq!(
        complete(&client, "cmp", "k", &upload_id, &[(1, &e1), (2, &e2)]).await,
        (etag, m.clone())
    );
    assert_eq!(entries(&client, "cmp").await, expected);
    assert_eq!(
        body_md5(&client, "cmp", "k", &m).await,
        md5_hex(&[&p1, &p2])
    );
    drop(client);

    shut_down(second).await;
    assert_eq!(violations(&settings.data_dir).await, 0);
}
