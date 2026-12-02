//! Crash-consistency load client for a running Mucket, used by `scripts/crash-test.sh`.
//!
//! Reads CRASH_ENDPOINT, CRASH_ACCESS_KEY, CRASH_SECRET_KEY and CRASH_REGION (default us-east-1)
//! from the environment. Commands:
//!   load JOURNAL [--workers N] [--seconds S]
//!       creates `crash-plain` (unversioned) and `crash-versioned` (versioning enabled) if absent,
//!       then runs N workers (default 16) for S seconds (default 600) of mixed PutObject (0 B,
//!       1 KiB, 64 KiB, 1-8 MiB), overwrites, DeleteObject, multipart uploads (2-3 parts of 5 MiB,
//!       completed or aborted) and CopyObject. A worker stops early after 3 s without a success
//!       (the server was killed). Every op appends a `start` line to JOURNAL before its first
//!       request and an `ack` line after a success response (`fail` after an error).
//!   verify JOURNAL
//!       checks the server against the journal and exits nonzero on any violation.
//!
//! Each worker owns its keys (`wNN-kM`), so the ops on one key are sequential and the journal
//! order is their order. A key's acceptable current state is the state its last acked op left,
//! or the state any op started after that ack (and never acked) would have left.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aws_sdk_s3::Client;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, VersioningConfiguration,
};
use rand::rngs::StdRng;
use rand::{Rng, RngCore, SeedableRng};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

const DEFAULT_REGION: &str = "us-east-1";
const PLAIN: &str = "crash-plain";
const VERSIONED: &str = "crash-versioned";
const BUCKETS: [&str; 2] = [PLAIN, VERSIONED];
const KEYS_PER_WORKER: usize = 4;
const PART_LEN: usize = 5 << 20;
const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;
const STALL: Duration = Duration::from_secs(3);
const VERIFY_CONCURRENCY: usize = 16;
const USAGE: &str =
    "usage: crash_load load JOURNAL [--workers N] [--seconds S] | crash_load verify JOURNAL";

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

fn var(name: &str) -> Result<String> {
    std::env::var(name).map_err(|_| format!("{name} must be set").into())
}

fn client(retries: bool) -> Result<Client> {
    let region = std::env::var("CRASH_REGION").unwrap_or_else(|_| DEFAULT_REGION.to_owned());
    let retry = if retries {
        RetryConfig::standard()
    } else {
        RetryConfig::disabled()
    };
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(var("CRASH_ENDPOINT")?)
        .region(Region::new(region))
        .credentials_provider(Credentials::new(
            var("CRASH_ACCESS_KEY")?,
            var("CRASH_SECRET_KEY")?,
            None,
            None,
            "crash",
        ))
        .retry_config(retry)
        .force_path_style(true)
        .build();
    Ok(Client::from_conf(config))
}

fn content(seed: u64, len: usize) -> Vec<u8> {
    let mut buf = vec![0; len];
    StdRng::seed_from_u64(seed).fill_bytes(&mut buf);
    buf
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn sha256(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn describe<E: ProvideErrorMetadata + Error + 'static>(e: &E) -> String {
    match e.code() {
        Some(code) => code.to_owned(),
        None => {
            let mut s = format!("{}", DisplayErrorContext(e));
            s.truncate(200);
            s
        }
    }
}

#[derive(Serialize, Deserialize, Default, Clone)]
struct Rec {
    ev: String,
    id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    op: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bucket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    src: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    version_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    err: Option<String>,
}

struct Journal(Mutex<File>);

impl Journal {
    fn open(path: &str) -> Result<Journal> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Journal(Mutex::new(file)))
    }

    fn write(&self, rec: &Rec) {
        let mut line = serde_json::to_string(rec).expect("journal record serializes");
        line.push('\n');
        let mut file = self.0.lock().expect("journal lock");
        file.write_all(line.as_bytes()).expect("journal write");
        file.flush().expect("journal flush");
    }

    fn start(&self, id: &str, op: &str, bucket: &str, key: &str) -> Rec {
        Rec {
            ev: "start".into(),
            id: id.into(),
            op: Some(op.into()),
            bucket: Some(bucket.into()),
            key: Some(key.into()),
            ..Rec::default()
        }
    }

    fn ack(&self, id: &str, etag: Option<&str>, version_id: Option<&str>) {
        self.write(&Rec {
            ev: "ack".into(),
            id: id.into(),
            etag: etag.map(str::to_owned),
            version_id: version_id.map(str::to_owned),
            ..Rec::default()
        });
    }

    fn fail(&self, id: &str, err: String) {
        self.write(&Rec {
            ev: "fail".into(),
            id: id.into(),
            err: Some(err),
            ..Rec::default()
        });
    }
}

#[derive(Clone)]
struct Known {
    etag: String,
    version_id: Option<String>,
    sha256: String,
    size: u64,
}

struct Worker {
    client: Client,
    journal: Arc<Journal>,
    run: String,
    index: usize,
    ops: u64,
    rng: StdRng,
    /// Latest acked state of this worker's plain keys in this run, for CopyObject sources.
    plain: HashMap<String, Known>,
    /// Acked versions of this worker's versioned keys in this run; version ids never change.
    versions: Vec<(String, Known)>,
}

impl Worker {
    fn next_id(&mut self) -> String {
        self.ops += 1;
        format!("{}-{:02}-{}", self.run, self.index, self.ops)
    }

    fn key(&mut self) -> String {
        format!(
            "w{:02}-k{}",
            self.index,
            self.rng.random_range(0..KEYS_PER_WORKER)
        )
    }

    fn size(&mut self) -> usize {
        match self.rng.random_range(0..100) {
            0..10 => 0,
            10..40 => KIB,
            40..80 => 64 * KIB,
            _ => self.rng.random_range(MIB..=8 * MIB),
        }
    }

    fn record(&mut self, bucket: &str, key: &str, known: Known) {
        if bucket == PLAIN {
            self.plain.insert(key.to_owned(), known);
        } else {
            self.versions.push((key.to_owned(), known));
        }
    }

    fn forget(&mut self, bucket: &str, key: &str) {
        if bucket == PLAIN {
            self.plain.remove(key);
        }
    }

    async fn step(&mut self) -> bool {
        let bucket = BUCKETS[self.rng.random_range(0..BUCKETS.len())];
        let key = self.key();
        let ok = match self.rng.random_range(0..100) {
            0..45 => self.put(bucket, &key).await,
            45..60 => self.delete(bucket, &key).await,
            60..75 => self.multipart(bucket, &key).await,
            _ => self.copy(bucket, &key).await,
        };
        if !ok {
            self.forget(bucket, &key);
        }
        ok
    }

    async fn put(&mut self, bucket: &str, key: &str) -> bool {
        let id = self.next_id();
        let size = self.size();
        let seed = self.rng.random();
        let body = content(seed, size);
        let hash = sha256(&body);
        let mut rec = self.journal.start(&id, "put", bucket, key);
        rec.size = Some(size as u64);
        rec.sha256 = Some(hash.clone());
        rec.seed = Some(seed);
        self.journal.write(&rec);
        let res = self
            .client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(body))
            .send()
            .await;
        match res {
            Ok(out) => {
                self.journal.ack(&id, out.e_tag(), out.version_id());
                let known = Known {
                    etag: out.e_tag().unwrap_or_default().to_owned(),
                    version_id: out.version_id().map(str::to_owned),
                    sha256: hash,
                    size: size as u64,
                };
                self.record(bucket, key, known);
                true
            }
            Err(e) => {
                self.journal.fail(&id, describe(&e));
                false
            }
        }
    }

    async fn delete(&mut self, bucket: &str, key: &str) -> bool {
        let id = self.next_id();
        self.journal
            .write(&self.journal.start(&id, "delete", bucket, key));
        match self
            .client
            .delete_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await
        {
            Ok(out) => {
                self.journal.ack(&id, None, out.version_id());
                self.plain.remove(key);
                true
            }
            Err(e) => {
                self.journal.fail(&id, describe(&e));
                false
            }
        }
    }

    async fn copy(&mut self, bucket: &str, key: &str) -> bool {
        let source = if bucket == PLAIN {
            let candidates: Vec<(String, Known)> = self
                .plain
                .iter()
                .filter(|(k, _)| *k != key)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            if candidates.is_empty() {
                None
            } else {
                let (src, known) = candidates[self.rng.random_range(0..candidates.len())].clone();
                Some((format!("{bucket}/{src}"), known))
            }
        } else {
            let candidates: Vec<&(String, Known)> =
                self.versions.iter().filter(|(k, _)| k != key).collect();
            if candidates.is_empty() {
                None
            } else {
                let (src, known) = candidates[self.rng.random_range(0..candidates.len())].clone();
                let vid = known.version_id.clone().unwrap_or_default();
                Some((format!("{bucket}/{src}?versionId={vid}"), known))
            }
        };
        let Some((copy_source, known)) = source else {
            return self.put(bucket, key).await;
        };
        let id = self.next_id();
        let mut rec = self.journal.start(&id, "copy", bucket, key);
        rec.size = Some(known.size);
        rec.sha256 = Some(known.sha256.clone());
        rec.src = Some(copy_source.clone());
        self.journal.write(&rec);
        let mut request = self
            .client
            .copy_object()
            .bucket(bucket)
            .key(key)
            .copy_source(&copy_source);
        if bucket == PLAIN {
            request = request.copy_source_if_match(&known.etag);
        }
        match request.send().await {
            Ok(out) => {
                let etag = out.copy_object_result().and_then(|r| r.e_tag());
                self.journal.ack(&id, etag, out.version_id());
                let copied = Known {
                    etag: etag.unwrap_or_default().to_owned(),
                    version_id: out.version_id().map(str::to_owned),
                    ..known
                };
                self.record(bucket, key, copied);
                true
            }
            Err(e) => {
                self.journal.fail(&id, describe(&e));
                false
            }
        }
    }

    async fn multipart(&mut self, bucket: &str, key: &str) -> bool {
        let complete = self.rng.random_bool(0.7);
        let parts = self.rng.random_range(2..=3);
        let seed: u64 = self.rng.random();
        let id = self.next_id();
        let op = if complete { "mpu" } else { "mpu_abort" };
        let upload_id = match self
            .client
            .create_multipart_upload()
            .bucket(bucket)
            .key(key)
            .send()
            .await
        {
            Ok(out) => out.upload_id().unwrap_or_default().to_owned(),
            Err(e) => {
                self.journal.fail(&id, describe(&e));
                return false;
            }
        };
        let mut hasher = Sha256::new();
        let mut completed = Vec::new();
        for n in 1..=parts {
            let body = content(seed.wrapping_add(n as u64), PART_LEN);
            hasher.update(&body);
            match self
                .client
                .upload_part()
                .bucket(bucket)
                .key(key)
                .upload_id(&upload_id)
                .part_number(n)
                .body(ByteStream::from(body))
                .send()
                .await
            {
                Ok(out) => completed.push(
                    CompletedPart::builder()
                        .part_number(n)
                        .set_e_tag(out.e_tag().map(str::to_owned))
                        .build(),
                ),
                Err(e) => {
                    self.journal.fail(&id, describe(&e));
                    return false;
                }
            }
        }
        let hash = hex(&hasher.finalize());
        let size = (parts as usize * PART_LEN) as u64;
        let mut rec = self.journal.start(&id, op, bucket, key);
        rec.size = Some(size);
        rec.sha256 = Some(hash.clone());
        rec.seed = Some(seed);
        rec.src = Some(upload_id.clone());
        self.journal.write(&rec);
        if !complete {
            return match self
                .client
                .abort_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(&upload_id)
                .send()
                .await
            {
                Ok(_) => {
                    self.journal.ack(&id, None, None);
                    true
                }
                Err(e) => {
                    self.journal.fail(&id, describe(&e));
                    false
                }
            };
        }
        match self
            .client
            .complete_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(completed))
                    .build(),
            )
            .send()
            .await
        {
            Ok(out) => {
                self.journal.ack(&id, out.e_tag(), out.version_id());
                let known = Known {
                    etag: out.e_tag().unwrap_or_default().to_owned(),
                    version_id: out.version_id().map(str::to_owned),
                    sha256: hash,
                    size,
                };
                self.record(bucket, key, known);
                true
            }
            Err(e) => {
                self.journal.fail(&id, describe(&e));
                false
            }
        }
    }
}

async fn ensure_buckets(client: &Client) -> Result<()> {
    for bucket in BUCKETS {
        match client.create_bucket().bucket(bucket).send().await {
            Ok(_) => println!("created bucket {bucket}"),
            Err(e) if e.code() == Some("BucketAlreadyOwnedByYou") => {}
            Err(e) => return Err(format!("CreateBucket {bucket}: {}", describe(&e)).into()),
        }
    }
    client
        .put_bucket_versioning()
        .bucket(VERSIONED)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send()
        .await
        .map_err(|e| format!("PutBucketVersioning {VERSIONED}: {}", describe(&e)))?;
    Ok(())
}

async fn load(journal: &str, workers: usize, seconds: u64) -> Result<()> {
    let setup = client(true)?;
    ensure_buckets(&setup).await?;
    let journal = Arc::new(Journal::open(journal)?);
    let run = format!("{:08x}", rand::rng().random::<u32>());
    let deadline = Instant::now() + Duration::from_secs(seconds);
    println!("load run {run}: {workers} workers for at most {seconds}s");
    let mut tasks = JoinSet::new();
    for index in 0..workers {
        let mut worker = Worker {
            client: client(false)?,
            journal: journal.clone(),
            run: run.clone(),
            index,
            ops: 0,
            rng: StdRng::seed_from_u64(rand::rng().random()),
            plain: HashMap::new(),
            versions: Vec::new(),
        };
        tasks.spawn(async move {
            let (mut acked, mut failed) = (0u64, 0u64);
            let mut last_ok = Instant::now();
            while Instant::now() < deadline {
                if worker.step().await {
                    acked += 1;
                    last_ok = Instant::now();
                } else {
                    failed += 1;
                    if last_ok.elapsed() >= STALL {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
            (acked, failed)
        });
    }
    let (mut acked, mut failed) = (0, 0);
    while let Some(res) = tasks.join_next().await {
        let (a, f) = res?;
        acked += a;
        failed += f;
    }
    println!("load run {run} done: {acked} ops acked, {failed} failed");
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum State {
    Gone,
    Object { sha256: String, size: u64 },
}

impl std::fmt::Display for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            State::Gone => write!(f, "absent"),
            State::Object { sha256, size } => write!(f, "{size} B sha256 {}", &sha256[..16]),
        }
    }
}

#[derive(Default)]
struct KeyHistory {
    acked: Option<(String, State)>,
    pending: Vec<(String, State)>,
    started: HashSet<(String, u64)>,
    acked_versions: Vec<(String, String, State)>,
}

impl KeyHistory {
    fn allowed(&self) -> Vec<State> {
        let mut out = vec![
            self.acked
                .as_ref()
                .map(|(_, s)| s.clone())
                .unwrap_or(State::Gone),
        ];
        out.extend(self.pending.iter().map(|(_, s)| s.clone()));
        out
    }

    fn describe_allowed(&self) -> String {
        let acked = match &self.acked {
            Some((id, s)) => format!("last acked {id}: {s}"),
            None => "never acked: absent".to_owned(),
        };
        let pending: Vec<String> = self
            .pending
            .iter()
            .map(|(id, s)| format!("{id}: {s}"))
            .collect();
        format!("{acked}; unacked since: [{}]", pending.join(", "))
    }
}

struct Model {
    keys: BTreeMap<(String, String), KeyHistory>,
    acked: u64,
    started: u64,
    unacked_tail: u64,
    fails: BTreeMap<String, u64>,
}

fn read_journal(path: &str) -> Result<Model> {
    let text = std::fs::read_to_string(path)?;
    let lines: Vec<&str> = text.lines().collect();
    let mut starts: HashMap<String, Rec> = HashMap::new();
    let mut model = Model {
        keys: BTreeMap::new(),
        acked: 0,
        started: 0,
        unacked_tail: 0,
        fails: BTreeMap::new(),
    };
    for (n, line) in lines.iter().enumerate() {
        let rec: Rec = match serde_json::from_str(line) {
            Ok(r) => r,
            Err(e) if n + 1 == lines.len() => {
                println!("ignoring truncated last journal line: {e}");
                break;
            }
            Err(e) => return Err(format!("journal line {}: {e}", n + 1).into()),
        };
        match rec.ev.as_str() {
            "start" => {
                model.started += 1;
                let (Some(op), Some(bucket), Some(key)) = (&rec.op, &rec.bucket, &rec.key) else {
                    return Err(format!("journal line {}: incomplete start", n + 1).into());
                };
                let hist = model.keys.entry((bucket.clone(), key.clone())).or_default();
                if let (Some(hash), Some(size)) = (&rec.sha256, rec.size)
                    && op != "mpu_abort"
                {
                    hist.started.insert((hash.clone(), size));
                }
                if op != "mpu_abort" {
                    let state = if op == "delete" {
                        State::Gone
                    } else {
                        State::Object {
                            sha256: rec.sha256.clone().unwrap_or_default(),
                            size: rec.size.unwrap_or_default(),
                        }
                    };
                    hist.pending.push((rec.id.clone(), state));
                }
                starts.insert(rec.id.clone(), rec);
            }
            "ack" => {
                model.acked += 1;
                let start = starts.get(&rec.id).ok_or_else(|| {
                    format!("journal line {}: ack of unknown op {}", n + 1, rec.id)
                })?;
                if start.op.as_deref() == Some("mpu_abort") {
                    continue;
                }
                let hist = model
                    .keys
                    .get_mut(&(start.bucket.clone().unwrap(), start.key.clone().unwrap()))
                    .expect("start recorded the key");
                let state = hist
                    .pending
                    .iter()
                    .find(|(id, _)| *id == rec.id)
                    .map(|(_, s)| s.clone())
                    .ok_or_else(|| format!("journal line {}: ack of op {} twice", n + 1, rec.id))?;
                hist.pending.clear();
                if let Some(vid) = &rec.version_id
                    && start.bucket.as_deref() == Some(VERSIONED)
                {
                    hist.acked_versions
                        .push((rec.id.clone(), vid.clone(), state.clone()));
                }
                hist.acked = Some((rec.id.clone(), state));
            }
            "fail" => {
                *model
                    .fails
                    .entry(rec.err.clone().unwrap_or_default())
                    .or_default() += 1;
            }
            other => return Err(format!("journal line {}: unknown event {other}", n + 1).into()),
        }
    }
    model.unacked_tail = model.keys.values().map(|h| h.pending.len() as u64).sum();
    Ok(model)
}

#[derive(Debug)]
struct Fetched {
    sha256: String,
    size: u64,
    version_id: Option<String>,
}

async fn fetch(
    client: &Client,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> std::result::Result<Option<Fetched>, String> {
    let res = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .set_version_id(version_id.map(str::to_owned))
        .send()
        .await;
    let out = match res {
        Ok(out) => out,
        Err(e) if e.code() == Some("NoSuchKey") => return Ok(None),
        Err(e) => return Err(format!("GetObject: {}", describe(&e))),
    };
    let version_id = out.version_id().map(str::to_owned);
    let bytes = out
        .body
        .collect()
        .await
        .map_err(|e| format!("reading body: {e}"))?
        .into_bytes();
    Ok(Some(Fetched {
        sha256: sha256(&bytes),
        size: bytes.len() as u64,
        version_id,
    }))
}

type FetchJob = (String, String, Option<String>);

async fn fetch_all(
    client: &Client,
    jobs: Vec<FetchJob>,
) -> HashMap<FetchJob, std::result::Result<Option<Fetched>, String>> {
    let limit = Arc::new(Semaphore::new(VERIFY_CONCURRENCY));
    let mut set = JoinSet::new();
    for job in jobs {
        let client = client.clone();
        let limit = limit.clone();
        set.spawn(async move {
            let _permit = limit.acquire_owned().await.expect("semaphore open");
            let res = fetch(&client, &job.0, &job.1, job.2.as_deref()).await;
            (job, res)
        });
    }
    let mut out = HashMap::new();
    while let Some(res) = set.join_next().await {
        let (job, fetched) = res.expect("fetch task");
        out.insert(job, fetched);
    }
    out
}

#[derive(Default)]
struct Listing {
    objects: BTreeMap<String, (u64, String)>,
    versions: Vec<(String, String, u64, bool)>,
    markers: Vec<(String, String, bool)>,
}

async fn list(client: &Client, bucket: &str) -> Result<Listing> {
    let mut listing = Listing::default();
    let mut token = None;
    loop {
        let out = client
            .list_objects_v2()
            .bucket(bucket)
            .set_continuation_token(token)
            .send()
            .await
            .map_err(|e| format!("ListObjectsV2 {bucket}: {}", describe(&e)))?;
        for o in out.contents() {
            listing.objects.insert(
                o.key().unwrap_or_default().to_owned(),
                (
                    o.size().unwrap_or_default() as u64,
                    o.e_tag().unwrap_or_default().to_owned(),
                ),
            );
        }
        token = out.next_continuation_token().map(str::to_owned);
        if token.is_none() {
            break;
        }
    }
    let (mut key_marker, mut version_marker) = (None, None);
    loop {
        let out = client
            .list_object_versions()
            .bucket(bucket)
            .set_key_marker(key_marker)
            .set_version_id_marker(version_marker)
            .send()
            .await
            .map_err(|e| format!("ListObjectVersions {bucket}: {}", describe(&e)))?;
        for v in out.versions() {
            listing.versions.push((
                v.key().unwrap_or_default().to_owned(),
                v.version_id().unwrap_or_default().to_owned(),
                v.size().unwrap_or_default() as u64,
                v.is_latest().unwrap_or_default(),
            ));
        }
        for m in out.delete_markers() {
            listing.markers.push((
                m.key().unwrap_or_default().to_owned(),
                m.version_id().unwrap_or_default().to_owned(),
                m.is_latest().unwrap_or_default(),
            ));
        }
        if !out.is_truncated().unwrap_or_default() {
            break;
        }
        key_marker = out.next_key_marker().map(str::to_owned);
        version_marker = out.next_version_id_marker().map(str::to_owned);
    }
    Ok(listing)
}

async fn verify_bucket(
    client: &Client,
    bucket: &str,
    model: &Model,
    violations: &mut Vec<String>,
) -> Result<u64> {
    let listing = list(client, bucket).await?;
    let journal_keys: BTreeSet<&String> = model
        .keys
        .keys()
        .filter(|(b, _)| b == bucket)
        .map(|(_, k)| k)
        .collect();
    let all_keys: BTreeSet<String> = journal_keys
        .iter()
        .map(|k| (*k).clone())
        .chain(listing.objects.keys().cloned())
        .chain(listing.versions.iter().map(|v| v.0.clone()))
        .chain(listing.markers.iter().map(|m| m.0.clone()))
        .collect();

    let mut jobs: Vec<FetchJob> = all_keys
        .iter()
        .map(|k| (bucket.to_owned(), k.clone(), None))
        .collect();
    if bucket == VERSIONED {
        jobs.extend(
            listing
                .versions
                .iter()
                .map(|v| (bucket.to_owned(), v.0.clone(), Some(v.1.clone()))),
        );
    }
    let fetched = fetch_all(client, jobs).await;
    let mut checked = 0;

    let empty = KeyHistory::default();
    for key in &all_keys {
        let hist = model
            .keys
            .get(&(bucket.to_owned(), key.clone()))
            .unwrap_or(&empty);
        if !journal_keys.contains(key) {
            violations.push(format!(
                "{bucket}/{key}: listed but never written by the load"
            ));
        }
        let got = match &fetched[&(bucket.to_owned(), key.clone(), None)] {
            Ok(got) => got,
            Err(e) => {
                violations.push(format!("{bucket}/{key}: GET failed: {e}"));
                continue;
            }
        };
        checked += 1;
        let listed = listing.objects.get(key);
        let state = match got {
            None => State::Gone,
            Some(f) => State::Object {
                sha256: f.sha256.clone(),
                size: f.size,
            },
        };
        match (got, listed) {
            (None, Some(_)) => violations.push(format!(
                "{bucket}/{key}: listed by ListObjectsV2 but GET is 404"
            )),
            (Some(f), None) => violations.push(format!(
                "{bucket}/{key}: GET returns {} B but ListObjectsV2 omits it",
                f.size
            )),
            (Some(f), Some((size, _))) if *size != f.size => violations.push(format!(
                "{bucket}/{key}: ListObjectsV2 size {size}, GET returned {} B",
                f.size
            )),
            _ => {}
        }
        if let Some(f) = got
            && !hist.started.contains(&(f.sha256.clone(), f.size))
        {
            violations.push(format!(
                "{bucket}/{key}: GET returned {} B (sha256 {}) matching no started write",
                f.size, f.sha256
            ));
        }
        if !hist.allowed().contains(&state) {
            violations.push(format!(
                "{bucket}/{key}: current state {state}, expected one of ({})",
                hist.describe_allowed()
            ));
        }

        let latest: Vec<String> = listing
            .versions
            .iter()
            .filter(|v| &v.0 == key && v.3)
            .map(|v| v.1.clone())
            .chain(
                listing
                    .markers
                    .iter()
                    .filter(|m| &m.0 == key && m.2)
                    .map(|m| format!("marker:{}", m.1)),
            )
            .collect();
        let has_any = listing.versions.iter().any(|v| &v.0 == key)
            || listing.markers.iter().any(|m| &m.0 == key);
        if has_any && latest.len() != 1 {
            violations.push(format!(
                "{bucket}/{key}: ListObjectVersions marks {} entries latest: {latest:?}",
                latest.len()
            ));
        }
        if bucket == VERSIONED
            && let [latest] = &latest[..]
        {
            match got {
                Some(f) if f.version_id.as_deref() != Some(latest.as_str()) => {
                    violations.push(format!(
                        "{bucket}/{key}: GET returned version {:?}, ListObjectVersions latest is {latest}",
                        f.version_id
                    ))
                }
                None if !latest.starts_with("marker:") => violations.push(format!(
                    "{bucket}/{key}: GET is 404, ListObjectVersions latest is version {latest}"
                )),
                _ => {}
            }
        }
        if bucket == PLAIN && got.is_some() != has_any {
            violations.push(format!(
                "{bucket}/{key}: ListObjectVersions {} it, GET {}",
                if has_any { "lists" } else { "omits" },
                if got.is_some() { "succeeds" } else { "is 404" }
            ));
        }
    }

    if bucket == PLAIN {
        if !listing.markers.is_empty() {
            violations.push(format!(
                "{bucket}: unversioned bucket lists {} delete markers",
                listing.markers.len()
            ));
        }
        return Ok(checked);
    }

    for (key, vid, size, _) in &listing.versions {
        let hist = model
            .keys
            .get(&(bucket.to_owned(), key.clone()))
            .unwrap_or(&empty);
        match &fetched[&(bucket.to_owned(), key.clone(), Some(vid.clone()))] {
            Err(e) => violations.push(format!("{bucket}/{key}?versionId={vid}: GET failed: {e}")),
            Ok(None) => violations.push(format!(
                "{bucket}/{key}?versionId={vid}: listed version but GET is 404"
            )),
            Ok(Some(f)) => {
                checked += 1;
                if f.size != *size {
                    violations.push(format!(
                        "{bucket}/{key}?versionId={vid}: listed size {size}, GET returned {} B",
                        f.size
                    ));
                }
                if !hist.started.contains(&(f.sha256.clone(), f.size)) {
                    violations.push(format!(
                        "{bucket}/{key}?versionId={vid}: GET returned {} B (sha256 {}) matching no started write",
                        f.size, f.sha256
                    ));
                }
            }
        }
    }
    for ((_, key), hist) in model.keys.iter().filter(|((b, _), _)| b == bucket) {
        for (id, vid, state) in &hist.acked_versions {
            match state {
                State::Gone => {
                    if !listing.markers.iter().any(|m| &m.0 == key && &m.1 == vid) {
                        violations.push(format!(
                            "{bucket}/{key}: acked delete marker {vid} (op {id}) not listed"
                        ));
                    }
                }
                State::Object { sha256, size } => {
                    if !listing.versions.iter().any(|v| &v.0 == key && &v.1 == vid) {
                        violations.push(format!(
                            "{bucket}/{key}: acked version {vid} (op {id}) not listed"
                        ));
                        continue;
                    }
                    if let Ok(Some(f)) =
                        &fetched[&(bucket.to_owned(), key.clone(), Some(vid.clone()))]
                        && (&f.sha256 != sha256 || f.size != *size)
                    {
                        violations.push(format!(
                            "{bucket}/{key}?versionId={vid}: acked {size} B sha256 {sha256} (op {id}), GET returned {} B sha256 {}",
                            f.size, f.sha256
                        ));
                    }
                }
            }
        }
    }
    Ok(checked)
}

async fn verify_uploads(
    client: &Client,
    bucket: &str,
    violations: &mut Vec<String>,
) -> Result<u64> {
    let mut uploads = Vec::new();
    let (mut key_marker, mut id_marker) = (None, None);
    loop {
        let out = client
            .list_multipart_uploads()
            .bucket(bucket)
            .set_key_marker(key_marker)
            .set_upload_id_marker(id_marker)
            .send()
            .await
            .map_err(|e| format!("ListMultipartUploads {bucket}: {}", describe(&e)))?;
        for u in out.uploads() {
            uploads.push((
                u.key().unwrap_or_default().to_owned(),
                u.upload_id().unwrap_or_default().to_owned(),
            ));
        }
        if !out.is_truncated().unwrap_or_default() {
            break;
        }
        key_marker = out.next_key_marker().map(str::to_owned);
        id_marker = out.next_upload_id_marker().map(str::to_owned);
    }
    for (key, upload_id) in &uploads {
        if let Err(e) = client
            .abort_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .send()
            .await
        {
            violations.push(format!(
                "{bucket}/{key}: AbortMultipartUpload {upload_id}: {}",
                describe(&e)
            ));
        }
    }
    let left = client
        .list_multipart_uploads()
        .bucket(bucket)
        .send()
        .await
        .map_err(|e| format!("ListMultipartUploads {bucket}: {}", describe(&e)))?;
    if !left.uploads().is_empty() {
        violations.push(format!(
            "{bucket}: {} multipart uploads still listed after aborting all",
            left.uploads().len()
        ));
    }
    Ok(uploads.len() as u64)
}

async fn verify(journal: &str) -> Result<bool> {
    let model = read_journal(journal)?;
    let client = client(true)?;
    let mut violations = Vec::new();
    let mut checked = 0;
    let mut aborted = 0;
    for bucket in BUCKETS {
        checked += verify_bucket(&client, bucket, &model, &mut violations).await?;
        aborted += verify_uploads(&client, bucket, &mut violations).await?;
    }
    let pending_ops: u64 = model.started - model.acked;
    println!(
        "journal: {} ops started, {} acked, {} never acked ({} of them after their key's last ack)",
        model.started, model.acked, pending_ops, model.unacked_tail
    );
    for (err, n) in &model.fails {
        println!("  failed op error {n}x: {err}");
    }
    println!(
        "checked {checked} objects and versions; aborted {aborted} in-progress multipart uploads"
    );
    if violations.is_empty() {
        println!("verified {} acked ops", model.acked);
        Ok(true)
    } else {
        for v in &violations {
            println!("VIOLATION {v}");
        }
        println!("{} violations", violations.len());
        Ok(false)
    }
}

fn flag(args: &[String], name: &str, default: u64) -> Result<u64> {
    match args.iter().position(|a| a == name) {
        None => Ok(default),
        Some(i) => Ok(args
            .get(i + 1)
            .ok_or_else(|| format!("{name} needs a value"))?
            .parse()?),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let res = match args.first().map(String::as_str) {
        Some("load") if args.len() >= 2 => {
            let run = || -> Result<(u64, u64)> {
                Ok((
                    flag(&args, "--workers", 16)?,
                    flag(&args, "--seconds", 600)?,
                ))
            };
            match run() {
                Ok((workers, seconds)) => load(&args[1], workers as usize, seconds)
                    .await
                    .map(|()| true),
                Err(e) => Err(e),
            }
        }
        Some("verify") if args.len() == 2 => verify(&args[1]).await,
        _ => Err(USAGE.into()),
    };
    match res {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
