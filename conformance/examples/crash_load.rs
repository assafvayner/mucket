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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<String>,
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

    fn fail<E: ProvideErrorMetadata + Error + 'static>(&self, id: &str, e: &E) {
        self.write(&Rec {
            ev: "fail".into(),
            id: id.into(),
            err: Some(describe(e)),
            code: e.code().map(str::to_owned),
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
                self.journal.fail(&id, &e);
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
                self.journal.fail(&id, &e);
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
                self.journal.fail(&id, &e);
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
                self.journal.fail(&id, &e);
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
                    self.journal.fail(&id, &e);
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
                    self.journal.fail(&id, &e);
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
                self.journal.fail(&id, &e);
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
            State::Object { sha256, size } => {
                write!(f, "{size} B sha256 {}", &sha256[..sha256.len().min(16)])
            }
        }
    }
}

/// The state a key is known to have reached: its last acked op, or what a clean verify saw.
struct Baseline {
    id: String,
    state: State,
    etag: Option<String>,
}

struct KnownVersion {
    id: String,
    version_id: String,
    state: State,
    etag: Option<String>,
}

#[derive(Default)]
struct KeyHistory {
    baseline: Option<Baseline>,
    pending: Vec<(String, State)>,
    started: HashSet<(String, u64)>,
    acked_versions: HashMap<String, String>,
    known_versions: Vec<KnownVersion>,
}

impl KeyHistory {
    fn allowed(&self) -> Vec<State> {
        let mut out = vec![
            self.baseline
                .as_ref()
                .map(|b| b.state.clone())
                .unwrap_or(State::Gone),
        ];
        out.extend(self.pending.iter().map(|(_, s)| s.clone()));
        out
    }

    fn describe_allowed(&self) -> String {
        let base = match &self.baseline {
            Some(b) => format!("baseline {}: {}", b.id, b.state),
            None => "never acked: absent".to_owned(),
        };
        let pending: Vec<String> = self
            .pending
            .iter()
            .map(|(id, s)| format!("{id}: {s}"))
            .collect();
        format!("{base}; unacked since: [{}]", pending.join(", "))
    }
}

#[derive(Default)]
struct Model {
    keys: BTreeMap<(String, String), KeyHistory>,
    /// Upload ids of acked CompleteMultipartUpload (`mpu`) and AbortMultipartUpload
    /// (`mpu_abort`) ops.
    finished_uploads: HashMap<String, String>,
    anomalies: Vec<String>,
    acked: u64,
    started: u64,
    fails: BTreeMap<String, u64>,
}

impl Model {
    fn unacked_tail(&self) -> usize {
        self.keys.values().map(|h| h.pending.len()).sum()
    }
}

fn state_of(rec: &Rec) -> State {
    match rec.op.as_deref() {
        Some("delete" | "gone" | "marker") => State::Gone,
        _ => State::Object {
            sha256: rec.sha256.clone().unwrap_or_default(),
            size: rec.size.unwrap_or_default(),
        },
    }
}

fn parse_journal(text: &str) -> Result<Model> {
    let lines: Vec<&str> = text.lines().collect();
    let mut starts: HashMap<String, Rec> = HashMap::new();
    let mut model = Model::default();
    for (n, line) in lines.iter().enumerate() {
        let at = n + 1;
        let rec: Rec = match serde_json::from_str(line) {
            Ok(r) => r,
            Err(e) if at == lines.len() => {
                println!("ignoring truncated last journal line: {e}");
                break;
            }
            Err(e) => return Err(format!("journal line {at}: {e}").into()),
        };
        let slot = |model: &mut Model, rec: &Rec| -> Result<(String, String)> {
            match (&rec.bucket, &rec.key) {
                (Some(b), Some(k)) => {
                    model.keys.entry((b.clone(), k.clone())).or_default();
                    Ok((b.clone(), k.clone()))
                }
                _ => Err(format!("journal line {at}: {} without bucket and key", rec.ev).into()),
            }
        };
        match rec.ev.as_str() {
            "start" => {
                model.started += 1;
                let slot = slot(&mut model, &rec)?;
                let op = rec
                    .op
                    .clone()
                    .ok_or_else(|| format!("journal line {at}: start without op"))?;
                if op != "mpu_abort" {
                    let hist = model.keys.get_mut(&slot).expect("slot exists");
                    if let (Some(hash), Some(size)) = (&rec.sha256, rec.size) {
                        hist.started.insert((hash.clone(), size));
                    }
                    hist.pending.push((rec.id.clone(), state_of(&rec)));
                }
                starts.insert(rec.id.clone(), rec);
            }
            "ack" => {
                model.acked += 1;
                let start = starts
                    .get(&rec.id)
                    .ok_or_else(|| format!("journal line {at}: ack of unknown op {}", rec.id))?;
                let op = start.op.as_deref().unwrap_or_default();
                if let ("mpu" | "mpu_abort", Some(upload_id)) = (op, &start.src) {
                    model
                        .finished_uploads
                        .insert(upload_id.clone(), op.to_owned());
                }
                if op == "mpu_abort" {
                    continue;
                }
                let slot = (start.bucket.clone().unwrap(), start.key.clone().unwrap());
                let hist = model.keys.get_mut(&slot).expect("start recorded the key");
                let state = hist
                    .pending
                    .iter()
                    .find(|(id, _)| *id == rec.id)
                    .map(|(_, s)| s.clone())
                    .ok_or_else(|| format!("journal line {at}: ack of op {} twice", rec.id))?;
                hist.pending.clear();
                if slot.0 == VERSIONED {
                    let version_id = rec
                        .version_id
                        .filter(|vid| !vid.is_empty() && vid != "null")
                        .ok_or_else(|| {
                            format!(
                                "journal line {at}: {op} ack {} without a version ID",
                                rec.id
                            )
                        })?;
                    if matches!(state, State::Object { .. })
                        && rec.etag.as_deref().is_none_or(str::is_empty)
                    {
                        return Err(format!(
                            "journal line {at}: {op} ack {} without an ETag",
                            rec.id
                        )
                        .into());
                    }
                    if let Some(first) = hist
                        .acked_versions
                        .insert(version_id.clone(), rec.id.clone())
                    {
                        return Err(format!(
                            "journal line {at}: {}/{}: version ID {version_id} ACKed by both {first} and {}",
                            slot.0, slot.1, rec.id
                        )
                        .into());
                    }
                    hist.known_versions.push(KnownVersion {
                        id: rec.id.clone(),
                        version_id,
                        state: state.clone(),
                        etag: rec.etag.clone(),
                    });
                }
                hist.baseline = Some(Baseline {
                    id: rec.id.clone(),
                    state,
                    etag: rec.etag.clone(),
                });
            }
            "fail" => {
                *model
                    .fails
                    .entry(rec.err.clone().unwrap_or_default())
                    .or_default() += 1;
                if let Some(code) = &rec.code {
                    model
                        .anomalies
                        .push(format!("op {} failed with S3 error {code}", rec.id));
                }
            }
            "observed" => {
                let slot = slot(&mut model, &rec)?;
                let hist = model.keys.get_mut(&slot).expect("slot exists");
                hist.pending.clear();
                hist.baseline = Some(Baseline {
                    id: format!("observed (line {at})"),
                    state: state_of(&rec),
                    etag: rec.etag.clone(),
                });
            }
            "observed_version" => {
                let slot = slot(&mut model, &rec)?;
                let hist = model.keys.get_mut(&slot).expect("slot exists");
                let vid = rec
                    .version_id
                    .clone()
                    .ok_or_else(|| format!("journal line {at}: observed_version without id"))?;
                if !hist.known_versions.iter().any(|v| v.version_id == vid) {
                    hist.known_versions.push(KnownVersion {
                        id: format!("observed (line {at})"),
                        version_id: vid,
                        state: state_of(&rec),
                        etag: rec.etag,
                    });
                }
            }
            other => return Err(format!("journal line {at}: unknown event {other}").into()),
        }
    }
    Ok(model)
}

#[derive(Debug, Clone, PartialEq)]
struct Fetched {
    /// None for HEAD.
    sha256: Option<String>,
    size: u64,
    etag: Option<String>,
    version_id: Option<String>,
}

type Fetch = std::result::Result<Option<Fetched>, String>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Job {
    Get(String, Option<String>),
    Head(String),
}

async fn fetch(client: &Client, bucket: &str, job: &Job) -> Fetch {
    match job {
        Job::Head(key) => match client.head_object().bucket(bucket).key(key).send().await {
            Ok(out) => Ok(Some(Fetched {
                sha256: None,
                size: out.content_length().unwrap_or_default() as u64,
                etag: out.e_tag().map(str::to_owned),
                version_id: out.version_id().map(str::to_owned),
            })),
            Err(e) if matches!(e.code(), Some("NotFound" | "NoSuchKey")) => Ok(None),
            Err(e) => Err(format!("HeadObject: {}", describe(&e))),
        },
        Job::Get(key, version_id) => {
            let res = client
                .get_object()
                .bucket(bucket)
                .key(key)
                .set_version_id(version_id.clone())
                .send()
                .await;
            let out = match res {
                Ok(out) => out,
                Err(e) if e.code() == Some("NoSuchKey") => return Ok(None),
                Err(e) => return Err(format!("GetObject: {}", describe(&e))),
            };
            let etag = out.e_tag().map(str::to_owned);
            let version_id = out.version_id().map(str::to_owned);
            let bytes = out
                .body
                .collect()
                .await
                .map_err(|e| format!("reading body: {e}"))?
                .into_bytes();
            Ok(Some(Fetched {
                sha256: Some(sha256(&bytes)),
                size: bytes.len() as u64,
                etag,
                version_id,
            }))
        }
    }
}

#[derive(Default)]
struct ListedVersion {
    key: String,
    version_id: String,
    size: u64,
    latest: bool,
}

#[derive(Default)]
struct Listing {
    objects: BTreeMap<String, (u64, String)>,
    versions: Vec<ListedVersion>,
    markers: Vec<(String, String, bool)>,
}

#[derive(Default)]
struct Observation {
    listing: Listing,
    fetched: HashMap<Job, Fetch>,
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
            listing.versions.push(ListedVersion {
                key: v.key().unwrap_or_default().to_owned(),
                version_id: v.version_id().unwrap_or_default().to_owned(),
                size: v.size().unwrap_or_default() as u64,
                latest: v.is_latest().unwrap_or_default(),
            });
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

fn bucket_keys(bucket: &str, model: &Model, listing: &Listing) -> BTreeSet<String> {
    model
        .keys
        .keys()
        .filter(|(b, _)| b == bucket)
        .map(|(_, k)| k.clone())
        .chain(listing.objects.keys().cloned())
        .chain(listing.versions.iter().map(|v| v.key.clone()))
        .chain(listing.markers.iter().map(|m| m.0.clone()))
        .collect()
}

async fn observe(client: &Client, bucket: &str, model: &Model) -> Result<Observation> {
    let listing = list(client, bucket).await?;
    let mut jobs: Vec<Job> = Vec::new();
    for key in bucket_keys(bucket, model, &listing) {
        jobs.push(Job::Get(key.clone(), None));
        jobs.push(Job::Head(key));
    }
    if bucket == VERSIONED {
        jobs.extend(
            listing
                .versions
                .iter()
                .map(|v| Job::Get(v.key.clone(), Some(v.version_id.clone()))),
        );
    }
    let limit = Arc::new(Semaphore::new(VERIFY_CONCURRENCY));
    let mut set = JoinSet::new();
    for job in jobs {
        let (client, limit, bucket) = (client.clone(), limit.clone(), bucket.to_owned());
        set.spawn(async move {
            let _permit = limit.acquire_owned().await.expect("semaphore open");
            let res = fetch(&client, &bucket, &job).await;
            (job, res)
        });
    }
    let mut fetched = HashMap::new();
    while let Some(res) = set.join_next().await {
        let (job, res) = res?;
        fetched.insert(job, res);
    }
    Ok(Observation { listing, fetched })
}

fn lookup<'a>(obs: &'a Observation, job: &Job) -> std::result::Result<Option<&'a Fetched>, String> {
    match obs.fetched.get(job) {
        Some(Ok(f)) => Ok(f.as_ref()),
        Some(Err(e)) => Err(e.clone()),
        None => Err("not fetched".to_owned()),
    }
}

fn fetched_state(f: Option<&Fetched>) -> State {
    match f {
        None => State::Gone,
        Some(f) => State::Object {
            sha256: f.sha256.clone().unwrap_or_default(),
            size: f.size,
        },
    }
}

/// Checks one bucket's listings and fetches against the model; returns the violations.
fn check_bucket(bucket: &str, model: &Model, obs: &Observation) -> Vec<String> {
    let mut v = Vec::new();
    let listing = &obs.listing;
    let empty = KeyHistory::default();
    for key in bucket_keys(bucket, model, listing) {
        let hist = match model.keys.get(&(bucket.to_owned(), key.clone())) {
            Some(h) => h,
            None => {
                v.push(format!(
                    "{bucket}/{key}: listed but never written by the load"
                ));
                &empty
            }
        };
        let got = match lookup(obs, &Job::Get(key.clone(), None)) {
            Ok(got) => got,
            Err(e) => {
                v.push(format!("{bucket}/{key}: GET failed: {e}"));
                continue;
            }
        };
        let state = fetched_state(got);
        match (got, listing.objects.get(&key)) {
            (None, Some(_)) => v.push(format!(
                "{bucket}/{key}: listed by ListObjectsV2 but GET is 404"
            )),
            (Some(f), None) => v.push(format!(
                "{bucket}/{key}: GET returns {} B but ListObjectsV2 omits it",
                f.size
            )),
            (Some(f), Some((size, etag))) => {
                if *size != f.size {
                    v.push(format!(
                        "{bucket}/{key}: ListObjectsV2 size {size}, GET returned {} B",
                        f.size
                    ));
                }
                if f.etag.as_deref() != Some(etag.as_str()) {
                    v.push(format!(
                        "{bucket}/{key}: ListObjectsV2 ETag {etag}, GET ETag {:?}",
                        f.etag
                    ));
                }
            }
            (None, None) => {}
        }
        match lookup(obs, &Job::Head(key.clone())) {
            Err(e) => v.push(format!("{bucket}/{key}: HEAD failed: {e}")),
            Ok(head) => match (head, got) {
                (None, None) => {}
                (Some(h), Some(g))
                    if h.size == g.size && h.etag == g.etag && h.version_id == g.version_id => {}
                (h, g) => v.push(format!(
                    "{bucket}/{key}: HEAD {} disagrees with GET {}",
                    describe_meta(h),
                    describe_meta(g)
                )),
            },
        }
        if let Some(f) = got {
            let hash = f.sha256.clone().unwrap_or_default();
            if !hist.started.contains(&(hash.clone(), f.size)) {
                v.push(format!(
                    "{bucket}/{key}: GET returned {} B (sha256 {hash}) matching no started write",
                    f.size
                ));
            }
        }
        if !hist.allowed().contains(&state) {
            v.push(format!(
                "{bucket}/{key}: current state {state}, expected one of ({})",
                hist.describe_allowed()
            ));
        }
        if let (Some(f), Some(base)) = (got, &hist.baseline)
            && base.state == state
            && !hist.pending.iter().any(|(_, s)| *s == state)
            && let Some(etag) = &base.etag
            && f.etag.as_ref() != Some(etag)
        {
            v.push(format!(
                "{bucket}/{key}: ETag {:?}, {} recorded {etag}",
                f.etag, base.id
            ));
        }

        let latest: Vec<String> = listing
            .versions
            .iter()
            .filter(|lv| lv.key == key && lv.latest)
            .map(|lv| lv.version_id.clone())
            .chain(
                listing
                    .markers
                    .iter()
                    .filter(|m| m.0 == key && m.2)
                    .map(|m| format!("marker:{}", m.1)),
            )
            .collect();
        let has_version = listing.versions.iter().any(|lv| lv.key == key);
        let has_any = has_version || listing.markers.iter().any(|m| m.0 == key);
        if has_any && latest.len() != 1 {
            v.push(format!(
                "{bucket}/{key}: ListObjectVersions marks {} entries latest: {latest:?}",
                latest.len()
            ));
        }
        if got.is_some() && !has_version {
            v.push(format!(
                "{bucket}/{key}: GET succeeds but ListObjectVersions lists no version"
            ));
        }
        if bucket == PLAIN && got.is_none() && has_any {
            v.push(format!(
                "{bucket}/{key}: ListObjectVersions lists it but GET is 404"
            ));
        }
        if bucket == VERSIONED {
            if let Some(f) = got {
                let vid = f.version_id.clone().unwrap_or_default();
                if has_version
                    && !listing
                        .versions
                        .iter()
                        .any(|lv| lv.key == key && lv.version_id == vid)
                {
                    v.push(format!(
                        "{bucket}/{key}: GET returned version {vid}, not listed by ListObjectVersions"
                    ));
                }
            }
            if let [latest] = &latest[..] {
                match got {
                    Some(f) if f.version_id.as_deref() != Some(latest.as_str()) => v.push(format!(
                        "{bucket}/{key}: GET returned version {:?}, ListObjectVersions latest is {latest}",
                        f.version_id
                    )),
                    None if !latest.starts_with("marker:") => v.push(format!(
                        "{bucket}/{key}: GET is 404, ListObjectVersions latest is version {latest}"
                    )),
                    _ => {}
                }
            }
        }
    }

    if bucket == PLAIN {
        if !listing.markers.is_empty() {
            v.push(format!(
                "{bucket}: unversioned bucket lists {} delete markers",
                listing.markers.len()
            ));
        }
        return v;
    }

    for lv in &listing.versions {
        let (key, vid) = (&lv.key, &lv.version_id);
        let hist = model
            .keys
            .get(&(bucket.to_owned(), key.clone()))
            .unwrap_or(&empty);
        match lookup(obs, &Job::Get(key.clone(), Some(vid.clone()))) {
            Err(e) => v.push(format!("{bucket}/{key}?versionId={vid}: GET failed: {e}")),
            Ok(None) => v.push(format!(
                "{bucket}/{key}?versionId={vid}: listed version but GET is 404"
            )),
            Ok(Some(f)) => {
                if f.version_id.as_deref() != Some(vid.as_str()) {
                    v.push(format!(
                        "{bucket}/{key}?versionId={vid}: GET returned VersionId {:?}",
                        f.version_id
                    ));
                }
                let hash = f.sha256.clone().unwrap_or_default();
                if f.size != lv.size {
                    v.push(format!(
                        "{bucket}/{key}?versionId={vid}: listed size {}, GET returned {} B",
                        lv.size, f.size
                    ));
                }
                if !hist.started.contains(&(hash.clone(), f.size)) {
                    v.push(format!(
                        "{bucket}/{key}?versionId={vid}: GET returned {} B (sha256 {hash}) matching no started write",
                        f.size
                    ));
                }
            }
        }
    }
    for ((_, key), hist) in model.keys.iter().filter(|((b, _), _)| b == bucket) {
        for KnownVersion {
            id,
            version_id: vid,
            state,
            etag,
        } in &hist.known_versions
        {
            match state {
                State::Gone => {
                    if !listing.markers.iter().any(|m| &m.0 == key && &m.1 == vid) {
                        v.push(format!(
                            "{bucket}/{key}: delete marker {vid} ({id}) not listed"
                        ));
                    }
                }
                State::Object { .. } => {
                    if !listing
                        .versions
                        .iter()
                        .any(|lv| &lv.key == key && &lv.version_id == vid)
                    {
                        v.push(format!("{bucket}/{key}: version {vid} ({id}) not listed"));
                        continue;
                    }
                    if let Ok(Some(f)) = lookup(obs, &Job::Get(key.clone(), Some(vid.clone()))) {
                        let got = fetched_state(Some(f));
                        if got != *state {
                            v.push(format!(
                                "{bucket}/{key}?versionId={vid}: {id} recorded {state}, GET returned {got}"
                            ));
                        }
                        if let Some(etag) = etag
                            && f.etag.as_ref() != Some(etag)
                        {
                            v.push(format!(
                                "{bucket}/{key}?versionId={vid}: {id} recorded ETag {etag}, GET returned {:?}",
                                f.etag
                            ));
                        }
                    }
                }
            }
        }
    }
    v
}

fn describe_meta(f: Option<&Fetched>) -> String {
    match f {
        None => "404".to_owned(),
        Some(f) => format!("{} B ETag {:?} version {:?}", f.size, f.etag, f.version_id),
    }
}

/// Checks the in-progress uploads listed for a bucket: none may be one whose Complete or Abort
/// was acked.
fn check_uploads(bucket: &str, model: &Model, uploads: &[(String, String)]) -> Vec<String> {
    uploads
        .iter()
        .filter_map(|(key, id)| {
            model.finished_uploads.get(id).map(|op| {
                let what = if op == "mpu" {
                    "acked CompleteMultipartUpload but the upload is still listed"
                } else {
                    "acked AbortMultipartUpload lost: the upload is listed again"
                };
                format!("{bucket}/{key}: upload {id}: {what}")
            })
        })
        .collect()
}

/// Records what a clean verify saw, so the next verify holds the server to it.
fn observations(bucket: &str, model: &Model, obs: &Observation) -> Vec<Rec> {
    let mut out = Vec::new();
    let base = |ev: &str, key: &str, op: &str| Rec {
        ev: ev.into(),
        bucket: Some(bucket.into()),
        key: Some(key.into()),
        op: Some(op.into()),
        ..Rec::default()
    };
    for (b, key) in model.keys.keys() {
        if b != bucket {
            continue;
        }
        if let Ok(got) = lookup(obs, &Job::Get(key.clone(), None)) {
            out.push(match got {
                None => base("observed", key, "gone"),
                Some(f) => Rec {
                    sha256: f.sha256.clone(),
                    size: Some(f.size),
                    etag: f.etag.clone(),
                    ..base("observed", key, "object")
                },
            });
        }
    }
    for lv in &obs.listing.versions {
        if let Ok(Some(f)) = lookup(obs, &Job::Get(lv.key.clone(), Some(lv.version_id.clone())))
            && bucket == VERSIONED
        {
            out.push(Rec {
                sha256: f.sha256.clone(),
                size: Some(f.size),
                version_id: Some(lv.version_id.clone()),
                etag: f.etag.clone(),
                ..base("observed_version", &lv.key, "object")
            });
        }
    }
    for (key, vid, _) in &obs.listing.markers {
        out.push(Rec {
            version_id: Some(vid.clone()),
            ..base("observed_version", key, "marker")
        });
    }
    out
}

async fn list_uploads(client: &Client, bucket: &str) -> Result<Vec<(String, String)>> {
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
    Ok(uploads)
}

async fn verify(path: &str) -> Result<bool> {
    let model = parse_journal(&std::fs::read_to_string(path)?)?;
    let client = client(true)?;
    let mut violations = model.anomalies.clone();
    let (mut unfinished, mut lost) = (0, 0);
    for bucket in BUCKETS {
        let uploads = list_uploads(&client, bucket).await?;
        let found = check_uploads(bucket, &model, &uploads);
        lost += found.len();
        unfinished += uploads.len() - found.len();
        violations.extend(found);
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
        let left = list_uploads(&client, bucket).await?;
        if !left.is_empty() {
            violations.push(format!(
                "{bucket}: {} multipart uploads still listed after aborting all",
                left.len()
            ));
        }
    }
    let mut checked = 0;
    let mut observed = Vec::new();
    for bucket in BUCKETS {
        let obs = observe(&client, bucket, &model).await?;
        checked += obs.fetched.len();
        violations.extend(check_bucket(bucket, &model, &obs));
        observed.extend(observations(bucket, &model, &obs));
    }
    println!(
        "journal: {} ops started, {} acked, {} never acked ({} of them after their key's baseline)",
        model.started,
        model.acked,
        model.started - model.acked,
        model.unacked_tail()
    );
    for (err, n) in &model.fails {
        println!("  failed op error {n}x: {err}");
    }
    println!(
        "checked {checked} GETs and HEADs; aborted {unfinished} unfinished multipart uploads, {lost} listed despite an acked Complete or Abort"
    );
    if violations.is_empty() {
        let journal = Journal::open(path)?;
        for rec in &observed {
            journal.write(rec);
        }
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
            let parsed =
                flag(&args, "--workers", 16).and_then(|w| Ok((w, flag(&args, "--seconds", 600)?)));
            match parsed {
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

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    fn line(rec: Rec) -> String {
        serde_json::to_string(&rec).unwrap() + "\n"
    }

    fn start(id: &str, op: &str, bucket: &str, key: &str, hash: Option<(&str, u64)>) -> String {
        line(Rec {
            ev: "start".into(),
            id: id.into(),
            op: Some(op.into()),
            bucket: Some(bucket.into()),
            key: Some(key.into()),
            sha256: hash.map(|h| h.0.into()),
            size: hash.map(|h| h.1),
            ..Rec::default()
        })
    }

    fn start_upload(id: &str, op: &str, upload_id: &str) -> String {
        line(Rec {
            ev: "start".into(),
            id: id.into(),
            op: Some(op.into()),
            bucket: Some(PLAIN.into()),
            key: Some("k".into()),
            sha256: Some(A.into()),
            size: Some(10),
            src: Some(upload_id.into()),
            ..Rec::default()
        })
    }

    fn ack(id: &str, etag: Option<&str>, vid: Option<&str>) -> String {
        line(Rec {
            ev: "ack".into(),
            id: id.into(),
            etag: etag.map(str::to_owned),
            version_id: vid.map(str::to_owned),
            ..Rec::default()
        })
    }

    fn fail(id: &str, code: Option<&str>) -> String {
        line(Rec {
            ev: "fail".into(),
            id: id.into(),
            err: Some("dispatch failure".into()),
            code: code.map(str::to_owned),
            ..Rec::default()
        })
    }

    fn obj(hash: &str, size: u64, etag: &str, vid: Option<&str>) -> Fetched {
        Fetched {
            sha256: Some(hash.into()),
            size,
            etag: Some(etag.into()),
            version_id: vid.map(str::to_owned),
        }
    }

    /// A consistent observation of the plain bucket: `k` holds `got` (or nothing).
    fn plain_obs(got: Option<Fetched>) -> Observation {
        let mut obs = Observation::default();
        if let Some(f) = &got {
            obs.listing
                .objects
                .insert("k".into(), (f.size, f.etag.clone().unwrap()));
            obs.listing.versions.push(ListedVersion {
                key: "k".into(),
                version_id: "null".into(),
                size: f.size,
                latest: true,
            });
        }
        let head = got.clone().map(|f| Fetched { sha256: None, ..f });
        obs.fetched.insert(Job::Get("k".into(), None), Ok(got));
        obs.fetched.insert(Job::Head("k".into()), Ok(head));
        obs
    }

    /// A consistent observation of the versioned bucket: `k` has `versions` (oldest first, the
    /// last one latest).
    fn versioned_obs(versions: &[(&str, &str, u64)]) -> Observation {
        let mut obs = Observation::default();
        for (i, (vid, hash, size)) in versions.iter().enumerate() {
            let latest = i + 1 == versions.len();
            obs.listing.versions.push(ListedVersion {
                key: "k".into(),
                version_id: (*vid).into(),
                size: *size,
                latest,
            });
            let f = obj(hash, *size, &format!("e-{vid}"), Some(vid));
            obs.fetched.insert(
                Job::Get("k".into(), Some((*vid).into())),
                Ok(Some(f.clone())),
            );
            if latest {
                obs.listing
                    .objects
                    .insert("k".into(), (*size, format!("e-{vid}")));
                obs.fetched.insert(
                    Job::Head("k".into()),
                    Ok(Some(Fetched {
                        sha256: None,
                        ..f.clone()
                    })),
                );
                obs.fetched.insert(Job::Get("k".into(), None), Ok(Some(f)));
            }
        }
        if versions.is_empty() {
            obs.fetched.insert(Job::Get("k".into(), None), Ok(None));
            obs.fetched.insert(Job::Head("k".into()), Ok(None));
        }
        obs
    }

    fn check_plain(journal: &str, got: Option<Fetched>) -> Vec<String> {
        check_bucket(PLAIN, &parse_journal(journal).unwrap(), &plain_obs(got))
    }

    fn has(violations: &[String], needle: &str) -> bool {
        violations.iter().any(|v| v.contains(needle))
    }

    fn two_puts() -> String {
        start("p0", "put", PLAIN, "k", Some((A, 10)))
            + &ack("p0", Some("ea"), None)
            + &start("p1", "put", PLAIN, "k", Some((B, 20)))
            + &ack("p1", Some("eb"), None)
    }

    #[test]
    fn consistent_state_passes() {
        assert_eq!(
            check_plain(&two_puts(), Some(obj(B, 20, "eb", Some("null")))),
            Vec::<String>::new()
        );
    }

    #[test]
    fn rollback_to_earlier_acked_put_is_reported() {
        let v = check_plain(&two_puts(), Some(obj(A, 10, "ea", Some("null"))));
        assert!(has(&v, "expected one of"), "{v:?}");
    }

    #[test]
    fn lost_acked_put_is_reported_unless_a_delete_was_in_flight() {
        let v = check_plain(&two_puts(), None);
        assert!(has(&v, "current state absent"), "{v:?}");
        let journal = two_puts() + &start("d", "delete", PLAIN, "k", None) + &fail("d", None);
        assert_eq!(check_plain(&journal, None), Vec::<String>::new());
    }

    #[test]
    fn resurrection_after_acked_delete_is_reported() {
        let journal = two_puts() + &start("d", "delete", PLAIN, "k", None) + &ack("d", None, None);
        let v = check_plain(&journal, Some(obj(B, 20, "eb", Some("null"))));
        assert!(has(&v, "expected one of"), "{v:?}");
    }

    #[test]
    fn torn_object_is_reported() {
        let v = check_plain(&two_puts(), Some(obj(C, 5, "ex", Some("null"))));
        assert!(has(&v, "matching no started write"), "{v:?}");

        let journal =
            start("p", "put", VERSIONED, "k", Some((A, 10))) + &ack("p", Some("e-v1"), Some("v1"));
        let mut obs = versioned_obs(&[("v1", A, 10), ("v2", A, 10)]);
        obs.fetched.insert(
            Job::Get("k".into(), Some("v2".into())),
            Ok(Some(obj(C, 10, "e-v2", Some("v2")))),
        );
        let v = check_bucket(VERSIONED, &parse_journal(&journal).unwrap(), &obs);
        assert!(
            has(&v, "k?versionId=v2: GET returned 10 B (sha256 cccc"),
            "{v:?}"
        );
    }

    #[test]
    fn any_in_flight_state_or_the_acked_one_passes_and_nothing_else() {
        let journal = start("p0", "put", PLAIN, "k", Some((A, 10)))
            + &ack("p0", Some("ea"), None)
            + &start("s1", "put", PLAIN, "k", Some((B, 20)))
            + &fail("s1", None)
            + &start("s2", "delete", PLAIN, "k", None);
        assert!(check_plain(&journal, Some(obj(A, 10, "ea", Some("null")))).is_empty());
        assert!(check_plain(&journal, Some(obj(B, 20, "eb", Some("null")))).is_empty());
        assert!(check_plain(&journal, None).is_empty());
        let unstarted = start("p0", "put", PLAIN, "k", Some((A, 10)))
            + &ack("p0", Some("ea"), None)
            + &start("p1", "put", PLAIN, "k", Some((C, 30)))
            + &ack("p1", Some("ec"), None)
            + &start("s1", "put", PLAIN, "k", Some((B, 20)));
        let v = check_plain(&unstarted, Some(obj(A, 10, "ea", Some("null"))));
        assert!(has(&v, "expected one of"), "{v:?}");
    }

    #[test]
    fn acked_etag_must_match() {
        let v = check_plain(&two_puts(), Some(obj(B, 20, "other", Some("null"))));
        assert!(has(&v, "recorded eb"), "{v:?}");
    }

    #[test]
    fn versioned_mutation_acks_require_version_ids() {
        for op in ["put", "copy", "mpu", "delete"] {
            for vid in [None, Some(""), Some("null")] {
                let journal =
                    start("op", op, VERSIONED, "k", Some((A, 10))) + &ack("op", Some("e-v1"), vid);
                let err = parse_journal(&journal).err().expect("missing version id");
                assert!(err.to_string().contains("without a version ID"), "{err}");
            }
        }
        let abort = start("op", "mpu_abort", VERSIONED, "k", None) + &ack("op", None, None);
        assert!(parse_journal(&abort).is_ok());
    }

    #[test]
    fn versioned_mutation_acks_cannot_reuse_version_ids_for_a_key() {
        for (op, hash, etag) in [
            ("put", Some((A, 10)), Some("e-v1")),
            ("copy", Some((A, 10)), Some("e-v1")),
            ("mpu", Some((A, 10)), Some("e-v1")),
            ("delete", None, None),
        ] {
            let journal = start("first", op, VERSIONED, "k", hash)
                + &ack("first", etag, Some("v1"))
                + &start("second", op, VERSIONED, "k", hash)
                + &ack("second", etag, Some("v1"));
            let err = parse_journal(&journal)
                .err()
                .unwrap_or_else(|| panic!("{op}: two ACKs credited to v1"))
                .to_string();
            for detail in ["crash-versioned/k", "v1", "first", "second"] {
                assert!(err.contains(detail), "{err}");
            }
        }
    }

    #[test]
    fn version_id_uniqueness_only_applies_to_mutations_of_one_versioned_key() {
        let journal = start("first", "put", VERSIONED, "k", Some((A, 10)))
            + &ack("first", Some("e"), Some("v1"))
            + &start("second", "put", VERSIONED, "other", Some((A, 10)))
            + &ack("second", Some("e"), Some("v1"))
            + &start("third", "put", VERSIONED, "k", Some((A, 10)))
            + &ack("third", Some("e"), Some("v2"));
        assert_eq!(parse_journal(&journal).unwrap().acked, 3);

        let plain = start("first", "delete", PLAIN, "k", None)
            + &ack("first", None, None)
            + &start("second", "delete", PLAIN, "k", None)
            + &ack("second", None, None);
        assert_eq!(parse_journal(&plain).unwrap().acked, 2);
    }

    #[test]
    fn versioned_object_acks_require_etags() {
        for op in ["put", "copy", "mpu"] {
            for etag in [None, Some("")] {
                let journal =
                    start("op", op, VERSIONED, "k", Some((A, 10))) + &ack("op", etag, Some("v1"));
                let err = parse_journal(&journal).err().expect("missing ETag");
                assert!(err.to_string().contains("without an ETag"), "{err}");
            }
        }
    }

    #[test]
    fn historical_get_metadata_must_match_ack() {
        let journal = start("p1", "put", VERSIONED, "k", Some((A, 10)))
            + &ack("p1", Some("e-v1"), Some("v1"))
            + &start("p2", "put", VERSIONED, "k", Some((B, 20)))
            + &ack("p2", Some("e-v2"), Some("v2"));
        let model = parse_journal(&journal).unwrap();
        for (vid, etag, expected) in [
            (None, Some("e-v1"), "GET returned VersionId None"),
            (
                Some("v2"),
                Some("e-v1"),
                "GET returned VersionId Some(\"v2\")",
            ),
            (Some("v1"), None, "p1 recorded ETag e-v1, GET returned None"),
            (
                Some("v1"),
                Some("wrong"),
                "p1 recorded ETag e-v1, GET returned Some(\"wrong\")",
            ),
        ] {
            let mut obs = versioned_obs(&[("v1", A, 10), ("v2", B, 20)]);
            let f = Fetched {
                etag: etag.map(str::to_owned),
                ..obj(A, 10, "unused", vid)
            };
            obs.fetched
                .insert(Job::Get("k".into(), Some("v1".into())), Ok(Some(f)));
            let v = check_bucket(VERSIONED, &model, &obs);
            assert!(has(&v, expected), "{v:?}");
        }
    }

    #[test]
    fn historical_etag_observation_survives_journal_replay() {
        let journal = start("p1", "put", VERSIONED, "k", Some((A, 10)))
            + &start("p2", "put", VERSIONED, "k", Some((B, 20)))
            + &ack("p2", Some("e-v2"), Some("v2"));
        let obs = versioned_obs(&[("v1", A, 10), ("v2", B, 20)]);
        let observed: String = observations(VERSIONED, &parse_journal(&journal).unwrap(), &obs)
            .into_iter()
            .map(line)
            .collect();
        let model = parse_journal(&(journal + &observed + &observed)).unwrap();
        let hist = &model.keys[&(VERSIONED.to_owned(), "k".to_owned())];
        assert_eq!(hist.known_versions.len(), 2);
        assert_eq!(model.acked, 1);
        let mut obs = obs;
        obs.fetched.insert(
            Job::Get("k".into(), Some("v1".into())),
            Ok(Some(obj(A, 10, "changed", Some("v1")))),
        );
        let v = check_bucket(VERSIONED, &model, &obs);
        assert!(has(&v, "recorded ETag e-v1"), "{v:?}");
    }

    #[test]
    fn versioned_acked_versions_and_markers_must_be_listed_and_intact() {
        let journal = start("p1", "put", VERSIONED, "k", Some((A, 10)))
            + &ack("p1", Some("e-v1"), Some("v1"))
            + &start("p2", "put", VERSIONED, "k", Some((B, 20)))
            + &ack("p2", Some("e-v2"), Some("v2"));
        let model = parse_journal(&journal).unwrap();
        assert_eq!(
            check_bucket(
                VERSIONED,
                &model,
                &versioned_obs(&[("v1", A, 10), ("v2", B, 20)])
            ),
            Vec::<String>::new()
        );
        let v = check_bucket(VERSIONED, &model, &versioned_obs(&[("v2", B, 20)]));
        assert!(has(&v, "version v1 (p1) not listed"), "{v:?}");

        let mut obs = versioned_obs(&[("v1", A, 10), ("v2", B, 20)]);
        obs.fetched.insert(
            Job::Get("k".into(), Some("v1".into())),
            Ok(Some(obj(B, 20, "e-v1", Some("v1")))),
        );
        obs.listing.versions[0].size = 20;
        let v = check_bucket(VERSIONED, &model, &obs);
        assert!(has(&v, "p1 recorded 10 B"), "{v:?}");

        let journal =
            journal + &start("d", "delete", VERSIONED, "k", None) + &ack("d", None, Some("m1"));
        let model = parse_journal(&journal).unwrap();
        let mut obs = versioned_obs(&[("v1", A, 10), ("v2", B, 20)]);
        obs.listing.versions[1].latest = false;
        obs.listing.objects.clear();
        obs.fetched.insert(Job::Get("k".into(), None), Ok(None));
        obs.fetched.insert(Job::Head("k".into()), Ok(None));
        let v = check_bucket(VERSIONED, &model, &obs);
        assert!(has(&v, "delete marker m1 (d) not listed"), "{v:?}");
        obs.listing.markers.push(("k".into(), "m1".into(), true));
        assert_eq!(check_bucket(VERSIONED, &model, &obs), Vec::<String>::new());
    }

    #[test]
    fn listing_disagreements_are_reported() {
        let journal = two_puts();
        let model = parse_journal(&journal).unwrap();
        let good = || plain_obs(Some(obj(B, 20, "eb", Some("null"))));

        let mut obs = good();
        obs.fetched.insert(Job::Get("k".into(), None), Ok(None));
        obs.fetched.insert(Job::Head("k".into()), Ok(None));
        assert!(has(
            &check_bucket(PLAIN, &model, &obs),
            "listed by ListObjectsV2 but GET is 404"
        ));

        let mut obs = good();
        obs.listing.objects.clear();
        assert!(has(
            &check_bucket(PLAIN, &model, &obs),
            "ListObjectsV2 omits it"
        ));

        let mut obs = good();
        obs.listing.objects.insert("k".into(), (21, "eb".into()));
        assert!(has(
            &check_bucket(PLAIN, &model, &obs),
            "ListObjectsV2 size 21"
        ));

        let mut obs = good();
        obs.listing.objects.insert("k".into(), (20, "zz".into()));
        assert!(has(
            &check_bucket(PLAIN, &model, &obs),
            "ListObjectsV2 ETag zz"
        ));

        let mut obs = good();
        obs.fetched.insert(Job::Head("k".into()), Ok(None));
        assert!(has(
            &check_bucket(PLAIN, &model, &obs),
            "HEAD 404 disagrees with GET"
        ));

        let mut obs = good();
        obs.listing.versions.push(ListedVersion {
            key: "k".into(),
            version_id: "null".into(),
            size: 20,
            latest: true,
        });
        assert!(has(
            &check_bucket(PLAIN, &model, &obs),
            "marks 2 entries latest"
        ));

        let mut obs = good();
        obs.listing.versions.clear();
        assert!(has(
            &check_bucket(PLAIN, &model, &obs),
            "ListObjectVersions lists no version"
        ));

        let journal = start("p1", "put", VERSIONED, "k", Some((A, 10)))
            + &ack("p1", Some("e-v1"), Some("v1"))
            + &start("p2", "put", VERSIONED, "k", Some((B, 20)));
        let model = parse_journal(&journal).unwrap();
        let mut obs = versioned_obs(&[("v1", A, 10), ("v2", B, 20)]);
        obs.listing.versions.pop();
        obs.listing.versions[0].latest = true;
        let v = check_bucket(VERSIONED, &model, &obs);
        assert!(has(&v, "GET returned version v2, not listed"), "{v:?}");
        assert!(has(&v, "ListObjectVersions latest is v1"), "{v:?}");

        let mut obs = versioned_obs(&[("v1", A, 10)]);
        obs.listing.versions.clear();
        let v = check_bucket(VERSIONED, &model, &obs);
        assert!(has(&v, "ListObjectVersions lists no version"), "{v:?}");
    }

    #[test]
    fn unknown_listed_key_is_reported() {
        let mut obs = plain_obs(None);
        obs.listing.objects.insert("stray".into(), (1, "e".into()));
        let v = check_bucket(PLAIN, &parse_journal(&two_puts()).unwrap(), &obs);
        assert!(
            has(&v, "stray: listed but never written by the load"),
            "{v:?}"
        );
    }

    #[test]
    fn listed_upload_with_acked_complete_or_abort_is_reported() {
        let journal = start_upload("m1", "mpu", "u1")
            + &ack("m1", Some("e"), None)
            + &start_upload("m2", "mpu_abort", "u2")
            + &ack("m2", None, None)
            + &start_upload("m3", "mpu_abort", "u3");
        let model = parse_journal(&journal).unwrap();
        let uploads = [
            ("k".to_owned(), "u1".to_owned()),
            ("k".to_owned(), "u2".to_owned()),
            ("k".to_owned(), "u3".to_owned()),
            ("k".to_owned(), "u4".to_owned()),
        ];
        let v = check_uploads(PLAIN, &model, &uploads);
        assert_eq!(v.len(), 2, "{v:?}");
        assert!(has(&v, "u1: acked CompleteMultipartUpload"));
        assert!(has(&v, "u2: acked AbortMultipartUpload lost"));
    }

    #[test]
    fn journal_parsing() {
        let journal = two_puts();
        let truncated = format!("{journal}{{\"ev\":\"sta");
        assert_eq!(parse_journal(&truncated).unwrap().acked, 2);
        let middle = format!("{{\"ev\":\"sta\n{journal}");
        assert!(parse_journal(&middle).is_err());
        assert!(parse_journal(&ack("nope", None, None)).is_err());

        let journal = start_upload("m", "mpu_abort", "u") + &ack("m", None, None);
        let model = parse_journal(&journal).unwrap();
        let hist = &model.keys[&(PLAIN.to_owned(), "k".to_owned())];
        assert!(hist.baseline.is_none() && hist.pending.is_empty() && hist.started.is_empty());

        let journal = two_puts() + &start("s", "put", PLAIN, "k", Some((C, 30))) + &fail("s", None);
        let model = parse_journal(&journal).unwrap();
        assert_eq!(
            model.keys[&(PLAIN.to_owned(), "k".to_owned())]
                .pending
                .len(),
            1
        );
        assert!(model.anomalies.is_empty());

        let model = parse_journal(&(two_puts() + &fail("x", Some("InternalError")))).unwrap();
        assert!(has(&model.anomalies, "S3 error InternalError"));
    }

    #[test]
    fn observed_state_becomes_the_baseline() {
        let journal = two_puts() + &start("s", "put", PLAIN, "k", Some((C, 30))) + &fail("s", None);
        let model = parse_journal(&journal).unwrap();
        let obs = plain_obs(Some(obj(C, 30, "ec", Some("null"))));
        assert!(check_bucket(PLAIN, &model, &obs).is_empty());
        let observed: String = observations(PLAIN, &model, &obs)
            .into_iter()
            .map(line)
            .collect();
        let model = parse_journal(&(journal + &observed)).unwrap();
        let v = check_bucket(
            PLAIN,
            &model,
            &plain_obs(Some(obj(B, 20, "eb", Some("null")))),
        );
        assert!(has(&v, "expected one of"), "{v:?}");
        assert!(check_bucket(PLAIN, &model, &obs).is_empty());
    }
}
