mod args;
mod body;
mod report;

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::future::Future;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aws_sdk_s3::Client;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{
    BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation,
    StalledStreamProtectionConfig,
};
use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use clap::Parser as _;
use tokio::task::JoinSet;

use crate::args::{Cli, Command, Load, Stop, key};
use crate::body::Payload;
use crate::report::{Listing, Report, Stats};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

type BoxError = Box<dyn Error + Send + Sync>;

/// Why one request failed: an S3 error code or a client-side category.
struct Failure {
    kind: String,
    detail: String,
}

impl Failure {
    fn new(kind: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            detail: detail.into(),
        }
    }

    fn sdk<E, R>(err: SdkError<E, R>) -> Self
    where
        E: ProvideErrorMetadata + Error + 'static,
        R: std::fmt::Debug,
    {
        let kind = match &err {
            SdkError::ServiceError(e) => e.err().code().unwrap_or("UnknownServiceError"),
            SdkError::TimeoutError(_) => "timeout",
            SdkError::DispatchFailure(_) => "transport",
            SdkError::ResponseError(_) => "response",
            SdkError::ConstructionFailure(_) => "construction",
            _ => "sdk",
        }
        .to_owned();
        Self {
            kind,
            detail: DisplayErrorContext(&err).to_string(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Get,
    Put,
    Delete,
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Op::Get => "get",
            Op::Put => "put",
            Op::Delete => "delete",
        }
    }
}

/// Everything a worker needs to issue requests.
struct Ctx {
    client: Client,
    bucket: String,
    prefix: String,
    timeout: Duration,
    payload: Payload,
    crc32: u32,
    verify_every: u64,
    reported: Mutex<BTreeSet<String>>,
}

impl Ctx {
    fn report_once(&self, op: Op, f: &Failure) {
        let first = self
            .reported
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(format!("{}/{}", op.name(), f.kind));
        if first {
            eprintln!("first {} error on {}: {}", f.kind, op.name(), f.detail);
        }
    }

    async fn put(&self, index: u64) -> Result<u64, Failure> {
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key(&self.prefix, index))
            .content_length(self.payload.len() as i64)
            .body(self.payload.byte_stream())
            .send()
            .await
            .map_err(Failure::sdk)?;
        Ok(self.payload.len())
    }

    async fn get(&self, index: u64) -> Result<u64, Failure> {
        let out = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key(&self.prefix, index))
            .send()
            .await
            .map_err(Failure::sdk)?;
        let want = self.payload.len();
        if out.content_length() != Some(want as i64) {
            return Err(Failure::new(
                "length_mismatch",
                format!("Content-Length {:?}, expected {want}", out.content_length()),
            ));
        }
        let mut hasher = index
            .is_multiple_of(self.verify_every.max(1))
            .then(crc32fast::Hasher::new);
        let mut body = out.body;
        let mut got = 0u64;
        while let Some(chunk) = body.next().await {
            let chunk =
                chunk.map_err(|e| Failure::new("body", DisplayErrorContext(&e).to_string()))?;
            got += chunk.len() as u64;
            if let Some(h) = hasher.as_mut() {
                h.update(&chunk);
            }
        }
        if got != want {
            return Err(Failure::new(
                "length_mismatch",
                format!("body of {got} bytes, expected {want}"),
            ));
        }
        if let Some(h) = hasher
            && h.finalize() != self.crc32
        {
            return Err(Failure::new("checksum_mismatch", "CRC32 differs"));
        }
        Ok(got)
    }

    async fn delete(&self, index: u64) -> Result<u64, Failure> {
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(key(&self.prefix, index))
            .send()
            .await
            .map_err(Failure::sdk)?;
        Ok(0)
    }

    async fn run(&self, op: Op, index: u64) -> Result<u64, Failure> {
        let fut = async {
            match op {
                Op::Get => self.get(index).await,
                Op::Put => self.put(index).await,
                Op::Delete => self.delete(index).await,
            }
        };
        tokio::time::timeout(self.timeout, fut)
            .await
            .unwrap_or_else(|_| Err(Failure::new("timeout", format!("over {:?}", self.timeout))))
    }
}

/// Per-op statistics of one run, plus successful completions per second since measuring began.
#[derive(Default)]
struct Tally {
    by_op: BTreeMap<&'static str, Stats>,
    per_second: Vec<u64>,
}

impl Tally {
    fn record(
        &mut self,
        ctx: &Ctx,
        op: Op,
        started: Instant,
        measured_from: Instant,
        result: Result<u64, Failure>,
    ) {
        let stats = self.by_op.entry(op.name()).or_default();
        match result {
            Ok(bytes) => {
                stats.success(started.elapsed(), bytes);
                let second = measured_from.elapsed().as_secs() as usize;
                if self.per_second.len() <= second {
                    self.per_second.resize(second + 1, 0);
                }
                self.per_second[second] += 1;
            }
            Err(f) => {
                ctx.report_once(op, &f);
                stats.failure(&f.kind);
            }
        }
    }

    fn merge(&mut self, other: Tally) {
        for (op, stats) in other.by_op {
            self.by_op.entry(op).or_default().merge(&stats);
        }
        if self.per_second.len() < other.per_second.len() {
            self.per_second.resize(other.per_second.len(), 0);
        }
        for (mine, theirs) in self.per_second.iter_mut().zip(other.per_second) {
            *mine += theirs;
        }
    }

    fn total(&self) -> Stats {
        let mut all = Stats::default();
        for stats in self.by_op.values() {
            all.merge(stats);
        }
        all
    }
}

/// Runs `concurrency` workers that claim request indexes until `stop`; `pick` maps an index to an op and key index.
/// Requests started during `warmup` are not tallied; the returned duration starts after it.
async fn drive(
    ctx: Arc<Ctx>,
    stop: Stop,
    warmup: Duration,
    concurrency: usize,
    pick: impl Fn(u64) -> (Op, u64) + Send + Sync + 'static,
) -> (Tally, Duration) {
    let next = Arc::new(AtomicU64::new(0));
    let pick = Arc::new(pick);
    let started = Instant::now() + warmup;
    let mut workers = JoinSet::new();
    for _ in 0..concurrency {
        let (ctx, next, pick) = (ctx.clone(), next.clone(), pick.clone());
        workers.spawn(async move {
            let mut tally = Tally::default();
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let done = match stop {
                    Stop::Count(n) => i >= n,
                    Stop::After(d) => Instant::now() >= started + d,
                };
                if done {
                    return tally;
                }
                let (op, index) = pick(i);
                let t = Instant::now();
                let result = ctx.run(op, index).await;
                if t >= started {
                    tally.record(&ctx, op, t, started, result);
                }
            }
        });
    }
    let mut tally = Tally::default();
    while let Some(worker) = workers.join_next().await {
        tally.merge(worker.expect("bench worker panicked"));
    }
    (tally, Instant::now().saturating_duration_since(started))
}

fn client(cli: &Cli) -> Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(&cli.endpoint)
        .region(Region::new(cli.region.clone()))
        .credentials_provider(Credentials::new(
            &cli.access_key,
            &cli.secret_key,
            None,
            None,
            "mucket-bench",
        ))
        .force_path_style(true)
        .retry_config(RetryConfig::disabled())
        .timeout_config(
            TimeoutConfig::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .build(),
        )
        .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
        .build();
    Client::from_conf(config)
}

async fn ensure_bucket(client: &Client, bucket: &str) -> Result<(), BoxError> {
    match client.create_bucket().bucket(bucket).send().await {
        Ok(_) => Ok(()),
        Err(e) if matches!(e.code(), Some("BucketAlreadyOwnedByYou")) => Ok(()),
        Err(e) => Err(DisplayErrorContext(&e).to_string().into()),
    }
}

/// Deterministically spreads op choices so a fraction `read_ratio` of indexes are GETs.
fn is_read(index: u64, read_ratio: f64) -> bool {
    let mixed = index.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 11;
    (mixed as f64 / (1u64 << 53) as f64) < read_ratio
}

fn load_report(
    op: &'static str,
    size: u64,
    load: &Load,
    tally: Tally,
    elapsed: Duration,
) -> Report {
    let by_op = if tally.by_op.len() > 1 {
        tally
            .by_op
            .iter()
            .map(|(name, s)| (*name, s.summary(elapsed)))
            .collect()
    } else {
        BTreeMap::new()
    };
    Report {
        op,
        object_size: size,
        concurrency: load.concurrency,
        warmup_s: load.warmup().as_secs_f64(),
        duration_s: elapsed.as_secs_f64(),
        summary: tally.total().summary(elapsed),
        listing: None,
        by_op,
        per_second: tally.per_second,
    }
}

fn ctx(cli: &Cli, client: Client, size: u64, verify_every: u64) -> Arc<Ctx> {
    let payload = Payload::new(size);
    Arc::new(Ctx {
        client,
        bucket: cli.bucket.clone(),
        prefix: cli.prefix.clone(),
        timeout: cli.timeout,
        crc32: payload.crc32(),
        payload,
        verify_every,
        reported: Mutex::default(),
    })
}

async fn list(
    cli: &Cli,
    client: &Client,
    max_keys: i32,
    delimiter: Option<&str>,
    expect: Option<u64>,
) -> Report {
    let mut stats = Stats::default();
    let mut listing = Listing {
        pages: 0,
        keys: 0,
        common_prefixes: 0,
    };
    let mut token: Option<String> = None;
    let started = Instant::now();
    loop {
        let t = Instant::now();
        let request = client
            .list_objects_v2()
            .bucket(&cli.bucket)
            .prefix(&cli.prefix)
            .max_keys(max_keys)
            .set_delimiter(delimiter.map(str::to_owned))
            .set_continuation_token(token.take())
            .send();
        let page = match tokio::time::timeout(cli.timeout, request).await {
            Ok(Ok(page)) => page,
            Ok(Err(e)) => {
                let f = Failure::sdk(e);
                eprintln!("list failed: {}", f.detail);
                stats.failure(&f.kind);
                break;
            }
            Err(_) => {
                stats.failure("timeout");
                break;
            }
        };
        stats.success(t.elapsed(), 0);
        listing.pages += 1;
        listing.keys += page.contents().len() as u64;
        listing.common_prefixes += page.common_prefixes().len() as u64;
        match page.next_continuation_token() {
            Some(next) if page.is_truncated() == Some(true) => token = Some(next.to_owned()),
            _ => break,
        }
    }
    let elapsed = started.elapsed();
    if let Some(want) = expect {
        let got = listing.keys + listing.common_prefixes;
        if got != want {
            eprintln!("listing returned {got} entries, expected {want}");
            stats.failure("count_mismatch");
        }
    }
    Report {
        op: "list",
        object_size: 0,
        concurrency: 1,
        warmup_s: 0.0,
        duration_s: elapsed.as_secs_f64(),
        summary: stats.summary(elapsed),
        listing: Some(listing),
        by_op: BTreeMap::new(),
        per_second: Vec::new(),
    }
}

async fn run(cli: Cli) -> Result<Report, BoxError> {
    let client = client(&cli);
    let report = match &cli.command {
        Command::Put {
            object,
            load,
            keys,
            offset,
        } => {
            ensure_bucket(&client, &cli.bucket).await?;
            let ctx = ctx(&cli, client, object.size, 1);
            let (keys, offset) = (keys.unwrap_or(u64::MAX), *offset);
            let (tally, elapsed) = drive(
                ctx,
                load.stop(),
                load.warmup(),
                load.concurrency,
                move |i| (Op::Put, offset + i % keys),
            )
            .await;
            load_report("put", object.size, load, tally, elapsed)
        }
        Command::Get {
            object,
            load,
            keys,
            verify_every,
        } => {
            let ctx = ctx(&cli, client, object.size, *verify_every);
            let keys = (*keys).max(1);
            let (tally, elapsed) = drive(
                ctx,
                load.stop(),
                load.warmup(),
                load.concurrency,
                move |i| (Op::Get, i % keys),
            )
            .await;
            load_report("get", object.size, load, tally, elapsed)
        }
        Command::Mixed {
            object,
            load,
            keys,
            read_ratio,
            verify_every,
        } => {
            let ctx = ctx(&cli, client, object.size, *verify_every);
            let (keys, ratio) = ((*keys).max(1), *read_ratio);
            let (tally, elapsed) = drive(
                ctx,
                load.stop(),
                load.warmup(),
                load.concurrency,
                move |i| {
                    let op = if is_read(i, ratio) { Op::Get } else { Op::Put };
                    (op, i % keys)
                },
            )
            .await;
            load_report("mixed", object.size, load, tally, elapsed)
        }
        Command::List {
            max_keys,
            delimiter,
            expect,
        } => list(&cli, &client, *max_keys, delimiter.as_deref(), *expect).await,
        Command::Delete { keys, concurrency } => {
            let ctx = ctx(&cli, client, 0, 1);
            let (tally, elapsed) =
                drive(ctx, Stop::Count(*keys), Duration::ZERO, *concurrency, |i| {
                    (Op::Delete, i)
                })
                .await;
            Report {
                op: "delete",
                object_size: 0,
                concurrency: *concurrency,
                warmup_s: 0.0,
                duration_s: elapsed.as_secs_f64(),
                summary: tally.total().summary(elapsed),
                listing: None,
                by_op: BTreeMap::new(),
                per_second: tally.per_second,
            }
        }
    };
    Ok(report)
}

fn block_on<F: Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("building tokio runtime")
        .block_on(fut)
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match block_on(run(cli)) {
        Ok(report) => {
            println!(
                "{}",
                serde_json::to_string(&report).expect("report serializes")
            );
            if report.summary.error_count == 0 {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(error) => {
            eprintln!("mucket-bench: {error}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_ratio_is_respected() {
        let n = 100_000;
        for ratio in [0.0, 0.1, 0.5, 0.9, 1.0] {
            let reads = (0..n).filter(|&i| is_read(i, ratio)).count() as f64;
            assert!((reads / n as f64 - ratio).abs() < 0.01, "{ratio}: {reads}");
        }
    }
}
