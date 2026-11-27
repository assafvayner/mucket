mod args;
mod body;
mod mix;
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
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use clap::Parser as _;
use tokio::task::JoinSet;

use crate::args::{Cli, Command, Load, ObjectArgs, Stop, key};
use crate::body::{MIN_PART_SIZE, Payload, parts};
use crate::mix::SizeMix;
use crate::report::{Listing, Report, Stats, intervals};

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

/// The body of every object of one size class.
struct Object {
    payload: Payload,
    crc32: u32,
}

#[derive(Clone, Copy)]
struct Multipart {
    part_size: u64,
    part_concurrency: usize,
}

/// Everything a worker needs to issue requests.
struct Ctx {
    client: Client,
    bucket: String,
    prefix: String,
    timeout: Duration,
    mix: SizeMix,
    objects: Vec<Object>,
    verify_every: u64,
    multipart: Option<Multipart>,
    interval: Duration,
    intervals: Mutex<Vec<Stats>>,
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

    fn object(&self, index: u64) -> &Object {
        &self.objects[self.mix.class(index)]
    }

    /// Adds one finished request to the interval it completed in, counted from `measured_from`.
    fn sample(&self, measured_from: Instant, latency: Duration, outcome: Result<u64, &str>) {
        let i = (measured_from.elapsed().as_nanos() / self.interval.as_nanos()) as usize;
        let mut intervals = self.intervals.lock().unwrap_or_else(|p| p.into_inner());
        if intervals.len() <= i {
            intervals.resize_with(i + 1, Stats::default);
        }
        match outcome {
            Ok(bytes) => intervals[i].success(latency, bytes),
            Err(kind) => intervals[i].failure(kind),
        }
    }

    async fn put(&self, index: u64) -> Result<u64, Failure> {
        let object = self.object(index);
        if let Some(multipart) = self.multipart {
            return self.put_multipart(index, object, multipart).await;
        }
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key(&self.prefix, index))
            .content_length(object.payload.len() as i64)
            .body(object.payload.byte_stream())
            .send()
            .await
            .map_err(Failure::sdk)?;
        Ok(object.payload.len())
    }

    async fn put_multipart(
        &self,
        index: u64,
        object: &Object,
        multipart: Multipart,
    ) -> Result<u64, Failure> {
        let parts = parts(object.payload.len(), multipart.part_size)
            .map_err(|e| Failure::new("part_size", e))?;
        let key = key(&self.prefix, index);
        let created = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
            .map_err(Failure::sdk)?;
        let upload_id = created
            .upload_id()
            .ok_or_else(|| Failure::new("response", "CreateMultipartUpload returned no UploadId"))?
            .to_owned();
        let result = match self
            .upload_parts(&key, &upload_id, &object.payload, &parts, multipart)
            .await
        {
            Ok(completed) => self
                .client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(&key)
                .upload_id(&upload_id)
                .multipart_upload(
                    CompletedMultipartUpload::builder()
                        .set_parts(Some(completed))
                        .build(),
                )
                .send()
                .await
                .map(|_| object.payload.len())
                .map_err(Failure::sdk),
            Err(f) => Err(f),
        };
        if result.is_err() {
            let abort = self
                .client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&key)
                .upload_id(&upload_id)
                .send()
                .await;
            if let Err(e) = abort {
                eprintln!(
                    "aborting upload {upload_id} of {key} failed: {}",
                    DisplayErrorContext(&e)
                );
            }
        }
        result
    }

    /// Uploads `parts` of `payload` with at most `part_concurrency` in flight; returns them in order.
    async fn upload_parts(
        &self,
        key: &str,
        upload_id: &str,
        payload: &Payload,
        parts: &[(u64, u64)],
        multipart: Multipart,
    ) -> Result<Vec<CompletedPart>, Failure> {
        let mut in_flight = JoinSet::new();
        let mut done = Vec::with_capacity(parts.len());
        for (i, &(start, len)) in parts.iter().enumerate() {
            if in_flight.len() >= multipart.part_concurrency
                && let Some(joined) = in_flight.join_next().await
            {
                done.push(joined.map_err(|e| Failure::new("join", e.to_string()))??);
            }
            let number = i32::try_from(i + 1).expect("part count is at most 10,000");
            let request = self
                .client
                .upload_part()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(upload_id)
                .part_number(number)
                .content_length(len as i64)
                .body(payload.range_stream(start, len));
            in_flight.spawn(async move {
                let out = request.send().await.map_err(Failure::sdk)?;
                Ok::<_, Failure>(
                    CompletedPart::builder()
                        .part_number(number)
                        .set_e_tag(out.e_tag().map(str::to_owned))
                        .build(),
                )
            });
        }
        while let Some(joined) = in_flight.join_next().await {
            done.push(joined.map_err(|e| Failure::new("join", e.to_string()))??);
        }
        done.sort_by_key(|p| p.part_number());
        Ok(done)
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
        let object = self.object(index);
        let want = object.payload.len();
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
            && h.finalize() != object.crc32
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

/// Per-op statistics of one run, and per op and object size when sizes are mixed.
#[derive(Default)]
struct Tally {
    by_op: BTreeMap<&'static str, Stats>,
    by_size: BTreeMap<(&'static str, u64), Stats>,
}

impl Tally {
    fn record(
        &mut self,
        ctx: &Ctx,
        op: Op,
        index: u64,
        started: Instant,
        measured_from: Instant,
        result: Result<u64, Failure>,
    ) {
        let latency = started.elapsed();
        let mut targets = vec![self.by_op.entry(op.name()).or_default()];
        if !ctx.mix.is_fixed() && op != Op::Delete {
            let size = ctx.object(index).payload.len();
            targets.push(self.by_size.entry((op.name(), size)).or_default());
        }
        match &result {
            Ok(bytes) => targets.into_iter().for_each(|s| s.success(latency, *bytes)),
            Err(f) => {
                ctx.report_once(op, f);
                targets.into_iter().for_each(|s| s.failure(&f.kind));
            }
        }
        ctx.sample(
            measured_from,
            latency,
            result.as_ref().map(|b| *b).map_err(|f| f.kind.as_str()),
        );
    }

    fn merge(&mut self, other: Tally) {
        for (op, stats) in other.by_op {
            self.by_op.entry(op).or_default().merge(&stats);
        }
        for (key, stats) in other.by_size {
            self.by_size.entry(key).or_default().merge(&stats);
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
                    tally.record(&ctx, op, index, t, started, result);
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
    ctx: &Ctx,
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
    let by_size = tally
        .by_size
        .iter()
        .map(|((name, size), s)| (format!("{name}/{size}"), s.summary(elapsed)))
        .collect();
    let mut report = Report::new(
        op,
        load.concurrency,
        elapsed,
        tally.total().summary(elapsed),
    );
    report.object_size = if ctx.mix.is_fixed() {
        ctx.objects[0].payload.len()
    } else {
        0
    };
    report.size_mix = (!ctx.mix.is_fixed()).then(|| ctx.mix.to_string());
    report.multipart_part_size = ctx.multipart.map(|m| m.part_size);
    report.warmup_s = load.warmup().as_secs_f64();
    report.by_op = by_op;
    report.by_size = by_size;
    report.intervals = ctx_intervals(ctx, elapsed);
    report
}

fn ctx_intervals(ctx: &Ctx, elapsed: Duration) -> Vec<report::IntervalSummary> {
    let stats = std::mem::take(&mut *ctx.intervals.lock().unwrap_or_else(|p| p.into_inner()));
    intervals(&stats, ctx.interval, elapsed)
}

fn ctx(cli: &Cli, client: Client, mix: SizeMix, verify_every: u64) -> Arc<Ctx> {
    let objects = mix
        .sizes()
        .map(|size| {
            let payload = Payload::new(size);
            Object {
                crc32: payload.crc32(),
                payload,
            }
        })
        .collect();
    Arc::new(Ctx {
        client,
        bucket: cli.bucket.clone(),
        prefix: cli.prefix.clone(),
        timeout: cli.timeout,
        mix,
        objects,
        verify_every,
        multipart: None,
        interval: cli.interval,
        intervals: Mutex::default(),
        reported: Mutex::default(),
    })
}

fn object_ctx(cli: &Cli, client: Client, object: &ObjectArgs, verify_every: u64) -> Arc<Ctx> {
    ctx(cli, client, object.mix(), verify_every)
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
    let mut report = Report::new("list", 1, elapsed, stats.summary(elapsed));
    report.listing = Some(listing);
    report
}

async fn run(cli: Cli) -> Result<Report, BoxError> {
    let client = client(&cli);
    let report = match &cli.command {
        Command::Put {
            object,
            load,
            keys,
            offset,
            multipart,
        } => {
            ensure_bucket(&client, &cli.bucket).await?;
            let mut ctx = object_ctx(&cli, client, object, 1);
            if multipart.multipart {
                let max = ctx.mix.sizes().max().unwrap_or(0);
                parts(max, multipart.part_size)?;
                if multipart.part_size < MIN_PART_SIZE && max > multipart.part_size {
                    eprintln!(
                        "warning: S3 rejects parts below {MIN_PART_SIZE} bytes except the last"
                    );
                }
                Arc::get_mut(&mut ctx)
                    .expect("ctx not shared yet")
                    .multipart = Some(Multipart {
                    part_size: multipart.part_size,
                    part_concurrency: multipart.part_concurrency,
                });
            }
            let (keys, offset) = (keys.unwrap_or(u64::MAX), *offset);
            let (tally, elapsed) = drive(
                ctx.clone(),
                load.stop(),
                load.warmup(),
                load.concurrency,
                move |i| (Op::Put, offset + i % keys),
            )
            .await;
            load_report("put", &ctx, load, tally, elapsed)
        }
        Command::Get {
            object,
            load,
            keys,
            verify_every,
        } => {
            let ctx = object_ctx(&cli, client, object, *verify_every);
            let keys = (*keys).max(1);
            let (tally, elapsed) = drive(
                ctx.clone(),
                load.stop(),
                load.warmup(),
                load.concurrency,
                move |i| (Op::Get, i % keys),
            )
            .await;
            load_report("get", &ctx, load, tally, elapsed)
        }
        Command::Mixed {
            object,
            load,
            keys,
            read_ratio,
            verify_every,
        } => {
            let ctx = object_ctx(&cli, client, object, *verify_every);
            let (keys, ratio) = ((*keys).max(1), *read_ratio);
            let (tally, elapsed) = drive(
                ctx.clone(),
                load.stop(),
                load.warmup(),
                load.concurrency,
                move |i| {
                    let op = if is_read(i, ratio) { Op::Get } else { Op::Put };
                    (op, i % keys)
                },
            )
            .await;
            load_report("mixed", &ctx, load, tally, elapsed)
        }
        Command::List {
            max_keys,
            delimiter,
            expect,
        } => list(&cli, &client, *max_keys, delimiter.as_deref(), *expect).await,
        Command::Delete { keys, concurrency } => {
            let ctx = ctx(&cli, client, SizeMix::fixed(0), 1);
            let (tally, elapsed) = drive(
                ctx.clone(),
                Stop::Count(*keys),
                Duration::ZERO,
                *concurrency,
                |i| (Op::Delete, i),
            )
            .await;
            let mut report = Report::new(
                "delete",
                *concurrency,
                elapsed,
                tally.total().summary(elapsed),
            );
            report.intervals = ctx_intervals(&ctx, elapsed);
            report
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
