use std::collections::BTreeMap;
use std::time::Duration;

use hdrhistogram::Histogram;
use serde::Serialize;

const MIB: f64 = (1u64 << 20) as f64;
const MAX_LATENCY_US: u64 = 3_600_000_000;

/// Outcomes of one kind of request: latency of the successful ones, counts of the failed ones.
pub struct Stats {
    latency_us: Histogram<u64>,
    ok: u64,
    bytes: u64,
    errors: BTreeMap<String, u64>,
}

impl Default for Stats {
    fn default() -> Self {
        Self {
            latency_us: Histogram::new_with_bounds(1, MAX_LATENCY_US, 3)
                .expect("static histogram bounds are valid"),
            ok: 0,
            bytes: 0,
            errors: BTreeMap::new(),
        }
    }
}

impl Stats {
    pub fn success(&mut self, latency: Duration, bytes: u64) {
        let us = u64::try_from(latency.as_micros()).unwrap_or(u64::MAX);
        self.latency_us
            .saturating_record(us.clamp(1, MAX_LATENCY_US));
        self.ok += 1;
        self.bytes += bytes;
    }

    pub fn failure(&mut self, kind: &str) {
        *self.errors.entry(kind.to_owned()).or_default() += 1;
    }

    pub fn merge(&mut self, other: &Stats) {
        self.latency_us
            .add(&other.latency_us)
            .expect("histograms share bounds");
        self.ok += other.ok;
        self.bytes += other.bytes;
        for (kind, n) in &other.errors {
            *self.errors.entry(kind.clone()).or_default() += n;
        }
    }

    pub fn error_count(&self) -> u64 {
        self.errors.values().sum()
    }

    pub fn summary(&self, elapsed: Duration) -> Summary {
        let secs = elapsed.as_secs_f64();
        let rate = |x: f64| if secs > 0.0 { x / secs } else { 0.0 };
        let ms = |q: f64| self.latency_us.value_at_quantile(q) as f64 / 1000.0;
        let latency_ms = if self.ok == 0 {
            Latency::default()
        } else {
            Latency {
                p50: ms(0.5),
                p90: ms(0.9),
                p99: ms(0.99),
                p99_9: ms(0.999),
                max: self.latency_us.max() as f64 / 1000.0,
            }
        };
        Summary {
            requests: self.ok + self.error_count(),
            ok: self.ok,
            error_count: self.error_count(),
            errors: self.errors.clone(),
            bytes: self.bytes,
            requests_per_s: rate(self.ok as f64),
            mib_per_s: rate(self.bytes as f64 / MIB),
            latency_ms,
        }
    }
}

#[derive(Debug, Default, PartialEq, Serialize)]
pub struct Latency {
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub p99_9: f64,
    pub max: f64,
}

/// Rates count successful requests only, so failures never make a run look fast.
#[derive(Debug, Serialize)]
pub struct Summary {
    pub requests: u64,
    pub ok: u64,
    pub error_count: u64,
    pub errors: BTreeMap<String, u64>,
    pub bytes: u64,
    pub requests_per_s: f64,
    pub mib_per_s: f64,
    pub latency_ms: Latency,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub op: &'static str,
    /// 0 when sizes are mixed
    pub object_size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_mix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub multipart_part_size: Option<u64>,
    pub concurrency: usize,
    /// Load run before measuring; requests started in it are excluded
    pub warmup_s: f64,
    pub duration_s: f64,
    #[serde(flatten)]
    pub summary: Summary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listing: Option<Listing>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub by_op: BTreeMap<&'static str, Summary>,
    /// Per `op/size` when sizes are mixed
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub by_size: BTreeMap<String, Summary>,
    /// Requests by the interval they completed in, from the end of the warm-up
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub intervals: Vec<IntervalSummary>,
}

impl Report {
    pub fn new(op: &'static str, concurrency: usize, elapsed: Duration, summary: Summary) -> Self {
        Self {
            op,
            object_size: 0,
            size_mix: None,
            multipart_part_size: None,
            concurrency,
            warmup_s: 0.0,
            duration_s: elapsed.as_secs_f64(),
            summary,
            listing: None,
            by_op: BTreeMap::new(),
            by_size: BTreeMap::new(),
            intervals: Vec::new(),
        }
    }
}

/// One interval of a run; rates use the interval's length (shorter for the last one).
#[derive(Debug, PartialEq, Serialize)]
pub struct IntervalSummary {
    /// End of the interval, seconds after measuring began
    pub t_s: f64,
    pub ok: u64,
    pub error_count: u64,
    pub requests_per_s: f64,
    pub mib_per_s: f64,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

/// Summaries of per-interval stats; intervals after `elapsed` (requests finishing late) are
/// folded into the last one.
pub fn intervals(stats: &[Stats], interval: Duration, elapsed: Duration) -> Vec<IntervalSummary> {
    let n = (elapsed.as_nanos().div_ceil(interval.as_nanos()) as usize).max(1);
    let mut merged: Vec<Stats> = (0..n.min(stats.len())).map(|_| Stats::default()).collect();
    for (i, s) in stats.iter().enumerate() {
        if let Some(last) = merged.len().checked_sub(1) {
            merged[i.min(last)].merge(s);
        }
    }
    merged
        .iter()
        .enumerate()
        .map(|(i, s)| {
            let start = interval * i as u32;
            let end = if i + 1 == n {
                elapsed.max(start)
            } else {
                interval * (i as u32 + 1)
            };
            let sum = s.summary(end - start);
            IntervalSummary {
                t_s: end.as_secs_f64(),
                ok: sum.ok,
                error_count: sum.error_count,
                requests_per_s: sum.requests_per_s,
                mib_per_s: sum.mib_per_s,
                p50_ms: sum.latency_ms.p50,
                p99_ms: sum.latency_ms.p99,
                max_ms: sum.latency_ms.max,
            }
        })
        .collect()
}

#[derive(Debug, Serialize)]
pub struct Listing {
    pub pages: u64,
    pub keys: u64,
    pub common_prefixes: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn percentiles_and_rates() {
        let mut s = Stats::default();
        for i in 1..=1000 {
            s.success(ms(i), 1 << 20);
        }
        let sum = s.summary(Duration::from_secs(10));
        assert_eq!(sum.requests, 1000);
        assert_eq!(sum.ok, 1000);
        assert_eq!(sum.error_count, 0);
        assert!((sum.requests_per_s - 100.0).abs() < 1e-9);
        assert!((sum.mib_per_s - 100.0).abs() < 1e-9);
        let close = |got: f64, want: f64| (got - want).abs() <= want * 0.002;
        assert!(close(sum.latency_ms.p50, 500.0), "{:?}", sum.latency_ms);
        assert!(close(sum.latency_ms.p90, 900.0), "{:?}", sum.latency_ms);
        assert!(close(sum.latency_ms.p99, 990.0), "{:?}", sum.latency_ms);
        assert!(close(sum.latency_ms.p99_9, 999.0), "{:?}", sum.latency_ms);
        assert!(close(sum.latency_ms.max, 1000.0), "{:?}", sum.latency_ms);
    }

    #[test]
    fn failures_count_as_requests_but_not_throughput() {
        let mut s = Stats::default();
        s.success(ms(5), 4096);
        s.failure("transport");
        s.failure("transport");
        s.failure("NoSuchKey");
        let sum = s.summary(Duration::from_secs(1));
        assert_eq!(sum.requests, 4);
        assert_eq!(sum.ok, 1);
        assert_eq!(sum.error_count, 3);
        assert_eq!(sum.errors["transport"], 2);
        assert_eq!(sum.errors["NoSuchKey"], 1);
        assert!((sum.requests_per_s - 1.0).abs() < 1e-9);
        assert!((sum.mib_per_s - 4096.0 / MIB).abs() < 1e-12);
    }

    #[test]
    fn no_successes_reports_zero_latency() {
        let mut s = Stats::default();
        s.failure("timeout");
        let sum = s.summary(Duration::ZERO);
        assert_eq!(sum.latency_ms, Latency::default());
        assert_eq!(sum.requests_per_s, 0.0);
    }

    #[test]
    fn merge_adds_everything() {
        let mut a = Stats::default();
        a.success(ms(1), 10);
        a.failure("x");
        let mut b = Stats::default();
        b.success(ms(3), 20);
        b.failure("x");
        b.failure("y");
        a.merge(&b);
        let sum = a.summary(Duration::from_secs(1));
        assert_eq!((sum.ok, sum.bytes, sum.error_count), (2, 30, 3));
        assert_eq!(sum.errors["x"], 2);
        assert!((sum.latency_ms.max - 3.0).abs() < 0.01);
    }

    #[test]
    fn latency_is_clamped_into_histogram_range() {
        let mut s = Stats::default();
        s.success(Duration::ZERO, 0);
        s.success(Duration::from_secs(10_000), 0);
        let sum = s.summary(Duration::from_secs(1));
        assert_eq!(sum.ok, 2);
        assert!(sum.latency_ms.max >= 3_600_000.0 * 0.999);
    }

    #[test]
    fn report_json_shape() {
        let mut s = Stats::default();
        s.success(ms(2), 4096);
        let mut report = Report::new(
            "put",
            8,
            Duration::from_secs(1),
            s.summary(Duration::from_secs(1)),
        );
        report.object_size = 4096;
        let v: serde_json::Value = serde_json::to_value(&report).unwrap();
        for field in [
            "op",
            "object_size",
            "concurrency",
            "requests",
            "errors",
            "warmup_s",
            "duration_s",
            "requests_per_s",
            "mib_per_s",
        ] {
            assert!(v.get(field).is_some(), "missing {field}: {v}");
        }
        for q in ["p50", "p90", "p99", "p99_9", "max"] {
            assert!(v["latency_ms"].get(q).is_some(), "missing {q}: {v}");
        }
        assert!(v.get("listing").is_none());
        assert!(v.get("size_mix").is_none());
        assert!(v.get("intervals").is_none());
        assert!(v.get("by_op").is_none());
    }

    #[test]
    fn intervals_rate_by_their_own_length_and_fold_late_requests() {
        let mut stats: Vec<Stats> = (0..4).map(|_| Stats::default()).collect();
        for _ in 0..10 {
            stats[0].success(ms(1), 1 << 20);
        }
        for _ in 0..4 {
            stats[1].success(ms(2), 1 << 20);
        }
        stats[2].failure("timeout");
        stats[3].success(ms(9), 1 << 20);
        let out = intervals(&stats, Duration::from_secs(2), Duration::from_secs(5));
        assert_eq!(out.len(), 3);
        assert_eq!((out[0].t_s, out[0].ok), (2.0, 10));
        assert!((out[0].requests_per_s - 5.0).abs() < 1e-9);
        assert!((out[1].mib_per_s - 2.0).abs() < 1e-9);
        assert_eq!((out[2].t_s, out[2].ok, out[2].error_count), (5.0, 1, 1));
        assert!((out[2].requests_per_s - 1.0).abs() < 1e-9);
        assert!((out[2].max_ms - 9.0).abs() < 0.01);
        assert!(intervals(&[], Duration::from_secs(1), Duration::ZERO).is_empty());
    }
}
