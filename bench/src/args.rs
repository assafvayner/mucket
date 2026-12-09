use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use crate::mix::SizeMix;

#[derive(Debug, Parser)]
#[command(name = "mucket-bench", about = "S3 load generator for Mucket")]
pub struct Cli {
    /// S3 endpoint, e.g. http://127.0.0.1:9000
    #[arg(long, env = "MUCKET_BENCH_ENDPOINT")]
    pub endpoint: String,
    #[arg(long, env = "MUCKET_BENCH_ACCESS_KEY")]
    pub access_key: String,
    #[arg(long, env = "MUCKET_BENCH_SECRET_KEY", hide_env_values = true)]
    pub secret_key: String,
    #[arg(long, env = "MUCKET_BENCH_REGION", default_value = "us-east-1")]
    pub region: String,
    #[arg(long, default_value = "bench")]
    pub bucket: String,
    /// Prefix of every key; key i is `<prefix><i as 10 digits>`
    #[arg(long, default_value = "bench/")]
    pub prefix: String,
    /// Per-request deadline (body included); a request past it counts as a `timeout` error
    #[arg(long, default_value = "600s", value_parser = parse_duration)]
    pub timeout: Duration,
    /// Length of the throughput and latency samples reported in `intervals`
    #[arg(long, default_value = "1s", value_parser = parse_positive_duration)]
    pub interval: Duration,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// PUT objects of one size (creates the bucket if missing)
    Put {
        #[command(flatten)]
        object: ObjectArgs,
        #[command(flatten)]
        load: Load,
        /// Wrap key indexes at this many distinct keys (default: one key per request)
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        keys: Option<u64>,
        /// Index of the first key written
        #[arg(long, default_value_t = 0)]
        offset: u64,
        #[command(flatten)]
        multipart: MultipartArgs,
    },
    /// GET objects written earlier by `put` with the same size, prefix and key count
    Get {
        #[command(flatten)]
        object: ObjectArgs,
        #[command(flatten)]
        load: Load,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        keys: u64,
        /// Verify a CRC32 of every Nth GET body (length is always verified)
        #[arg(long, default_value_t = 16)]
        verify_every: u64,
    },
    /// GETs and PUTs over the same keys; PUTs overwrite with identical bodies
    Mixed {
        #[command(flatten)]
        object: ObjectArgs,
        #[command(flatten)]
        load: Load,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        keys: u64,
        /// Fraction of requests that are GETs, 0.0..=1.0
        #[arg(long, default_value_t = 0.9, value_parser = parse_ratio)]
        read_ratio: f64,
        #[arg(long, default_value_t = 16)]
        verify_every: u64,
    },
    /// Page through every key under the prefix
    List {
        #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(i32).range(1..))]
        max_keys: i32,
        #[arg(long)]
        delimiter: Option<String>,
        /// Fail unless the listing returns exactly this many keys plus common prefixes
        #[arg(long)]
        expect: Option<u64>,
    },
    /// DELETE keys 0..keys
    Delete {
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        keys: u64,
        #[arg(long, short = 'c', default_value_t = 1, value_parser = parse_concurrency)]
        concurrency: usize,
    },
}

#[derive(Debug, Args)]
#[group(required = true, multiple = false, id = "object_size")]
pub struct ObjectArgs {
    /// Object size: bytes, or with a KiB/MiB/GiB (or K/M/G) suffix
    #[arg(long, group = "object_size", value_parser = parse_size)]
    pub size: Option<u64>,
    /// Weighted sizes instead of one, e.g. `5000:70,5000000:25,64000000:4,1000000000:1`
    /// (weights by request count); key i always gets the same size
    #[arg(long, group = "object_size", value_parser = SizeMix::parse)]
    pub size_mix: Option<SizeMix>,
}

impl ObjectArgs {
    pub fn mix(&self) -> SizeMix {
        match (&self.size_mix, self.size) {
            (Some(mix), _) => mix.clone(),
            (None, Some(size)) => SizeMix::fixed(size),
            (None, None) => unreachable!("clap requires --size or --size-mix"),
        }
    }
}

#[derive(Debug, Args)]
pub struct MultipartArgs {
    /// Upload each object with CreateMultipartUpload / UploadPart / CompleteMultipartUpload
    #[arg(long)]
    pub multipart: bool,
    #[arg(long, default_value = "8MiB", requires = "multipart", value_parser = parse_size)]
    pub part_size: u64,
    /// Parts of one object uploaded at once
    #[arg(long, default_value_t = 1, requires = "multipart", value_parser = parse_concurrency)]
    pub part_concurrency: usize,
}

#[derive(Debug, Args)]
#[group(required = true, multiple = false, id = "amount")]
pub struct Amount {
    /// Number of requests
    #[arg(long, group = "amount", value_parser = clap::value_parser!(u64).range(1..))]
    pub count: Option<u64>,
    /// Run for this long, e.g. 30s, 2m, 500ms
    #[arg(long, group = "amount", value_parser = parse_positive_duration)]
    pub duration: Option<Duration>,
}

#[derive(Debug, Args)]
pub struct Load {
    #[command(flatten)]
    pub amount: Amount,
    #[arg(long, short = 'c', default_value_t = 1, value_parser = parse_concurrency)]
    pub concurrency: usize,
    /// Run the load this long before `--duration` starts; requests started during it are not reported
    #[arg(long, conflicts_with = "count", value_parser = parse_duration)]
    pub warmup: Option<Duration>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    Count(u64),
    After(Duration),
}

impl Load {
    pub fn stop(&self) -> Stop {
        match (self.amount.count, self.amount.duration) {
            (Some(n), _) => Stop::Count(n),
            (None, Some(d)) => Stop::After(d),
            (None, None) => unreachable!("clap requires --count or --duration"),
        }
    }

    pub fn warmup(&self) -> Duration {
        self.warmup.unwrap_or_default()
    }
}

pub fn parse_size(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, unit) = s.split_at(split);
    let n: u64 = digits
        .parse()
        .map_err(|_| format!("{s:?} is not a size: expected digits then an optional unit"))?;
    let shift = match unit.trim() {
        "" | "B" => 0,
        "K" | "KiB" | "k" => 10,
        "M" | "MiB" => 20,
        "G" | "GiB" => 30,
        other => {
            return Err(format!(
                "unknown size unit {other:?}: use B, KiB, MiB or GiB"
            ));
        }
    };
    n.checked_mul(1 << shift)
        .ok_or_else(|| format!("{s:?} overflows"))
}

pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, unit) = s.split_at(split);
    let n: u64 = digits
        .parse()
        .map_err(|_| format!("{s:?} is not a duration: expected digits then ms, s, m or h"))?;
    match unit {
        "ms" => Ok(Duration::from_millis(n)),
        "" | "s" => Ok(Duration::from_secs(n)),
        "m" => Ok(Duration::from_secs(n * 60)),
        "h" => Ok(Duration::from_secs(n * 3600)),
        other => Err(format!(
            "unknown duration unit {other:?}: use ms, s, m or h"
        )),
    }
}

fn parse_positive_duration(s: &str) -> Result<Duration, String> {
    match parse_duration(s)? {
        d if d.is_zero() => Err(format!("{s:?} must be longer than zero")),
        d => Ok(d),
    }
}

fn parse_ratio(s: &str) -> Result<f64, String> {
    match s.parse::<f64>() {
        Ok(r) if (0.0..=1.0).contains(&r) => Ok(r),
        _ => Err(format!("{s:?} is not a ratio between 0 and 1")),
    }
}

fn parse_concurrency(s: &str) -> Result<usize, String> {
    match s.parse::<usize>() {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(format!("{s:?} is not a positive concurrency")),
    }
}

pub fn key(prefix: &str, index: u64) -> String {
    format!("{prefix}{index:010}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        let base = [
            "mucket-bench",
            "--endpoint",
            "http://127.0.0.1:9000",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
        ];
        Cli::try_parse_from(base.iter().chain(args))
    }

    #[test]
    fn sizes() {
        assert_eq!(parse_size("4096"), Ok(4096));
        assert_eq!(parse_size("4KiB"), Ok(4096));
        assert_eq!(parse_size("4K"), Ok(4096));
        assert_eq!(parse_size("1MiB"), Ok(1 << 20));
        assert_eq!(parse_size("256M"), Ok(256 << 20));
        assert_eq!(parse_size("1GiB"), Ok(1 << 30));
        assert_eq!(parse_size("0"), Ok(0));
        assert!(parse_size("MiB").is_err());
        assert!(parse_size("1TiB").is_err());
        assert!(parse_size("1.5MiB").is_err());
        assert!(parse_size("99999999999999999G").is_err());
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration("30s"), Ok(Duration::from_secs(30)));
        assert_eq!(parse_duration("30"), Ok(Duration::from_secs(30)));
        assert_eq!(parse_duration("500ms"), Ok(Duration::from_millis(500)));
        assert_eq!(parse_duration("2m"), Ok(Duration::from_secs(120)));
        assert_eq!(parse_duration("1h"), Ok(Duration::from_secs(3600)));
        assert!(parse_duration("1d").is_err());
        assert!(parse_duration("s").is_err());
    }

    #[test]
    fn put_with_count() {
        let cli = parse(&["put", "--size", "4KiB", "--count", "20000", "-c", "32"]).unwrap();
        let Command::Put {
            object,
            load,
            keys,
            offset,
            multipart,
        } = cli.command
        else {
            panic!("not put: {:?}", cli.command);
        };
        assert_eq!(object.size, Some(4096));
        assert_eq!(object.mix(), SizeMix::fixed(4096));
        assert!(!multipart.multipart);
        assert_eq!(cli.interval, Duration::from_secs(1));
        assert_eq!(load.stop(), Stop::Count(20_000));
        assert_eq!(load.concurrency, 32);
        assert_eq!(keys, None);
        assert_eq!(offset, 0);
        assert_eq!(cli.bucket, "bench");
        assert_eq!(cli.prefix, "bench/");
        assert_eq!(cli.timeout, Duration::from_secs(600));
    }

    #[test]
    fn get_with_duration() {
        let cli = parse(&[
            "--prefix",
            "hc/",
            "get",
            "--size",
            "4KiB",
            "--keys",
            "1000",
            "--duration",
            "30s",
            "--concurrency",
            "256",
        ])
        .unwrap();
        let Command::Get {
            load,
            keys,
            verify_every,
            ..
        } = cli.command
        else {
            panic!("not get: {:?}", cli.command);
        };
        assert_eq!(load.stop(), Stop::After(Duration::from_secs(30)));
        assert_eq!(load.concurrency, 256);
        assert_eq!(keys, 1000);
        assert_eq!(verify_every, 16);
        assert_eq!(cli.prefix, "hc/");
        assert_eq!(load.warmup(), Duration::ZERO);
    }

    #[test]
    fn warmup_needs_a_duration() {
        let cli = parse(&["put", "--size", "1", "--duration", "20s", "--warmup", "3s"]).unwrap();
        let Command::Put { load, .. } = cli.command else {
            panic!("not put");
        };
        assert_eq!(load.warmup(), Duration::from_secs(3));
        assert_eq!(load.stop(), Stop::After(Duration::from_secs(20)));
        assert!(parse(&["put", "--size", "1", "--count", "5", "--warmup", "3s"]).is_err());
    }

    #[test]
    fn count_and_duration_are_exclusive_and_one_is_required() {
        assert!(parse(&["put", "--size", "1", "--count", "1", "--duration", "1s"]).is_err());
        assert!(parse(&["put", "--size", "1"]).is_err());
    }

    #[test]
    fn size_mix_and_multipart() {
        let cli = parse(&[
            "--interval",
            "10s",
            "put",
            "--size-mix",
            "5000:70,5000000:30",
            "--duration",
            "3m",
            "--multipart",
            "--part-size",
            "16MiB",
            "--part-concurrency",
            "4",
        ])
        .unwrap();
        assert_eq!(cli.interval, Duration::from_secs(10));
        let Command::Put {
            object, multipart, ..
        } = cli.command
        else {
            panic!("not put");
        };
        assert_eq!(object.size, None);
        assert_eq!(object.mix().sizes().collect::<Vec<_>>(), [5000, 5_000_000]);
        assert!(multipart.multipart);
        assert_eq!(multipart.part_size, 16 << 20);
        assert_eq!(multipart.part_concurrency, 4);

        let cli = parse(&["put", "--size", "1GiB", "--count", "1", "--multipart"]).unwrap();
        let Command::Put { multipart, .. } = cli.command else {
            panic!("not put");
        };
        assert_eq!(multipart.part_size, 8 << 20);
        assert_eq!(multipart.part_concurrency, 1);

        assert!(parse(&["put", "--size", "1", "--size-mix", "1:1", "--count", "1"]).is_err());
        assert!(parse(&["put", "--count", "1"]).is_err());
        assert!(parse(&["put", "--size", "1", "--count", "1", "--part-size", "5MiB"]).is_err());
        assert!(parse(&["--interval", "0s", "put", "--size", "1", "--count", "1"]).is_err());
    }

    #[test]
    fn rejects_bad_values() {
        assert!(parse(&["put", "--size", "1", "--count", "1", "-c", "0"]).is_err());
        assert!(
            parse(&[
                "mixed",
                "--size",
                "1",
                "--keys",
                "1",
                "--count",
                "1",
                "--read-ratio",
                "1.5"
            ])
            .is_err()
        );
        assert!(parse(&["get", "--size", "1", "--count", "1"]).is_err());
    }

    #[test]
    fn rejects_zero_work() {
        for op in ["put", "get", "mixed"] {
            assert!(parse(&[op, "--size", "1", "--count", "1", "--keys", "0"]).is_err());
            assert!(parse(&[op, "--size", "1", "--count", "0", "--keys", "1"]).is_err());
            assert!(parse(&[op, "--size", "1", "--duration", "0s", "--keys", "1"]).is_err());
        }
        assert!(parse(&["delete", "--keys", "0"]).is_err());
        assert!(parse(&["delete", "--keys", "1", "-c", "0"]).is_err());
        assert!(parse(&["list", "--max-keys", "0"]).is_err());
    }

    #[test]
    fn list_and_delete() {
        let cli = parse(&["list", "--delimiter", "/", "--expect", "100000"]).unwrap();
        let Command::List {
            max_keys,
            delimiter,
            expect,
        } = cli.command
        else {
            panic!("not list");
        };
        assert_eq!(max_keys, 1000);
        assert_eq!(delimiter.as_deref(), Some("/"));
        assert_eq!(expect, Some(100_000));

        let cli = parse(&["delete", "--keys", "5", "-c", "4"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Delete {
                keys: 5,
                concurrency: 4
            }
        ));
    }

    #[test]
    fn keys_sort_in_index_order() {
        assert_eq!(key("p/", 7), "p/0000000007");
        assert!(key("p/", 9) < key("p/", 10));
    }
}
