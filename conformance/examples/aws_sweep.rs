//! Lists the test buckets, IAM users and IAM roles a conformance run against AWS leaked, and
//! with `--delete` removes them. Refuses to start unless CONFORMANCE_TARGET=aws; credentials and
//! region come from the usual AWS environment or profile (see docs/aws-verification.md).
//!
//!   cargo run -p conformance --example aws_sweep                          dry run
//!   cargo run -p conformance --example aws_sweep -- --delete              delete what is listed
//!   cargo run -p conformance --example aws_sweep -- --min-age 30m         (s, m, h or d; default 1h)
//!
//! Only names of the exact shapes `mucket-` + 20 hex (optionally `-` and one digit 1-9),
//! `mucket-u-` + 12 hex and `mucket-r-` + 12 hex are touched, and only when older than the minimum
//! age, so a running suite is never swept; younger ones are listed as `young (skipped)`. Buckets
//! are found in every region (ListBuckets is global) and deleted through their own region.

use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use conformance::Target;
use conformance::sweep::{is_test_bucket, is_test_role, is_test_user, old_enough};

const USAGE: &str =
    "usage: cargo run -p conformance --example aws_sweep [-- [--delete] [--min-age <n>(s|m|h|d)]]";
const DEFAULT_MIN_AGE: Duration = Duration::from_secs(3600);

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bucket,
    User,
    Role,
}

struct Found {
    kind: Kind,
    name: String,
    created: SystemTime,
    /// A bucket's region.
    region: Option<String>,
}

struct Args {
    delete: bool,
    min_age: Duration,
}

fn parse_age(text: &str) -> Option<Duration> {
    let unit = match text.chars().last()? {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86_400,
        _ => return None,
    };
    let n: u64 = text[..text.len() - 1].parse().ok()?;
    Some(Duration::from_secs(n.checked_mul(unit)?))
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Option<Args> {
    let mut out = Args {
        delete: false,
        min_age: DEFAULT_MIN_AGE,
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--delete" => out.delete = true,
            "--min-age" => out.min_age = parse_age(&args.next()?)?,
            _ => return None,
        }
    }
    Some(out)
}

fn system_time(date: &aws_sdk_s3::primitives::DateTime) -> Result<SystemTime> {
    SystemTime::try_from(*date).map_err(|e| format!("creation date {date}: {e}").into())
}

/// The region of `bucket`: the one ListBuckets reported, else GetBucketLocation's (an empty
/// constraint is us-east-1, `EU` is eu-west-1).
async fn bucket_region(t: &Target, bucket: &aws_sdk_s3::types::Bucket) -> Result<String> {
    if let Some(region) = bucket.bucket_region().filter(|r| !r.is_empty()) {
        return Ok(region.to_owned());
    }
    let name = bucket.name().unwrap_or_default();
    let location = t.client.get_bucket_location().bucket(name).send().await?;
    Ok(match location.location_constraint().map(|c| c.as_str()) {
        None | Some("") => "us-east-1".to_owned(),
        Some("EU") => "eu-west-1".to_owned(),
        Some(region) => region.to_owned(),
    })
}

async fn list(t: &Target) -> Result<Vec<Found>> {
    let mut found = Vec::new();
    let mut buckets = t.client.list_buckets().into_paginator().items().send();
    while let Some(bucket) = buckets.next().await {
        let bucket = bucket?;
        let name = bucket.name().unwrap_or_default();
        if is_test_bucket(name) {
            let created = bucket
                .creation_date()
                .ok_or_else(|| format!("bucket {name} has no creation date"))?;
            let region = match bucket_region(t, &bucket).await {
                Ok(region) => region,
                Err(e) => {
                    println!("region unknown (skipped): {name}: {e}");
                    continue;
                }
            };
            found.push(Found {
                kind: Kind::Bucket,
                name: name.to_owned(),
                created: system_time(created)?,
                region: Some(region),
            });
        }
    }
    let mut users = t.iam.list_users().into_paginator().items().send();
    while let Some(user) = users.next().await {
        let user = user?;
        if is_test_user(user.user_name()) {
            found.push(Found {
                kind: Kind::User,
                name: user.user_name().to_owned(),
                created: system_time(user.create_date())?,
                region: None,
            });
        }
    }
    let mut roles = t.iam.list_roles().into_paginator().items().send();
    while let Some(role) = roles.next().await {
        let role = role?;
        if is_test_role(role.role_name()) {
            found.push(Found {
                kind: Kind::Role,
                name: role.role_name().to_owned(),
                created: system_time(role.create_date())?,
                region: None,
            });
        }
    }
    Ok(found)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let Some(args) = parse_args(std::env::args().skip(1)) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    if std::env::var("CONFORMANCE_TARGET").as_deref() != Ok("aws") {
        eprintln!("aws_sweep: refusing to start: CONFORMANCE_TARGET must be aws");
        return ExitCode::from(2);
    }
    let t = Target::aws().await;
    let found = match list(&t).await {
        Ok(found) => found,
        Err(e) => {
            eprintln!("aws_sweep: listing: {e}");
            return ExitCode::FAILURE;
        }
    };
    let now = SystemTime::now();
    let (stale, young): (Vec<Found>, Vec<Found>) = found
        .into_iter()
        .partition(|f| old_enough(f.created, now, args.min_age));
    let describe = |f: &Found| {
        let age = now.duration_since(f.created).unwrap_or_default().as_secs() / 60;
        match &f.region {
            Some(region) => format!("{:?} {} in {region} ({age} min old)", f.kind, f.name),
            None => format!("{:?} {} ({age} min old)", f.kind, f.name),
        }
    };
    for f in &stale {
        println!("{}", describe(f));
    }
    if !args.delete {
        for f in &young {
            println!("young (skipped): {}", describe(f));
        }
        println!(
            "dry run: {} resources would be deleted; {} younger than --min-age skipped",
            stale.len(),
            young.len()
        );
        return ExitCode::SUCCESS;
    }
    // Each deletion runs as a task of its own, so that one that fails (a panic in the harness's
    // destroy_*) is reported and the others still run.
    let t = Arc::new(t);
    let mut failed = Vec::new();
    for kind in [Kind::Bucket, Kind::Role, Kind::User] {
        for f in stale.iter().filter(|f| f.kind == kind) {
            let task = {
                let t = Arc::clone(&t);
                let (name, region) = (f.name.clone(), f.region.clone());
                tokio::spawn(async move {
                    match kind {
                        Kind::Bucket => {
                            let region = region.as_deref().unwrap_or(&t.region);
                            t.destroy_bucket_in(&name, region).await;
                        }
                        Kind::Role => t.destroy_role(&name).await,
                        Kind::User => t.destroy_user(&name).await,
                    }
                })
            };
            match task.await {
                Ok(()) => println!("deleted {:?} {}", f.kind, f.name),
                Err(e) => {
                    eprintln!("aws_sweep: not deleted: {:?} {}: {e}", f.kind, f.name);
                    failed.push(describe(f));
                }
            }
        }
    }
    println!(
        "deleted {} resources; {} not deleted",
        stale.len() - failed.len(),
        failed.len()
    );
    if failed.is_empty() {
        ExitCode::SUCCESS
    } else {
        for f in &failed {
            println!("not deleted: {f}");
        }
        ExitCode::FAILURE
    }
}
