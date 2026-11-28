//! Lists the test buckets, IAM users and IAM roles a conformance run against AWS leaked, and
//! with `--delete` removes them. Refuses to start unless CONFORMANCE_TARGET=aws; credentials and
//! region come from the usual AWS environment or profile (see docs/aws-verification.md).
//!
//!   cargo run -p conformance --example aws_sweep                          dry run
//!   cargo run -p conformance --example aws_sweep -- --delete              delete what is listed
//!   cargo run -p conformance --example aws_sweep -- --min-age 30m         (s, m, h or d; default 1h)
//!
//! Only names of the exact shapes `mucket-` + 20 hex, `mucket-u-` + 12 hex and `mucket-r-` + 12
//! hex are touched, and only when older than the minimum age, so a running suite is never swept.

use std::error::Error;
use std::process::ExitCode;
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

async fn list(t: &Target) -> Result<Vec<Found>> {
    let mut found = Vec::new();
    let mut buckets = t
        .client
        .list_buckets()
        .bucket_region(&t.region)
        .into_paginator()
        .items()
        .send();
    while let Some(bucket) = buckets.next().await {
        let bucket = bucket?;
        let name = bucket.name().unwrap_or_default();
        if is_test_bucket(name) {
            let created = bucket
                .creation_date()
                .ok_or_else(|| format!("bucket {name} has no creation date"))?;
            found.push(Found {
                kind: Kind::Bucket,
                name: name.to_owned(),
                created: system_time(created)?,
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
    let stale: Vec<Found> = found
        .into_iter()
        .filter(|f| old_enough(f.created, now, args.min_age))
        .collect();
    for f in &stale {
        let age = now.duration_since(f.created).unwrap_or_default().as_secs() / 60;
        println!("{:?} {} ({age} min old)", f.kind, f.name);
    }
    if !args.delete {
        println!("dry run: {} resources would be deleted", stale.len());
        return ExitCode::SUCCESS;
    }
    for kind in [Kind::Bucket, Kind::Role, Kind::User] {
        for f in stale.iter().filter(|f| f.kind == kind) {
            match kind {
                Kind::Bucket => t.destroy_bucket(&f.name).await,
                Kind::Role => t.destroy_role(&f.name).await,
                Kind::User => t.destroy_user(&f.name).await,
            }
            println!("deleted {:?} {}", f.kind, f.name);
        }
    }
    println!("deleted {} resources", stale.len());
    ExitCode::SUCCESS
}
