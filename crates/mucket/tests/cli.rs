mod common;

use std::path::Path;
use std::process::Command;
use std::time::Duration;

use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};
use common::Mucket;

const ACCESS_KEY: &str = "flagkey";
const SECRET_KEY: &str = "flagsecret";

fn flags(tmp: &Path, config: &Path) -> Vec<String> {
    [
        "--root-access-key",
        ACCESS_KEY,
        "--root-secret-key",
        SECRET_KEY,
        "--data-dir",
        &tmp.join("data").display().to_string(),
        "--api-addr",
        &common::free_addr().to_string(),
        "--website-addr",
        "127.0.0.1:0",
        "--region",
        "eu-west-1",
        "--config",
        &config.display().to_string(),
    ]
    .map(str::to_owned)
    .to_vec()
}

fn start(tmp: &tempfile::TempDir, vars: Vec<(&'static str, String)>) -> Mucket {
    let flags = flags(tmp.path(), &common::empty_config(tmp.path()));
    let args: Vec<&str> = flags.iter().map(String::as_str).collect();
    Mucket::spawn_with_args(tmp.path(), "server", vars, &args)
}

#[tokio::test]
async fn flags_configure_a_server_without_env() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = start(&tmp, Vec::new());
    server.wait_healthy().await;
    let client = common::client(server.addr, "eu-west-1", ACCESS_KEY, SECRET_KEY);
    let buckets = client.list_buckets().send().await.unwrap();
    assert!(buckets.buckets().is_empty());
}

#[tokio::test]
async fn flag_beats_env_end_to_end() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = start(&tmp, vec![("MUCKET_REGION", "us-east-1".to_owned())]);
    server.wait_healthy().await;
    let client = common::client(server.addr, "eu-west-1", ACCESS_KEY, SECRET_KEY);
    client
        .create_bucket()
        .bucket("located")
        .create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(BucketLocationConstraint::EuWest1)
                .build(),
        )
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e:?}: {}", server.stderr()));
    let location = client
        .get_bucket_location()
        .bucket("located")
        .send()
        .await
        .unwrap();
    assert_eq!(
        location.location_constraint().map(|c| c.as_str()),
        Some("eu-west-1")
    );
    let warning = server
        .wait_for_log(
            "flag overrides a different environment value",
            Duration::from_secs(5),
        )
        .await;
    assert!(warning.contains("region"), "{warning}");
}

#[tokio::test]
async fn startup_log_reports_value_and_source() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = start(&tmp, Vec::new());
    let line = server
        .wait_for_log("configuration loaded", Duration::from_secs(30))
        .await;
    assert!(line.contains("eu-west-1 (flag)"), "{line}");
    assert!(line.contains("region"), "{line}");
}

#[test]
fn help_and_version_exit_0() {
    let bin = env!("CARGO_BIN_EXE_mucket");
    let help = Command::new(bin)
        .arg("--help")
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(help.status.code(), Some(0));
    let help = String::from_utf8_lossy(&help.stdout);
    assert!(help.contains("--api-addr"), "{help}");
    assert!(help.contains("MUCKET_API_ADDR"), "{help}");
    let version = Command::new(bin)
        .arg("--version")
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(version.status.code(), Some(0));
    assert_eq!(
        String::from_utf8_lossy(&version.stdout).trim(),
        "mucket 0.1.0"
    );
}

#[test]
fn unknown_flag_exits_2() {
    let out = Command::new(env!("CARGO_BIN_EXE_mucket"))
        .arg("--no-such-flag")
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--no-such-flag"));
}
