mod common;

use std::fs;
use std::path::Path;
use std::time::Duration;

use aws_sdk_s3::error::ProvideErrorMetadata as _;
use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};
use common::Mucket;

const ACCESS_KEY: &str = "filekey";
const SECRET_KEY: &str = "filesecret";

fn write_config(dir: &Path) -> String {
    let path = dir.join("mucket.toml");
    let data_dir = dir.join("data");
    fs::write(
        &path,
        format!(
            "data_dir = {:?}\nregion = \"eu-west-1\"\nfsync = false\n\
             root_access_key = \"{ACCESS_KEY}\"\nroot_secret_key = \"{SECRET_KEY}\"\n",
            data_dir.display().to_string(),
        ),
    )
    .unwrap();
    path.display().to_string()
}

async fn reported_region(vars: Vec<(&'static str, String)>, region: &str) -> Option<String> {
    let tmp = tempfile::tempdir().unwrap();
    let mut vars = vars;
    vars.push(("MUCKET_CONFIG", write_config(tmp.path())));
    let mut server = Mucket::spawn(tmp.path(), "server", vars);
    server.wait_healthy().await;
    let client = common::client(server.addr, region, ACCESS_KEY, SECRET_KEY);
    client
        .create_bucket()
        .bucket("located")
        .create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(BucketLocationConstraint::from(region))
                .build(),
        )
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e:?}: {}", server.stderr()));
    client
        .get_bucket_location()
        .bucket("located")
        .send()
        .await
        .unwrap()
        .location_constraint()
        .map(|c| c.as_str().to_owned())
}

#[tokio::test]
async fn config_file_sets_region_and_credentials() {
    let region = reported_region(Vec::new(), "eu-west-1").await;
    assert_eq!(region.as_deref(), Some("eu-west-1"));
}

#[tokio::test]
async fn env_overrides_the_config_file() {
    let region =
        reported_region(vec![("MUCKET_REGION", "us-west-2".to_owned())], "us-west-2").await;
    assert_eq!(region.as_deref(), Some("us-west-2"));
}

#[tokio::test]
async fn iam_settings_come_from_the_file_and_the_environment() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("mucket.toml");
    fs::write(
        &path,
        format!(
            "data_dir = {:?}\nfsync = false\nlog_format = \"json\"\n\
             root_access_key = \"{ACCESS_KEY}\"\nroot_secret_key = \"{SECRET_KEY}\"\n\
             account_id = \"111122223333\"\ntrust_forwarded_proto = 1\n\
             default_public_access_block = \"off\"\n\
             website_addr = \"127.0.0.1:0\"\nwebsite_domain = \"Web.Example.Test\"\n",
            tmp.path().join("data").display().to_string(),
        ),
    )
    .unwrap();
    let mut server = Mucket::spawn(
        tmp.path(),
        "server",
        vec![
            ("MUCKET_CONFIG", path.display().to_string()),
            ("MUCKET_ACCOUNT_ID", "123456789012".to_owned()),
        ],
    );
    let line = server
        .wait_for_log("configuration loaded", Duration::from_secs(30))
        .await;
    for field in [
        r#""account_id":"123456789012 (env)""#,
        r#""trust_forwarded_proto":"true (file)""#,
        r#""default_public_access_block":"false (file)""#,
        r#""website_addr":"127.0.0.1:0 (file)""#,
        r#""website_domain":"web.example.test (file)""#,
    ] {
        assert!(line.contains(field), "{field}: {line}");
    }
    let started = server
        .wait_for_log("mucket started", Duration::from_secs(30))
        .await;
    for field in [
        r#""website_addr":"127.0.0.1:"#,
        r#""website_domain":"web.example.test""#,
    ] {
        assert!(started.contains(field), "{field}: {started}");
    }
    server.wait_healthy().await;
}

#[tokio::test]
async fn bad_account_id_is_a_startup_error_naming_the_variable() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = Mucket::spawn(
        tmp.path(),
        "server",
        vec![
            ("MUCKET_ROOT_ACCESS_KEY", ACCESS_KEY.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", SECRET_KEY.to_owned()),
            (
                "MUCKET_DATA_DIR",
                tmp.path().join("data").display().to_string(),
            ),
            ("MUCKET_ACCOUNT_ID", "12345".to_owned()),
        ],
    );
    let status = server.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(2), "{}", server.stderr());
    assert!(
        server.stderr().contains("MUCKET_ACCOUNT_ID"),
        "{}",
        server.stderr()
    );
}

async fn new_bucket_public_access_block(setting: &str) -> Result<[Option<bool>; 4], String> {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = Mucket::spawn(
        tmp.path(),
        "server",
        vec![
            ("MUCKET_ROOT_ACCESS_KEY", ACCESS_KEY.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", SECRET_KEY.to_owned()),
            (
                "MUCKET_DATA_DIR",
                tmp.path().join("data").display().to_string(),
            ),
            ("MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK", setting.to_owned()),
        ],
    );
    server.wait_healthy().await;
    let client = common::client(server.addr, "us-east-1", ACCESS_KEY, SECRET_KEY);
    client
        .create_bucket()
        .bucket("guarded")
        .send()
        .await
        .unwrap_or_else(|e| panic!("{e:?}: {}", server.stderr()));
    match client
        .get_public_access_block()
        .bucket("guarded")
        .send()
        .await
    {
        Ok(out) => {
            let c = out
                .public_access_block_configuration()
                .expect("configuration");
            Ok([
                c.block_public_acls(),
                c.ignore_public_acls(),
                c.block_public_policy(),
                c.restrict_public_buckets(),
            ])
        }
        Err(e) => Err(e.code().unwrap_or_default().to_owned()),
    }
}

#[tokio::test]
async fn default_public_access_block_applies_to_new_buckets() {
    assert_eq!(
        new_bucket_public_access_block("on").await,
        Ok([Some(true); 4])
    );
    assert_eq!(
        new_bucket_public_access_block("off").await,
        Err("NoSuchPublicAccessBlockConfiguration".to_owned())
    );
}
