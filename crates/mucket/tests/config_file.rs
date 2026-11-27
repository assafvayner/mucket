mod common;

use std::fs;
use std::path::Path;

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
