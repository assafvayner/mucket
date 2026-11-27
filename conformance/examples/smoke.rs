//! Smoke client for a running Mucket, used by `scripts/docker-smoke.sh`.
//!
//! Reads SMOKE_ENDPOINT, SMOKE_ACCESS_KEY, SMOKE_SECRET_KEY and SMOKE_REGION (default
//! us-east-1) from the environment. Commands:
//!   roundtrip           create a bucket, put, get and compare, list, delete, delete the bucket
//!   put BUCKET KEY      create BUCKET and store the smoke object under KEY
//!   check BUCKET KEY    read KEY and compare it with the smoke object

use std::error::Error;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};

const DEFAULT_REGION: &str = "us-east-1";
const OBJECT_LEN: usize = 1 << 20;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn var(name: &str) -> Result<String> {
    std::env::var(name).map_err(|_| format!("{name} must be set").into())
}

fn body() -> Vec<u8> {
    (0..OBJECT_LEN).map(|i| (i % 251) as u8).collect()
}

struct Smoke {
    client: Client,
    region: String,
}

impl Smoke {
    fn from_env() -> Result<Smoke> {
        let region = std::env::var("SMOKE_REGION").unwrap_or_else(|_| DEFAULT_REGION.to_owned());
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(var("SMOKE_ENDPOINT")?)
            .region(Region::new(region.clone()))
            .credentials_provider(Credentials::new(
                var("SMOKE_ACCESS_KEY")?,
                var("SMOKE_SECRET_KEY")?,
                None,
                None,
                "smoke",
            ))
            .force_path_style(true)
            .build();
        Ok(Smoke {
            client: Client::from_conf(config),
            region,
        })
    }

    async fn create_bucket(&self, bucket: &str) -> Result<()> {
        let mut request = self.client.create_bucket().bucket(bucket);
        if self.region != DEFAULT_REGION {
            request = request.create_bucket_configuration(
                CreateBucketConfiguration::builder()
                    .location_constraint(BucketLocationConstraint::from(self.region.as_str()))
                    .build(),
            );
        }
        request.send().await?;
        println!("created bucket {bucket}");
        Ok(())
    }

    async fn put(&self, bucket: &str, key: &str) -> Result<()> {
        self.client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(body()))
            .send()
            .await?;
        println!("put {bucket}/{key} ({OBJECT_LEN} bytes)");
        Ok(())
    }

    async fn check(&self, bucket: &str, key: &str) -> Result<()> {
        let got = self
            .client
            .get_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await?
            .body
            .collect()
            .await?
            .to_vec();
        if got != body() {
            return Err(format!("{bucket}/{key}: body differs ({} bytes)", got.len()).into());
        }
        println!("got {bucket}/{key}: body matches");
        Ok(())
    }

    async fn roundtrip(&self) -> Result<()> {
        let bucket = conformance::random_bucket_name();
        let key = "smoke/object.bin";
        self.create_bucket(&bucket).await?;
        self.put(&bucket, key).await?;
        self.check(&bucket, key).await?;

        let listed: Vec<String> = self
            .client
            .list_objects_v2()
            .bucket(&bucket)
            .send()
            .await?
            .contents()
            .iter()
            .filter_map(|o| o.key().map(str::to_owned))
            .collect();
        if listed != [key] {
            return Err(format!("{bucket}: listed {listed:?}, expected [{key:?}]").into());
        }
        println!("listed {bucket}: {listed:?}");

        self.client
            .delete_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await?;
        println!("deleted {bucket}/{key}");
        self.client.delete_bucket().bucket(&bucket).send().await?;
        println!("deleted bucket {bucket}");
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let smoke = Smoke::from_env()?;
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["roundtrip"] => smoke.roundtrip().await,
        ["put", bucket, key] => {
            smoke.create_bucket(bucket).await?;
            smoke.put(bucket, key).await
        }
        ["check", bucket, key] => smoke.check(bucket, key).await,
        _ => Err("usage: smoke roundtrip | put BUCKET KEY | check BUCKET KEY".into()),
    }
}
