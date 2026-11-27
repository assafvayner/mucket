//! Smoke client for a running Mucket, used by `scripts/docker-smoke.sh`.
//!
//! Reads SMOKE_ENDPOINT, SMOKE_ACCESS_KEY, SMOKE_SECRET_KEY and SMOKE_REGION (default
//! us-east-1) from the environment. Commands:
//!   roundtrip           create a bucket, put, get and compare, list, delete, delete the bucket
//!   put BUCKET KEY      create BUCKET and store the smoke object under KEY
//!   check BUCKET KEY    read KEY and compare it with the smoke object
//!   mp-begin BUCKET KEY             create BUCKET if absent, start a multipart upload of KEY and
//!                                   upload part 1 (5 MiB); prints `etag <part 1 ETag>` and
//!                                   `upload-id <id>`
//!   mp-finish BUCKET KEY ID ETAG    check ListParts shows exactly part 1 with ETAG and 5 MiB,
//!                                   upload part 2 (1 MiB), complete, compare the object

use std::error::Error;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketLocationConstraint, CompletedMultipartUpload, CompletedPart, CreateBucketConfiguration,
};

const DEFAULT_REGION: &str = "us-east-1";
const OBJECT_LEN: usize = 1 << 20;
const PART_1_LEN: usize = 5 << 20;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn var(name: &str) -> Result<String> {
    std::env::var(name).map_err(|_| format!("{name} must be set").into())
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

fn body() -> Vec<u8> {
    pattern(OBJECT_LEN)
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

    async fn mp_begin(&self, bucket: &str, key: &str) -> Result<()> {
        if self
            .client
            .head_bucket()
            .bucket(bucket)
            .send()
            .await
            .is_err()
        {
            self.create_bucket(bucket).await?;
        }
        let id = self
            .client
            .create_multipart_upload()
            .bucket(bucket)
            .key(key)
            .send()
            .await?
            .upload_id()
            .ok_or("CreateMultipartUpload returned no UploadId")?
            .to_owned();
        let etag = self
            .client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(&id)
            .part_number(1)
            .body(ByteStream::from(pattern(PART_1_LEN)))
            .send()
            .await?
            .e_tag()
            .ok_or("UploadPart returned no ETag")?
            .to_owned();
        println!("uploaded part 1 ({PART_1_LEN} bytes)");
        println!("etag {etag}");
        println!("upload-id {id}");
        Ok(())
    }

    async fn mp_finish(&self, bucket: &str, key: &str, id: &str, etag: &str) -> Result<()> {
        let listed = self
            .client
            .list_parts()
            .bucket(bucket)
            .key(key)
            .upload_id(id)
            .send()
            .await?;
        let parts: Vec<(i32, Option<&str>, Option<i64>)> = listed
            .parts()
            .iter()
            .map(|p| (p.part_number().unwrap_or(0), p.e_tag(), p.size()))
            .collect();
        if parts != [(1, Some(etag), Some(PART_1_LEN as i64))] {
            return Err(format!(
                "{bucket}/{key}: listed parts {parts:?}, expected [(1, Some({etag:?}), Some({PART_1_LEN}))]"
            )
            .into());
        }
        println!("part 1 survived the restart with etag {etag}");
        let part_2 = self
            .client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(id)
            .part_number(2)
            .body(ByteStream::from(pattern(OBJECT_LEN)))
            .send()
            .await?;
        let completed = |number, etag: Option<&str>| {
            CompletedPart::builder()
                .part_number(number)
                .set_e_tag(etag.map(str::to_owned))
                .build()
        };
        self.client
            .complete_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .parts(completed(1, Some(etag)))
                    .parts(completed(2, part_2.e_tag()))
                    .build(),
            )
            .send()
            .await?;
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
        let expected = [pattern(PART_1_LEN), pattern(OBJECT_LEN)].concat();
        if got != expected {
            return Err(format!("{bucket}/{key}: body differs ({} bytes)", got.len()).into());
        }
        println!("completed {bucket}/{key}: {} bytes match", got.len());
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
        ["mp-begin", bucket, key] => smoke.mp_begin(bucket, key).await,
        ["mp-finish", bucket, key, id, etag] => smoke.mp_finish(bucket, key, id, etag).await,
        _ => Err("usage: smoke roundtrip | put BUCKET KEY | check BUCKET KEY | mp-begin BUCKET KEY | mp-finish BUCKET KEY UPLOAD_ID ETAG".into()),
    }
}
