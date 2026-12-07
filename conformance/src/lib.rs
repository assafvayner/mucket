use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Debug, Display};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_config::SdkConfig;
use aws_config::timeout::TimeoutConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::ProvideCredentials as _;
use aws_sdk_iam::error::ProvideErrorMetadata;
use aws_sdk_s3::config::{BehaviorVersion, Region};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::{ByteStream, DateTime, DateTimeFormat};
use aws_sdk_s3::types::{
    BucketLocationConstraint, BucketVersioningStatus, CompletedMultipartUpload, CompletedPart,
    CreateBucketConfiguration, Delete, ObjectIdentifier, VersioningConfiguration,
};
use aws_sigv4::http_request::{
    PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SignatureLocation,
    SigningSettings, UriPathNormalizationMode, sign,
};
use aws_sigv4::sign::v4;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use mucket::{Config, LogFormat, MaxConnections, Server, purge_expired_sessions};
use mucket_store::Store;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use rand::Rng as _;
use serde::Deserialize;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;

pub mod deviations;
pub mod op_requests;
pub mod sweep;

pub const CASES_TOML: &str = include_str!("../cases.toml");
const TEST_ACCESS_KEY: &str = "muckettestkey";
const TEST_SECRET_KEY: &str = "muckettestsecret";
const TEST_REGION: &str = "us-east-1";
const TEST_ACCOUNT_ID: &str = "123456789012";
/// IAM is a global service signed for us-east-1.
const IAM_REGION: &str = "us-east-1";
const TEST_WEBSITE_DOMAIN: &str = "s3-website.localhost";
/// Regions whose website endpoint is `s3-website-<region>` (dash); the others use a dot.
const DASH_WEBSITE_REGIONS: [&str; 8] = [
    "us-east-1",
    "us-west-1",
    "us-west-2",
    "ap-southeast-1",
    "ap-southeast-2",
    "ap-northeast-1",
    "eu-west-1",
    "sa-east-1",
];
const AWS_IAM_ENDPOINT: &str = "https://iam.amazonaws.com";
/// How long `Target::eventually` retries on AWS, and how often.
const PROPAGATION_TIMEOUT: Duration = Duration::from_secs(60);
const PROPAGATION_INTERVAL: Duration = Duration::from_secs(2);
/// How long `Target::settle_change` waits on AWS for a change to a principal already in use, and
/// how many consecutive successes it takes as settled (AWS answers both ways for a while).
const CHANGE_TIMEOUT: Duration = Duration::from_secs(300);
const CHANGE_STREAK: usize = 3;
/// How long a new principal or access key may take to become usable on AWS, the longest pause
/// between two tries, and how many consecutive acceptances make a new key usable.
const IAM_SETTLE_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_BACKOFF: Duration = Duration::from_secs(8);
const KEY_STREAK: usize = 5;
/// How many times a raw IAM or STS request answered `Throttling` is sent again on AWS.
const THROTTLE_RETRIES: u32 = 6;
/// How long dropping a `Target` waits for the deletion of what a test left behind; on an AWS run,
/// at most until the end of the time box (`CONFORMANCE_DEADLINE` + `BOX_MARGIN`).
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(300);
/// The time between `CONFORMANCE_DEADLINE` and the end of `scripts/aws-verify.sh`'s box
/// (`CLEANUP_MARGIN` there): what Drop cleanup has before the binary is killed.
const BOX_MARGIN: Duration = Duration::from_secs(90);
/// How long before the box's `timeout` kill Drop stops waiting for cleanup, so that its "not done"
/// line is printed and flushed before the binary is killed.
const KILL_SLACK: Duration = Duration::from_secs(5);
/// The longest one AWS request may take (an SDK operation attempt, or a raw request), so that a
/// hung request cannot outlast the cleanup margin.
const AWS_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// How often `Target::expire_session` asks AWS whether a session has expired.
const EXPIRY_POLL: Duration = Duration::from_secs(30);
/// Unix time (seconds) at which an AWS run's waits give up: `scripts/aws-verify.sh` sets it to
/// the end of its time box minus a cleanup margin. Unset, the waits are bounded by their own
/// timeouts only.
const DEADLINE_VAR: &str = "CONFORMANCE_DEADLINE";

static RUN_DEADLINE: LazyLock<Option<SystemTime>> =
    LazyLock::new(|| parse_deadline(std::env::var(DEADLINE_VAR).ok().as_deref()));

pub const MIB: usize = 1 << 20;

pub fn filled(len: usize, byte: u8) -> Vec<u8> {
    vec![byte; len]
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaseInfo {
    pub ops: Vec<String>,
    pub verified: bool,
    pub deviation: Option<String>,
}

static CASES: LazyLock<BTreeMap<String, CaseInfo>> =
    LazyLock::new(|| toml::from_str(CASES_TOML).expect("cases.toml is malformed"));

pub fn cases() -> BTreeMap<String, CaseInfo> {
    CASES.clone()
}

pub async fn case(name: &str) -> Target {
    stop_at_run_deadline("starting a test");
    assert!(
        CASES.contains_key(name),
        "conformance case {name:?} is missing from conformance/cases.toml"
    );
    match std::env::var("CONFORMANCE_TARGET").as_deref() {
        Ok("mucket") | Err(std::env::VarError::NotPresent) => Target::mucket(),
        Ok("aws") => Target::aws().await,
        Ok(other) => panic!("CONFORMANCE_TARGET={other:?}: expected mucket or aws"),
        Err(e) => panic!("CONFORMANCE_TARGET: {e}"),
    }
}

pub fn random_user_name() -> String {
    format!("mucket-u-{}", random_hex(12))
}

pub fn random_role_name() -> String {
    format!("mucket-r-{}", random_hex(12))
}

pub fn random_bucket_name() -> String {
    format!("mucket-{}", random_hex(20))
}

pub async fn put(t: &Target, bucket: &str, key: &str, body: &'static [u8]) {
    t.client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from_static(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key}: {e:?}"));
}

pub async fn put_version(t: &Target, bucket: &str, key: &str, body: &'static [u8]) -> String {
    t.client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from_static(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key}: {e:?}"))
        .version_id()
        .unwrap_or_else(|| panic!("putting {bucket}/{key} returned no version id"))
        .to_owned()
}

pub async fn get_body(t: &Target, bucket: &str, key: &str) -> Vec<u8> {
    let out = t
        .client
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("getting {bucket}/{key}: {e:?}"));
    out.body.collect().await.expect("reading body").to_vec()
}

/// Uploads `parts` as parts 1.. of a new multipart upload of `key` and completes it; returns the
/// quoted ETag of the object.
pub async fn multipart_put(t: &Target, bucket: &str, key: &str, parts: &[Vec<u8>]) -> String {
    let id = t
        .client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("creating upload for {bucket}/{key}: {e:?}"))
        .upload_id()
        .expect("upload id")
        .to_owned();
    let mut completed = Vec::with_capacity(parts.len());
    for (i, body) in parts.iter().enumerate() {
        let n = i32::try_from(i + 1).expect("part number fits i32");
        let etag = t
            .client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(&id)
            .part_number(n)
            .body(ByteStream::from(body.clone()))
            .send()
            .await
            .unwrap_or_else(|e| panic!("uploading part {n} of {bucket}/{key}: {e:?}"))
            .e_tag()
            .expect("part etag")
            .to_owned();
        completed.push(CompletedPart::builder().part_number(n).e_tag(etag).build());
    }
    t.client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(&id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(completed))
                .build(),
        )
        .send()
        .await
        .unwrap_or_else(|e| panic!("completing upload of {bucket}/{key}: {e:?}"))
        .e_tag()
        .expect("object etag")
        .to_owned()
}

pub async fn set_versioning(t: &Target, bucket: &str, status: BucketVersioningStatus) {
    t.client
        .put_bucket_versioning()
        .bucket(bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(status.clone())
                .build(),
        )
        .send()
        .await
        .unwrap_or_else(|e| panic!("setting versioning of {bucket} to {status:?}: {e:?}"));
}

pub async fn versioned_bucket(t: &Target) -> String {
    let bucket = t.fresh_bucket().await;
    set_versioning(t, &bucket, BucketVersioningStatus::Enabled).await;
    bucket
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub key: String,
    pub version_id: String,
    pub is_latest: bool,
    pub is_delete_marker: bool,
    pub etag: Option<String>,
}

/// Every version and delete marker of `bucket`, page by page; within a page the versions, then the
/// delete markers, each in response order.
pub async fn all_versions(t: &Target, bucket: &str) -> Vec<Listed> {
    let mut listed = Vec::new();
    let (mut key_marker, mut version_id_marker): (Option<String>, Option<String>) = (None, None);
    loop {
        let page = t
            .client
            .list_object_versions()
            .bucket(bucket)
            .set_key_marker(key_marker.take())
            .set_version_id_marker(version_id_marker.take())
            .send()
            .await
            .unwrap_or_else(|e| panic!("listing versions of {bucket}: {e:?}"));
        for v in page.versions() {
            listed.push(Listed {
                key: v.key().expect("listed version has a key").to_owned(),
                version_id: v.version_id().expect("listed version has an id").to_owned(),
                is_latest: v.is_latest().expect("listed version has IsLatest"),
                is_delete_marker: false,
                etag: v.e_tag().map(str::to_owned),
            });
        }
        for m in page.delete_markers() {
            listed.push(Listed {
                key: m.key().expect("listed marker has a key").to_owned(),
                version_id: m.version_id().expect("listed marker has an id").to_owned(),
                is_latest: m.is_latest().expect("listed marker has IsLatest"),
                is_delete_marker: true,
                etag: None,
            });
        }
        if page.is_truncated() != Some(true) {
            return listed;
        }
        key_marker = page.next_key_marker().map(str::to_owned);
        version_id_marker = page.next_version_id_marker().map(str::to_owned);
        assert!(
            key_marker.is_some() || version_id_marker.is_some(),
            "ListObjectVersions of {bucket} is truncated without next markers"
        );
    }
}

#[derive(Clone, Debug)]
pub struct Creds {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

impl Creds {
    fn provider(&self) -> Credentials {
        Credentials::new(
            &self.access_key,
            &self.secret_key,
            self.session_token.clone(),
            None,
            "conformance",
        )
    }
}

/// Something a test created that dropping its `Target` deletes unless a `destroy_*` call did.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Resource {
    Bucket { name: String, region: String },
    User(String),
    Role(String),
}

/// An IAM user made by `Target::fresh_user`, with its access key.
pub struct TestUser {
    pub name: String,
    pub creds: Creds,
}

pub struct Target {
    pub client: aws_sdk_s3::Client,
    pub iam: aws_sdk_iam::Client,
    pub sts: aws_sdk_sts::Client,
    pub endpoint: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub is_aws: bool,
    /// The account the target's credentials belong to.
    pub account_id: String,
    /// The managed policy ARN attached as the permissions boundary of every user and role the
    /// suite creates on AWS (`CONFORMANCE_IAM_BOUNDARY`); `None` on Mucket.
    pub iam_boundary: Option<String>,
    session_token: Option<String>,
    /// The AWS SDK configuration; `None` on Mucket.
    shared: Option<SdkConfig>,
    /// The website domain: `<bucket>.<website_domain>` names a bucket.
    website_domain: String,
    /// Mucket's website listener, reached with a `Host` override; `None` on AWS, whose website
    /// endpoints are reached by name.
    website_addr: Option<SocketAddr>,
    /// What the test created and has not destroyed yet; dropping the `Target` (a panic included)
    /// deletes it.
    tracked: Mutex<Vec<Resource>>,
}

impl Target {
    fn mucket() -> Target {
        let server = IN_PROCESS.get_or_init(start_in_process_server);
        let endpoint = format!("http://{}", server.addr);
        let root = Creds {
            access_key: TEST_ACCESS_KEY.to_owned(),
            secret_key: TEST_SECRET_KEY.to_owned(),
            session_token: None,
        };
        Target {
            client: s3_client(None, &endpoint, TEST_REGION, &root),
            iam: iam_client(None, &endpoint, &root),
            sts: sts_client(None, &endpoint, TEST_REGION, &root),
            endpoint,
            region: TEST_REGION.to_owned(),
            access_key: TEST_ACCESS_KEY.to_owned(),
            secret_key: TEST_SECRET_KEY.to_owned(),
            is_aws: false,
            account_id: TEST_ACCOUNT_ID.to_owned(),
            iam_boundary: None,
            session_token: None,
            shared: None,
            website_domain: TEST_WEBSITE_DOMAIN.to_owned(),
            website_addr: Some(server.website_addr),
            tracked: Mutex::new(Vec::new()),
        }
    }

    pub async fn aws() -> Target {
        let shared = aws_config::defaults(BehaviorVersion::latest())
            .timeout_config(
                TimeoutConfig::builder()
                    .operation_attempt_timeout(AWS_REQUEST_TIMEOUT)
                    .build(),
            )
            .load()
            .await;
        let region = shared
            .region()
            .expect("CONFORMANCE_TARGET=aws requires AWS_REGION")
            .to_string();
        let credentials = shared
            .credentials_provider()
            .expect("no AWS credential provider configured")
            .provide_credentials()
            .await
            .expect("loading AWS credentials");
        let account_id = aws_sdk_sts::Client::new(&shared)
            .get_caller_identity()
            .send()
            .await
            .expect("STS GetCallerIdentity")
            .account()
            .expect("GetCallerIdentity without an account")
            .to_owned();
        let website_domain = std::env::var("CONFORMANCE_WEBSITE_SUFFIX")
            .ok()
            .filter(|suffix| !suffix.is_empty())
            .unwrap_or_else(|| aws_website_suffix(&region));
        let iam_boundary = std::env::var("CONFORMANCE_IAM_BOUNDARY")
            .ok()
            .filter(|arn| !arn.is_empty());
        Target {
            client: aws_sdk_s3::Client::new(&shared),
            iam: aws_sdk_iam::Client::new(&shared),
            sts: aws_sdk_sts::Client::new(&shared),
            endpoint: format!("https://s3.{region}.amazonaws.com"),
            region,
            access_key: credentials.access_key_id().to_owned(),
            secret_key: credentials.secret_access_key().to_owned(),
            is_aws: true,
            account_id,
            iam_boundary,
            session_token: credentials.session_token().map(str::to_owned),
            shared: Some(shared),
            website_domain,
            website_addr: None,
            tracked: Mutex::new(Vec::new()),
        }
    }

    pub fn s3_as(&self, creds: &Creds) -> aws_sdk_s3::Client {
        s3_client(self.shared.as_ref(), &self.endpoint, &self.region, creds)
    }

    pub fn iam_as(&self, creds: &Creds) -> aws_sdk_iam::Client {
        iam_client(self.shared.as_ref(), &self.endpoint, creds)
    }

    pub fn sts_as(&self, creds: &Creds) -> aws_sdk_sts::Client {
        sts_client(self.shared.as_ref(), &self.endpoint, &self.region, creds)
    }

    /// Runs `attempt` until it succeeds and returns its value; panics with `what` and the last
    /// error otherwise. One attempt on Mucket, which applies every change before answering; on
    /// AWS, where IAM and policy changes propagate with a delay, one every 2 s for up to 60 s.
    pub async fn eventually<T, E: Debug, F: Future<Output = Result<T, E>>>(
        &self,
        what: &str,
        attempt: impl FnMut() -> F,
    ) -> T {
        self.settle(attempt)
            .await
            .unwrap_or_else(|e| panic!("{what}: {e:?}"))
    }

    /// `eventually` without the panic: the first `Ok`, or the last `Err` once the attempts are
    /// over, so that a test can clean up before asserting. Like every AWS wait here, it panics
    /// once `CONFORMANCE_DEADLINE` has passed (see `pause`).
    pub async fn settle<T, E, F: Future<Output = Result<T, E>>>(
        &self,
        mut attempt: impl FnMut() -> F,
    ) -> Result<T, E> {
        let deadline = Instant::now() + PROPAGATION_TIMEOUT;
        loop {
            match attempt().await {
                Err(_) if self.is_aws && Instant::now() < deadline => {
                    pause(PROPAGATION_INTERVAL).await;
                }
                result => return result,
            }
        }
    }

    /// `settle` for a change to a principal or bucket already in use (a policy replaced, a key
    /// deleted), which AWS can take minutes to apply everywhere and answers both ways meanwhile:
    /// on AWS the first of `CHANGE_STREAK` consecutive `Ok`s within 5 minutes. One attempt on
    /// Mucket.
    pub async fn settle_change<T, E, F: Future<Output = Result<T, E>>>(
        &self,
        mut attempt: impl FnMut() -> F,
    ) -> Result<T, E> {
        if !self.is_aws {
            return attempt().await;
        }
        let deadline = Instant::now() + CHANGE_TIMEOUT;
        let mut streak = 0;
        loop {
            let result = attempt().await;
            streak = if result.is_ok() { streak + 1 } else { 0 };
            if streak >= CHANGE_STREAK || Instant::now() >= deadline {
                return result;
            }
            pause(PROPAGATION_INTERVAL).await;
        }
    }

    fn tracked(&self) -> std::sync::MutexGuard<'_, Vec<Resource>> {
        self.tracked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records `resource` for Drop cleanup, then refuses to go on past `CONFORMANCE_DEADLINE`:
    /// every create path tracks before it creates, and a test that tracks what it created is
    /// cleaned up by the unwind either way.
    fn track(&self, resource: Resource) {
        self.track_at(resource, SystemTime::now(), *RUN_DEADLINE);
    }

    fn track_at(&self, resource: Resource, now: SystemTime, deadline: Option<SystemTime>) {
        {
            let mut tracked = self.tracked();
            if !tracked.contains(&resource) {
                tracked.push(resource);
            }
        }
        check_run_deadline("creating a resource", now, deadline);
    }

    /// Makes dropping this `Target` delete bucket `name` of the target's region unless
    /// `destroy_bucket` does; for a bucket a test creates by name.
    pub fn track_bucket(&self, name: &str) {
        self.track_bucket_in(name, &self.region.clone());
    }

    /// `track_bucket` for a bucket in `region`.
    pub fn track_bucket_in(&self, name: &str, region: &str) {
        self.track(Resource::Bucket {
            name: name.to_owned(),
            region: region.to_owned(),
        });
    }

    /// `track_bucket` for a user.
    pub fn track_user(&self, name: &str) {
        self.track(Resource::User(name.to_owned()));
    }

    /// `track_bucket` for a role.
    pub fn track_role(&self, name: &str) {
        self.track(Resource::Role(name.to_owned()));
    }

    /// Undoes `track_bucket`, for a bucket the test deleted or that was never created.
    pub fn forget_bucket(&self, name: &str) {
        self.tracked()
            .retain(|r| !matches!(r, Resource::Bucket { name: n, .. } if n == name));
    }

    fn forget_user(&self, name: &str) {
        self.tracked()
            .retain(|r| !matches!(r, Resource::User(n) if n == name));
    }

    fn forget_role(&self, name: &str) {
        self.tracked()
            .retain(|r| !matches!(r, Resource::Role(n) if n == name));
    }

    /// Creates an IAM user named `mucket-u-` + 12 hex characters and returns its name.
    pub async fn create_user(&self) -> String {
        let name = random_user_name();
        self.track_user(&name);
        self.iam
            .create_user()
            .user_name(&name)
            .set_permissions_boundary(self.iam_boundary.clone())
            .send()
            .await
            .unwrap_or_else(|e| panic!("creating user {name}: {e:?}"));
        name
    }

    /// A new user (see `create_user`) with one access key that `await_key` has seen accepted.
    pub async fn fresh_user(&self) -> TestUser {
        self.user_with_policy(None).await
    }

    /// `fresh_user` whose inline policy `p` (as in `put_user_policy`) is in place before its
    /// access key is made, so that no request is ever evaluated against an earlier policy. On AWS,
    /// where a policy change on a principal already in use takes minutes to apply, a test gives
    /// each policy state its own user this way.
    pub async fn user_with_policy(&self, statements_json: Option<&str>) -> TestUser {
        let name = self.create_user().await;
        if let Some(statements) = statements_json {
            self.put_user_policy(&name, statements).await;
        }
        let key = self
            .iam
            .create_access_key()
            .user_name(&name)
            .send()
            .await
            .unwrap_or_else(|e| panic!("creating an access key for {name}: {e:?}"));
        let key = key
            .access_key()
            .unwrap_or_else(|| panic!("CreateAccessKey for {name} returned no key"));
        let creds = Creds {
            access_key: key.access_key_id().to_owned(),
            secret_key: key.secret_access_key().to_owned(),
            session_token: None,
        };
        self.await_key(&creds).await;
        TestUser { creds, name }
    }

    /// On AWS, waits until a new access key, long-term or temporary (a role session's), is
    /// accepted `KEY_STREAK` times in a row by both STS (GetCallerIdentity) and S3 (ListBuckets,
    /// where AccessDenied also means accepted): a new key can work once and then answer
    /// `InvalidAccessKeyId` / `InvalidClientTokenId` again. Panics after about 60 s. Nothing on
    /// Mucket.
    pub async fn await_key(&self, creds: &Creds) {
        if !self.is_aws {
            return;
        }
        let (sts, s3) = (self.sts_as(creds), self.s3_as(creds));
        let deadline = Instant::now() + IAM_SETTLE_TIMEOUT;
        let mut streak = 0;
        loop {
            let refused = match sts.get_caller_identity().send().await {
                Err(e) => Some(format!("GetCallerIdentity: {e:?}")),
                Ok(_) => match s3.list_buckets().send().await {
                    Err(e)
                        if e.as_service_error().and_then(ProvideErrorMetadata::code)
                            != Some("AccessDenied") =>
                    {
                        Some(format!("ListBuckets: {e:?}"))
                    }
                    _ => None,
                },
            };
            match refused {
                None => {
                    streak += 1;
                    if streak >= KEY_STREAK {
                        return;
                    }
                }
                Some(why) => {
                    assert!(
                        Instant::now() < deadline,
                        "access key {} not accepted after {IAM_SETTLE_TIMEOUT:?}: {why}",
                        creds.access_key
                    );
                    streak = 0;
                }
            }
            pause(Duration::from_secs(1)).await;
        }
    }

    /// Puts the user's inline policy `p`: version 2012-10-17, `Statement` the array of
    /// `statements_json` (one or more statement objects separated by commas).
    pub async fn put_user_policy(&self, user: &str, statements_json: &str) {
        let document = format!(r#"{{"Version":"2012-10-17","Statement":[{statements_json}]}}"#);
        self.iam
            .put_user_policy()
            .user_name(user)
            .policy_name("p")
            .policy_document(&document)
            .send()
            .await
            .unwrap_or_else(|e| panic!("putting policy p of {user}: {e:?}"));
    }

    /// Deletes the user's access keys, inline policies and then the user; a user that does not
    /// exist is not an error.
    pub async fn destroy_user(&self, name: &str) {
        let keys = match self.iam.list_access_keys().user_name(name).send().await {
            Ok(keys) => keys,
            Err(e) if is_no_such_entity(&e) => {
                self.forget_user(name);
                return;
            }
            Err(e) => panic!("listing access keys of {name}: {e:?}"),
        };
        for key in keys.access_key_metadata() {
            let id = key.access_key_id().unwrap_or_default();
            self.iam
                .delete_access_key()
                .user_name(name)
                .access_key_id(id)
                .send()
                .await
                .unwrap_or_else(|e| panic!("deleting access key {id} of {name}: {e:?}"));
        }
        let policies = self
            .iam
            .list_user_policies()
            .user_name(name)
            .send()
            .await
            .unwrap_or_else(|e| panic!("listing policies of {name}: {e:?}"));
        for policy in policies.policy_names() {
            self.iam
                .delete_user_policy()
                .user_name(name)
                .policy_name(policy)
                .send()
                .await
                .unwrap_or_else(|e| panic!("deleting policy {policy} of {name}: {e:?}"));
        }
        match self.iam.delete_user().user_name(name).send().await {
            Ok(_) => {}
            Err(e) if is_no_such_entity(&e) => {}
            Err(e) => panic!("deleting user {name}: {e:?}"),
        }
        self.forget_user(name);
    }

    /// Creates a role named `mucket-r-` + 12 hex characters whose trust policy has version
    /// 2012-10-17 and `Statement` the array of `trust_statements_json`; returns its name.
    pub async fn fresh_role(&self, trust_statements_json: &str) -> String {
        let name = random_role_name();
        self.create_role(&name, trust_statements_json, None).await;
        name
    }

    /// Creates role `name` as `fresh_role` does, with `MaxSessionDuration` when given. On AWS,
    /// retried for about 60 s while IAM answers `MalformedPolicyDocument` "Invalid principal in
    /// policy": a principal created moments before is not yet known to it.
    pub async fn create_role(
        &self,
        name: &str,
        trust_statements_json: &str,
        max_session_duration: Option<i32>,
    ) {
        self.track_role(name);
        let document =
            format!(r#"{{"Version":"2012-10-17","Statement":[{trust_statements_json}]}}"#);
        let deadline = Instant::now() + IAM_SETTLE_TIMEOUT;
        let mut delay = Duration::from_secs(1);
        loop {
            let created = self
                .iam
                .create_role()
                .role_name(name)
                .assume_role_policy_document(&document)
                .set_max_session_duration(max_session_duration)
                .set_permissions_boundary(self.iam_boundary.clone())
                .send()
                .await;
            match created {
                Ok(_) => return,
                Err(e) if self.is_aws && Instant::now() < deadline && is_invalid_principal(&e) => {
                    pause(backoff(&mut delay)).await;
                }
                Err(e) => panic!("creating role {name}: {e:?}"),
            }
        }
    }

    /// Puts the role's inline policy `p`, built as in `put_user_policy`.
    pub async fn put_role_policy(&self, role: &str, statements_json: &str) {
        let document = format!(r#"{{"Version":"2012-10-17","Statement":[{statements_json}]}}"#);
        self.iam
            .put_role_policy()
            .role_name(role)
            .policy_name("p")
            .policy_document(&document)
            .send()
            .await
            .unwrap_or_else(|e| panic!("putting policy p of {role}: {e:?}"));
    }

    /// Deletes the role's inline policies and then the role; a role that does not exist is not
    /// an error.
    pub async fn destroy_role(&self, name: &str) {
        let policies = match self.iam.list_role_policies().role_name(name).send().await {
            Ok(policies) => policies,
            Err(e) if is_no_such_entity(&e) => {
                self.forget_role(name);
                return;
            }
            Err(e) => panic!("listing policies of {name}: {e:?}"),
        };
        for policy in policies.policy_names() {
            self.iam
                .delete_role_policy()
                .role_name(name)
                .policy_name(policy)
                .send()
                .await
                .unwrap_or_else(|e| panic!("deleting policy {policy} of {name}: {e:?}"));
        }
        match self.iam.delete_role().role_name(name).send().await {
            Ok(_) => {}
            Err(e) if is_no_such_entity(&e) => {}
            Err(e) => panic!("deleting role {name}: {e:?}"),
        }
        self.forget_role(name);
    }

    /// AssumeRole as `as_creds` for the role named `role`, with the default duration.
    #[expect(
        clippy::result_large_err,
        reason = "tests read the SDK's error code from it"
    )]
    pub async fn assume_role(
        &self,
        as_creds: &Creds,
        role: &str,
        session: &str,
        policy: Option<&str>,
    ) -> Result<Creds, aws_sdk_sts::Error> {
        let out = self
            .sts_as(as_creds)
            .assume_role()
            .role_arn(self.role_arn(role))
            .role_session_name(session)
            .set_policy(policy.map(str::to_owned))
            .send()
            .await?;
        Ok(temporary_creds(out.credentials()))
    }

    /// GetSessionToken as `as_creds`, for 900 s.
    pub async fn session_token(&self, as_creds: &Creds) -> Creds {
        let sts = self.sts_as(as_creds);
        let out = self
            .eventually("GetSessionToken", || {
                sts.get_session_token().duration_seconds(900).send()
            })
            .await;
        temporary_creds(out.credentials())
    }

    /// Makes the session behind `creds` expired (Decision 14). Mucket: its stored expiry moves to
    /// one second ago. AWS: with `CONFORMANCE_SLOW=1`, waits until the session answers
    /// `ExpiredToken`; otherwise `false`, and the case returns early.
    pub async fn expire_session(&self, creds: &Creds) -> bool {
        self.expire_session_at(creds, SystemTime::now() - Duration::from_secs(1))
            .await
    }

    /// `expire_session` with the stored expiry set to `expires`; on AWS `expires` is ignored.
    pub async fn expire_session_at(&self, creds: &Creds, expires: SystemTime) -> bool {
        if !self.is_aws {
            in_process_store()
                .set_session_expiry(&creds.access_key, expires)
                .await
                .unwrap_or_else(|e| panic!("expiring session {}: {e:?}", creds.access_key));
            return true;
        }
        if std::env::var("CONFORMANCE_SLOW").as_deref() != Ok("1") {
            return false;
        }
        let sts = self.sts_as(creds);
        loop {
            match sts.get_caller_identity().send().await {
                Err(e)
                    if e.as_service_error().and_then(ProvideErrorMetadata::code)
                        == Some("ExpiredToken") =>
                {
                    return true;
                }
                _ => pause(EXPIRY_POLL).await,
            }
        }
    }

    /// Mucket: the hourly purge of sessions expired for longer than `mucket::SESSION_RETENTION`,
    /// run now.
    /// AWS: nothing.
    pub async fn purge_sessions(&self) {
        if self.is_aws {
            return;
        }
        purge_expired_sessions(&in_process_store(), SystemTime::now())
            .await
            .unwrap_or_else(|e| panic!("purging sessions: {e:?}"));
    }

    /// A presigned GetObject URL signed with `creds` (path-style on Mucket).
    pub async fn presign_get(
        &self,
        creds: &Creds,
        bucket: &str,
        key: &str,
        expires: Duration,
    ) -> String {
        let config = PresigningConfig::expires_in(expires).expect("presigning config");
        self.s3_as(creds)
            .get_object()
            .bucket(bucket)
            .key(key)
            .presigned(config)
            .await
            .unwrap_or_else(|e| panic!("presigning GET {bucket}/{key}: {e:?}"))
            .uri()
            .to_owned()
    }

    pub fn role_arn(&self, name: &str) -> String {
        format!("arn:aws:iam::{}:role/{name}", self.account_id)
    }

    pub fn user_arn(&self, name: &str) -> String {
        format!("arn:aws:iam::{}:user/{name}", self.account_id)
    }

    /// How long to wait so that a timestamp the target takes afterwards falls in a later whole
    /// second than any taken before (S3 reports times at one-second precision). The in-process
    /// server shares this clock, so waiting for its next second boundary is enough; AWS's clock
    /// is not this one, so a full second.
    pub fn next_second(&self) -> Duration {
        if self.is_aws {
            return Duration::from_secs(1);
        }
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        Duration::from_secs(1) - Duration::from_nanos(u64::from(now.subsec_nanos()))
            + Duration::from_millis(5)
    }

    /// The `Initiator.ID` S3 reports for an upload this target's credentials start: the
    /// canonical `owner_id` when they are the account root's, else the caller's ARN (an IAM user's
    /// or a role session's).
    pub async fn initiator_id(&self, owner_id: &str) -> String {
        let identity = self
            .sts
            .get_caller_identity()
            .send()
            .await
            .expect("GetCallerIdentity");
        let arn = identity.arn().expect("GetCallerIdentity without an ARN");
        if arn.ends_with(":root") {
            owner_id.to_owned()
        } else {
            arn.to_owned()
        }
    }

    pub async fn fresh_bucket(&self) -> String {
        let name = random_bucket_name();
        self.track_bucket(&name);
        let mut req = self.client.create_bucket().bucket(&name);
        if self.region != "us-east-1" {
            req = req.create_bucket_configuration(
                CreateBucketConfiguration::builder()
                    .location_constraint(BucketLocationConstraint::from(self.region.as_str()))
                    .build(),
            );
        }
        req.send()
            .await
            .unwrap_or_else(|e| panic!("creating bucket {name}: {e:?}"));
        name
    }

    /// An S3 client of this target for `region`; on Mucket, which has one region, `client`.
    pub fn s3_in(&self, region: &str) -> aws_sdk_s3::Client {
        match &self.shared {
            Some(shared) => aws_sdk_s3::Client::from_conf(
                aws_sdk_s3::config::Builder::from(shared)
                    .region(Region::new(region.to_owned()))
                    .build(),
            ),
            None => self.client.clone(),
        }
    }

    pub async fn destroy_bucket(&self, name: &str) {
        self.destroy_bucket_with(&self.client, name).await;
    }

    /// `destroy_bucket` for a bucket in `region`.
    pub async fn destroy_bucket_in(&self, name: &str, region: &str) {
        self.destroy_bucket_with(&self.s3_in(region), name).await;
    }

    async fn bucket_exists_in(&self, name: &str, region: &str) -> bool {
        match self.s3_in(region).head_bucket().bucket(name).send().await {
            Ok(_) => true,
            Err(e) => e.raw_response().map(|r| r.status().as_u16()) != Some(404),
        }
    }

    async fn destroy_bucket_with(&self, client: &aws_sdk_s3::Client, name: &str) {
        let mut open = Vec::new();
        let (mut key_marker, mut id_marker): (Option<String>, Option<String>) = (None, None);
        loop {
            let page = client
                .list_multipart_uploads()
                .bucket(name)
                .set_key_marker(key_marker.take())
                .set_upload_id_marker(id_marker.take())
                .send()
                .await
                .unwrap_or_else(|e| panic!("listing uploads of {name}: {e:?}"));
            for upload in page.uploads() {
                open.push((
                    upload.key().expect("listed upload has a key").to_owned(),
                    upload
                        .upload_id()
                        .expect("listed upload has an id")
                        .to_owned(),
                ));
            }
            if page.is_truncated() != Some(true) {
                break;
            }
            key_marker = page.next_key_marker().map(str::to_owned);
            id_marker = page.next_upload_id_marker().map(str::to_owned);
            assert!(
                key_marker.is_some() || id_marker.is_some(),
                "ListMultipartUploads of {name} is truncated without next markers"
            );
        }
        for (key, id) in open {
            client
                .abort_multipart_upload()
                .bucket(name)
                .key(&key)
                .upload_id(&id)
                .send()
                .await
                .unwrap_or_else(|e| panic!("aborting upload of {name}/{key}: {e:?}"));
        }
        let (mut key_marker, mut version_id_marker): (Option<String>, Option<String>) =
            (None, None);
        loop {
            let page = client
                .list_object_versions()
                .bucket(name)
                .set_key_marker(key_marker.take())
                .set_version_id_marker(version_id_marker.take())
                .send()
                .await
                .unwrap_or_else(|e| panic!("listing versions of {name}: {e:?}"));
            let versions = page.versions().iter().map(|v| (v.key(), v.version_id()));
            let markers = page
                .delete_markers()
                .iter()
                .map(|m| (m.key(), m.version_id()));
            // DeleteObjects carries each key in its XML body: a key with a dot segment ("../x")
            // that the SDK cannot send in a DeleteObject path is deleted too.
            let entries: Vec<ObjectIdentifier> = versions
                .chain(markers)
                .map(|(key, version_id)| {
                    ObjectIdentifier::builder()
                        .key(key.expect("listed entry has a key"))
                        .version_id(version_id.expect("listed entry has a version id"))
                        .build()
                        .expect("object identifier")
                })
                .collect();
            for batch in entries.chunks(1000) {
                delete_versions(client, name, batch.to_vec()).await;
            }
            if page.is_truncated() != Some(true) {
                break;
            }
            key_marker = page.next_key_marker().map(str::to_owned);
            version_id_marker = page.next_version_id_marker().map(str::to_owned);
            assert!(
                key_marker.is_some() || version_id_marker.is_some(),
                "ListObjectVersions of {name} is truncated without next markers"
            );
        }
        client
            .delete_bucket()
            .bucket(name)
            .send()
            .await
            .unwrap_or_else(|e| panic!("deleting bucket {name}: {e:?}"));
        self.forget_bucket(name);
    }

    /// Deletes the bucket's Block Public Access configuration so that public bucket policies can
    /// be put.
    pub async fn allow_public_policies(&self, bucket: &str) {
        self.client
            .delete_public_access_block()
            .bucket(bucket)
            .send()
            .await
            .unwrap_or_else(|e| panic!("deleting public access block of {bucket}: {e:?}"));
    }

    /// `allow_public_policies`, then `put_public_policy` of `document`.
    pub async fn public_policy(&self, bucket: &str, document: &str) -> RawResponse {
        self.allow_public_policies(bucket).await;
        self.put_public_policy(bucket, document).await
    }

    /// PutBucketPolicy of `document` (raw, as `client`), for a bucket whose Block Public Access
    /// configuration was just deleted or relaxed. AWS applies that change with a delay and
    /// meanwhile refuses a public policy with 403 "... prevented by the BlockPublicPolicy setting";
    /// on AWS that answer is retried with backoff for up to 60 s. One attempt on Mucket.
    pub async fn put_public_policy(&self, bucket: &str, document: &str) -> RawResponse {
        let deadline = Instant::now() + PROPAGATION_TIMEOUT;
        let mut delay = Duration::from_secs(1);
        loop {
            let resp = self
                .raw()
                .request(Method::PUT, &format!("/{bucket}?policy"))
                .body(document.to_owned())
                .send()
                .await;
            let blocked = resp.status == StatusCode::FORBIDDEN
                && String::from_utf8_lossy(&resp.body).contains("BlockPublicPolicy");
            if !(self.is_aws && blocked && Instant::now() < deadline) {
                return resp;
            }
            pause(backoff(&mut delay)).await;
        }
    }

    /// Lets anyone (`"Principal": "*"`) perform `actions` on the bucket and its objects:
    /// `allow_public_policies`, then `put_public_policy`, through `eventually`.
    pub async fn public_read(&self, bucket: &str, actions: &[&str]) {
        let actions = serde_json::to_string(actions).expect("encoding actions");
        let policy = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":{actions},"Resource":["arn:aws:s3:::{bucket}","arn:aws:s3:::{bucket}/*"]}}]}}"#
        );
        self.allow_public_policies(bucket).await;
        self.eventually("PutBucketPolicy", || async {
            let resp = self.put_public_policy(bucket, &policy).await;
            if resp.status == StatusCode::NO_CONTENT {
                Ok(())
            } else {
                Err((resp.status, resp.body))
            }
        })
        .await;
    }

    /// The bucket's website endpoint: on Mucket the in-process website listener with
    /// `Host: <bucket>.s3-website.localhost`, on AWS `http://<bucket>.<website suffix>`.
    /// Redirects are not followed.
    pub fn website(&self, bucket: &str) -> WebsiteClient {
        self.website_for(&format!("{bucket}.{}", self.website_domain))
    }

    /// The website endpoint without a bucket label.
    pub fn website_bare(&self) -> WebsiteClient {
        self.website_for(&self.website_domain)
    }

    fn website_for(&self, host: &str) -> WebsiteClient {
        let raw = match self.website_addr {
            Some(addr) => {
                let mut raw =
                    self.raw_client(&format!("http://{addr}"), &self.region, "s3", &self.creds());
                raw.host = Some(host.to_owned());
                raw
            }
            None => self.raw_client(&format!("http://{host}"), &self.region, "s3", &self.creds()),
        };
        WebsiteClient { raw }
    }

    /// A browser-style form upload to `POST {endpoint}/{bucket}`, unsigned until `signed*`.
    pub fn post_form(&self, bucket: &str) -> PostFormBuilder {
        PostFormBuilder {
            http: no_redirects(self.request_timeout()),
            url: format!("{}/{bucket}", self.endpoint),
            region: self.region.clone(),
            creds: self.creds(),
            fields: Vec::new(),
            after_file: Vec::new(),
            headers: Vec::new(),
            file: None,
            chunked: false,
        }
    }

    pub fn raw(&self) -> RawClient {
        self.raw_as(&self.creds())
    }

    pub fn raw_as(&self, creds: &Creds) -> RawClient {
        self.raw_client(&self.endpoint, &self.region, "s3", creds)
    }

    /// `AWS_REQUEST_TIMEOUT` on AWS; none on Mucket, whose tests may hold a request open longer.
    fn request_timeout(&self) -> Option<Duration> {
        self.is_aws.then_some(AWS_REQUEST_TIMEOUT)
    }

    fn raw_client(&self, endpoint: &str, region: &str, service: &str, creds: &Creds) -> RawClient {
        RawClient::new(endpoint, region, service, creds, self.request_timeout())
    }

    /// A raw client for the IAM endpoint: on Mucket the API endpoint, signed as `iam` for
    /// us-east-1.
    pub fn raw_iam(&self) -> RawClient {
        let endpoint = if self.is_aws {
            AWS_IAM_ENDPOINT
        } else {
            &self.endpoint
        };
        let mut raw = self.raw_client(endpoint, IAM_REGION, "iam", &self.creds());
        raw.retry_throttling = self.is_aws;
        raw
    }

    /// A raw client for the STS endpoint: on Mucket the API endpoint, signed as `sts`.
    pub fn raw_sts(&self) -> RawClient {
        self.raw_sts_as(&self.creds())
    }

    /// `raw_sts` signed with `creds` (and their session token, if any).
    pub fn raw_sts_as(&self, creds: &Creds) -> RawClient {
        let endpoint = if self.is_aws {
            format!("https://sts.{}.amazonaws.com", self.region)
        } else {
            self.endpoint.clone()
        };
        let mut raw = self.raw_client(&endpoint, &self.region, "sts", creds);
        raw.retry_throttling = self.is_aws;
        raw
    }

    fn creds(&self) -> Creds {
        Creds {
            access_key: self.access_key.clone(),
            secret_key: self.secret_key.clone(),
            session_token: self.session_token.clone(),
        }
    }
}

fn temporary_creds(credentials: Option<&aws_sdk_sts::types::Credentials>) -> Creds {
    let c = credentials.expect("STS answered without credentials");
    Creds {
        access_key: c.access_key_id().to_owned(),
        secret_key: c.secret_access_key().to_owned(),
        session_token: Some(c.session_token().to_owned()),
    }
}

impl Drop for Target {
    /// Deletes what the test created and did not destroy (it panicked first, say), on a thread
    /// of its own with its own runtime: the test's runtime is the current thread's, blocked here.
    fn drop(&mut self) {
        let left = std::mem::take(
            self.tracked
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner),
        );
        if left.is_empty() {
            return;
        }
        let what = format!("{left:?}");
        let is_aws = self.is_aws;
        let (tx, rx) = mpsc::channel();
        let spawned = std::thread::Builder::new()
            .name("conformance-cleanup".to_owned())
            .spawn(move || {
                let failures = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime.block_on(clean_up(is_aws, left)),
                    Err(e) => vec![format!("building a runtime: {e}")],
                };
                let _ = tx.send(failures);
            });
        let handle = match spawned {
            Ok(handle) => handle,
            Err(e) => {
                eprintln!("conformance cleanup: spawning a thread: {e}; left behind: {what}");
                return;
            }
        };
        let wait = cleanup_wait(SystemTime::now(), *RUN_DEADLINE);
        match rx.recv_timeout(wait) {
            Ok(failures) => {
                let _ = handle.join();
                for failure in failures {
                    eprintln!("conformance cleanup: {failure}");
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                eprintln!("conformance cleanup: not done after {wait:?}; left behind: {what}");
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let _ = handle.join();
                eprintln!("conformance cleanup: failed; left behind: {what}");
            }
        }
    }
}

/// DeleteObjects of `entries` (at most 1000) in bucket `name`; entries refused with a transient
/// error (InternalError, SlowDown, ServiceUnavailable) are sent again, up to 3 times with a short
/// backoff (a plain sleep: this runs in cleanup, past the run deadline too). Panics on any other
/// per-key error, or on a transient one that outlasts the retries.
async fn delete_versions(
    client: &aws_sdk_s3::Client,
    name: &str,
    mut entries: Vec<ObjectIdentifier>,
) {
    const TRANSIENT: [&str; 3] = ["InternalError", "SlowDown", "ServiceUnavailable"];
    let mut delay = Duration::from_millis(200);
    for attempt in 0..=3 {
        let delete = Delete::builder()
            .set_objects(Some(entries.clone()))
            .quiet(true)
            .build()
            .expect("delete request");
        let out = client
            .delete_objects()
            .bucket(name)
            .delete(delete)
            .send()
            .await
            .unwrap_or_else(|e| panic!("deleting the objects of {name}: {e:?}"));
        let (transient, failed): (Vec<_>, Vec<_>) = out
            .errors()
            .iter()
            .partition(|e| e.code().is_some_and(|code| TRANSIENT.contains(&code)));
        let describe = |errors: &[&aws_sdk_s3::types::Error]| -> Vec<String> {
            errors
                .iter()
                .map(|e| {
                    format!(
                        "{:?} {:?}: {:?} {:?}",
                        e.key(),
                        e.version_id(),
                        e.code(),
                        e.message()
                    )
                })
                .collect()
        };
        assert!(
            failed.is_empty(),
            "deleting the objects of {name}: {:?}",
            describe(&failed)
        );
        if transient.is_empty() {
            return;
        }
        assert!(
            attempt < 3,
            "deleting the objects of {name}, after 3 retries: {:?}",
            describe(&transient)
        );
        entries = transient
            .iter()
            .map(|e| {
                ObjectIdentifier::builder()
                    .set_key(e.key().map(str::to_owned))
                    .set_version_id(e.version_id().map(str::to_owned))
                    .build()
                    .expect("object identifier")
            })
            .collect();
        tokio::time::sleep(delay).await;
        delay *= 2;
    }
}

/// Deletes `left` through a new `Target` (buckets, then roles, then users); each deletion runs as
/// a task of its own so that one failing does not stop the others. Returns what failed.
async fn clean_up(is_aws: bool, mut left: Vec<Resource>) -> Vec<String> {
    let t = Arc::new(if is_aws {
        Target::aws().await
    } else {
        Target::mucket()
    });
    left.sort_by_key(|r| match r {
        Resource::Bucket { .. } => 0,
        Resource::Role(_) => 1,
        Resource::User(_) => 2,
    });
    let mut failures = Vec::new();
    for resource in left {
        let what = format!("{resource:?}");
        let t = Arc::clone(&t);
        let deleted = tokio::spawn(async move {
            match &resource {
                Resource::Bucket { name, region } => {
                    if t.bucket_exists_in(name, region).await {
                        t.destroy_bucket_in(name, region).await;
                    }
                }
                Resource::User(name) => t.destroy_user(name).await,
                Resource::Role(name) => t.destroy_role(name).await,
            }
        })
        .await;
        if let Err(e) = deleted {
            failures.push(format!("deleting {what}: {e}"));
        }
    }
    failures
}

/// `CONFORMANCE_DEADLINE` as a time; panics on a value that is not whole seconds.
fn parse_deadline(value: Option<&str>) -> Option<SystemTime> {
    let value = value?;
    let secs: u64 = value
        .trim()
        .parse()
        .unwrap_or_else(|e| panic!("{DEADLINE_VAR}={value:?}: {e}"));
    Some(UNIX_EPOCH + Duration::from_secs(secs))
}

/// How long to sleep before the next try of a wait: `interval`, cut to what is left before
/// `deadline`; `None` once `deadline` has passed.
fn pause_before(
    interval: Duration,
    now: SystemTime,
    deadline: Option<SystemTime>,
) -> Option<Duration> {
    let Some(deadline) = deadline else {
        return Some(interval);
    };
    let left = deadline.duration_since(now).ok().filter(|d| !d.is_zero())?;
    Some(interval.min(left))
}

/// Whether `CONFORMANCE_DEADLINE` (`deadline`) has passed at `now`.
fn past_deadline(now: SystemTime, deadline: Option<SystemTime>) -> bool {
    deadline.is_some_and(|deadline| now >= deadline)
}

/// Whether `CONFORMANCE_DEADLINE` has passed: an optional loop (a probe) stops there instead of
/// panicking.
pub fn run_deadline_passed() -> bool {
    past_deadline(SystemTime::now(), *RUN_DEADLINE)
}

/// Panics past `CONFORMANCE_DEADLINE`, before `what` starts: a test, or the creation of a bucket,
/// user or role. A test that is not waiting would otherwise go on, and libtest would start the
/// queued ones, until the time box kills the binary without cleanup.
fn stop_at_run_deadline(what: &str) {
    check_run_deadline(what, SystemTime::now(), *RUN_DEADLINE);
}

fn check_run_deadline(what: &str, now: SystemTime, deadline: Option<SystemTime>) {
    assert!(
        !past_deadline(now, deadline),
        "AWS run deadline reached ({DEADLINE_VAR}): not {what}"
    );
}

/// How long Drop waits for cleanup: `CLEANUP_TIMEOUT`, cut to `KILL_SLACK` before the end of the
/// time box.
fn cleanup_wait(now: SystemTime, deadline: Option<SystemTime>) -> Duration {
    match deadline {
        None => CLEANUP_TIMEOUT,
        Some(deadline) => (deadline + BOX_MARGIN - KILL_SLACK)
            .duration_since(now)
            .unwrap_or_default()
            .min(CLEANUP_TIMEOUT),
    }
}

/// Sleeps `interval` between two tries of an AWS wait. Past `CONFORMANCE_DEADLINE` it panics
/// instead, so that the test unwinds and its `Target` deletes what it created before the time
/// box kills the binary (a killed binary runs no cleanup).
async fn pause(interval: Duration) {
    pause_until(interval, *RUN_DEADLINE).await;
}

async fn pause_until(interval: Duration, deadline: Option<SystemTime>) {
    match pause_before(interval, SystemTime::now(), deadline) {
        Some(sleep) => tokio::time::sleep(sleep).await,
        None => panic!(
            "AWS run deadline reached ({DEADLINE_VAR}): giving up this wait so that cleanup runs"
        ),
    }
}

/// The current `delay`, which then doubles up to `MAX_BACKOFF`.
fn backoff(delay: &mut Duration) -> Duration {
    let current = *delay;
    *delay = (current * 2).min(MAX_BACKOFF);
    current
}

/// IAM's answer to a trust policy naming a principal it does not know (yet).
fn is_invalid_principal<E: ProvideErrorMetadata>(
    e: &aws_sdk_iam::error::SdkError<E, aws_sdk_iam::config::http::HttpResponse>,
) -> bool {
    e.as_service_error().is_some_and(|e| {
        e.code() == Some("MalformedPolicyDocument")
            && e.message()
                .is_some_and(|m| m.starts_with("Invalid principal in policy"))
    })
}

fn is_no_such_entity<E: ProvideErrorMetadata>(
    e: &aws_sdk_iam::error::SdkError<E, aws_sdk_iam::config::http::HttpResponse>,
) -> bool {
    e.as_service_error().and_then(ProvideErrorMetadata::code) == Some("NoSuchEntity")
}

fn random_hex(len: usize) -> String {
    let mut rng = rand::rng();
    (0..len)
        .map(|_| char::from_digit(rng.random_range(0..16), 16).expect("digit below 16"))
        .collect()
}

fn s3_client(
    shared: Option<&SdkConfig>,
    endpoint: &str,
    region: &str,
    creds: &Creds,
) -> aws_sdk_s3::Client {
    let builder = match shared {
        Some(shared) => aws_sdk_s3::config::Builder::from(shared),
        None => aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(endpoint)
            .region(Region::new(region.to_owned()))
            .force_path_style(true),
    };
    aws_sdk_s3::Client::from_conf(builder.credentials_provider(creds.provider()).build())
}

fn iam_client(shared: Option<&SdkConfig>, endpoint: &str, creds: &Creds) -> aws_sdk_iam::Client {
    let builder = match shared {
        Some(shared) => aws_sdk_iam::config::Builder::from(shared),
        None => aws_sdk_iam::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(endpoint)
            .region(Region::new(IAM_REGION)),
    };
    aws_sdk_iam::Client::from_conf(builder.credentials_provider(creds.provider()).build())
}

fn sts_client(
    shared: Option<&SdkConfig>,
    endpoint: &str,
    region: &str,
    creds: &Creds,
) -> aws_sdk_sts::Client {
    let builder = match shared {
        Some(shared) => aws_sdk_sts::config::Builder::from(shared),
        None => aws_sdk_sts::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(endpoint)
            .region(Region::new(region.to_owned())),
    };
    aws_sdk_sts::Client::from_conf(builder.credentials_provider(creds.provider()).build())
}

struct InProcess {
    addr: SocketAddr,
    website_addr: SocketAddr,
    store: Store,
    _data_dir: TempDir,
}

static IN_PROCESS: OnceLock<InProcess> = OnceLock::new();

fn in_process_store() -> Store {
    IN_PROCESS
        .get_or_init(start_in_process_server)
        .store
        .clone()
}

fn start_in_process_server() -> InProcess {
    let data_dir = tempfile::tempdir().expect("creating server data dir");
    let config = Config {
        root_access_key: TEST_ACCESS_KEY.to_owned(),
        root_secret_key: TEST_SECRET_KEY.to_owned(),
        data_dir: data_dir.path().to_path_buf(),
        region: TEST_REGION.to_owned(),
        domain: None,
        api_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        website_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        website_domain: "s3-website.localhost".to_owned(),
        fsync: false,
        log_format: LogFormat::Text,
        socket_buffer: 1 << 20,
        account_id: TEST_ACCOUNT_ID.to_owned(),
        trust_forwarded_proto: false,
        default_public_access_block: true,
        log_s3s_debug: false,
        bootstrap: None,
        max_connections: MaxConnections::Auto,
    };
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("mucket-conformance".to_owned())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("building server runtime");
            runtime.block_on(async move {
                let server = Server::bind(config).await.expect("binding server");
                tx.send((
                    server.local_addr(),
                    server.website_local_addr(),
                    server.store(),
                ))
                .expect("test thread waits for the address");
                server.serve(std::future::pending()).await.expect("serving");
            });
        })
        .expect("spawning server thread");
    let (addr, website_addr, store) = rx.recv().expect("server thread failed to start");
    InProcess {
        addr,
        website_addr,
        store,
        _data_dir: data_dir,
    }
}

#[derive(Clone)]
pub struct RawClient {
    http: reqwest::Client,
    endpoint: String,
    /// Sent as `Host` instead of the endpoint's authority.
    host: Option<String>,
    region: String,
    /// The SigV4 signing name: `s3`, `iam` or `sts`.
    service: String,
    /// Whether a query-protocol `Throttling` answer is retried (AWS's IAM and STS endpoints).
    retry_throttling: bool,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

#[derive(Clone)]
enum Signing {
    Target,
    Unsigned,
    With {
        access_key: String,
        secret_key: String,
    },
}

#[derive(Clone)]
pub struct RawRequest {
    client: RawClient,
    method: Method,
    path_and_query: String,
    headers: Vec<(String, String)>,
    body: Bytes,
    signing: Signing,
    time: Option<SystemTime>,
    payload_hash: Option<String>,
    region: Option<String>,
    presigned: bool,
    /// Signed by hand (`sign_with_date_header`, `hand_signed`).
    date_signed: bool,
    /// The timestamp line of a `sign_with_date_header` string to sign, instead of the request's own.
    timestamp_line: Option<String>,
    /// Added after signing, so the signature does not cover them (`unsigned_header`).
    unsigned_headers: Vec<(String, String)>,
    /// The request is meant to fail its signature check: no diagnostic is printed for it.
    expect_mismatch: bool,
}

impl RawClient {
    fn new(
        endpoint: &str,
        region: &str,
        service: &str,
        creds: &Creds,
        timeout: Option<Duration>,
    ) -> RawClient {
        RawClient {
            http: no_redirects(timeout),
            endpoint: endpoint.to_owned(),
            host: None,
            region: region.to_owned(),
            service: service.to_owned(),
            retry_throttling: false,
            access_key: creds.access_key.clone(),
            secret_key: creds.secret_key.clone(),
            session_token: creds.session_token.clone(),
        }
    }

    pub fn request(&self, method: Method, path_and_query: &str) -> RawRequest {
        RawRequest {
            client: self.clone(),
            method,
            path_and_query: path_and_query.to_owned(),
            headers: Vec::new(),
            body: Bytes::new(),
            signing: Signing::Target,
            time: None,
            payload_hash: None,
            region: None,
            presigned: false,
            date_signed: false,
            timestamp_line: None,
            unsigned_headers: Vec::new(),
            expect_mismatch: false,
        }
    }
}

impl RawRequest {
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    pub fn body(mut self, bytes: impl Into<Bytes>) -> Self {
        self.body = bytes.into();
        self
    }

    /// An `application/x-www-form-urlencoded` body of `pairs` (`form_body`) with the
    /// `Content-Type` the AWS SDK sends for IAM and STS. The signature hashes these same bytes.
    pub fn form(self, pairs: &[(&str, &str)]) -> Self {
        self.header("content-type", "application/x-www-form-urlencoded")
            .body(form_body(pairs))
    }

    pub fn unsigned(mut self) -> Self {
        self.signing = Signing::Unsigned;
        self
    }

    pub fn sign_with(mut self, access_key: &str, secret_key: &str) -> Self {
        self.signing = Signing::With {
            access_key: access_key.to_owned(),
            secret_key: secret_key.to_owned(),
        };
        self
    }

    pub fn sign_at(mut self, time: SystemTime) -> Self {
        self.time = Some(time);
        self
    }

    /// Signs with this region in the credential scope instead of the target's.
    pub fn sign_region(mut self, region: &str) -> Self {
        self.region = Some(region.to_owned());
        self
    }

    /// Signs in the query string (`X-Amz-Signature`, 15 minutes) instead of the `Authorization`
    /// header.
    pub fn presigned(mut self) -> Self {
        self.presigned = true;
        self
    }

    /// Signs by hand, as botocore does when a request has a `Date` header: `date` is sent as `Date`
    /// and no `x-amz-date` is added. Every header of the request is signed; the timestamp line of
    /// the string to sign is the `x-amz-date` header when the request has one, else `date`
    /// verbatim, as S3 builds it. The credential scope date is that of `sign_at` (now by default).
    pub fn sign_with_date_header(mut self, date: &str) -> Self {
        self.date_signed = true;
        self.header("date", date)
    }

    /// Signs by hand like `sign_with_date_header` without adding a `Date` header; with neither
    /// `Date` nor `x-amz-date` in the request, `timestamp_line` must give the timestamp line.
    pub fn hand_signed(mut self) -> Self {
        self.date_signed = true;
        self
    }

    /// Puts `line` on the timestamp line of the `sign_with_date_header` string to sign.
    pub fn timestamp_line(mut self, line: &str) -> Self {
        self.timestamp_line = Some(line.to_owned());
        self
    }

    /// Adds a header after signing, so it is sent but not covered by the signature.
    pub fn unsigned_header(mut self, name: &str, value: &str) -> Self {
        self.unsigned_headers
            .push((name.to_owned(), value.to_owned()));
        self
    }

    /// Signs with this payload hash instead of the body's (sent as `x-amz-content-sha256` when the
    /// signing name is `s3`).
    pub fn payload_hash(mut self, value: &str) -> Self {
        self.payload_hash = Some(value.to_owned());
        self
    }

    /// Marks a request built to fail its signature check (a tampered body, a wrong secret): an
    /// IAM or STS `SignatureDoesNotMatch` answer to it prints no diagnostic.
    pub fn expect_signature_mismatch(mut self) -> Self {
        self.expect_mismatch = true;
        self
    }

    /// Builds the request with its `Host` header and signature applied, without sending it.
    pub fn into_http(self) -> http::Request<Bytes> {
        let url = format!("{}{}", self.client.endpoint, self.path_and_query);
        let mut req = http::Request::builder()
            .method(self.method.clone())
            .uri(&url)
            .body(self.body.clone())
            .expect("building request");
        let host = self.client.host.clone().unwrap_or_else(|| {
            let uri = req.uri();
            let host = uri.host().expect("endpoint has a host");
            match uri.port_u16() {
                Some(port) => format!("{host}:{port}"),
                None => host.to_owned(),
            }
        });
        let headers = req.headers_mut();
        headers.insert(http::header::HOST, header_value(&host));
        for (name, value) in &self.headers {
            let name = HeaderName::from_bytes(name.as_bytes()).expect("valid header name");
            headers.append(name, header_value(value));
        }

        let credentials = match &self.signing {
            Signing::Unsigned => None,
            Signing::Target => Some(Credentials::new(
                &self.client.access_key,
                &self.client.secret_key,
                self.client.session_token.clone(),
                None,
                "conformance",
            )),
            Signing::With {
                access_key,
                secret_key,
            } => Some(Credentials::new(
                access_key,
                secret_key,
                (*access_key == self.client.access_key)
                    .then(|| self.client.session_token.clone())
                    .flatten(),
                None,
                "conformance",
            )),
        };
        match credentials {
            Some(credentials) if self.date_signed => self.sign_by_hand(&mut req, &credentials),
            Some(credentials) => self.sign(&mut req, credentials),
            None => {}
        }
        for (name, value) in &self.unsigned_headers {
            let name = HeaderName::from_bytes(name.as_bytes()).expect("valid header name");
            req.headers_mut().append(name, header_value(value));
        }
        req
    }

    pub async fn send(self) -> RawResponse {
        self.try_send().await.unwrap_or_else(|e| panic!("{e}"))
    }

    /// `send` that returns a transport failure instead of panicking. A client that retries
    /// throttling (`Target::raw_iam`, `Target::raw_sts` on AWS) sends the request again, with
    /// backoff, while it answers 400 `Throttling`.
    pub async fn try_send(self) -> Result<RawResponse, SendError> {
        if !self.client.retry_throttling {
            return self.send_once().await;
        }
        let mut delay = Duration::from_secs(1);
        for _ in 0..THROTTLE_RETRIES {
            let resp = self.clone().send_once().await?;
            let throttled = resp.status == StatusCode::BAD_REQUEST
                && resp
                    .query_error()
                    .is_some_and(|(code, _)| code == "Throttling");
            if !throttled {
                return Ok(resp);
            }
            pause(backoff(&mut delay)).await;
        }
        self.send_once().await
    }

    async fn send_once(self) -> Result<RawResponse, SendError> {
        let http = self.client.http.clone();
        let diagnose = self.client.retry_throttling && !self.expect_mismatch;
        let req = self.into_http();
        let canonical = diagnose
            .then(|| Some((canonical_request(&req)?, req.body().clone())))
            .flatten();
        let request = format!("{} {}", req.method(), req.uri());
        let req = reqwest::Request::try_from(req).expect("converting request");
        let resp = match http.execute(req).await {
            Ok(resp) => resp,
            Err(error) => {
                return Err(SendError {
                    request,
                    stage: SendStage::Request,
                    error,
                });
            }
        };
        let (status, headers) = (resp.status(), resp.headers().clone());
        match resp.bytes().await {
            Ok(body) => {
                let resp = RawResponse {
                    status,
                    headers,
                    body,
                };
                if let Some((canonical, sent)) = &canonical
                    && let Some(report) = signature_mismatch_report(&resp, canonical, sent)
                {
                    eprintln!("{request}: {report}");
                }
                Ok(resp)
            }
            Err(error) => Err(SendError {
                request,
                stage: SendStage::ResponseBody,
                error,
            }),
        }
    }

    fn sign(&self, req: &mut http::Request<Bytes>, credentials: Credentials) {
        let identity = credentials.into();
        let mut settings = SigningSettings::default();
        settings.percent_encoding_mode = PercentEncodingMode::Single;
        settings.payload_checksum_kind = if self.client.service == "s3" {
            PayloadChecksumKind::XAmzSha256
        } else {
            PayloadChecksumKind::NoHeader
        };
        settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
        if self.presigned {
            settings.signature_location = SignatureLocation::QueryParams;
            settings.expires_in = Some(Duration::from_secs(900));
        }
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(self.region.as_deref().unwrap_or(&self.client.region))
            .name(&self.client.service)
            .time(self.time.unwrap_or_else(SystemTime::now))
            .settings(settings)
            .build()
            .expect("signing params")
            .into();
        let url = req.uri().to_string();
        let signable = SignableRequest::new(
            req.method().as_str(),
            url,
            req.headers()
                .iter()
                .map(|(k, v)| (k.as_str(), v.to_str().expect("ASCII header value"))),
            match &self.payload_hash {
                Some(hash) => SignableBody::Precomputed(hash.clone()),
                None => SignableBody::Bytes(req.body()),
            },
        )
        .expect("signable request");
        let (instructions, _signature) = sign(signable, &params).expect("signing").into_parts();
        instructions.apply_to_request_http1x(req);
    }
}

impl RawRequest {
    fn sign_by_hand(&self, req: &mut http::Request<Bytes>, credentials: &Credentials) {
        let time = self.time.unwrap_or_else(SystemTime::now);
        let secs = time
            .duration_since(UNIX_EPOCH)
            .expect("time after epoch")
            .as_secs();
        let scope_date = DateTime::from_secs(secs as i64)
            .fmt(DateTimeFormat::DateTime)
            .expect("formatting the signing time")
            .replace('-', "");
        let region = self.region.as_deref().unwrap_or(&self.client.region);
        let service = &self.client.service;
        let scope = format!("{}/{region}/{service}/aws4_request", &scope_date[..8]);
        let timestamp = self.timestamp_line.clone().unwrap_or_else(|| {
            let header = req
                .headers()
                .get("x-amz-date")
                .or_else(|| req.headers().get("date"))
                .expect("a Date header or a timestamp_line");
            header.to_str().expect("ASCII date").to_owned()
        });
        let payload = self
            .payload_hash
            .clone()
            .unwrap_or_else(|| hex(&Sha256::digest(req.body())));
        let headers = req.headers_mut();
        if service == "s3" {
            headers.insert("x-amz-content-sha256", header_value(&payload));
        }
        if let Some(token) = credentials.session_token() {
            headers.insert("x-amz-security-token", header_value(token));
        }
        let mut names: Vec<&str> = headers.keys().map(HeaderName::as_str).collect();
        names.sort_unstable();
        let canonical_headers: String = names
            .iter()
            .map(|name| {
                let values: Vec<String> = headers
                    .get_all(*name)
                    .iter()
                    .map(|v| {
                        let value = v.to_str().expect("ASCII header value");
                        value
                            .split(' ')
                            .filter(|part| !part.is_empty())
                            .collect::<Vec<_>>()
                            .join(" ")
                    })
                    .collect();
                format!("{name}:{}\n", values.join(","))
            })
            .collect();
        let signed = names.join(";");
        let mut query: Vec<&str> = req
            .uri()
            .query()
            .unwrap_or_default()
            .split('&')
            .filter(|p| !p.is_empty())
            .collect();
        query.sort_unstable();
        let canonical = format!(
            "{}\n{}\n{}\n{canonical_headers}\n{signed}\n{payload}",
            req.method(),
            req.uri().path(),
            query.join("&"),
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
            hex(&Sha256::digest(canonical.as_bytes()))
        );
        let key = v4::generate_signing_key(credentials.secret_access_key(), time, region, service);
        let signature = v4::calculate_signature(key, string_to_sign.as_bytes());
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
            credentials.access_key_id()
        );
        req.headers_mut()
            .insert(http::header::AUTHORIZATION, header_value(&authorization));
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// RFC 3986 unreserved characters, the only ones SigV4 leaves unescaped.
const SIGV4_UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// A Query-protocol form body as the AWS SDK writes it: `name=value` pairs joined by `&`, each
/// percent-encoded per SigV4 (RFC 3986, uppercase hex: `+` `/` `=` are `%2B` `%2F` `%3D`, a space
/// `%20`, `~` kept). `serde_urlencoded` writes a space as `+`, keeps `*` and escapes `~`.
pub fn form_body(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(name, value)| {
            format!(
                "{}={}",
                utf8_percent_encode(name, SIGV4_UNRESERVED),
                utf8_percent_encode(value, SIGV4_UNRESERVED)
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// The SigV4 canonical request of a signed request, rebuilt from its `Authorization` header's
/// `SignedHeaders` (a diagnostic; the query string is sorted as sent, not re-encoded; `host` falls
/// back to the URI's authority).
fn canonical_request(req: &http::Request<Bytes>) -> Option<String> {
    let authorization = req
        .headers()
        .get(http::header::AUTHORIZATION)?
        .to_str()
        .ok()?;
    let signed = authorization
        .split(", ")
        .find_map(|part| part.strip_prefix("SignedHeaders="))?;
    let headers: Vec<String> = signed
        .split(';')
        .map(|name| {
            let mut values: Vec<&str> = req
                .headers()
                .get_all(name)
                .iter()
                .filter_map(|v| v.to_str().ok())
                .map(str::trim)
                .collect();
            if values.is_empty()
                && name == "host"
                && let Some(authority) = req.uri().authority()
            {
                values.push(authority.as_str());
            }
            format!("{name}:{}", values.join(","))
        })
        .collect();
    let mut query: Vec<&str> = req
        .uri()
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|p| !p.is_empty())
        .collect();
    query.sort_unstable();
    let payload: String = Sha256::digest(req.body())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    Some(format!(
        "{}\n{}\n{}\n{}\n\n{signed}\n{payload}",
        req.method(),
        req.uri().path(),
        query.join("&"),
        headers.join("\n")
    ))
}

/// For a `SignatureDoesNotMatch` answer: AWS's `Message`, `RequestId`, `CanonicalRequest` and
/// `StringToSign` (when its error body carries them), and the harness's own canonical request,
/// Content-Length and body (`sent`).
fn signature_mismatch_report(resp: &RawResponse, canonical: &str, sent: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(&resp.body).ok()?;
    let doc = roxmltree::Document::parse(text).ok()?;
    let field = |name: &str| {
        doc.descendants()
            .find(|n| n.tag_name().name() == name)
            .map(|n| n.text().unwrap_or_default().to_owned())
    };
    if field("Code").as_deref() != Some("SignatureDoesNotMatch") {
        return None;
    }
    let redacted = |name: &str| field(name).map(|v| redact_tokens(&v));
    let shown = &sent[..sent.len().min(MISMATCH_BODY_SHOWN)];
    Some(format!(
        "SignatureDoesNotMatch\nAWS Message: {:?}\nAWS RequestId: {:?}\nAWS CanonicalRequest: {:?}\nAWS StringToSign: {:?}\nharness canonical request:\n{}\nharness Content-Length: {}\nharness body: {:?} ({} bytes total)",
        field("Message"),
        field("RequestId"),
        redacted("CanonicalRequest"),
        redacted("StringToSign"),
        redact_tokens(canonical),
        sent.len(),
        String::from_utf8_lossy(shown),
        sent.len(),
    ))
}

/// The most bytes of a request body a signature-mismatch report prints.
const MISMATCH_BODY_SHOWN: usize = 2_048;

/// `text` with the value of every session token replaced by `<redacted>`: an
/// `x-amz-security-token:` header line and an `X-Amz-Security-Token=` query parameter.
fn redact_tokens(text: &str) -> String {
    const HEADER: &str = "x-amz-security-token:";
    const PARAM: &str = "x-amz-security-token=";
    text.split('\n')
        .map(|line| {
            if line.len() >= HEADER.len()
                && line.is_char_boundary(HEADER.len())
                && line[..HEADER.len()].eq_ignore_ascii_case(HEADER)
            {
                return format!("{}<redacted>", &line[..HEADER.len()]);
            }
            let lower = line.to_ascii_lowercase();
            let mut out = String::new();
            let mut rest = 0;
            for (start, _) in lower.match_indices(PARAM) {
                if start < rest {
                    continue;
                }
                let value = start + PARAM.len();
                let end = line[value..].find('&').map_or(line.len(), |i| value + i);
                out.push_str(&line[rest..value]);
                out.push_str("<redacted>");
                rest = end;
            }
            out.push_str(&line[rest..]);
            out
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `s3-website-<region>.amazonaws.com` for the older regions, `s3-website.<region>.amazonaws.com`
/// for the others.
fn aws_website_suffix(region: &str) -> String {
    if DASH_WEBSITE_REGIONS.contains(&region) {
        format!("s3-website-{region}.amazonaws.com")
    } else {
        format!("s3-website.{region}.amazonaws.com")
    }
}

/// A bucket website endpoint (`Target::website`); requests are unsigned unless `signed`.
#[derive(Clone)]
pub struct WebsiteClient {
    raw: RawClient,
}

pub struct WebsiteRequest {
    raw: RawRequest,
}

impl WebsiteClient {
    pub fn request(&self, method: Method, path_and_query: &str) -> WebsiteRequest {
        WebsiteRequest {
            raw: self.raw.request(method, path_and_query).unsigned(),
        }
    }

    pub async fn get(&self, path: &str) -> RawResponse {
        self.request(Method::GET, path).send().await
    }
}

impl WebsiteRequest {
    pub fn header(self, name: &str, value: &str) -> Self {
        WebsiteRequest {
            raw: self.raw.header(name, value),
        }
    }

    /// Signs with the target's credentials (`Authorization` header), as a REST request would be.
    pub fn signed(self) -> Self {
        let mut raw = self.raw;
        raw.signing = Signing::Target;
        WebsiteRequest { raw }
    }

    pub async fn send(self) -> RawResponse {
        self.raw.send().await
    }
}

fn no_redirects(timeout: Option<Duration>) -> reqwest::Client {
    let builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
    match timeout {
        Some(timeout) => builder.timeout(timeout),
        None => builder,
    }
    .build()
    .expect("building HTTP client")
}

/// `<yyyymmdd>T<hhmmss>Z` and RFC 3339 (whole seconds) of `time`.
fn form_dates(time: SystemTime) -> (String, String) {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .expect("time after 1970")
        .as_secs();
    let rfc3339 = DateTime::from_secs(seconds as i64)
        .fmt(DateTimeFormat::DateTime)
        .expect("formatting a date");
    (rfc3339.replace(['-', ':'], ""), rfc3339)
}

/// A `multipart/form-data` POST Object request: fields in call order, then the file, then the
/// fields after it.
pub struct PostFormBuilder {
    http: reqwest::Client,
    url: String,
    region: String,
    creds: Creds,
    fields: Vec<(String, String)>,
    after_file: Vec<(String, String)>,
    headers: Vec<(String, String)>,
    file: Option<(String, Option<String>, Bytes)>,
    chunked: bool,
}

impl PostFormBuilder {
    pub fn field(mut self, name: &str, value: &str) -> Self {
        self.fields.push((name.to_owned(), value.to_owned()));
        self
    }

    /// Replaces the value of a field already added.
    pub fn set(mut self, name: &str, value: &str) -> Self {
        let field = self
            .fields
            .iter_mut()
            .find(|(n, _)| n == name)
            .unwrap_or_else(|| panic!("no form field {name}"));
        field.1 = value.to_owned();
        self
    }

    /// The value of a field already added.
    pub fn value(&self, name: &str) -> Option<String> {
        self.fields
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    }

    pub fn remove(mut self, name: &str) -> Self {
        self.fields.retain(|(n, _)| n != name);
        self
    }

    /// Signs with the target's credentials.
    pub fn signed(self, conditions: serde_json::Value, expiration: SystemTime) -> Self {
        let creds = self.creds.clone();
        self.signed_as(&creds, conditions, expiration)
    }

    /// Adds the SigV4 signing fields: the policy (`expiration` and `conditions`, plus conditions
    /// on the signing fields), base64-encoded, signed with `creds` for service `s3`.
    pub fn signed_as(
        mut self,
        creds: &Creds,
        mut conditions: serde_json::Value,
        expiration: SystemTime,
    ) -> Self {
        let now = SystemTime::now();
        let (amz_date, _) = form_dates(now);
        let (_, expiration) = form_dates(expiration);
        let credential = format!(
            "{}/{}/{}/s3/aws4_request",
            creds.access_key,
            &amz_date[..8],
            self.region
        );
        let mut signing = vec![
            ("x-amz-algorithm", "AWS4-HMAC-SHA256".to_owned()),
            ("x-amz-credential", credential),
            ("x-amz-date", amz_date),
        ];
        if let Some(token) = &creds.session_token {
            signing.push(("x-amz-security-token", token.clone()));
        }
        let list = conditions
            .as_array_mut()
            .expect("POST policy conditions are a JSON array");
        for (name, value) in &signing {
            list.push(serde_json::json!({ *name: value }));
        }
        let policy = serde_json::json!({ "expiration": expiration, "conditions": conditions });
        let policy = BASE64.encode(policy.to_string());
        let key = v4::generate_signing_key(&creds.secret_key, now, &self.region, "s3");
        let signature = v4::calculate_signature(key, policy.as_bytes());
        for (name, value) in signing {
            self = self.field(name, &value);
        }
        self.field("policy", &policy)
            .field("x-amz-signature", &signature)
    }

    pub fn file(
        mut self,
        filename: &str,
        content_type: Option<&str>,
        bytes: impl Into<Bytes>,
    ) -> Self {
        self.file = Some((
            filename.to_owned(),
            content_type.map(str::to_owned),
            bytes.into(),
        ));
        self
    }

    pub fn after_file(mut self, name: &str, value: &str) -> Self {
        self.after_file.push((name.to_owned(), value.to_owned()));
        self
    }

    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    /// Sends the body with `Transfer-Encoding: chunked` instead of a `Content-Length`.
    pub fn chunked(mut self) -> Self {
        self.chunked = true;
        self
    }

    pub async fn send(self) -> RawResponse {
        let boundary = format!("----mucketform{}", random_hex(16));
        let mut body = Vec::new();
        let part = |body: &mut Vec<u8>, name: &str, extra: &str, data: &[u8]| {
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"{extra}\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(data);
            body.extend_from_slice(b"\r\n");
        };
        for (name, value) in &self.fields {
            part(&mut body, name, "", value.as_bytes());
        }
        if let Some((filename, content_type, bytes)) = &self.file {
            let extra = match content_type {
                Some(ct) => format!("; filename=\"{filename}\"\r\nContent-Type: {ct}"),
                None => format!("; filename=\"{filename}\""),
            };
            part(&mut body, "file", &extra, bytes);
        }
        for (name, value) in &self.after_file {
            part(&mut body, name, "", value.as_bytes());
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());

        let mut req = self.http.post(&self.url).header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        );
        for (name, value) in &self.headers {
            req = req.header(name, value);
        }
        let req = if self.chunked {
            let chunks: Vec<Result<Bytes, io::Error>> = body
                .chunks(16 * 1024)
                .map(|c| Ok(Bytes::copy_from_slice(c)))
                .collect();
            req.body(reqwest::Body::wrap_stream(futures_util::stream::iter(
                chunks,
            )))
        } else {
            req.body(body)
        };
        let resp = req
            .send()
            .await
            .unwrap_or_else(|e| panic!("POST {}: {e:?}", self.url));
        let (status, headers) = (resp.status(), resp.headers().clone());
        let body = resp
            .bytes()
            .await
            .unwrap_or_else(|e| panic!("POST {}: reading response body: {e:?}", self.url));
        RawResponse {
            status,
            headers,
            body,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendStage {
    /// Before a response head arrived.
    Request,
    /// After the response head, while reading its body.
    ResponseBody,
}

#[derive(Debug)]
pub struct SendError {
    /// `<method> <url>`.
    pub request: String,
    pub stage: SendStage,
    pub error: reqwest::Error,
}

impl SendError {
    /// The peer reset the connection or closed it while the request was being written, before any
    /// response head arrived (seen as a reset, a broken pipe, an unexpected EOF or hyper's
    /// incomplete message).
    pub fn is_reset_while_sending(&self) -> bool {
        if self.stage != SendStage::Request {
            return false;
        }
        let mut source: Option<&(dyn Error + 'static)> = Some(&self.error);
        while let Some(error) = source {
            if let Some(e) = error.downcast_ref::<io::Error>()
                && matches!(
                    e.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::UnexpectedEof
                )
            {
                return true;
            }
            if error
                .downcast_ref::<hyper::Error>()
                .is_some_and(hyper::Error::is_incomplete_message)
            {
                return true;
            }
            source = error.source();
        }
        false
    }
}

impl Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.stage {
            SendStage::Request => write!(f, "{}: {:?}", self.request, self.error),
            SendStage::ResponseBody => {
                write!(
                    f,
                    "{}: reading response body: {:?}",
                    self.request, self.error
                )
            }
        }
    }
}

pub struct RawResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl RawResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    pub fn error_code(&self) -> Option<String> {
        self.error_field("Code")
    }

    /// The answer as an `AWS-PROBE:` line records it: `<status> <Code> <Message>` of an S3 or
    /// query-protocol error, else `<status>` and the first 300 bytes of the body.
    pub fn probe(&self) -> String {
        let status = self.status.as_u16();
        let error = self.query_error().or_else(|| {
            Some((
                self.error_code()?,
                self.error_field("Message").unwrap_or_default(),
            ))
        });
        match error {
            Some((code, message)) => format!("{status} {code} {message:?}"),
            None => format!(
                "{status} body {:?}",
                String::from_utf8_lossy(&self.body[..self.body.len().min(300)])
            ),
        }
    }

    /// `Code` and `Message` of a query-protocol `ErrorResponse`.
    pub fn query_error(&self) -> Option<(String, String)> {
        let text = std::str::from_utf8(&self.body).ok()?;
        let doc = roxmltree::Document::parse(text).ok()?;
        let root = doc.root_element();
        if root.tag_name().name() != "ErrorResponse" {
            return None;
        }
        let error = root.children().find(|n| n.tag_name().name() == "Error")?;
        let field = |name: &str| {
            error
                .children()
                .find(|n| n.tag_name().name() == name)
                .map(|n| n.text().unwrap_or_default().to_owned())
        };
        Some((field("Code")?, field("Message").unwrap_or_default()))
    }

    /// The text of the first `<li>{name}: …</li>` of an HTML error page, HTML-unescaped.
    pub fn html_field(&self, name: &str) -> Option<String> {
        let text = std::str::from_utf8(&self.body).ok()?;
        let start = format!("<li>{name}: ");
        let (_, rest) = text.split_once(&start)?;
        let (value, _) = rest.split_once("</li>")?;
        Some(
            value
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&quot;", "\"")
                .replace("&#39;", "'")
                .replace("&amp;", "&"),
        )
    }

    pub fn error_field(&self, name: &str) -> Option<String> {
        let text = std::str::from_utf8(&self.body).ok()?;
        let doc = roxmltree::Document::parse(text).ok()?;
        let root = doc.root_element();
        if root.tag_name().name() != "Error" {
            return None;
        }
        root.children()
            .find(|n| n.tag_name().name() == name)
            .and_then(|n| n.text())
            .map(str::to_owned)
    }
}

fn header_value(value: &str) -> HeaderValue {
    HeaderValue::from_str(value).expect("valid header value")
}

#[cfg(test)]
mod tests {
    use aws_sdk_iam::config::interceptors::BeforeTransmitInterceptorContextRef;
    use aws_sdk_iam::config::{ConfigBag, Intercept, RuntimeComponents};
    use aws_sdk_iam::error::BoxError;

    use super::*;

    /// A request the SDK signed, taken before it is sent; sending is then refused.
    #[derive(Debug, Default)]
    struct Captured(Arc<Mutex<Option<http::Request<Bytes>>>>);

    impl Intercept for Captured {
        fn name(&self) -> &'static str {
            "Captured"
        }

        fn read_before_transmit(
            &self,
            context: &BeforeTransmitInterceptorContextRef<'_>,
            _runtime_components: &RuntimeComponents,
            _cfg: &mut ConfigBag,
        ) -> Result<(), BoxError> {
            let sent = context.request();
            let mut req = http::Request::builder()
                .method(sent.method())
                .uri(sent.uri())
                .body(Bytes::copy_from_slice(
                    sent.body().bytes().expect("in-memory body"),
                ))?;
            for (name, value) in sent.headers() {
                req.headers_mut()
                    .append(HeaderName::from_bytes(name.as_bytes())?, value.parse()?);
            }
            *self.0.lock().unwrap() = Some(req);
            Err("captured".into())
        }
    }

    const KEY: &str = "AKIDEXAMPLE";
    const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
    const ENDPOINT: &str = "http://127.0.0.1:9";

    fn iam_capturing() -> (
        aws_sdk_iam::Client,
        Arc<Mutex<Option<http::Request<Bytes>>>>,
    ) {
        let slot = Arc::new(Mutex::new(None));
        let config = aws_sdk_iam::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(IAM_REGION))
            .endpoint_url(ENDPOINT)
            .credentials_provider(Credentials::new(KEY, SECRET, None, None, "test"))
            .interceptor(Captured(slot.clone()))
            .build();
        (aws_sdk_iam::Client::from_conf(config), slot)
    }

    fn signed_header_names(authorization: &str) -> Vec<String> {
        let list = authorization
            .split(", ")
            .find_map(|part| part.strip_prefix("SignedHeaders="))
            .expect("SignedHeaders");
        list.split(';').map(str::to_owned).collect()
    }

    /// The request `RawRequest::form` builds for `params`, with the other headers the SDK signed
    /// (same values), signed by the harness at the SDK's time.
    fn raw_form_like_the_sdk(
        sdk: &http::Request<Bytes>,
        params: &[(&str, &str)],
    ) -> http::Request<Bytes> {
        let header = |name: &str| sdk.headers()[name].to_str().unwrap().to_owned();
        let amz_date = header("x-amz-date");
        let rfc3339 = format!(
            "{}-{}-{}T{}:{}:{}Z",
            &amz_date[0..4],
            &amz_date[4..6],
            &amz_date[6..8],
            &amz_date[9..11],
            &amz_date[11..13],
            &amz_date[13..15]
        );
        let time =
            SystemTime::try_from(DateTime::from_str(&rfc3339, DateTimeFormat::DateTime).unwrap())
                .unwrap();
        let creds = Creds {
            access_key: KEY.to_owned(),
            secret_key: SECRET.to_owned(),
            session_token: None,
        };
        let mut raw = RawClient::new(ENDPOINT, IAM_REGION, "iam", &creds, None)
            .request(Method::POST, sdk.uri().path())
            .form(params)
            .sign_at(time);
        for name in signed_header_names(&header("authorization")) {
            if !matches!(name.as_str(), "host" | "x-amz-date" | "content-type") {
                raw = raw.header(&name, &header(&name));
            }
        }
        raw.into_http()
    }

    #[tokio::test]
    async fn raw_iam_signer_matches_the_sdk_for_escaped_form_bodies() {
        let boundary = "arn:aws:iam::123456789012:policy/mucket-boundary";
        let marker = "AAEAAQ+/b==";
        let (iam, slot) = iam_capturing();
        let _refused = iam
            .create_user()
            .user_name("mucket-u-1")
            .permissions_boundary(boundary)
            .send()
            .await;
        let create = slot.lock().unwrap().take().expect("CreateUser captured");
        let _refused = iam.list_users().marker(marker).max_items(1).send().await;
        let list = slot.lock().unwrap().take().expect("ListUsers captured");
        let odd_marker = "a b*~\u{e9}+/=";
        let _refused = iam
            .list_roles()
            .marker(odd_marker)
            .max_items(1)
            .send()
            .await;
        let roles = slot.lock().unwrap().take().expect("ListRoles captured");

        for (what, sdk, params) in [
            (
                "CreateUser",
                &create,
                vec![
                    ("Action", "CreateUser"),
                    ("Version", "2010-05-08"),
                    ("UserName", "mucket-u-1"),
                    ("PermissionsBoundary", boundary),
                ],
            ),
            (
                "ListUsers",
                &list,
                vec![
                    ("Action", "ListUsers"),
                    ("Version", "2010-05-08"),
                    ("Marker", marker),
                    ("MaxItems", "1"),
                ],
            ),
            (
                "ListRoles",
                &roles,
                vec![
                    ("Action", "ListRoles"),
                    ("Version", "2010-05-08"),
                    ("Marker", odd_marker),
                    ("MaxItems", "1"),
                ],
            ),
        ] {
            let body = String::from_utf8(sdk.body().to_vec()).unwrap();
            assert!(body.contains('%'), "{what}: {body}");
            let raw = raw_form_like_the_sdk(sdk, &params);
            assert_eq!(raw.body(), sdk.body(), "{what}");
            assert_eq!(
                raw.headers()["content-type"],
                sdk.headers()["content-type"],
                "{what}"
            );
            assert_eq!(
                raw.headers()["authorization"],
                sdk.headers()["authorization"],
                "{what}"
            );
            assert_eq!(canonical_request(&raw), canonical_request(sdk), "{what}");
        }
    }

    #[test]
    fn mismatch_report_redacts_session_tokens() {
        let creds = Creds {
            access_key: KEY.to_owned(),
            secret_key: SECRET.to_owned(),
            session_token: Some("SECRET-TOKEN".to_owned()),
        };
        let req = RawClient::new(ENDPOINT, IAM_REGION, "iam", &creds, None)
            .request(Method::POST, "/")
            .form(&[("Action", "ListRoles"), ("Version", "2010-05-08")])
            .into_http();
        let canonical = canonical_request(&req).expect("signed");
        assert!(canonical.contains("x-amz-security-token:SECRET-TOKEN"));
        let aws =
            "POST\n/\nX-Amz-Security-Token=SECRET-TOKEN&a=b\nx-amz-security-token:SECRET-TOKEN\n";
        let aws = aws.replace('&', "&amp;");
        let body = format!(
            "<ErrorResponse><Error><Code>SignatureDoesNotMatch</Code><CanonicalRequest>{aws}</CanonicalRequest><StringToSign>{aws}</StringToSign></Error></ErrorResponse>"
        );
        let resp = RawResponse {
            status: StatusCode::FORBIDDEN,
            headers: HeaderMap::new(),
            body: Bytes::from(body),
        };
        let sent = vec![b'a'; 3_000];
        let report = signature_mismatch_report(&resp, &canonical, &sent).expect("report");
        assert!(!report.contains("SECRET-TOKEN"), "{report}");
        assert!(
            report.contains("x-amz-security-token:<redacted>"),
            "{report}"
        );
        assert!(
            report.contains("X-Amz-Security-Token=<redacted>&a=b"),
            "{report}"
        );
        assert!(report.contains("(3000 bytes total)"), "{report}");
        assert!(
            report.contains(&format!("{:?}", "a".repeat(2_048))),
            "{report}"
        );
        assert!(!report.contains(&"a".repeat(2_049)), "{report}");
    }

    #[test]
    fn form_body_escapes_as_sigv4() {
        assert_eq!(
            form_body(&[
                ("Action", "ListRoles"),
                ("Marker", "AAEAAQ+/b=="),
                ("X", "a b*~\u{e9}-_."),
            ]),
            "Action=ListRoles&Marker=AAEAAQ%2B%2Fb%3D%3D&X=a%20b%2A~%C3%A9-_."
        );
    }

    /// A Marker holding `+`, `/`, `=` and a space is written as SigV4 escapes them (`%2B`, `%2F`,
    /// `%3D`, `%20`; the old `serde_urlencoded` body had `+` for the space) and reaches Mucket
    /// signed and decoded intact: the page after it starts at the first role name above it, not at
    /// one above a marker with `+` read as a space.
    #[tokio::test]
    async fn iam_marker_with_escaped_characters_round_trips() {
        let t = Target::mucket();
        let prefix = random_role_name();
        let trust = format!(
            r#"{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{}:root"}},"Action":"sts:AssumeRole"}}"#,
            t.account_id
        );
        let (before, after) = (format!("{prefix}+."), format!("{prefix}+0"));
        for name in [&before, &after] {
            t.create_role(name, &trust, None).await;
        }
        let marker = format!("{prefix}+/b== x");
        let params = [
            ("Action", "ListRoles"),
            ("Version", "2010-05-08"),
            ("Marker", marker.as_str()),
            ("MaxItems", "1"),
        ];
        let request = || t.raw_iam().request(Method::POST, "/").form(&params);
        let sent = request().into_http();
        let resp = request().send().await;
        for name in [&before, &after] {
            t.destroy_role(name).await;
        }

        let body = std::str::from_utf8(sent.body()).unwrap();
        assert!(
            body.contains(&format!("&Marker={prefix}%2B%2Fb%3D%3D%20x&")),
            "{body}"
        );
        let text = std::str::from_utf8(&resp.body).unwrap();
        assert_eq!(resp.status, StatusCode::OK, "{text}");
        let doc = roxmltree::Document::parse(text).unwrap();
        let names: Vec<&str> = doc
            .descendants()
            .filter(|n| n.tag_name().name() == "RoleName")
            .filter_map(|n| n.text())
            .collect();
        assert_eq!(names, [after.as_str()], "{text}");
    }

    #[tokio::test]
    async fn destroying_a_bucket_uses_only_the_given_client() {
        let t = Target::mucket();
        let bucket = t.fresh_bucket().await;
        put(&t, &bucket, "k", b"data").await;
        t.client
            .create_multipart_upload()
            .bucket(&bucket)
            .key("open")
            .send()
            .await
            .expect("CreateMultipartUpload");
        let mut elsewhere = Target::mucket();
        elsewhere.client = s3_client(
            None,
            &elsewhere.endpoint,
            TEST_REGION,
            &Creds {
                access_key: "nobody".to_owned(),
                secret_key: "nothing".to_owned(),
                session_token: None,
            },
        );
        elsewhere.destroy_bucket_with(&t.client, &bucket).await;
        t.forget_bucket(&bucket);

        let head = t.client.head_bucket().bucket(&bucket).send().await;
        assert_eq!(
            head.map_err(|e| e.raw_response().map(|r| r.status().as_u16())),
            Err(Some(404)),
            "bucket {bucket} is still there"
        );
    }

    #[test]
    fn waits_stop_at_the_run_deadline() {
        let now = UNIX_EPOCH + Duration::from_secs(1_000);
        let interval = Duration::from_secs(2);
        assert_eq!(pause_before(interval, now, None), Some(interval));
        let far = now + Duration::from_secs(60);
        assert_eq!(pause_before(interval, now, Some(far)), Some(interval));
        let near = now + Duration::from_millis(500);
        assert_eq!(
            pause_before(interval, now, Some(near)),
            Some(Duration::from_millis(500))
        );
        assert_eq!(pause_before(interval, now, Some(now)), None);
        assert_eq!(pause_before(interval, far, Some(now)), None);
    }

    #[test]
    fn nothing_starts_past_the_run_deadline() {
        let now = UNIX_EPOCH + Duration::from_secs(1_000);
        check_run_deadline("starting a test", now, None);
        check_run_deadline("starting a test", now, Some(now + Duration::from_secs(1)));
        let past = std::panic::catch_unwind(|| {
            check_run_deadline("creating a resource", now, Some(now));
        })
        .expect_err("past the deadline");
        let message = past.downcast_ref::<String>().expect("a formatted message");
        assert!(message.starts_with("AWS run deadline reached"), "{message}");
    }

    #[test]
    fn a_creation_past_the_run_deadline_panics_after_tracking() {
        let t = Target::mucket();
        let now = SystemTime::now();
        let user = "mucket-u-000000000000";
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            t.track_at(Resource::User(user.to_owned()), now, Some(now));
        }));
        assert!(refused.is_err(), "past the deadline");
        assert_eq!(*t.tracked(), [Resource::User(user.to_owned())]);
        t.forget_user(user);
        t.track_at(Resource::User(user.to_owned()), now, None);
        t.forget_user(user);
    }

    #[test]
    fn cleanup_waits_at_most_until_the_box_ends() {
        let now = UNIX_EPOCH + Duration::from_secs(1_000);
        assert_eq!(cleanup_wait(now, None), CLEANUP_TIMEOUT);
        let far = now + Duration::from_secs(3_600);
        assert_eq!(cleanup_wait(now, Some(far)), CLEANUP_TIMEOUT);
        assert_eq!(
            cleanup_wait(now, Some(now)),
            BOX_MARGIN - KILL_SLACK,
            "at the deadline, until shortly before the box ends"
        );
        let long_past = now - Duration::from_secs(3_600);
        assert_eq!(cleanup_wait(now, Some(long_past)), Duration::ZERO);
    }

    #[test]
    fn run_deadline_is_unix_seconds() {
        assert_eq!(parse_deadline(None), None);
        assert_eq!(
            parse_deadline(Some("1800000000")),
            Some(UNIX_EPOCH + Duration::from_secs(1_800_000_000))
        );
        let bad = std::panic::catch_unwind(|| parse_deadline(Some("soon")));
        assert!(bad.is_err());
    }

    #[tokio::test]
    async fn a_wait_past_the_run_deadline_panics() {
        let started = Instant::now();
        let soon = SystemTime::now() + Duration::from_millis(200);
        pause_until(Duration::from_secs(30), Some(soon)).await;
        assert!(started.elapsed() < Duration::from_secs(10));
        let past = SystemTime::now() - Duration::from_secs(1);
        let unwound = tokio::spawn(pause_until(Duration::from_secs(30), Some(past))).await;
        let panic = unwound.expect_err("the wait panics").into_panic();
        let message = panic
            .downcast_ref::<String>()
            .expect("a formatted panic message");
        assert!(message.starts_with("AWS run deadline reached"), "{message}");
    }

    #[tokio::test]
    async fn a_panicking_test_still_deletes_what_it_created() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let body = tokio::spawn(async move {
            let t = Target::mucket();
            let bucket = t.fresh_bucket().await;
            put(&t, &bucket, "k", b"data").await;
            let user = t.fresh_user().await;
            tx.send((bucket, user.name))
                .expect("the test waits for the names");
            panic!("the test body fails before its cleanup");
        });
        let failed = body.await.expect_err("the body panics");
        assert!(failed.is_panic());
        let (bucket, user) = rx.await.expect("the body sent its names");

        let t = Target::mucket();
        let head = t.client.head_bucket().bucket(&bucket).send().await;
        let fetched = t.iam.get_user().user_name(&user).send().await;
        assert_eq!(
            head.map_err(|e| e.raw_response().map(|r| r.status().as_u16())),
            Err(Some(404)),
            "bucket {bucket} is left behind"
        );
        assert!(
            fetched.as_ref().is_err_and(is_no_such_entity),
            "user {user} is left behind: {fetched:?}"
        );
    }
}
