use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Debug, Display};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::{LazyLock, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_config::SdkConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::ProvideCredentials as _;
use aws_sdk_iam::error::ProvideErrorMetadata;
use aws_sdk_s3::config::{BehaviorVersion, Region};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::{ByteStream, DateTime, DateTimeFormat};
use aws_sdk_s3::types::{
    BucketLocationConstraint, BucketVersioningStatus, CompletedMultipartUpload, CompletedPart,
    CreateBucketConfiguration, VersioningConfiguration,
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
use rand::Rng as _;
use serde::Deserialize;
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
/// How often `Target::expire_session` asks AWS whether a session has expired.
const EXPIRY_POLL: Duration = Duration::from_secs(30);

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
        }
    }

    pub async fn aws() -> Target {
        let shared = aws_config::load_defaults(BehaviorVersion::latest()).await;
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
    /// over, so that a test can clean up before asserting.
    pub async fn settle<T, E, F: Future<Output = Result<T, E>>>(
        &self,
        mut attempt: impl FnMut() -> F,
    ) -> Result<T, E> {
        let deadline = Instant::now() + PROPAGATION_TIMEOUT;
        loop {
            match attempt().await {
                Err(_) if self.is_aws && Instant::now() < deadline => {
                    tokio::time::sleep(PROPAGATION_INTERVAL).await;
                }
                result => return result,
            }
        }
    }

    /// Creates an IAM user named `mucket-u-` + 12 hex characters and returns its name.
    pub async fn create_user(&self) -> String {
        let name = random_user_name();
        self.iam
            .create_user()
            .user_name(&name)
            .set_permissions_boundary(self.iam_boundary.clone())
            .send()
            .await
            .unwrap_or_else(|e| panic!("creating user {name}: {e:?}"));
        name
    }

    /// A new user (see `create_user`) with one access key.
    pub async fn fresh_user(&self) -> TestUser {
        let name = self.create_user().await;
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
        TestUser {
            creds: Creds {
                access_key: key.access_key_id().to_owned(),
                secret_key: key.secret_access_key().to_owned(),
                session_token: None,
            },
            name,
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
            Err(e) if is_no_such_entity(&e) => return,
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
    }

    /// Creates a role named `mucket-r-` + 12 hex characters whose trust policy has version
    /// 2012-10-17 and `Statement` the array of `trust_statements_json`; returns its name.
    pub async fn fresh_role(&self, trust_statements_json: &str) -> String {
        let name = random_role_name();
        let document =
            format!(r#"{{"Version":"2012-10-17","Statement":[{trust_statements_json}]}}"#);
        self.iam
            .create_role()
            .role_name(&name)
            .assume_role_policy_document(&document)
            .set_permissions_boundary(self.iam_boundary.clone())
            .send()
            .await
            .unwrap_or_else(|e| panic!("creating role {name}: {e:?}"));
        name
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
            Err(e) if is_no_such_entity(&e) => return,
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
                _ => tokio::time::sleep(EXPIRY_POLL).await,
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

    pub async fn fresh_bucket(&self) -> String {
        let name = random_bucket_name();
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

    pub async fn destroy_bucket(&self, name: &str) {
        let mut open = Vec::new();
        let (mut key_marker, mut id_marker): (Option<String>, Option<String>) = (None, None);
        loop {
            let page = self
                .client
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
            self.client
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
            let page = self
                .client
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
            for (key, version_id) in versions.chain(markers) {
                let key = key.expect("listed entry has a key");
                let version_id = version_id.expect("listed entry has a version id");
                self.client
                    .delete_object()
                    .bucket(name)
                    .key(key)
                    .version_id(version_id)
                    .send()
                    .await
                    .unwrap_or_else(|e| panic!("deleting {name}/{key} {version_id}: {e:?}"));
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
        self.client
            .delete_bucket()
            .bucket(name)
            .send()
            .await
            .unwrap_or_else(|e| panic!("deleting bucket {name}: {e:?}"));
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

    /// Lets anyone (`"Principal": "*"`) perform `actions` on the bucket and its objects:
    /// `allow_public_policies`, then PutBucketPolicy, through `eventually`.
    pub async fn public_read(&self, bucket: &str, actions: &[&str]) {
        self.allow_public_policies(bucket).await;
        let actions = serde_json::to_string(actions).expect("encoding actions");
        let policy = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":{actions},"Resource":["arn:aws:s3:::{bucket}","arn:aws:s3:::{bucket}/*"]}}]}}"#
        );
        self.eventually("PutBucketPolicy", || {
            self.client
                .put_bucket_policy()
                .bucket(bucket)
                .policy(policy.clone())
                .send()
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
                    RawClient::new(&format!("http://{addr}"), &self.region, "s3", &self.creds());
                raw.host = Some(host.to_owned());
                raw
            }
            None => RawClient::new(&format!("http://{host}"), &self.region, "s3", &self.creds()),
        };
        WebsiteClient { raw }
    }

    /// A browser-style form upload to `POST {endpoint}/{bucket}`, unsigned until `signed*`.
    pub fn post_form(&self, bucket: &str) -> PostFormBuilder {
        PostFormBuilder {
            http: no_redirects(),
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
        RawClient::new(&self.endpoint, &self.region, "s3", creds)
    }

    /// A raw client for the IAM endpoint: on Mucket the API endpoint, signed as `iam` for
    /// us-east-1.
    pub fn raw_iam(&self) -> RawClient {
        let endpoint = if self.is_aws {
            AWS_IAM_ENDPOINT
        } else {
            &self.endpoint
        };
        RawClient::new(endpoint, IAM_REGION, "iam", &self.creds())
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
        RawClient::new(&endpoint, &self.region, "sts", creds)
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
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

enum Signing {
    Target,
    Unsigned,
    With {
        access_key: String,
        secret_key: String,
    },
}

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
}

impl RawClient {
    fn new(endpoint: &str, region: &str, service: &str, creds: &Creds) -> RawClient {
        RawClient {
            http: no_redirects(),
            endpoint: endpoint.to_owned(),
            host: None,
            region: region.to_owned(),
            service: service.to_owned(),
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

    /// An `application/x-www-form-urlencoded` body of `pairs`, as IAM and STS clients send it.
    pub fn form(self, pairs: &[(&str, &str)]) -> Self {
        let body = serde_urlencoded::to_string(pairs).expect("encoding form");
        self.header(
            "content-type",
            "application/x-www-form-urlencoded; charset=utf-8",
        )
        .body(body)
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

    /// Signs with this payload hash instead of the body's (sent as `x-amz-content-sha256` when the
    /// signing name is `s3`).
    pub fn payload_hash(mut self, value: &str) -> Self {
        self.payload_hash = Some(value.to_owned());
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
        if let Some(credentials) = credentials {
            self.sign(&mut req, credentials);
        }
        req
    }

    pub async fn send(self) -> RawResponse {
        self.try_send().await.unwrap_or_else(|e| panic!("{e}"))
    }

    /// `send` that returns a transport failure instead of panicking.
    pub async fn try_send(self) -> Result<RawResponse, SendError> {
        let http = self.client.http.clone();
        let req = self.into_http();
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
            Ok(body) => Ok(RawResponse {
                status,
                headers,
                body,
            }),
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

fn no_redirects() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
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
