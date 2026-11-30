mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use aws_sdk_iam::primitives::DateTime;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::PublicAccessBlockConfiguration;
use common::Mucket;
use mucket_iam::credentials;
use mucket_store::{NewSession, SessionOwner, Store, StoreOptions};
use nix::sys::signal::Signal;
use serde_json::Value;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;

const ROOT_KEY: &str = "IAMRESTARTROOTKEY01";
const ROOT_SECRET: &str = "r00t-secret-0123456789abcdef";
const ACCOUNT: &str = "123456789012";
const REGION: &str = "us-east-1";
const IAM_REGION: &str = "us-east-1";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);
const BUCKET: &str = "iamb";
const CHURN_TASKS: usize = 6;
const CHURN_ACKED_BEFORE_KILL: usize = 150;
const CHURN_SESSIONS_BEFORE_KILL: usize = 20;

#[derive(Clone)]
struct Settings {
    data_dir: PathBuf,
    account_id: &'static str,
    access_key: &'static str,
    secret_key: &'static str,
    default_public_access_block: Option<&'static str>,
}

impl Settings {
    fn new(data_dir: PathBuf) -> Settings {
        Settings {
            data_dir,
            account_id: ACCOUNT,
            access_key: ROOT_KEY,
            secret_key: ROOT_SECRET,
            default_public_access_block: None,
        }
    }

    fn vars(&self) -> Vec<(&'static str, String)> {
        let mut vars = vec![
            ("MUCKET_DATA_DIR", self.data_dir.display().to_string()),
            ("MUCKET_REGION", REGION.to_owned()),
            ("MUCKET_ROOT_ACCESS_KEY", self.access_key.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", self.secret_key.to_owned()),
            ("MUCKET_ACCOUNT_ID", self.account_id.to_owned()),
        ];
        if let Some(value) = self.default_public_access_block {
            vars.push(("MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK", value.to_owned()));
        }
        vars
    }

    async fn start(&self, logs: &Path, name: &str) -> Mucket {
        let mut server = Mucket::spawn(logs, name, self.vars());
        server.wait_healthy().await;
        server
    }

    fn root(&self, server: &Mucket) -> Clients {
        clients(server.addr, self.access_key, self.secret_key, None)
    }

    fn user_arn(&self, name: &str) -> String {
        format!("arn:aws:iam::{}:user/{name}", self.account_id)
    }

    fn role_arn(&self, name: &str) -> String {
        format!("arn:aws:iam::{}:role/{name}", self.account_id)
    }
}

async fn stop(mut server: Mucket, signal: Signal) {
    server.signal(signal);
    let status = server.wait_exit(Duration::from_secs(10)).await;
    match signal {
        Signal::SIGKILL => assert_eq!(status.signal(), Some(Signal::SIGKILL as i32)),
        _ => assert_eq!(status.code(), Some(0), "{}", server.stderr()),
    }
}

async fn restart(
    settings: &Settings,
    old: Mucket,
    signal: Signal,
    logs: &Path,
    name: &str,
) -> Mucket {
    stop(old, signal).await;
    settings.start(logs, name).await
}

struct Clients {
    s3: aws_sdk_s3::Client,
    iam: aws_sdk_iam::Client,
    sts: aws_sdk_sts::Client,
}

fn clients(addr: SocketAddr, access_key: &str, secret_key: &str, token: Option<&str>) -> Clients {
    let creds = Credentials::new(
        access_key,
        secret_key,
        token.map(str::to_owned),
        None,
        "test",
    );
    let endpoint = format!("http://{addr}");
    let timeouts = TimeoutConfig::builder()
        .operation_timeout(OPERATION_TIMEOUT)
        .build();
    let s3 = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .timeout_config(timeouts.clone())
        .retry_config(RetryConfig::disabled())
        .endpoint_url(&endpoint)
        .region(Region::new(REGION))
        .credentials_provider(creds.clone())
        .force_path_style(true)
        .build();
    let iam = aws_sdk_iam::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .timeout_config(timeouts.clone())
        .retry_config(RetryConfig::disabled())
        .endpoint_url(&endpoint)
        .region(Region::new(IAM_REGION))
        .credentials_provider(creds.clone())
        .build();
    let sts = aws_sdk_sts::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .timeout_config(timeouts)
        .retry_config(RetryConfig::disabled())
        .endpoint_url(&endpoint)
        .region(Region::new(REGION))
        .credentials_provider(creds)
        .build();
    Clients {
        s3: aws_sdk_s3::Client::from_conf(s3),
        iam: aws_sdk_iam::Client::from_conf(iam),
        sts: aws_sdk_sts::Client::from_conf(sts),
    }
}

#[derive(Clone, Debug)]
struct Temp {
    access_key: String,
    secret_key: String,
    token: String,
}

impl Temp {
    fn clients(&self, addr: SocketAddr) -> Clients {
        clients(addr, &self.access_key, &self.secret_key, Some(&self.token))
    }
}

fn temp(credentials: Option<&aws_sdk_sts::types::Credentials>) -> Temp {
    let c = credentials.expect("STS answered without credentials");
    Temp {
        access_key: c.access_key_id().to_owned(),
        secret_key: c.secret_access_key().to_owned(),
        token: c.session_token().to_owned(),
    }
}

fn code<E: ProvideErrorMetadata + Debug>(e: &E) -> String {
    e.code()
        .map_or_else(|| format!("no code: {e:?}"), str::to_owned)
}

fn document(statements: &str) -> String {
    format!(r#"{{"Version":"2012-10-17","Statement":[{statements}]}}"#)
}

/// A user with one access key and, unless `statements` is empty, inline policy `p`.
async fn user_with_key(root: &Clients, name: &str, statements: &str) -> (String, String) {
    root.iam.create_user().user_name(name).send().await.unwrap();
    let out = root
        .iam
        .create_access_key()
        .user_name(name)
        .send()
        .await
        .unwrap();
    let key = out.access_key().unwrap();
    if !statements.is_empty() {
        put_user_policy(root, name, "p", statements).await;
    }
    (
        key.access_key_id().to_owned(),
        key.secret_access_key().to_owned(),
    )
}

async fn put_user_policy(root: &Clients, user: &str, policy: &str, statements: &str) {
    root.iam
        .put_user_policy()
        .user_name(user)
        .policy_name(policy)
        .policy_document(document(statements))
        .send()
        .await
        .unwrap();
}

/// Role `name` trusting `trusted` (a principal ARN) with inline policy `p` of `statements`.
async fn role(root: &Clients, name: &str, trusted: &str, statements: &str) {
    let trust = format!(
        r#"{{"Effect":"Allow","Principal":{{"AWS":"{trusted}"}},"Action":"sts:AssumeRole"}}"#
    );
    root.iam
        .create_role()
        .role_name(name)
        .assume_role_policy_document(document(&trust))
        .send()
        .await
        .unwrap();
    root.iam
        .put_role_policy()
        .role_name(name)
        .policy_name("p")
        .policy_document(document(statements))
        .send()
        .await
        .unwrap();
}

fn allow(action: &str, resource: &str) -> String {
    format!(r#"{{"Effect":"Allow","Action":"{action}","Resource":"arn:aws:s3:::{resource}"}}"#)
}

async fn assume(as_user: &Clients, role_arn: &str, session: &str, policy: Option<&str>) -> Temp {
    let out = as_user
        .sts
        .assume_role()
        .role_arn(role_arn)
        .role_session_name(session)
        .set_policy(policy.map(str::to_owned))
        .send()
        .await
        .unwrap_or_else(|e| panic!("AssumeRole {role_arn} {session}: {e:?}"));
    temp(out.credentials())
}

async fn put(s3: &aws_sdk_s3::Client, bucket: &str, key: &str) -> Result<(), String> {
    s3.put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from_static(b"body"))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| code(&e))
}

async fn create_bucket(root: &Clients, bucket: &str, keys: &[&str]) {
    root.s3.create_bucket().bucket(bucket).send().await.unwrap();
    for key in keys {
        put(&root.s3, bucket, key).await.unwrap();
    }
}

async fn code_of_get(s3: &aws_sdk_s3::Client, bucket: &str, key: &str) -> String {
    match s3.get_object().bucket(bucket).key(key).send().await {
        Ok(_) => "200".to_owned(),
        Err(e) => code(&e),
    }
}

/// The status and, for an error, the `<Code>` of an unsigned (or presigned) GET of
/// `path_and_query`.
async fn raw_get(addr: SocketAddr, path_and_query: &str) -> (u16, Option<String>) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request =
        format!("GET {path_and_query} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let response = common::read_response(&mut stream, Duration::from_secs(10)).await;
    let status = response
        .status_line
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("bad status line {:?}", response.status_line));
    let body = String::from_utf8_lossy(&response.body);
    let code = body
        .split_once("<Code>")
        .and_then(|(_, rest)| rest.split_once("</Code>"))
        .map(|(code, _)| code.to_owned());
    (status, code)
}

async fn caller_arn(c: &Clients) -> Result<String, String> {
    c.sts
        .get_caller_identity()
        .send()
        .await
        .map(|out| out.arn().unwrap().to_owned())
        .map_err(|e| code(&e))
}

fn decoded(document: &str) -> String {
    percent_encoding::percent_decode_str(document)
        .decode_utf8()
        .unwrap()
        .into_owned()
}

fn json(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|e| panic!("{e}: {text}"))
}

#[derive(Debug, PartialEq)]
struct UserState {
    name: String,
    id: String,
    arn: String,
    created: DateTime,
    keys: Vec<(String, String, Option<DateTime>)>,
    policies: Vec<(String, Value)>,
}

#[derive(Debug, PartialEq)]
struct RoleState {
    name: String,
    id: String,
    arn: String,
    created: DateTime,
    max_session: Option<i32>,
    trust: Value,
    policies: Vec<(String, Value)>,
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    users: Vec<UserState>,
    roles: Vec<RoleState>,
    bucket_policy: Option<Value>,
    public_access_block: Option<[Option<bool>; 4]>,
}

async fn user_policies(root: &Clients, user: &str) -> Vec<(String, Value)> {
    let names = root
        .iam
        .list_user_policies()
        .user_name(user)
        .send()
        .await
        .unwrap();
    let mut out = Vec::new();
    for name in names.policy_names() {
        let doc = root
            .iam
            .get_user_policy()
            .user_name(user)
            .policy_name(name)
            .send()
            .await
            .unwrap();
        out.push((name.clone(), json(&decoded(doc.policy_document()))));
    }
    out
}

async fn bucket_policy(root: &Clients, bucket: &str) -> Option<Value> {
    match root.s3.get_bucket_policy().bucket(bucket).send().await {
        Ok(out) => Some(json(out.policy().unwrap())),
        Err(e) if code(&e) == "NoSuchBucketPolicy" => None,
        Err(e) => panic!("GetBucketPolicy {bucket}: {e:?}"),
    }
}

async fn public_access_block(root: &Clients, bucket: &str) -> Option<[Option<bool>; 4]> {
    match root
        .s3
        .get_public_access_block()
        .bucket(bucket)
        .send()
        .await
    {
        Ok(out) => {
            let c = out.public_access_block_configuration().unwrap();
            Some([
                c.block_public_acls(),
                c.ignore_public_acls(),
                c.block_public_policy(),
                c.restrict_public_buckets(),
            ])
        }
        Err(e) if code(&e) == "NoSuchPublicAccessBlockConfiguration" => None,
        Err(e) => panic!("GetPublicAccessBlock {bucket}: {e:?}"),
    }
}

async fn snapshot(root: &Clients, bucket: &str) -> Snapshot {
    let mut users = Vec::new();
    for u in root.iam.list_users().send().await.unwrap().users() {
        let keys = root
            .iam
            .list_access_keys()
            .user_name(u.user_name())
            .send()
            .await
            .unwrap()
            .access_key_metadata()
            .iter()
            .map(|k| {
                (
                    k.access_key_id().unwrap().to_owned(),
                    k.status().unwrap().as_str().to_owned(),
                    k.create_date().copied(),
                )
            })
            .collect();
        users.push(UserState {
            name: u.user_name().to_owned(),
            id: u.user_id().to_owned(),
            arn: u.arn().to_owned(),
            created: *u.create_date(),
            keys,
            policies: user_policies(root, u.user_name()).await,
        });
    }
    let mut roles = Vec::new();
    for r in root.iam.list_roles().send().await.unwrap().roles() {
        let got = root
            .iam
            .get_role()
            .role_name(r.role_name())
            .send()
            .await
            .unwrap();
        let got = got.role().unwrap();
        let names = root
            .iam
            .list_role_policies()
            .role_name(r.role_name())
            .send()
            .await
            .unwrap();
        let mut policies = Vec::new();
        for name in names.policy_names() {
            let doc = root
                .iam
                .get_role_policy()
                .role_name(r.role_name())
                .policy_name(name)
                .send()
                .await
                .unwrap();
            policies.push((name.clone(), json(&decoded(doc.policy_document()))));
        }
        roles.push(RoleState {
            name: got.role_name().to_owned(),
            id: got.role_id().to_owned(),
            arn: got.arn().to_owned(),
            created: *got.create_date(),
            max_session: got.max_session_duration(),
            trust: json(&decoded(got.assume_role_policy_document().unwrap())),
            policies,
        });
    }
    Snapshot {
        users,
        roles,
        bucket_policy: bucket_policy(root, bucket).await,
        public_access_block: public_access_block(root, bucket).await,
    }
}

fn public_read(bucket: &str, prefix: &str) -> String {
    document(&format!(
        r#"{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/{prefix}*"}}"#
    ))
}

async fn put_bucket_policy(root: &Clients, bucket: &str, policy: &str) -> Result<(), String> {
    root.s3
        .put_bucket_policy()
        .bucket(bucket)
        .policy(policy)
        .send()
        .await
        .map(|_| ())
        .map_err(|e| code(&e))
}

fn pab(flags: [bool; 4]) -> PublicAccessBlockConfiguration {
    PublicAccessBlockConfiguration::builder()
        .block_public_acls(flags[0])
        .ignore_public_acls(flags[1])
        .block_public_policy(flags[2])
        .restrict_public_buckets(flags[3])
        .build()
}

async fn put_public_access_block(root: &Clients, bucket: &str, flags: [bool; 4]) {
    root.s3
        .put_public_access_block()
        .bucket(bucket)
        .public_access_block_configuration(pab(flags))
        .send()
        .await
        .unwrap();
}

async fn identities_survive_restart(signal: Signal) {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let first = settings.start(tmp.path(), "first").await;
    let root = settings.root(&first);
    create_bucket(&root, BUCKET, &["pub/a", "priv/a"]).await;
    root.s3
        .delete_public_access_block()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    put_bucket_policy(&root, BUCKET, &public_read(BUCKET, "pub/"))
        .await
        .unwrap();
    put_public_access_block(&root, BUCKET, [true, true, true, false]).await;
    let (alice_key, alice_secret) =
        user_with_key(&root, "alice", &allow("s3:GetObject", "iamb/priv/*")).await;
    let (bob_key, bob_secret) = user_with_key(&root, "bob", "").await;
    role(
        &root,
        "r",
        &settings.user_arn("alice"),
        &allow("s3:PutObject", "iamb/up/*"),
    )
    .await;
    let alice = clients(first.addr, &alice_key, &alice_secret, None);
    let s = assume(
        &alice,
        &settings.role_arn("r"),
        "s1",
        Some(&document(&allow("s3:PutObject", "iamb/up/x"))),
    )
    .await;
    let g = temp(
        alice
            .sts
            .get_session_token()
            .duration_seconds(900)
            .send()
            .await
            .unwrap()
            .credentials(),
    );
    let before = snapshot(&root, BUCKET).await;
    assert_eq!(before.users.len(), 2);
    assert_eq!(
        before.public_access_block,
        Some([Some(true), Some(true), Some(true), Some(false)])
    );

    let second = restart(&settings, first, signal, tmp.path(), "second").await;
    let addr = second.addr;
    let root = settings.root(&second);
    assert_eq!(snapshot(&root, BUCKET).await, before);

    let alice = clients(addr, &alice_key, &alice_secret, None);
    assert_eq!(code_of_get(&alice.s3, BUCKET, "priv/a").await, "200");
    assert_eq!(
        put(&alice.s3, BUCKET, "priv/b").await,
        Err("AccessDenied".to_owned())
    );
    let bob = clients(addr, &bob_key, &bob_secret, None);
    assert_eq!(code_of_get(&bob.s3, BUCKET, "priv/a").await, "AccessDenied");

    let s_clients = s.clients(addr);
    assert_eq!(put(&s_clients.s3, BUCKET, "up/x").await, Ok(()));
    assert_eq!(
        put(&s_clients.s3, BUCKET, "up/y").await,
        Err("AccessDenied".to_owned())
    );
    let arn = caller_arn(&s_clients).await.unwrap();
    assert!(arn.ends_with(":assumed-role/r/s1"), "{arn}");
    let g_clients = g.clients(addr);
    assert_eq!(code_of_get(&g_clients.s3, BUCKET, "priv/a").await, "200");
    assert_eq!(
        put(&g_clients.s3, BUCKET, "priv/b").await,
        Err("AccessDenied".to_owned())
    );
    assert_eq!(
        caller_arn(&g_clients).await.unwrap(),
        settings.user_arn("alice")
    );

    let s_without_token = clients(addr, &s.access_key, &s.secret_key, None);
    assert_eq!(
        put(&s_without_token.s3, BUCKET, "up/x").await,
        Err("InvalidAccessKeyId".to_owned())
    );
    let g_without_token = clients(addr, &g.access_key, &g.secret_key, None);
    assert_eq!(
        code_of_get(&g_without_token.s3, BUCKET, "priv/a").await,
        "InvalidAccessKeyId"
    );
    let s_wrong_token = clients(addr, &s.access_key, &s.secret_key, Some(&g.token));
    assert_eq!(
        put(&s_wrong_token.s3, BUCKET, "up/x").await,
        Err("InvalidAccessKeyId".to_owned())
    );

    assert_eq!(raw_get(addr, "/iamb/pub/a").await, (200, None));
    assert_eq!(
        raw_get(addr, "/iamb/priv/a").await,
        (403, Some("AccessDenied".to_owned()))
    );
    assert_eq!(
        put_bucket_policy(&root, BUCKET, &public_read(BUCKET, "priv/")).await,
        Err("AccessDenied".to_owned()),
        "BlockPublicPolicy no longer enforced"
    );
    let err = root
        .iam
        .delete_user()
        .user_name("alice")
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&err), "DeleteConflict");
    assert_eq!(snapshot(&root, BUCKET).await, before);
}

#[tokio::test]
async fn identities_survive_sigkill() {
    identities_survive_restart(Signal::SIGKILL).await;
}

#[tokio::test]
async fn identities_survive_sigterm() {
    identities_survive_restart(Signal::SIGTERM).await;
}

/// Writes a session straight into the stopped server's store: the only way a process-level test
/// gets a session whose expiry has passed (the API's minimum duration is 900 s and the binary has
/// no test hooks).
async fn store_session(store: &Store, owner: SessionOwner, expires: SystemTime) -> Temp {
    let access_key = credentials::temp_access_key_id().unwrap();
    let secret_key = credentials::secret_key().unwrap();
    let token = credentials::session_token().unwrap();
    store
        .create_session(NewSession {
            access_key_id: access_key.clone(),
            secret_key: secret_key.clone(),
            token_sha256: token.sha256,
            expires,
            owner,
            session_policy: None,
        })
        .await
        .unwrap();
    Temp {
        access_key,
        secret_key,
        token: token.token,
    }
}

#[tokio::test]
async fn expired_session_answers_expired_token_after_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let first = settings.start(tmp.path(), "first").await;
    let root = settings.root(&first);
    create_bucket(&root, BUCKET, &["k"]).await;
    let (key, secret) = user_with_key(&root, "alice", &allow("s3:GetObject", "iamb/*")).await;
    role(
        &root,
        "r",
        &settings.user_arn("alice"),
        &allow("s3:GetObject", "iamb/*"),
    )
    .await;
    let alice = clients(first.addr, &key, &secret, None);
    let s2 = assume(&alice, &settings.role_arn("r"), "s2", None).await;
    stop(first, Signal::SIGKILL).await;

    let store = Store::open(&settings.data_dir, StoreOptions::default()).unwrap();
    let role_owner = |session: &str| SessionOwner::Role {
        name: "r".to_owned(),
        session_name: session.to_owned(),
    };
    let now = SystemTime::now();
    let s1 = store_session(&store, role_owner("s1"), now - Duration::from_secs(1)).await;
    let old = store_session(
        &store,
        SessionOwner::User {
            name: "alice".to_owned(),
        },
        now - Duration::from_secs(8 * 24 * 3600),
    )
    .await;
    drop(store);

    let mut second = settings.start(tmp.path(), "second").await;
    let addr = second.addr;
    let presigned = s1
        .clients(addr)
        .s3
        .get_object()
        .bucket(BUCKET)
        .key("k")
        .presigned(PresigningConfig::expires_in(Duration::from_secs(3600)).unwrap())
        .await
        .unwrap();
    let uri: http::Uri = presigned.uri().parse().unwrap();
    second
        .wait_for_log("expired sessions purge finished", Duration::from_secs(10))
        .await;
    assert_eq!(
        code_of_get(&s1.clients(addr).s3, BUCKET, "k").await,
        "ExpiredToken"
    );
    assert_eq!(code_of_get(&s2.clients(addr).s3, BUCKET, "k").await, "200");
    assert_eq!(
        raw_get(addr, uri.path_and_query().unwrap().as_str()).await,
        (400, Some("ExpiredToken".to_owned()))
    );
    assert_eq!(
        code_of_get(&old.clients(addr).s3, BUCKET, "k").await,
        "InvalidAccessKeyId",
        "a session expired for longer than the retention survived the startup purge"
    );
}

#[tokio::test]
async fn deletes_survive_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let first = settings.start(tmp.path(), "first").await;
    let root = settings.root(&first);
    create_bucket(&root, BUCKET, &["k"]).await;
    let (key, secret) = user_with_key(&root, "alice", &allow("s3:GetObject", "iamb/*")).await;
    role(
        &root,
        "r",
        &settings.user_arn("alice"),
        &allow("s3:GetObject", "iamb/*"),
    )
    .await;
    let policy = document(&format!(
        r#"{{"Effect":"Allow","Principal":{{"AWS":"{}"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::iamb/*"}}"#,
        settings.user_arn("alice")
    ));
    put_bucket_policy(&root, BUCKET, &policy).await.unwrap();
    let alice = clients(first.addr, &key, &secret, None);
    let session = assume(&alice, &settings.role_arn("r"), "s0", None).await;

    root.iam
        .delete_access_key()
        .user_name("alice")
        .access_key_id(&key)
        .send()
        .await
        .unwrap();
    root.iam
        .delete_user_policy()
        .user_name("alice")
        .policy_name("p")
        .send()
        .await
        .unwrap();
    root.s3
        .delete_bucket_policy()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    root.iam
        .delete_role_policy()
        .role_name("r")
        .policy_name("p")
        .send()
        .await
        .unwrap();
    root.iam.delete_role().role_name("r").send().await.unwrap();

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let root = settings.root(&second);
    let alice = clients(second.addr, &key, &secret, None);
    assert_eq!(
        code_of_get(&alice.s3, BUCKET, "k").await,
        "InvalidAccessKeyId"
    );
    let err = root
        .iam
        .get_user_policy()
        .user_name("alice")
        .policy_name("p")
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&err), "NoSuchEntity");
    let err = root.iam.get_role().role_name("r").send().await.unwrap_err();
    assert_eq!(code(&err), "NoSuchEntity");
    assert_eq!(bucket_policy(&root, BUCKET).await, None);
    assert_eq!(
        code_of_get(&session.clients(second.addr).s3, BUCKET, "k").await,
        "InvalidAccessKeyId"
    );
    root.iam
        .delete_user()
        .user_name("alice")
        .send()
        .await
        .unwrap();
}

/// Each IAM, STS, bucket-policy and public-access-block mutation is followed by SIGKILL as soon
/// as its 200 arrives; the restarted server shows its effect.
#[tokio::test]
async fn acknowledged_mutation_survives_immediate_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let logs = tmp.path();
    let mut server = settings.start(logs, "s0").await;
    let mut generation = 0;
    macro_rules! kill_and_restart {
        () => {{
            generation += 1;
            server = restart(
                &settings,
                server,
                Signal::SIGKILL,
                logs,
                &format!("s{generation}"),
            )
            .await;
            settings.root(&server)
        }};
    }
    let root = settings.root(&server);
    create_bucket(&root, BUCKET, &["k"]).await;

    root.iam
        .create_user()
        .user_name("alice")
        .send()
        .await
        .unwrap();
    let root = kill_and_restart!();
    root.iam.get_user().user_name("alice").send().await.unwrap();

    let out = root
        .iam
        .create_access_key()
        .user_name("alice")
        .send()
        .await
        .unwrap();
    let key = out.access_key().unwrap();
    let (key, secret) = (
        key.access_key_id().to_owned(),
        key.secret_access_key().to_owned(),
    );
    let root = kill_and_restart!();
    let alice = clients(server.addr, &key, &secret, None);
    assert!(caller_arn(&alice).await.unwrap().ends_with(":user/alice"));
    assert_eq!(code_of_get(&alice.s3, BUCKET, "k").await, "AccessDenied");

    put_user_policy(&root, "alice", "p", &allow("s3:GetObject", "iamb/*")).await;
    let root = kill_and_restart!();
    let alice = clients(server.addr, &key, &secret, None);
    assert_eq!(code_of_get(&alice.s3, BUCKET, "k").await, "200");

    role(
        &root,
        "r",
        &settings.user_arn("alice"),
        &allow("s3:GetObject", "iamb/*"),
    )
    .await;
    let session = assume(&alice, &settings.role_arn("r"), "s0", None).await;
    let root = kill_and_restart!();
    assert_eq!(
        code_of_get(&session.clients(server.addr).s3, BUCKET, "k").await,
        "200"
    );

    let (bob_key, bob_secret) = user_with_key(&root, "bob", "").await;
    let grant_bob = document(&format!(
        r#"{{"Effect":"Allow","Principal":{{"AWS":"{}"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::iamb/*"}}"#,
        settings.user_arn("bob")
    ));
    put_bucket_policy(&root, BUCKET, &grant_bob).await.unwrap();
    let root = kill_and_restart!();
    let bob = clients(server.addr, &bob_key, &bob_secret, None);
    assert_eq!(code_of_get(&bob.s3, BUCKET, "k").await, "200");
    assert!(bucket_policy(&root, BUCKET).await.is_some());

    root.s3
        .delete_public_access_block()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    let root = kill_and_restart!();
    assert_eq!(public_access_block(&root, BUCKET).await, None);

    put_public_access_block(&root, BUCKET, [false, false, true, false]).await;
    let root = kill_and_restart!();
    assert_eq!(
        public_access_block(&root, BUCKET).await,
        Some([Some(false), Some(false), Some(true), Some(false)])
    );
    assert_eq!(
        put_bucket_policy(&root, BUCKET, &public_read(BUCKET, "")).await,
        Err("AccessDenied".to_owned())
    );

    root.s3
        .delete_bucket_policy()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    let root = kill_and_restart!();
    let bob = clients(server.addr, &bob_key, &bob_secret, None);
    assert_eq!(code_of_get(&bob.s3, BUCKET, "k").await, "AccessDenied");
    assert_eq!(bucket_policy(&root, BUCKET).await, None);

    root.iam
        .delete_user_policy()
        .user_name("alice")
        .policy_name("p")
        .send()
        .await
        .unwrap();
    let root = kill_and_restart!();
    let alice = clients(server.addr, &key, &secret, None);
    assert_eq!(code_of_get(&alice.s3, BUCKET, "k").await, "AccessDenied");

    root.iam
        .delete_access_key()
        .user_name("alice")
        .access_key_id(&key)
        .send()
        .await
        .unwrap();
    let root = kill_and_restart!();
    let alice = clients(server.addr, &key, &secret, None);
    assert_eq!(
        code_of_get(&alice.s3, BUCKET, "k").await,
        "InvalidAccessKeyId"
    );
    assert!(
        root.iam
            .list_access_keys()
            .user_name("alice")
            .send()
            .await
            .unwrap()
            .access_key_metadata()
            .is_empty()
    );
}

#[tokio::test]
async fn account_id_change_rerenders_arns() {
    const OLD: &str = "111122223333";
    const NEW: &str = "444455556666";
    let tmp = tempfile::tempdir().unwrap();
    let mut settings = Settings::new(tmp.path().join("data"));
    settings.account_id = OLD;
    let first = settings.start(tmp.path(), "first").await;
    let root = settings.root(&first);
    create_bucket(&root, BUCKET, &["k", "home/alice/x"]).await;
    let identity_policy = format!(
        r#"{{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::iamb/home/${{aws:username}}/*","Condition":{{"StringEquals":{{"aws:PrincipalArn":"arn:aws:iam::{OLD}:user/alice"}}}}}}"#
    );
    let (key, secret) = user_with_key(&root, "alice", &identity_policy).await;
    role(
        &root,
        "r",
        &settings.user_arn("alice"),
        &allow("s3:GetObject", "iamb/*"),
    )
    .await;
    let policy = document(&format!(
        r#"{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{OLD}:user/alice"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::iamb/k","Condition":{{"StringLike":{{"aws:PrincipalArn":"arn:aws:iam::{OLD}:user/ali*"}}}}}}"#
    ));
    put_bucket_policy(&root, BUCKET, &policy).await.unwrap();
    let alice = clients(first.addr, &key, &secret, None);
    assert_eq!(code_of_get(&alice.s3, BUCKET, "k").await, "200");
    assert_eq!(code_of_get(&alice.s3, BUCKET, "home/alice/x").await, "200");
    let session = assume(&alice, &settings.role_arn("r"), "s1", None).await;
    let owner_before = root
        .s3
        .list_buckets()
        .send()
        .await
        .unwrap()
        .owner()
        .unwrap()
        .id()
        .unwrap()
        .to_owned();
    assert_eq!(owner_before, mucket_iam::owner_id(OLD));

    let old_settings = settings.clone();
    settings.account_id = NEW;
    stop(first, Signal::SIGTERM).await;
    let second = settings.start(tmp.path(), "second").await;
    let addr = second.addr;
    let root = settings.root(&second);
    let alice = clients(addr, &key, &secret, None);

    let user = root.iam.get_user().user_name("alice").send().await.unwrap();
    assert_eq!(
        user.user().unwrap().arn(),
        format!("arn:aws:iam::{NEW}:user/alice")
    );
    let identity = alice.sts.get_caller_identity().send().await.unwrap();
    assert_eq!(identity.account(), Some(NEW));
    assert_eq!(
        identity.arn(),
        Some(format!("arn:aws:iam::{NEW}:user/alice").as_str())
    );
    let got = root.iam.get_role().role_name("r").send().await.unwrap();
    let got = got.role().unwrap();
    assert_eq!(got.arn(), format!("arn:aws:iam::{NEW}:role/r"));
    let trust = decoded(got.assume_role_policy_document().unwrap());
    assert!(
        trust.contains(&format!("arn:aws:iam::{NEW}:user/alice")) && !trust.contains(OLD),
        "{trust}"
    );
    let user_policy = user_policies(&root, "alice").await[0].1.to_string();
    assert!(
        user_policy.contains(&format!("arn:aws:iam::{NEW}:user/alice"))
            && !user_policy.contains(OLD),
        "{user_policy}"
    );
    let stored = root
        .s3
        .get_bucket_policy()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    let stored = stored.policy().unwrap();
    assert!(
        stored.contains(&format!("arn:aws:iam::{NEW}:user/alice\""))
            && stored.contains(&format!("arn:aws:iam::{NEW}:user/ali*"))
            && !stored.contains(OLD),
        "{stored}"
    );

    assert_eq!(code_of_get(&alice.s3, BUCKET, "k").await, "200");
    assert_eq!(code_of_get(&alice.s3, BUCKET, "home/alice/x").await, "200");
    assume(&alice, &settings.role_arn("r"), "s2", None).await;
    let err = alice
        .sts
        .assume_role()
        .role_arn(old_settings.role_arn("r"))
        .role_session_name("s3")
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&err), "AccessDenied");
    let arn = caller_arn(&session.clients(addr)).await.unwrap();
    assert!(
        arn.starts_with(&format!("arn:aws:sts::{NEW}:assumed-role/r/s1")),
        "{arn}"
    );

    let err = root
        .s3
        .get_object()
        .bucket(BUCKET)
        .key("k")
        .expected_bucket_owner(OLD)
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&err), "AccessDenied");
    root.s3
        .get_object()
        .bucket(BUCKET)
        .key("k")
        .expected_bucket_owner(NEW)
        .send()
        .await
        .unwrap();
    let owner_after = root
        .s3
        .list_buckets()
        .send()
        .await
        .unwrap()
        .owner()
        .unwrap()
        .id()
        .unwrap()
        .to_owned();
    assert_ne!(owner_after, owner_before);
    assert_eq!(owner_after, mucket_iam::owner_id(NEW));
    let listed = root
        .s3
        .list_objects_v2()
        .bucket(BUCKET)
        .fetch_owner(true)
        .send()
        .await
        .unwrap();
    let keys: Vec<&str> = listed.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["home/alice/x", "k"]);
    for object in listed.contents() {
        assert_eq!(
            object.owner().and_then(|o| o.id()),
            Some(owner_after.as_str())
        );
    }
}

fn files_containing(dir: &Path, needles: &[&str]) -> Vec<(PathBuf, String)> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            found.extend(files_containing(&path, needles));
            continue;
        }
        let bytes = fs::read(&path).unwrap();
        for needle in needles {
            if bytes.windows(needle.len()).any(|w| w == needle.as_bytes()) {
                found.push((path.clone(), (*needle).to_owned()));
            }
        }
    }
    found
}

#[tokio::test]
async fn root_credentials_are_not_stored() {
    let tmp = tempfile::tempdir().unwrap();
    let mut settings = Settings::new(tmp.path().join("data"));
    let first = settings.start(tmp.path(), "first").await;
    let root = settings.root(&first);
    create_bucket(&root, BUCKET, &["k"]).await;
    let (key, secret) = user_with_key(&root, "alice", &allow("s3:GetObject", "iamb/*")).await;
    role(
        &root,
        "r",
        &settings.user_arn("alice"),
        &allow("s3:GetObject", "iamb/*"),
    )
    .await;
    let alice = clients(first.addr, &key, &secret, None);
    let session = assume(&alice, &settings.role_arn("r"), "s0", None).await;
    let policy = document(&format!(
        r#"{{"Effect":"Allow","Principal":{{"AWS":"{}"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::iamb/*"}}"#,
        settings.user_arn("alice")
    ));
    put_bucket_policy(&root, BUCKET, &policy).await.unwrap();
    stop(first, Signal::SIGTERM).await;

    assert_eq!(
        files_containing(&settings.data_dir, &[ROOT_KEY, ROOT_SECRET]),
        []
    );

    settings.access_key = "IAMRESTARTOTHERROOT";
    settings.secret_key = "other-r00t-secret-fedcba9876543210";
    let second = settings.start(tmp.path(), "second").await;
    let addr = second.addr;
    let old_root = clients(addr, ROOT_KEY, ROOT_SECRET, None);
    let err = old_root.s3.list_buckets().send().await.unwrap_err();
    assert_eq!(code(&err), "InvalidAccessKeyId");
    let alice = clients(addr, &key, &secret, None);
    assert_eq!(code_of_get(&alice.s3, BUCKET, "k").await, "200");
    assert_eq!(
        code_of_get(&session.clients(addr).s3, BUCKET, "k").await,
        "200"
    );
    let root = settings.root(&second);
    let users = root.iam.list_users().send().await.unwrap();
    let names: Vec<&str> = users.users().iter().map(|u| u.user_name()).collect();
    assert_eq!(names, ["alice"]);

    stop(second, Signal::SIGKILL).await;
    assert_eq!(
        files_containing(
            &settings.data_dir,
            &[
                ROOT_KEY,
                ROOT_SECRET,
                settings.access_key,
                settings.secret_key
            ]
        ),
        []
    );
}

#[tokio::test]
async fn default_public_access_block_applies_only_at_creation() {
    let tmp = tempfile::tempdir().unwrap();
    let mut settings = Settings::new(tmp.path().join("data"));
    settings.default_public_access_block = Some("off");
    let first = settings.start(tmp.path(), "first").await;
    let root = settings.root(&first);
    create_bucket(&root, "open-bucket", &[]).await;
    assert_eq!(public_access_block(&root, "open-bucket").await, None);

    settings.default_public_access_block = Some("on");
    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let root = settings.root(&second);
    assert_eq!(public_access_block(&root, "open-bucket").await, None);
    create_bucket(&root, "closed-bucket", &[]).await;
    assert_eq!(
        public_access_block(&root, "closed-bucket").await,
        Some([Some(true); 4])
    );
    put_bucket_policy(&root, "open-bucket", &public_read("open-bucket", ""))
        .await
        .unwrap();
}

/// One churn task's user as the server should show it; `None` when the user does not exist.
#[derive(Clone, Debug, Default, PartialEq)]
struct UserModel {
    /// Access key id → secret.
    keys: BTreeMap<String, String>,
    /// Policy name → the `Resource` of its single statement.
    policies: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
enum IamCall {
    CreateUser,
    DeleteUser,
    CreateAccessKey,
    DeleteAccessKey(String),
    PutUserPolicy(String, String),
    DeleteUserPolicy(String),
}

/// The serial history of one churn task: the state after its last acknowledged call, and the
/// call that was sent but not answered when the server died.
#[derive(Default)]
struct TaskLog {
    acked: Option<UserModel>,
    in_flight: Option<IamCall>,
    /// Acknowledged DeleteAccessKey calls: (key id, secret).
    deleted_keys: Vec<(String, String)>,
}

fn pick<T: Clone>(items: &[T]) -> T {
    items[rand::random_range(0..items.len())].clone()
}

fn next_call(state: &Option<UserModel>) -> IamCall {
    let Some(user) = state else {
        return IamCall::CreateUser;
    };
    let mut calls = vec![IamCall::PutUserPolicy(
        pick(&["p0", "p1"]).to_owned(),
        format!("iamb/r{}/*", rand::random_range(0..1000)),
    )];
    if user.keys.len() < 2 {
        calls.push(IamCall::CreateAccessKey);
    }
    if !user.keys.is_empty() {
        let keys: Vec<&String> = user.keys.keys().collect();
        calls.push(IamCall::DeleteAccessKey(pick(&keys).clone()));
    }
    if !user.policies.is_empty() {
        let names: Vec<&String> = user.policies.keys().collect();
        calls.push(IamCall::DeleteUserPolicy(pick(&names).clone()));
    }
    if user.keys.is_empty() && user.policies.is_empty() {
        calls.push(IamCall::DeleteUser);
    }
    pick(&calls)
}

/// The state after `call` succeeded on `state`; `new_key` is CreateAccessKey's (id, secret).
fn apply(
    state: &Option<UserModel>,
    call: &IamCall,
    new_key: Option<(String, String)>,
) -> Option<UserModel> {
    if matches!(call, IamCall::CreateUser) {
        return Some(UserModel::default());
    }
    if matches!(call, IamCall::DeleteUser) {
        return None;
    }
    let mut user = state.clone().expect("call on a user that does not exist");
    match call {
        IamCall::CreateAccessKey => {
            let (id, secret) = new_key.expect("CreateAccessKey without a key");
            user.keys.insert(id, secret);
        }
        IamCall::DeleteAccessKey(id) => {
            user.keys.remove(id);
        }
        IamCall::PutUserPolicy(name, resource) => {
            user.policies.insert(name.clone(), resource.clone());
        }
        IamCall::DeleteUserPolicy(name) => {
            user.policies.remove(name);
        }
        IamCall::CreateUser | IamCall::DeleteUser => unreachable!(),
    }
    Some(user)
}

/// Sends `call`; `Ok` carries CreateAccessKey's (id, secret).
async fn send_call(
    root: &Clients,
    user: &str,
    call: &IamCall,
) -> Result<Option<(String, String)>, String> {
    let iam = &root.iam;
    let failed = |e: &dyn Debug| format!("{call:?} on {user}: {e:?}");
    match call {
        IamCall::CreateUser => iam
            .create_user()
            .user_name(user)
            .send()
            .await
            .map(|_| None)
            .map_err(|e| failed(&e)),
        IamCall::DeleteUser => iam
            .delete_user()
            .user_name(user)
            .send()
            .await
            .map(|_| None)
            .map_err(|e| failed(&e)),
        IamCall::CreateAccessKey => iam
            .create_access_key()
            .user_name(user)
            .send()
            .await
            .map(|out| {
                let key = out.access_key().unwrap();
                Some((
                    key.access_key_id().to_owned(),
                    key.secret_access_key().to_owned(),
                ))
            })
            .map_err(|e| failed(&e)),
        IamCall::DeleteAccessKey(id) => iam
            .delete_access_key()
            .user_name(user)
            .access_key_id(id)
            .send()
            .await
            .map(|_| None)
            .map_err(|e| failed(&e)),
        IamCall::PutUserPolicy(name, resource) => iam
            .put_user_policy()
            .user_name(user)
            .policy_name(name)
            .policy_document(document(&allow("s3:GetObject", resource)))
            .send()
            .await
            .map(|_| None)
            .map_err(|e| failed(&e)),
        IamCall::DeleteUserPolicy(name) => iam
            .delete_user_policy()
            .user_name(user)
            .policy_name(name)
            .send()
            .await
            .map(|_| None)
            .map_err(|e| failed(&e)),
    }
}

/// Runs random calls on `user`, one at a time, until the server is killed. Every call is valid
/// for the acknowledged state, so any error before the kill fails the test.
async fn iam_churn(
    root: Clients,
    user: String,
    log: Arc<Mutex<TaskLog>>,
    acks: Arc<AtomicUsize>,
    killed: Arc<AtomicBool>,
) {
    loop {
        let call = {
            let mut log = log.lock().unwrap();
            let call = next_call(&log.acked);
            log.in_flight = Some(call.clone());
            call
        };
        match send_call(&root, &user, &call).await {
            Ok(new_key) => {
                let mut log = log.lock().unwrap();
                if let IamCall::DeleteAccessKey(id) = &call {
                    let secret = log.acked.as_ref().unwrap().keys[id].clone();
                    log.deleted_keys.push((id.clone(), secret));
                }
                log.acked = apply(&log.acked, &call, new_key);
                log.in_flight = None;
                acks.fetch_add(1, Ordering::SeqCst);
            }
            Err(_) if killed.load(Ordering::SeqCst) => return,
            Err(e) => panic!("before the kill: {e}"),
        }
    }
}

async fn assume_churn(
    stable: Clients,
    role_arn: String,
    sessions: Arc<Mutex<Vec<(String, Temp)>>>,
) {
    for i in 0..=u64::MAX {
        let name = format!("c{i}");
        let out = stable
            .sts
            .assume_role()
            .role_arn(&role_arn)
            .role_session_name(&name)
            .send()
            .await;
        if let Ok(out) = out {
            sessions
                .lock()
                .unwrap()
                .push((name, temp(out.credentials())));
        }
    }
}

/// The user as the server shows it: key ids and policy name → `Resource`.
async fn server_user(
    root: &Clients,
    user: &str,
) -> Option<(BTreeSet<String>, BTreeMap<String, String>)> {
    match root.iam.get_user().user_name(user).send().await {
        Ok(_) => {}
        Err(e) if code(&e) == "NoSuchEntity" => return None,
        Err(e) => panic!("GetUser {user}: {e:?}"),
    }
    let keys = root
        .iam
        .list_access_keys()
        .user_name(user)
        .send()
        .await
        .unwrap()
        .access_key_metadata()
        .iter()
        .map(|k| k.access_key_id().unwrap().to_owned())
        .collect();
    let policies = user_policies(root, user)
        .await
        .into_iter()
        .map(|(name, doc)| {
            let statement = match &doc["Statement"] {
                Value::Array(statements) => statements[0].clone(),
                statement => statement.clone(),
            };
            let resource = statement["Resource"].as_str().unwrap();
            let resource = resource.strip_prefix("arn:aws:s3:::").unwrap().to_owned();
            (name, resource)
        })
        .collect();
    Some((keys, policies))
}

fn projected(model: &Option<UserModel>) -> Option<(BTreeSet<String>, BTreeMap<String, String>)> {
    model
        .as_ref()
        .map(|u| (u.keys.keys().cloned().collect(), u.policies.clone()))
}

/// Whether `server` is the state after `log`'s last acknowledged call or after its in-flight one.
fn matches_history(
    log: &TaskLog,
    server: &Option<(BTreeSet<String>, BTreeMap<String, String>)>,
) -> bool {
    if *server == projected(&log.acked) {
        return true;
    }
    match &log.in_flight {
        None => false,
        Some(IamCall::CreateAccessKey) => {
            let (Some(acked), Some((keys, policies))) = (&log.acked, server) else {
                return false;
            };
            *policies == acked.policies
                && keys.len() == acked.keys.len() + 1
                && acked.keys.keys().all(|k| keys.contains(k))
                && !log.deleted_keys.iter().any(|(id, _)| keys.contains(id))
        }
        Some(call) => *server == projected(&apply(&log.acked, call, None)),
    }
}

type ServerUser = Option<(BTreeSet<String>, BTreeMap<String, String>)>;

fn expected_user(keys: &[&str], policies: &[(&str, &str)]) -> ServerUser {
    Some((
        keys.iter().map(|k| (*k).to_owned()).collect(),
        policies
            .iter()
            .map(|(n, r)| ((*n).to_owned(), (*r).to_owned()))
            .collect(),
    ))
}

/// A user with keys `k1` and policy `p0`; `k0` was created and deleted before.
fn history(in_flight: Option<IamCall>) -> TaskLog {
    TaskLog {
        acked: Some(UserModel {
            keys: [("k1".to_owned(), "s1".to_owned())].into(),
            policies: [("p0".to_owned(), "iamb/r1/*".to_owned())].into(),
        }),
        in_flight,
        deleted_keys: vec![("k0".to_owned(), "s0".to_owned())],
    }
}

#[test]
fn history_check_accepts_the_acked_and_in_flight_states() {
    let p0 = [("p0", "iamb/r1/*")];
    assert!(matches_history(
        &history(None),
        &expected_user(&["k1"], &p0)
    ));
    assert!(matches_history(
        &history(Some(IamCall::CreateAccessKey)),
        &expected_user(&["k1", "k2"], &p0)
    ));
    assert!(matches_history(
        &history(Some(IamCall::DeleteAccessKey("k1".to_owned()))),
        &expected_user(&[], &p0)
    ));
    assert!(matches_history(
        &history(Some(IamCall::PutUserPolicy(
            "p1".to_owned(),
            "iamb/r2/*".to_owned()
        ))),
        &expected_user(&["k1"], &[("p0", "iamb/r1/*"), ("p1", "iamb/r2/*")])
    ));
}

#[test]
fn history_check_refuses_other_states() {
    let p0 = [("p0", "iamb/r1/*")];
    assert!(!matches_history(
        &history(None),
        &expected_user(&["k1", "k0"], &p0)
    ));
    assert!(!matches_history(&history(None), &expected_user(&[], &p0)));
    assert!(!matches_history(
        &history(None),
        &expected_user(&["k1"], &[])
    ));
    assert!(!matches_history(&history(None), &None));
    assert!(!matches_history(
        &history(Some(IamCall::CreateAccessKey)),
        &expected_user(&["k1", "k0"], &p0)
    ));
    assert!(!matches_history(
        &history(Some(IamCall::CreateAccessKey)),
        &expected_user(&["k2"], &p0)
    ));
    assert!(!matches_history(
        &history(Some(IamCall::DeleteAccessKey("k1".to_owned()))),
        &expected_user(&["k0"], &p0)
    ));
}

#[tokio::test]
async fn sigkill_during_iam_churn_leaves_consistent_tables() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let first = settings.start(tmp.path(), "first").await;
    let root = settings.root(&first);
    create_bucket(&root, BUCKET, &["k"]).await;
    let (key, secret) = user_with_key(&root, "stable", "").await;
    role(
        &root,
        "churn-r",
        &settings.user_arn("stable"),
        &allow("s3:GetObject", "iamb/*"),
    )
    .await;

    let users: Vec<String> = (0..CHURN_TASKS).map(|i| format!("churn{i}")).collect();
    let logs: Vec<Arc<Mutex<TaskLog>>> = users.iter().map(|_| Arc::default()).collect();
    let acks = Arc::new(AtomicUsize::new(0));
    let killed = Arc::new(AtomicBool::new(false));
    let sessions = Arc::new(Mutex::new(Vec::new()));
    let mut tasks: Vec<_> = users
        .iter()
        .zip(&logs)
        .map(|(user, log)| {
            tokio::spawn(iam_churn(
                settings.root(&first),
                user.clone(),
                log.clone(),
                acks.clone(),
                killed.clone(),
            ))
        })
        .collect();
    tasks.push(tokio::spawn(assume_churn(
        clients(first.addr, &key, &secret, None),
        settings.role_arn("churn-r"),
        sessions.clone(),
    )));
    let deadline = Instant::now() + Duration::from_secs(30);
    while acks.load(Ordering::SeqCst) < CHURN_ACKED_BEFORE_KILL
        || sessions.lock().unwrap().len() < CHURN_SESSIONS_BEFORE_KILL
    {
        assert!(Instant::now() < deadline, "churn too slow");
        if let Some(i) = tasks.iter().position(|t| t.is_finished()) {
            match tasks.swap_remove(i).await {
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                other => panic!("a churn task ended before the kill: {other:?}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    killed.store(true, Ordering::SeqCst);
    stop(first, Signal::SIGKILL).await;
    for task in tasks {
        task.abort();
        if let Err(e) = task.await
            && e.is_panic()
        {
            std::panic::resume_unwind(e.into_panic());
        }
    }
    let sessions = std::mem::take(&mut *sessions.lock().unwrap());
    let logs: Vec<TaskLog> = logs
        .into_iter()
        .map(|log| {
            Arc::try_unwrap(log)
                .unwrap_or_else(|_| panic!("task log still shared"))
                .into_inner()
                .unwrap()
        })
        .collect();

    let second = settings.start(tmp.path(), "second").await;
    let addr = second.addr;
    let root = settings.root(&second);
    for (user, log) in users.iter().zip(&logs) {
        let server = server_user(&root, user).await;
        assert!(
            matches_history(log, &server),
            "{user}: server {server:?}, acknowledged {:?}, in flight {:?}",
            log.acked,
            log.in_flight
        );
        let listed = server.map(|(keys, _)| keys).unwrap_or_default();
        let known = log.acked.iter().flat_map(|u| u.keys.iter());
        for (id, secret) in known.chain(log.deleted_keys.iter().map(|(id, s)| (id, s))) {
            let identity = caller_arn(&clients(addr, id, secret, None)).await;
            if listed.contains(id) {
                assert_eq!(identity, Ok(settings.user_arn(user)), "{user} {id}");
            } else {
                assert_eq!(
                    identity,
                    Err("InvalidClientTokenId".to_owned()),
                    "{user} {id}"
                );
            }
        }
    }
    assert!(!sessions.is_empty(), "no AssumeRole acknowledged");
    for (name, session) in &sessions {
        let arn = caller_arn(&session.clients(addr)).await.unwrap();
        assert!(
            arn.ends_with(&format!(":assumed-role/churn-r/{name}")),
            "{arn}"
        );
    }

    for user in &users {
        let Some((keys, policies)) = server_user(&root, user).await else {
            continue;
        };
        for id in keys {
            root.iam
                .delete_access_key()
                .user_name(user)
                .access_key_id(id)
                .send()
                .await
                .unwrap();
        }
        for policy in policies.into_keys() {
            root.iam
                .delete_user_policy()
                .user_name(user)
                .policy_name(policy)
                .send()
                .await
                .unwrap();
        }
        root.iam.delete_user().user_name(user).send().await.unwrap();
    }
    let listed = root.iam.list_users().send().await.unwrap();
    let names: Vec<&str> = listed.users().iter().map(|u| u.user_name()).collect();
    assert_eq!(names, ["stable"]);
}

/// `(Initiator ID, Initiator DisplayName, Owner ID)` of `upload` as ListParts reports it to root.
async fn listed_initiator(
    root: &Clients,
    key: &str,
    upload: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    let parts = root
        .s3
        .list_parts()
        .bucket(BUCKET)
        .key(key)
        .upload_id(upload)
        .send()
        .await
        .unwrap();
    let initiator = parts.initiator().unwrap();
    (
        initiator.id().map(str::to_owned),
        initiator.display_name().map(str::to_owned),
        parts.owner().and_then(|o| o.id()).map(str::to_owned),
    )
}

async fn create_upload(s3: &aws_sdk_s3::Client, key: &str) -> String {
    s3.create_multipart_upload()
        .bucket(BUCKET)
        .key(key)
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned()
}

/// A multipart upload's Initiator is rendered from the current account id: a user's and a
/// session's uploads acknowledged before a SIGKILL report ARNs of the new account after a restart
/// under another `MUCKET_ACCOUNT_ID`, and a root upload still reports the owner.
#[tokio::test]
async fn upload_initiators_follow_account_id_change() {
    const OLD: &str = "111122223333";
    const NEW: &str = "444455556666";
    let tmp = tempfile::tempdir().unwrap();
    let mut settings = Settings::new(tmp.path().join("data"));
    settings.account_id = OLD;
    let first = settings.start(tmp.path(), "first").await;
    let root = settings.root(&first);
    create_bucket(&root, BUCKET, &[]).await;
    let put = allow("s3:PutObject", "iamb/*");
    let (key, secret) = user_with_key(
        &root,
        "alice",
        &format!(
            r#"{put},{{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"{}"}}"#,
            settings.role_arn("r")
        ),
    )
    .await;
    role(&root, "r", &settings.user_arn("alice"), &put).await;
    let alice = clients(first.addr, &key, &secret, None);
    let session = assume(&alice, &settings.role_arn("r"), "s1", None).await;
    let by_session = clients(
        first.addr,
        &session.access_key,
        &session.secret_key,
        Some(&session.token),
    );
    let user_upload = create_upload(&alice.s3, "u").await;
    let session_upload = create_upload(&by_session.s3, "s").await;
    let root_upload = create_upload(&root.s3, "r").await;
    assert_eq!(
        listed_initiator(&root, "u", &user_upload)
            .await
            .0
            .as_deref(),
        Some("arn:aws:iam::111122223333:user/alice")
    );

    settings.account_id = NEW;
    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let root = settings.root(&second);
    let owner = mucket_iam::owner_id(NEW);
    assert_eq!(
        listed_initiator(&root, "u", &user_upload).await,
        (
            Some("arn:aws:iam::444455556666:user/alice".to_owned()),
            None,
            Some(owner.clone())
        )
    );
    assert_eq!(
        listed_initiator(&root, "s", &session_upload).await,
        (
            Some("arn:aws:sts::444455556666:assumed-role/r/s1".to_owned()),
            None,
            Some(owner.clone())
        )
    );
    assert_eq!(
        listed_initiator(&root, "r", &root_upload).await,
        (Some(owner.clone()), Some("mucket".to_owned()), Some(owner))
    );
    drop(root);
    stop(second, Signal::SIGTERM).await;
}
