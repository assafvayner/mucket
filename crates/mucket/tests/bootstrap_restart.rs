mod common;

use std::fmt::{Debug, Write as _};
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, CorsConfiguration, CorsRule, VersioningConfiguration,
};
use common::{Mucket, free_addr, health_ok};
use nix::sys::signal::Signal;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const ROOT_KEY: &str = "BOOTROOTKEY000001";
const ROOT_SECRET: &str = "b00t-root-secret-0123456789";
const APP_KEY: &str = "EXAMPLEAPPKEY0000001";
const APP_SECRET: &str = "change-me-app-secret";
const REGION: &str = "us-east-1";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);
const WEBSITE_DOMAIN: &str = "s3-website.localhost";

/// The README's bootstrap example, byte for byte.
const EXAMPLE: &str = r#"[[user]]
name = "app"                                         # 1–64 of [A-Za-z0-9_+=,.@-]
access_keys = [{ access_key = "EXAMPLEAPPKEY0000001", secret_key = "change-me-app-secret" }]   # 0–2; no AWS key shape is required
[user.policies]                                      # policy name (1–128 of the same set) → identity policy JSON
read-write = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}'''

[[role]]
name = "uploader"
trust_policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/app"},"Action":"sts:AssumeRole"}]}'''
description = "uploads only"                          # optional, ≤ 1,000 characters
max_session_duration = 3600                           # optional, 3,600–43,200, default 3,600
[role.policies]
put = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::media/*"}]}'''

[[bucket]]
name = "media"
versioning = "enabled"                                # "enabled" | "suspended"; absent = unversioned
public_access_block = "off"                           # "on" | "off"; absent = MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK
policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*"}]}'''
[[bucket.cors]]                                       # one table per rule, in order
allowed_origins = ["https://app.example"]
allowed_methods = ["GET", "PUT"]
allowed_headers = ["*"]                               # optional
expose_headers = ["ETag"]                             # optional
max_age_seconds = 600                                 # optional
id = "app"                                            # optional
[bucket.website]
index_document = "index.html"                         # or redirect_all_requests_to = { host_name = "example.com", protocol = "https" }
error_document = "404.html"                           # optional
"#;

const BIG_USERS: usize = 40;
const BIG_ROLES: usize = 10;
const BIG_BUCKETS: usize = 20;

/// A data directory and the bootstrap file next to it.
struct Boot {
    dir: TempDir,
    file: PathBuf,
}

impl Boot {
    fn new() -> Boot {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("bootstrap.toml");
        Boot { dir, file }
    }

    fn write(&self, toml: &str) {
        self.write_mode(toml, 0o600);
    }

    fn write_mode(&self, toml: &str, mode: u32) {
        fs::write(&self.file, toml).unwrap();
        fs::set_permissions(&self.file, fs::Permissions::from_mode(mode)).unwrap();
    }

    fn vars(&self) -> Vec<(&'static str, String)> {
        vec![
            (
                "MUCKET_DATA_DIR",
                self.dir.path().join("data").display().to_string(),
            ),
            ("MUCKET_REGION", REGION.to_owned()),
            ("MUCKET_ROOT_ACCESS_KEY", ROOT_KEY.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", ROOT_SECRET.to_owned()),
            ("MUCKET_WEBSITE_ADDR", "127.0.0.1:0".to_owned()),
        ]
    }

    fn start(&self, name: &str) -> Mucket {
        let mut vars = self.vars();
        vars.push(("MUCKET_BOOTSTRAP", self.file.display().to_string()));
        Mucket::spawn(self.dir.path(), name, vars)
    }

    fn start_without_bootstrap(&self, name: &str) -> Mucket {
        Mucket::spawn(self.dir.path(), name, self.vars())
    }
}

async fn healthy(boot: &Boot, name: &str) -> Mucket {
    let mut server = boot.start(name);
    server.wait_healthy().await;
    server
}

/// `created` and `existing` of the `bootstrap applied` line.
async fn applied(m: &mut Mucket) -> (usize, usize) {
    let line = m
        .wait_for_log("bootstrap applied", Duration::from_secs(60))
        .await;
    let field = |name: &str| -> usize {
        line.split_whitespace()
            .find_map(|w| w.strip_prefix(&format!("{name}=")))
            .unwrap_or_else(|| panic!("no {name} in {line}"))
            .parse()
            .unwrap()
    };
    (field("created"), field("existing"))
}

async fn stop(mut server: Mucket, signal: Signal) {
    server.signal(signal);
    let status = server.wait_exit(Duration::from_secs(40)).await;
    match signal {
        Signal::SIGKILL => assert_eq!(status.signal(), Some(Signal::SIGKILL as i32)),
        _ => assert_eq!(status.code(), Some(0), "{}", server.stderr()),
    }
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
        .region(Region::new(REGION))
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

fn root_of(m: &Mucket) -> Clients {
    clients(m.addr, ROOT_KEY, ROOT_SECRET, None)
}

fn code<E: ProvideErrorMetadata + Debug>(e: &E) -> String {
    e.code()
        .map_or_else(|| format!("no code: {e:?}"), str::to_owned)
}

fn decoded(document: &str) -> String {
    percent_encoding::percent_decode_str(document)
        .decode_utf8()
        .unwrap()
        .into_owned()
}

struct Raw {
    status_line: String,
    head: String,
    body: Vec<u8>,
}

impl Raw {
    fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().skip(1).find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case(name).then(|| v.trim())
        })
    }
}

/// One request (`head` without its blank line) on a fresh connection, `Connection: close`.
async fn raw(addr: SocketAddr, head: &str) -> Raw {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(format!("{head}\r\nConnection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut bytes = Vec::new();
    tokio::time::timeout(OPERATION_TIMEOUT, stream.read_to_end(&mut bytes))
        .await
        .expect("server did not close the connection")
        .unwrap();
    let end = bytes
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("no response head");
    let head = String::from_utf8_lossy(&bytes[..end]).into_owned();
    Raw {
        status_line: head.lines().next().unwrap_or_default().to_owned(),
        head,
        body: bytes[end + 4..].to_vec(),
    }
}

async fn user_names(root: &Clients) -> Vec<String> {
    let mut names: Vec<String> = root
        .iam
        .list_users()
        .send()
        .await
        .unwrap()
        .users()
        .iter()
        .map(|u| u.user_name().to_owned())
        .collect();
    names.sort();
    names
}

async fn role_names(root: &Clients) -> Vec<String> {
    let mut names: Vec<String> = root
        .iam
        .list_roles()
        .send()
        .await
        .unwrap()
        .roles()
        .iter()
        .map(|r| r.role_name().to_owned())
        .collect();
    names.sort();
    names
}

async fn bucket_names(root: &Clients) -> Vec<String> {
    let mut names: Vec<String> = root
        .s3
        .list_buckets()
        .send()
        .await
        .unwrap()
        .buckets()
        .iter()
        .filter_map(|b| b.name().map(str::to_owned))
        .collect();
    names.sort();
    names
}

async fn key_ids(root: &Clients, user: &str) -> Vec<String> {
    let mut ids: Vec<String> = root
        .iam
        .list_access_keys()
        .user_name(user)
        .send()
        .await
        .unwrap()
        .access_key_metadata()
        .iter()
        .filter_map(|k| k.access_key_id().map(str::to_owned))
        .collect();
    ids.sort();
    ids
}

async fn user_policies(root: &Clients, user: &str) -> Vec<(String, String)> {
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
        out.push((name.clone(), decoded(doc.policy_document())));
    }
    out.sort();
    out
}

async fn role_policies(root: &Clients, role: &str) -> Vec<(String, String)> {
    let names = root
        .iam
        .list_role_policies()
        .role_name(role)
        .send()
        .await
        .unwrap();
    let mut out = Vec::new();
    for name in names.policy_names() {
        let doc = root
            .iam
            .get_role_policy()
            .role_name(role)
            .policy_name(name)
            .send()
            .await
            .unwrap();
        out.push((name.clone(), decoded(doc.policy_document())));
    }
    out.sort();
    out
}

async fn bucket_policy(root: &Clients, bucket: &str) -> Result<String, String> {
    root.s3
        .get_bucket_policy()
        .bucket(bucket)
        .send()
        .await
        .map(|out| out.policy().unwrap_or_default().to_owned())
        .map_err(|e| code(&e))
}

async fn versioning(root: &Clients, bucket: &str) -> Option<BucketVersioningStatus> {
    root.s3
        .get_bucket_versioning()
        .bucket(bucket)
        .send()
        .await
        .unwrap()
        .status()
        .cloned()
}

/// Everything the APIs say about users, roles and buckets, in a sorted dump.
async fn state(m: &Mucket) -> String {
    let root = root_of(m);
    let mut out = String::new();
    let mut users: Vec<_> = root.iam.list_users().send().await.unwrap().users().to_vec();
    users.sort_by(|a, b| a.user_name().cmp(b.user_name()));
    for u in users {
        let name = u.user_name();
        writeln!(
            out,
            "user {name} {} {:?} keys {:?} policies {:?}",
            u.user_id(),
            u.create_date(),
            key_ids(&root, name).await,
            user_policies(&root, name).await
        )
        .unwrap();
    }
    for name in role_names(&root).await {
        let got = root.iam.get_role().role_name(&name).send().await.unwrap();
        let r = got.role().unwrap();
        writeln!(
            out,
            "role {name} {} {:?} {:?} {:?} trust {} policies {:?}",
            r.role_id(),
            r.create_date(),
            r.description(),
            r.max_session_duration(),
            decoded(r.assume_role_policy_document().unwrap_or_default()),
            role_policies(&root, &name).await
        )
        .unwrap();
    }
    for name in bucket_names(&root).await {
        let pab = root
            .s3
            .get_public_access_block()
            .bucket(&name)
            .send()
            .await
            .map(|o| format!("{:?}", o.public_access_block_configuration()))
            .map_err(|e| code(&e));
        let cors = root
            .s3
            .get_bucket_cors()
            .bucket(&name)
            .send()
            .await
            .map(|o| format!("{:?}", o.cors_rules()))
            .map_err(|e| code(&e));
        let website = root
            .s3
            .get_bucket_website()
            .bucket(&name)
            .send()
            .await
            .map(|o| {
                format!(
                    "{:?} {:?} {:?}",
                    o.index_document(),
                    o.error_document(),
                    o.redirect_all_requests_to()
                )
            })
            .map_err(|e| code(&e));
        writeln!(
            out,
            "bucket {name} versioning {:?} policy {:?} pab {pab:?} cors {cors:?} website {website:?}",
            versioning(&root, &name).await,
            bucket_policy(&root, &name).await,
        )
        .unwrap();
    }
    out
}

fn logs(m: &Mucket) -> String {
    m.stdout() + &m.stderr()
}

#[tokio::test]
async fn bootstrap_creates_declared_state_before_serving() {
    let boot = Boot::new();
    boot.write(EXAMPLE);
    let website = free_addr();
    let mut vars = boot.vars();
    vars.retain(|(k, _)| *k != "MUCKET_WEBSITE_ADDR");
    vars.push(("MUCKET_WEBSITE_ADDR", website.to_string()));
    vars.push(("MUCKET_BOOTSTRAP", boot.file.display().to_string()));
    let mut m = Mucket::spawn(boot.dir.path(), "first", vars);
    m.wait_healthy().await;
    assert_eq!(applied(&mut m).await, (3, 0));

    let app = clients(m.addr, APP_KEY, APP_SECRET, None);
    for (key, body) in [("k", "hello"), ("index.html", "<p>site</p>")] {
        app.s3
            .put_object()
            .bucket("media")
            .key(key)
            .body(ByteStream::from_static(body.as_bytes()))
            .send()
            .await
            .unwrap();
    }
    let got = app
        .s3
        .get_object()
        .bucket("media")
        .key("k")
        .send()
        .await
        .unwrap();
    assert_eq!(
        got.body.collect().await.unwrap().into_bytes().as_ref(),
        b"hello"
    );

    let root = root_of(&m);
    assert_eq!(
        versioning(&root, "media").await,
        Some(BucketVersioningStatus::Enabled)
    );
    let policy = bucket_policy(&root, "media").await.unwrap();
    assert!(
        policy.contains(r#""Resource":"arn:aws:s3:::media/*""#),
        "{policy}"
    );
    assert!(policy.contains(r#""Principal":"*""#), "{policy}");
    let declared_trust = decoded(
        root.iam
            .get_role()
            .role_name("uploader")
            .send()
            .await
            .unwrap()
            .role()
            .unwrap()
            .assume_role_policy_document()
            .unwrap(),
    );
    assert!(
        declared_trust.contains("arn:aws:iam::000000000000:user/app"),
        "{declared_trust}"
    );
    let pab = root
        .s3
        .get_public_access_block()
        .bucket("media")
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&pab), "NoSuchPublicAccessBlockConfiguration");

    let anonymous = raw(
        m.addr,
        &format!("GET /media/k HTTP/1.1\r\nHost: {}", m.addr),
    )
    .await;
    assert_eq!(anonymous.status_line, "HTTP/1.1 200 OK");
    assert_eq!(anonymous.body, b"hello");

    let preflight = raw(
        m.addr,
        &format!(
            "OPTIONS /media/k HTTP/1.1\r\nHost: {}\r\nOrigin: https://app.example\r\n\
             Access-Control-Request-Method: PUT",
            m.addr
        ),
    )
    .await;
    assert_eq!(preflight.status_line, "HTTP/1.1 200 OK");
    assert_eq!(
        preflight.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert_eq!(preflight.header("access-control-max-age"), Some("600"));
    let denied = raw(
        m.addr,
        &format!(
            "OPTIONS /media/k HTTP/1.1\r\nHost: {}\r\nOrigin: https://other.example\r\n\
             Access-Control-Request-Method: PUT",
            m.addr
        ),
    )
    .await;
    assert_eq!(denied.status_line, "HTTP/1.1 403 Forbidden");

    let page = raw(
        website,
        &format!("GET / HTTP/1.1\r\nHost: media.{WEBSITE_DOMAIN}"),
    )
    .await;
    assert_eq!(page.status_line, "HTTP/1.1 200 OK");
    assert_eq!(page.body, b"<p>site</p>");

    assert_eq!(user_names(&root).await, ["app"]);
    let session = app
        .sts
        .assume_role()
        .role_arn("arn:aws:iam::000000000000:role/uploader")
        .role_session_name("session")
        .send()
        .await
        .unwrap();
    let c = session.credentials().unwrap();
    let uploader = clients(
        m.addr,
        c.access_key_id(),
        c.secret_access_key(),
        Some(c.session_token()),
    );
    uploader
        .s3
        .put_object()
        .bucket("media")
        .key("up")
        .body(ByteStream::from_static(b"up"))
        .send()
        .await
        .unwrap();

    let logs = logs(&m);
    assert!(!logs.contains(APP_SECRET), "{logs}");
    assert!(!logs.contains(ROOT_SECRET), "{logs}");
    let applied_at = logs.find("bootstrap applied").unwrap();
    let first_request = logs.find(" request ").expect("a request line");
    assert!(applied_at < first_request, "{logs}");
    let listening = logs.find("listening").unwrap();
    assert!(applied_at < listening, "{logs}");
}

async fn bootstrap_is_idempotent_across_restarts(stop_with: Signal) {
    let boot = Boot::new();
    boot.write(EXAMPLE);
    let mut m = healthy(&boot, "first").await;
    assert_eq!(applied(&mut m).await, (3, 0));
    let before = state(&m).await;
    assert!(before.contains("user app "), "{before}");
    for round in 0..2 {
        stop(m, stop_with).await;
        m = healthy(&boot, &format!("again-{round}")).await;
        assert_eq!(applied(&mut m).await, (0, 3));
        assert_eq!(state(&m).await, before);
    }
}

#[tokio::test]
async fn bootstrap_is_idempotent_after_sigterm() {
    bootstrap_is_idempotent_across_restarts(Signal::SIGTERM).await;
}

#[tokio::test]
async fn bootstrap_is_idempotent_after_sigkill() {
    bootstrap_is_idempotent_across_restarts(Signal::SIGKILL).await;
}

#[tokio::test]
async fn runtime_changes_survive_restart_with_the_same_file() {
    let boot = Boot::new();
    boot.write(EXAMPLE);
    let m = healthy(&boot, "first").await;
    let root = root_of(&m);
    root.iam
        .delete_access_key()
        .user_name("app")
        .access_key_id(APP_KEY)
        .send()
        .await
        .unwrap();
    let new_key = root
        .iam
        .create_access_key()
        .user_name("app")
        .send()
        .await
        .unwrap();
    let new_key = new_key.access_key().unwrap();
    let (new_id, new_secret) = (
        new_key.access_key_id().to_owned(),
        new_key.secret_access_key().to_owned(),
    );
    let runtime_policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketVersioning"],"Resource":"arn:aws:s3:::media"}]}"#;
    root.iam
        .put_user_policy()
        .user_name("app")
        .policy_name("read-write")
        .policy_document(runtime_policy)
        .send()
        .await
        .unwrap();
    let runtime_stored = user_policies(&root, "app").await;
    root.s3
        .delete_bucket_policy()
        .bucket("media")
        .send()
        .await
        .unwrap();
    root.s3
        .put_bucket_versioning()
        .bucket("media")
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Suspended)
                .build(),
        )
        .send()
        .await
        .unwrap();
    root.s3
        .put_bucket_cors()
        .bucket("media")
        .cors_configuration(
            CorsConfiguration::builder()
                .cors_rules(
                    CorsRule::builder()
                        .allowed_origins("https://runtime.example")
                        .allowed_methods("GET")
                        .build()
                        .unwrap(),
                )
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    stop(m, Signal::SIGKILL).await;

    let mut m = healthy(&boot, "second").await;
    assert_eq!(applied(&mut m).await, (0, 3));
    let root = root_of(&m);
    let declared = clients(m.addr, APP_KEY, APP_SECRET, None);
    let err = declared
        .s3
        .list_objects_v2()
        .bucket("media")
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&err), "InvalidAccessKeyId");
    let fresh = clients(m.addr, &new_id, &new_secret, None);
    fresh
        .s3
        .list_objects_v2()
        .bucket("media")
        .send()
        .await
        .unwrap();
    assert_eq!(user_policies(&root, "app").await, runtime_stored);
    assert_eq!(key_ids(&root, "app").await, [new_id]);
    assert_eq!(
        bucket_policy(&root, "media").await,
        Err("NoSuchBucketPolicy".to_owned())
    );
    assert_eq!(
        versioning(&root, "media").await,
        Some(BucketVersioningStatus::Suspended)
    );
    let cors = root
        .s3
        .get_bucket_cors()
        .bucket("media")
        .send()
        .await
        .unwrap();
    let origins: Vec<&str> = cors
        .cors_rules()
        .iter()
        .flat_map(|r| r.allowed_origins())
        .map(String::as_str)
        .collect();
    assert_eq!(origins, ["https://runtime.example"]);
}

fn big_file() -> String {
    let mut out = String::new();
    for i in 0..BIG_USERS {
        writeln!(out, "[[user]]\nname = \"u{i:02}\"\naccess_keys = [").unwrap();
        for k in 0..2 {
            writeln!(
                out,
                "  {{ access_key = \"BIGKEY{i:02}N{k}\", secret_key = \"big-secret-{i:02}-{k}\" }},"
            )
            .unwrap();
        }
        writeln!(out, "]\n[user.policies]").unwrap();
        for p in 0..2 {
            writeln!(
                out,
                "p{p} = '''{{\"Version\":\"2012-10-17\",\"Statement\":[{{\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::b{p}/*\"}}]}}'''"
            )
            .unwrap();
        }
    }
    for r in 0..BIG_ROLES {
        writeln!(
            out,
            "[[role]]\nname = \"r{r:02}\"\ntrust_policy = '''{{\"Version\":\"2012-10-17\",\"Statement\":[{{\"Effect\":\"Allow\",\"Principal\":{{\"AWS\":\"arn:aws:iam::000000000000:user/u00\"}},\"Action\":\"sts:AssumeRole\"}}]}}'''\n[role.policies]\nput = '''{{\"Version\":\"2012-10-17\",\"Statement\":[{{\"Effect\":\"Allow\",\"Action\":\"s3:PutObject\",\"Resource\":\"*\"}}]}}'''"
        )
        .unwrap();
    }
    for b in 0..BIG_BUCKETS {
        writeln!(
            out,
            "[[bucket]]\nname = \"big-{b:02}\"\nversioning = \"enabled\"\npolicy = '''{{\"Version\":\"2012-10-17\",\"Statement\":[{{\"Effect\":\"Allow\",\"Principal\":{{\"AWS\":\"arn:aws:iam::000000000000:user/u{b:02}\"}},\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::big-{b:02}/*\"}}]}}'''"
        )
        .unwrap();
    }
    out
}

async fn assert_big_state(m: &Mucket) {
    let root = root_of(m);
    let users: Vec<String> = (0..BIG_USERS).map(|i| format!("u{i:02}")).collect();
    assert_eq!(user_names(&root).await, users);
    for (i, user) in users.iter().enumerate() {
        assert_eq!(
            key_ids(&root, user).await,
            [format!("BIGKEY{i:02}N0"), format!("BIGKEY{i:02}N1")]
        );
        let names: Vec<String> = user_policies(&root, user)
            .await
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(names, ["p0", "p1"], "{user}");
    }
    let roles: Vec<String> = (0..BIG_ROLES).map(|r| format!("r{r:02}")).collect();
    assert_eq!(role_names(&root).await, roles);
    for role in &roles {
        let names: Vec<String> = role_policies(&root, role)
            .await
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(names, ["put"], "{role}");
    }
    let buckets: Vec<String> = (0..BIG_BUCKETS).map(|b| format!("big-{b:02}")).collect();
    assert_eq!(bucket_names(&root).await, buckets);
    for (b, bucket) in buckets.iter().enumerate() {
        assert_eq!(
            versioning(&root, bucket).await,
            Some(BucketVersioningStatus::Enabled),
            "{bucket}"
        );
        let policy = bucket_policy(&root, bucket).await.unwrap();
        assert!(policy.contains(&format!("user/u{b:02}")), "{policy}");
    }
}

#[tokio::test]
async fn sigkill_during_bootstrap_converges() {
    let big = big_file();
    let total = BIG_USERS + BIG_ROLES + BIG_BUCKETS;

    let boot = Boot::new();
    boot.write(&big);
    let spawned = Instant::now();
    let mut m = boot.start("measure");
    assert_eq!(applied(&mut m).await, (total, 0));
    let full = spawned.elapsed();
    drop(m);

    let mut interrupted = Vec::new();
    for tenth in 1..=9u32 {
        let boot = Boot::new();
        boot.write(&big);
        let mut m = boot.start("killed");
        tokio::time::sleep(full * tenth / 10).await;
        let finished_before_kill = m.stdout().contains("bootstrap applied");
        m.signal(Signal::SIGKILL);
        let status = m.wait_exit(Duration::from_secs(10)).await;
        assert_eq!(status.signal(), Some(Signal::SIGKILL as i32));

        let mut m = healthy(&boot, "restarted").await;
        let (created, existing) = applied(&mut m).await;
        assert_eq!(created + existing, total, "kill at {tenth}/10");
        assert!(
            !finished_before_kill || created == 0,
            "kill at {tenth}/10 after a finished bootstrap recreated {created}"
        );
        assert_big_state(&m).await;
        interrupted.push((tenth, created, existing));
    }
    eprintln!("kill points (tenth, created, existing), full run {full:?}: {interrupted:?}");
    assert!(
        interrupted.iter().any(|&(_, c, e)| c > 0 && e > 0),
        "no kill landed inside bootstrap (full run {full:?}): {interrupted:?}"
    );
}

/// The process exits with `code` and never served; the store holds no users and no buckets.
async fn assert_refused(boot: &Boot, code: i32, needles: &[&str]) {
    let mut m = boot.start("refused");
    let status = m.wait_exit(Duration::from_secs(30)).await;
    let stderr = m.stderr();
    assert_eq!(status.code(), Some(code), "{stderr}");
    let file = boot.file.display().to_string();
    assert!(stderr.contains(&file), "{stderr}");
    for needle in needles {
        assert!(stderr.contains(needle), "{needle:?} not in {stderr}");
    }
    let logs = logs(&m);
    assert!(!logs.contains(APP_SECRET), "{logs}");
    assert!(!logs.contains(ROOT_SECRET), "{logs}");
    assert!(!logs.contains("listening"), "{logs}");
    assert!(!logs.contains(" request "), "{logs}");
    assert!(!health_ok(m.addr).await);
}

async fn assert_empty(boot: &Boot) {
    let mut m = boot.start_without_bootstrap("after");
    m.wait_healthy().await;
    let root = root_of(&m);
    assert!(user_names(&root).await.is_empty());
    assert!(role_names(&root).await.is_empty());
    assert!(bucket_names(&root).await.is_empty());
}

#[tokio::test]
async fn invalid_bootstrap_file_exits_2_naming_the_entry() {
    let missing = Boot::new();
    assert_refused(&missing, 2, &["MUCKET_BOOTSTRAP", "reading bootstrap file"]).await;
    assert_empty(&missing).await;

    let unknown = Boot::new();
    unknown.write(&format!("{EXAMPLE}colour = \"blue\"\n"));
    assert_refused(&unknown, 2, &["colour"]).await;
    assert_empty(&unknown).await;

    let condition = Boot::new();
    let mfa = EXAMPLE.replace(
        r#""Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*"}"#,
        r#""Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*","Condition":{"NumericLessThan":{"aws:MultiFactorAuthAge":"3600"}}}"#,
    );
    assert_ne!(mfa, EXAMPLE);
    condition.write(&mfa);
    assert_refused(&condition, 2, &[r#"bucket "media" policy"#]).await;
    assert_empty(&condition).await;

    let ghost = Boot::new();
    let ghostly = EXAMPLE.replace(
        r#""Principal":"*","Action":"s3:GetObject""#,
        r#""Principal":{"AWS":"arn:aws:iam::000000000000:user/ghost"},"Action":"s3:GetObject""#,
    );
    assert_ne!(ghostly, EXAMPLE);
    ghost.write(&ghostly);
    assert_refused(&ghost, 2, &[r#"bucket "media" policy"#, "ghost"]).await;
    assert_empty(&ghost).await;

    let secret_in_error = Boot::new();
    secret_in_error.write(&EXAMPLE.replace(
        r#"secret_key = "change-me-app-secret" }"#,
        r#"secret_key = "change-me-app-secret", extra = "change-me-app-secret" }"#,
    ));
    assert_refused(&secret_in_error, 2, &["extra"]).await;
    assert_empty(&secret_in_error).await;
}

#[tokio::test]
async fn bootstrap_collisions_name_the_entry() {
    let case = Boot::new();
    let mut m = case.start_without_bootstrap("runtime");
    m.wait_healthy().await;
    root_of(&m)
        .iam
        .create_user()
        .user_name("App")
        .send()
        .await
        .unwrap();
    let before = state(&m).await;
    stop(m, Signal::SIGTERM).await;
    case.write(EXAMPLE);
    let mut refused = case.start("collision");
    let status = refused.wait_exit(Duration::from_secs(30)).await;
    let stderr = refused.stderr();
    assert_eq!(status.code(), Some(2), "{stderr}");
    assert!(stderr.contains(r#"user "app""#), "{stderr}");
    assert!(stderr.contains(r#"exists as "App""#), "{stderr}");
    assert!(!stderr.contains(APP_SECRET), "{stderr}");
    let mut m = case.start_without_bootstrap("after");
    m.wait_healthy().await;
    assert_eq!(state(&m).await, before);
    drop(m);

    let key = Boot::new();
    key.write(&format!(
        "[[user]]\nname = \"first\"\naccess_keys = [{{ access_key = \"{APP_KEY}\", secret_key = \"first-secret-0001\" }}]\n"
    ));
    let m = healthy(&key, "first").await;
    let before = state(&m).await;
    stop(m, Signal::SIGTERM).await;
    key.write(EXAMPLE);
    let mut refused = key.start("taken-key");
    let status = refused.wait_exit(Duration::from_secs(30)).await;
    let stderr = refused.stderr();
    assert_eq!(status.code(), Some(1), "{stderr}");
    assert!(stderr.contains(r#"user "app""#), "{stderr}");
    assert!(!stderr.contains(APP_SECRET), "{stderr}");
    let mut m = key.start_without_bootstrap("after");
    m.wait_healthy().await;
    assert_eq!(state(&m).await, before);
}

#[tokio::test]
async fn bootstrap_file_permissions_warning() {
    let warning = "readable by group or others";
    let open = Boot::new();
    open.write_mode(EXAMPLE, 0o644);
    let mut m = healthy(&open, "open").await;
    applied(&mut m).await;
    let line = m.wait_for_log(warning, Duration::from_secs(5)).await;
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains(&open.file.display().to_string()), "{line}");
    assert!(!logs(&m).contains(APP_SECRET));

    let closed = Boot::new();
    closed.write_mode(EXAMPLE, 0o600);
    let mut m = healthy(&closed, "closed").await;
    applied(&mut m).await;
    assert!(!logs(&m).contains(warning), "{}", logs(&m));

    let keyless = Boot::new();
    keyless.write_mode(
        "[[user]]\nname = \"nokeys\"\n[[bucket]]\nname = \"plain\"\n",
        0o644,
    );
    let mut m = healthy(&keyless, "keyless").await;
    applied(&mut m).await;
    assert!(!logs(&m).contains(warning), "{}", logs(&m));
}

#[tokio::test]
async fn a_volume_meets_another_bootstrap_file() {
    let boot = Boot::new();
    let p1 = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/a"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-x/*"}]}"#;
    let p2 = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/b"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-x/*"}]}"#;
    boot.write(&format!(
        "[[user]]\nname = \"a\"\n[[bucket]]\nname = \"bucket-x\"\npolicy = '''{p1}'''\n"
    ));
    let mut m = healthy(&boot, "a").await;
    assert_eq!(applied(&mut m).await, (2, 0));
    let p1_stored = bucket_policy(&root_of(&m), "bucket-x").await.unwrap();
    stop(m, Signal::SIGTERM).await;

    boot.write(&format!(
        "[[user]]\nname = \"b\"\n[[bucket]]\nname = \"bucket-x\"\nversioning = \"enabled\"\npolicy = '''{p2}'''\n[[bucket]]\nname = \"bucket-y\"\n"
    ));
    let mut m = healthy(&boot, "b").await;
    assert_eq!(applied(&mut m).await, (2, 1));
    let root_b = root_of(&m);
    assert_eq!(user_names(&root_b).await, ["a", "b"]);
    assert_eq!(bucket_names(&root_b).await, ["bucket-x", "bucket-y"]);
    assert_eq!(bucket_policy(&root_b, "bucket-x").await.unwrap(), p1_stored);
    assert_eq!(versioning(&root_b, "bucket-x").await, None);
    let after_b = state(&m).await;
    stop(m, Signal::SIGTERM).await;

    let mut m = boot.start_without_bootstrap("none");
    m.wait_healthy().await;
    assert!(!logs(&m).contains("bootstrap applied"));
    assert_eq!(state(&m).await, after_b);
}

#[tokio::test]
async fn a_locked_volume_is_not_bootstrapped_twice() {
    let boot = Boot::new();
    boot.write(EXAMPLE);
    let m = healthy(&boot, "one").await;

    let intruder = boot.dir.path().join("intruder.toml");
    fs::write(&intruder, "[[user]]\nname = \"intruder\"\n").unwrap();
    fs::set_permissions(&intruder, fs::Permissions::from_mode(0o600)).unwrap();
    let mut vars = boot.vars();
    vars.push(("MUCKET_BOOTSTRAP", intruder.display().to_string()));
    let mut second = Mucket::spawn(boot.dir.path(), "two", vars);
    let status = second.wait_exit(Duration::from_secs(10)).await;
    let stderr = second.stderr();
    assert_eq!(status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("in use by another process"), "{stderr}");
    assert!(!logs(&second).contains("bootstrap applied"));

    assert_eq!(user_names(&root_of(&m)).await, ["app"]);
}

#[test]
fn readme_carries_the_example() {
    let readme = include_str!("../../../README.md");
    assert!(readme.contains(&format!("```toml\n{EXAMPLE}```")));
}
