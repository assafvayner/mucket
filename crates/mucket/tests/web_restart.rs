mod common;

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use aws_sdk_s3::Client;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, Condition, CorsConfiguration, CorsRule, ErrorDocument, IndexDocument,
    Redirect, RoutingRule, ServerSideEncryption, ServerSideEncryptionByDefault,
    ServerSideEncryptionConfiguration, ServerSideEncryptionRule, VersioningConfiguration,
    WebsiteConfiguration,
};
use common::Mucket;
use mucket_store::{Store, StoreOptions};
use nix::sys::signal::Signal;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const ROOT_KEY: &str = "WEBRESTARTROOTKEY01";
const ROOT_SECRET: &str = "web-restart-secret-0123456789";
const ACCOUNT: &str = "123456789012";
const REGION: &str = "us-east-1";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);
const BUCKET: &str = "site";
const BOUNDARY: &str = "w3bR3start";
const MIB: usize = 1 << 20;
const NOT_ENABLED: &str = "CORSResponse: CORS is not enabled for this bucket.";
const VOLATILE_HEADERS: [&str; 3] = ["date", "x-amz-request-id", "x-amz-id-2"];

/// One server's settings: both listeners on fixed addresses, kept across restarts.
struct Site {
    api: SocketAddr,
    web: SocketAddr,
    data_dir: PathBuf,
    website_domain: String,
}

impl Site {
    fn new(data_dir: PathBuf) -> Site {
        Site {
            api: common::free_addr(),
            web: common::free_addr(),
            data_dir,
            website_domain: "s3-website.localhost".to_owned(),
        }
    }

    fn vars(&self) -> Vec<(&'static str, String)> {
        vec![
            ("MUCKET_DATA_DIR", self.data_dir.display().to_string()),
            ("MUCKET_REGION", REGION.to_owned()),
            ("MUCKET_ROOT_ACCESS_KEY", ROOT_KEY.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", ROOT_SECRET.to_owned()),
            ("MUCKET_ACCOUNT_ID", ACCOUNT.to_owned()),
            ("MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK", "off".to_owned()),
            ("MUCKET_API_ADDR", self.api.to_string()),
            ("MUCKET_WEBSITE_ADDR", self.web.to_string()),
            ("MUCKET_WEBSITE_DOMAIN", self.website_domain.clone()),
        ]
    }

    async fn start(&self, logs: &Path, name: &str) -> Mucket {
        let mut server = Mucket::spawn(logs, name, self.vars());
        assert_eq!(server.addr, self.api);
        server.wait_healthy().await;
        TcpStream::connect(self.web)
            .await
            .expect("website listener not on its configured address");
        server
    }

    fn client(&self) -> Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .timeout_config(
                TimeoutConfig::builder()
                    .operation_timeout(OPERATION_TIMEOUT)
                    .build(),
            )
            .retry_config(RetryConfig::disabled())
            .endpoint_url(format!("http://{}", self.api))
            .region(Region::new(REGION))
            .credentials_provider(Credentials::new(ROOT_KEY, ROOT_SECRET, None, None, "test"))
            .force_path_style(true)
            .build();
        Client::from_conf(config)
    }

    fn web_host(&self) -> String {
        format!("{BUCKET}.{}", self.website_domain)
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

/// Stops `old`, checks the stopped data dir has no row without its blob, and starts again.
async fn restart(site: &Site, old: Mucket, signal: Signal, logs: &Path, name: &str) -> Mucket {
    stop(old, signal).await;
    assert_eq!(violations(&site.data_dir).await, 0);
    site.start(logs, name).await
}

async fn violations(data_dir: &Path) -> u64 {
    let store = Store::open(data_dir, StoreOptions::default()).unwrap();
    store.version_invariant_violations().await.unwrap()
}

fn blob_count(data_dir: &Path) -> usize {
    fn walk(dir: &Path) -> usize {
        std::fs::read_dir(dir).map_or(0, |entries| {
            entries
                .map(|e| e.unwrap())
                .map(|e| {
                    if e.file_type().unwrap().is_dir() {
                        walk(&e.path())
                    } else {
                        1
                    }
                })
                .sum()
        })
    }
    walk(&data_dir.join("blobs"))
}

fn tmp_entries(data_dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(data_dir.join("tmp"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect()
}

fn parse_response(bytes: &[u8]) -> common::Response {
    let head_end = bytes
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("no response head in {:?}", String::from_utf8_lossy(bytes)));
    let head = String::from_utf8_lossy(&bytes[..head_end]).into_owned();
    common::Response {
        status_line: head.lines().next().unwrap_or_default().to_owned(),
        head,
        body: bytes[head_end + 4..].to_vec(),
    }
}

/// Sends `request` on a fresh connection and reads until the server closes it.
async fn exchange(addr: SocketAddr, request: &[u8]) -> common::Response {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request).await.unwrap();
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut bytes))
        .await
        .expect("server did not close the connection")
        .unwrap();
    parse_response(&bytes)
}

/// One request (`head` without its blank line) on a fresh connection, `Connection: close`.
async fn raw(addr: SocketAddr, head: &str) -> common::Response {
    exchange(
        addr,
        format!("{head}\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .await
}

/// Status line, headers without the per-request ones (sorted), body with the request ids
/// replaced.
fn normalized(resp: &common::Response) -> (String, Vec<(String, String)>, Vec<u8>) {
    let mut headers: Vec<(String, String)> = resp
        .head
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_owned()))
        .filter(|(k, _)| !VOLATILE_HEADERS.contains(&k.as_str()))
        .collect();
    headers.sort();
    let mut body = String::from_utf8_lossy(&resp.body).into_owned();
    for (name, placeholder) in [("x-amz-request-id", "RID"), ("x-amz-id-2", "HID")] {
        if let Some(id) = resp.header(name).filter(|id| !id.is_empty()) {
            body = body.replace(id, placeholder);
        }
    }
    (resp.status_line.clone(), headers, body.into_bytes())
}

type Answer = (String, (String, Vec<(String, String)>, Vec<u8>));

async fn answers(site: &Site) -> Vec<Answer> {
    let (api, web, host) = (site.api, site.web, site.web_host());
    let requests: Vec<(&str, SocketAddr, String)> = vec![
        (
            "api preflight",
            api,
            format!(
                "OPTIONS /{BUCKET}/k HTTP/1.1\r\nHost: {api}\r\nOrigin: https://a.example\r\n\
                 Access-Control-Request-Method: PUT\r\nAccess-Control-Request-Headers: content-type"
            ),
        ),
        (
            "api preflight from elsewhere",
            api,
            format!(
                "OPTIONS /{BUCKET}/k HTTP/1.1\r\nHost: {api}\r\nOrigin: https://evil.example\r\n\
                 Access-Control-Request-Method: PUT"
            ),
        ),
        (
            "api get with origin",
            api,
            format!("GET /{BUCKET}/k HTTP/1.1\r\nHost: {api}\r\nOrigin: https://a.example"),
        ),
        (
            "website preflight",
            web,
            format!(
                "OPTIONS /a.txt HTTP/1.1\r\nHost: {host}\r\nOrigin: https://a.example\r\n\
                 Access-Control-Request-Method: GET"
            ),
        ),
        (
            "website index",
            web,
            format!("GET / HTTP/1.1\r\nHost: {host}"),
        ),
        (
            "website directory",
            web,
            format!("GET /docs HTTP/1.1\r\nHost: {host}"),
        ),
        (
            "website object redirect",
            web,
            format!("GET /old HTTP/1.1\r\nHost: {host}"),
        ),
        (
            "website error document",
            web,
            format!("GET /missing HTTP/1.1\r\nHost: {host}"),
        ),
        (
            "website object with origin",
            web,
            format!("GET /a.txt HTTP/1.1\r\nHost: {host}\r\nOrigin: https://a.example"),
        ),
        (
            "website routing rule",
            web,
            format!("GET /rule/x HTTP/1.1\r\nHost: {host}"),
        ),
    ];
    let mut out = Vec::new();
    for (label, addr, head) in requests {
        out.push((label.to_owned(), normalized(&raw(addr, &head).await)));
    }
    let client = site.client();
    let cors = client.get_bucket_cors().bucket(BUCKET).send().await;
    let cors = cors.map(|o| format!("{:?}", o.cors_rules()));
    let website = client.get_bucket_website().bucket(BUCKET).send().await;
    let website = website.map(|o| {
        format!(
            "{:?} {:?} {:?} {:?}",
            o.index_document(),
            o.error_document(),
            o.redirect_all_requests_to(),
            o.routing_rules()
        )
    });
    for (label, text) in [
        ("GetBucketCors", cors.map_err(|e| code(&e))),
        ("GetBucketWebsite", website.map_err(|e| code(&e))),
    ] {
        let text = format!("{text:?}");
        out.push((
            label.to_owned(),
            (String::new(), Vec::new(), text.into_bytes()),
        ));
    }
    out
}

fn find<'a>(answers: &'a [Answer], label: &str) -> &'a (String, Vec<(String, String)>, Vec<u8>) {
    &answers.iter().find(|(l, _)| l == label).unwrap().1
}

fn header<'a>(answer: &'a (String, Vec<(String, String)>, Vec<u8>), name: &str) -> Option<&'a str> {
    answer
        .1
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

fn code<E: ProvideErrorMetadata + std::fmt::Debug>(e: &E) -> String {
    e.code().map_or_else(|| format!("{e:?}"), str::to_owned)
}

fn cors_rule(origin: &str, max_age: i32) -> CorsConfiguration {
    CorsConfiguration::builder()
        .cors_rules(
            CorsRule::builder()
                .allowed_origins(origin)
                .allowed_methods("GET")
                .allowed_methods("PUT")
                .allowed_headers("*")
                .expose_headers("ETag")
                .max_age_seconds(max_age)
                .build()
                .unwrap(),
        )
        .build()
        .unwrap()
}

fn website_config() -> WebsiteConfiguration {
    WebsiteConfiguration::builder()
        .index_document(
            IndexDocument::builder()
                .suffix("index.html")
                .build()
                .unwrap(),
        )
        .error_document(ErrorDocument::builder().key("err.html").build().unwrap())
        .routing_rules(
            RoutingRule::builder()
                .condition(Condition::builder().key_prefix_equals("rule/").build())
                .redirect(
                    Redirect::builder()
                        .replace_key_prefix_with("moved/")
                        .build(),
                )
                .build(),
        )
        .build()
}

async fn put_cors(client: &Client, config: CorsConfiguration) {
    client
        .put_bucket_cors()
        .bucket(BUCKET)
        .cors_configuration(config)
        .send()
        .await
        .unwrap();
}

async fn put_website(client: &Client) {
    client
        .put_bucket_website()
        .bucket(BUCKET)
        .website_configuration(website_config())
        .send()
        .await
        .unwrap();
}

async fn put(client: &Client, key: &str, body: &[u8], redirect: Option<&str>) -> String {
    client
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .content_type("text/html")
        .set_website_redirect_location(redirect.map(str::to_owned))
        .body(ByteStream::from(body.to_vec()))
        .send()
        .await
        .unwrap()
        .e_tag()
        .unwrap()
        .to_owned()
}

async fn public_policy(client: &Client) {
    let policy = format!(
        r#"{{"Version":"2012-10-17","Statement":[
            {{"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:ListBucket"],"Resource":["arn:aws:s3:::{BUCKET}","arn:aws:s3:::{BUCKET}/*"]}},
            {{"Effect":"Allow","Principal":"*","Action":["s3:PutObject","s3:PutObjectTagging"],"Resource":"arn:aws:s3:::{BUCKET}/up/*"}}]}}"#
    );
    client
        .put_bucket_policy()
        .bucket(BUCKET)
        .policy(policy)
        .send()
        .await
        .unwrap();
}

/// Bucket `site`: public read and list, anonymous writes under `up/`, CORS, a website with index,
/// error document and one routing rule, and its pages.
async fn build_site(client: &Client) {
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    public_policy(client).await;
    put_cors(client, cors_rule("https://a.example", 60)).await;
    put_website(client).await;
    put(client, "index.html", b"home page", None).await;
    put(client, "docs/index.html", b"docs page", None).await;
    put(client, "err.html", b"custom error page", None).await;
    put(client, "a.txt", b"hello", None).await;
    put(client, "k", b"api object", None).await;
    put(client, "old", b"", Some("/a.txt")).await;
}

async fn enable_versioning(client: &Client) {
    client
        .put_bucket_versioning()
        .bucket(BUCKET)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send()
        .await
        .unwrap();
}

fn form_field(name: &str, value: &str) -> String {
    format!("--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n")
}

/// An unsigned POST form for `bucket` up to and including the file part's headers, and the bytes
/// after the file; the request's `Content-Length` covers a `file_len`-byte file.
fn post_form(
    api: SocketAddr,
    bucket: &str,
    fields: &[(&str, &str)],
    file_len: usize,
) -> (Vec<u8>, Vec<u8>) {
    let mut prefix: String = fields.iter().map(|(n, v)| form_field(n, v)).collect();
    prefix.push_str(&format!(
        "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\n"
    ));
    let suffix = format!("\r\n--{BOUNDARY}--\r\n");
    let head = format!(
        "POST /{bucket} HTTP/1.1\r\nHost: {api}\r\nConnection: close\r\n\
         Content-Type: multipart/form-data; boundary={BOUNDARY}\r\nContent-Length: {}\r\n\r\n",
        prefix.len() + file_len + suffix.len()
    );
    ((head + &prefix).into_bytes(), suffix.into_bytes())
}

fn post_form_head(api: SocketAddr, bucket: &str, key: &str, file_len: usize) -> Vec<u8> {
    post_form(api, bucket, &[("key", key)], file_len).0
}

async fn post(api: SocketAddr, fields: &[(&str, &str)], file: &[u8]) -> common::Response {
    let (prefix, suffix) = post_form(api, BUCKET, fields, file.len());
    exchange(api, &[prefix, file.to_vec(), suffix].concat()).await
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

async fn get_bytes(client: &Client, key: &str) -> Vec<u8> {
    let out = client
        .get_object()
        .bucket(BUCKET)
        .key(key)
        .send()
        .await
        .unwrap();
    out.body.collect().await.unwrap().to_vec()
}

async fn head_code(client: &Client, key: &str) -> String {
    let err = client
        .head_object()
        .bucket(BUCKET)
        .key(key)
        .send()
        .await
        .expect_err("object present");
    err.raw_response()
        .map(|r| r.status().as_u16().to_string())
        .unwrap_or_else(|| code(&err))
}

async fn wait_refused(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr).await {
            Err(e) if e.kind() == ErrorKind::ConnectionRefused => break,
            Err(e) if e.kind() != ErrorKind::ConnectionReset => panic!("connecting: {e}"),
            _ => {
                assert!(Instant::now() < deadline, "listener still accepting");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

#[track_caller]
fn assert_page(resp: &common::Response, status_line: &str, code: &str) {
    assert_eq!(resp.status_line, status_line, "{}", resp.head);
    assert_eq!(
        resp.header("content-type"),
        Some("text/html; charset=utf-8")
    );
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains(&format!("<li>Code: {code}</li>")), "{body}");
}

#[track_caller]
fn assert_not_enabled(resp: &common::Response) {
    assert_eq!(resp.status_line, "HTTP/1.1 403 Forbidden", "{}", resp.head);
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains(NOT_ENABLED), "{body}");
}

fn preflight(site: &Site) -> String {
    format!(
        "OPTIONS /{BUCKET}/k HTTP/1.1\r\nHost: {}\r\nOrigin: https://a.example\r\n\
         Access-Control-Request-Method: PUT",
        site.api
    )
}

async fn web_configuration_survives_restart(signal: Signal) {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let first = site.start(tmp.path(), "first").await;
    let client = site.client();
    build_site(&client).await;
    let posted = post(site.api, &[("key", "up/posted")], b"posted bytes").await;
    assert_eq!(
        posted.status_line, "HTTP/1.1 204 No Content",
        "{}",
        posted.head
    );
    let posted_etag = posted.header("etag").unwrap().to_owned();

    let before = answers(&site).await;
    let index = find(&before, "website index");
    assert_eq!(index.0, "HTTP/1.1 200 OK");
    assert_eq!(index.2, b"home page");
    let preflight = find(&before, "api preflight");
    assert_eq!(preflight.0, "HTTP/1.1 200 OK");
    assert_eq!(
        header(preflight, "access-control-allow-origin"),
        Some("https://a.example")
    );
    assert_eq!(header(preflight, "access-control-max-age"), Some("60"));
    assert_eq!(
        find(&before, "api preflight from elsewhere").0,
        "HTTP/1.1 403 Forbidden"
    );
    let actual = find(&before, "api get with origin");
    assert_eq!(
        header(actual, "access-control-expose-headers"),
        Some("ETag")
    );
    let redirect = find(&before, "website object redirect");
    assert_eq!(redirect.0, "HTTP/1.1 301 Moved Permanently");
    assert_eq!(header(redirect, "location"), Some("/a.txt"));
    let rule = find(&before, "website routing rule");
    assert_eq!(rule.0, "HTTP/1.1 301 Moved Permanently");
    assert_eq!(
        header(rule, "location"),
        Some(format!("http://{}/moved/x", site.web_host()).as_str())
    );
    let error = find(&before, "website error document");
    assert_eq!(error.0, "HTTP/1.1 404 Not Found");
    assert_eq!(error.2, b"custom error page");
    assert_eq!(find(&before, "website directory").0, "HTTP/1.1 302 Found");
    let web_cors = find(&before, "website object with origin");
    assert_eq!(
        header(web_cors, "access-control-allow-origin"),
        Some("https://a.example")
    );
    assert!(String::from_utf8_lossy(&find(&before, "GetBucketCors").2).starts_with("Ok("));
    assert!(String::from_utf8_lossy(&find(&before, "GetBucketWebsite").2).starts_with("Ok("));
    drop(client);

    let second = restart(&site, first, signal, tmp.path(), "second").await;
    let after = answers(&site).await;
    for ((label, b), (_, a)) in before.iter().zip(&after) {
        assert_eq!(a, b, "{label} changed across the restart");
    }
    assert_eq!(after, before);

    let client = site.client();
    let head = client
        .head_object()
        .bucket(BUCKET)
        .key("up/posted")
        .send()
        .await
        .unwrap();
    assert_eq!(head.e_tag(), Some(posted_etag.as_str()));
    let old = client
        .head_object()
        .bucket(BUCKET)
        .key("old")
        .send()
        .await
        .unwrap();
    assert_eq!(old.website_redirect_location(), Some("/a.txt"));
    drop(client);

    stop(second, Signal::SIGTERM).await;
    assert_eq!(violations(&site.data_dir).await, 0);
}

#[tokio::test]
async fn web_configuration_survives_sigkill() {
    web_configuration_survives_restart(Signal::SIGKILL).await;
}

#[tokio::test]
async fn web_configuration_survives_sigterm() {
    web_configuration_survives_restart(Signal::SIGTERM).await;
}

/// PutBucketCors, PutBucketWebsite, DeleteBucketCors and DeleteBucketWebsite, each acknowledged
/// right before a SIGKILL, hold after the restart.
#[tokio::test]
async fn deleted_configuration_stays_deleted_after_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let host = site.web_host();
    let mut server = site.start(tmp.path(), "start").await;
    let client = site.client();
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    public_policy(&client).await;
    put(&client, "index.html", b"home page", None).await;
    put(&client, "k", b"api object", None).await;
    assert_not_enabled(&raw(site.api, &preflight(&site)).await);

    put_cors(&client, cors_rule("https://a.example", 60)).await;
    let cors = client
        .get_bucket_cors()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    server = restart(&site, server, Signal::SIGKILL, tmp.path(), "after-put-cors").await;
    let after = client
        .get_bucket_cors()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    assert_eq!(after.cors_rules(), cors.cors_rules());
    let allowed = raw(site.api, &preflight(&site)).await;
    assert_eq!(allowed.status_line, "HTTP/1.1 200 OK", "{}", allowed.head);

    put_website(&client).await;
    server = restart(
        &site,
        server,
        Signal::SIGKILL,
        tmp.path(),
        "after-put-website",
    )
    .await;
    let website = client
        .get_bucket_website()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    assert_eq!(website.index_document().unwrap().suffix(), "index.html");
    assert_eq!(website.error_document().unwrap().key(), "err.html");
    assert_eq!(website.routing_rules().len(), 1);
    let index = raw(site.web, &format!("GET / HTTP/1.1\r\nHost: {host}")).await;
    assert_eq!(index.status_line, "HTTP/1.1 200 OK", "{}", index.head);
    assert_eq!(index.body, b"home page");

    client
        .delete_bucket_cors()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    server = restart(
        &site,
        server,
        Signal::SIGKILL,
        tmp.path(),
        "after-delete-cors",
    )
    .await;
    let err = client
        .get_bucket_cors()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&err), "NoSuchCORSConfiguration");
    assert_not_enabled(&raw(site.api, &preflight(&site)).await);
    let index = raw(site.web, &format!("GET / HTTP/1.1\r\nHost: {host}")).await;
    assert_eq!(index.status_line, "HTTP/1.1 200 OK", "{}", index.head);

    client
        .delete_bucket_website()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    server = restart(
        &site,
        server,
        Signal::SIGKILL,
        tmp.path(),
        "after-delete-website",
    )
    .await;
    let err = client
        .get_bucket_website()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&err), "NoSuchWebsiteConfiguration");
    let gone = raw(site.web, &format!("GET / HTTP/1.1\r\nHost: {host}")).await;
    assert_page(
        &gone,
        "HTTP/1.1 404 Not Found",
        "NoSuchWebsiteConfiguration",
    );
    assert_not_enabled(&raw(site.api, &preflight(&site)).await);
    drop(client);
    stop(server, Signal::SIGTERM).await;
}

#[tokio::test]
async fn replaced_configuration_is_old_or_new_after_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let first = site.start(tmp.path(), "first").await;
    let client = site.client();
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    let documents = [
        cors_rule("https://a.example", 60),
        cors_rule("https://b.example", 120),
    ];
    let acked = Arc::new(AtomicUsize::new(0));
    let writer = tokio::spawn({
        let (client, documents, acked) = (client.clone(), documents.clone(), acked.clone());
        async move {
            for i in 0.. {
                let sent = client
                    .put_bucket_cors()
                    .bucket(BUCKET)
                    .cors_configuration(documents[i % 2].clone())
                    .send()
                    .await;
                if sent.is_err() {
                    return i;
                }
                acked.store(i + 1, Ordering::SeqCst);
            }
            unreachable!()
        }
    });
    common::wait_until("20 puts acknowledged", Duration::from_secs(20), || {
        acked.load(Ordering::SeqCst) >= 20
    })
    .await;
    stop(first, Signal::SIGKILL).await;
    let in_flight = tokio::time::timeout(Duration::from_secs(15), writer)
        .await
        .expect("writer still running")
        .unwrap();
    assert_eq!(violations(&site.data_dir).await, 0);
    let second = site.start(tmp.path(), "second").await;

    let stored = client
        .get_bucket_cors()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap();
    let rules = stored.cors_rules();
    let last_acked = documents[(in_flight - 1) % 2].cors_rules();
    let pending = documents[in_flight % 2].cors_rules();
    assert!(
        rules == last_acked || rules == pending,
        "after {in_flight} acknowledged puts: {rules:?}"
    );
    drop(client);
    stop(second, Signal::SIGTERM).await;
}

/// An acknowledged POST upload to a versioned bucket survives a SIGKILL with its bytes, metadata,
/// redirect location, tags and version id.
#[tokio::test]
async fn acknowledged_post_survives_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let first = site.start(tmp.path(), "first").await;
    let client = site.client();
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    public_policy(&client).await;
    enable_versioning(&client).await;
    let file = pattern(3 * MIB + 17, 5);
    let posted = post(
        site.api,
        &[
            ("key", "up/form"),
            ("Content-Type", "text/x-form"),
            ("x-amz-meta-color", "blue"),
            ("x-amz-website-redirect-location", "/elsewhere"),
            (
                "tagging",
                "<Tagging><TagSet><Tag><Key>t</Key><Value>v</Value></Tag></TagSet></Tagging>",
            ),
        ],
        &file,
    )
    .await;
    assert_eq!(
        posted.status_line, "HTTP/1.1 204 No Content",
        "{}",
        posted.head
    );
    let version = posted.header("x-amz-version-id").unwrap().to_owned();
    let etag = posted.header("etag").unwrap().to_owned();

    let second = restart(&site, first, Signal::SIGKILL, tmp.path(), "second").await;
    let head = client
        .head_object()
        .bucket(BUCKET)
        .key("up/form")
        .send()
        .await
        .unwrap();
    assert_eq!(head.version_id(), Some(version.as_str()));
    assert_eq!(head.e_tag(), Some(etag.as_str()));
    assert_eq!(head.content_type(), Some("text/x-form"));
    assert_eq!(head.website_redirect_location(), Some("/elsewhere"));
    assert_eq!(
        head.metadata()
            .and_then(|m| m.get("color"))
            .map(String::as_str),
        Some("blue")
    );
    let tags = client
        .get_object_tagging()
        .bucket(BUCKET)
        .key("up/form")
        .send()
        .await
        .unwrap();
    let tags: Vec<_> = tags
        .tag_set()
        .iter()
        .map(|t| (t.key(), t.value()))
        .collect();
    assert_eq!(tags, [("t", "v")]);
    assert_eq!(get_bytes(&client, "up/form").await, file);
    drop(client);
    stop(second, Signal::SIGTERM).await;
    assert_eq!(violations(&site.data_dir).await, 0);
}

#[tokio::test]
async fn post_killed_mid_file_leaves_no_object() {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let first = site.start(tmp.path(), "first").await;
    let client = site.client();
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    public_policy(&client).await;
    enable_versioning(&client).await;
    let previous = pattern(MIB, 1);
    let posted = post(site.api, &[("key", "up/big")], &previous).await;
    assert_eq!(
        posted.status_line, "HTTP/1.1 204 No Content",
        "{}",
        posted.head
    );
    let previous_version = posted.header("x-amz-version-id").unwrap().to_owned();
    let blobs = blob_count(&site.data_dir);

    let mut stream = TcpStream::connect(site.api).await.unwrap();
    stream
        .write_all(&post_form_head(site.api, BUCKET, "up/big", 64 * MIB))
        .await
        .unwrap();
    for chunk in pattern(8 * MIB, 9).chunks(256 * 1024) {
        stream.write_all(chunk).await.unwrap();
    }
    common::wait_until("tmp data present", Duration::from_secs(10), || {
        common::has_tmp_data(&site.data_dir)
    })
    .await;

    stop(first, Signal::SIGKILL).await;
    drop(stream);
    assert!(common::has_tmp_data(&site.data_dir));
    assert_eq!(blob_count(&site.data_dir), blobs);
    assert_eq!(violations(&site.data_dir).await, 0);
    let second = site.start(tmp.path(), "second").await;
    assert_eq!(tmp_entries(&site.data_dir), Vec::<PathBuf>::new());
    assert_eq!(blob_count(&site.data_dir), blobs);
    let head = client
        .head_object()
        .bucket(BUCKET)
        .key("up/big")
        .send()
        .await
        .unwrap();
    assert_eq!(head.version_id(), Some(previous_version.as_str()));
    let versions = client
        .list_object_versions()
        .bucket(BUCKET)
        .prefix("up/")
        .send()
        .await
        .unwrap();
    assert_eq!(versions.versions().len(), 1);
    assert!(versions.delete_markers().is_empty());
    assert_eq!(get_bytes(&client, "up/big").await, previous);
    drop(client);
    stop(second, Signal::SIGTERM).await;
    assert_eq!(violations(&site.data_dir).await, 0);
}

#[tokio::test]
async fn post_aborted_by_the_client_leaves_no_object() {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let server = site.start(tmp.path(), "server").await;
    let client = site.client();
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    public_policy(&client).await;

    let mut stream = TcpStream::connect(site.api).await.unwrap();
    stream
        .write_all(&post_form_head(site.api, BUCKET, "up/big", 64 * MIB))
        .await
        .unwrap();
    for chunk in pattern(8 * MIB, 9).chunks(256 * 1024) {
        stream.write_all(chunk).await.unwrap();
    }
    common::wait_until("tmp data present", Duration::from_secs(10), || {
        common::has_tmp_data(&site.data_dir)
    })
    .await;
    drop(stream);
    common::wait_until("tmp emptied", Duration::from_secs(2), || {
        tmp_entries(&site.data_dir).is_empty()
    })
    .await;
    assert_eq!(head_code(&client, "up/big").await, "404");
    assert_eq!(blob_count(&site.data_dir), 0);

    let file = pattern(2 * MIB, 3);
    let posted = post(site.api, &[("key", "up/big")], &file).await;
    assert_eq!(
        posted.status_line, "HTTP/1.1 204 No Content",
        "{}",
        posted.head
    );
    assert_eq!(get_bytes(&client, "up/big").await, file);
    drop(client);
    stop(server, Signal::SIGTERM).await;
    assert_eq!(violations(&site.data_dir).await, 0);
}

#[tokio::test]
async fn website_drains_on_sigterm() {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let mut server = site.start(tmp.path(), "server").await;
    let client = site.client();
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    public_policy(&client).await;
    put_website(&client).await;
    let body = pattern(32 * MIB, 7);
    client
        .put_object()
        .bucket(BUCKET)
        .key("big")
        .body(ByteStream::from(body.clone()))
        .send()
        .await
        .unwrap();
    drop(client);

    let mut download = TcpStream::connect(site.web).await.unwrap();
    download
        .write_all(format!("GET /big HTTP/1.1\r\nHost: {}\r\n\r\n", site.web_host()).as_bytes())
        .await
        .unwrap();
    let mut received = Vec::new();
    let mut chunk = vec![0u8; MIB];
    let head_end = loop {
        if let Some(pos) = received.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = download.read(&mut chunk).await.unwrap();
        assert!(n > 0, "connection closed before the response head");
        received.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&received[..head_end]).into_owned();
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");

    let stopped_at = Instant::now();
    server.signal(Signal::SIGTERM);
    wait_refused(site.web).await;
    wait_refused(site.api).await;
    let mut got = received.split_off(head_end);
    let mut pace = tokio::time::interval(Duration::from_millis(50));
    while got.len() < body.len() {
        pace.tick().await;
        let mut taken = 0;
        while taken < MIB && got.len() < body.len() {
            let n = tokio::time::timeout(Duration::from_secs(10), download.read(&mut chunk))
                .await
                .expect("download stalled")
                .unwrap();
            assert!(n > 0, "connection closed after {} bytes", got.len());
            got.extend_from_slice(&chunk[..n]);
            taken += n;
        }
    }
    assert!(got == body, "downloaded bytes differ");
    let status = server.wait_exit(Duration::from_secs(35)).await;
    assert_eq!(status.code(), Some(0), "{}", server.stderr());
    assert!(stopped_at.elapsed() < Duration::from_secs(35));
}

#[tokio::test]
async fn website_domain_comes_from_the_current_start() {
    let tmp = tempfile::tempdir().unwrap();
    let mut site = Site::new(tmp.path().join("data"));
    site.website_domain = "one.test".to_owned();
    let first = site.start(tmp.path(), "first").await;
    let client = site.client();
    build_site(&client).await;
    drop(client);
    let one = raw(
        site.web,
        &format!("GET / HTTP/1.1\r\nHost: {BUCKET}.one.test"),
    )
    .await;
    assert_eq!(one.status_line, "HTTP/1.1 200 OK", "{}", one.head);

    stop(first, Signal::SIGTERM).await;
    site.website_domain = "two.test".to_owned();
    let second = site.start(tmp.path(), "second").await;
    let two = raw(
        site.web,
        &format!("GET / HTTP/1.1\r\nHost: {BUCKET}.two.test"),
    )
    .await;
    assert_eq!(two.status_line, "HTTP/1.1 200 OK", "{}", two.head);
    assert_eq!(two.body, b"home page");
    let stale = raw(
        site.web,
        &format!("GET / HTTP/1.1\r\nHost: {BUCKET}.one.test"),
    )
    .await;
    assert_page(&stale, "HTTP/1.1 404 Not Found", "NoSuchBucket");
    assert!(
        String::from_utf8_lossy(&stale.body)
            .contains(&format!("<li>BucketName: {BUCKET}.one.test</li>")),
        "{}",
        String::from_utf8_lossy(&stale.body)
    );
    for host in [
        format!("{BUCKET}.two.test"),
        format!("{BUCKET}.two.test:8080"),
    ] {
        let rule = raw(site.web, &format!("GET /rule/x HTTP/1.1\r\nHost: {host}")).await;
        assert_eq!(
            rule.status_line, "HTTP/1.1 301 Moved Permanently",
            "{}",
            rule.head
        );
        assert_eq!(
            rule.header("location"),
            Some(format!("http://{host}/moved/x").as_str())
        );
    }
    stop(second, Signal::SIGTERM).await;
}

/// Unparseable stored CORS and website documents after a restart: the website answers 500, CORS
/// behaves as if absent, the API and the server keep working, and a new Put repairs both.
#[tokio::test]
async fn corrupt_stored_documents_after_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let host = site.web_host();
    let first = site.start(tmp.path(), "first").await;
    let client = site.client();
    build_site(&client).await;
    stop(first, Signal::SIGTERM).await;
    {
        let store = Store::open(&site.data_dir, StoreOptions::default()).unwrap();
        let bucket = store.get_bucket(BUCKET).await.unwrap();
        store
            .set_bucket_cors(&bucket, Some("{not json".to_owned()))
            .await
            .unwrap();
        store
            .set_bucket_website(&bucket, Some("[1,2".to_owned()))
            .await
            .unwrap();
    }

    let mut second = site.start(tmp.path(), "second").await;
    for path in ["/", "/a.txt", "/old", "/rule/x"] {
        let page = raw(site.web, &format!("GET {path} HTTP/1.1\r\nHost: {host}")).await;
        assert_page(&page, "HTTP/1.1 500 Internal Server Error", "InternalError");
    }
    second
        .wait_for_log(
            "stored website configuration does not parse",
            Duration::from_secs(5),
        )
        .await;
    assert_not_enabled(&raw(site.api, &preflight(&site)).await);
    let web_preflight = raw(
        site.web,
        &format!(
            "OPTIONS /a.txt HTTP/1.1\r\nHost: {host}\r\nOrigin: https://a.example\r\n\
             Access-Control-Request-Method: GET"
        ),
    )
    .await;
    assert_not_enabled(&web_preflight);
    let actual = raw(
        site.api,
        &format!(
            "GET /{BUCKET}/k HTTP/1.1\r\nHost: {}\r\nOrigin: https://a.example",
            site.api
        ),
    )
    .await;
    assert_eq!(actual.status_line, "HTTP/1.1 200 OK", "{}", actual.head);
    assert_eq!(actual.body, b"api object");
    for line in actual.head.lines() {
        let lower = line.to_ascii_lowercase();
        assert!(
            !lower.starts_with("access-control-") && !lower.starts_with("vary:"),
            "{}",
            actual.head
        );
    }
    assert!(common::health_ok(site.api).await);
    assert_eq!(get_bytes(&client, "a.txt").await, b"hello");
    let cors = client
        .get_bucket_cors()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap_err();
    let website = client
        .get_bucket_website()
        .bucket(BUCKET)
        .send()
        .await
        .unwrap_err();
    assert_eq!(
        (code(&cors), code(&website)),
        ("InternalError".to_owned(), "InternalError".to_owned())
    );

    put_cors(&client, cors_rule("https://a.example", 60)).await;
    put_website(&client).await;
    let index = raw(site.web, &format!("GET / HTTP/1.1\r\nHost: {host}")).await;
    assert_eq!(index.status_line, "HTTP/1.1 200 OK", "{}", index.head);
    let allowed = raw(site.api, &preflight(&site)).await;
    assert_eq!(allowed.status_line, "HTTP/1.1 200 OK", "{}", allowed.head);
    drop(client);
    stop(second, Signal::SIGTERM).await;
}

async fn put_encryption(client: &Client, bucket: &str, bucket_key: bool) {
    let rule = ServerSideEncryptionRule::builder()
        .apply_server_side_encryption_by_default(
            ServerSideEncryptionByDefault::builder()
                .sse_algorithm(ServerSideEncryption::Aes256)
                .build()
                .unwrap(),
        )
        .bucket_key_enabled(bucket_key)
        .build();
    client
        .put_bucket_encryption()
        .bucket(bucket)
        .server_side_encryption_configuration(
            ServerSideEncryptionConfiguration::builder()
                .rules(rule)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
}

async fn bucket_key_enabled(client: &Client, bucket: &str) -> Option<bool> {
    let out = client
        .get_bucket_encryption()
        .bucket(bucket)
        .send()
        .await
        .unwrap();
    let rules = out.server_side_encryption_configuration().unwrap().rules();
    assert_eq!(rules.len(), 1);
    assert_eq!(
        rules[0]
            .apply_server_side_encryption_by_default()
            .map(|d| d.sse_algorithm()),
        Some(&ServerSideEncryption::Aes256)
    );
    rules[0].bucket_key_enabled()
}

/// A PutBucketEncryption on `enc-a` and a Put then DeleteBucketEncryption on `enc-b`, each acknowledged
/// right before a SIGKILL, hold after the restart.
#[tokio::test]
async fn bucket_encryption_survives_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let site = Site::new(tmp.path().join("data"));
    let server = site.start(tmp.path(), "start").await;
    let client = site.client();
    for bucket in ["enc-a", "enc-b"] {
        client.create_bucket().bucket(bucket).send().await.unwrap();
    }
    put_encryption(&client, "enc-a", true).await;
    put_encryption(&client, "enc-b", true).await;
    client
        .delete_bucket_encryption()
        .bucket("enc-b")
        .send()
        .await
        .unwrap();
    let server = restart(&site, server, Signal::SIGKILL, tmp.path(), "after-kill").await;
    assert_eq!(bucket_key_enabled(&client, "enc-a").await, Some(true));
    assert_eq!(bucket_key_enabled(&client, "enc-b").await, Some(false));
    drop(client);
    stop(server, Signal::SIGTERM).await;
}
