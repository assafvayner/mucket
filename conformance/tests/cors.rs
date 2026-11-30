use std::future::Future;

use aws_sdk_s3::types::{CorsConfiguration, CorsRule};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawClient, RawResponse, Target, case, put, random_bucket_name};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

const NO_CONFIG_MESSAGE: &str = "The CORS configuration does not exist";

fn cors_rule(origins: &[&str], methods: &[&str], headers: &[&str]) -> CorsRule {
    let mut rule = CorsRule::builder();
    for origin in origins {
        rule = rule.allowed_origins(*origin);
    }
    for method in methods {
        rule = rule.allowed_methods(*method);
    }
    for header in headers {
        rule = rule.allowed_headers(*header);
    }
    rule.build().expect("cors rule")
}

async fn put_cors(t: &Target, bucket: &str, rules: Vec<CorsRule>) {
    let config = CorsConfiguration::builder()
        .set_cors_rules(Some(rules))
        .build()
        .expect("cors configuration");
    t.eventually("PutBucketCors", || {
        t.client
            .put_bucket_cors()
            .bucket(bucket)
            .cors_configuration(config.clone())
            .send()
    })
    .await;
}

async fn get_cors_rules(t: &Target, bucket: &str) -> Vec<CorsRule> {
    t.eventually("GetBucketCors", || {
        t.client.get_bucket_cors().bucket(bucket).send()
    })
    .await
    .cors_rules()
    .to_vec()
}

/// `get_cors_rules` read again until the rules are `expected` (AWS can answer with the
/// configuration a put replaced for a while); the last read either way. One read on Mucket.
async fn get_cors_rules_until(t: &Target, bucket: &str, expected: &[CorsRule]) -> Vec<CorsRule> {
    let read = t
        .settle(|| async {
            let rules = get_cors_rules(t, bucket).await;
            if rules == expected {
                Ok(rules)
            } else {
                Err(rules)
            }
        })
        .await;
    match read {
        Ok(rules) | Err(rules) => rules,
    }
}

/// `get_cors_rules_until` through `Target::settle_change`, for a configuration that replaced
/// another: AWS served the replaced one for more than 60 s in runs 2 and 3.
async fn get_cors_rules_after_change(
    t: &Target,
    bucket: &str,
    expected: &[CorsRule],
) -> Vec<CorsRule> {
    let read = t
        .settle_change(|| async {
            let rules = get_cors_rules(t, bucket).await;
            if rules == expected {
                Ok(rules)
            } else {
                Err(rules)
            }
        })
        .await;
    match read {
        Ok(rules) | Err(rules) => rules,
    }
}

fn cors_xml(rules: &str) -> String {
    format!(
        r#"<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{rules}</CORSConfiguration>"#
    )
}

fn rule_xml(origin: &str, method: &str, header: Option<&str>) -> String {
    let header = header
        .map(|h| format!("<AllowedHeader>{h}</AllowedHeader>"))
        .unwrap_or_default();
    format!(
        "<CORSRule><AllowedOrigin>{origin}</AllowedOrigin><AllowedMethod>{method}</AllowedMethod>{header}</CORSRule>"
    )
}

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

fn crc32_of(body: &str) -> String {
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-checksum-crc32", "AAAAAA==".parse().unwrap());
    digest_body(&headers, body.as_bytes())
        .checksum
        .expect("crc32 digest")
        .1
}

async fn put_raw(
    raw: &RawClient,
    bucket: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> RawResponse {
    let mut req = raw.request(Method::PUT, &format!("/{bucket}?cors"));
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.body(body.to_owned()).send().await
}

async fn put_with_md5(t: &Target, bucket: &str, body: &str) -> RawResponse {
    put_raw(
        &t.raw(),
        bucket,
        body,
        &[("content-md5", &content_md5(body))],
    )
    .await
}

async fn get_raw(raw: &RawClient, bucket: &str) -> RawResponse {
    raw.request(Method::GET, &format!("/{bucket}?cors"))
        .send()
        .await
}

async fn delete_raw(raw: &RawClient, bucket: &str) -> RawResponse {
    raw.request(Method::DELETE, &format!("/{bucket}?cors"))
        .send()
        .await
}

/// `send` until its answer carries `code` (one attempt on Mucket); the last answer otherwise.
async fn until_code<F, Fut>(t: &Target, mut send: F, code: &str) -> RawResponse
where
    F: FnMut() -> Fut,
    Fut: Future<Output = RawResponse>,
{
    let result = t
        .settle(|| {
            let fut = send();
            async move {
                let resp = fut.await;
                if resp.error_code().as_deref() == Some(code) {
                    Ok(resp)
                } else {
                    Err(resp)
                }
            }
        })
        .await;
    match result {
        Ok(resp) | Err(resp) => resp,
    }
}

#[track_caller]
fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, what: &str) {
    assert_eq!(resp.status, status, "{what}: {:?}", resp.body);
    assert_eq!(resp.error_code().as_deref(), Some(code), "{what}");
}

#[track_caller]
fn assert_no_config(resp: &RawResponse, what: &str) {
    assert_error(resp, StatusCode::NOT_FOUND, "NoSuchCORSConfiguration", what);
    assert_eq!(
        resp.error_field("Message").as_deref(),
        Some(NO_CONFIG_MESSAGE),
        "{what}"
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketCors.html
#[tokio::test]
async fn put_get_delete_bucket_cors() {
    let t = case("put_get_delete_bucket_cors").await;
    let bucket = t.fresh_bucket().await;
    let raw = t.raw();
    let fresh_get = get_raw(&raw, &bucket).await;
    let fresh_delete = delete_raw(&raw, &bucket).await;
    let first = CorsRule::builder()
        .id("r1")
        .allowed_origins("https://a.example")
        .allowed_methods("GET")
        .allowed_methods("PUT")
        .allowed_headers("x-AMZ-Meta-A")
        .expose_headers("ETag")
        .max_age_seconds(3000)
        .build()
        .unwrap();
    let second = cors_rule(&["*"], &["GET"], &[]);
    put_cors(&t, &bucket, vec![first.clone(), second.clone()]).await;
    let two = get_cors_rules_until(&t, &bucket, &[first.clone(), second.clone()]).await;
    let other = cors_xml(&rule_xml("https://b.example", "HEAD", None));
    let replaced = put_with_md5(&t, &bucket, &other).await;
    let one = get_cors_rules_after_change(
        &t,
        &bucket,
        &[cors_rule(&["https://b.example"], &["HEAD"], &[])],
    )
    .await;
    let deleted = delete_raw(&raw, &bucket).await;
    let after_delete = until_code(&t, || get_raw(&raw, &bucket), "NoSuchCORSConfiguration").await;
    t.destroy_bucket(&bucket).await;

    assert_no_config(&fresh_get, "fresh bucket");
    assert_eq!(
        fresh_delete.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        fresh_delete.body
    );
    assert_eq!(two, vec![first, second]);
    assert!(two[1].allowed_headers.is_none());
    assert!(two[1].expose_headers.is_none());
    assert!(two[1].id.is_none());
    assert!(two[1].max_age_seconds.is_none());
    assert_eq!(replaced.status, StatusCode::OK, "{:?}", replaced.body);
    assert!(replaced.body.is_empty(), "{:?}", replaced.body);
    assert_eq!(one, vec![cors_rule(&["https://b.example"], &["HEAD"], &[])]);
    assert_eq!(deleted.status, StatusCode::NO_CONTENT, "{:?}", deleted.body);
    assert_no_config(&after_delete, "after delete");
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
// unverified: the codes for an origin or header with two wildcards and for 101 rules
#[tokio::test]
async fn put_bucket_cors_validation() {
    let t = case("put_bucket_cors_validation").await;
    let bucket = t.fresh_bucket().await;
    let hundred_one: String = (0..101)
        .map(|i| rule_xml(&format!("https://{i}.example"), "GET", None))
        .collect();
    let rows = [
        (
            "PATCH",
            cors_xml(&rule_xml("*", "PATCH", None)),
            "InvalidRequest",
        ),
        ("empty", cors_xml(""), "MalformedXML"),
        (
            "origin wildcards",
            cors_xml(&rule_xml("http://*.a.*", "GET", None)),
            "InvalidRequest",
        ),
        (
            "header wildcards",
            cors_xml(&rule_xml("*", "GET", Some("x-*-*"))),
            "InvalidRequest",
        ),
        ("101 rules", cors_xml(&hundred_one), ""),
        ("not xml", "not xml".to_owned(), "MalformedXML"),
    ];
    let mut results = Vec::new();
    for (what, body, code) in rows {
        results.push((what, put_with_md5(&t, &bucket, &body).await, code));
    }
    let stored = get_raw(&t.raw(), &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (what, resp, code) in &results {
        assert_eq!(
            resp.status,
            StatusCode::BAD_REQUEST,
            "{what}: {:?}",
            resp.body
        );
        if !code.is_empty() {
            assert_eq!(resp.error_code().as_deref(), Some(*code), "{what}");
        }
    }
    assert_eq!(
        results[0].1.error_field("Message").as_deref(),
        Some("Found unsupported HTTP method in CORS config. Unsupported method is PATCH")
    );
    assert_no_config(&stored, "after the refused puts");
}

// unverified: InvalidRequest when neither Content-MD5 nor a checksum header is sent
#[tokio::test]
async fn put_bucket_cors_integrity_header() {
    let t = case("put_bucket_cors_integrity_header").await;
    let bucket = t.fresh_bucket().await;
    let raw = t.raw();
    let body = cors_xml(&rule_xml("*", "GET", None));
    let missing = put_raw(&raw, &bucket, &body, &[]).await;
    let missing_get = get_raw(&raw, &bucket).await;
    let wrong = put_raw(
        &raw,
        &bucket,
        &body,
        &[("content-md5", &BASE64.encode([0u8; 16]))],
    )
    .await;
    let right = put_with_md5(&t, &bucket, &body).await;
    let crc = put_raw(
        &raw,
        &bucket,
        &body,
        &[("x-amz-checksum-crc32", &crc32_of(&body))],
    )
    .await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &missing,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "no digest",
    );
    assert_no_config(&missing_get, "after the refused put");
    assert_error(
        &wrong,
        StatusCode::BAD_REQUEST,
        "BadDigest",
        "wrong Content-MD5",
    );
    assert_eq!(right.status, StatusCode::OK, "{:?}", right.body);
    assert_eq!(crc.status, StatusCode::OK, "{:?}", crc.body);
}

// unverified: a missing bucket answers NoSuchBucket on the three operations; an IAM user needs s3:GetBucketCORS for Get and s3:PutBucketCORS for Put and Delete
#[tokio::test]
async fn bucket_cors_errors() {
    let t = case("bucket_cors_errors").await;
    let bucket = t.fresh_bucket().await;
    let missing = random_bucket_name();
    let body = cors_xml(&rule_xml("*", "GET", None));
    let md5 = content_md5(&body);
    let root = t.raw();
    let missing_put = put_raw(&root, &missing, &body, &[("content-md5", &md5)]).await;
    let missing_get = get_raw(&root, &missing).await;
    let missing_delete = delete_raw(&root, &missing).await;
    let user = t.fresh_user().await;
    let reader = t
        .user_with_policy(Some(&format!(
            r#"{{"Effect":"Allow","Action":"s3:GetBucketCORS","Resource":"arn:aws:s3:::{bucket}"}}"#
        )))
        .await;
    let raw = t.raw_as(&user.creds);
    let denied_get = until_code(&t, || get_raw(&raw, &bucket), "AccessDenied").await;
    let denied_put = put_raw(&raw, &bucket, &body, &[("content-md5", &md5)]).await;
    let denied_delete = delete_raw(&raw, &bucket).await;
    let reader_raw = t.raw_as(&reader.creds);
    let allowed_get = until_code(
        &t,
        || get_raw(&reader_raw, &bucket),
        "NoSuchCORSConfiguration",
    )
    .await;
    let still_denied_put = put_raw(&reader_raw, &bucket, &body, &[("content-md5", &md5)]).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&reader.name).await;

    for (what, resp) in [
        ("PutBucketCors", &missing_put),
        ("GetBucketCors", &missing_get),
        ("DeleteBucketCors", &missing_delete),
    ] {
        assert_error(resp, StatusCode::NOT_FOUND, "NoSuchBucket", what);
    }
    for (what, resp) in [
        ("GetBucketCors", &denied_get),
        ("PutBucketCors", &denied_put),
        ("DeleteBucketCors", &denied_delete),
        ("PutBucketCors with s3:GetBucketCORS", &still_denied_put),
    ] {
        assert_error(resp, StatusCode::FORBIDDEN, "AccessDenied", what);
    }
    assert_no_config(&allowed_get, "with s3:GetBucketCORS");
}

// unverified: a 100-rule configuration of about 50 KB is stored and returned whole
#[tokio::test]
async fn put_bucket_cors_hundred_rules() {
    let t = case("put_bucket_cors_hundred_rules").await;
    let bucket = t.fresh_bucket().await;
    let rules: Vec<CorsRule> = (0..100)
        .map(|i| {
            CorsRule::builder()
                .id(format!("{i:03}-{}", "i".repeat(200)))
                .allowed_origins(format!("https://{i}.example"))
                .allowed_origins("https://*.example.org")
                .allowed_methods("GET")
                .allowed_methods("PUT")
                .allowed_headers("x-amz-meta-*")
                .expose_headers("ETag")
                .max_age_seconds(i)
                .build()
                .unwrap()
        })
        .collect();
    put_cors(&t, &bucket, rules.clone()).await;
    let stored = get_cors_rules(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(stored, rules);
}

async fn get_website_raw(raw: &RawClient, bucket: &str) -> RawResponse {
    raw.request(Method::GET, &format!("/{bucket}?website"))
        .send()
        .await
}

#[track_caller]
fn assert_no_website(resp: &RawResponse) {
    assert_error(
        resp,
        StatusCode::NOT_FOUND,
        "NoSuchWebsiteConfiguration",
        "GetBucketWebsite",
    );
    assert_eq!(
        resp.error_field("Message").as_deref(),
        Some("The specified bucket does not have a website configuration")
    );
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
#[tokio::test]
async fn cors_error_has_bucket_name() {
    let t = case("cors_error_has_bucket_name").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let resp = get_raw(&t.raw(), &bucket).await;
    let website = get_website_raw(&t.raw(), &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_no_config(&resp, "fresh bucket");
    assert_eq!(
        resp.error_field("BucketName").as_deref(),
        Some(bucket.as_str())
    );
    assert_no_website(&website);
    assert_eq!(
        website.error_field("BucketName").as_deref(),
        Some(bucket.as_str())
    );
}

#[tokio::test]
async fn cors_error_has_bucket_name_current_behavior() {
    let t = case("cors_error_has_bucket_name_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let resp = get_raw(&t.raw(), &bucket).await;
    let website = get_website_raw(&t.raw(), &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_no_config(&resp, "fresh bucket");
    assert_eq!(resp.error_field("BucketName"), None);
    assert_no_website(&website);
    assert_eq!(website.error_field("BucketName"), None);
}

const NOT_ALLOWED_PREFIX: &str = "CORSResponse: This CORS request is not allowed.";

async fn options(t: &Target, path: &str, headers: &[(&str, &str)]) -> RawResponse {
    let mut req = t.raw().request(Method::OPTIONS, path).unsigned();
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.send().await
}

fn has_cors_headers(resp: &RawResponse) -> bool {
    resp.headers
        .keys()
        .any(|name| name.as_str().starts_with("access-control-"))
}

#[track_caller]
fn assert_ids(resp: &RawResponse, what: &str) {
    assert!(resp.header("x-amz-request-id").is_some(), "{what}");
    assert!(resp.header("x-amz-id-2").is_some(), "{what}");
}

#[track_caller]
fn assert_forbidden(resp: &RawResponse, message: &str, method: &str, resource: &str, what: &str) {
    assert_error(resp, StatusCode::FORBIDDEN, "AccessForbidden", what);
    let got = resp.error_field("Message").unwrap_or_default();
    assert!(got.starts_with(message), "{what}: {got}");
    assert_eq!(
        resp.error_field("Method").as_deref(),
        Some(method),
        "{what}"
    );
    assert_eq!(
        resp.error_field("ResourceType").as_deref(),
        Some(resource),
        "{what}"
    );
    assert!(!has_cors_headers(resp), "{what}: {:?}", resp.headers);
    assert_ids(resp, what);
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
#[tokio::test]
async fn preflight_allowed() {
    let t = case("preflight_allowed").await;
    let bucket = t.fresh_bucket().await;
    let rule = CorsRule::builder()
        .allowed_origins("https://a.example")
        .allowed_origins("http://*.b.example")
        .allowed_methods("GET")
        .allowed_methods("PUT")
        .allowed_headers("content-type")
        .allowed_headers("x-amz-*")
        .expose_headers("ETag")
        .expose_headers("x-amz-request-id")
        .max_age_seconds(600)
        .build()
        .unwrap();
    put_cors(&t, &bucket, vec![rule]).await;
    let key = format!("/{bucket}/k");
    let full = || {
        options(
            &t,
            &key,
            &[
                ("origin", "https://a.example"),
                ("access-control-request-method", "PUT"),
                ("access-control-request-headers", "Content-Type, X-AMZ-Date"),
            ],
        )
    };
    let allowed = t
        .settle(|| async {
            let resp = full().await;
            if resp.status == StatusCode::OK {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    let pattern = options(
        &t,
        &key,
        &[
            ("origin", "http://x.b.example"),
            ("access-control-request-method", "GET"),
        ],
    )
    .await;
    let bucket_url = options(
        &t,
        &format!("/{bucket}"),
        &[
            ("origin", "https://a.example"),
            ("access-control-request-method", "GET"),
        ],
    )
    .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(allowed.status, StatusCode::OK, "{:?}", allowed.body);
    assert!(allowed.body.is_empty(), "{:?}", allowed.body);
    for (name, value) in [
        ("access-control-allow-origin", "https://a.example"),
        ("access-control-allow-methods", "GET, PUT"),
        ("access-control-allow-headers", "content-type, x-amz-date"),
        ("access-control-expose-headers", "ETag, x-amz-request-id"),
        ("access-control-max-age", "600"),
        ("access-control-allow-credentials", "true"),
    ] {
        assert_eq!(allowed.header(name), Some(value), "{name}");
    }
    let vary = allowed.header("vary").unwrap_or_default();
    assert!(
        vary.contains("Origin, Access-Control-Request-Headers, Access-Control-Request-Method"),
        "{vary}"
    );
    assert_ids(&allowed, "allowed");

    assert_eq!(pattern.status, StatusCode::OK, "{:?}", pattern.body);
    assert_eq!(
        pattern.header("access-control-allow-origin"),
        Some("http://x.b.example")
    );
    assert!(pattern.header("access-control-allow-headers").is_none());
    assert_eq!(bucket_url.status, StatusCode::OK, "{:?}", bucket_url.body);
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
#[tokio::test]
async fn preflight_wildcard_origin() {
    let t = case("preflight_wildcard_origin").await;
    let bucket = t.fresh_bucket().await;
    put_cors(&t, &bucket, vec![cors_rule(&["*"], &["GET"], &[])]).await;
    let key = format!("/{bucket}/k");
    let ask = [
        ("origin", "https://any.example"),
        ("access-control-request-method", "GET"),
    ];
    let allowed = t
        .settle(|| async {
            let resp = options(&t, &key, &ask).await;
            if resp.status == StatusCode::OK {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    let custom = options(
        &t,
        &key,
        &[
            ("origin", "https://any.example"),
            ("access-control-request-method", "GET"),
            ("access-control-request-headers", "x-custom"),
        ],
    )
    .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(allowed.status, StatusCode::OK, "{:?}", allowed.body);
    assert_eq!(allowed.header("access-control-allow-origin"), Some("*"));
    assert_eq!(allowed.header("access-control-allow-methods"), Some("GET"));
    for absent in [
        "access-control-allow-credentials",
        "access-control-max-age",
        "access-control-expose-headers",
        "access-control-allow-headers",
    ] {
        assert!(allowed.header(absent).is_none(), "{absent}");
    }
    assert_forbidden(&custom, NOT_ALLOWED_PREFIX, "GET", "OBJECT", "x-custom");
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
// source: observed on AWS 2026-11-30 run 2 (403 AccessForbidden: a missing bucket's preflight echoes Method PUT)
#[tokio::test]
async fn preflight_failures() {
    let t = case("preflight_failures").await;
    let bucket = t.fresh_bucket().await;
    let key = format!("/{bucket}/k");
    let put = [
        ("origin", "https://a.example"),
        ("access-control-request-method", "PUT"),
    ];
    let not_enabled = options(&t, &key, &put).await;
    put_cors(
        &t,
        &bucket,
        vec![cors_rule(&["https://a.example"], &["GET"], &[])],
    )
    .await;
    let evil = t
        .settle(|| async {
            let resp = options(
                &t,
                &key,
                &[
                    ("origin", "https://evil.example"),
                    ("access-control-request-method", "GET"),
                ],
            )
            .await;
            let message = resp.error_field("Message").unwrap_or_default();
            if message.starts_with(NOT_ALLOWED_PREFIX) {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    let delete = options(
        &t,
        &key,
        &[
            ("origin", "https://a.example"),
            ("access-control-request-method", "DELETE"),
        ],
    )
    .await;
    let no_origin = options(&t, &key, &[("access-control-request-method", "GET")]).await;
    let missing = options(&t, &format!("/{}/k", random_bucket_name()), &put).await;
    let missing_no_origin = options(
        &t,
        &format!("/{}/k", random_bucket_name()),
        &[("access-control-request-method", "GET")],
    )
    .await;
    t.destroy_bucket(&bucket).await;

    assert_forbidden(
        &not_enabled,
        "CORSResponse: CORS is not enabled for this bucket.",
        "PUT",
        "BUCKET",
        "no configuration",
    );
    assert_forbidden(&evil, NOT_ALLOWED_PREFIX, "GET", "OBJECT", "other origin");
    assert!(
        evil.error_field("Message")
            .unwrap_or_default()
            .contains("evalution")
    );
    assert_forbidden(
        &delete,
        NOT_ALLOWED_PREFIX,
        "DELETE",
        "OBJECT",
        "other method",
    );
    for (what, resp) in [
        ("no Origin", &no_origin),
        ("no Origin, missing bucket", &missing_no_origin),
    ] {
        assert_error(resp, StatusCode::BAD_REQUEST, "BadRequest", what);
        assert_eq!(
            resp.error_field("Message").as_deref(),
            Some("Insufficient information. Origin request header needed."),
            "{what}"
        );
        assert_ids(resp, what);
    }
    assert_forbidden(
        &missing,
        "CORSResponse: Bucket not found",
        "PUT",
        "BUCKET",
        "missing bucket",
    );
}

// unverified: a preflight with an empty Origin is the "Origin request header needed" 400
#[tokio::test]
async fn preflight_empty_origin() {
    let t = case("preflight_empty_origin").await;
    let bucket = t.fresh_bucket().await;
    let resp = options(
        &t,
        &format!("/{bucket}/k"),
        &[("origin", ""), ("access-control-request-method", "GET")],
    )
    .await;
    t.destroy_bucket(&bucket).await;

    assert_error(&resp, StatusCode::BAD_REQUEST, "BadRequest", "empty Origin");
    assert_eq!(
        resp.error_field("Message").as_deref(),
        Some("Insufficient information. Origin request header needed.")
    );
    assert_ids(&resp, "empty Origin");
}

// unverified: a preflight without Access-Control-Request-Method is the "not allowed" 403
#[tokio::test]
async fn preflight_without_request_method() {
    let t = case("preflight_without_request_method").await;
    let bucket = t.fresh_bucket().await;
    put_cors(
        &t,
        &bucket,
        vec![cors_rule(&["https://a.example"], &["GET"], &[])],
    )
    .await;
    let key = format!("/{bucket}/k");
    let resp = t
        .settle(|| async {
            let resp = options(&t, &key, &[("origin", "https://a.example")]).await;
            let message = resp.error_field("Message").unwrap_or_default();
            if message.starts_with(NOT_ALLOWED_PREFIX) {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await
        .unwrap_or_else(|resp| resp);
    t.destroy_bucket(&bucket).await;

    assert_forbidden(
        &resp,
        NOT_ALLOWED_PREFIX,
        "OPTIONS",
        "OBJECT",
        "no request method",
    );
}

const ORIGIN_A: &str = "https://a.example";

fn rule_a(methods: &[&str]) -> CorsRule {
    let mut rule = CorsRule::builder()
        .allowed_origins(ORIGIN_A)
        .expose_headers("ETag")
        .max_age_seconds(60);
    for method in methods {
        rule = rule.allowed_methods(*method);
    }
    rule.build().expect("cors rule")
}

async fn with_origin(
    t: &Target,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
    body: &'static [u8],
) -> RawResponse {
    let mut req = t.raw().request(method, path).body(body);
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.send().await
}

/// Retries `send` until the response carries `Access-Control-Allow-Origin` (AWS propagates a new
/// configuration with a delay); the last response otherwise.
async fn until_granted<F, Fut>(t: &Target, mut send: F) -> RawResponse
where
    F: FnMut() -> Fut,
    Fut: Future<Output = RawResponse>,
{
    t.settle(|| {
        let resp = send();
        async move {
            let resp = resp.await;
            if resp.header("access-control-allow-origin").is_some() {
                Ok(resp)
            } else {
                Err(resp)
            }
        }
    })
    .await
    .unwrap_or_else(|resp| resp)
}

#[track_caller]
fn assert_actual_grant(resp: &RawResponse, status: StatusCode, what: &str) {
    assert_eq!(resp.status, status, "{what}: {:?}", resp.body);
    for (name, value) in [
        ("access-control-allow-origin", ORIGIN_A),
        ("access-control-allow-methods", "GET, HEAD, PUT"),
        ("access-control-expose-headers", "ETag"),
        ("access-control-max-age", "60"),
        ("access-control-allow-credentials", "true"),
    ] {
        assert_eq!(resp.header(name), Some(value), "{what}: {name}");
    }
    assert!(
        resp.header("access-control-allow-headers").is_none(),
        "{what}"
    );
    let vary = resp
        .headers
        .get_all("vary")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect::<Vec<_>>()
        .join(", ");
    assert!(vary.contains("Origin"), "{what}: {vary}");
}

#[track_caller]
fn assert_no_grant(resp: &RawResponse, status: StatusCode, what: &str) {
    assert_eq!(resp.status, status, "{what}: {:?}", resp.body);
    assert!(!has_cors_headers(resp), "{what}: {:?}", resp.headers);
    assert!(resp.header("vary").is_none(), "{what}: {:?}", resp.headers);
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
#[tokio::test]
async fn actual_request_gets_cors_headers() {
    let t = case("actual_request_gets_cors_headers").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"hello").await;
    put_cors(&t, &bucket, vec![rule_a(&["GET", "HEAD", "PUT"])]).await;
    let key = format!("/{bucket}/k");
    let origin = [("origin", ORIGIN_A)];
    let get = until_granted(&t, || with_origin(&t, Method::GET, &key, &origin, b"")).await;
    let head = with_origin(&t, Method::HEAD, &key, &origin, b"").await;
    let put_resp = with_origin(&t, Method::PUT, &format!("/{bucket}/k2"), &origin, b"x").await;
    t.destroy_bucket(&bucket).await;

    assert_actual_grant(&get, StatusCode::OK, "GET");
    assert_eq!(&get.body[..], b"hello");
    assert_actual_grant(&head, StatusCode::OK, "HEAD");
    assert_actual_grant(&put_resp, StatusCode::OK, "PUT");
    assert_ids(&get, "GET");
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
#[tokio::test]
async fn no_cors_headers_without_a_match() {
    let t = case("no_cors_headers_without_a_match").await;
    let bucket = t.fresh_bucket().await;
    let plain = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"hello").await;
    put(&t, &bucket, "gone", b"x").await;
    put(&t, &plain, "k", b"plain").await;
    put_cors(&t, &bucket, vec![rule_a(&["GET", "HEAD", "PUT"])]).await;
    let key = format!("/{bucket}/k");
    until_granted(&t, || {
        with_origin(&t, Method::GET, &key, &[("origin", ORIGIN_A)], b"")
    })
    .await;
    let evil = with_origin(
        &t,
        Method::GET,
        &key,
        &[("origin", "https://evil.example")],
        b"",
    )
    .await;
    let delete = with_origin(
        &t,
        Method::DELETE,
        &format!("/{bucket}/gone"),
        &[("origin", ORIGIN_A)],
        b"",
    )
    .await;
    let no_origin = with_origin(&t, Method::GET, &key, &[], b"").await;
    let no_config = with_origin(
        &t,
        Method::GET,
        &format!("/{plain}/k"),
        &[("origin", ORIGIN_A)],
        b"",
    )
    .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_bucket(&plain).await;

    assert_no_grant(&evil, StatusCode::OK, "other origin");
    assert_eq!(&evil.body[..], b"hello");
    assert_no_grant(&delete, StatusCode::NO_CONTENT, "method not in the rule");
    assert_no_grant(&no_origin, StatusCode::OK, "no Origin");
    assert_no_grant(&no_config, StatusCode::OK, "no configuration");
    assert_eq!(&no_config.body[..], b"plain");
}

/// The body with the `RequestId` and `HostId` elements removed.
fn without_ids(resp: &RawResponse) -> String {
    let mut text = String::from_utf8_lossy(&resp.body).into_owned();
    for name in ["RequestId", "HostId"] {
        let (open, close) = (format!("<{name}>"), format!("</{name}>"));
        if let (Some(start), Some(end)) = (text.find(&open), text.find(&close)) {
            text.replace_range(start..end + close.len(), "");
        }
    }
    text
}

// unverified: CORS headers accompany 403, 404 and 304 responses; a 404 for an origin no rule matches has neither CORS headers nor Vary, and its body is the plain error body
#[tokio::test]
async fn cors_headers_on_errors_and_304() {
    let t = case("cors_headers_on_errors_and_304").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"hello").await;
    put_cors(&t, &bucket, vec![rule_a(&["GET", "HEAD", "PUT"])]).await;
    let origin = [("origin", ORIGIN_A)];
    let missing_key = format!("/{bucket}/missing");
    let missing = until_granted(&t, || {
        with_origin(&t, Method::GET, &missing_key, &origin, b"")
    })
    .await;
    let evil = with_origin(
        &t,
        Method::GET,
        &missing_key,
        &[("origin", "https://evil.example")],
        b"",
    )
    .await;
    let plain_missing = with_origin(&t, Method::GET, &missing_key, &[], b"").await;
    let mut anonymous = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k"))
        .unsigned();
    for (name, value) in origin {
        anonymous = anonymous.header(name, value);
    }
    let anonymous = anonymous.send().await;
    let key = format!("/{bucket}/k");
    let etag = with_origin(&t, Method::HEAD, &key, &[], b"")
        .await
        .header("etag")
        .expect("etag")
        .to_owned();
    let not_modified = with_origin(
        &t,
        Method::GET,
        &key,
        &[("origin", ORIGIN_A), ("if-none-match", &etag)],
        b"",
    )
    .await;
    t.destroy_bucket(&bucket).await;

    assert_actual_grant(&missing, StatusCode::NOT_FOUND, "missing key");
    assert_eq!(missing.error_code().as_deref(), Some("NoSuchKey"));
    assert_no_grant(&evil, StatusCode::NOT_FOUND, "missing key, other origin");
    assert_eq!(without_ids(&evil), without_ids(&plain_missing));
    assert_actual_grant(&anonymous, StatusCode::FORBIDDEN, "unsigned");
    assert_eq!(anonymous.error_code().as_deref(), Some("AccessDenied"));
    assert_actual_grant(&not_modified, StatusCode::NOT_MODIFIED, "If-None-Match");
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
#[tokio::test]
async fn actual_request_with_request_method_header() {
    let t = case("actual_request_with_request_method_header").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"hello").await;
    put_cors(&t, &bucket, vec![cors_rule(&[ORIGIN_A], &["GET"], &[])]).await;
    let key = format!("/{bucket}/k");
    until_granted(&t, || {
        with_origin(&t, Method::GET, &key, &[("origin", ORIGIN_A)], b"")
    })
    .await;
    let other_method = with_origin(
        &t,
        Method::GET,
        &key,
        &[
            ("origin", ORIGIN_A),
            ("access-control-request-method", "PUT"),
        ],
        b"",
    )
    .await;
    let headers = with_origin(
        &t,
        Method::GET,
        &key,
        &[
            ("origin", ORIGIN_A),
            ("access-control-request-headers", "x-not-allowed"),
        ],
        b"",
    )
    .await;
    t.destroy_bucket(&bucket).await;

    assert_no_grant(
        &other_method,
        StatusCode::OK,
        "Access-Control-Request-Method PUT",
    );
    assert_eq!(&other_method.body[..], b"hello");
    assert_no_grant(&headers, StatusCode::OK, "Access-Control-Request-Headers");
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
#[tokio::test]
async fn anonymous_public_read_gets_cors_headers() {
    let t = case("anonymous_public_read_gets_cors_headers").await;
    let bucket = t.fresh_bucket().await;
    let document = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/*"}}]}}"#
    );
    let policy = t.public_policy(&bucket, &document).await;
    assert_eq!(policy.status, StatusCode::NO_CONTENT, "{:?}", policy.body);
    put(&t, &bucket, "k", b"public").await;
    put_cors(&t, &bucket, vec![rule_a(&["GET", "HEAD", "PUT"])]).await;
    let key = format!("/{bucket}/k");
    let send = |method: Method, origin: Option<&'static str>| {
        let mut req = t.raw().request(method, &key).unsigned();
        if let Some(origin) = origin {
            req = req.header("origin", origin);
        }
        req.send()
    };
    let get = until_granted(&t, || send(Method::GET, Some(ORIGIN_A))).await;
    let head = send(Method::HEAD, Some(ORIGIN_A)).await;
    let no_origin = send(Method::GET, None).await;
    t.destroy_bucket(&bucket).await;

    assert_actual_grant(&get, StatusCode::OK, "anonymous GET");
    assert_eq!(&get.body[..], b"public");
    assert_actual_grant(&head, StatusCode::OK, "anonymous HEAD");
    assert_no_grant(&no_origin, StatusCode::OK, "anonymous GET without Origin");
}
