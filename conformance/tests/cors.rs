use std::future::Future;

use aws_sdk_s3::types::{CorsConfiguration, CorsRule};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawClient, RawResponse, Target, case, random_bucket_name};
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
    let two = get_cors_rules(&t, &bucket).await;
    let other = cors_xml(&rule_xml("https://b.example", "HEAD", None));
    let replaced = put_with_md5(&t, &bucket, &other).await;
    let one = get_cors_rules(&t, &bucket).await;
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
    let raw = t.raw_as(&user.creds);
    let denied_get = until_code(&t, || get_raw(&raw, &bucket), "AccessDenied").await;
    let denied_put = put_raw(&raw, &bucket, &body, &[("content-md5", &md5)]).await;
    let denied_delete = delete_raw(&raw, &bucket).await;
    t.put_user_policy(
        &user.name,
        &format!(
            r#"{{"Effect":"Allow","Action":"s3:GetBucketCORS","Resource":"arn:aws:s3:::{bucket}"}}"#
        ),
    )
    .await;
    let allowed_get = until_code(&t, || get_raw(&raw, &bucket), "NoSuchCORSConfiguration").await;
    let still_denied_put = put_raw(&raw, &bucket, &body, &[("content-md5", &md5)]).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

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

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json
#[tokio::test]
async fn cors_error_has_bucket_name() {
    let t = case("cors_error_has_bucket_name").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let resp = get_raw(&t.raw(), &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_no_config(&resp, "fresh bucket");
    assert_eq!(
        resp.error_field("BucketName").as_deref(),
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
    t.destroy_bucket(&bucket).await;

    assert_no_config(&resp, "fresh bucket");
    assert_eq!(resp.error_field("BucketName"), None);
}
