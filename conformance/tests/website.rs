use std::future::Future;

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    Condition, CorsConfiguration, CorsRule, ErrorDocument, IndexDocument, Protocol,
    PublicAccessBlockConfiguration, Redirect, RedirectAllRequestsTo, RoutingRule,
    WebsiteConfiguration,
};
use conformance::{RawResponse, Target, case, put, random_bucket_name};
use http::{Method, StatusCode};

const ORIGIN: &str = "https://a.example";

fn index_only() -> WebsiteConfiguration {
    WebsiteConfiguration::builder()
        .index_document(
            IndexDocument::builder()
                .suffix("index.html")
                .build()
                .unwrap(),
        )
        .build()
}

fn rule(condition: Condition, redirect: Redirect) -> RoutingRule {
    RoutingRule::builder()
        .condition(condition)
        .redirect(redirect)
        .build()
}

fn prefix(value: &str) -> Condition {
    Condition::builder().key_prefix_equals(value).build()
}

fn with_rules(rules: Vec<RoutingRule>) -> WebsiteConfiguration {
    WebsiteConfiguration::builder()
        .index_document(
            IndexDocument::builder()
                .suffix("index.html")
                .build()
                .unwrap(),
        )
        .set_routing_rules(Some(rules))
        .build()
}

async fn put_website(t: &Target, bucket: &str, config: WebsiteConfiguration) {
    t.eventually("PutBucketWebsite", || {
        t.client
            .put_bucket_website()
            .bucket(bucket)
            .website_configuration(config.clone())
            .send()
    })
    .await;
}

async fn put_policy(t: &Target, bucket: &str, policy: &str) {
    t.eventually("PutBucketPolicy", || async {
        let resp = t.put_public_policy(bucket, policy).await;
        if resp.status == StatusCode::NO_CONTENT {
            Ok(())
        } else {
            Err((resp.status, resp.body))
        }
    })
    .await;
}

/// A fresh bucket readable by anyone for `actions`, with `config` and the objects `index.html`
/// ("home"), `docs/index.html` ("docs") and `a.txt` ("hello").
async fn site_with(t: &Target, config: WebsiteConfiguration, actions: &[&str]) -> String {
    let bucket = t.fresh_bucket().await;
    t.public_read(&bucket, actions).await;
    put_website(t, &bucket, config).await;
    put(t, &bucket, "index.html", b"home").await;
    put(t, &bucket, "docs/index.html", b"docs").await;
    put(t, &bucket, "a.txt", b"hello").await;
    bucket
}

async fn site(t: &Target) -> String {
    site_with(t, index_only(), &["s3:GetObject"]).await
}

/// `send` until `done` holds for its answer (one attempt on Mucket); the last answer otherwise.
async fn until<F, Fut>(t: &Target, mut send: F, done: impl Fn(&RawResponse) -> bool) -> RawResponse
where
    F: FnMut() -> Fut,
    Fut: Future<Output = RawResponse>,
{
    let result = t
        .settle(|| {
            let fut = send();
            let done = &done;
            async move {
                let resp = fut.await;
                if done(&resp) { Ok(resp) } else { Err(resp) }
            }
        })
        .await;
    match result {
        Ok(resp) | Err(resp) => resp,
    }
}

/// `until` through `Target::settle_change`, for a read after a change to a bucket already served:
/// the website endpoint kept serving for more than 60 s after DeleteBucketPolicy in runs 2 and 3.
async fn until_change<F, Fut>(
    t: &Target,
    mut send: F,
    done: impl Fn(&RawResponse) -> bool,
) -> RawResponse
where
    F: FnMut() -> Fut,
    Fut: Future<Output = RawResponse>,
{
    let result = t
        .settle_change(|| {
            let fut = send();
            let done = &done;
            async move {
                let resp = fut.await;
                if done(&resp) { Ok(resp) } else { Err(resp) }
            }
        })
        .await;
    match result {
        Ok(resp) | Err(resp) => resp,
    }
}

fn status(status: StatusCode) -> impl Fn(&RawResponse) -> bool {
    move |resp| resp.status == status
}

fn body(resp: &RawResponse) -> String {
    String::from_utf8_lossy(&resp.body).into_owned()
}

#[track_caller]
fn assert_page(resp: &RawResponse, status: StatusCode, code: &str, what: &str) {
    assert_eq!(resp.status, status, "{what}: {}", body(resp));
    assert_eq!(resp.html_field("Code").as_deref(), Some(code), "{what}");
    assert!(
        resp.header("content-type")
            .is_some_and(|v| v.starts_with("text/html")),
        "{what}: {:?}",
        resp.headers
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/IndexDocumentSupport.html
#[tokio::test]
async fn website_serves_index_and_objects() {
    let t = case("website_serves_index_and_objects").await;
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    let root = until(&t, || w.get("/"), status(StatusCode::OK)).await;
    let docs = w.get("/docs/").await;
    let object = w.get("/a.txt").await;
    let head = w.request(Method::HEAD, "/a.txt").send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(root.status, StatusCode::OK, "{}", body(&root));
    assert_eq!(&root.body[..], b"home");
    assert_eq!(docs.status, StatusCode::OK);
    assert_eq!(&docs.body[..], b"docs");
    assert_eq!(object.status, StatusCode::OK);
    assert_eq!(&object.body[..], b"hello");
    assert!(object.header("etag").is_some());
    assert_eq!(head.status, StatusCode::OK);
    assert!(head.body.is_empty());
    assert_eq!(head.header("content-length"), Some("5"));
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn website_requires_configuration() {
    let t = case("website_requires_configuration").await;
    let bucket = t.fresh_bucket().await;
    t.public_read(&bucket, &["s3:GetObject"]).await;
    t.client
        .delete_bucket_website()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    put(&t, &bucket, "index.html", b"home").await;
    let w = t.website(&bucket);
    let unconfigured = until(&t, || w.get("/"), status(StatusCode::NOT_FOUND)).await;
    let missing_name = random_bucket_name();
    let missing = t.website(&missing_name).get("/").await;
    t.destroy_bucket(&bucket).await;

    assert_page(
        &unconfigured,
        StatusCode::NOT_FOUND,
        "NoSuchWebsiteConfiguration",
        "no configuration",
    );
    assert_eq!(
        unconfigured.html_field("Message").as_deref(),
        Some("The specified bucket does not have a website configuration")
    );
    assert_eq!(
        unconfigured.html_field("BucketName").as_deref(),
        Some(bucket.as_str())
    );
    assert_page(&missing, StatusCode::NOT_FOUND, "NoSuchBucket", "no bucket");
    assert_eq!(
        missing.html_field("Message").as_deref(),
        Some("The specified bucket does not exist")
    );
    assert_eq!(
        missing.html_field("BucketName").as_deref(),
        Some(missing_name.as_str())
    );
    assert!(missing.html_field("RequestId").is_some());
}

// source: observed on AWS 2026-11-30 run 2 (404 NoSuchKey: anonymous website GET of a missing key, bucket policy allowing only s3:GetObject)
// unverified: the answers with public s3:ListBucket added, and /nodir/
#[tokio::test]
async fn website_missing_key_is_404_with_public_get_object() {
    let t = case("website_missing_key_is_404_with_public_get_object").await;
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    let without_list = until(&t, || w.get("/missing"), status(StatusCode::NOT_FOUND)).await;
    t.public_read(&bucket, &["s3:GetObject", "s3:ListBucket"])
        .await;
    let missing = until(&t, || w.get("/missing"), status(StatusCode::NOT_FOUND)).await;
    let no_index = w.get("/nodir/").await;
    t.destroy_bucket(&bucket).await;

    assert_page(
        &without_list,
        StatusCode::NOT_FOUND,
        "NoSuchKey",
        "without list",
    );
    assert_eq!(without_list.html_field("Key").as_deref(), Some("missing"));
    assert_page(&missing, StatusCode::NOT_FOUND, "NoSuchKey", "with list");
    assert_eq!(missing.html_field("Key").as_deref(), Some("missing"));
    assert_page(&no_index, StatusCode::NOT_FOUND, "NoSuchKey", "/nodir/");
    assert_eq!(
        no_index.html_field("Key").as_deref(),
        Some("nodir/index.html")
    );
    assert!(
        body(&missing).starts_with("<html>\n<head><title>404 Not Found</title></head>"),
        "{}",
        body(&missing)
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/WebsiteAccessPermissionsReqd.html
// source: observed on AWS 2026-12-02 run 6 (403 AccessDenied page: website GET / after DeleteBucketPolicy, once settled)
#[tokio::test]
async fn website_needs_public_read() {
    let t = case("website_needs_public_read").await;
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    let public = until(&t, || w.get("/"), status(StatusCode::OK)).await;
    t.client
        .delete_bucket_policy()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    let private = until_change(&t, || w.get("/"), status(StatusCode::FORBIDDEN)).await;
    t.public_read(&bucket, &["s3:GetObject"]).await;
    let public_again = until_change(&t, || w.get("/"), status(StatusCode::OK)).await;
    t.client
        .put_public_access_block()
        .bucket(&bucket)
        .public_access_block_configuration(
            PublicAccessBlockConfiguration::builder()
                .restrict_public_buckets(true)
                .build(),
        )
        .send()
        .await
        .unwrap();
    let restricted = until_change(&t, || w.get("/"), status(StatusCode::FORBIDDEN)).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(public.status, StatusCode::OK);
    assert_page(&private, StatusCode::FORBIDDEN, "AccessDenied", "no policy");
    assert_eq!(public_again.status, StatusCode::OK);
    assert_eq!(&public_again.body[..], b"home");
    assert_page(
        &restricted,
        StatusCode::FORBIDDEN,
        "AccessDenied",
        "RestrictPublicBuckets",
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/IndexDocumentSupport.html
#[tokio::test]
async fn website_directory_redirect() {
    let t = case("website_directory_redirect").await;
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    let resp = until(&t, || w.get("/docs"), status(StatusCode::FOUND)).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::FOUND, "{}", body(&resp));
    assert_eq!(resp.header("location"), Some("/docs/"));
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn website_error_document() {
    let t = case("website_error_document").await;
    let config = WebsiteConfiguration::builder()
        .index_document(
            IndexDocument::builder()
                .suffix("index.html")
                .build()
                .unwrap(),
        )
        .error_document(ErrorDocument::builder().key("error.html").build().unwrap())
        .build();
    let bucket = site_with(&t, config, &["s3:GetObject", "s3:ListBucket"]).await;
    put(&t, &bucket, "error.html", b"custom").await;
    let w = t.website(&bucket);
    let custom = until(
        &t,
        || w.get("/missing"),
        |r| r.status == StatusCode::NOT_FOUND && &r.body[..] == b"custom",
    )
    .await;
    t.client
        .delete_object()
        .bucket(&bucket)
        .key("error.html")
        .send()
        .await
        .unwrap();
    let fallback = until(
        &t,
        || w.get("/missing"),
        |r| body(r).contains("Custom Error Document"),
    )
    .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(custom.status, StatusCode::NOT_FOUND);
    assert_eq!(&custom.body[..], b"custom");
    assert_page(&fallback, StatusCode::NOT_FOUND, "NoSuchKey", "fallback");
    let text = body(&fallback);
    assert!(
        text.contains("An Error Occurred While Attempting to Retrieve a Custom Error Document"),
        "{text}"
    );
    assert_eq!(
        text.matches("<li>Code: NoSuchKey</li>").count(),
        2,
        "{text}"
    );
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn website_routing_rules() {
    let t = case("website_routing_rules").await;
    let config = with_rules(vec![
        rule(
            prefix("old/"),
            Redirect::builder().replace_key_prefix_with("new/").build(),
        ),
        rule(
            prefix("host/"),
            Redirect::builder().host_name("example.com").build(),
        ),
        rule(
            prefix("temp/"),
            Redirect::builder()
                .replace_key_with("a.txt")
                .http_redirect_code("307")
                .build(),
        ),
        rule(
            Condition::builder()
                .http_error_code_returned_equals("404")
                .build(),
            Redirect::builder().replace_key_with("a.txt").build(),
        ),
    ]);
    let bucket = site_with(&t, config, &["s3:GetObject", "s3:ListBucket"]).await;
    let w = t.website(&bucket);
    let old = until(
        &t,
        || w.get("/old/x"),
        status(StatusCode::MOVED_PERMANENTLY),
    )
    .await;
    let host = w.get("/host/k").await;
    let temp = w.get("/temp/z").await;
    let missing = w.get("/nope").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(old.status, StatusCode::MOVED_PERMANENTLY, "{}", body(&old));
    let location = old.header("location").unwrap_or_default();
    assert!(
        location.starts_with("http://") && location.ends_with("/new/x"),
        "{location}"
    );
    assert_eq!(host.status, StatusCode::MOVED_PERMANENTLY);
    assert_eq!(host.header("location"), Some("http://example.com/host/k"));
    assert_eq!(temp.status, StatusCode::TEMPORARY_REDIRECT);
    let location = temp.header("location").unwrap_or_default();
    assert!(location.ends_with("/a.txt"), "{location}");
    assert_eq!(missing.status, StatusCode::MOVED_PERMANENTLY);
    let location = missing.header("location").unwrap_or_default();
    assert!(location.ends_with("/a.txt"), "{location}");
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn website_routing_rules_order() {
    let t = case("website_routing_rules_order").await;
    let config = with_rules(vec![rule(
        prefix("docs/"),
        Redirect::builder().replace_key_prefix_with("x/").build(),
    )]);
    let bucket = site_with(&t, config, &["s3:GetObject"]).await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("docs/r")
        .website_redirect_location("/a.txt")
        .body(ByteStream::from_static(b"r"))
        .send()
        .await
        .unwrap();
    let w = t.website(&bucket);
    let existing = until(
        &t,
        || w.get("/docs/index.html"),
        status(StatusCode::MOVED_PERMANENTLY),
    )
    .await;
    let redirected = w.get("/docs/r").await;
    put_website(
        &t,
        &bucket,
        with_rules(vec![rule(
            prefix("index"),
            Redirect::builder().replace_key_with("a.txt").build(),
        )]),
    )
    .await;
    let root = until(&t, || w.get("/"), |r| &r.body[..] == b"home").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(existing.status, StatusCode::MOVED_PERMANENTLY);
    let location = existing.header("location").unwrap_or_default();
    assert!(location.ends_with("/x/index.html"), "{location}");
    assert_eq!(redirected.status, StatusCode::MOVED_PERMANENTLY);
    let location = redirected.header("location").unwrap_or_default();
    assert!(location.ends_with("/x/r"), "{location}");
    assert_eq!(root.status, StatusCode::OK);
    assert_eq!(&root.body[..], b"home");
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn website_redirect_all() {
    let t = case("website_redirect_all").await;
    let config = WebsiteConfiguration::builder()
        .redirect_all_requests_to(
            RedirectAllRequestsTo::builder()
                .host_name("example.com")
                .protocol(Protocol::Https)
                .build()
                .unwrap(),
        )
        .build();
    let bucket = site_with(&t, config, &["s3:GetObject"]).await;
    let w = t.website(&bucket);
    let path = until(
        &t,
        || w.get("/any/path"),
        status(StatusCode::MOVED_PERMANENTLY),
    )
    .await;
    let root = w.get("/").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        path.status,
        StatusCode::MOVED_PERMANENTLY,
        "{}",
        body(&path)
    );
    assert_eq!(
        path.header("location"),
        Some("https://example.com/any/path")
    );
    assert!(path.body.is_empty(), "{}", body(&path));
    assert_eq!(root.status, StatusCode::MOVED_PERMANENTLY);
    assert_eq!(root.header("location"), Some("https://example.com/"));
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn website_object_redirect() {
    let t = case("website_object_redirect").await;
    let bucket = site(&t).await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("old.html")
        .website_redirect_location("/a.txt")
        .body(ByteStream::from_static(b"old"))
        .send()
        .await
        .unwrap();
    let w = t.website(&bucket);
    let website = until(
        &t,
        || w.get("/old.html"),
        status(StatusCode::MOVED_PERMANENTLY),
    )
    .await;
    let rest = t
        .client
        .get_object()
        .bucket(&bucket)
        .key("old.html")
        .send()
        .await
        .unwrap();
    let redirect = rest.website_redirect_location().map(str::to_owned);
    let rest_body = rest.body.collect().await.unwrap().into_bytes();
    t.destroy_bucket(&bucket).await;

    assert_eq!(website.status, StatusCode::MOVED_PERMANENTLY);
    assert_eq!(website.header("location"), Some("/a.txt"));
    assert_eq!(redirect.as_deref(), Some("/a.txt"));
    assert_eq!(&rest_body[..], b"old");
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn website_methods() {
    let t = case("website_methods").await;
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    until(&t, || w.get("/a.txt"), status(StatusCode::OK)).await;
    let post = w.request(Method::POST, "/a.txt").send().await;
    let delete = w.request(Method::DELETE, "/a.txt").send().await;
    let still_there = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("a.txt")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    for (resp, method) in [(&post, "POST"), (&delete, "DELETE")] {
        assert_page(
            resp,
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            method,
        );
        assert_eq!(resp.html_field("Method").as_deref(), Some(method));
        assert_eq!(resp.html_field("ResourceType").as_deref(), Some("OBJECT"));
    }
    assert!(still_there.is_ok(), "{still_there:?}");
}

// source: observed on AWS 2026-11-30 run 2 (404 NoSuchKey: website GET /missing with only public s3:GetObject)
// source: observed on AWS 2026-11-30 run 3 (404: website HEAD /missing with x-amz-error-code/-message/-detail-key and no Content-Type or Content-Length; GET /missing with Content-Type and Content-Length and no x-amz-error-*)
// source: observed on AWS 2026-12-02 run 6 (302: website GET /docs with Location /docs/, x-amz-error-code Found, x-amz-error-message "Resource Found", Content-Type text/html; charset=utf-8 and a 333-byte body; HEAD /docs with the same Location and x-amz-error-* and no Content-Type or Content-Length)
// source: observed on AWS 2026-12-02 run 7 (302: website GET /docs body "<html>\n<head><title>302 Moved Temporarily</title></head>\n<body>\n<h1>302 Moved Temporarily</h1>\n<ul>\n<li>Code: Found</li>\n<li>Message: Resource Found</li>\n<li>RequestId: …</li>\n<li>HostId: …</li>\n</ul>\n<hr/>\n</body>\n</html>\n", 333 bytes)
// unverified: AWS's transfer-encoding: chunked on the bodyless HEAD 404 and 302 is not asserted; AWS's Content-Length on the 302 GET page; a routing rule's 302 carries x-amz-error-code Found, x-amz-error-message Resource Found and the 302 page as the directory redirect does (Mucket answers every 302 so)
#[tokio::test]
async fn website_head_matches_get() {
    let t = case("website_head_matches_get").await;
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    until(&t, || w.get("/a.txt"), status(StatusCode::OK)).await;
    let mut pairs = Vec::new();
    for path in ["/missing", "/docs"] {
        let get = w.get(path).await;
        let head = w.request(Method::HEAD, path).send().await;
        pairs.push((path, get, head));
    }
    t.destroy_bucket(&bucket).await;

    let error_headers = |resp: &RawResponse| -> Vec<(String, String)> {
        let mut headers: Vec<(String, String)> = resp
            .headers
            .iter()
            .filter(|(name, _)| name.as_str().starts_with("x-amz-error-"))
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect();
        headers.sort();
        headers
    };
    let [(_, missing, missing_head), (_, docs, docs_head)] = &pairs[..] else {
        unreachable!()
    };
    assert_page(missing, StatusCode::NOT_FOUND, "NoSuchKey", "GET /missing");
    assert!(!missing.body.is_empty());
    assert_eq!(
        missing.header("content-length"),
        Some(missing.body.len().to_string().as_str())
    );
    assert_eq!(error_headers(missing), [], "GET /missing");
    assert_eq!(missing_head.status, StatusCode::NOT_FOUND);
    assert!(missing_head.body.is_empty());
    assert_eq!(missing_head.header("content-type"), None, "HEAD /missing");
    assert_eq!(missing_head.header("content-length"), None, "HEAD /missing");
    assert_eq!(
        error_headers(missing_head),
        [
            ("x-amz-error-code".to_owned(), "NoSuchKey".to_owned()),
            ("x-amz-error-detail-key".to_owned(), "missing".to_owned()),
            (
                "x-amz-error-message".to_owned(),
                "The specified key does not exist.".to_owned()
            ),
        ],
        "HEAD /missing"
    );
    let found = [
        ("x-amz-error-code".to_owned(), "Found".to_owned()),
        (
            "x-amz-error-message".to_owned(),
            "Resource Found".to_owned(),
        ),
    ];
    assert_eq!(docs.status, StatusCode::FOUND, "{}", body(docs));
    assert_eq!(docs.header("location"), Some("/docs/"));
    assert_eq!(error_headers(docs), found, "GET /docs");
    assert_eq!(
        docs.header("content-type"),
        Some("text/html; charset=utf-8"),
        "GET /docs"
    );
    let page = format!(
        "<html>\n<head><title>302 Moved Temporarily</title></head>\n<body>\n<h1>302 Moved Temporarily</h1>\n<ul>\n<li>Code: Found</li>\n<li>Message: Resource Found</li>\n<li>RequestId: {}</li>\n<li>HostId: {}</li>\n</ul>\n<hr/>\n</body>\n</html>\n",
        docs.html_field("RequestId").unwrap_or_default(),
        docs.html_field("HostId").unwrap_or_default()
    );
    assert_eq!(body(docs), page, "GET /docs");
    assert_eq!(docs_head.status, StatusCode::FOUND, "HEAD /docs");
    assert_eq!(docs_head.header("location"), Some("/docs/"));
    assert_eq!(error_headers(docs_head), found, "HEAD /docs");
    assert_eq!(docs_head.header("content-type"), None, "HEAD /docs");
    assert_eq!(docs_head.header("content-length"), None, "HEAD /docs");
    assert!(docs_head.body.is_empty(), "HEAD /docs");
    let names = |resp: &RawResponse| -> Vec<String> {
        let mut names: Vec<String> = resp
            .headers
            .keys()
            .map(|name| name.as_str().to_owned())
            .filter(|name| {
                !matches!(
                    name.as_str(),
                    "date"
                        | "x-amz-request-id"
                        | "x-amz-id-2"
                        | "content-type"
                        | "content-length"
                        | "transfer-encoding"
                )
            })
            .collect();
        names.sort();
        names.dedup();
        names
    };
    assert_eq!(names(docs_head), names(docs), "/docs header names");
}

// Observation only: API endpoint conditional behavior does not establish website behavior.
#[tokio::test]
async fn website_if_range_probe() {
    let t = case("website_if_range_probe").await;
    if !t.is_aws {
        return;
    }
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    let full = until(&t, || w.get("/a.txt"), status(StatusCode::OK)).await;
    let etag = full.header("etag").unwrap_or_default();
    for (kind, value) in [("matching", etag), ("stale", "\"not-current\"")] {
        let resp = w
            .request(Method::GET, "/a.txt")
            .header("range", "bytes=1-3")
            .header("if-range", value)
            .send()
            .await;
        eprintln!(
            "AWS-PROBE: website If-Range {kind}: {}; content-range={:?}; body={:?}",
            resp.probe(),
            resp.header("content-range"),
            resp.body
        );
    }
    t.destroy_bucket(&bucket).await;
    assert_eq!(full.status, StatusCode::OK);
    assert!(!etag.is_empty());
}

// unverified: the website endpoint honours If-None-Match (304 with ETag) and Range (206)
#[tokio::test]
async fn website_conditionals_and_range() {
    let t = case("website_conditionals_and_range").await;
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    let full = until(&t, || w.get("/a.txt"), status(StatusCode::OK)).await;
    let etag = full.header("etag").unwrap_or_default().to_owned();
    let not_modified = w
        .request(Method::GET, "/a.txt")
        .header("if-none-match", &etag)
        .send()
        .await;
    let range = w
        .request(Method::GET, "/a.txt")
        .header("range", "bytes=1-3")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert!(!etag.is_empty());
    assert_eq!(not_modified.status, StatusCode::NOT_MODIFIED);
    assert_eq!(not_modified.header("etag"), Some(etag.as_str()));
    assert!(not_modified.body.is_empty());
    assert_eq!(range.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&range.body[..], b"ell");
}

// unverified: HEAD with a matching If-None-Match answers the 304 GET does, with the same headers
#[tokio::test]
async fn website_head_not_modified() {
    let t = case("website_head_not_modified").await;
    let bucket = site(&t).await;
    let w = t.website(&bucket);
    let full = until(&t, || w.get("/a.txt"), status(StatusCode::OK)).await;
    let etag = full.header("etag").unwrap_or_default().to_owned();
    let mut answers = Vec::new();
    for method in [Method::GET, Method::HEAD] {
        answers.push(
            w.request(method, "/a.txt")
                .header("if-none-match", &etag)
                .send()
                .await,
        );
    }
    t.destroy_bucket(&bucket).await;

    let comparable = |resp: &RawResponse| {
        let mut headers: Vec<(String, Vec<u8>)> = resp
            .headers
            .iter()
            .filter(|(name, _)| {
                !matches!(name.as_str(), "date" | "x-amz-request-id" | "x-amz-id-2")
            })
            .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
            .collect();
        headers.sort();
        headers
    };
    let [get, head] = &answers[..] else {
        unreachable!()
    };
    assert!(!etag.is_empty());
    assert_eq!(get.status, StatusCode::NOT_MODIFIED);
    assert_eq!(head.status, StatusCode::NOT_MODIFIED);
    assert_eq!(head.header("etag"), Some(etag.as_str()));
    assert_eq!(comparable(head), comparable(get));
    assert!(head.body.is_empty());
}

// unverified: a signed request to the website endpoint is served as an anonymous one
#[tokio::test]
async fn website_ignores_credentials() {
    let t = case("website_ignores_credentials").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        &t,
        &bucket,
        &format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/pub/*"}}]}}"#
        ),
    )
    .await;
    put_website(&t, &bucket, index_only()).await;
    put(&t, &bucket, "a.txt", b"hello").await;
    put(&t, &bucket, "pub/x", b"public").await;
    let w = t.website(&bucket);
    let public = until(&t, || w.get("/pub/x"), status(StatusCode::OK)).await;
    let public_signed = w.request(Method::GET, "/pub/x").signed().send().await;
    let private = w.get("/a.txt").await;
    let private_signed = w.request(Method::GET, "/a.txt").signed().send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(public.status, StatusCode::OK);
    assert_eq!(&public.body[..], b"public");
    assert_eq!(
        public_signed.status,
        StatusCode::OK,
        "{}",
        body(&public_signed)
    );
    assert_eq!(&public_signed.body[..], b"public");
    assert_page(&private, StatusCode::FORBIDDEN, "AccessDenied", "unsigned");
    assert_page(
        &private_signed,
        StatusCode::FORBIDDEN,
        "AccessDenied",
        "signed",
    );
}

// unverified: the preflight's Access-Control-Allow-* headers, and the other origin's GET
// source: observed on AWS 2026-11-30 run 2 (204: an allowed preflight on the website endpoint)
#[tokio::test]
async fn website_cors() {
    let t = case("website_cors").await;
    let bucket = site(&t).await;
    let cors = CorsConfiguration::builder()
        .cors_rules(
            CorsRule::builder()
                .allowed_origins(ORIGIN)
                .allowed_methods("GET")
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    t.eventually("PutBucketCors", || {
        t.client
            .put_bucket_cors()
            .bucket(&bucket)
            .cors_configuration(cors.clone())
            .send()
    })
    .await;
    let w = t.website(&bucket);
    let get = until(
        &t,
        || {
            w.request(Method::GET, "/a.txt")
                .header("origin", ORIGIN)
                .send()
        },
        |r| r.header("access-control-allow-origin").is_some(),
    )
    .await;
    let preflight = w
        .request(Method::OPTIONS, "/a.txt")
        .header("origin", ORIGIN)
        .header("access-control-request-method", "GET")
        .send()
        .await;
    let other_origin = w
        .request(Method::GET, "/a.txt")
        .header("origin", "https://b.example")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(get.status, StatusCode::OK);
    assert_eq!(&get.body[..], b"hello");
    assert_eq!(get.header("access-control-allow-origin"), Some(ORIGIN));
    assert_eq!(
        preflight.status,
        StatusCode::NO_CONTENT,
        "{}",
        body(&preflight)
    );
    assert_eq!(
        preflight.header("access-control-allow-origin"),
        Some(ORIGIN)
    );
    assert_eq!(
        preflight.header("access-control-allow-methods"),
        Some("GET")
    );
    assert_eq!(other_origin.status, StatusCode::OK);
    assert_eq!(other_origin.header("access-control-allow-origin"), None);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/CustomErrorDocSupport.html
#[tokio::test]
async fn website_bare_endpoint_redirects() {
    let t = case("website_bare_endpoint_redirects").await;
    if !t.is_aws {
        return;
    }
    let resp = t.website_bare().get("/").await;
    assert_eq!(
        resp.status,
        StatusCode::MOVED_PERMANENTLY,
        "{}",
        body(&resp)
    );
    let location = resp.header("location").unwrap_or_default();
    assert!(location.contains("aws.amazon.com"), "{location}");
}

#[tokio::test]
async fn website_bare_endpoint_current_behavior() {
    let t = case("website_bare_endpoint_current_behavior").await;
    if t.is_aws {
        return;
    }
    let resp = t.website_bare().get("/").await;
    assert_page(&resp, StatusCode::NOT_FOUND, "NoSuchBucket", "bare domain");
    assert_eq!(
        resp.html_field("BucketName").as_deref(),
        Some("s3-website.localhost")
    );
}
