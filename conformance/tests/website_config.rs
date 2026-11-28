use std::future::Future;

use aws_sdk_s3::operation::get_bucket_website::GetBucketWebsiteOutput;
use aws_sdk_s3::types::{
    Condition, ErrorDocument, IndexDocument, Protocol, Redirect, RedirectAllRequestsTo,
    RoutingRule, WebsiteConfiguration,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawClient, RawResponse, Target, case, random_bucket_name};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

const NO_CONFIG_MESSAGE: &str = "The specified bucket does not have a website configuration";

fn website_xml(inner: &str) -> String {
    format!(
        r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{inner}</WebsiteConfiguration>"#
    )
}

fn index_xml(suffix: &str) -> String {
    format!("<IndexDocument><Suffix>{suffix}</Suffix></IndexDocument>")
}

fn rule_xml(condition: &str, redirect: &str) -> String {
    format!(
        "<RoutingRules><RoutingRule>{condition}<Redirect>{redirect}</Redirect></RoutingRule></RoutingRules>"
    )
}

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

fn index_document(suffix: &str) -> IndexDocument {
    IndexDocument::builder().suffix(suffix).build().unwrap()
}

async fn put_raw(
    raw: &RawClient,
    bucket: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> RawResponse {
    let mut req = raw.request(Method::PUT, &format!("/{bucket}?website"));
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.body(body.to_owned()).send().await
}

async fn put_with_md5(raw: &RawClient, bucket: &str, body: &str) -> RawResponse {
    put_raw(raw, bucket, body, &[("content-md5", &content_md5(body))]).await
}

async fn get_raw(raw: &RawClient, bucket: &str) -> RawResponse {
    raw.request(Method::GET, &format!("/{bucket}?website"))
        .send()
        .await
}

async fn delete_raw(raw: &RawClient, bucket: &str) -> RawResponse {
    raw.request(Method::DELETE, &format!("/{bucket}?website"))
        .send()
        .await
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

async fn get_website(t: &Target, bucket: &str) -> GetBucketWebsiteOutput {
    t.eventually("GetBucketWebsite", || {
        t.client.get_bucket_website().bucket(bucket).send()
    })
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
    assert_error(
        resp,
        StatusCode::NOT_FOUND,
        "NoSuchWebsiteConfiguration",
        what,
    );
    assert_eq!(
        resp.error_field("Message").as_deref(),
        Some(NO_CONFIG_MESSAGE),
        "{what}"
    );
}

#[track_caller]
fn assert_status(resp: &RawResponse, status: StatusCode, what: &str) {
    assert_eq!(resp.status, status, "{what}: {:?}", resp.body);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketWebsite.html
#[tokio::test]
async fn put_get_delete_bucket_website() {
    let t = case("put_get_delete_bucket_website").await;
    let bucket = t.fresh_bucket().await;
    let raw = t.raw();
    let fresh_get = get_raw(&raw, &bucket).await;
    let fresh_delete = delete_raw(&raw, &bucket).await;
    let body = website_xml(&format!(
        "{}<ErrorDocument><Key>error.html</Key></ErrorDocument>",
        index_xml("index.html")
    ));
    let first = put_with_md5(&raw, &bucket, &body).await;
    let documents = get_website(&t, &bucket).await;
    let all = RedirectAllRequestsTo::builder()
        .host_name("example.com")
        .protocol(Protocol::Https)
        .build()
        .unwrap();
    put_website(
        &t,
        &bucket,
        WebsiteConfiguration::builder()
            .redirect_all_requests_to(all.clone())
            .build(),
    )
    .await;
    let redirect = get_website(&t, &bucket).await;
    let deleted = delete_raw(&raw, &bucket).await;
    let after_delete =
        until_code(&t, || get_raw(&raw, &bucket), "NoSuchWebsiteConfiguration").await;
    t.destroy_bucket(&bucket).await;

    assert_no_config(&fresh_get, "fresh bucket");
    assert_status(&fresh_delete, StatusCode::NO_CONTENT, "fresh delete");
    assert_status(&first, StatusCode::OK, "put");
    assert!(first.body.is_empty(), "{:?}", first.body);
    assert_eq!(
        documents.index_document(),
        Some(&index_document("index.html"))
    );
    assert_eq!(
        documents.error_document().map(ErrorDocument::key),
        Some("error.html")
    );
    assert!(documents.routing_rules().is_empty());
    assert!(documents.redirect_all_requests_to().is_none());
    assert_eq!(redirect.redirect_all_requests_to(), Some(&all));
    assert!(redirect.index_document().is_none());
    assert!(redirect.error_document().is_none());
    assert!(redirect.routing_rules().is_empty());
    assert_status(&deleted, StatusCode::NO_CONTENT, "delete");
    assert_no_config(&after_delete, "after delete");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketWebsite.html
#[tokio::test]
async fn bucket_website_routing_rules_round_trip() {
    let t = case("bucket_website_routing_rules_round_trip").await;
    let bucket = t.fresh_bucket().await;
    let rules = vec![
        RoutingRule::builder()
            .condition(Condition::builder().key_prefix_equals("docs/").build())
            .redirect(
                Redirect::builder()
                    .replace_key_prefix_with("documents/")
                    .http_redirect_code("302")
                    .host_name("h.example")
                    .protocol(Protocol::Https)
                    .build(),
            )
            .build(),
        RoutingRule::builder()
            .condition(
                Condition::builder()
                    .http_error_code_returned_equals("404")
                    .build(),
            )
            .redirect(Redirect::builder().replace_key_with("missing.html").build())
            .build(),
        RoutingRule::builder()
            .redirect(Redirect::builder().host_name("other.example").build())
            .build(),
    ];
    put_website(
        &t,
        &bucket,
        WebsiteConfiguration::builder()
            .index_document(index_document("index.html"))
            .error_document(
                ErrorDocument::builder()
                    .key("err/404.html")
                    .build()
                    .unwrap(),
            )
            .set_routing_rules(Some(rules.clone()))
            .build(),
    )
    .await;
    let stored = get_website(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(stored.routing_rules(), rules.as_slice());
    assert_eq!(stored.index_document(), Some(&index_document("index.html")));
    assert_eq!(
        stored.error_document().map(ErrorDocument::key),
        Some("err/404.html")
    );
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
// unverified: HttpRedirectCode accepts 301, 302, 303, 304, 305, 307 and 308 only (a comment in ceph s3-tests quotes the message for 314)
#[tokio::test]
async fn put_bucket_website_validation() {
    let t = case("put_bucket_website_validation").await;
    let bucket = t.fresh_bucket().await;
    let raw = t.raw();
    let index = index_xml("index.html");
    let redirect_code = |code: &str| {
        website_xml(&format!(
            "{index}{}",
            rule_xml(
                "",
                &format!(
                    "<HostName>h.example</HostName><HttpRedirectCode>{code}</HttpRedirectCode>"
                )
            )
        ))
    };
    let rows = [
        (
            "suffix with a slash",
            website_xml(&index_xml("/index.html")),
            "InvalidArgument",
            Some("The IndexDocument Suffix is not well formed"),
        ),
        (
            "RedirectAllRequestsTo with IndexDocument",
            website_xml(&format!(
                "<RedirectAllRequestsTo><HostName>example.com</HostName></RedirectAllRequestsTo>{index}"
            )),
            "InvalidArgument",
            Some(
                "RedirectAllRequestsTo cannot be provided in conjunction with other Routing Rules.",
            ),
        ),
        (
            "no IndexDocument",
            website_xml("<ErrorDocument><Key>error.html</Key></ErrorDocument>"),
            "InvalidArgument",
            Some(
                "A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty",
            ),
        ),
        (
            "Protocol ftp",
            website_xml(&format!(
                "{index}{}",
                rule_xml("", "<Protocol>ftp</Protocol>")
            )),
            "InvalidRequest",
            Some(
                "Invalid protocol, protocol can be http or https. If not defined the protocol will be selected automatically.",
            ),
        ),
        (
            "both Replace members",
            website_xml(&format!(
                "{index}{}",
                rule_xml(
                    "",
                    "<ReplaceKeyPrefixWith>a/</ReplaceKeyPrefixWith><ReplaceKeyWith>b</ReplaceKeyWith>"
                )
            )),
            "InvalidRequest",
            Some("You can only define ReplaceKeyPrefix or ReplaceKey but not both."),
        ),
        (
            "empty Condition",
            website_xml(&format!(
                "{index}{}",
                rule_xml("<Condition></Condition>", "<HostName>h.example</HostName>")
            )),
            "InvalidRequest",
            Some(
                "Condition cannot be empty. To redirect all requests without a condition, the condition element shouldn't be present.",
            ),
        ),
        (
            "empty RoutingRules",
            website_xml(&format!("{index}<RoutingRules></RoutingRules>")),
            "MalformedXML",
            None,
        ),
        (
            "HttpRedirectCode 314",
            redirect_code("314"),
            "InvalidRequest",
            Some(
                "The provided HTTP redirect code (314) is not valid. Valid codes are 3XX except 300.",
            ),
        ),
        (
            "HttpRedirectCode 300",
            redirect_code("300"),
            "InvalidRequest",
            Some(
                "The provided HTTP redirect code (300) is not valid. Valid codes are 3XX except 300.",
            ),
        ),
        ("not xml", "not xml".to_owned(), "MalformedXML", None),
    ];
    let mut results = Vec::new();
    for (what, body, code, message) in rows {
        results.push((
            what,
            put_with_md5(&raw, &bucket, &body).await,
            code,
            message,
        ));
    }
    let accepted = put_with_md5(&raw, &bucket, &redirect_code("307")).await;
    let stored = get_website(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (what, resp, code, message) in &results {
        assert_error(resp, StatusCode::BAD_REQUEST, code, what);
        if let Some(message) = message {
            assert_eq!(
                resp.error_field("Message").as_deref(),
                Some(*message),
                "{what}"
            );
        }
    }
    assert_status(&accepted, StatusCode::OK, "HttpRedirectCode 307");
    assert_eq!(stored.index_document(), Some(&index_document("index.html")));
    assert_eq!(
        stored.routing_rules(),
        [RoutingRule::builder()
            .redirect(
                Redirect::builder()
                    .host_name("h.example")
                    .http_redirect_code("307")
                    .build()
            )
            .build()]
    );
}

// unverified: a missing bucket answers NoSuchBucket on the three operations; an IAM user without policies is denied all three; Content-MD5 is checked when sent and not required
#[tokio::test]
async fn bucket_website_errors() {
    let t = case("bucket_website_errors").await;
    let bucket = t.fresh_bucket().await;
    let missing = random_bucket_name();
    let body = website_xml(&index_xml("index.html"));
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
    let wrong_md5 = put_raw(
        &root,
        &bucket,
        &body,
        &[("content-md5", &BASE64.encode([0u8; 16]))],
    )
    .await;
    let after_wrong = get_raw(&root, &bucket).await;
    let no_digest = put_raw(&root, &bucket, &body, &[]).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    for (what, resp) in [
        ("PutBucketWebsite", &missing_put),
        ("GetBucketWebsite", &missing_get),
        ("DeleteBucketWebsite", &missing_delete),
    ] {
        assert_error(resp, StatusCode::NOT_FOUND, "NoSuchBucket", what);
    }
    for (what, resp) in [
        ("GetBucketWebsite", &denied_get),
        ("PutBucketWebsite", &denied_put),
        ("DeleteBucketWebsite", &denied_delete),
    ] {
        assert_error(resp, StatusCode::FORBIDDEN, "AccessDenied", what);
    }
    assert_error(
        &wrong_md5,
        StatusCode::BAD_REQUEST,
        "BadDigest",
        "wrong Content-MD5",
    );
    assert_no_config(&after_wrong, "after the refused put");
    assert_status(&no_digest, StatusCode::OK, "no integrity header");
}
