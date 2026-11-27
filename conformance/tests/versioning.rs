use aws_sdk_s3::operation::get_bucket_versioning::GetBucketVersioningOutput;
use aws_sdk_s3::types::BucketVersioningStatus;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawResponse, Target, case, random_bucket_name, set_versioning};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

fn versioning_xml(inner: &str) -> String {
    format!(
        "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{inner}</VersioningConfiguration>"
    )
}

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

async fn put_raw(t: &Target, bucket: &str, body: &str, headers: &[(&str, &str)]) -> RawResponse {
    let mut req = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}?versioning"))
        .header("content-md5", &content_md5(body));
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.body(body.to_owned()).send().await
}

async fn get_versioning(t: &Target, bucket: &str) -> GetBucketVersioningOutput {
    t.client
        .get_bucket_versioning()
        .bucket(bucket)
        .send()
        .await
        .unwrap_or_else(|e| panic!("getting versioning of {bucket}: {e:?}"))
}

fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, name: &str) {
    assert_eq!(resp.status, status, "{name}");
    assert_eq!(resp.error_code().as_deref(), Some(code), "{name}");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html
#[tokio::test]
async fn versioning_state_machine() {
    let t = case("versioning_state_machine").await;
    let bucket = t.fresh_bucket().await;
    let initial = get_versioning(&t, &bucket).await;
    let raw_get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?versioning"))
        .send()
        .await;
    let enable = put_raw(
        &t,
        &bucket,
        &versioning_xml("<Status>Enabled</Status>"),
        &[],
    )
    .await;
    let enabled = get_versioning(&t, &bucket).await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Suspended).await;
    let suspended = get_versioning(&t, &bucket).await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Enabled).await;
    let reenabled = get_versioning(&t, &bucket).await;
    let again = put_raw(
        &t,
        &bucket,
        &versioning_xml("<Status>Enabled</Status>"),
        &[],
    )
    .await;
    let still_enabled = get_versioning(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(initial.status(), None);
    assert_eq!(initial.mfa_delete(), None);
    assert_eq!(raw_get.status, StatusCode::OK);
    let text = std::str::from_utf8(&raw_get.body).expect("utf-8 body");
    let doc = roxmltree::Document::parse(text).expect("xml body");
    assert_eq!(
        doc.root_element().tag_name().name(),
        "VersioningConfiguration",
        "{text}"
    );
    assert!(!text.contains("<Status>"), "{text}");
    assert_eq!(enable.status, StatusCode::OK);
    assert!(enable.body.is_empty(), "{:?}", enable.body);
    assert_eq!(enabled.status(), Some(&BucketVersioningStatus::Enabled));
    assert_eq!(suspended.status(), Some(&BucketVersioningStatus::Suspended));
    assert_eq!(reenabled.status(), Some(&BucketVersioningStatus::Enabled));
    assert_eq!(again.status, StatusCode::OK);
    assert_eq!(
        still_enabled.status(),
        Some(&BucketVersioningStatus::Enabled)
    );
}

// unverified: Suspended is accepted on a never-versioned bucket
#[tokio::test]
async fn suspend_never_versioned_bucket() {
    let t = case("suspend_never_versioned_bucket").await;
    let bucket = t.fresh_bucket().await;
    let resp = put_raw(
        &t,
        &bucket,
        &versioning_xml("<Status>Suspended</Status>"),
        &[],
    )
    .await;
    let state = get_versioning(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(state.status(), Some(&BucketVersioningStatus::Suspended));
}

// unverified: IllegalVersioningConfigurationException for a missing Status, MalformedXML for an unknown one
#[tokio::test]
async fn versioning_invalid_configurations() {
    let t = case("versioning_invalid_configurations").await;
    let bucket = t.fresh_bucket().await;
    let missing = put_raw(&t, &bucket, &versioning_xml(""), &[]).await;
    let disabled = put_raw(
        &t,
        &bucket,
        &versioning_xml("<Status>Disabled</Status>"),
        &[],
    )
    .await;
    let not_xml = put_raw(&t, &bucket, "not xml", &[]).await;
    let bad_digest = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}?versioning"))
        .header("content-md5", &BASE64.encode([0u8; 16]))
        .body(versioning_xml("<Status>Enabled</Status>"))
        .send()
        .await;
    let state = get_versioning(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &missing,
        StatusCode::BAD_REQUEST,
        "IllegalVersioningConfigurationException",
        "missing Status",
    );
    assert_error(
        &disabled,
        StatusCode::BAD_REQUEST,
        "MalformedXML",
        "Status Disabled",
    );
    assert_error(&not_xml, StatusCode::BAD_REQUEST, "MalformedXML", "not xml");
    assert_error(
        &bad_digest,
        StatusCode::BAD_REQUEST,
        "BadDigest",
        "wrong Content-MD5",
    );
    assert_eq!(state.status(), None);
}

// unverified: 404 NoSuchBucket from PutBucketVersioning and GetBucketVersioning on a missing bucket
#[tokio::test]
async fn versioning_missing_bucket() {
    let t = case("versioning_missing_bucket").await;
    let bucket = random_bucket_name();
    let put = put_raw(
        &t,
        &bucket,
        &versioning_xml("<Status>Enabled</Status>"),
        &[],
    )
    .await;
    let get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?versioning"))
        .send()
        .await;

    assert_error(&put, StatusCode::NOT_FOUND, "NoSuchBucket", "put");
    assert_error(&get, StatusCode::NOT_FOUND, "NoSuchBucket", "get");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html
#[tokio::test]
async fn versioning_unsupported_inputs_are_501() {
    let t = case("versioning_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let enabled = versioning_xml("<Status>Enabled</Status>");
    let mut results = Vec::new();
    for (name, body, headers) in [
        (
            "MfaDelete Enabled",
            versioning_xml("<Status>Enabled</Status><MfaDelete>Enabled</MfaDelete>"),
            &[][..],
        ),
        (
            "MfaDelete Disabled",
            versioning_xml("<Status>Enabled</Status><MfaDelete>Disabled</MfaDelete>"),
            &[][..],
        ),
        (
            "x-amz-mfa",
            enabled.clone(),
            &[("x-amz-mfa", "123456 654321")][..],
        ),
        (
            "x-amz-expected-bucket-owner on PUT",
            enabled.clone(),
            &[("x-amz-expected-bucket-owner", "123456789012")][..],
        ),
    ] {
        results.push((name, put_raw(&t, &bucket, &body, headers).await));
    }
    results.push((
        "x-amz-expected-bucket-owner on GET",
        t.raw()
            .request(Method::GET, &format!("/{bucket}?versioning"))
            .header("x-amz-expected-bucket-owner", "123456789012")
            .send()
            .await,
    ));
    let state = get_versioning(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", name);
    }
    assert_eq!(state.status(), None);
}
