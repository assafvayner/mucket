use std::time::{Duration, SystemTime};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    SignableBody, SignableRequest, SignatureLocation, SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use conformance::{Target, case, put, random_bucket_name};
use http::{Method, StatusCode};

#[tokio::test]
async fn health_endpoint() {
    let t = case("health_endpoint").await;
    if t.is_aws {
        return;
    }
    let resp = t
        .raw()
        .request(Method::GET, "/-/health")
        .unsigned()
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(&resp.body[..], b"ok");
}

// source: observed on AWS 2026-11-30 run 2 (307)
#[tokio::test]
async fn unsigned_request_is_denied() {
    let t = case("unsigned_request_is_denied").await;
    let resp = t.raw().request(Method::GET, "/").unsigned().send().await;
    if t.is_aws {
        assert_eq!(resp.status, StatusCode::TEMPORARY_REDIRECT);
        return;
    }
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
    assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"));
}

// unverified: 404 NoSuchBucket for an unsigned request
#[tokio::test]
async fn unsigned_request_for_missing_bucket() {
    let t = case("unsigned_request_for_missing_bucket").await;
    let bucket = format!("no-such-bucket-{}", random_bucket_name());
    let resp = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k"))
        .unsigned()
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
    assert_eq!(resp.error_code().as_deref(), Some("NoSuchBucket"));
}

#[tokio::test]
async fn unknown_access_key() {
    let t = case("unknown_access_key").await;
    let resp = t
        .raw()
        .request(Method::GET, "/")
        .sign_with("AKIAUNKNOWN0000000000", "x")
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
    assert_eq!(resp.error_code().as_deref(), Some("InvalidAccessKeyId"));
}

#[tokio::test]
async fn wrong_secret() {
    let t = case("wrong_secret").await;
    let resp = t
        .raw()
        .request(Method::GET, "/")
        .sign_with(&t.access_key, "wrong-secret")
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
    assert_eq!(resp.error_code().as_deref(), Some("SignatureDoesNotMatch"));
}

#[tokio::test]
async fn skewed_clock() {
    let t = case("skewed_clock").await;
    let resp = t
        .raw()
        .request(Method::GET, "/")
        .sign_at(SystemTime::now() - Duration::from_secs(20 * 60))
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
    assert_eq!(resp.error_code().as_deref(), Some("RequestTimeTooSkewed"));
}

#[tokio::test]
async fn wrong_region_in_signature() {
    let t = case("wrong_region_in_signature").await;
    let other = if t.region == "eu-west-1" {
        "us-west-2"
    } else {
        "eu-west-1"
    };
    let resp = t
        .raw()
        .request(Method::GET, "/")
        .sign_region(other)
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        resp.error_code().as_deref(),
        Some("AuthorizationHeaderMalformed")
    );
}

#[tokio::test]
async fn unsupported_operation_is_501() {
    let t = case("unsupported_operation_is_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let resp = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?inventory"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    assert_eq!(resp.status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(resp.error_code().as_deref(), Some("NotImplemented"));
}

#[tokio::test]
async fn unsigned_unsupported_operation_is_denied() {
    let t = case("unsigned_unsupported_operation_is_denied").await;
    let bucket = t.fresh_bucket().await;
    let resp = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?inventory"))
        .unsigned()
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
    assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"));
}

#[tokio::test]
async fn request_ids_are_present_and_consistent() {
    let t = case("request_ids_are_present_and_consistent").await;
    let bucket = format!("no-such-bucket-{}", random_bucket_name());
    let resp = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?location"))
        .send()
        .await;
    let request_id = resp.header("x-amz-request-id").unwrap_or_default();
    let id_2 = resp.header("x-amz-id-2").unwrap_or_default();
    assert!(!request_id.is_empty(), "x-amz-request-id missing");
    assert!(!id_2.is_empty(), "x-amz-id-2 missing");
    assert_eq!(resp.error_field("RequestId").as_deref(), Some(request_id));
    assert_eq!(resp.error_field("HostId").as_deref(), Some(id_2));
}

/// A presigned GET URL for `path` whose credential scope names `service`.
fn presigned_url(t: &Target, path: &str, service: &str) -> String {
    let url = format!("{}{path}", t.endpoint);
    let identity = Credentials::new(&t.access_key, &t.secret_key, None, None, "conformance").into();
    let mut settings = SigningSettings::default();
    settings.signature_location = SignatureLocation::QueryParams;
    settings.expires_in = Some(Duration::from_secs(300));
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(&t.region)
        .name(service)
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .unwrap()
        .into();
    let host = url
        .split("://")
        .nth(1)
        .and_then(|rest| rest.split('/').next())
        .unwrap()
        .to_owned();
    let signable = SignableRequest::new(
        "GET",
        &url,
        [("host", host.as_str())].into_iter(),
        SignableBody::UnsignedPayload,
    )
    .unwrap();
    let (instructions, _) = sign(signable, &params).unwrap().into_parts();
    let mut req = http::Request::builder().uri(&url).body(()).unwrap();
    instructions.apply_to_request_http1x(&mut req);
    req.uri().to_string()
}

// unverified: an S3 request presigned with a credential scope for another service is refused, also when an Authorization header naming s3 rides along; Mucket answers 403 AccessDenied (AWS's code for it is not documented, so the AWS run returns early)
#[tokio::test]
async fn presigned_scope_must_name_s3() {
    let t = case("presigned_scope_must_name_s3").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let http = reqwest::Client::new();
    let mut results = Vec::new();
    for service in ["s3", "iam", "sts"] {
        let url = presigned_url(&t, &format!("/{bucket}/k"), service);
        let resp = http.get(&url).send().await.unwrap();
        let status = resp.status();
        let body = resp.text().await.unwrap();
        results.push((service, status, body));
    }
    let decoy = format!(
        "AWS4-HMAC-SHA256 Credential={}/20261128/{}/s3/aws4_request, SignedHeaders=host, Signature=00",
        t.access_key, t.region
    );
    for service in ["iam", "sts"] {
        let url = presigned_url(&t, &format!("/{bucket}/k"), service);
        let resp = http
            .get(&url)
            .header("authorization", &decoy)
            .send()
            .await
            .unwrap();
        let status = resp.status();
        let body = resp.text().await.unwrap();
        results.push((service, status, body));
    }
    t.destroy_bucket(&bucket).await;

    for (service, status, body) in &results {
        if *service == "s3" {
            assert_eq!(*status, StatusCode::OK, "{service}: {body}");
            assert_eq!(body, "data");
        } else {
            assert_eq!(*status, StatusCode::FORBIDDEN, "{service}: {body}");
            assert!(
                body.contains("<Code>AccessDenied</Code>"),
                "{service}: {body}"
            );
        }
    }
}
