use std::time::{Duration, SystemTime};

use conformance::{case, random_bucket_name};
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

#[tokio::test]
async fn unsigned_request_is_denied() {
    let t = case("unsigned_request_is_denied").await;
    let resp = t.raw().request(Method::GET, "/").unsigned().send().await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
    assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"));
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
async fn unsupported_operation_is_501() {
    let t = case("unsupported_operation_is_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let resp = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?lifecycle"))
        .send()
        .await;
    t.client
        .delete_bucket()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(resp.error_code().as_deref(), Some("NotImplemented"));
}

#[tokio::test]
async fn unsigned_unsupported_operation_is_denied() {
    let t = case("unsigned_unsupported_operation_is_denied").await;
    let bucket = t.fresh_bucket().await;
    let resp = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?lifecycle"))
        .unsigned()
        .send()
        .await;
    t.client
        .delete_bucket()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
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
