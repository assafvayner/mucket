// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: 2023-2026 The s3s Authors

//! Header authentication (`Authorization`), v2 and v4, including the raw-path fallback
//! and the signed-host rules.

use super::common::*;
use crate::ops::signature::*;

use crate::auth::SecretKey;
use crate::auth::signature::Signature;
use crate::error::S3ErrorCode;
use crate::http::Body;
use hyper::{Method, Uri};
use s3s_sigv2::AuthorizationV2;
use s3s_sigv4::AmzDate;

#[test]
fn raw_path_fallback_rejects_missing_or_mismatched_signatures() {
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let amz_date = AmzDate::parse("20130524T000000Z").unwrap();
    let method = Method::GET;
    let headers = [
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
    ];

    let canonical_request = s3s_sigv4::create_canonical_request(
        method.as_str(),
        "/test-bucket/path",
        &[] as &[(&str, &str)],
        headers,
        s3s_sigv4::Payload::Unsigned,
    );
    let verifier = SignatureVerificationContext::new(
        Signature::from_hex("0000000000000000000000000000000000000000000000000000000000000000").unwrap(),
        "/test-bucket/path",
        &secret_key,
        &amz_date,
        "us-east-1",
        "s3",
    );
    let err = verifier
        .verify_with_raw_path_fallback(&canonical_request, || panic!("raw fallback should not be attempted"))
        .expect_err("signature mismatch without raw reserved characters should be rejected");
    assert_eq!(err.code(), &S3ErrorCode::SignatureDoesNotMatch);

    let canonical_request = s3s_sigv4::create_canonical_request(
        method.as_str(),
        "/test-bucket/path=",
        &[] as &[(&str, &str)],
        headers,
        s3s_sigv4::Payload::Unsigned,
    );
    let verifier = SignatureVerificationContext::new(
        Signature::from_hex("0000000000000000000000000000000000000000000000000000000000000000").unwrap(),
        "/test-bucket/path=",
        &secret_key,
        &amz_date,
        "us-east-1",
        "s3",
    );
    let err = verifier
        .verify_with_raw_path_fallback(&canonical_request, || {
            s3s_sigv4::create_canonical_request_with_raw_uri_path(
                method.as_str(),
                "/test-bucket/path=",
                &[] as &[(&str, &str)],
                headers,
                s3s_sigv4::Payload::Unsigned,
            )
        })
        .expect_err("raw fallback signature mismatch should be rejected");
    assert_eq!(err.code(), &S3ErrorCode::SignatureDoesNotMatch);
}

#[tokio::test]
async fn sig_v2_header_auth_rejected_when_disabled() {
    let config = sig_v2_test_config(false);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let headers = headers_from_slice(&[("authorization", "AWS AKIAIOSFODNN7EXAMPLE:qgk2+6Sv9/oM7G3qLEjTH1a1l1g=")]);
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, None, &method, &uri, &mut body, None, &headers, None);

    let err = cx
        .v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect_err("SigV2 must be rejected when disabled");
    assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
}

#[tokio::test]
async fn sig_v2_passes_gate_when_enabled() {
    let config = sig_v2_test_config(true);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");

    // When SigV2 is explicitly enabled, the gate passes and the request proceeds to
    // signature verification; without an auth provider it fails at the auth
    // lookup with NotImplemented, not AccessDenied. The date must be fresh
    // to pass the freshness check first.
    let date = fmt_rfc1123(time::OffsetDateTime::now_utc());
    let headers = headers_from_slice(&[
        ("authorization", "AWS AKIAIOSFODNN7EXAMPLE:qgk2+6Sv9/oM7G3qLEjTH1a1l1g="),
        ("date", &date),
    ]);
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, None, &method, &uri, &mut body, None, &headers, None);

    let err = cx
        .v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect_err("header auth without provider should fail at auth lookup");
    assert_eq!(err.code(), &S3ErrorCode::NotImplemented);
}

#[tokio::test]
async fn sig_v2_header_auth_accepts_fresh_date() {
    use crate::auth::SimpleAuth;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: crate::auth::SecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());

    let date = fmt_rfc1123(time::OffsetDateTime::now_utc());
    let signature = sig_v2_header_auth_signature(&secret_key, &date);
    let headers = headers_from_slice(&[("authorization", &format!("AWS {access_key}:{signature}")), ("date", &date)]);

    let config = sig_v2_test_config(true);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, Some(&auth), &method, &uri, &mut body, None, &headers, None);

    let cred = cx
        .v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect("a fresh date with a valid signature must pass");
    assert_eq!(cred.access_key, access_key);
}

#[tokio::test]
async fn sig_v2_header_auth_rejects_stale_date() {
    use crate::auth::SimpleAuth;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: crate::auth::SecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());

    let stale = time::OffsetDateTime::now_utc() - time::Duration::hours(2);
    let date = fmt_rfc1123(stale);
    let signature = sig_v2_header_auth_signature(&secret_key, &date);
    let headers = headers_from_slice(&[("authorization", &format!("AWS {access_key}:{signature}")), ("date", &date)]);

    let config = sig_v2_test_config(true);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, Some(&auth), &method, &uri, &mut body, None, &headers, None);

    let err = cx
        .v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect_err("a stale date must be rejected");
    assert_eq!(err.code(), &S3ErrorCode::RequestTimeTooSkewed);
}

#[tokio::test]
async fn sig_v2_rejects_an_appended_unsigned_amz_header() {
    use crate::auth::SimpleAuth;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: crate::auth::SecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());

    let date = fmt_rfc1123(time::OffsetDateTime::now_utc());
    let signature = sig_v2_header_auth_signature(&secret_key, &date);
    let authorization = format!("AWS {access_key}:{signature}");
    let config = sig_v2_test_config(true);

    // Control: the signed request passes, so the fixtures are valid.
    let headers = headers_from_slice(&[("authorization", &authorization), ("date", &date)]);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, Some(&auth), &method, &uri, &mut body, None, &headers, None);
    cx.v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect("the signed request must pass");

    // The same signed request with one appended `x-amz-*` header must fail verification.
    let headers = headers_from_slice(&[
        ("authorization", &authorization),
        ("date", &date),
        ("x-amz-copy-source", "/source-bucket/source-key"),
    ]);
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, Some(&auth), &method, &uri, &mut body, None, &headers, None);
    let err = cx
        .v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect_err("an appended x-amz-* header must break the SigV2 signature");
    assert_eq!(err.code(), &S3ErrorCode::SignatureDoesNotMatch);
}

#[tokio::test]
async fn sig_v2_header_auth_rejects_future_date() {
    use crate::auth::SimpleAuth;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: crate::auth::SecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());

    let future = time::OffsetDateTime::now_utc() + time::Duration::hours(2);
    let date = fmt_rfc1123(future);
    let signature = sig_v2_header_auth_signature(&secret_key, &date);
    let headers = headers_from_slice(&[("authorization", &format!("AWS {access_key}:{signature}")), ("date", &date)]);

    let config = sig_v2_test_config(true);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, Some(&auth), &method, &uri, &mut body, None, &headers, None);

    let err = cx
        .v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect_err("a future date must be rejected");
    assert_eq!(err.code(), &S3ErrorCode::RequestTimeTooSkewed);
}

#[tokio::test]
async fn sig_v2_header_auth_rejects_invalid_date_format() {
    use crate::auth::SimpleAuth;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: crate::auth::SecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());

    let date = "not-a-date";
    let headers = headers_from_slice(&[("authorization", &format!("AWS {access_key}:whatever")), ("date", date)]);

    let config = sig_v2_test_config(true);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, Some(&auth), &method, &uri, &mut body, None, &headers, None);

    let err = cx
        .v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect_err("an unparseable date must be rejected");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn sig_v2_header_auth_prefers_x_amz_date() {
    use crate::auth::SimpleAuth;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: crate::auth::SecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());

    // x-amz-date is authoritative: a stale `Date` header must be ignored
    // when x-amz-date is present and fresh.
    let x_amz_date = fmt_current_amz_date(time::OffsetDateTime::now_utc());
    let stale_date = fmt_rfc1123(time::OffsetDateTime::now_utc() - time::Duration::hours(2));
    let string_to_sign = s3s_sigv2::create_string_to_sign(
        s3s_sigv2::Mode::HeaderAuth,
        "GET",
        "/test.txt",
        None,
        &[("x-amz-date", &x_amz_date)],
        None,
    );
    let signature = s3s_sigv2::calculate_signature(secret_key.expose(), &string_to_sign);
    let headers = headers_from_slice(&[
        ("authorization", &format!("AWS {access_key}:{signature}")),
        ("date", &stale_date),
        ("x-amz-date", &x_amz_date),
    ]);

    let config = sig_v2_test_config(true);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let mut body = Body::empty();
    let mut cx = sig_v2_test_context(&config, Some(&auth), &method, &uri, &mut body, None, &headers, None);

    let cred = cx
        .v2_check()
        .await
        .expect("v2 header auth must be detected")
        .expect("a fresh x-amz-date must win over a stale Date header");
    assert_eq!(cred.access_key, access_key);
}

fn fmt_rfc1123(odt: time::OffsetDateTime) -> String {
    use time::format_description::FormatItem;
    use time::macros::format_description;
    const RFC1123: &[FormatItem<'_>] =
        format_description!("[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT");
    odt.format(RFC1123).expect("valid RFC 1123 date")
}

fn sig_v2_header_auth_signature(secret_key: &crate::auth::SecretKey, date: &str) -> String {
    let string_to_sign =
        s3s_sigv2::create_string_to_sign(s3s_sigv2::Mode::HeaderAuth, "GET", "/test.txt", None, &[("date", date)], None);
    s3s_sigv2::calculate_signature(secret_key.expose(), &string_to_sign)
}

#[tokio::test]
async fn v4_header_auth_with_port_in_signed_host() {
    // Header-auth counterpart of the signature-invariant nail above.
    use crate::auth::SecretKey;
    use crate::auth::SimpleAuth;
    use crate::config::{S3ConfigProvider, StaticConfigProvider};
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::default());

    let method = Method::GET;
    let uri = Uri::from_static("https://user.fs.example.com:19000/test.txt");
    let decoded_uri_path = "/test.txt";
    let raw_uri_path = "/test.txt";
    let amz_date = AmzDate::parse(&fmt_current_amz_date(time::OffsetDateTime::now_utc()))
        .expect("current time should produce a valid x-amz-date");
    let amz_date_str = amz_date.fmt_iso8601();
    let host = "user.fs.example.com:19000";
    let payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let signed_headers = [
        ("host", host),
        ("x-amz-content-sha256", payload_hash),
        ("x-amz-date", amz_date_str.as_str()),
    ];
    let canonical_request = s3s_sigv4::create_canonical_request(
        method.as_str(),
        decoded_uri_path,
        &[] as &[(&str, &str)],
        signed_headers,
        s3s_sigv4::Payload::SingleChunk(payload_hash),
    );
    let string_to_sign = s3s_sigv4::create_string_to_sign(&canonical_request, &amz_date, "us-east-1", "s3");
    let signature = s3s_sigv4::calculate_signature(&string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3");
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{}/us-east-1/s3/aws4_request, \
         SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
        amz_date.fmt_date(),
        signature.as_str(),
    );

    let headers = headers_from_slice(&[
        ("host", host),
        ("x-amz-content-sha256", payload_hash),
        ("x-amz-date", amz_date_str.as_str()),
        ("authorization", authorization.as_str()),
    ]);
    let mut body = Body::empty();
    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_11,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &headers,
        decoded_uri_path,
        raw_uri_path,
        vh_bucket: Some("user"),
        content_length: None,
        mime: None,
        decoded_content_length: None,
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };

    let cred = cx
        .v4_check()
        .await
        .expect("header auth must be detected")
        .expect("the raw Host value with its port must be used for verification");
    assert_eq!(cred.access_key, access_key);
}

#[tokio::test]
async fn v4_header_auth_rejects_wrong_region() {
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let auth = crate::ops::tests::NeverGetSecretKeyAuth;
    let s3_config = S3Config {
        presigned_url_max_skew_time_secs: u32::MAX,
        expected_region: Some("us-west-2".parse().expect("valid test region")),
        ..Default::default()
    };
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(s3_config)));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );
    let headers = headers_from_slice(&[
        ("authorization", authorization.as_str()),
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
    ]);
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let mut body = Body::empty();
    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_11,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &headers,
        decoded_uri_path: "/test.txt",
        raw_uri_path: "/test.txt",
        vh_bucket: None,
        content_length: Some(0),
        mime: None,
        decoded_content_length: None,
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };

    let err = cx
        .v4_check_header_auth()
        .await
        .expect_err("header signature for another region should be rejected");
    assert_eq!(err.code(), &S3ErrorCode::AuthorizationHeaderMalformed);
}

#[tokio::test]
async fn v4_header_auth_rejects_unsupported_algorithm() {
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let auth = crate::ops::tests::NeverGetSecretKeyAuth;
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(S3Config::default())));

    for algorithm in ["OTHER", "aws4-hmac-sha256", "AWS4-ECDSA-P256-SHA256"] {
        let authorization = format!(
            "{algorithm} Credential={access_key}/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        let headers = headers_from_slice(&[
            ("authorization", authorization.as_str()),
            ("host", "s3.amazonaws.com"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
            ("x-amz-date", "20130524T000000Z"),
        ]);
        let method = Method::GET;
        let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
        let mut body = Body::empty();
        let mut cx = SignatureContext {
            auth: Some(&auth),
            config: &config,
            req_version: ::http::Version::HTTP_11,
            req_method: &method,
            req_uri: &uri,
            req_body: &mut body,
            qs: None,
            hs: &headers,
            decoded_uri_path: "/test.txt",
            raw_uri_path: "/test.txt",
            vh_bucket: None,
            content_length: Some(0),
            mime: None,
            decoded_content_length: None,
            transformed_body: None,
            multipart: None,
            trailing_headers: None,
        };

        let err = cx
            .v4_check_header_auth()
            .await
            .expect_err("header auth with a non-SigV4 algorithm token should be rejected");
        assert_eq!(err.code(), &S3ErrorCode::NotImplemented, "algorithm {algorithm}");
    }
}

#[tokio::test]
async fn v4_header_auth_accepts_configured_service() {
    use crate::auth::SecretKey;
    use crate::auth::SimpleAuth;
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());
    let s3_config = S3Config {
        presigned_url_max_skew_time_secs: u32::MAX,
        expected_region: Some("us-east-1".parse().expect("valid test region")),
        sig_v4_allowed_services: vec!["s3".to_owned(), "sts".to_owned(), "s3tables".to_owned()],
        ..Default::default()
    };
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(s3_config)));

    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let decoded_uri_path = "/test.txt";
    let raw_uri_path = "/test.txt";
    let amz_date = AmzDate::parse("20130524T000000Z").unwrap();
    let headers_for_signing = [
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
    ];
    let canonical_request = s3s_sigv4::create_canonical_request(
        method.as_str(),
        decoded_uri_path,
        &[] as &[(&str, &str)],
        headers_for_signing,
        s3s_sigv4::Payload::Unsigned,
    );
    let string_to_sign = s3s_sigv4::create_string_to_sign(&canonical_request, &amz_date, "us-east-1", "s3tables");
    let signature = s3s_sigv4::calculate_signature(&string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3tables");
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/20130524/us-east-1/s3tables/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
        signature.as_str(),
    );
    let headers = headers_from_slice(&[
        ("authorization", authorization.as_str()),
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
    ]);

    let mut body = Body::empty();
    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_11,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &headers,
        decoded_uri_path,
        raw_uri_path,
        vh_bucket: None,
        content_length: Some(0),
        mime: None,
        decoded_content_length: None,
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };

    let cred = cx
        .v4_check_header_auth()
        .await
        .expect("configured SigV4 service should be accepted");
    assert_eq!(cred.access_key, access_key);
    assert_eq!(cred.service.as_deref(), Some("s3tables"));
}

#[tokio::test]
async fn v4_header_auth_accepts_standard_and_raw_uri_path_signatures() {
    use crate::auth::SecretKey;
    use crate::auth::SimpleAuth;
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());
    let s3_config = S3Config {
        presigned_url_max_skew_time_secs: u32::MAX,
        expected_region: Some("us-east-1".parse().expect("valid test region")),
        ..Default::default()
    };
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(s3_config)));

    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test-bucket/path/sitemap.xmlage=");
    let decoded_uri_path = "/test-bucket/path/sitemap.xmlage=";
    let raw_uri_path = "/test-bucket/path/sitemap.xmlage=";
    let amz_date = AmzDate::parse("20130524T000000Z").unwrap();
    let headers_for_signing = [
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
    ];

    let canonical_requests = [
        s3s_sigv4::create_canonical_request(
            method.as_str(),
            decoded_uri_path,
            &[] as &[(&str, &str)],
            headers_for_signing,
            s3s_sigv4::Payload::Unsigned,
        ),
        s3s_sigv4::create_canonical_request_with_raw_uri_path(
            method.as_str(),
            raw_uri_path,
            &[] as &[(&str, &str)],
            headers_for_signing,
            s3s_sigv4::Payload::Unsigned,
        ),
    ];

    for canonical_request in canonical_requests {
        let string_to_sign = s3s_sigv4::create_string_to_sign(&canonical_request, &amz_date, "us-east-1", "s3");
        let signature = s3s_sigv4::calculate_signature(&string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3");
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={access_key}/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
            signature.as_str(),
        );
        let headers = headers_from_slice(&[
            ("authorization", authorization.as_str()),
            ("host", "s3.amazonaws.com"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
            ("x-amz-date", "20130524T000000Z"),
        ]);

        let mut body = Body::empty();
        let mut cx = SignatureContext {
            auth: Some(&auth),
            config: &config,
            req_version: ::http::Version::HTTP_11,
            req_method: &method,
            req_uri: &uri,
            req_body: &mut body,
            qs: None,
            hs: &headers,
            decoded_uri_path,
            raw_uri_path,
            vh_bucket: None,
            content_length: Some(0),
            mime: None,
            decoded_content_length: None,
            transformed_body: None,
            multipart: None,
            trailing_headers: None,
        };

        let cred = cx
            .v4_check_header_auth()
            .await
            .expect("valid SigV4 auth with a raw '=' URI path should succeed");
        assert_eq!(cred.access_key, access_key);
    }
}

#[tokio::test]
async fn v4_header_auth_accepts_rest_base64_content_sha256() {
    use crate::auth::SecretKey;
    use crate::auth::SimpleAuth;
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use bytes::Bytes;
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());
    let s3_config = S3Config {
        presigned_url_max_skew_time_secs: u32::MAX,
        ..Default::default()
    };
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(s3_config)));

    let method = Method::POST;
    let uri = Uri::from_static("https://s3.amazonaws.com/iceberg/v1/catalog/commit");
    let path = "/iceberg/v1/catalog/commit";
    let body_data = b"hello world";
    let payload_hash = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
    let content_sha256 = "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=";
    let amz_date = AmzDate::parse("20130524T000000Z").unwrap();
    let headers_for_signing = [
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", content_sha256),
        ("x-amz-date", "20130524T000000Z"),
    ];
    let canonical_request = s3s_sigv4::create_canonical_request(
        method.as_str(),
        path,
        &[] as &[(&str, &str)],
        headers_for_signing,
        s3s_sigv4::Payload::SingleChunk(payload_hash),
    );
    let string_to_sign = s3s_sigv4::create_string_to_sign(&canonical_request, &amz_date, "us-east-1", "s3");
    let signature = s3s_sigv4::calculate_signature(&string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3");
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
        signature.as_str(),
    );

    let headers = headers_from_slice(&[
        ("authorization", authorization.as_str()),
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", content_sha256),
        ("x-amz-date", "20130524T000000Z"),
    ]);
    let mut body = Body::from(Bytes::from_static(body_data));
    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_11,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &headers,
        decoded_uri_path: path,
        raw_uri_path: path,
        vh_bucket: None,
        content_length: Some(body_data.len() as u64),
        mime: None,
        decoded_content_length: None,
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };
    let cred = cx
        .v4_check_header_auth()
        .await
        .expect("valid REST SigV4 base64 content checksum should succeed");
    assert_eq!(cred.access_key, access_key);
    let stored = cx
        .req_body
        .store_all_limited(100)
        .await
        .expect("valid REST payload checksum should remain readable");
    assert_eq!(stored, &body_data[..]);
}

#[tokio::test]
async fn v4_header_auth_uses_http2_authority_for_signed_host() {
    use crate::auth::SecretKey;
    use crate::auth::SimpleAuth;
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());
    let s3_config = S3Config {
        presigned_url_max_skew_time_secs: u32::MAX,
        ..Default::default()
    };
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(s3_config)));

    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test-bucket/path/sitemap.xmlage=");
    let decoded_uri_path = "/test-bucket/path/sitemap.xmlage=";
    let raw_uri_path = "/test-bucket/path/sitemap.xmlage=";
    let amz_date = AmzDate::parse("20130524T000000Z").unwrap();
    let headers_for_signing = [
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
    ];
    let canonical_request = s3s_sigv4::create_canonical_request(
        method.as_str(),
        decoded_uri_path,
        &[] as &[(&str, &str)],
        headers_for_signing,
        s3s_sigv4::Payload::Unsigned,
    );
    let string_to_sign = s3s_sigv4::create_string_to_sign(&canonical_request, &amz_date, "us-east-1", "s3");
    let signature = s3s_sigv4::calculate_signature(&string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3");
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
        signature.as_str(),
    );
    let headers = headers_from_slice(&[
        ("authorization", authorization.as_str()),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
    ]);

    let mut body = Body::empty();
    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_2,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &headers,
        decoded_uri_path,
        raw_uri_path,
        vh_bucket: None,
        content_length: Some(0),
        mime: None,
        decoded_content_length: None,
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };

    let cred = cx
        .v4_check_header_auth()
        .await
        .expect("HTTP/2 authority should be used for a signed host header");
    assert_eq!(cred.access_key, access_key);
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn v4_header_auth_raw_uri_path_signature_seeds_streaming_body() {
    use crate::auth::SecretKey;
    use crate::auth::SimpleAuth;
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use bytes::Bytes;
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());
    let s3_config = S3Config {
        presigned_url_max_skew_time_secs: u32::MAX,
        ..Default::default()
    };
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(s3_config)));

    let method = Method::PUT;
    let uri = Uri::from_static("https://s3.amazonaws.com/test-bucket/path/sitemap.xmlage=");
    let decoded_uri_path = "/test-bucket/path/sitemap.xmlage=";
    let raw_uri_path = "/test-bucket/path/sitemap.xmlage=";
    let amz_date = AmzDate::parse("20130524T000000Z").unwrap();
    let chunk_data = Bytes::from_static(b"hello");
    let decoded_content_length = chunk_data.len();
    let headers_for_signing = [
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
        ("x-amz-decoded-content-length", "5"),
    ];

    let standard_canonical_request = s3s_sigv4::create_canonical_request(
        method.as_str(),
        decoded_uri_path,
        &[] as &[(&str, &str)],
        headers_for_signing,
        s3s_sigv4::Payload::MultipleChunks,
    );
    let raw_canonical_request = s3s_sigv4::create_canonical_request_with_raw_uri_path(
        method.as_str(),
        raw_uri_path,
        &[] as &[(&str, &str)],
        headers_for_signing,
        s3s_sigv4::Payload::MultipleChunks,
    );
    assert_ne!(standard_canonical_request, raw_canonical_request);

    let seed_string_to_sign = s3s_sigv4::create_string_to_sign(&raw_canonical_request, &amz_date, "us-east-1", "s3");
    let seed_signature = s3s_sigv4::calculate_signature(&seed_string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3");

    let chunk_string_to_sign = s3s_sigv4::create_chunk_string_to_sign(
        &amz_date,
        "us-east-1",
        "s3",
        seed_signature.as_str(),
        std::slice::from_ref(&chunk_data),
    );
    let chunk_signature =
        s3s_sigv4::calculate_signature(&chunk_string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3");
    let final_string_to_sign =
        s3s_sigv4::create_chunk_string_to_sign(&amz_date, "us-east-1", "s3", chunk_signature.as_str(), &[] as &[Vec<u8>]);
    let final_signature =
        s3s_sigv4::calculate_signature(&final_string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3");

    let mut streaming_body = Vec::new();
    streaming_body
        .extend_from_slice(format!("{:x};chunk-signature={}\r\n", chunk_data.len(), chunk_signature.as_str()).as_bytes());
    streaming_body.extend_from_slice(&chunk_data);
    streaming_body.extend_from_slice(b"\r\n");
    streaming_body.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", final_signature.as_str()).as_bytes());
    let content_length = u64::try_from(streaming_body.len()).unwrap();

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length, Signature={}",
        seed_signature.as_str()
    );
    let headers = headers_from_slice(&[
        ("authorization", authorization.as_str()),
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
        ("x-amz-date", "20130524T000000Z"),
        ("x-amz-decoded-content-length", "5"),
    ]);

    let mut body = Body::from(Bytes::from(streaming_body));
    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_11,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &headers,
        decoded_uri_path,
        raw_uri_path,
        vh_bucket: None,
        content_length: Some(content_length),
        mime: None,
        decoded_content_length: Some(decoded_content_length),
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };

    let cred = cx
        .v4_check_header_auth()
        .await
        .expect("valid streaming SigV4 auth with a raw '=' URI path should succeed");
    assert_eq!(cred.access_key, access_key);

    let mut transformed_body = cx.transformed_body.take().expect("streaming body should be transformed");
    let decoded_body = transformed_body
        .store_all_limited(decoded_content_length)
        .await
        .expect("raw-path seed signature should validate aws-chunked body");
    assert_eq!(decoded_body, chunk_data);
}

#[tokio::test]
async fn v2_header_auth_returns_no_region() {
    use crate::auth::SecretKey;
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let auth = crate::auth::SimpleAuth::from_single(access_key, secret_key.clone());
    let config = S3Config {
        enable_sig_v2: true,
        ..Default::default()
    };
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(config)));

    let date = fmt_rfc1123(time::OffsetDateTime::now_utc());
    let hs = headers_from_slice(&[("date", &date), ("host", "s3.amazonaws.com")]);

    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test-bucket/test-key");
    let mut body = Body::empty();

    // Compute the expected signature using the same logic as the verification path.
    let headers = sig_v2_headers(&hs).expect("test headers are valid");
    let string_to_sign = s3s_sigv2::create_string_to_sign(
        s3s_sigv2::Mode::HeaderAuth,
        method.as_str(),
        "/test-bucket/test-key",
        None,
        &headers,
        None,
    );
    let signature = Signature::from_computed(s3s_sigv2::calculate_signature(secret_key.expose(), &string_to_sign));

    let auth_v2 = AuthorizationV2 {
        access_key,
        signature: signature.as_str(),
    };

    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_11,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &hs,
        decoded_uri_path: "/test-bucket/test-key",
        raw_uri_path: "/test-bucket/test-key",
        vh_bucket: None,
        content_length: None,
        mime: None,
        decoded_content_length: None,
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };

    let cred = cx
        .v2_check_header_auth(auth_v2)
        .await
        .expect("valid SigV2 auth should succeed");
    assert_eq!(cred.region, None, "SigV2 carries no region");
    assert_eq!(cred.service.as_deref(), Some("s3"), "SigV2 service is always 's3'");
}

#[tokio::test]
async fn v4_header_auth_rejects_stale_request_time() {
    use crate::S3ErrorCode;
    use crate::auth::SecretKey;
    use crate::auth::SimpleAuth;
    use crate::config::{S3ConfigProvider, StaticConfigProvider};
    use std::sync::Arc;

    let access_key = "AKIAIOSFODNN7EXAMPLE";
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let auth = SimpleAuth::from_single(access_key, secret_key.clone());
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::default());

    let skew = time::Duration::seconds(i64::from(config.snapshot().presigned_url_max_skew_time_secs));
    let request_time = time::OffsetDateTime::now_utc() - skew - time::Duration::minutes(1);
    let amz_date_str = fmt_current_amz_date(request_time);
    let amz_date = AmzDate::parse(&amz_date_str).unwrap();

    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let headers_for_signing = [
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", amz_date_str.as_str()),
    ];
    let canonical_request = s3s_sigv4::create_canonical_request(
        method.as_str(),
        "/test.txt",
        &[] as &[(&str, &str)],
        headers_for_signing,
        s3s_sigv4::Payload::Unsigned,
    );
    let string_to_sign = s3s_sigv4::create_string_to_sign(&canonical_request, &amz_date, "us-east-1", "s3");
    let signature = s3s_sigv4::calculate_signature(&string_to_sign, secret_key.expose(), &amz_date, "us-east-1", "s3");
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
        amz_date.fmt_date(),
        signature.as_str(),
    );

    let headers = headers_from_slice(&[
        ("authorization", authorization.as_str()),
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ("x-amz-date", amz_date_str.as_str()),
    ]);

    let mut body = Body::empty();
    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_11,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &headers,
        decoded_uri_path: "/test.txt",
        raw_uri_path: "/test.txt",
        vh_bucket: None,
        content_length: Some(0),
        mime: None,
        decoded_content_length: None,
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };

    let err = cx
        .v4_check_header_auth()
        .await
        .expect_err("stale signed header request should be rejected");
    assert_eq!(err.code(), &S3ErrorCode::RequestTimeTooSkewed);
}

/// The timestamp from the S3 `SignatureDoesNotMatch` body quoted in
/// s3s-project/s3s#1037: with no `x-amz-date`, S3 put this `Date` value verbatim
/// on the string-to-sign timestamp line.
const DATE_HEADER: &str = "Thu, 03 Dec 2026 01:25:45 GMT";
const DATE_HEADER_SCOPE: &str = "20261203";

/// Signs `GET /test.txt` with a string to sign built by hand, so the expected
/// timestamp line does not depend on the code under test.
fn v4_authorization_with_timestamp_line(
    secret_key: &SecretKey,
    headers_for_signing: &[(&str, &str)],
    scope_date: &str,
    timestamp_line: &str,
    payload: s3s_sigv4::Payload<'_>,
) -> (String, String) {
    let mut signed_headers = headers_for_signing.iter().map(|(name, _)| *name).collect::<Vec<_>>();
    signed_headers.dedup();
    let signed_headers = signed_headers.join(";");
    let canonical_request =
        s3s_sigv4::create_canonical_request("GET", "/test.txt", &[] as &[(&str, &str)], headers_for_signing, payload);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{timestamp_line}\n{scope_date}/us-east-1/s3/aws4_request\n{}",
        crate::utils::crypto::hex_sha256(canonical_request.as_bytes(), str::to_owned),
    );
    let key_date = AmzDate::parse(&format!("{scope_date}T000000Z")).unwrap();
    let signing_key = s3s_sigv4::derive_signing_key(secret_key.expose(), &key_date, "us-east-1", "s3");
    let signature =
        crate::utils::crypto::hex_bytes32(&s3s_sigv4::calculate_signature_with_key(&string_to_sign, &signing_key), str::to_owned);
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/{scope_date}/us-east-1/s3/aws4_request, SignedHeaders={signed_headers}, Signature={signature}"
    );
    (authorization, signature)
}

fn fmt_jiff_rfc1123(dt: jiff::Timestamp) -> String {
    dt.strftime("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

async fn v4_check_get_test_txt(
    secret_key: &SecretKey,
    max_skew_secs: u32,
    headers: &[(&str, &str)],
    body: Body,
    decoded_content_length: Option<usize>,
) -> crate::error::S3Result<Option<Body>> {
    use crate::auth::SimpleAuth;
    use crate::config::{S3Config, S3ConfigProvider, StaticConfigProvider};
    use crate::stream::ByteStream as _;
    use std::sync::Arc;

    let auth = SimpleAuth::from_single("AKIAIOSFODNN7EXAMPLE", secret_key.clone());
    let s3_config = S3Config {
        presigned_url_max_skew_time_secs: max_skew_secs,
        ..Default::default()
    };
    let config: Arc<dyn S3ConfigProvider> = Arc::new(StaticConfigProvider::new(Arc::new(s3_config)));
    let method = Method::GET;
    let uri = Uri::from_static("https://s3.amazonaws.com/test.txt");
    let headers = headers_from_slice(headers);
    let content_length = body.remaining_length().exact().map(|n| n as u64);
    let mut body = body;
    let mut cx = SignatureContext {
        auth: Some(&auth),
        config: &config,
        req_version: ::http::Version::HTTP_11,
        req_method: &method,
        req_uri: &uri,
        req_body: &mut body,
        qs: None,
        hs: &headers,
        decoded_uri_path: "/test.txt",
        raw_uri_path: "/test.txt",
        vh_bucket: None,
        content_length,
        mime: None,
        decoded_content_length,
        transformed_body: None,
        multipart: None,
        trailing_headers: None,
    };
    let cred = cx.v4_check_header_auth().await?;
    assert_eq!(cred.access_key, "AKIAIOSFODNN7EXAMPLE");
    Ok(cx.transformed_body.take())
}

const OTHER_DATE_HEADER: &str = "Thu, 03 Dec 2026 02:00:00 GMT";
const NO_TIME: &str = "AWS authentication requires a valid Date or x-amz-date header";
const MISMATCH: Option<S3ErrorCode> = Some(S3ErrorCode::SignatureDoesNotMatch);
const DENIED: Option<S3ErrorCode> = Some(S3ErrorCode::AccessDenied);

/// Signs `GET /test.txt` over `signed` with `timestamp_line`, sends it with `signed`
/// and `unsigned` headers, and checks it.
async fn v4_check_signed(
    secret_key: &SecretKey,
    signed: &[(&str, &str)],
    unsigned: &[(&str, &str)],
    scope_date: &str,
    timestamp_line: &str,
) -> crate::error::S3Result<Option<Body>> {
    let (authorization, _) =
        v4_authorization_with_timestamp_line(secret_key, signed, scope_date, timestamp_line, s3s_sigv4::Payload::Unsigned);
    let mut headers = vec![("authorization", authorization.as_str())];
    headers.extend_from_slice(unsigned);
    headers.extend_from_slice(signed);
    v4_check_get_test_txt(secret_key, u32::MAX, &headers, Body::empty(), None).await
}

/// S3 probes of 2026-12-03: which header times the request, and which timestamp line
/// it must be signed with.
#[tokio::test]
async fn v4_header_auth_follows_s3_date_precedence() {
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let host = ("host", "s3.amazonaws.com");
    let sha = ("x-amz-content-sha256", "UNSIGNED-PAYLOAD");
    let amz = |v: &'static str| ("x-amz-date", v);
    let date = |v: &'static str| ("date", v);
    let iso = "20261203T012545Z";

    // (signed headers, unsigned headers, timestamp line, expected error)
    let cases = [
        // Date only: its value, not the ISO 8601 form, is the timestamp line.
        (vec![date(DATE_HEADER), host, sha], vec![], DATE_HEADER, None),
        (vec![date(DATE_HEADER), host, sha], vec![], iso, MISMATCH),
        // Date outside SignedHeaders still times the request.
        (vec![host, sha], vec![date(DATE_HEADER)], DATE_HEADER, None),
        (vec![host, sha], vec![date(DATE_HEADER)], iso, MISMATCH),
        (vec![host, sha], vec![], DATE_HEADER, DENIED),
        // Any x-amz-date times the request; an invalid one does not fall back to Date.
        (
            vec![date(DATE_HEADER), host, sha, amz("20261203T020000Z")],
            vec![],
            "20261203T020000Z",
            None,
        ),
        (vec![date(DATE_HEADER), host, sha, amz("20261203T020000Z")], vec![], DATE_HEADER, MISMATCH),
        (vec![date(DATE_HEADER), host, sha, amz("garbage")], vec![], DATE_HEADER, DENIED),
        (vec![date(DATE_HEADER), host, sha, amz("garbage")], vec![], "garbage", DENIED),
        // A repeated header counts by its first value.
        (
            vec![date(DATE_HEADER), host, sha, amz("20261203T020000Z"), amz("20261203T020000Z")],
            vec![],
            "20261203T020000Z",
            None,
        ),
        (
            vec![date(DATE_HEADER), host, sha, amz("20261203T020000Z"), amz("20261203T020000Z")],
            vec![],
            DATE_HEADER,
            MISMATCH,
        ),
        (vec![date(DATE_HEADER), date(DATE_HEADER), host, sha], vec![], DATE_HEADER, None),
        (vec![date(DATE_HEADER), date(OTHER_DATE_HEADER), host, sha], vec![], DATE_HEADER, None),
        (
            vec![date(DATE_HEADER), date(OTHER_DATE_HEADER), host, sha],
            vec![],
            OTHER_DATE_HEADER,
            MISMATCH,
        ),
        (
            vec![date(DATE_HEADER), date(OTHER_DATE_HEADER), host, sha],
            vec![],
            "Thu, 03 Dec 2026 01:25:45 GMT,Thu, 03 Dec 2026 02:00:00 GMT",
            MISMATCH,
        ),
        (vec![host, sha, amz(iso), amz("20261203T020000Z")], vec![], iso, None),
        (vec![host, sha, amz(iso), amz("20261203T020000Z")], vec![], "20261203T020000Z", MISMATCH),
    ];
    for (signed, unsigned, timestamp_line, expected) in cases {
        let err = v4_check_signed(&secret_key, &signed, &unsigned, DATE_HEADER_SCOPE, timestamp_line)
            .await
            .err();
        let case = format!("{signed:?} {unsigned:?} {timestamp_line:?}");
        assert_eq!(err.as_ref().map(crate::error::S3Error::code), expected.as_ref(), "{case}");
        if expected == DENIED {
            assert_eq!(err.as_ref().and_then(|e| e.message()), Some(NO_TIME), "{case}");
        }
    }
}

/// The clock-skew and credential-scope checks apply to the `Date` time.
#[tokio::test]
async fn v4_header_auth_checks_date_header_time() {
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let max_skew_secs = 15 * 60;
    let sign = |date: &str, scope_date: &str| {
        let headers_for_signing = [
            ("date", date),
            ("host", "s3.amazonaws.com"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ];
        let (authorization, _) = v4_authorization_with_timestamp_line(
            &secret_key,
            &headers_for_signing,
            scope_date,
            date,
            s3s_sigv4::Payload::Unsigned,
        );
        authorization
    };
    let check = |authorization: String, date: String| {
        let secret_key = secret_key.clone();
        async move {
            let headers = [
                ("authorization", authorization.as_str()),
                ("date", date.as_str()),
                ("host", "s3.amazonaws.com"),
                ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
            ];
            v4_check_get_test_txt(&secret_key, max_skew_secs, &headers, Body::empty(), None).await
        }
    };

    let now = jiff::Timestamp::now();
    let today = now.strftime("%Y%m%d").to_string();
    let date = fmt_jiff_rfc1123(now);
    check(sign(&date, &today), date.clone())
        .await
        .expect("a fresh signed Date header must pass the clock-skew check");

    let stale = now - jiff::SignedDuration::from_secs(i64::from(max_skew_secs)) - jiff::SignedDuration::from_mins(1);
    let date = fmt_jiff_rfc1123(stale);
    let stale_scope = stale.strftime("%Y%m%d").to_string();
    let err = check(sign(&date, &stale_scope), date)
        .await
        .expect_err("a stale signed Date header must be rejected");
    assert_eq!(err.code(), &S3ErrorCode::RequestTimeTooSkewed);

    let err = check(sign(DATE_HEADER, "20261204"), DATE_HEADER.to_owned())
        .await
        .expect_err("the credential scope date must match the Date header");
    assert_eq!(err.code(), &S3ErrorCode::SignatureDoesNotMatch);

    // Offsets and zone names move the instant that the checks see.
    let hour = jiff::SignedDuration::from_hours(1);
    let date = format!("{} +0100", (now + hour).strftime("%a, %d %b %Y %H:%M:%S"));
    check(sign(&date, &today), date.clone())
        .await
        .expect("a +0100 wall clock shifted by the offset is fresh");

    let date = format!("{} EST", (now - hour * 5).strftime("%a, %d %b %Y %H:%M:%S"));
    check(sign(&date, &today), date.clone())
        .await
        .expect("an EST wall clock shifted by the zone is fresh");

    let date = format!("{} +0100", now.strftime("%a, %d %b %Y %H:%M:%S"));
    let hour_ago_scope = (now - hour).strftime("%Y%m%d").to_string();
    let err = check(sign(&date, &hour_ago_scope), date)
        .await
        .expect_err("a UTC wall clock labelled +0100 is an hour old");
    assert_eq!(err.code(), &S3ErrorCode::RequestTimeTooSkewed);
}

/// Representative `Date` forms from the S3 probes; the parser tests cover the rest.
#[tokio::test]
async fn v4_header_auth_reads_the_date_forms_s3_reads() {
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let now = jiff::Timestamp::now();
    // Built from the current time, so the two-digit year resolves to this century.
    let rfc850 = now.strftime("%A, %d-%b-%y %H:%M:%S GMT").to_string();
    let today = now.strftime("%Y%m%d").to_string();

    for (date, scope_date, expected) in [
        (DATE_HEADER, DATE_HEADER_SCOPE, None),
        ("Thu, 03 Dec 2026 02:17:37 EST", DATE_HEADER_SCOPE, None),
        (rfc850.as_str(), today.as_str(), None),
        ("Thx, 03 Dec 2026 02:17:37 GMT", DATE_HEADER_SCOPE, DENIED),
        ("03 Dec 2026 02:17:37 GMT", DATE_HEADER_SCOPE, DENIED),
        ("Thu, 03 Dec 26 02:17:49 GMT", DATE_HEADER_SCOPE, DENIED),
    ] {
        let signed = [
            ("date", date),
            ("host", "s3.amazonaws.com"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ];
        let err = v4_check_signed(&secret_key, &signed, &[], scope_date, date).await.err();
        assert_eq!(err.as_ref().map(crate::error::S3Error::code), expected.as_ref(), "{date:?}");
        if expected.is_some() {
            assert_eq!(err.as_ref().and_then(|e| e.message()), Some(NO_TIME), "{date:?}");
        }
    }
}

/// An asctime `Date` keeps its double space on the timestamp line, while its
/// canonical header value is collapsed like any other header value.
#[tokio::test]
async fn v4_header_auth_asctime_date_is_verbatim_on_the_timestamp_line_only() {
    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let date = "Thu Dec  3 02:17:58 2026";
    let signed = [
        ("date", date),
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
    ];
    let canonical_request =
        s3s_sigv4::create_canonical_request("GET", "/test.txt", &[] as &[(&str, &str)], signed, s3s_sigv4::Payload::Unsigned);
    assert!(canonical_request.contains("\ndate:Thu Dec 3 02:17:58 2026\n"), "{canonical_request}");

    v4_check_signed(&secret_key, &signed, &[], DATE_HEADER_SCOPE, date)
        .await
        .expect("the verbatim asctime value must be on the timestamp line");

    let err = v4_check_signed(&secret_key, &signed, &[], DATE_HEADER_SCOPE, "Thu Dec 3 02:17:58 2026")
        .await
        .expect_err("a collapsed timestamp line is not the signed Date value");
    assert_eq!(err.code(), &S3ErrorCode::SignatureDoesNotMatch);
}

/// The chunk signatures of an aws-chunked body chain from the seed signature with
/// the same timestamp line as the seed: the `Date` value when it timed the request.
#[tokio::test]
async fn v4_header_auth_date_header_signs_aws_chunked_body() {
    use bytes::Bytes;

    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let chunk_data = b"hello";
    let headers_for_signing = [
        ("date", DATE_HEADER),
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
        ("x-amz-decoded-content-length", "5"),
    ];
    let (authorization, seed_signature) = v4_authorization_with_timestamp_line(
        &secret_key,
        &headers_for_signing,
        DATE_HEADER_SCOPE,
        DATE_HEADER,
        s3s_sigv4::Payload::MultipleChunks,
    );

    let key_date = AmzDate::parse(&format!("{DATE_HEADER_SCOPE}T000000Z")).unwrap();
    let signing_key = s3s_sigv4::derive_signing_key(secret_key.expose(), &key_date, "us-east-1", "s3");
    let chunk_signature = |prev_signature: &str, data: &[u8]| {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{DATE_HEADER}\n{DATE_HEADER_SCOPE}/us-east-1/s3/aws4_request\n{prev_signature}\n{}\n{}",
            s3s_sigv4::EMPTY_STRING_SHA256_HASH,
            crate::utils::crypto::hex_sha256(data, str::to_owned),
        );
        crate::utils::crypto::hex_bytes32(&s3s_sigv4::calculate_signature_with_key(&string_to_sign, &signing_key), str::to_owned)
    };
    let first = chunk_signature(&seed_signature, chunk_data);
    let last = chunk_signature(&first, b"");

    let mut streaming_body = Vec::new();
    streaming_body.extend_from_slice(format!("{:x};chunk-signature={first}\r\n", chunk_data.len()).as_bytes());
    streaming_body.extend_from_slice(chunk_data);
    streaming_body.extend_from_slice(format!("\r\n0;chunk-signature={last}\r\n\r\n").as_bytes());

    let mut headers = vec![("authorization", authorization.as_str())];
    headers.extend_from_slice(&headers_for_signing);
    let mut transformed = v4_check_get_test_txt(
        &secret_key,
        u32::MAX,
        &headers,
        Body::from(Bytes::from(streaming_body)),
        Some(chunk_data.len()),
    )
    .await
    .expect("the seed signature must verify")
    .expect("the streaming body must be transformed");
    let decoded = transformed
        .store_all_limited(chunk_data.len())
        .await
        .expect("chunk signatures must use the Date timestamp line");
    assert_eq!(decoded, &chunk_data[..]);
}

/// Trailer signatures chain from the last chunk signature with the same timestamp
/// line as the seed. Only the chunk form was probed on S3; the trailer form follows
/// it for consistency.
#[tokio::test]
async fn v4_header_auth_date_header_signs_aws_chunked_trailer() {
    use bytes::Bytes;

    let secret_key: SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into();
    let chunk_data = b"hello";
    let headers_for_signing = [
        ("date", DATE_HEADER),
        ("host", "s3.amazonaws.com"),
        ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"),
        ("x-amz-decoded-content-length", "5"),
        ("x-amz-trailer", "x-amz-meta-foo"),
    ];
    let (authorization, seed_signature) = v4_authorization_with_timestamp_line(
        &secret_key,
        &headers_for_signing,
        DATE_HEADER_SCOPE,
        DATE_HEADER,
        s3s_sigv4::Payload::MultipleChunksWithTrailer,
    );

    let key_date = AmzDate::parse(&format!("{DATE_HEADER_SCOPE}T000000Z")).unwrap();
    let signing_key = s3s_sigv4::derive_signing_key(secret_key.expose(), &key_date, "us-east-1", "s3");
    let sign = |string_to_sign: String| {
        crate::utils::crypto::hex_bytes32(&s3s_sigv4::calculate_signature_with_key(&string_to_sign, &signing_key), str::to_owned)
    };
    let scope = format!("{DATE_HEADER_SCOPE}/us-east-1/s3/aws4_request");
    let chunk_signature = |prev_signature: &str, data: &[u8]| {
        sign(format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{DATE_HEADER}\n{scope}\n{prev_signature}\n{}\n{}",
            s3s_sigv4::EMPTY_STRING_SHA256_HASH,
            crate::utils::crypto::hex_sha256(data, str::to_owned),
        ))
    };
    let first = chunk_signature(&seed_signature, chunk_data);
    let last = chunk_signature(&first, b"");
    let trailer_signature = sign(format!(
        "AWS4-HMAC-SHA256-TRAILER\n{DATE_HEADER}\n{scope}\n{last}\n{}",
        crate::utils::crypto::hex_sha256(b"x-amz-meta-foo:bar\n", str::to_owned),
    ));

    let mut streaming_body = Vec::new();
    streaming_body.extend_from_slice(format!("{:x};chunk-signature={first}\r\n", chunk_data.len()).as_bytes());
    streaming_body.extend_from_slice(chunk_data);
    streaming_body.extend_from_slice(format!("\r\n0;chunk-signature={last}\r\n").as_bytes());
    streaming_body
        .extend_from_slice(format!("x-amz-meta-foo:bar\r\nx-amz-trailer-signature:{trailer_signature}\r\n\r\n").as_bytes());

    let mut headers = vec![("authorization", authorization.as_str())];
    headers.extend_from_slice(&headers_for_signing);
    let mut transformed = v4_check_get_test_txt(
        &secret_key,
        u32::MAX,
        &headers,
        Body::from(Bytes::from(streaming_body)),
        Some(chunk_data.len()),
    )
    .await
    .expect("the seed signature must verify")
    .expect("the streaming body must be transformed");
    let decoded = transformed
        .store_all_limited(chunk_data.len())
        .await
        .expect("chunk and trailer signatures must use the Date timestamp line");
    assert_eq!(decoded, &chunk_data[..]);
}

/// The RFC 850 `Date` S3 accepted, with its two-digit year resolved against an
/// injected current time, so the test does not depend on the real clock.
#[test]
fn v4_header_auth_date_reads_the_probed_rfc850_form_at_an_injected_time() {
    let headers = headers_from_slice(&[("date", "Thursday, 03-Dec-26 02:17:37 GMT")]);
    for (now, year) in [(1_796_264_257, "2026"), (3_376_684_800, "2126")] {
        let now = jiff::Timestamp::from_second(now).unwrap();
        let amz_date = extract_sig_v4_header_auth_date(&headers, now, "s3").unwrap();
        assert_eq!(amz_date.fmt_date().as_str(), format!("{year}1203"));
        let mut line = String::new();
        amz_date.write_timestamp_line(&mut line).unwrap();
        assert_eq!(line, "Thursday, 03-Dec-26 02:17:37 GMT");
    }
}

async fn anonymous_put(body: &'static [u8]) -> (crate::S3Result<Option<CredentialsExt>>, Option<Body>, Option<crate::protocol::TrailingHeaders>) {
    let config = sig_v2_test_config(false);
    let method = Method::PUT;
    let uri = Uri::from_static("http://localhost/b/k");
    let mut headers = hyper::HeaderMap::new();
    headers.insert("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER".parse().unwrap());
    headers.insert("x-amz-trailer", "x-amz-checksum-crc32".parse().unwrap());
    let mut req_body = Body::from(bytes::Bytes::from_static(body));
    let mut cx = sig_v2_test_context(&config, None, &method, &uri, &mut req_body, None, &headers, None);
    cx.decoded_content_length = Some(5);
    let result = cx.check().await;
    (result, cx.transformed_body.take(), cx.trailing_headers.take())
}

#[tokio::test]
async fn anonymous_unsigned_trailer_body_is_decoded() {
    let (result, body, trailers) = anonymous_put(b"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:NhCmhg==\r\n\r\n").await;
    assert!(result.unwrap().is_none());
    let decoded = body.expect("decoded body").store_all_limited(1024).await.unwrap();
    assert_eq!(&decoded[..], b"hello");
    let trailers = trailers.expect("trailers").take().expect("trailers read");
    assert_eq!(trailers.get("x-amz-checksum-crc32").unwrap(), "NhCmhg==");
}

#[tokio::test]
async fn anonymous_body_with_a_wrong_chunk_signature_fails() {
    let (result, body, _) = anonymous_put(
        b"5;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\nhello\r\n0\r\n\r\n",
    )
    .await;
    assert!(result.unwrap().is_none());
    assert!(body.expect("decoded body").store_all_limited(1024).await.is_err());
}
