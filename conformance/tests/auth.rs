use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_credential_types::Credentials;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_sigv4::http_request::{
    SignableBody, SignableRequest, SignatureLocation, SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use conformance::{RawResponse, Target, case, put, random_bucket_name};
use http::{Method, StatusCode};
use sha2::{Digest as _, Sha256};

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

/// `time` in whole seconds: RFC 1123 (`GMT`) and ISO 8601 basic.
fn signing_dates(time: SystemTime) -> (String, String) {
    let secs = time.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
    let at = DateTime::from_secs(secs);
    let http = at.fmt(DateTimeFormat::HttpDate).unwrap();
    let basic = at
        .fmt(DateTimeFormat::DateTime)
        .unwrap()
        .replace(['-', ':'], "");
    (http, basic)
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-auth-using-authorization-header.html ("The date can be specified using either the HTTP Date or the x-amz-date header. If both headers are present, x-amz-date takes precedence.")
// source: s3-tests test_object_create_date_and_amz_date and test_object_create_amz_date_and_no_date, not marked fails_on_aws
// source: observed on AWS 2026-12-03 (controller probe): with a signed Date and no x-amz-date, the timestamp line of the string to sign is the Date value verbatim; signed that way, Date in GMT, -0000 and +0000 is 200; signed with the ISO 8601 form of the same time, 403 SignatureDoesNotMatch
// unverified: a SigV4 PutObject signed over a Date header (GMT or botocore's -0000, verbatim on the timestamp line) and no x-amz-date is 200; with both, x-amz-date is the signing time; a timestamp line other than the Date (another time, or the Date time in ISO 8601) is 403 SignatureDoesNotMatch; a Date 20 minutes old (signed at that time) is 403 RequestTimeTooSkewed; Mucket only: an x-amz-date outside SignedHeaders is 403 AccessDenied "There were headers present in the request which were not signed"
#[tokio::test]
async fn date_header_is_the_signing_time() {
    let t = case("date_header_is_the_signing_time").await;
    let bucket = t.fresh_bucket().await;
    let now = SystemTime::now();
    let (date, amz_date) = signing_dates(now);
    let (earlier, _) = signing_dates(now - Duration::from_secs(2));
    let put = |key: &str| {
        t.raw()
            .request(Method::PUT, &format!("/{bucket}/{key}"))
            .body("x")
            .sign_at(now)
    };
    let gmt = put("gmt").sign_with_date_header(&date).send().await;
    let numeric = date.replace(" GMT", " -0000");
    let numeric = put("numeric").sign_with_date_header(&numeric).send().await;
    let both = put("both")
        .header("x-amz-date", &amz_date)
        .sign_with_date_header(&earlier)
        .send()
        .await;
    let other_time = put("other-time")
        .sign_with_date_header(&earlier)
        .timestamp_line(&date)
        .expect_signature_mismatch()
        .send()
        .await;
    let iso = put("iso")
        .sign_with_date_header(&date)
        .timestamp_line(&amz_date)
        .expect_signature_mismatch()
        .send()
        .await;
    let stale = now - Duration::from_secs(20 * 60);
    let (stale_date, _) = signing_dates(stale);
    let skewed = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/skewed"))
        .body("x")
        .sign_at(stale)
        .sign_with_date_header(&stale_date)
        .send()
        .await;
    let unsigned_amz_date = put("unsigned-amz-date")
        .sign_with_date_header(&date)
        .unsigned_header("x-amz-date", &amz_date)
        .send()
        .await;
    let mut stored = Vec::new();
    for key in [
        "gmt",
        "numeric",
        "both",
        "other-time",
        "iso",
        "skewed",
        "unsigned-amz-date",
    ] {
        let head = t.client.head_object().bucket(&bucket).key(key).send().await;
        stored.push(head.is_ok());
    }
    t.destroy_bucket(&bucket).await;

    for (what, resp) in [("GMT", &gmt), ("-0000", &numeric), ("both", &both)] {
        assert_eq!(
            resp.status,
            StatusCode::OK,
            "{what}: {:?}",
            resp.error_code()
        );
    }
    for (what, resp) in [("other time", &other_time), ("ISO 8601", &iso)] {
        assert_eq!(resp.status, StatusCode::FORBIDDEN, "{what}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("SignatureDoesNotMatch"),
            "{what}"
        );
    }
    assert_eq!(skewed.status, StatusCode::FORBIDDEN);
    assert_eq!(skewed.error_code().as_deref(), Some("RequestTimeTooSkewed"));
    if !t.is_aws {
        assert_eq!(unsigned_amz_date.status, StatusCode::FORBIDDEN);
        assert_eq!(
            unsigned_amz_date.error_code().as_deref(),
            Some("AccessDenied")
        );
        assert_eq!(
            unsigned_amz_date.error_field("Message").as_deref(),
            Some("There were headers present in the request which were not signed")
        );
    }
    assert_eq!(stored[..6], [true, true, true, false, false, false]);
    if !t.is_aws {
        assert!(!stored[6]);
    }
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

/// A presigned `method` URL for `path` signed at `time` with this literal `X-Amz-Expires`, which the
/// AWS SDK cannot write when it is negative or not a number.
fn presigned_with_expires(
    t: &Target,
    method: &Method,
    path: &str,
    time: SystemTime,
    expires: &str,
) -> String {
    let (_, timestamp) = signing_dates(time);
    let scope = format!("{}/{}/s3/aws4_request", &timestamp[..8], t.region);
    let host = t
        .endpoint
        .split("://")
        .nth(1)
        .unwrap()
        .trim_end_matches('/');
    let credential = format!("{}/{scope}", t.access_key).replace('/', "%2F");
    let query = format!(
        "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={credential}&X-Amz-Date={timestamp}\
         &X-Amz-Expires={expires}&X-Amz-SignedHeaders=host"
    );
    let canonical = format!("{method}\n{path}\n{query}\nhost:{host}\n\nhost\nUNSIGNED-PAYLOAD");
    let digest: String = Sha256::digest(canonical.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{digest}");
    let key = v4::generate_signing_key(&t.secret_key, time, &t.region, "s3");
    let signature = v4::calculate_signature(key, string_to_sign.as_bytes());
    format!("{}{path}?{query}&X-Amz-Signature={signature}", t.endpoint)
}

// source: observed on AWS 2026-12-03 run 9 (400: a presigned PutObject URL with X-Amz-Expires=-1000)
// source: observed on AWS 2026-12-03 (controller probe): 400 AuthorizationQueryParametersError "X-Amz-Expires must be non-negative" for a presigned URL with X-Amz-Expires=-1000
// source: s3-tests test_object_raw_put_authenticated_expired expects 403 (tagged rgw-specific)
// source: https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html (X-Amz-Expires: an integer from 1 to 604800 seconds)
// unverified: a URL past its expiry is 403 AccessDenied "Request has expired"; X-Amz-Expires 604801 or not a number is 400 AuthorizationQueryParametersError; none of these stores anything (the same URL with X-Amz-Expires=300 is 200)
#[tokio::test]
async fn presigned_negative_expires_is_invalid() {
    let t = case("presigned_negative_expires_is_invalid").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}/k");
    let http = reqwest::Client::new();
    let now = SystemTime::now();
    let mut answers = Vec::new();
    for (time, expires) in [
        (now, "-1000"),
        (now - Duration::from_secs(10), "1"),
        (now, "604801"),
        (now, "soon"),
    ] {
        let url = presigned_with_expires(&t, &Method::PUT, &path, time, expires);
        let resp = http.put(url).body("foo").send().await.unwrap();
        answers.push(RawResponse {
            status: resp.status(),
            headers: resp.headers().clone(),
            body: resp.bytes().await.unwrap(),
        });
    }
    let control =
        presigned_with_expires(&t, &Method::PUT, &format!("/{bucket}/control"), now, "300");
    let control = http.put(control).body("foo").send().await.unwrap().status();
    let stored = t.client.head_object().bucket(&bucket).key("k").send().await;
    t.destroy_bucket(&bucket).await;

    let [negative, expired, too_long, not_a_number] = &answers[..] else {
        unreachable!()
    };
    assert_eq!(negative.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        negative.error_code().as_deref(),
        Some("AuthorizationQueryParametersError")
    );
    assert_eq!(
        negative.error_field("Message").as_deref(),
        Some("X-Amz-Expires must be non-negative")
    );
    assert_eq!(expired.status, StatusCode::FORBIDDEN);
    assert_eq!(expired.error_code().as_deref(), Some("AccessDenied"));
    assert_eq!(
        expired.error_field("Message").as_deref(),
        Some("Request has expired")
    );
    for (what, resp) in [("604801", too_long), ("soon", not_a_number)] {
        assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{what}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("AuthorizationQueryParametersError"),
            "{what}"
        );
    }
    assert_eq!(control, StatusCode::OK);
    assert!(stored.is_err());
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
