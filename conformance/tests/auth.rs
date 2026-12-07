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

const NO_REQUEST_TIME: &str = "AWS authentication requires a valid Date or x-amz-date header";

fn assert_no_request_time(resp: &RawResponse, what: &str) {
    assert_eq!(resp.status, StatusCode::FORBIDDEN, "{what}");
    assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"), "{what}");
    assert_eq!(
        resp.error_field("Message").as_deref(),
        Some(NO_REQUEST_TIME),
        "{what}"
    );
}

/// `(what, Date value)` pairs.
type DateForms = Vec<(&'static str, String)>;

/// The `Date` forms of the S3 probes for the instant `now`: the ones S3 accepted, then the ones
/// it refused.
fn date_forms(now: SystemTime) -> (DateForms, DateForms) {
    const WEEKDAYS: [(&str, &str); 7] = [
        ("Mon", "Monday"),
        ("Tue", "Tuesday"),
        ("Wed", "Wednesday"),
        ("Thu", "Thursday"),
        ("Fri", "Friday"),
        ("Sat", "Saturday"),
        ("Sun", "Sunday"),
    ];
    let hour = Duration::from_secs(60 * 60);
    let (gmt, _) = signing_dates(now);
    let fields: Vec<&str> = gmt.split(' ').collect();
    let [weekday, day, month, year, clock, _] = fields[..] else {
        panic!("{gmt}")
    };
    let weekday = weekday.trim_end_matches(',');
    let index = WEEKDAYS
        .iter()
        .position(|(short, _)| *short == weekday)
        .unwrap();
    let zoned =
        |wall_clock: SystemTime, zone: &str| signing_dates(wall_clock).0.replace("GMT", zone);
    let accepted = vec![
        ("IMF-fixdate", gmt.clone()),
        ("-0000", gmt.replace("GMT", "-0000")),
        ("EST", zoned(now - hour * 5, "EST")),
        ("+0100", zoned(now + hour, "+0100")),
        (
            "RFC 850",
            format!(
                "{}, {day}-{month}-{} {clock} GMT",
                WEEKDAYS[index].1,
                &year[2..]
            ),
        ),
        (
            "asctime",
            format!(
                "{weekday} {month} {:>2} {clock} {year}",
                day.trim_start_matches('0')
            ),
        ),
        (
            "lowercase weekday",
            gmt.replacen(weekday, &weekday.to_lowercase(), 1),
        ),
        (
            "lowercase month",
            gmt.replacen(month, &month.to_lowercase(), 1),
        ),
        (
            "wrong weekday",
            gmt.replacen(weekday, WEEKDAYS[(index + 1) % 7].0, 1),
        ),
    ];
    let refused = vec![
        (
            "misspelled weekday",
            gmt.replacen(weekday, &format!("{}x", &weekday[..2]), 1),
        ),
        ("no weekday", gmt[5..].to_owned()),
        (
            "2-digit year",
            gmt.replacen(&format!(" {year} "), &format!(" {} ", &year[2..]), 1),
        ),
    ];
    (accepted, refused)
}

// source: observed on AWS 2026-12-03 (controller probe, ListBuckets, Date signed and verbatim on the timestamp line, no x-amz-date): 200 for IMF-fixdate GMT and -0000, EST and +0100 (the zone moves the instant), RFC 850, asctime (the timestamp line keeps the double space, the canonical header collapses it), a lowercase weekday or month, a wrong weekday; 403 AccessDenied "AWS authentication requires a valid Date or x-amz-date header" for a misspelled weekday, no weekday, a 2-digit year in the RFC 1123 form
#[tokio::test]
async fn date_header_forms() {
    let t = case("date_header_forms").await;
    let now = SystemTime::now();
    let (accepted, refused) = date_forms(now);
    let list = |date: &str| {
        t.raw()
            .request(Method::GET, "/")
            .sign_at(now)
            .sign_with_date_header(date)
            .send()
    };
    for (what, date) in &accepted {
        let resp = list(date).await;
        assert_eq!(
            resp.status,
            StatusCode::OK,
            "{what} {date:?}: {:?}",
            resp.error_code()
        );
    }
    for (what, date) in &refused {
        assert_no_request_time(&list(date).await, &format!("{what} {date:?}"));
    }
}

// source: observed on AWS 2026-12-03 (controller probe, ListBuckets): with no x-amz-date, a Date outside SignedHeaders times the request (its value on the timestamp line 200, the ISO 8601 form 403 SignatureDoesNotMatch); neither Date nor x-amz-date is 403 AccessDenied "AWS authentication requires a valid Date or x-amz-date header", and so is an invalid x-amz-date with a valid Date; a Date repeated with two values times the request by the first (first on the timestamp line 200, second 403 SignatureDoesNotMatch)
#[tokio::test]
async fn date_header_precedence() {
    let t = case("date_header_precedence").await;
    let now = SystemTime::now();
    let (date, amz_date) = signing_dates(now);
    let (earlier, _) = signing_dates(now - Duration::from_secs(2));
    let list = || t.raw().request(Method::GET, "/").sign_at(now);
    let unsigned = list()
        .hand_signed()
        .timestamp_line(&date)
        .unsigned_header("date", &date)
        .send()
        .await;
    let unsigned_iso = list()
        .hand_signed()
        .timestamp_line(&amz_date)
        .unsigned_header("date", &date)
        .expect_signature_mismatch()
        .send()
        .await;
    let neither = list().hand_signed().timestamp_line(&amz_date).send().await;
    let invalid_amz_date = list()
        .sign_with_date_header(&date)
        .header("x-amz-date", "garbage")
        .send()
        .await;
    let repeated = || list().sign_with_date_header(&date).header("date", &earlier);
    let first = repeated().send().await;
    let second = repeated()
        .timestamp_line(&earlier)
        .expect_signature_mismatch()
        .send()
        .await;

    for (what, resp) in [("unsigned Date", &unsigned), ("first Date", &first)] {
        assert_eq!(
            resp.status,
            StatusCode::OK,
            "{what}: {:?}",
            resp.error_code()
        );
    }
    for (what, resp) in [
        ("unsigned Date, ISO 8601", &unsigned_iso),
        ("second Date", &second),
    ] {
        assert_eq!(resp.status, StatusCode::FORBIDDEN, "{what}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("SignatureDoesNotMatch"),
            "{what}"
        );
    }
    assert_no_request_time(&neither, "neither header");
    assert_no_request_time(&invalid_amz_date, "invalid x-amz-date");
}

// source: observed on AWS 2026-12-03 (controller probe): a STREAMING-AWS4-HMAC-SHA256-PAYLOAD PutObject timed by Date (no x-amz-date) is 200 with the Date value verbatim on the timestamp line of the chunk strings to sign, 403 SignatureDoesNotMatch with the ISO 8601 form there
// unverified: the request sends Content-Encoding aws-chunked (the probe headers were not recorded); the object holds the decoded body; nothing is stored for the ISO 8601 chunks
#[tokio::test]
async fn date_header_times_aws_chunked_put() {
    let t = case("date_header_times_aws_chunked_put").await;
    let bucket = t.fresh_bucket().await;
    let now = SystemTime::now();
    let (date, amz_date) = signing_dates(now);
    let data = b"hello";
    let scope = format!("{}/{}/s3/aws4_request", &amz_date[..8], t.region);
    let hex_sha256 = |bytes: &[u8]| -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    };
    let chunked = |key: &str, chunk_timestamp_line: &str| {
        let req = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/{key}"))
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", &data.len().to_string())
            .payload_hash("STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
            .sign_at(now)
            .sign_with_date_header(&date)
            .into_http();
        let authorization = req.headers()["authorization"].to_str().unwrap();
        let seed = authorization
            .rsplit_once("Signature=")
            .unwrap()
            .1
            .to_owned();
        let signing_key = v4::generate_signing_key(&t.secret_key, now, &t.region, "s3");
        let sign = |prev: &str, chunk: &[u8]| {
            let string_to_sign = format!(
                "AWS4-HMAC-SHA256-PAYLOAD\n{chunk_timestamp_line}\n{scope}\n{prev}\n{}\n{}",
                hex_sha256(b""),
                hex_sha256(chunk)
            );
            v4::calculate_signature(&signing_key, string_to_sign.as_bytes())
        };
        let first = sign(&seed, data);
        let last = sign(&first, b"");
        let body = format!(
            "{:x};chunk-signature={first}\r\nhello\r\n0;chunk-signature={last}\r\n\r\n",
            data.len()
        );
        let (parts, _) = req.into_parts();
        reqwest::Request::try_from(http::Request::from_parts(parts, body)).unwrap()
    };
    let http = reqwest::Client::new();
    let mut answers = Vec::new();
    for (key, line) in [("date", &date), ("iso", &amz_date)] {
        let resp = http.execute(chunked(key, line)).await.unwrap();
        answers.push(RawResponse {
            status: resp.status(),
            headers: resp.headers().clone(),
            body: resp.bytes().await.unwrap(),
        });
    }
    let stored = match t
        .client
        .get_object()
        .bucket(&bucket)
        .key("date")
        .send()
        .await
    {
        Ok(out) => out
            .body
            .collect()
            .await
            .ok()
            .map(|b| b.into_bytes().to_vec()),
        Err(_) => None,
    };
    let iso_stored = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("iso")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let [verbatim, iso] = &answers[..] else {
        unreachable!()
    };
    assert_eq!(
        verbatim.status,
        StatusCode::OK,
        "{:?}",
        verbatim.error_code()
    );
    assert_eq!(stored.as_deref(), Some(&data[..]));
    assert_eq!(iso.status, StatusCode::FORBIDDEN);
    assert_eq!(iso.error_code().as_deref(), Some("SignatureDoesNotMatch"));
    assert!(iso_stored.is_err());
}

// unverified: a STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER PutObject timed by Date (no x-amz-date), the Date value verbatim on the timestamp line of the seed, chunk and trailer strings to sign, with a signed x-amz-checksum-crc32 trailer, is 200 and stores the decoded body (the 2026-12-03 controller probe covered the chunk form only)
#[tokio::test]
async fn date_header_times_aws_chunked_trailer_put() {
    let t = case("date_header_times_aws_chunked_trailer_put").await;
    let bucket = t.fresh_bucket().await;
    let now = SystemTime::now();
    let (date, amz_date) = signing_dates(now);
    let data = b"hello";
    let trailer = "x-amz-checksum-crc32:NhCmhg==";
    let scope = format!("{}/{}/s3/aws4_request", &amz_date[..8], t.region);
    let hex_sha256 = |bytes: &[u8]| -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    };
    let req = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", &data.len().to_string())
        .header("x-amz-trailer", "x-amz-checksum-crc32")
        .payload_hash("STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER")
        .sign_at(now)
        .sign_with_date_header(&date)
        .into_http();
    let authorization = req.headers()["authorization"].to_str().unwrap();
    let seed = authorization
        .rsplit_once("Signature=")
        .unwrap()
        .1
        .to_owned();
    let signing_key = v4::generate_signing_key(&t.secret_key, now, &t.region, "s3");
    let sign = |kind: &str, prev: &str, hashed: String| {
        let string_to_sign = format!("{kind}\n{date}\n{scope}\n{prev}\n{hashed}");
        v4::calculate_signature(&signing_key, string_to_sign.as_bytes())
    };
    let chunk = |prev: &str, bytes: &[u8]| {
        sign(
            "AWS4-HMAC-SHA256-PAYLOAD",
            prev,
            format!("{}\n{}", hex_sha256(b""), hex_sha256(bytes)),
        )
    };
    let first = chunk(&seed, data);
    let last = chunk(&first, b"");
    let trailer_signature = sign(
        "AWS4-HMAC-SHA256-TRAILER",
        &last,
        hex_sha256(format!("{trailer}\n").as_bytes()),
    );
    let body = format!(
        "{:x};chunk-signature={first}\r\nhello\r\n0;chunk-signature={last}\r\n{trailer}\r\nx-amz-trailer-signature:{trailer_signature}\r\n\r\n",
        data.len()
    );
    let (parts, _) = req.into_parts();
    let sent = reqwest::Client::new()
        .execute(reqwest::Request::try_from(http::Request::from_parts(parts, body)).unwrap())
        .await;
    let resp = match sent {
        Ok(resp) => Ok(RawResponse {
            status: resp.status(),
            headers: resp.headers().clone(),
            body: resp.bytes().await.unwrap_or_default(),
        }),
        Err(e) => Err(e),
    };
    let stored = match t.client.get_object().bucket(&bucket).key("k").send().await {
        Ok(out) => out
            .body
            .collect()
            .await
            .ok()
            .map(|b| b.into_bytes().to_vec()),
        Err(_) => None,
    };
    t.destroy_bucket(&bucket).await;

    let resp = resp.expect("sending the PutObject");
    assert_eq!(resp.status, StatusCode::OK, "{}", resp.probe());
    assert_eq!(stored.as_deref(), Some(&data[..]));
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
