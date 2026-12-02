use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawResponse, Target, case, put, random_bucket_name, run_deadline_passed};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

const TAGGING: &str = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";
const PUBLIC_ACCESS_BLOCK: &str = r#"<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#;
const VERSIONING: &str = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Suspended</Status></VersioningConfiguration>"#;
const DELETE: &str = "<Delete><Object><Key>k</Key></Object></Delete>";
const CORS: &str = r#"<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>"#;
const WEBSITE: &str = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>"#;
const OVER_ATTEMPTS: usize = 50;

fn content_md5(body: &[u8]) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body).md5)
}

/// `body` padded with spaces after its closing tag to `len` bytes.
fn padded(body: &str, len: usize) -> Vec<u8> {
    let mut bytes = body.as_bytes().to_vec();
    bytes.resize(len, b' ');
    bytes
}

async fn send(t: &Target, method: Method, path: &str, body: Vec<u8>) -> RawResponse {
    let md5 = content_md5(&body);
    t.raw()
        .request(method, path)
        .header("content-md5", &md5)
        .body(body)
        .send()
        .await
}

/// `send` of a body over its cap. The answer comes before the body is read and the connection is
/// then closed, so a client still writing a large body can see a reset instead of the answer
/// (docs/notes.md); only that failure is retried, at most `OVER_ATTEMPTS` times.
async fn send_over(t: &Target, method: Method, path: &str, body: Vec<u8>) -> RawResponse {
    try_send_over(t, method, path, body)
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

/// `send_over` that returns a transport failure, or `OVER_ATTEMPTS` resets, instead of panicking.
async fn try_send_over(
    t: &Target,
    method: Method,
    path: &str,
    body: Vec<u8>,
) -> Result<RawResponse, String> {
    let md5 = content_md5(&body);
    let mut resets = Vec::new();
    while resets.len() < OVER_ATTEMPTS {
        match t
            .raw()
            .request(method.clone(), path)
            .header("content-md5", &md5)
            .body(body.clone())
            .try_send()
            .await
        {
            Ok(resp) => return Ok(resp),
            Err(e) if e.is_reset_while_sending() => resets.push(e.to_string()),
            Err(e) => return Err(e.to_string()),
        }
    }
    Err(format!("no answer in {OVER_ATTEMPTS} attempts: {resets:?}"))
}

/// AWS's PutBucketTagging limit, between the 131,073 bytes it accepted (run 4) and the 262,144 it
/// refused (run 5): a bisection of at most 17 requests, stopped at `CONFORMANCE_DEADLINE`, at a
/// transport failure or at an answer that is neither a success nor MaxMessageLengthExceeded.
/// Never fails the test.
async fn bisect_bucket_tagging(t: &Target, bucket: &str) -> String {
    let path = format!("/{bucket}?tagging");
    let (mut accepted, mut refused) = (131_073, 262_144);
    let (mut requests, mut limit_field) = (0, None);
    let mut stop = None;
    while refused - accepted > 1 {
        if run_deadline_passed() {
            stop = Some("stopped at the run deadline".to_owned());
            break;
        }
        let size = accepted + (refused - accepted) / 2;
        let resp = match try_send_over(t, Method::PUT, &path, padded(TAGGING, size)).await {
            Ok(resp) => resp,
            Err(e) => {
                stop = Some(format!("stopped at {size} bytes: {e}"));
                break;
            }
        };
        requests += 1;
        if resp.status.is_success() {
            accepted = size;
        } else if resp.error_code().as_deref() == Some("MaxMessageLengthExceeded") {
            refused = size;
            limit_field = resp.error_field("MaxMessageLengthBytes").or(limit_field);
        } else {
            stop = Some(format!(
                "stopped at {size} bytes: {} {:?}",
                resp.status,
                resp.error_code()
            ));
            break;
        }
    }
    format!(
        "largest accepted {accepted} bytes, smallest refused {refused} bytes, MaxMessageLengthBytes {limit_field:?}, {requests} requests{}",
        stop.map(|s| format!(", {s}")).unwrap_or_default()
    )
}

// unverified: AWS's answer to an XML body over these sizes is not documented (Mucket's caps, deviation xml-body-caps: PutBucketTagging 262,144, raised above the 131,073 bytes AWS accepted, while AWS refused 262,144 (the limit between them is bisected and recorded as an AWS-PROBE line); PutObjectTagging 16,384 and PutPublicAccessBlock 4,096, while AWS accepted one byte more; CreateBucket 4,096, DeleteObjects 8 MiB); the refusals over a cap other than PutBucketVersioning's, and PutBucketTagging at 262,144 bytes, are asserted on Mucket only and recorded on AWS as AWS-PROBE lines; an oversized PutObjectAcl and an owner-only ACL body within the cap get the 400 AccessControlListNotSupported every ACL write gets; every MaxMessageLengthExceeded names the cap that refused the body in MaxMessageLengthBytes, as AWS's PutBucketVersioning refusal does
// source: observed on AWS 2026-11-30 run 2 (400 AccessControlListNotSupported: PutBucketAcl over 4,096 bytes)
// source: observed on AWS 2026-11-30 run 3 (204: PutBucketTagging of 65,537 bytes)
// source: observed on AWS 2026-12-01 run 4 (204: PutBucketTagging of 131,073 bytes)
// source: observed on AWS 2026-12-02 run 5 (400 MaxMessageLengthExceeded, MaxMessageLengthBytes 1024: PutBucketVersioning of 4,096 and 4,097 bytes)
#[tokio::test]
async fn oversized_xml_bodies_are_refused() {
    let t = case("oversized_xml_bodies_are_refused").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let new_bucket = random_bucket_name();
    let owner = t
        .client
        .list_buckets()
        .send()
        .await
        .expect("ListBuckets")
        .owner()
        .and_then(|o| o.id())
        .expect("owner id")
        .to_owned();
    let acl = format!(
        r#"<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>{owner}</ID></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>{owner}</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>"#
    );
    let acl_rows = [
        ("PutBucketAcl", format!("/{bucket}?acl")),
        ("PutObjectAcl", format!("/{bucket}/k?acl")),
    ];
    let mut acl_results = Vec::new();
    for (op, path) in &acl_rows {
        let over = send_over(&t, Method::PUT, path, padded(&acl, 4_097)).await;
        let within = send(&t, Method::PUT, path, padded(&acl, 4_096)).await;
        acl_results.push((op, over, within));
    }
    let mut bucket_tagging = Vec::new();
    for size in [65_537, 131_073] {
        let resp = send(
            &t,
            Method::PUT,
            &format!("/{bucket}?tagging"),
            padded(TAGGING, size),
        )
        .await;
        bucket_tagging.push((size, resp));
    }
    let rows: Vec<(&str, Method, String, &str, usize, StatusCode)> = vec![
        (
            "PutBucketTagging",
            Method::PUT,
            format!("/{bucket}?tagging"),
            TAGGING,
            262_144,
            StatusCode::NO_CONTENT,
        ),
        (
            "PutObjectTagging",
            Method::PUT,
            format!("/{bucket}/k?tagging"),
            TAGGING,
            16_384,
            StatusCode::OK,
        ),
        (
            "PutPublicAccessBlock",
            Method::PUT,
            format!("/{bucket}?publicAccessBlock"),
            PUBLIC_ACCESS_BLOCK,
            4_096,
            StatusCode::OK,
        ),
        (
            "PutBucketVersioning",
            Method::PUT,
            format!("/{bucket}?versioning"),
            VERSIONING,
            1_024,
            StatusCode::OK,
        ),
        (
            "DeleteObjects",
            Method::POST,
            format!("/{bucket}?delete"),
            DELETE,
            8 * 1024 * 1024,
            StatusCode::OK,
        ),
    ];
    let mut results = Vec::new();
    for (op, method, path, body, cap, ok) in rows {
        let over = send_over(&t, method.clone(), &path, padded(body, cap + 1)).await;
        let within = send(&t, method, &path, padded(body, cap)).await;
        results.push((op, over, within, ok, cap));
    }
    let tagging_limit = if t.is_aws {
        Some(bisect_bucket_tagging(&t, &bucket).await)
    } else {
        None
    };
    t.track_bucket(&new_bucket);
    let create_over = t
        .raw()
        .request(Method::PUT, &format!("/{new_bucket}"))
        .body(padded("", 4_097))
        .send()
        .await;
    let created = t
        .raw()
        .request(Method::HEAD, &format!("/{new_bucket}"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    if created.status == StatusCode::OK {
        t.destroy_bucket(&new_bucket).await;
    } else {
        t.forget_bucket(&new_bucket);
    }

    if let Some(limit) = &tagging_limit {
        eprintln!("AWS-PROBE: PutBucketTagging limit: {limit}");
    }
    if t.is_aws {
        for (op, over, within, ..) in &results {
            for (what, resp) in [("one byte over", over), ("at", within)] {
                eprintln!(
                    "AWS-PROBE: {op} {what} Mucket's cap: {} {:?} MaxMessageLengthBytes {:?}",
                    resp.status,
                    resp.error_code(),
                    resp.error_field("MaxMessageLengthBytes")
                );
            }
        }
        eprintln!(
            "AWS-PROBE: CreateBucket one byte over Mucket's cap: {} {:?}; bucket created: {}",
            create_over.status,
            create_over.error_code(),
            created.status == StatusCode::OK
        );
    }
    for (size, resp) in &bucket_tagging {
        assert_eq!(
            resp.status,
            StatusCode::NO_CONTENT,
            "PutBucketTagging of {size} bytes: {:?}",
            resp.body
        );
    }
    for (op, over, within) in &acl_results {
        for (size, resp) in [("over", over), ("within", within)] {
            assert_eq!(
                resp.status,
                StatusCode::BAD_REQUEST,
                "{op} {size} the cap: {:?}",
                resp.body
            );
            assert_eq!(
                resp.error_code().as_deref(),
                Some("AccessControlListNotSupported"),
                "{op} {size} the cap"
            );
        }
    }
    for (op, over, within, ok, cap) in &results {
        if t.is_aws && *op == "PutBucketTagging" {
            continue;
        }
        assert_eq!(within.status, *ok, "{op} within the cap: {:?}", within.body);
        if t.is_aws && *op != "PutBucketVersioning" {
            continue;
        }
        assert_eq!(
            over.status,
            StatusCode::BAD_REQUEST,
            "{op}: {:?}",
            over.body
        );
        assert_eq!(
            over.error_code().as_deref(),
            Some("MaxMessageLengthExceeded"),
            "{op}"
        );
        assert_eq!(
            over.error_field("MaxMessageLengthBytes"),
            Some(cap.to_string()),
            "{op}"
        );
    }
    if t.is_aws {
        return;
    }
    assert_eq!(create_over.status, StatusCode::BAD_REQUEST, "CreateBucket");
    assert_eq!(
        create_over.error_code().as_deref(),
        Some("MaxMessageLengthExceeded"),
        "CreateBucket"
    );
    assert_eq!(
        created.status,
        StatusCode::NOT_FOUND,
        "CreateBucket created the bucket"
    );
}

// unverified: a PutBucketCors body over 65,536 bytes is refused before it is read and stores nothing (plan cap: the documented 64 KB CORS document limit)
#[tokio::test]
async fn oversized_cors_body_stores_nothing() {
    let t = case("oversized_cors_body_stores_nothing").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}?cors");
    let over = send_over(&t, Method::PUT, &path, padded(CORS, 65_537)).await;
    let after_over = t.raw().request(Method::GET, &path).send().await;
    let within = send(&t, Method::PUT, &path, padded(CORS, 65_536)).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(over.status, StatusCode::BAD_REQUEST, "{:?}", over.body);
    assert_eq!(
        over.error_code().as_deref(),
        Some("MaxMessageLengthExceeded")
    );
    assert_eq!(
        after_over.status,
        StatusCode::NOT_FOUND,
        "{:?}",
        after_over.body
    );
    assert_eq!(
        after_over.error_code().as_deref(),
        Some("NoSuchCORSConfiguration")
    );
    assert_eq!(within.status, StatusCode::OK, "{:?}", within.body);
}

// unverified: a PutBucketWebsite body over 131,072 bytes is refused before it is read and stores nothing (plan cap: the documented 128 KB request limit)
#[tokio::test]
async fn oversized_website_body_stores_nothing() {
    let t = case("oversized_website_body_stores_nothing").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}?website");
    let over = send_over(&t, Method::PUT, &path, padded(WEBSITE, 131_073)).await;
    let after_over = t.raw().request(Method::GET, &path).send().await;
    let within = send(&t, Method::PUT, &path, padded(WEBSITE, 131_072)).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(over.status, StatusCode::BAD_REQUEST, "{:?}", over.body);
    assert_eq!(
        over.error_code().as_deref(),
        Some("MaxMessageLengthExceeded")
    );
    assert_eq!(
        after_over.status,
        StatusCode::NOT_FOUND,
        "{:?}",
        after_over.body
    );
    assert_eq!(
        after_over.error_code().as_deref(),
        Some("NoSuchWebsiteConfiguration")
    );
    assert_eq!(within.status, StatusCode::OK, "{:?}", within.body);
}
