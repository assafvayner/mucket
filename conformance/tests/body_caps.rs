use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawResponse, Target, case, put, random_bucket_name};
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

// unverified: AWS's own limits for PutObjectTagging, PutPublicAccessBlock and CreateBucket bodies (Mucket's caps, deviation xml-body-caps: PutObjectTagging 16,384 and PutPublicAccessBlock 4,096, while AWS accepts one byte more; CreateBucket 4,096, where AWS's MalformedXML answers a body of spaces, not its size)
// source: observed on AWS 2026-11-30 run 2 (400 AccessControlListNotSupported: PutBucketAcl over 4,096 bytes)
// source: observed on AWS 2026-11-30 run 3 (204: PutBucketTagging of 65,537 bytes)
// source: observed on AWS 2026-12-01 run 4 (204: PutBucketTagging of 131,073 bytes)
// source: observed on AWS 2026-12-02 run 5 (400 MaxMessageLengthExceeded, MaxMessageLengthBytes 1024: PutBucketVersioning of 4,096 and 4,097 bytes)
// source: observed on AWS 2026-12-02 run 6 (400 MaxMessageLengthExceeded, MaxMessageLengthBytes 163840: PutBucketTagging of 163,841 bytes, 163,840 accepted; MaxMessageLengthBytes 2048000: DeleteObjects of 8 MiB and 8 MiB + 1)
// source: observed on AWS 2026-12-02 run 7 (200: DeleteObjects of exactly 2,048,000 bytes)
// source: observed on AWS 2026-12-02 runs 5-7 (200: PutObjectTagging of 16,385 bytes and PutPublicAccessBlock of 4,097 bytes; 400 MalformedXML, bucket not created: CreateBucket with a body of 4,097 spaces, which is not XML, so this says nothing of a size cap)
// source: observed on AWS 2026-12-02 run 8 (every row asserted: 400 AccessControlListNotSupported: PutBucketAcl and PutObjectAcl with an owner-only AccessControlPolicy of 4,096 and 4,097 bytes; 204: PutBucketTagging of 65,537, 131,073 and 163,840 bytes; 400 MaxMessageLengthExceeded with MaxMessageLengthBytes the cap: PutBucketTagging of 163,841, PutBucketVersioning of 1,025 and DeleteObjects of 2,048,001 bytes; 200 within the cap: PutObjectTagging 16,384, PutPublicAccessBlock 4,096, PutBucketVersioning 1,024, DeleteObjects 2,048,000; 200: PutObjectTagging of 16,385 and PutPublicAccessBlock of 4,097 bytes; 400 MalformedXML, not created: CreateBucket with 4,097 spaces)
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
            163_840,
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
            2_048_000,
            StatusCode::OK,
        ),
    ];
    let mut results = Vec::new();
    for (op, method, path, body, cap, ok) in rows {
        let over = send_over(&t, method.clone(), &path, padded(body, cap + 1)).await;
        let within = send(&t, method, &path, padded(body, cap)).await;
        results.push((op, over, within, ok, cap));
    }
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
        assert_eq!(within.status, *ok, "{op} within the cap: {:?}", within.body);
        if t.is_aws && matches!(*op, "PutObjectTagging" | "PutPublicAccessBlock") {
            assert_eq!(over.status, *ok, "{op} one byte over: {:?}", over.body);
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
    assert_eq!(create_over.status, StatusCode::BAD_REQUEST, "CreateBucket");
    assert_eq!(
        create_over.error_code().as_deref(),
        Some(if t.is_aws {
            "MalformedXML"
        } else {
            "MaxMessageLengthExceeded"
        }),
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
