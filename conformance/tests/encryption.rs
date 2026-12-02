use aws_sdk_s3::operation::get_bucket_encryption::GetBucketEncryptionOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    ServerSideEncryption, ServerSideEncryptionByDefault, ServerSideEncryptionConfiguration,
    ServerSideEncryptionRule,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawClient, RawResponse, Target, case};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

const KMS_KEY_MESSAGE: &str = "a KMSMasterKeyID is not applicable if the default sse algorithm is not aws:kms or aws:kms:dsse";

fn encryption_xml(rules: &str) -> String {
    format!(
        r#"<ServerSideEncryptionConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{rules}</ServerSideEncryptionConfiguration>"#
    )
}

fn rule_xml(algorithm: &str, extra: &str) -> String {
    format!(
        "<Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>{algorithm}</SSEAlgorithm>{extra}</ApplyServerSideEncryptionByDefault></Rule>"
    )
}

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

async fn put_raw(raw: &RawClient, bucket: &str, body: &str) -> RawResponse {
    raw.request(Method::PUT, &format!("/{bucket}?encryption"))
        .header("content-md5", &content_md5(body))
        .body(body.to_owned())
        .send()
        .await
}

async fn delete_raw(raw: &RawClient, bucket: &str) -> RawResponse {
    raw.request(Method::DELETE, &format!("/{bucket}?encryption"))
        .send()
        .await
}

fn sse_rule(algorithm: &str, bucket_key: Option<bool>) -> ServerSideEncryptionRule {
    ServerSideEncryptionRule::builder()
        .apply_server_side_encryption_by_default(
            ServerSideEncryptionByDefault::builder()
                .sse_algorithm(ServerSideEncryption::from(algorithm))
                .build()
                .unwrap(),
        )
        .set_bucket_key_enabled(bucket_key)
        .build()
}

async fn put_encryption(t: &Target, bucket: &str, rule: ServerSideEncryptionRule) {
    let config = ServerSideEncryptionConfiguration::builder()
        .rules(rule)
        .build()
        .unwrap();
    t.eventually("PutBucketEncryption", || {
        t.client
            .put_bucket_encryption()
            .bucket(bucket)
            .server_side_encryption_configuration(config.clone())
            .send()
    })
    .await;
}

async fn get_encryption(t: &Target, bucket: &str) -> GetBucketEncryptionOutput {
    t.eventually("GetBucketEncryption", || {
        t.client.get_bucket_encryption().bucket(bucket).send()
    })
    .await
}

/// `get_encryption` read again until its `summary` is `expected` (AWS can answer with the
/// configuration a put replaced for a while: still after 60 s in runs 3 and 4, so this waits
/// through `Target::settle_change`); the last read either way. One read on Mucket.
async fn get_encryption_until(
    t: &Target,
    bucket: &str,
    expected: &[(String, Option<String>, Option<bool>)],
) -> GetBucketEncryptionOutput {
    let read = t
        .settle_change(|| async {
            let out = get_encryption(t, bucket).await;
            if summary(&out) == expected {
                Ok(out)
            } else {
                Err(out)
            }
        })
        .await;
    match read {
        Ok(out) | Err(out) => out,
    }
}

/// `(SSEAlgorithm, KMSMasterKeyID, BucketKeyEnabled)` of each rule.
fn summary(out: &GetBucketEncryptionOutput) -> Vec<(String, Option<String>, Option<bool>)> {
    out.server_side_encryption_configuration()
        .map(|c| c.rules())
        .unwrap_or_default()
        .iter()
        .map(|r| {
            let default = r.apply_server_side_encryption_by_default();
            (
                default
                    .map(|d| d.sse_algorithm().as_str().to_owned())
                    .unwrap_or_default(),
                default
                    .and_then(|d| d.kms_master_key_id())
                    .map(str::to_owned),
                r.bucket_key_enabled(),
            )
        })
        .collect()
}

fn sse_s3(bucket_key: bool) -> Vec<(String, Option<String>, Option<bool>)> {
    vec![("AES256".to_owned(), None, Some(bucket_key))]
}

#[track_caller]
fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, what: &str) {
    assert_eq!(resp.status, status, "{what}: {:?}", resp.body);
    assert_eq!(resp.error_code().as_deref(), Some(code), "{what}");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketEncryption.html
#[tokio::test]
async fn fresh_bucket_reports_sse_s3() {
    let t = case("fresh_bucket_reports_sse_s3").await;
    let bucket = t.fresh_bucket().await;
    let got = get_encryption(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(summary(&got), sse_s3(false));
}

// unverified: a new bucket reports SSE-C as blocked (announced for April 2026; no recording)
#[tokio::test]
async fn fresh_bucket_blocks_sse_c() {
    let t = case("fresh_bucket_blocks_sse_c").await;
    let bucket = t.fresh_bucket().await;
    let resp = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?encryption"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::OK, "{:?}", resp.body);
    let body = String::from_utf8(resp.body.to_vec()).unwrap();
    assert!(
        body.contains("<EncryptionType>SSE-C</EncryptionType>"),
        "{body}"
    );
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_api.snapshot.json
#[tokio::test]
async fn bucket_encryption_round_trip() {
    let t = case("bucket_encryption_round_trip").await;
    let bucket = t.fresh_bucket().await;
    put_encryption(&t, &bucket, sse_rule("AES256", Some(true))).await;
    let enabled = get_encryption(&t, &bucket).await;
    put_encryption(&t, &bucket, sse_rule("AES256", None)).await;
    let plain = get_encryption(&t, &bucket).await;
    put_encryption(&t, &bucket, sse_rule("AES256", Some(true))).await;
    let deleted = delete_raw(&t.raw(), &bucket).await;
    let after_delete = get_encryption(&t, &bucket).await;
    let deleted_again = delete_raw(&t.raw(), &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(summary(&enabled), sse_s3(true));
    assert_eq!(summary(&plain), sse_s3(false));
    assert_eq!(deleted.status, StatusCode::NO_CONTENT, "{:?}", deleted.body);
    assert_eq!(summary(&after_delete), sse_s3(false));
    assert_eq!(
        deleted_again.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        deleted_again.body
    );
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_api.snapshot.json
#[tokio::test]
async fn put_bucket_encryption_validation() {
    let t = case("put_bucket_encryption_validation").await;
    let bucket = t.fresh_bucket().await;
    let raw = t.raw();
    let aes = rule_xml("AES256", "");
    let zero = put_raw(&raw, &bucket, &encryption_xml("")).await;
    let two = put_raw(&raw, &bucket, &encryption_xml(&format!("{aes}{aes}"))).await;
    let key_id = put_raw(
        &raw,
        &bucket,
        &encryption_xml(&rule_xml("AES256", "<KMSMasterKeyID>k</KMSMasterKeyID>")),
    )
    .await;
    let after = get_encryption(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(&zero, StatusCode::BAD_REQUEST, "MalformedXML", "zero rules");
    assert_error(&two, StatusCode::BAD_REQUEST, "MalformedXML", "two rules");
    assert_error(
        &key_id,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "AES256 with a key id",
    );
    assert_eq!(
        key_id.error_field("Message").as_deref(),
        Some(KMS_KEY_MESSAGE)
    );
    assert_eq!(summary(&after), sse_s3(false));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketEncryption.html
#[tokio::test]
async fn put_bucket_encryption_applies_kms() {
    let t = case("put_bucket_encryption_applies_kms").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put_encryption(&t, &bucket, sse_rule("aws:kms", None)).await;
    let got = get_encryption(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(summary(&got)[0].0, "aws:kms");
}

// Mucket only: deviation bucket-encryption-sse-s3-only.
#[tokio::test]
async fn put_bucket_encryption_kms_current_behavior() {
    let t = case("put_bucket_encryption_kms_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let raw = t.raw();
    let mut results = Vec::new();
    for (what, rules) in [
        ("aws:kms", rule_xml("aws:kms", "")),
        (
            "aws:kms:dsse",
            rule_xml("aws:kms:dsse", "<KMSMasterKeyID>k</KMSMasterKeyID>"),
        ),
        ("bogus", rule_xml("bogus", "")),
        (
            "BlockedEncryptionTypes NONE",
            "<Rule><BlockedEncryptionTypes><EncryptionType>NONE</EncryptionType></BlockedEncryptionTypes></Rule>"
                .to_owned(),
        ),
        (
            "empty BlockedEncryptionTypes",
            "<Rule><BlockedEncryptionTypes/></Rule>".to_owned(),
        ),
    ] {
        results.push((what, put_raw(&raw, &bucket, &encryption_xml(&rules)).await));
    }
    let after = get_encryption(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (what, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", what);
    }
    assert_eq!(summary(&after), sse_s3(false));
}

// source: https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html
#[tokio::test]
async fn bucket_encryption_needs_permission() {
    let t = case("bucket_encryption_needs_permission").await;
    let bucket = t.fresh_bucket().await;
    let user = t.fresh_user().await;
    let reader = t
        .user_with_policy(Some(&format!(
            r#"{{"Effect":"Allow","Action":"s3:GetEncryptionConfiguration","Resource":"arn:aws:s3:::{bucket}"}}"#
        )))
        .await;
    let (raw, reader_raw) = (t.raw_as(&user.creds), t.raw_as(&reader.creds));
    let body = encryption_xml(&rule_xml("AES256", ""));
    let get = |raw: &RawClient| {
        raw.request(Method::GET, &format!("/{bucket}?encryption"))
            .send()
    };
    let before = (
        get(&raw).await,
        put_raw(&raw, &bucket, &body).await,
        delete_raw(&raw, &bucket).await,
    );
    let allowed = t
        .settle(|| async {
            let resp = get(&reader_raw).await;
            if resp.status == StatusCode::OK {
                Ok(resp)
            } else {
                Err(resp)
            }
        })
        .await;
    let after = (
        put_raw(&reader_raw, &bucket, &body).await,
        delete_raw(&reader_raw, &bucket).await,
    );
    let unsigned = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?encryption"))
        .unsigned()
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&reader.name).await;

    for (what, resp) in [
        ("get without a policy", &before.0),
        ("put without a policy", &before.1),
        ("delete without a policy", &before.2),
        ("put with get only", &after.0),
        ("delete with get only", &after.1),
        ("unsigned get", &unsigned),
    ] {
        assert_error(resp, StatusCode::FORBIDDEN, "AccessDenied", what);
    }
    let allowed = allowed.unwrap_or_else(|resp| panic!("get with the policy: {:?}", resp.body));
    assert!(
        String::from_utf8_lossy(&allowed.body).contains("<SSEAlgorithm>AES256</SSEAlgorithm>"),
        "{:?}",
        allowed.body
    );
}

// source: observed on AWS 2026-11-30 run 3 (200, then BucketKeyEnabled false read back after 60 s: a rule with only BlockedEncryptionTypes SSE-C and BucketKeyEnabled true)
// source: observed on AWS 2026-12-02 run 5 (200 and read back as the SSE-S3 rule once the replaced configuration settled: a rule with only BucketKeyEnabled false, then one with only BlockedEncryptionTypes SSE-C and BucketKeyEnabled true, which reads back BucketKeyEnabled true; run 3's false was the stale previous rule)
#[tokio::test]
async fn put_bucket_encryption_partial_rules() {
    let t = case("put_bucket_encryption_partial_rules").await;
    let bucket = t.fresh_bucket().await;
    let raw = t.raw();
    let key_only = put_raw(
        &raw,
        &bucket,
        &encryption_xml("<Rule><BucketKeyEnabled>false</BucketKeyEnabled></Rule>"),
    )
    .await;
    let after_key_only = get_encryption_until(&t, &bucket, &sse_s3(false)).await;
    let blocked = put_raw(
        &raw,
        &bucket,
        &encryption_xml(
            "<Rule><BlockedEncryptionTypes><EncryptionType>SSE-C</EncryptionType></BlockedEncryptionTypes><BucketKeyEnabled>true</BucketKeyEnabled></Rule>",
        ),
    )
    .await;
    let after_blocked = get_encryption_until(&t, &bucket, &sse_s3(true)).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(key_only.status, StatusCode::OK, "{:?}", key_only.body);
    assert_eq!(summary(&after_key_only), sse_s3(false));
    assert_eq!(blocked.status, StatusCode::OK, "{:?}", blocked.body);
    assert_eq!(summary(&after_blocked), sse_s3(true));
}

// unverified: BucketKeyEnabled does not change object responses for SSE-S3
#[tokio::test]
async fn objects_report_sse_s3_whatever_the_bucket_says() {
    let t = case("objects_report_sse_s3_whatever_the_bucket_says").await;
    let bucket = t.fresh_bucket().await;
    put_encryption(&t, &bucket, sse_rule("AES256", Some(true))).await;
    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(b"data"))
        .send()
        .await
        .expect("PutObject");
    let head = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .expect("HeadObject");
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        put.server_side_encryption(),
        Some(&ServerSideEncryption::Aes256)
    );
    assert_eq!(put.bucket_key_enabled(), None);
    assert_eq!(
        head.server_side_encryption(),
        Some(&ServerSideEncryption::Aes256)
    );
    assert_eq!(head.bucket_key_enabled(), None);
}

// source: observed on AWS 2026-11-30 run 2 (200: a 4,097-byte PutBucketEncryption body)
// unverified: a 65,536-byte body is accepted; AWS's limit is not documented, so the 65,537-byte refusal (Mucket's cap, deviation xml-body-caps) is asserted on Mucket only
#[tokio::test]
async fn oversized_encryption_body_stores_nothing() {
    let t = case("oversized_encryption_body_stores_nothing").await;
    let bucket = t.fresh_bucket().await;
    let path = format!("/{bucket}?encryption");
    let padded = |len: usize| {
        let mut body = encryption_xml(
            "<Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule>",
        );
        body.push_str(&" ".repeat(len - body.len()));
        body
    };
    let over_body = padded(65_537);
    let mut resets = Vec::new();
    let over = loop {
        if t.is_aws {
            break None;
        }
        match t
            .raw()
            .request(Method::PUT, &path)
            .header("content-md5", &content_md5(&over_body))
            .body(over_body.clone())
            .try_send()
            .await
        {
            Ok(resp) => break Some(resp),
            Err(e) if e.is_reset_while_sending() && resets.len() < 50 => resets.push(e.to_string()),
            Err(e) => panic!("{e} after {resets:?}"),
        }
    };
    let after_over = get_encryption(&t, &bucket).await;
    let past_4096 = put_raw(&t.raw(), &bucket, &padded(4_097)).await;
    let within = put_raw(&t.raw(), &bucket, &padded(65_536)).await;
    let after_within = get_encryption_until(&t, &bucket, &sse_s3(true)).await;
    t.destroy_bucket(&bucket).await;

    if let Some(over) = &over {
        assert_error(
            over,
            StatusCode::BAD_REQUEST,
            "MaxMessageLengthExceeded",
            "over the cap",
        );
    }
    assert_eq!(summary(&after_over), sse_s3(false));
    assert_eq!(past_4096.status, StatusCode::OK, "{:?}", past_4096.body);
    assert_eq!(within.status, StatusCode::OK, "{:?}", within.body);
    assert_eq!(summary(&after_within), sse_s3(true));
}
