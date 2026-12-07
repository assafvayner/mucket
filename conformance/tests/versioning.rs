use std::time::{Duration, SystemTime};

use aws_sdk_s3::operation::get_bucket_versioning::GetBucketVersioningOutput;
use aws_sdk_s3::primitives::{ByteStream, DateTime, DateTimeFormat};
use aws_sdk_s3::types::{BucketVersioningStatus, ChecksumAlgorithm, ChecksumMode};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    Listed, RawResponse, Target, all_versions, case, put, put_version, random_bucket_name,
    set_versioning, versioned_bucket,
};
use http::{HeaderMap, Method, StatusCode};
use md5::{Digest as _, Md5};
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

async fn put_without_md5(
    t: &Target,
    bucket: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> RawResponse {
    let mut req = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}?versioning"));
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.body(body.to_owned()).send().await
}

fn crc32_of(body: &str) -> String {
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-checksum-crc32", "AAAAAA==".parse().unwrap());
    digest_body(&headers, body.as_bytes())
        .checksum
        .expect("crc32 digest")
        .1
}

async fn get_versioning(t: &Target, bucket: &str) -> GetBucketVersioningOutput {
    t.client
        .get_bucket_versioning()
        .bucket(bucket)
        .send()
        .await
        .unwrap_or_else(|e| panic!("getting versioning of {bucket}: {e:?}"))
}

async fn delete_raw(t: &Target, bucket: &str, key: &str, query: &str) -> RawResponse {
    t.raw()
        .request(Method::DELETE, &format!("/{bucket}/{key}{query}"))
        .send()
        .await
}

async fn listed_keys(t: &Target, bucket: &str) -> Vec<String> {
    t.client
        .list_objects_v2()
        .bucket(bucket)
        .send()
        .await
        .unwrap_or_else(|e| panic!("listing {bucket}: {e:?}"))
        .contents()
        .iter()
        .filter_map(|o| o.key().map(str::to_owned))
        .collect()
}

fn latest_marker(listed: &[Listed], key: &str) -> Option<String> {
    listed
        .iter()
        .find(|l| l.key == key && l.is_latest && l.is_delete_marker)
        .map(|l| l.version_id.clone())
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

// unverified: 400 MalformedXML for a lowercase (enabled) Status and 400 BadDigest for a wrong Content-MD5 (the rows before empty Status passed on AWS run 2)
// source: observed on AWS 2026-11-30 run 2 (400 IllegalVersioningConfigurationException: empty Status)
#[tokio::test]
async fn versioning_invalid_configurations() {
    let t = case("versioning_invalid_configurations").await;
    let bucket = t.fresh_bucket().await;
    let missing = put_raw(&t, &bucket, &versioning_xml(""), &[]).await;
    let empty_body = put_raw(&t, &bucket, "", &[]).await;
    let empty_status = put_raw(&t, &bucket, &versioning_xml("<Status></Status>"), &[]).await;
    let lowercase = put_raw(
        &t,
        &bucket,
        &versioning_xml("<Status>enabled</Status>"),
        &[],
    )
    .await;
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
        &empty_body,
        StatusCode::BAD_REQUEST,
        "MissingRequestBodyError",
        "empty body",
    );
    assert_error(
        &empty_status,
        StatusCode::BAD_REQUEST,
        "IllegalVersioningConfigurationException",
        "empty Status",
    );
    assert_error(
        &lowercase,
        StatusCode::BAD_REQUEST,
        "MalformedXML",
        "Status enabled",
    );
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

// unverified: Content-MD5 and x-amz-checksum-* are optional and verified when present; x-amz-sdk-checksum-algorithm must name the checksum header sent (400 InvalidRequest), as on PutObject
#[tokio::test]
async fn versioning_checksum_headers() {
    let t = case("versioning_checksum_headers").await;
    let bucket = t.fresh_bucket().await;
    let enabled = versioning_xml("<Status>Enabled</Status>");
    let crc = crc32_of(&enabled);
    let sdk_without_value = put_raw(
        &t,
        &bucket,
        &enabled,
        &[("x-amz-sdk-checksum-algorithm", "CRC32")],
    )
    .await;
    let sdk_disagrees = put_without_md5(
        &t,
        &bucket,
        &enabled,
        &[
            ("x-amz-sdk-checksum-algorithm", "SHA256"),
            ("x-amz-checksum-crc32", &crc),
        ],
    )
    .await;
    let crc_mismatch = put_without_md5(
        &t,
        &bucket,
        &enabled,
        &[("x-amz-checksum-crc32", "AAAAAA==")],
    )
    .await;
    let unknown_sdk = put_without_md5(
        &t,
        &bucket,
        &enabled,
        &[
            ("x-amz-sdk-checksum-algorithm", "BOGUS"),
            ("x-amz-checksum-crc32", &crc),
        ],
    )
    .await;
    let after_errors = get_versioning(&t, &bucket).await;
    let no_digest = put_without_md5(
        &t,
        &bucket,
        &versioning_xml("<Status>Suspended</Status>"),
        &[],
    )
    .await;
    let after_no_digest = get_versioning(&t, &bucket).await;
    let with_crc = put_without_md5(
        &t,
        &bucket,
        &enabled,
        &[
            ("x-amz-sdk-checksum-algorithm", "CRC32"),
            ("x-amz-checksum-crc32", &crc),
        ],
    )
    .await;
    let after_crc = get_versioning(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &sdk_without_value,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "x-amz-sdk-checksum-algorithm without x-amz-checksum-crc32",
    );
    assert_error(
        &sdk_disagrees,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "x-amz-sdk-checksum-algorithm SHA256 with x-amz-checksum-crc32",
    );
    assert_error(
        &crc_mismatch,
        StatusCode::BAD_REQUEST,
        "BadDigest",
        "x-amz-checksum-crc32 mismatch",
    );
    assert_error(
        &unknown_sdk,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "unknown x-amz-sdk-checksum-algorithm",
    );
    assert_eq!(after_errors.status(), None);
    assert_eq!(no_digest.status, StatusCode::OK);
    assert_eq!(
        after_no_digest.status(),
        Some(&BucketVersioningStatus::Suspended)
    );
    assert_eq!(with_crc.status, StatusCode::OK);
    assert_eq!(after_crc.status(), Some(&BucketVersioningStatus::Enabled));
}

// unverified: S3's support for SHA512 and XXHASH3 checksums on PutBucketVersioning; Mucket answers 501
#[tokio::test]
async fn versioning_unsupported_checksums_are_501() {
    let t = case("versioning_unsupported_checksums_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let enabled = versioning_xml("<Status>Enabled</Status>");
    let mut results = Vec::new();
    for (name, value) in [
        ("x-amz-checksum-sha512", "AAAA"),
        ("x-amz-sdk-checksum-algorithm", "XXHASH3"),
    ] {
        results.push((
            name,
            put_without_md5(&t, &bucket, &enabled, &[(name, value)]).await,
        ));
    }
    let state = get_versioning(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", name);
    }
    assert_eq!(state.status(), None);
}

// unverified: whether S3 reads a trailing checksum on PutBucketVersioning, PutBucketTagging, PutObjectTagging, DeleteObjects, PutBucketPolicy, PutPublicAccessBlock, PutBucketCors, PutBucketWebsite and PutBucketEncryption; Mucket answers 501; S3's answer to a signed PutObjectTagging and DeleteObjects (no Content-MD5) whose aws-chunked body (STREAMING-UNSIGNED-PAYLOAD-TRAILER) carries the XML and a trailing x-amz-checksum-crc32, and whether they apply (AWS-PROBE lines); Mucket answers those 400 IncompleteBody (s3s decodes the body, then finds it shorter than Content-Length) and applies neither
#[tokio::test]
async fn xml_body_trailer_is_501() {
    let t = case("xml_body_trailer_is_501").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    put(&t, &bucket, "d", b"data").await;
    let tagging = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";
    // Signed requests whose aws-chunked body carries the XML and a trailing CRC32.
    let chunked = |method: Method, path: String, xml: &str| {
        t.raw()
            .request(method, &path)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", &xml.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .payload_hash("STREAMING-UNSIGNED-PAYLOAD-TRAILER")
            .body(format!(
                "{:x}\r\n{xml}\r\n0\r\nx-amz-checksum-crc32:{}\r\n\r\n",
                xml.len(),
                crc32_of(xml)
            ))
            .send()
    };
    let chunked_tagging = chunked(Method::PUT, format!("/{bucket}/k?tagging"), tagging).await;
    let chunked_tags = t
        .client
        .get_object_tagging()
        .bucket(&bucket)
        .key("k")
        .send()
        .await;
    let chunked_delete = chunked(
        Method::POST,
        format!("/{bucket}?delete"),
        "<Delete><Object><Key>d</Key></Object></Delete>",
    )
    .await;
    let d_after = t.client.head_object().bucket(&bucket).key("d").send().await;
    if t.is_aws {
        t.destroy_bucket(&bucket).await;
        eprintln!(
            "AWS-PROBE: PutObjectTagging with an aws-chunked body and a trailing x-amz-checksum-crc32 (STREAMING-UNSIGNED-PAYLOAD-TRAILER, signed): {}; GetObjectTagging after: {:?}",
            chunked_tagging.probe(),
            chunked_tags.map(|out| out
                .tag_set()
                .iter()
                .map(|tag| format!("{}={}", tag.key(), tag.value()))
                .collect::<Vec<_>>())
        );
        eprintln!(
            "AWS-PROBE: DeleteObjects with an aws-chunked body and a trailing x-amz-checksum-crc32, no Content-MD5 (STREAMING-UNSIGNED-PAYLOAD-TRAILER, signed): {} body {:?}; HEAD d after: {}",
            chunked_delete.probe(),
            String::from_utf8_lossy(&chunked_delete.body),
            if d_after.is_ok() { "present" } else { "absent" }
        );
        return;
    }
    let versioning = versioning_xml("<Status>Enabled</Status>");
    let delete = "<Delete><Object><Key>k</Key></Object></Delete>";
    let policy = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{}:root"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket}/*"}}]}}"#,
        t.account_id
    );
    let public_access_block = "<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>";
    let cors = "<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
    let website = "<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>";
    let encryption = "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>";
    let mut results = Vec::new();
    for (what, method, path, body) in [
        (
            "PutBucketVersioning",
            Method::PUT,
            format!("/{bucket}?versioning"),
            versioning.as_str(),
        ),
        (
            "PutBucketTagging",
            Method::PUT,
            format!("/{bucket}?tagging"),
            tagging,
        ),
        (
            "PutObjectTagging",
            Method::PUT,
            format!("/{bucket}/k?tagging"),
            tagging,
        ),
        (
            "DeleteObjects",
            Method::POST,
            format!("/{bucket}?delete"),
            delete,
        ),
        (
            "PutBucketPolicy",
            Method::PUT,
            format!("/{bucket}?policy"),
            policy.as_str(),
        ),
        (
            "PutPublicAccessBlock",
            Method::PUT,
            format!("/{bucket}?publicAccessBlock"),
            public_access_block,
        ),
        (
            "PutBucketCors",
            Method::PUT,
            format!("/{bucket}?cors"),
            cors,
        ),
        (
            "PutBucketWebsite",
            Method::PUT,
            format!("/{bucket}?website"),
            website,
        ),
        (
            "PutBucketEncryption",
            Method::PUT,
            format!("/{bucket}?encryption"),
            encryption,
        ),
    ] {
        let resp = t
            .raw()
            .request(method, &path)
            .header("content-md5", &content_md5(body))
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .body(body.to_owned())
            .send()
            .await;
        results.push((what, resp));
    }
    let state = get_versioning(&t, &bucket).await;
    let tags = t.client.get_bucket_tagging().bucket(&bucket).send().await;
    let object_tags = t
        .client
        .get_object_tagging()
        .bucket(&bucket)
        .key("k")
        .send()
        .await;
    let head = t.client.head_object().bucket(&bucket).key("k").send().await;
    let stored_policy = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?policy"))
        .send()
        .await;
    let stored_block = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?publicAccessBlock"))
        .send()
        .await;
    let stored_cors = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?cors"))
        .send()
        .await;
    let stored_website = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?website"))
        .send()
        .await;
    let stored_encryption = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?encryption"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    for (what, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", what);
    }
    // s3s decodes the aws-chunked body before Mucket sees x-amz-trailer, then finds the decoded
    // length short of Content-Length.
    for (what, resp) in [
        ("aws-chunked PutObjectTagging", &chunked_tagging),
        ("aws-chunked DeleteObjects", &chunked_delete),
    ] {
        assert_error(resp, StatusCode::BAD_REQUEST, "IncompleteBody", what);
    }
    assert!(
        chunked_tags.expect("object tagging").tag_set().is_empty(),
        "object tagged by the aws-chunked PutObjectTagging"
    );
    assert!(d_after.is_ok(), "d deleted: {d_after:?}");
    assert_eq!(
        stored_encryption.status,
        StatusCode::OK,
        "GetBucketEncryption"
    );
    assert!(
        std::str::from_utf8(&stored_encryption.body)
            .unwrap()
            .contains("<BucketKeyEnabled>false</BucketKeyEnabled>"),
        "encryption changed: {:?}",
        stored_encryption.body
    );
    assert_eq!(state.status(), None);
    assert!(tags.is_err(), "{tags:?}");
    assert!(
        object_tags.expect("object tagging").tag_set().is_empty(),
        "object tagged"
    );
    assert!(head.is_ok(), "object deleted: {head:?}");
    assert_error(
        &stored_policy,
        StatusCode::NOT_FOUND,
        "NoSuchBucketPolicy",
        "GetBucketPolicy",
    );
    assert_eq!(stored_block.status, StatusCode::OK, "GetPublicAccessBlock");
    assert!(
        std::str::from_utf8(&stored_block.body)
            .unwrap()
            .contains("<BlockPublicPolicy>true</BlockPublicPolicy>"),
        "public access block changed: {:?}",
        stored_block.body
    );
    assert_error(
        &stored_cors,
        StatusCode::NOT_FOUND,
        "NoSuchCORSConfiguration",
        "GetBucketCors",
    );
    assert_error(
        &stored_website,
        StatusCode::NOT_FOUND,
        "NoSuchWebsiteConfiguration",
        "GetBucketWebsite",
    );
}

// The page documents the MfaDelete element and the x-amz-mfa header; the 501 is Mucket's
// deviation.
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
    ] {
        results.push((name, put_raw(&t, &bucket, &body, headers).await));
    }
    let state = get_versioning(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", name);
    }
    assert_eq!(state.status(), None);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
#[tokio::test]
async fn simple_delete_in_each_state() {
    let t = case("simple_delete_in_each_state").await;

    let plain = t.fresh_bucket().await;
    put(&t, &plain, "k", b"x").await;
    let plain_delete = delete_raw(&t, &plain, "k", "").await;
    let plain_left = all_versions(&t, &plain).await;
    t.destroy_bucket(&plain).await;

    let enabled = versioned_bucket(&t).await;
    put(&t, &enabled, "k", b"x").await;
    let first = delete_raw(&t, &enabled, "k", "").await;
    let after_first = all_versions(&t, &enabled).await;
    let second = delete_raw(&t, &enabled, "k", "").await;
    let after_second = all_versions(&t, &enabled).await;
    let never = delete_raw(&t, &enabled, "never-written", "").await;
    let after_never = all_versions(&t, &enabled).await;
    t.destroy_bucket(&enabled).await;

    let suspended = versioned_bucket(&t).await;
    put(&t, &suspended, "k", b"v").await;
    set_versioning(&t, &suspended, BucketVersioningStatus::Suspended).await;
    put(&t, &suspended, "k", b"null").await;
    let before_suspended = all_versions(&t, &suspended).await;
    let suspended_first = delete_raw(&t, &suspended, "k", "").await;
    let after_suspended_first = all_versions(&t, &suspended).await;
    let suspended_second = delete_raw(&t, &suspended, "k", "").await;
    let after_suspended_second = all_versions(&t, &suspended).await;
    t.destroy_bucket(&suspended).await;

    assert_eq!(plain_delete.status, StatusCode::NO_CONTENT);
    assert_eq!(plain_delete.header("x-amz-version-id"), None);
    assert_eq!(plain_delete.header("x-amz-delete-marker"), None);
    assert!(plain_left.is_empty(), "{plain_left:?}");

    assert_eq!(first.status, StatusCode::NO_CONTENT);
    assert_eq!(first.header("x-amz-delete-marker"), Some("true"));
    let first_marker = latest_marker(&after_first, "k").expect("a latest marker");
    assert_eq!(
        first.header("x-amz-version-id"),
        Some(first_marker.as_str())
    );
    assert_eq!(after_first.len(), 2, "{after_first:?}");
    assert!(
        after_first
            .iter()
            .any(|l| !l.is_delete_marker && !l.is_latest),
        "{after_first:?}"
    );
    assert_eq!(second.status, StatusCode::NO_CONTENT);
    assert_eq!(second.header("x-amz-delete-marker"), Some("true"));
    let second_marker = latest_marker(&after_second, "k").expect("a latest marker");
    assert_eq!(
        second.header("x-amz-version-id"),
        Some(second_marker.as_str())
    );
    assert_ne!(second_marker, first_marker);
    assert_eq!(after_second.len(), 3, "{after_second:?}");
    assert_eq!(never.status, StatusCode::NO_CONTENT);
    assert_eq!(never.header("x-amz-delete-marker"), Some("true"));
    let never_entries: Vec<&Listed> = after_never
        .iter()
        .filter(|l| l.key == "never-written")
        .collect();
    assert_eq!(never_entries.len(), 1, "{after_never:?}");
    assert!(never_entries[0].is_delete_marker && never_entries[0].is_latest);
    assert_eq!(
        never.header("x-amz-version-id"),
        Some(never_entries[0].version_id.as_str())
    );

    let v = before_suspended
        .iter()
        .find(|l| l.version_id != "null")
        .expect("the id-version")
        .clone();
    assert_eq!(before_suspended.len(), 2, "{before_suspended:?}");
    for resp in [&suspended_first, &suspended_second] {
        assert_eq!(resp.status, StatusCode::NO_CONTENT);
        assert_eq!(resp.header("x-amz-delete-marker"), Some("true"));
        assert_eq!(resp.header("x-amz-version-id"), Some("null"));
    }
    let null_marker = Listed {
        key: "k".to_owned(),
        version_id: "null".to_owned(),
        is_latest: true,
        is_delete_marker: true,
        etag: None,
    };
    let want = vec![
        Listed {
            is_latest: false,
            ..v
        },
        null_marker,
    ];
    assert_eq!(after_suspended_first, want);
    assert_eq!(after_suspended_second, want);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
#[tokio::test]
async fn delete_marker_by_version_id_restores_object() {
    let t = case("delete_marker_by_version_id_restores_object").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"v1").await;
    let marker = delete_raw(&t, &bucket, "k", "").await;
    let marker_id = marker
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let removed = delete_raw(&t, &bucket, "k", &format!("?versionId={marker_id}")).await;
    let left = all_versions(&t, &bucket).await;
    let keys = listed_keys(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(marker.header("x-amz-delete-marker"), Some("true"));
    assert!(!marker_id.is_empty());
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    assert_eq!(removed.header("x-amz-delete-marker"), Some("true"));
    assert_eq!(removed.header("x-amz-version-id"), Some(marker_id.as_str()));
    assert_eq!(left.len(), 1, "{left:?}");
    assert!(left[0].is_latest && !left[0].is_delete_marker, "{left:?}");
    let v1_etag = format!("\"{:x}\"", Md5::digest(b"v1"));
    assert_eq!(left[0].etag.as_deref(), Some(v1_etag.as_str()));
    assert_eq!(keys, ["k"]);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
#[tokio::test]
async fn delete_latest_version_promotes_previous() {
    let t = case("delete_latest_version_promotes_previous").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"1").await;
    put(&t, &bucket, "k", b"22").await;
    let listed = all_versions(&t, &bucket).await;
    let (v2, v1) = (listed[0].version_id.clone(), listed[1].version_id.clone());
    let remove_v2 = delete_raw(&t, &bucket, "k", &format!("?versionId={v2}")).await;
    let after_v2 = all_versions(&t, &bucket).await;
    let remove_v1 = delete_raw(&t, &bucket, "k", &format!("?versionId={v1}")).await;
    let after_v1 = all_versions(&t, &bucket).await;
    let keys = listed_keys(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(listed.len(), 2, "{listed:?}");
    assert!(listed[0].is_latest && !listed[1].is_latest, "{listed:?}");
    assert_eq!(remove_v2.status, StatusCode::NO_CONTENT);
    assert_eq!(remove_v2.header("x-amz-version-id"), Some(v2.as_str()));
    assert_eq!(remove_v2.header("x-amz-delete-marker"), None);
    assert_eq!(
        after_v2,
        [Listed {
            is_latest: true,
            ..listed[1].clone()
        }]
    );
    assert_eq!(remove_v1.status, StatusCode::NO_CONTENT);
    assert_eq!(remove_v1.header("x-amz-version-id"), Some(v1.as_str()));
    assert!(after_v1.is_empty(), "{after_v1:?}");
    assert!(keys.is_empty(), "{keys:?}");
}

// unverified: a malformed or empty versionId is 400 InvalidArgument; a well-formed versionId that names no version of the key (here another key's) is 204 with x-amz-version-id echoed and deletes nothing
#[tokio::test]
async fn delete_version_id_errors() {
    let t = case("delete_version_id_errors").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"x").await;
    put(&t, &bucket, "other", b"x").await;
    let before = all_versions(&t, &bucket).await;
    let other_id = before
        .iter()
        .find(|l| l.key == "other")
        .expect("other is listed")
        .version_id
        .clone();
    let malformed = delete_raw(&t, &bucket, "k", "?versionId=abc").await;
    let empty = delete_raw(&t, &bucket, "k", "?versionId=").await;
    let foreign = delete_raw(&t, &bucket, "k", &format!("?versionId={other_id}")).await;
    let after = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_error(
        &malformed,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "versionId=abc",
    );
    assert_error(
        &empty,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "versionId=",
    );
    assert_eq!(foreign.status, StatusCode::NO_CONTENT);
    assert_eq!(foreign.header("x-amz-version-id"), Some(other_id.as_str()));
    assert_eq!(foreign.header("x-amz-delete-marker"), None);
    assert_eq!(after, before);
}

// unverified: versionId=null deletes the null version of a never-versioned bucket and echoes x-amz-version-id: null
#[tokio::test]
async fn delete_null_version_in_unversioned_bucket() {
    let t = case("delete_null_version_in_unversioned_bucket").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"x").await;
    let resp = delete_raw(&t, &bucket, "k", "?versionId=null").await;
    let left = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    assert_eq!(resp.header("x-amz-version-id"), Some("null"));
    assert_eq!(resp.header("x-amz-delete-marker"), None);
    assert!(left.is_empty(), "{left:?}");
}

async fn put_object_raw(t: &Target, bucket: &str, key: &str, body: &str) -> RawResponse {
    t.raw()
        .request(Method::PUT, &format!("/{bucket}/{key}"))
        .body(body.to_owned())
        .send()
        .await
}

async fn read_raw(
    t: &Target,
    method: Method,
    bucket: &str,
    key: &str,
    query: &str,
    headers: &[(&str, &str)],
) -> RawResponse {
    let mut req = t.raw().request(method, &format!("/{bucket}/{key}{query}"));
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.send().await
}

async fn body_of(t: &Target, bucket: &str, key: &str, version_id: Option<&str>) -> Vec<u8> {
    t.client
        .get_object()
        .bucket(bucket)
        .key(key)
        .set_version_id(version_id.map(str::to_owned))
        .send()
        .await
        .unwrap_or_else(|e| panic!("getting {bucket}/{key} version {version_id:?}: {e:?}"))
        .body
        .collect()
        .await
        .expect("reading body")
        .to_vec()
}

fn etag_of(body: &[u8]) -> String {
    format!("\"{:x}\"", Md5::digest(body))
}

fn sorted(listed: &[Listed]) -> Vec<Listed> {
    let mut listed = listed.to_vec();
    listed.sort_by(|a, b| (&a.key, &a.version_id).cmp(&(&b.key, &b.version_id)));
    listed
}

fn sorted_ids(listed: &[Listed]) -> Vec<&str> {
    let mut ids: Vec<&str> = listed.iter().map(|l| l.version_id.as_str()).collect();
    ids.sort_unstable();
    ids
}

fn version(key: &str, version_id: &str, is_latest: bool, body: &[u8]) -> Listed {
    Listed {
        key: key.to_owned(),
        version_id: version_id.to_owned(),
        is_latest,
        is_delete_marker: false,
        etag: Some(etag_of(body)),
    }
}

// source: observed on AWS 2026-11-30 run 2 (200 without x-amz-version-id: GET ?versionId=null in a never-versioned bucket)
// source: observed on AWS 2026-11-30 run 3 (200 without x-amz-version-id: HEAD ?versionId=null in a never-versioned bucket)
// source: observed on AWS 2026-12-01 run 4 (200 without x-amz-version-id: PutObject into a never-versioned bucket set to Suspended; CopyObject there answers null, copy_into_versioned_bucket)
// source: observed on AWS 2026-12-02 run 5 (GET ?versionId=null in a never-versioned bucket set to Suspended answers x-amz-version-id: null; PutObject into an Enabled -> Suspended bucket omits x-amz-version-id)
#[tokio::test]
async fn put_returns_version_ids_per_state() {
    let t = case("put_returns_version_ids_per_state").await;

    let plain = t.fresh_bucket().await;
    let plain_put = put_object_raw(&t, &plain, "k", "x").await;
    let plain_get = read_raw(&t, Method::GET, &plain, "k", "", &[]).await;
    let plain_head = read_raw(&t, Method::HEAD, &plain, "k", "", &[]).await;
    let plain_get_null = read_raw(&t, Method::GET, &plain, "k", "?versionId=null", &[]).await;
    let plain_head_null = read_raw(&t, Method::HEAD, &plain, "k", "?versionId=null", &[]).await;
    let x_etag = etag_of(b"x");
    let not_modified = [("if-none-match", x_etag.as_str())];
    let plain_get_304 = read_raw(&t, Method::GET, &plain, "k", "", &not_modified).await;
    let plain_head_304 = read_raw(&t, Method::HEAD, &plain, "k", "", &not_modified).await;
    t.destroy_bucket(&plain).await;

    let enabled = versioned_bucket(&t).await;
    let put1 = put_object_raw(&t, &enabled, "k", "one").await;
    let put2 = put_object_raw(&t, &enabled, "k", "second").await;
    let v1 = put1
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let v2 = put2
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let latest = read_raw(&t, Method::GET, &enabled, "k", "", &[]).await;
    let by_v1 = format!("?versionId={v1}");
    let get_v1 = read_raw(&t, Method::GET, &enabled, "k", &by_v1, &[]).await;
    let head_v1 = read_raw(&t, Method::HEAD, &enabled, "k", &by_v1, &[]).await;
    let listed = all_versions(&t, &enabled).await;
    t.destroy_bucket(&enabled).await;

    let suspended = t.fresh_bucket().await;
    set_versioning(&t, &suspended, BucketVersioningStatus::Suspended).await;
    let suspended_put = put_object_raw(&t, &suspended, "k", "s").await;
    let null_get = read_raw(&t, Method::GET, &suspended, "k", "?versionId=null", &[]).await;
    t.destroy_bucket(&suspended).await;

    let resuspended = versioned_bucket(&t).await;
    set_versioning(&t, &resuspended, BucketVersioningStatus::Suspended).await;
    let resuspended_put = put_object_raw(&t, &resuspended, "k", "s").await;
    t.destroy_bucket(&resuspended).await;

    assert_eq!(plain_put.status, StatusCode::OK);
    assert_eq!(plain_put.header("x-amz-version-id"), None);
    assert_eq!(plain_get.status, StatusCode::OK);
    assert_eq!(plain_get.header("x-amz-version-id"), None);
    assert_eq!(plain_head.status, StatusCode::OK);
    assert_eq!(plain_head.header("x-amz-version-id"), None);
    assert_eq!(plain_get_null.status, StatusCode::OK, "GET ?versionId=null");
    assert_eq!(plain_get_null.header("x-amz-version-id"), None, "GET");
    assert_eq!(
        plain_head_null.status,
        StatusCode::OK,
        "HEAD ?versionId=null"
    );
    assert_eq!(plain_head_null.header("x-amz-version-id"), None, "HEAD");
    for (name, resp) in [("GET", &plain_get_304), ("HEAD", &plain_head_304)] {
        assert_eq!(
            resp.status,
            StatusCode::NOT_MODIFIED,
            "{name} If-None-Match"
        );
        assert_eq!(resp.header("x-amz-version-id"), None, "{name} 304");
    }

    assert_eq!(put1.status, StatusCode::OK);
    assert_eq!(put2.status, StatusCode::OK);
    assert!(!v1.is_empty() && !v2.is_empty());
    assert_ne!(v1, v2);
    assert_ne!(v1, "null");
    assert_ne!(v2, "null");
    assert_eq!(latest.status, StatusCode::OK);
    assert_eq!(&latest.body[..], b"second");
    assert_eq!(latest.header("x-amz-version-id"), Some(v2.as_str()));
    assert_eq!(get_v1.status, StatusCode::OK);
    assert_eq!(&get_v1.body[..], b"one");
    assert_eq!(get_v1.header("etag"), Some(etag_of(b"one").as_str()));
    assert_eq!(get_v1.header("x-amz-version-id"), Some(v1.as_str()));
    assert_eq!(head_v1.status, StatusCode::OK);
    assert_eq!(head_v1.header("content-length"), Some("3"));
    assert_eq!(head_v1.header("x-amz-version-id"), Some(v1.as_str()));
    let mut want = [v1.as_str(), v2.as_str()];
    want.sort_unstable();
    assert_eq!(sorted_ids(&listed), want);

    assert_eq!(suspended_put.status, StatusCode::OK);
    assert_eq!(suspended_put.header("x-amz-version-id"), None);
    assert_eq!(null_get.status, StatusCode::OK);
    assert_eq!(&null_get.body[..], b"s");
    assert_eq!(null_get.header("x-amz-version-id"), Some("null"));
    assert_eq!(resuspended_put.status, StatusCode::OK);
    assert_eq!(
        resuspended_put.header("x-amz-version-id"),
        None,
        "PutObject after Enabled -> Suspended"
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html
#[tokio::test]
async fn preexisting_object_becomes_null_version() {
    let t = case("preexisting_object_becomes_null_version").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"old").await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Enabled).await;
    let latest = read_raw(&t, Method::GET, &bucket, "k", "", &[]).await;
    let null = body_of(&t, &bucket, "k", Some("null")).await;
    let v = put_version(&t, &bucket, "k", b"new").await;
    let latest_after = body_of(&t, &bucket, "k", None).await;
    let null_after = body_of(&t, &bucket, "k", Some("null")).await;
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(latest.status, StatusCode::OK);
    assert_eq!(&latest.body[..], b"old");
    assert_eq!(latest.header("x-amz-version-id"), Some("null"));
    assert_eq!(null, b"old");
    assert_eq!(latest_after, b"new");
    assert_eq!(null_after, b"old");
    assert_eq!(
        sorted(&listed),
        sorted(&[
            version("k", &v, true, b"new"),
            version("k", "null", false, b"old")
        ])
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/AddingObjectstoVersionSuspendedBuckets.html
#[tokio::test]
async fn suspended_put_replaces_only_null_version() {
    let t = case("suspended_put_replaces_only_null_version").await;
    let bucket = versioned_bucket(&t).await;
    let va = put_version(&t, &bucket, "k", b"A").await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Suspended).await;
    put(&t, &bucket, "k", b"B").await;
    put(&t, &bucket, "k", b"C").await;
    let suspended = all_versions(&t, &bucket).await;
    let latest = body_of(&t, &bucket, "k", None).await;
    let null = body_of(&t, &bucket, "k", Some("null")).await;
    let a = body_of(&t, &bucket, "k", Some(&va)).await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Enabled).await;
    let vd = put_version(&t, &bucket, "k", b"D").await;
    let enabled = all_versions(&t, &bucket).await;
    let null_after = body_of(&t, &bucket, "k", Some("null")).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        sorted(&suspended),
        sorted(&[
            version("k", "null", true, b"C"),
            version("k", &va, false, b"A")
        ])
    );
    assert_eq!(latest, b"C");
    assert_eq!(null, b"C");
    assert_eq!(a, b"A");
    assert_eq!(
        sorted(&enabled),
        sorted(&[
            version("k", &vd, true, b"D"),
            version("k", "null", false, b"C"),
            version("k", &va, false, b"A")
        ])
    );
    assert_eq!(null_after, b"C");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeleteMarker.html
#[tokio::test]
async fn get_and_head_latest_delete_marker() {
    let t = case("get_and_head_latest_delete_marker").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"x").await;
    let deleted = delete_raw(&t, &bucket, "k", "").await;
    let marker = deleted
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let get = read_raw(&t, Method::GET, &bucket, "k", "", &[]).await;
    let head = read_raw(&t, Method::HEAD, &bucket, "k", "", &[]).await;
    t.destroy_bucket(&bucket).await;

    assert!(!marker.is_empty());
    assert_error(&get, StatusCode::NOT_FOUND, "NoSuchKey", "GET");
    assert_eq!(get.header("x-amz-delete-marker"), Some("true"));
    assert_eq!(get.header("x-amz-version-id"), Some(marker.as_str()));
    assert_eq!(head.status, StatusCode::NOT_FOUND);
    assert_eq!(head.header("x-amz-delete-marker"), Some("true"));
    assert_eq!(head.header("x-amz-version-id"), Some(marker.as_str()));
    assert!(head.body.is_empty());
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeleteMarker.html
#[tokio::test]
async fn get_and_head_delete_marker_by_version_id() {
    let t = case("get_and_head_delete_marker_by_version_id").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"x").await;
    let deleted = delete_raw(&t, &bucket, "k", "").await;
    let marker = deleted
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let query = format!("?versionId={marker}");
    let get = read_raw(&t, Method::GET, &bucket, "k", &query, &[]).await;
    let head = read_raw(&t, Method::HEAD, &bucket, "k", &query, &[]).await;
    t.destroy_bucket(&bucket).await;

    assert!(!marker.is_empty());
    assert_error(
        &get,
        StatusCode::METHOD_NOT_ALLOWED,
        "MethodNotAllowed",
        "GET",
    );
    assert_eq!(head.status, StatusCode::METHOD_NOT_ALLOWED);
    assert!(head.body.is_empty());
    let now = SystemTime::now();
    for (name, resp) in [("GET", &get), ("HEAD", &head)] {
        assert_eq!(resp.header("x-amz-delete-marker"), Some("true"), "{name}");
        assert_eq!(
            resp.header("x-amz-version-id"),
            Some(marker.as_str()),
            "{name}"
        );
        assert_eq!(resp.header("allow"), Some("DELETE"), "{name}");
        let last_modified = resp.header("last-modified").expect("Last-Modified");
        let parsed = DateTime::from_str(last_modified, DateTimeFormat::HttpDate)
            .unwrap_or_else(|e| panic!("{name} Last-Modified {last_modified:?}: {e}"));
        let parsed = SystemTime::try_from(parsed).expect("Last-Modified after the epoch");
        let age = now.duration_since(parsed).unwrap_or_else(|e| e.duration());
        assert!(age < Duration::from_secs(300), "{name} {last_modified}");
    }
}

// unverified: an empty versionId is 400; a missing key addressed with versionId=null is 404 NoSuchVersion
#[tokio::test]
async fn version_id_errors() {
    let t = case("version_id_errors").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"x").await;
    let other_id = put_version(&t, &bucket, "other", b"y").await;
    let foreign = format!("?versionId={other_id}");
    let mut results = Vec::new();
    for method in [Method::GET, Method::HEAD] {
        for (what, key, query) in [
            ("malformed", "k", "?versionId=abc"),
            ("empty", "k", "?versionId="),
            ("other key's version", "k", foreign.as_str()),
            ("no null version", "k", "?versionId=null"),
            ("missing key, null", "missing", "?versionId=null"),
            ("missing key", "missing", ""),
        ] {
            let resp = read_raw(&t, method.clone(), &bucket, key, query, &[]).await;
            results.push((format!("{method} {what}"), method.clone(), resp));
        }
    }
    t.destroy_bucket(&bucket).await;

    let expected = [
        (StatusCode::BAD_REQUEST, "InvalidArgument"),
        (StatusCode::BAD_REQUEST, "InvalidArgument"),
        (StatusCode::NOT_FOUND, "NoSuchVersion"),
        (StatusCode::NOT_FOUND, "NoSuchVersion"),
        (StatusCode::NOT_FOUND, "NoSuchVersion"),
        (StatusCode::NOT_FOUND, "NoSuchKey"),
    ];
    for ((name, method, resp), (status, code)) in results.iter().zip(expected.iter().cycle()) {
        if *method == Method::GET {
            assert_error(resp, *status, code, name);
        } else {
            assert_eq!(resp.status, *status, "{name}");
        }
    }
}

// source: observed on AWS 2026-11-30 run 2 (404: ListObjectVersions max-keys=-1 on a missing bucket)
// source: observed on AWS 2026-11-30 run 3 (404: ListObjectVersions with a malformed version-id-marker on a missing bucket; the max-keys=-1 row's code was NoSuchBucket)
// source: observed on AWS 2026-12-01 run 4 (404: DeleteObject versionId=abc on a missing bucket)
// source: observed on AWS 2026-12-02 run 5 (404 NoSuchBucket: a malformed version-id-marker and DeleteObject, GetObject versionId=abc on a missing bucket; 404: HeadObject versionId=abc)
#[tokio::test]
async fn version_arguments_on_a_missing_bucket() {
    let t = case("version_arguments_on_a_missing_bucket").await;
    let missing = random_bucket_name();
    let mut results = Vec::new();
    for (name, method, path) in [
        (
            "ListObjectVersions max-keys=-1",
            Method::GET,
            "?versions&max-keys=-1",
        ),
        (
            "ListObjectVersions malformed version-id-marker",
            Method::GET,
            "?versions&key-marker=k&version-id-marker=abc",
        ),
        (
            "DeleteObject versionId=abc",
            Method::DELETE,
            "/k?versionId=abc",
        ),
        ("GetObject versionId=abc", Method::GET, "/k?versionId=abc"),
        ("HeadObject versionId=abc", Method::HEAD, "/k?versionId=abc"),
    ] {
        let resp = t
            .raw()
            .request(method.clone(), &format!("/{missing}{path}"))
            .send()
            .await;
        results.push((name, method, resp));
    }

    for (name, method, resp) in results {
        if method == Method::HEAD {
            assert_eq!(resp.status, StatusCode::NOT_FOUND, "{name}");
        } else {
            assert_error(&resp, StatusCode::NOT_FOUND, "NoSuchBucket", name);
        }
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html
// source: observed on AWS 2026-11-30 run 2 (412 PreconditionFailed without x-amz-version-id: GET ?versionId=<v1> with a failing If-Match; the 304s carried it)
// source: observed on AWS 2026-11-30 run 3 (412 without x-amz-version-id: HEAD ?versionId=<v1> with a failing If-Match)
#[tokio::test]
async fn metadata_is_per_version() {
    let t = case("metadata_is_per_version").await;
    let bucket = versioned_bucket(&t).await;
    let put1 = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(b"one"))
        .content_type("text/plain")
        .metadata("n", "1")
        .checksum_algorithm(ChecksumAlgorithm::Crc32)
        .send()
        .await
        .expect("putting V1");
    let put2 = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(b"second"))
        .content_type("application/json")
        .metadata("n", "2")
        .send()
        .await
        .expect("putting V2");
    let v1 = put1.version_id().expect("V1 id").to_owned();
    let head = |version_id: Option<String>| {
        t.client
            .head_object()
            .bucket(&bucket)
            .key("k")
            .set_version_id(version_id)
            .checksum_mode(ChecksumMode::Enabled)
            .send()
    };
    let head_v1 = head(Some(v1.clone())).await.expect("HEAD V1");
    let head_latest = head(None).await.expect("HEAD latest");
    let ranged = t
        .client
        .get_object()
        .bucket(&bucket)
        .key("k")
        .version_id(&v1)
        .range("bytes=1-1")
        .send()
        .await
        .expect("ranged GET of V1")
        .body
        .collect()
        .await
        .expect("reading body")
        .to_vec();
    let v1_etag = put1.e_tag().expect("V1 ETag").to_owned();
    let conditional = [("if-none-match", v1_etag.as_str())];
    let by_v1 = format!("?versionId={v1}");
    let not_modified = read_raw(&t, Method::GET, &bucket, "k", &by_v1, &conditional).await;
    let head_not_modified = read_raw(&t, Method::HEAD, &bucket, "k", &by_v1, &conditional).await;
    let modified = read_raw(&t, Method::GET, &bucket, "k", "", &conditional).await;
    let latest_conditional = [("if-none-match", put2.e_tag().expect("V2 ETag"))];
    let latest_not_modified =
        read_raw(&t, Method::GET, &bucket, "k", "", &latest_conditional).await;
    let mismatch = [("if-match", "\"0123\"")];
    let failed = read_raw(&t, Method::GET, &bucket, "k", &by_v1, &mismatch).await;
    let head_failed = read_raw(&t, Method::HEAD, &bucket, "k", &by_v1, &mismatch).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(head_v1.e_tag(), Some(v1_etag.as_str()));
    assert_eq!(head_v1.content_type(), Some("text/plain"));
    assert_eq!(
        head_v1
            .metadata()
            .and_then(|m| m.get("n"))
            .map(String::as_str),
        Some("1")
    );
    assert!(put1.checksum_crc32().is_some());
    assert_eq!(head_v1.checksum_crc32(), put1.checksum_crc32());
    assert_eq!(head_v1.version_id(), Some(v1.as_str()));
    assert_eq!(head_latest.e_tag(), put2.e_tag());
    assert_eq!(head_latest.content_type(), Some("application/json"));
    assert_eq!(
        head_latest
            .metadata()
            .and_then(|m| m.get("n"))
            .map(String::as_str),
        Some("2")
    );
    assert_eq!(head_latest.version_id(), put2.version_id());
    assert_eq!(ranged, b"n");
    for (name, resp) in [("GET", &not_modified), ("HEAD", &head_not_modified)] {
        assert_eq!(resp.status, StatusCode::NOT_MODIFIED, "{name}");
        assert_eq!(resp.header("x-amz-version-id"), Some(v1.as_str()), "{name}");
    }
    assert_eq!(modified.status, StatusCode::OK);
    assert_eq!(&modified.body[..], b"second");
    assert_eq!(latest_not_modified.status, StatusCode::NOT_MODIFIED);
    assert_eq!(
        latest_not_modified.header("x-amz-version-id"),
        put2.version_id()
    );
    assert_error(
        &failed,
        StatusCode::PRECONDITION_FAILED,
        "PreconditionFailed",
        "GET If-Match",
    );
    assert_eq!(failed.header("x-amz-version-id"), None, "GET");
    assert_eq!(head_failed.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(head_failed.header("x-amz-version-id"), None, "HEAD");
}

async fn list_v2_pages(t: &Target, bucket: &str, max_keys: Option<i32>) -> Vec<Vec<(String, i64)>> {
    let mut pages = Vec::new();
    let mut token = None;
    loop {
        let page = t
            .client
            .list_objects_v2()
            .bucket(bucket)
            .set_max_keys(max_keys)
            .set_continuation_token(token.take())
            .send()
            .await
            .unwrap_or_else(|e| panic!("listing {bucket}: {e:?}"));
        let keys: Vec<(String, i64)> = page
            .contents()
            .iter()
            .map(|o| {
                (
                    o.key().unwrap_or_default().to_owned(),
                    o.size().unwrap_or(-1),
                )
            })
            .collect();
        assert_eq!(page.key_count(), i32::try_from(keys.len()).ok(), "{keys:?}");
        pages.push(keys);
        token = page.next_continuation_token().map(str::to_owned);
        if page.is_truncated() != Some(true) {
            return pages;
        }
    }
}

async fn list_v1_pages(t: &Target, bucket: &str, max_keys: Option<i32>) -> Vec<Vec<String>> {
    let mut pages = Vec::new();
    let mut marker = None;
    loop {
        let page = t
            .client
            .list_objects()
            .bucket(bucket)
            .set_max_keys(max_keys)
            .set_marker(marker.take())
            .send()
            .await
            .unwrap_or_else(|e| panic!("listing {bucket}: {e:?}"));
        let keys: Vec<String> = page
            .contents()
            .iter()
            .filter_map(|o| o.key().map(str::to_owned))
            .collect();
        marker = keys.last().cloned();
        pages.push(keys);
        if page.is_truncated() != Some(true) {
            return pages;
        }
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeleteMarker.html
#[tokio::test]
async fn list_objects_hide_delete_marked_keys() {
    let t = case("list_objects_hide_delete_marked_keys").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "a", b"first").await;
    put(&t, &bucket, "a", b"latest!!").await;
    put(&t, &bucket, "b", b"b").await;
    let deleted = delete_raw(&t, &bucket, "b", "").await;
    let marker = deleted
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    put(&t, &bucket, "c", b"c").await;
    let v2 = list_v2_pages(&t, &bucket, None).await;
    let v1 = list_v1_pages(&t, &bucket, None).await;
    let v2_paged = list_v2_pages(&t, &bucket, Some(1)).await;
    let v1_paged = list_v1_pages(&t, &bucket, Some(1)).await;
    delete_raw(&t, &bucket, "b", &format!("?versionId={marker}")).await;
    let restored = listed_keys(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        v2,
        [vec![("a".to_owned(), 8), ("c".to_owned(), 1)]],
        "ListObjectsV2"
    );
    assert_eq!(v1, [vec!["a".to_owned(), "c".to_owned()]], "ListObjects");
    let v2_paged_keys: Vec<Vec<&str>> = v2_paged
        .iter()
        .map(|page| page.iter().map(|(k, _)| k.as_str()).collect())
        .collect();
    assert_eq!(v2_paged_keys, [vec!["a"], vec!["c"]]);
    assert_eq!(v1_paged, [vec!["a"], vec!["c"]]);
    assert_eq!(restored, ["a", "b", "c"]);
}
