use aws_sdk_s3::operation::get_bucket_versioning::GetBucketVersioningOutput;
use aws_sdk_s3::types::BucketVersioningStatus;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    Listed, RawResponse, Target, all_versions, case, put, random_bucket_name, set_versioning,
    versioned_bucket,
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

// unverified: IllegalVersioningConfigurationException for a missing Status, MalformedXML for an unknown, empty or lowercase one, MissingRequestBodyError for an empty body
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
        "MalformedXML",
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

// unverified: whether S3 reads a trailing checksum on PutBucketVersioning and PutBucketTagging; Mucket answers 501
#[tokio::test]
async fn xml_body_trailer_is_501() {
    let t = case("xml_body_trailer_is_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let versioning = versioning_xml("<Status>Enabled</Status>");
    let tagging = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";
    let mut results = Vec::new();
    for (query, body) in [("versioning", versioning.as_str()), ("tagging", tagging)] {
        let resp = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}?{query}"))
            .header("content-md5", &content_md5(body))
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .body(body.to_owned())
            .send()
            .await;
        results.push((query, resp));
    }
    let state = get_versioning(&t, &bucket).await;
    let tags = t.client.get_bucket_tagging().bucket(&bucket).send().await;
    t.destroy_bucket(&bucket).await;

    for (query, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", query);
    }
    assert_eq!(state.status(), None);
    assert!(tags.is_err(), "{tags:?}");
}

// The page documents the MfaDelete element and the x-amz-mfa and x-amz-expected-bucket-owner
// headers; the 501 is Mucket's deviation.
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
    assert!(left.is_empty(), "{left:?}");
}
