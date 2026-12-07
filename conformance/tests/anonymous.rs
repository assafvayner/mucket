use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    RawRequest, RawResponse, Target, case, get_body, put, put_version, versioned_bucket,
};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

fn policy(statements: &[String]) -> String {
    format!(
        r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
        statements.join(",")
    )
}

fn statement(effect: &str, action: &str, resource: &str, condition: &str) -> String {
    let condition = if condition.is_empty() {
        String::new()
    } else {
        format!(r#","Condition":{condition}"#)
    };
    format!(
        r#"{{"Effect":"{effect}","Principal":"*","Action":{action},"Resource":"{resource}"{condition}}}"#
    )
}

async fn put_policy(t: &Target, bucket: &str, document: &str) {
    let resp = t.put_public_policy(bucket, document).await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT, "{:?}", resp.body);
}

async fn unsigned(t: &Target, method: Method, path: &str) -> RawResponse {
    t.raw().request(method, path).unsigned().send().await
}

async fn unsigned_put(t: &Target, path: &str, body: &'static [u8]) -> RawResponse {
    t.raw()
        .request(Method::PUT, path)
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
        .body(body)
        .unsigned()
        .send()
        .await
}

/// An anonymous GET of `path`, repeated through `Target::eventually` until it answers `status`.
async fn anonymous_get_until(t: &Target, path: &str, status: StatusCode) -> RawResponse {
    t.eventually(
        &format!("anonymous GET {path} answering {status}"),
        || async move {
            let resp = unsigned(t, Method::GET, path).await;
            if resp.status == status {
                Ok(resp)
            } else {
                Err((resp.status, resp.body))
            }
        },
    )
    .await
}

fn assert_denied(resp: &RawResponse, name: &str) {
    assert_eq!(
        resp.status,
        StatusCode::FORBIDDEN,
        "{name}: {:?}",
        resp.body
    );
    if !resp.body.is_empty() {
        assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"), "{name}");
    }
}

fn assert_status(resp: &RawResponse, status: StatusCode, name: &str) {
    assert_eq!(resp.status, status, "{name}: {:?}", resp.body);
}

#[tokio::test]
async fn anonymous_is_denied_without_policy() {
    let t = case("anonymous_is_denied_without_policy").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"secret").await;
    let object = format!("/{bucket}/k");
    let mut results = vec![
        ("GET", unsigned(&t, Method::GET, &object).await),
        ("HEAD", unsigned(&t, Method::HEAD, &object).await),
        ("PUT", unsigned_put(&t, &object, b"overwrite").await),
        ("DELETE", unsigned(&t, Method::DELETE, &object).await),
    ];
    results.push((
        "list",
        unsigned(&t, Method::GET, &format!("/{bucket}?list-type=2")).await,
    ));
    results.push((
        "HEAD bucket",
        unsigned(&t, Method::HEAD, &format!("/{bucket}")).await,
    ));
    let body = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in &results {
        assert_denied(resp, name);
    }
    assert_eq!(body, b"secret");
}

// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html
#[tokio::test]
async fn anonymous_read_through_public_policy() {
    let t = case("anonymous_read_through_public_policy").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#""s3:GetObject""#,
            &format!("arn:aws:s3:::{bucket}/pub/*"),
            "",
        )]),
    )
    .await;
    put(&t, &bucket, "pub/a", b"public").await;
    put(&t, &bucket, "priv/a", b"private").await;
    let get = unsigned(&t, Method::GET, &format!("/{bucket}/pub/a")).await;
    let head = unsigned(&t, Method::HEAD, &format!("/{bucket}/pub/a")).await;
    let private = unsigned(&t, Method::GET, &format!("/{bucket}/priv/a")).await;
    let write = unsigned_put(&t, &format!("/{bucket}/pub/b"), b"x").await;
    let list = unsigned(&t, Method::GET, &format!("/{bucket}?list-type=2")).await;
    t.destroy_bucket(&bucket).await;

    assert_status(&get, StatusCode::OK, "GET pub/a");
    assert_eq!(&get.body[..], b"public");
    assert_status(&head, StatusCode::OK, "HEAD pub/a");
    assert_denied(&private, "GET priv/a");
    assert_denied(&write, "PUT pub/b");
    assert_denied(&list, "list");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
#[tokio::test]
async fn missing_key_is_403_without_list_bucket() {
    let t = case("missing_key_is_403_without_list_bucket").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    let get = statement(
        "Allow",
        r#""s3:GetObject""#,
        &format!("arn:aws:s3:::{bucket}/*"),
        "",
    );
    put_policy(&t, &bucket, &policy(std::slice::from_ref(&get))).await;
    let nope = format!("/{bucket}/nope");
    let hidden_get = unsigned(&t, Method::GET, &nope).await;
    let hidden_head = unsigned(&t, Method::HEAD, &nope).await;
    let root_hidden = t.raw().request(Method::GET, &nope).send().await;
    let list = statement(
        "Allow",
        r#""s3:ListBucket""#,
        &format!("arn:aws:s3:::{bucket}"),
        "",
    );
    put_policy(&t, &bucket, &policy(&[get, list])).await;
    let shown_get = unsigned(&t, Method::GET, &nope).await;
    let shown_head = unsigned(&t, Method::HEAD, &nope).await;
    let root_shown = t.raw().request(Method::GET, &nope).send().await;
    t.destroy_bucket(&bucket).await;

    assert_denied(&hidden_get, "GET without ListBucket");
    assert_eq!(hidden_get.error_code().as_deref(), Some("AccessDenied"));
    assert_denied(&hidden_head, "HEAD without ListBucket");
    for (name, resp) in [
        ("GET with ListBucket", &shown_get),
        ("root before", &root_hidden),
        ("root after", &root_shown),
    ] {
        assert_status(resp, StatusCode::NOT_FOUND, name);
        assert_eq!(resp.error_code().as_deref(), Some("NoSuchKey"), "{name}");
    }
    assert_status(&shown_head, StatusCode::NOT_FOUND, "HEAD with ListBucket");
}

#[tokio::test]
async fn anonymous_write_through_policy() {
    let t = case("anonymous_write_through_policy").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#"["s3:PutObject","s3:DeleteObject"]"#,
            &format!("arn:aws:s3:::{bucket}/drop/*"),
            "",
        )]),
    )
    .await;
    let write = unsigned_put(&t, &format!("/{bucket}/drop/x"), b"dropped").await;
    let body = get_body(&t, &bucket, "drop/x").await;
    let delete = unsigned(&t, Method::DELETE, &format!("/{bucket}/drop/x")).await;
    let other = unsigned_put(&t, &format!("/{bucket}/other"), b"x").await;
    t.destroy_bucket(&bucket).await;

    assert_status(&write, StatusCode::OK, "PUT drop/x");
    assert_eq!(body, b"dropped");
    assert_status(&delete, StatusCode::NO_CONTENT, "DELETE drop/x");
    assert_denied(&other, "PUT other");
}

// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html
#[tokio::test]
async fn bucket_policy_deny_applies_to_owner() {
    let t = case("bucket_policy_deny_applies_to_owner").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "locked/a", b"locked").await;
    put(&t, &bucket, "open/a", b"open").await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Deny",
            r#""s3:GetObject""#,
            &format!("arn:aws:s3:::{bucket}/locked/*"),
            "",
        )]),
    )
    .await;
    let locked = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/locked/a"))
        .send()
        .await;
    let open = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/open/a"))
        .send()
        .await;
    let delete_policy = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}?policy"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_denied(&locked, "GET locked/a");
    assert_eq!(locked.error_code().as_deref(), Some("AccessDenied"));
    assert_status(&open, StatusCode::OK, "GET open/a");
    assert_eq!(&open.body[..], b"open");
    assert_status(&delete_policy, StatusCode::NO_CONTENT, "DeleteBucketPolicy");
}

fn is_public(resp: &RawResponse) -> Option<String> {
    let text = std::str::from_utf8(&resp.body).ok()?;
    let doc = roxmltree::Document::parse(text).ok()?;
    doc.root_element()
        .children()
        .find(|n| n.tag_name().name() == "IsPublic")
        .and_then(|n| n.text())
        .map(str::to_owned)
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-control-block-public-access.html
#[tokio::test]
async fn restrict_public_buckets_blocks_anonymous() {
    let t = case("restrict_public_buckets_blocks_anonymous").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put(&t, &bucket, "k", b"data").await;
    let object = format!("/{bucket}/k");
    let resource = format!("arn:aws:s3:::{bucket}/*");
    put_policy(
        &t,
        &bucket,
        &policy(&[statement("Allow", r#""s3:GetObject""#, &resource, "")]),
    )
    .await;
    let before = anonymous_get_until(&t, &object, StatusCode::OK).await;
    let restrict = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}?publicAccessBlock"))
        .body(
            r#"<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#,
        )
        .send()
        .await;
    let status = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?policyStatus"))
        .send()
        .await;
    let restricted = anonymous_get_until(&t, &object, StatusCode::FORBIDDEN).await;
    let root = t.raw().request(Method::GET, &object).send().await;
    let narrowed = if t.is_aws {
        None
    } else {
        put_policy(
            &t,
            &bucket,
            &policy(&[statement(
                "Allow",
                r#""s3:GetObject""#,
                &resource,
                r#"{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}"#,
            )]),
        )
        .await;
        Some(unsigned(&t, Method::GET, &object).await)
    };
    t.destroy_bucket(&bucket).await;

    assert_status(&before, StatusCode::OK, "anonymous before");
    assert_status(&restrict, StatusCode::OK, "PutPublicAccessBlock");
    assert_eq!(is_public(&status).as_deref(), Some("true"));
    assert_denied(&restricted, "anonymous restricted");
    assert_eq!(restricted.error_code().as_deref(), Some("AccessDenied"));
    assert_status(&root, StatusCode::OK, "root restricted");
    if let Some(narrowed) = narrowed {
        assert_status(
            &narrowed,
            StatusCode::OK,
            "anonymous under a non-public policy",
        );
        assert_eq!(&narrowed.body[..], b"data");
    }
}

// unverified: s3:prefix is absent when the request has no prefix parameter, and "" when it has an empty one
#[tokio::test]
async fn anonymous_condition_on_prefix() {
    let t = case("anonymous_condition_on_prefix").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#""s3:ListBucket""#,
            &format!("arn:aws:s3:::{bucket}"),
            r#"{"StringLike":{"s3:prefix":"pub/*"}}"#,
        )]),
    )
    .await;
    let mut results = Vec::new();
    for list in ["?list-type=2&", "?"] {
        for (query, status) in [
            ("prefix=pub/", StatusCode::OK),
            ("prefix=priv/", StatusCode::FORBIDDEN),
            ("prefix=", StatusCode::FORBIDDEN),
        ] {
            let path = format!("/{bucket}{list}{query}");
            results.push((path.clone(), status, unsigned(&t, Method::GET, &path).await));
        }
        let path = format!("/{bucket}{}", list.trim_end_matches('&'));
        let path = path.trim_end_matches('?').to_owned();
        results.push((
            path.clone(),
            StatusCode::FORBIDDEN,
            unsigned(&t, Method::GET, &path).await,
        ));
    }
    t.destroy_bucket(&bucket).await;

    for (path, status, resp) in &results {
        assert_status(resp, *status, path);
    }
}

// unverified: x-amz-tagging-count is omitted when the caller may not s3:GetObjectTagging
#[tokio::test]
async fn tagging_count_needs_tag_read() {
    let t = case("tagging_count_needs_tag_read").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .tagging("a=1")
        .body(b"tagged".to_vec().into())
        .send()
        .await
        .unwrap();
    let object = format!("arn:aws:s3:::{bucket}/k");
    let path = format!("/{bucket}/k");
    put_policy(
        &t,
        &bucket,
        &policy(&[statement("Allow", r#""s3:GetObject""#, &object, "")]),
    )
    .await;
    let without = unsigned(&t, Method::GET, &path).await;
    let root = t.raw().request(Method::GET, &path).send().await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#"["s3:GetObject","s3:GetObjectTagging"]"#,
            &object,
            "",
        )]),
    )
    .await;
    let with = unsigned(&t, Method::GET, &path).await;
    t.destroy_bucket(&bucket).await;

    assert_status(&without, StatusCode::OK, "anonymous without tag read");
    assert_eq!(without.header("x-amz-tagging-count"), None);
    assert_eq!(root.header("x-amz-tagging-count"), Some("1"));
    assert_status(&with, StatusCode::OK, "anonymous with tag read");
    assert_eq!(with.header("x-amz-tagging-count"), Some("1"));
}

// unverified: HeadObject, like GetObject, omits x-amz-tagging-count when the caller may not s3:GetObjectTagging (AWS run 2 showed HeadObject carries the count for the bucket owner)
#[tokio::test]
async fn head_tagging_count_needs_tag_read() {
    let t = case("head_tagging_count_needs_tag_read").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .tagging("a=1")
        .body(b"tagged".to_vec().into())
        .send()
        .await
        .unwrap();
    let object = format!("arn:aws:s3:::{bucket}/k");
    let path = format!("/{bucket}/k");
    put_policy(
        &t,
        &bucket,
        &policy(&[statement("Allow", r#""s3:GetObject""#, &object, "")]),
    )
    .await;
    let without = unsigned(&t, Method::HEAD, &path).await;
    let root = t.raw().request(Method::HEAD, &path).send().await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#"["s3:GetObject","s3:GetObjectTagging"]"#,
            &object,
            "",
        )]),
    )
    .await;
    let with = unsigned(&t, Method::HEAD, &path).await;
    t.destroy_bucket(&bucket).await;

    assert_status(&without, StatusCode::OK, "anonymous without tag read");
    assert_eq!(without.header("x-amz-tagging-count"), None);
    assert_eq!(root.header("x-amz-tagging-count"), Some("1"));
    assert_status(&with, StatusCode::OK, "anonymous with tag read");
    assert_eq!(with.header("x-amz-tagging-count"), Some("1"));
}

const CHUNKED_BODY: &[u8] = b"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:NhCmhg==\r\n\r\n";

const WRONG_TRAILER_BODY: &[u8] = b"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n";

/// A `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` body whose chunk signatures nobody could have made.
const SIGNED_CHUNK_BODY: &[u8] = b"5;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\nhello\r\n0;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\n\r\n";

#[derive(Clone, Copy)]
enum Chunked {
    /// `CHUNKED_BODY`, as `aws --no-sign-request s3 cp` sends one.
    Unsigned,
    /// `WRONG_TRAILER_BODY`: the unsigned form with a CRC32 trailer that does not match.
    WrongTrailer,
    /// `SIGNED_CHUNK_BODY`.
    SignedChunks,
}

/// An unsigned aws-chunked upload of `body`.
async fn unsigned_chunked_put(t: &Target, path: &str, body: Chunked) -> RawResponse {
    let req = t
        .raw()
        .request(Method::PUT, path)
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", "5");
    let unsigned = |req: RawRequest, body: &'static [u8]| {
        req.header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .body(body)
    };
    let req = match body {
        Chunked::Unsigned => unsigned(req, CHUNKED_BODY),
        Chunked::WrongTrailer => unsigned(req, WRONG_TRAILER_BODY),
        Chunked::SignedChunks => req
            .header("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
            .body(SIGNED_CHUNK_BODY),
    };
    req.unsigned().send().await
}

/// Object bytes (or `None` when absent) and part sizes after an anonymous aws-chunked PutObject
/// and UploadPart into a bucket whose policy lets anyone write. With `probe`, on AWS, each answer
/// is also an `AWS-PROBE:` line, printed as soon as it is known.
async fn streaming_upload(
    t: &Target,
    body: Chunked,
    probe: Option<&str>,
) -> (RawResponse, Option<Vec<u8>>, RawResponse, Vec<i64>) {
    let probe = probe.filter(|_| t.is_aws);
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#""s3:PutObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
            "",
        )]),
    )
    .await;
    let put = unsigned_chunked_put(t, &format!("/{bucket}/k"), body).await;
    let stored = match t.client.get_object().bucket(&bucket).key("k").send().await {
        Ok(out) => out.body.collect().await.ok().map(|b| b.to_vec()),
        Err(_) => None,
    };
    if let Some(what) = probe {
        eprintln!(
            "AWS-PROBE: anonymous aws-chunked PutObject, {what}: {}; stored {:?}",
            put.probe(),
            stored.as_deref().map(String::from_utf8_lossy)
        );
    }
    let multipart = async {
        let created = t
            .client
            .create_multipart_upload()
            .bucket(&bucket)
            .key("mp")
            .send()
            .await
            .map_err(|e| format!("CreateMultipartUpload: {e:?}"))?;
        let upload = created
            .upload_id()
            .ok_or("CreateMultipartUpload: no upload id")?;
        let part = unsigned_chunked_put(
            t,
            &format!("/{bucket}/mp?partNumber=1&uploadId={upload}"),
            body,
        )
        .await;
        let parts = t
            .client
            .list_parts()
            .bucket(&bucket)
            .key("mp")
            .upload_id(upload)
            .send()
            .await
            .map_err(|e| format!("ListParts: {e:?}"))?;
        t.client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key("mp")
            .upload_id(upload)
            .send()
            .await
            .map_err(|e| format!("AbortMultipartUpload: {e:?}"))?;
        let sizes = parts.parts().iter().filter_map(|p| p.size()).collect();
        Ok::<_, String>((part, sizes))
    }
    .await;
    if let Some(what) = probe {
        match &multipart {
            Ok((part, sizes)) => eprintln!(
                "AWS-PROBE: anonymous aws-chunked UploadPart, {what}: {}; part sizes {sizes:?}",
                part.probe()
            ),
            Err(e) => eprintln!("AWS-PROBE: anonymous aws-chunked UploadPart, {what}: {e}"),
        }
    }
    t.destroy_bucket(&bucket).await;
    let (part, sizes) = multipart.unwrap();
    (put, stored, part, sizes)
}

#[tokio::test]
async fn anonymous_streaming_upload() {
    let t = case("anonymous_streaming_upload").await;
    let (put, stored, part, sizes) = streaming_upload(&t, Chunked::Unsigned, None).await;
    assert_status(&put, StatusCode::OK, "PutObject");
    assert_eq!(stored.as_deref(), Some(&b"hello"[..]));
    assert_status(&part, StatusCode::OK, "UploadPart");
    assert_eq!(sizes, [5]);
}

// unverified: AWS refuses an anonymous unsigned-trailer upload whose trailing checksum does not match the payload with 400 BadDigest, as it does a signed one (trailer_checksum_mismatch), and stores nothing
#[tokio::test]
async fn anonymous_streaming_upload_wrong_trailer_checksum() {
    let t = case("anonymous_streaming_upload_wrong_trailer_checksum").await;
    let (put, stored, part, sizes) =
        streaming_upload(&t, Chunked::WrongTrailer, Some("wrong trailing CRC32")).await;
    for (name, resp) in [("PutObject", &put), ("UploadPart", &part)] {
        assert_status(resp, StatusCode::BAD_REQUEST, name);
        assert_eq!(resp.error_code().as_deref(), Some("BadDigest"), "{name}");
    }
    assert_eq!(stored, None, "the refused PutObject stored an object");
    assert!(sizes.is_empty(), "the refused UploadPart stored a part");
}

// source: observed on AWS 2026-12-07 (run 11): an anonymous PutObject and UploadPart with x-amz-content-sha256 STREAMING-AWS4-HMAC-SHA256-PAYLOAD are each 400 InvalidRequest "Anonymous requests don't support this x-amz-content-sha256 value. Please use UNSIGNED-PAYLOAD or STREAMING-UNSIGNED-PAYLOAD-TRAILER." and store nothing
// unverified: the same 400 for the other signed-chunk values (STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER, STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD, STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER); only STREAMING-AWS4-HMAC-SHA256-PAYLOAD was observed
#[tokio::test]
async fn anonymous_signed_chunk_upload_is_invalid() {
    let t = case("anonymous_signed_chunk_upload_is_invalid").await;
    let (put, stored, part, sizes) = streaming_upload(&t, Chunked::SignedChunks, None).await;
    for (name, resp) in [("PutObject", &put), ("UploadPart", &part)] {
        assert_status(resp, StatusCode::BAD_REQUEST, name);
        assert_eq!(
            resp.error_code().as_deref(),
            Some("InvalidRequest"),
            "{name}"
        );
        assert_eq!(
            resp.error_field("Message").as_deref(),
            Some(
                "Anonymous requests don't support this x-amz-content-sha256 value. Please use UNSIGNED-PAYLOAD or STREAMING-UNSIGNED-PAYLOAD-TRAILER."
            ),
            "{name}"
        );
    }
    assert_eq!(stored, None, "the refused PutObject stored an object");
    assert!(sizes.is_empty(), "the refused UploadPart stored a part");
}

// unverified: Mucket refuses an anonymous PutObject that repeats x-amz-content-sha256 with an aws-chunked value, because s3s decodes only a single one; S3's answer is not known
#[tokio::test]
async fn anonymous_repeated_streaming_sha256_current_behavior() {
    let t = case("anonymous_repeated_streaming_sha256_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#""s3:PutObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
            "",
        )]),
    )
    .await;
    let put = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", "5")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-trailer", "x-amz-checksum-crc32")
        .body(CHUNKED_BODY)
        .unsigned()
        .send()
        .await;
    let stored = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .is_ok();
    t.destroy_bucket(&bucket).await;

    assert_status(&put, StatusCode::NOT_IMPLEMENTED, "PutObject");
    assert!(!stored, "the refused PutObject stored an object");
}

// unverified: an unsigned plain body that claims Content-Encoding aws-chunked is an ordinary PutObject: its bytes and that Content-Encoding are stored as sent (observed for a signed one in run 9)
#[tokio::test]
async fn anonymous_aws_chunked_claim_on_plain_body() {
    let t = case("anonymous_aws_chunked_claim_on_plain_body").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#""s3:PutObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
            "",
        )]),
    )
    .await;
    let resp = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
        .header("content-encoding", "aws-chunked")
        .body(&b"hello"[..])
        .unsigned()
        .send()
        .await;
    let stored = match t.client.get_object().bucket(&bucket).key("k").send().await {
        Ok(out) => {
            let encoding = out.content_encoding().map(str::to_owned);
            out.body
                .collect()
                .await
                .ok()
                .map(|b| (encoding, b.to_vec()))
        }
        Err(_) => None,
    };
    t.destroy_bucket(&bucket).await;

    if t.is_aws {
        eprintln!(
            "AWS-PROBE: anonymous PutObject of a plain body with Content-Encoding aws-chunked: {}; stored (Content-Encoding, body) {stored:?}",
            resp.probe()
        );
    }
    assert_status(&resp, StatusCode::OK, "PutObject");
    assert_eq!(
        stored,
        Some((Some("aws-chunked".to_owned()), b"hello".to_vec()))
    );
}

const TAGGING: &str = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";

/// Every read and tag operation on a missing key, and a read of a missing version, made unsigned.
async fn missing_reads(
    t: &Target,
    bucket: &str,
    gone_version: &str,
) -> Vec<(&'static str, RawResponse)> {
    let nope = format!("/{bucket}/nope");
    let md5 = BASE64.encode(digest_body(&HeaderMap::new(), TAGGING.as_bytes()).md5);
    let raw = t.raw();
    vec![
        (
            "GetObject",
            raw.request(Method::GET, &nope).unsigned().send().await,
        ),
        (
            "HeadObject partNumber",
            raw.request(Method::HEAD, &format!("{nope}?partNumber=1"))
                .unsigned()
                .send()
                .await,
        ),
        (
            "GetObjectAttributes",
            raw.request(Method::GET, &format!("{nope}?attributes"))
                .header("x-amz-object-attributes", "ETag")
                .unsigned()
                .send()
                .await,
        ),
        (
            "GetObjectTagging",
            raw.request(Method::GET, &format!("{nope}?tagging"))
                .unsigned()
                .send()
                .await,
        ),
        (
            "PutObjectTagging",
            raw.request(Method::PUT, &format!("{nope}?tagging"))
                .header("content-md5", &md5)
                .body(TAGGING)
                .unsigned()
                .send()
                .await,
        ),
        (
            "DeleteObjectTagging",
            raw.request(Method::DELETE, &format!("{nope}?tagging"))
                .unsigned()
                .send()
                .await,
        ),
        (
            "GetObject versionId",
            raw.request(
                Method::GET,
                &format!("/{bucket}/k?versionId={gone_version}"),
            )
            .unsigned()
            .send()
            .await,
        ),
    ]
}

// unverified: the 403-without-s3:ListBucket rule of GetObject (research 11) applied to HEAD of a part, the three object-tagging operations and a missing version; s3:ListBucket is decided without s3:prefix, so a caller whose ListBucket grant is conditioned on a prefix gets 403 for a missing key under that prefix
// source: observed on AWS 2026-11-30 run 2 (403 AccessDenied: anonymous GetObjectAttributes, "Request has no authentication!")
#[tokio::test]
async fn missing_key_hidden_on_every_read() {
    let t = case("missing_key_hidden_on_every_read").await;
    let bucket = versioned_bucket(&t).await;
    t.allow_public_policies(&bucket).await;
    let gone = put_version(&t, &bucket, "k", b"one").await;
    put_version(&t, &bucket, "k", b"two").await;
    t.client
        .delete_object()
        .bucket(&bucket)
        .key("k")
        .version_id(&gone)
        .send()
        .await
        .unwrap();
    let objects = statement(
        "Allow",
        r#"["s3:GetObject","s3:GetObjectVersion","s3:GetObjectAttributes","s3:GetObjectTagging","s3:PutObjectTagging","s3:DeleteObjectTagging"]"#,
        &format!("arn:aws:s3:::{bucket}/*"),
        "",
    );
    put_policy(&t, &bucket, &policy(std::slice::from_ref(&objects))).await;
    let hidden = missing_reads(&t, &bucket, &gone).await;
    let list = statement(
        "Allow",
        r#""s3:ListBucket""#,
        &format!("arn:aws:s3:::{bucket}"),
        "",
    );
    put_policy(&t, &bucket, &policy(&[objects, list])).await;
    let shown = missing_reads(&t, &bucket, &gone).await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in &hidden {
        assert_denied(resp, name);
    }
    for (name, resp) in &shown {
        if *name == "GetObjectAttributes" {
            assert_status(resp, StatusCode::FORBIDDEN, name);
            assert_eq!(
                resp.error_field("Message").as_deref(),
                Some("Request has no authentication!"),
                "{name}"
            );
            continue;
        }
        assert_status(resp, StatusCode::NOT_FOUND, name);
        if !resp.body.is_empty() {
            let expected = if name.ends_with("versionId") {
                "NoSuchVersion"
            } else {
                "NoSuchKey"
            };
            assert_eq!(resp.error_code().as_deref(), Some(expected), "{name}");
        }
    }
}

// source: observed on AWS 2026-11-30 run 3 (400 InvalidArgument: anonymous ListObjectsV2 with max-keys=-1)
// source: observed on AWS 2026-11-30 run 2 (403 AccessDenied: anonymous GetObject with versionId=abc)
// source: observed on AWS 2026-11-30 run 3 (403 AccessDenied: anonymous ListObjectsV2 with prefix twice)
#[tokio::test]
async fn anonymous_query_validation_and_denial_order() {
    let t = case("anonymous_query_validation_and_denial_order").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"private").await;
    let mut results = Vec::new();
    for (name, path) in [
        (
            "GetObject versionId=abc",
            format!("/{bucket}/k?versionId=abc"),
        ),
        (
            "ListObjectsV2 max-keys=-1",
            format!("/{bucket}?list-type=2&max-keys=-1"),
        ),
        (
            "ListObjectsV2 prefix twice",
            format!("/{bucket}?list-type=2&prefix=a&prefix=b"),
        ),
        ("GetObject", format!("/{bucket}/k")),
    ] {
        results.push((name, unsigned(&t, Method::GET, &path).await));
    }
    t.destroy_bucket(&bucket).await;

    let expected = [
        (StatusCode::FORBIDDEN, "AccessDenied"),
        (StatusCode::BAD_REQUEST, "InvalidArgument"),
        (StatusCode::FORBIDDEN, "AccessDenied"),
        (StatusCode::FORBIDDEN, "AccessDenied"),
    ];
    for ((name, resp), (status, code)) in results.iter().zip(expected) {
        assert_status(resp, status, name);
        assert_eq!(resp.error_code().as_deref(), Some(code), "{name}");
    }
}

fn public_everything(bucket: &str) -> String {
    policy(&[format!(
        r#"{{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::{bucket}","arn:aws:s3:::{bucket}/*"]}}"#
    )])
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketPolicy.html
#[tokio::test]
async fn anonymous_cannot_manage_bucket_policy() {
    let t = case("anonymous_cannot_manage_bucket_policy").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    let document = public_everything(&bucket);
    put_policy(&t, &bucket, &document).await;
    let path = format!("/{bucket}?policy");
    let before = t.raw().request(Method::GET, &path).send().await;
    let get = unsigned(&t, Method::GET, &path).await;
    let put = t
        .raw()
        .request(Method::PUT, &path)
        .body(policy(&[statement(
            "Deny",
            r#""s3:*""#,
            &format!("arn:aws:s3:::{bucket}/*"),
            "",
        )]))
        .unsigned()
        .send()
        .await;
    let delete = unsigned(&t, Method::DELETE, &path).await;
    let after = t.raw().request(Method::GET, &path).send().await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in [("GET", &get), ("PUT", &put), ("DELETE", &delete)] {
        assert_status(resp, StatusCode::METHOD_NOT_ALLOWED, name);
        assert_eq!(
            resp.error_code().as_deref(),
            Some("MethodNotAllowed"),
            "{name}"
        );
    }
    assert_status(&after, StatusCode::OK, "root GET after");
    assert_eq!(before.body, after.body);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
#[tokio::test]
async fn anonymous_response_overrides_are_refused() {
    let t = case("anonymous_response_overrides_are_refused").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#""s3:GetObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
            "",
        )]),
    )
    .await;
    put(&t, &bucket, "k", b"public").await;
    let path = format!("/{bucket}/k?response-content-type=text%2Fhtml");
    let get = unsigned(&t, Method::GET, &path).await;
    let head = unsigned(&t, Method::HEAD, &path).await;
    let disposition = unsigned(
        &t,
        Method::GET,
        &format!("/{bucket}/k?response-content-disposition=attachment"),
    )
    .await;
    let plain = unsigned(&t, Method::GET, &format!("/{bucket}/k")).await;
    let signed = t.raw().request(Method::GET, &path).send().await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in [("GET", &get), ("GET disposition", &disposition)] {
        assert_status(resp, StatusCode::BAD_REQUEST, name);
        assert_eq!(
            resp.error_code().as_deref(),
            Some("InvalidRequest"),
            "{name}"
        );
    }
    assert_status(&head, StatusCode::BAD_REQUEST, "HEAD");
    assert_status(&plain, StatusCode::OK, "GET without overrides");
    assert_status(&signed, StatusCode::OK, "signed GET");
    assert_eq!(signed.header("content-type"), Some("text/html"));
}

/// The status line of an unsigned PUT of `path` framed with `Transfer-Encoding: chunked` and no
/// `Content-Length`.
async fn unsigned_transfer_chunked_put(t: &Target, path: &str) -> String {
    let req = t.raw().request(Method::PUT, path).unsigned().into_http();
    let host = req.uri().host().expect("endpoint has a host").to_owned();
    let port = if t.is_aws {
        80
    } else {
        req.uri().port_u16().unwrap_or(80)
    };
    let mut head = format!(
        "PUT {} HTTP/1.1\r\n",
        req.uri().path_and_query().expect("path").as_str()
    );
    for (name, value) in req.headers() {
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    head.push_str("transfer-encoding: chunked\r\nconnection: close\r\n\r\n5\r\nhello\r\n0\r\n\r\n");
    let mut socket = TcpStream::connect((host.as_str(), port)).await.unwrap();
    socket.write_all(head.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), socket.read_to_end(&mut response))
        .await
        .expect("no response in time")
        .unwrap();
    String::from_utf8_lossy(&response).into_owned()
}

// source: observed on AWS 2026-11-30 run 2 (501 NotImplemented: unsigned PutObject framed with Transfer-Encoding: chunked)
// source: observed on AWS 2026-11-30 run 3 (501 NotImplemented: unsigned UploadPart framed with Transfer-Encoding: chunked)
#[tokio::test]
async fn anonymous_upload_without_length() {
    let t = case("anonymous_upload_without_length").await;
    let bucket = t.fresh_bucket().await;
    t.allow_public_policies(&bucket).await;
    put_policy(
        &t,
        &bucket,
        &policy(&[statement(
            "Allow",
            r#""s3:PutObject""#,
            &format!("arn:aws:s3:::{bucket}/*"),
            "",
        )]),
    )
    .await;
    let upload = t
        .client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("mp")
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned();
    let put = unsigned_transfer_chunked_put(&t, &format!("/{bucket}/k")).await;
    let part =
        unsigned_transfer_chunked_put(&t, &format!("/{bucket}/mp?partNumber=1&uploadId={upload}"))
            .await;
    let stored = t.client.head_object().bucket(&bucket).key("k").send().await;
    let parts = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("mp")
        .upload_id(&upload)
        .send()
        .await
        .unwrap();
    t.client
        .abort_multipart_upload()
        .bucket(&bucket)
        .key("mp")
        .upload_id(&upload)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    for (what, resp) in [("PutObject", &put), ("UploadPart", &part)] {
        assert!(resp.starts_with("HTTP/1.1 501"), "{what}: {resp}");
        assert!(
            resp.contains("<Code>NotImplemented</Code>")
                && resp.contains(
                    "<Message>A header you provided implies functionality that is not implemented</Message>"
                )
                && resp.contains("<Header>Transfer-Encoding</Header>"),
            "{what}: {resp}"
        );
    }
    assert!(stored.is_err(), "the refused PutObject stored an object");
    assert!(
        parts.parts().is_empty(),
        "the refused UploadPart stored a part"
    );
}
