use aws_sdk_s3::primitives::ByteStream;
use conformance::{
    Listed, RawResponse, Target, all_versions, case, get_body, put_version, versioned_bucket,
};
use http::{Method, StatusCode};
use md5::{Digest as _, Md5};

async fn put_raw(
    t: &Target,
    bucket: &str,
    key: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> RawResponse {
    let mut req = t.raw().request(Method::PUT, &format!("/{bucket}/{key}"));
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.body(body.to_owned()).send().await
}

#[tokio::test]
async fn put_if_none_match_star() {
    let t = case("put_if_none_match_star").await;
    let bucket = t.fresh_bucket().await;
    let first = put_raw(&t, &bucket, "k", &[("if-none-match", "*")], "first").await;
    let second = put_raw(&t, &bucket, "k", &[("if-none-match", "*")], "second").await;
    let body = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(second.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(second.error_code().as_deref(), Some("PreconditionFailed"));
    assert_eq!(body, b"first");
}

#[tokio::test]
async fn put_if_match() {
    let t = case("put_if_match").await;
    let bucket = t.fresh_bucket().await;
    let missing = put_raw(&t, &bucket, "k", &[("if-match", "\"0123\"")], "x").await;
    let first = put_raw(&t, &bucket, "k", &[], "first").await;
    let etag = first.header("etag").expect("ETag").to_owned();
    let matching = put_raw(&t, &bucket, "k", &[("if-match", etag.as_str())], "second").await;
    let after_match = get_body(&t, &bucket, "k").await;
    let stale = put_raw(&t, &bucket, "k", &[("if-match", etag.as_str())], "third").await;
    let wrong = put_raw(&t, &bucket, "k", &[("if-match", "\"0123\"")], "fourth").await;
    let after_failures = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(missing.error_code().as_deref(), Some("NoSuchKey"));
    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(matching.status, StatusCode::OK);
    assert_eq!(after_match, b"second");
    for failed in [stale, wrong] {
        assert_eq!(failed.status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(failed.error_code().as_deref(), Some("PreconditionFailed"));
    }
    assert_eq!(after_failures, b"second");
}

// Observation only: do not infer quoted wildcard semantics from ordinary ETags.
#[tokio::test]
async fn quoted_star_etag_probe() {
    let t = case("quoted_star_etag_probe").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let initial = put_raw(&t, &bucket, "source", &[], "original").await;
    let path = format!("/{bucket}/copy");
    let source = format!("/{bucket}/source");
    for value in ["*", "\"*\""] {
        let copy = t
            .raw()
            .request(Method::PUT, &path)
            .header("x-amz-copy-source", &source)
            .header("x-amz-copy-source-if-match", value)
            .send()
            .await;
        let complete =
            complete_with(&t, &bucket, "source", b"completed", ("if-match", value)).await;
        let write = put_raw(&t, &bucket, "source", &[("if-match", value)], "updated").await;
        eprintln!(
            "AWS-PROBE: If-Match {value:?}: PutObject {}; CompleteMultipartUpload {}; CopyObject source {}",
            write.probe(),
            complete.probe(),
            copy.probe()
        );
    }
    t.destroy_bucket(&bucket).await;
    assert_eq!(initial.status, StatusCode::OK);
}

struct ConditionalPuts {
    answers: Vec<(String, RawResponse)>,
    /// HEAD k after the PUTs.
    head: RawResponse,
    /// GET present after the PUTs.
    present: RawResponse,
    /// present's ETag before the PUTs.
    etag: String,
}

/// `(what, key, headers)` of a conditional PUT.
type ConditionalPut<'a> = (&'a str, &'a str, &'a [(&'a str, &'a str)]);

/// The answers to conditional PUTs of `k` (absent) and `present` (holding "old"), `<etag>` in a
/// header value standing for present's ETag.
async fn conditional_puts(t: &Target, rows: &[ConditionalPut<'_>]) -> ConditionalPuts {
    let bucket = t.fresh_bucket().await;
    let first = put_raw(t, &bucket, "present", &[], "old").await;
    let etag = first.header("etag").unwrap_or("\"abc\"").to_owned();
    let mut answers = Vec::new();
    for (what, key, headers) in rows {
        let headers: Vec<(&str, String)> = headers
            .iter()
            .map(|(name, value)| (*name, value.replace("<etag>", &etag)))
            .collect();
        let headers: Vec<(&str, &str)> = headers.iter().map(|(n, v)| (*n, v.as_str())).collect();
        answers.push((
            (*what).to_owned(),
            put_raw(t, &bucket, key, &headers, "new").await,
        ));
    }
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    let present = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/present"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;
    assert_eq!(first.status, StatusCode::OK, "PutObject present");
    ConditionalPuts {
        answers,
        head,
        present,
        etag,
    }
}

/// S3 answers 501 to every row and changes nothing.
fn assert_all_501(puts: ConditionalPuts) {
    let ConditionalPuts {
        answers,
        head,
        present,
        etag,
    } = puts;
    for (what, resp) in &answers {
        assert_eq!(resp.status, StatusCode::NOT_IMPLEMENTED, "{what}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("NotImplemented"),
            "{what}"
        );
        assert_eq!(
            resp.error_field("Message").as_deref(),
            Some("A header you provided implies functionality that is not implemented"),
            "{what}"
        );
    }
    assert_eq!(head.status, StatusCode::NOT_FOUND);
    assert_eq!(&present.body[..], b"old");
    assert_eq!(present.header("etag"), Some(etag.as_str()));
}

// source: observed on AWS 2026-12-07 (run 11): PutObject with If-None-Match "abc" (key absent), If-None-Match the present object's ETag and "abc" (key present) is each 501 NotImplemented "A header you provided implies functionality that is not implemented"; nothing is written
#[tokio::test]
async fn put_if_none_match_etag_is_501() {
    let t = case("put_if_none_match_etag_is_501").await;
    let answers = conditional_puts(
        &t,
        &[
            (
                "If-None-Match: \"abc\", key absent",
                "k",
                &[("if-none-match", "\"abc\"")],
            ),
            (
                "If-None-Match: <the object's ETag>, key present",
                "present",
                &[("if-none-match", "<etag>")],
            ),
            (
                "If-None-Match: \"abc\", key present",
                "present",
                &[("if-none-match", "\"abc\"")],
            ),
        ],
    )
    .await;
    assert_all_501(answers);
}

// source: observed on AWS 2026-12-07 (run 11): PutObject with If-Match ("abc", key absent; the present object's ETag) together with If-None-Match: * is each 501 NotImplemented "A header you provided implies functionality that is not implemented"; nothing is written
#[tokio::test]
async fn put_if_match_with_if_none_match_is_501() {
    let t = case("put_if_match_with_if_none_match_is_501").await;
    let answers = conditional_puts(
        &t,
        &[
            (
                "If-Match: \"abc\" with If-None-Match: *, key absent",
                "k",
                &[("if-match", "\"abc\""), ("if-none-match", "*")],
            ),
            (
                "If-Match: <the object's ETag> with If-None-Match: *, key present",
                "present",
                &[("if-match", "<etag>"), ("if-none-match", "*")],
            ),
        ],
    )
    .await;
    assert_all_501(answers);
}

#[tokio::test]
async fn concurrent_if_none_match_has_one_winner() {
    const WRITERS: usize = 16;
    let t = case("concurrent_if_none_match_has_one_winner").await;
    let bucket = t.fresh_bucket().await;
    let mut tasks = Vec::new();
    for i in 0..WRITERS {
        let raw = t.raw();
        let path = format!("/{bucket}/k");
        tasks.push(tokio::spawn(async move {
            raw.request(Method::PUT, &path)
                .header("if-none-match", "*")
                .body(format!("body-{i}"))
                .send()
                .await
        }));
    }
    let mut responses = Vec::new();
    for task in tasks {
        responses.push(task.await.unwrap());
    }
    let stored = get_body(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    let winners: Vec<usize> = responses
        .iter()
        .enumerate()
        .filter(|(_, r)| r.status == StatusCode::OK)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(winners.len(), 1, "exactly one writer wins");
    for r in responses.iter().filter(|r| r.status != StatusCode::OK) {
        let aws_conflict = t.is_aws
            && r.status == StatusCode::CONFLICT
            && r.error_code().as_deref() == Some("ConditionalRequestConflict");
        assert!(
            aws_conflict
                || (r.status == StatusCode::PRECONDITION_FAILED
                    && r.error_code().as_deref() == Some("PreconditionFailed")),
            "{} {:?}",
            r.status,
            r.error_code()
        );
    }
    assert_eq!(stored, format!("body-{}", winners[0]).into_bytes());
}

fn etag_of(body: &[u8]) -> String {
    format!("\"{:x}\"", Md5::digest(body))
}

fn sorted(mut listed: Vec<Listed>) -> Vec<Listed> {
    listed.sort_by(|a, b| (&a.key, &a.version_id).cmp(&(&b.key, &b.version_id)));
    listed
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
#[tokio::test]
async fn conditional_put_in_versioned_bucket() {
    let t = case("conditional_put_in_versioned_bucket").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let e1 = etag_of(b"one");
    let before = all_versions(&t, &bucket).await;
    let absent = put_raw(&t, &bucket, "k", &[("if-none-match", "*")], "two").await;
    let after_absent = all_versions(&t, &bucket).await;
    let matching = put_raw(&t, &bucket, "k", &[("if-match", e1.as_str())], "three").await;
    let after_match = all_versions(&t, &bucket).await;
    let stale = put_raw(&t, &bucket, "k", &[("if-match", e1.as_str())], "four").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(absent.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(absent.error_code().as_deref(), Some("PreconditionFailed"));
    assert_eq!(after_absent, before);
    assert_eq!(matching.status, StatusCode::OK);
    let v2 = matching.header("x-amz-version-id").expect("new version id");
    assert_ne!(v2, v1);
    let mut ids: Vec<&str> = after_match.iter().map(|l| l.version_id.as_str()).collect();
    ids.sort_unstable();
    let mut want = [v2, v1.as_str()];
    want.sort_unstable();
    assert_eq!(ids, want);
    assert_eq!(stale.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(stale.error_code().as_deref(), Some("PreconditionFailed"));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
#[tokio::test]
async fn conditional_put_with_delete_marker_latest() {
    let t = case("conditional_put_with_delete_marker_latest").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let e1 = etag_of(b"one");
    let deleted = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}/k"))
        .send()
        .await;
    let marker = deleted
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let matching = put_raw(&t, &bucket, "k", &[("if-match", e1.as_str())], "two").await;
    let absent = put_raw(&t, &bucket, "k", &[("if-none-match", "*")], "three").await;
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert!(!marker.is_empty());
    assert_eq!(matching.status, StatusCode::NOT_FOUND);
    assert_eq!(matching.error_code().as_deref(), Some("NoSuchKey"));
    assert_eq!(absent.status, StatusCode::OK);
    let new = absent
        .header("x-amz-version-id")
        .expect("new version id")
        .to_owned();
    let want = vec![
        Listed {
            key: "k".to_owned(),
            version_id: new,
            is_latest: true,
            is_delete_marker: false,
            etag: Some(etag_of(b"three")),
        },
        Listed {
            key: "k".to_owned(),
            version_id: marker,
            is_latest: false,
            is_delete_marker: true,
            etag: None,
        },
        Listed {
            key: "k".to_owned(),
            version_id: v1,
            is_latest: false,
            is_delete_marker: false,
            etag: Some(e1),
        },
    ];
    assert_eq!(sorted(listed), sorted(want));
}

async fn complete_with(
    t: &Target,
    bucket: &str,
    key: &str,
    body: &'static [u8],
    condition: (&str, &str),
) -> conformance::RawResponse {
    let id = t
        .client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("creating upload for {bucket}/{key}: {e:?}"))
        .upload_id()
        .expect("upload id")
        .to_owned();
    let etag = t
        .client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(&id)
        .part_number(1)
        .body(ByteStream::from_static(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("uploading part of {bucket}/{key}: {e:?}"))
        .e_tag()
        .expect("part etag")
        .to_owned();
    let xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    t.raw()
        .request(Method::POST, &format!("/{bucket}/{key}?uploadId={id}"))
        .header(condition.0, condition.1)
        .body(xml)
        .send()
        .await
}

async fn delete_raw(t: &Target, bucket: &str, key: &str) -> conformance::RawResponse {
    t.raw()
        .request(Method::DELETE, &format!("/{bucket}/{key}"))
        .send()
        .await
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
#[tokio::test]
async fn complete_if_none_match_with_delete_marker_latest() {
    let t = case("complete_if_none_match_with_delete_marker_latest").await;
    let bucket = versioned_bucket(&t).await;
    put_version(&t, &bucket, "k", b"one").await;
    let e1 = etag_of(b"one");
    let first_delete = delete_raw(&t, &bucket, "k").await;
    let absent = complete_with(&t, &bucket, "k", b"two", ("if-none-match", "*")).await;
    let second_delete = delete_raw(&t, &bucket, "k").await;
    let matching = complete_with(&t, &bucket, "k", b"three", ("if-match", e1.as_str())).await;
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(first_delete.header("x-amz-delete-marker"), Some("true"));
    assert_eq!(second_delete.header("x-amz-delete-marker"), Some("true"));
    assert_eq!(absent.status, StatusCode::OK);
    assert!(absent.header("x-amz-version-id").is_some());
    assert_eq!(matching.status, StatusCode::NOT_FOUND);
    assert_eq!(matching.error_code().as_deref(), Some("NoSuchKey"));
    assert_eq!(uploads.uploads().len(), 1);
    assert_eq!(listed.len(), 4);
    let latest: Vec<&Listed> = listed.iter().filter(|l| l.is_latest).collect();
    assert_eq!(latest.len(), 1);
    assert!(latest[0].is_delete_marker);
}
