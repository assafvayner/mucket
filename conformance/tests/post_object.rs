use std::time::{Duration, SystemTime};

use aws_sdk_s3::types::BucketVersioningStatus;
use aws_sdk_s3::types::{CorsConfiguration, CorsRule, PublicAccessBlockConfiguration};
use aws_sigv4::sign::v4;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    Creds, PostFormBuilder, RawResponse, Target, all_versions, case, random_bucket_name,
    set_versioning, versioned_bucket,
};
use http::{Method, StatusCode};
use md5::{Digest as _, Md5};
use serde_json::{Value, json};

const HELLO_ETAG: &str = "\"5d41402abc4b2a76b9719d911017c592\"";
/// CRC32 (IEEE) of `hello`, base64.
const HELLO_CRC32: &str = "NhCmhg==";

fn soon() -> SystemTime {
    SystemTime::now() + Duration::from_secs(600)
}

fn conds(conditions: Value) -> Value {
    conditions
}

fn base(t: &Target, bucket: &str, key: &str) -> PostFormBuilder {
    t.post_form(bucket).field("key", key)
}

/// A form for `key` signed by the target with conditions on the bucket, the key and every field
/// of `fields`, which are added before the file `hello`.
fn covered(t: &Target, bucket: &str, key: &str, fields: &[(&str, &str)]) -> PostFormBuilder {
    let mut conditions = vec![json!({ "bucket": bucket }), json!({ "key": key })];
    let mut form = base(t, bucket, key);
    for (name, value) in fields {
        conditions.push(json!(["eq", format!("${name}"), value]));
        form = form.field(name, value);
    }
    form.signed(Value::Array(conditions), soon())
        .file("f.txt", None, &b"hello"[..])
}

async fn head(t: &Target, bucket: &str, key: &str) -> RawResponse {
    t.raw()
        .request(Method::HEAD, &format!("/{bucket}/{key}"))
        .send()
        .await
}

async fn exists(t: &Target, bucket: &str, key: &str) -> bool {
    head(t, bucket, key).await.status == StatusCode::OK
}

fn message(resp: &RawResponse) -> String {
    resp.error_field("Message").unwrap_or_default()
}

fn status_and_code(resp: &RawResponse) -> (StatusCode, Option<String>) {
    (resp.status, resp.error_code())
}

fn denied(code: &str) -> (StatusCode, Option<String>) {
    (StatusCode::FORBIDDEN, Some(code.to_owned()))
}

fn bad(code: &str) -> (StatusCode, Option<String>) {
    (StatusCode::BAD_REQUEST, Some(code.to_owned()))
}

fn query_of(url: &str) -> Vec<(String, String)> {
    let query = url.split_once('?').map(|(_, q)| q).unwrap_or_default();
    serde_urlencoded::from_str(query).unwrap()
}

fn first<'a>(pairs: &'a [(String, String)], name: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_str())
}

async fn put_bucket_policy(t: &Target, bucket: &str, statements: &str) -> RawResponse {
    let document = format!(r#"{{"Version":"2012-10-17","Statement":[{statements}]}}"#);
    t.eventually("PutBucketPolicy", || async {
        let resp = t.put_public_policy(bucket, &document).await;
        if resp.status == StatusCode::NO_CONTENT {
            Ok(resp)
        } else {
            Err((resp.status, resp.body))
        }
    })
    .await
}

/// Sends the form `make` builds until `ok` holds (one attempt on Mucket; on AWS while IAM and
/// policy changes propagate) and returns the last answer.
async fn settle_post(
    t: &Target,
    make: impl Fn() -> PostFormBuilder,
    ok: impl Fn(&RawResponse) -> bool,
) -> RawResponse {
    let settled = t
        .settle(|| {
            let form = make();
            let ok = &ok;
            async move {
                let resp = form.send().await;
                if ok(&resp) { Ok(resp) } else { Err(resp) }
            }
        })
        .await;
    match settled {
        Ok(resp) | Err(resp) => resp,
    }
}

/// `settle_post` through `Target::settle_change`, for a policy change that affects a caller
/// already in use.
async fn settle_post_change(
    t: &Target,
    make: impl Fn() -> PostFormBuilder,
    ok: impl Fn(&RawResponse) -> bool,
) -> RawResponse {
    let settled = t
        .settle_change(|| {
            let form = make();
            let ok = &ok;
            async move {
                let resp = form.send().await;
                if ok(&resp) { Ok(resp) } else { Err(resp) }
            }
        })
        .await;
    match settled {
        Ok(resp) | Err(resp) => resp,
    }
}

fn is(status: StatusCode) -> impl Fn(&RawResponse) -> bool {
    move |resp| resp.status == status
}

// unverified: the stored body, Content-Type and metadata; a form with neither Content-Length nor Transfer-Encoding also answers 411 MissingContentLength
// source: observed on AWS 2026-11-30 run 2 (204: Location https://s3.us-east-1.amazonaws.com/<bucket>/dir%2Fa.txt)
// source: observed on AWS 2026-11-30 run 3 (411 MissingContentLength: a form sent with Transfer-Encoding: chunked)
#[tokio::test]
async fn post_object_signed() {
    let t = case("post_object_signed").await;
    let bucket = t.fresh_bucket().await;
    let form = || {
        base(&t, &bucket, "dir/a.txt")
            .field("Content-Type", "text/plain")
            .field("x-amz-meta-color", "blue")
            .signed(
                conds(json!([
                    {"bucket": bucket},
                    ["starts-with", "$key", "dir/"],
                    {"content-type": "text/plain"},
                    {"x-amz-meta-color": "blue"},
                ])),
                soon(),
            )
            .file("a.txt", None, &b"hello"[..])
    };
    let resp = form().send().await;
    let get = t
        .client
        .get_object()
        .bucket(&bucket)
        .key("dir/a.txt")
        .send()
        .await
        .unwrap();
    let content_type = get.content_type().map(str::to_owned);
    let color = get.metadata().and_then(|m| m.get("color").cloned());
    let body = get.body.collect().await.unwrap().into_bytes();
    let chunked = form().chunked().send().await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::NO_CONTENT, "{:?}", resp.body);
    assert!(resp.body.is_empty());
    assert_eq!(resp.header("etag"), Some(HELLO_ETAG));
    let location = resp.header("location").unwrap_or_default();
    assert!(
        location.ends_with(&format!("/{bucket}/dir%2Fa.txt")),
        "{location}"
    );
    assert_eq!(&body[..], b"hello");
    assert_eq!(content_type.as_deref(), Some("text/plain"));
    assert_eq!(color.as_deref(), Some("blue"));
    assert_eq!(
        status_and_code(&chunked),
        (
            StatusCode::LENGTH_REQUIRED,
            Some("MissingContentLength".to_owned())
        ),
        "{:?}",
        chunked.body
    );
    assert_eq!(
        message(&chunked),
        "You must provide the Content-Length HTTP header."
    );
}

#[tokio::test]
async fn post_success_action_status() {
    let t = case("post_success_action_status").await;
    let bucket = t.fresh_bucket().await;
    let mut answers = Vec::new();
    for status in [Some("200"), Some("201"), Some("999"), None] {
        let key = format!("s-{}", status.unwrap_or("none"));
        let fields: Vec<(&str, &str)> = status
            .map(|s| ("success_action_status", s))
            .into_iter()
            .collect();
        answers.push((
            status,
            key.clone(),
            covered(&t, &bucket, &key, &fields).send().await,
        ));
    }
    t.destroy_bucket(&bucket).await;

    for (status, key, resp) in answers {
        let expected = match status {
            Some("200") => StatusCode::OK,
            Some("201") => StatusCode::CREATED,
            _ => StatusCode::NO_CONTENT,
        };
        assert_eq!(resp.status, expected, "{status:?}: {:?}", resp.body);
        if expected != StatusCode::CREATED {
            assert!(resp.body.is_empty(), "{status:?}");
            continue;
        }
        let text = std::str::from_utf8(&resp.body).unwrap();
        let doc = roxmltree::Document::parse(text).unwrap();
        let root = doc.root_element();
        assert_eq!(root.tag_name().name(), "PostResponse");
        let child = |name: &str| {
            root.children()
                .find(|n| n.tag_name().name() == name)
                .and_then(|n| n.text())
                .unwrap_or_default()
                .to_owned()
        };
        assert_eq!(child("Bucket"), bucket);
        assert_eq!(child("Key"), key);
        assert_eq!(child("ETag"), HELLO_ETAG);
        assert!(child("Location").ends_with(&format!("/{key}")), "{text}");
    }
}

// source: observed on AWS 2026-11-30 run 2 (204: success_action_redirect not a URL, redirect valid)
// unverified: an expired policy answers 403 AccessDenied without a Location
#[tokio::test]
async fn post_success_action_redirect() {
    let t = case("post_success_action_redirect").await;
    let bucket = t.fresh_bucket().await;
    let target = "https://app.example/done?x=1";
    let redirected = covered(&t, &bucket, "r/a b", &[("success_action_redirect", target)])
        .send()
        .await;
    let invalid = covered(
        &t,
        &bucket,
        "r/invalid",
        &[("success_action_redirect", "not a url")],
    )
    .send()
    .await;
    let invalid_exists = exists(&t, &bucket, "r/invalid").await;
    let fallback = covered(
        &t,
        &bucket,
        "r/fallback",
        &[
            ("success_action_redirect", "not a url"),
            ("redirect", target),
        ],
    )
    .send()
    .await;
    let both = covered(
        &t,
        &bucket,
        "r/both",
        &[
            ("success_action_redirect", target),
            ("success_action_status", "201"),
        ],
    )
    .send()
    .await;
    let failed = base(&t, &bucket, "r/failed")
        .field("success_action_redirect", target)
        .signed(
            conds(json!([
                {"bucket": bucket},
                {"key": "r/failed"},
                {"success_action_redirect": target},
            ])),
            SystemTime::now() - Duration::from_secs(60),
        )
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        redirected.status,
        StatusCode::SEE_OTHER,
        "{:?}",
        redirected.body
    );
    assert!(redirected.body.is_empty());
    let location = redirected.header("location").unwrap_or_default();
    assert!(location.starts_with(target), "{location}");
    let query = query_of(location);
    assert_eq!(first(&query, "x"), Some("1"));
    assert_eq!(first(&query, "bucket"), Some(bucket.as_str()));
    assert_eq!(first(&query, "key"), Some("r/a b"));
    assert_eq!(first(&query, "etag"), Some(HELLO_ETAG));
    assert_eq!(invalid.status, StatusCode::NO_CONTENT, "{:?}", invalid.body);
    assert!(invalid_exists);
    assert_eq!(both.status, StatusCode::SEE_OTHER, "{:?}", both.body);
    assert_eq!(
        fallback.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        fallback.body
    );
    assert!(fallback.body.is_empty());
    assert_eq!(status_and_code(&failed), denied("AccessDenied"));
    assert_eq!(failed.header("location"), None);
}

#[tokio::test]
async fn post_filename_variable() {
    let t = case("post_filename_variable").await;
    let bucket = t.fresh_bucket().await;
    let resp = base(&t, &bucket, "up/${filename}")
        .signed(
            conds(json!([{"bucket": bucket}, ["starts-with", "$key", "up/"]])),
            soon(),
        )
        .file("C:\\x\\photo.jpg", Some("image/jpeg"), &b"jpeg"[..])
        .send()
        .await;
    let stored = head(&t, &bucket, "up/photo.jpg").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::NO_CONTENT, "{:?}", resp.body);
    assert_eq!(stored.status, StatusCode::OK);
}

#[tokio::test]
async fn post_policy_violations_store_nothing() {
    let t = case("post_policy_violations_store_nothing").await;
    let bucket = t.fresh_bucket().await;
    let any_key = json!(["starts-with", "$key", ""]);
    let key_prefix = base(&t, &bucket, "other/a")
        .signed(
            conds(json!([{"bucket": bucket}, ["starts-with", "$key", "dir/"]])),
            soon(),
        )
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    let other_bucket = base(&t, &bucket, "b/a")
        .signed(
            conds(json!([{"bucket": "some-other-bucket"}, any_key])),
            soon(),
        )
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    let eq_array = base(&t, &bucket, "e/a")
        .field("content-type", "text/plain")
        .signed(
            conds(json!([
                {"bucket": bucket},
                any_key,
                ["eq", "$content-type", "image/png"],
            ])),
            soon(),
        )
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    let extra = base(&t, &bucket, "x/a")
        .signed(conds(json!([{"bucket": bucket}, any_key])), soon())
        .field("x-amz-meta-b", "1")
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    let expired = base(&t, &bucket, "p/a")
        .signed(
            conds(json!([{"bucket": bucket}, any_key])),
            SystemTime::now() - Duration::from_secs(60),
        )
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    let ignored = base(&t, &bucket, "i/a")
        .signed(conds(json!([{"bucket": bucket}, any_key])), soon())
        .field("x-ignore-note", "anything")
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    let mut stored = Vec::new();
    for key in ["other/a", "b/a", "e/a", "x/a", "p/a"] {
        stored.push(exists(&t, &bucket, key).await);
    }
    t.destroy_bucket(&bucket).await;

    for resp in [&key_prefix, &other_bucket, &eq_array, &extra, &expired] {
        assert_eq!(
            status_and_code(resp),
            denied("AccessDenied"),
            "{:?}",
            resp.body
        );
    }
    assert!(
        message(&key_prefix).starts_with("Invalid according to Policy: Policy Condition failed"),
        "{}",
        message(&key_prefix)
    );
    assert!(
        message(&eq_array).starts_with("Invalid according to Policy: Policy Condition failed"),
        "{}",
        message(&eq_array)
    );
    assert_eq!(
        message(&extra),
        "Invalid according to Policy: Extra input fields: x-amz-meta-b"
    );
    assert_eq!(
        message(&expired),
        "Invalid according to Policy: Policy expired."
    );
    assert_eq!(stored, [false; 5]);
    assert_eq!(ignored.status, StatusCode::NO_CONTENT, "{:?}", ignored.body);
}

#[tokio::test]
async fn post_undocumented_fields() {
    let t = case("post_undocumented_fields").await;
    let bucket = t.fresh_bucket().await;
    let covered_field = covered(&t, &bucket, "u/a", &[("frobnicate", "1")])
        .send()
        .await;
    let meta = head(&t, &bucket, "u/a").await;
    let uncovered = base(&t, &bucket, "u/b")
        .signed(conds(json!([{"bucket": bucket}, {"key": "u/b"}])), soon())
        .field("frobnicate", "1")
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        covered_field.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        covered_field.body
    );
    assert_eq!(meta.status, StatusCode::OK);
    assert!(
        !meta
            .headers
            .keys()
            .any(|name| name.as_str().contains("frobnicate"))
    );
    assert_eq!(status_and_code(&uncovered), denied("AccessDenied"));
    assert_eq!(
        message(&uncovered),
        "Invalid according to Policy: Extra input fields: frobnicate"
    );
}

// source: observed on AWS 2026-11-30 run 2 (500 InternalError: a signed form without its policy field)
// source: observed on AWS 2026-11-30 run 3 (500 InternalError: a signed form without its policy field)
// Deviation post-without-policy: Mucket answers 400 InvalidArgument there.
#[tokio::test]
async fn post_tampered_policy_is_rejected() {
    let t = case("post_tampered_policy_is_rejected").await;
    let bucket = t.fresh_bucket().await;
    let signed = || {
        base(&t, &bucket, "t/a")
            .signed(
                conds(json!([{"bucket": bucket}, ["starts-with", "$key", "t/"]])),
                soon(),
            )
            .file("f", None, &b"hello"[..])
    };
    let looser = BASE64.encode(
        json!({
            "expiration": "2100-01-01T00:00:00Z",
            "conditions": [["starts-with", "$key", ""]],
        })
        .to_string(),
    );
    let wrong_secret = Creds {
        access_key: t.access_key.clone(),
        secret_key: format!("{}x", t.secret_key),
        session_token: None,
    };
    let unknown = Creds {
        access_key: "mucketunknownpostkey".to_owned(),
        secret_key: "secret".to_owned(),
        session_token: None,
    };
    let unsigned_as = |creds: &Creds| {
        base(&t, &bucket, "t/a")
            .signed_as(
                creds,
                conds(json!([{"bucket": bucket}, ["starts-with", "$key", "t/"]])),
                soon(),
            )
            .file("f", None, &b"hello"[..])
    };
    let answers = [
        (
            "policy replaced",
            signed().set("policy", &looser).send().await,
            denied("SignatureDoesNotMatch"),
        ),
        (
            "signature zeroed",
            signed()
                .set("x-amz-signature", &"0".repeat(64))
                .send()
                .await,
            denied("SignatureDoesNotMatch"),
        ),
        (
            "wrong secret",
            unsigned_as(&wrong_secret).send().await,
            denied("SignatureDoesNotMatch"),
        ),
        (
            "unknown key",
            unsigned_as(&unknown).send().await,
            denied("InvalidAccessKeyId"),
        ),
        (
            "no signature",
            signed().remove("x-amz-signature").send().await,
            bad("InvalidArgument"),
        ),
        (
            "no policy",
            signed().remove("policy").send().await,
            if t.is_aws {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Some("InternalError".to_owned()),
                )
            } else {
                bad("InvalidArgument")
            },
        ),
    ];
    let stored = exists(&t, &bucket, "t/a").await;
    t.destroy_bucket(&bucket).await;

    for (what, resp, expected) in &answers {
        assert_eq!(&status_and_code(resp), expected, "{what}: {:?}", resp.body);
    }
    let no_policy = &answers[answers.len() - 1].1;
    let expected = if t.is_aws {
        "We encountered an internal error. Please try again."
    } else {
        "Bucket POST must contain a field named 'policy'.  If it is specified, please check the order of the fields."
    };
    assert_eq!(message(no_policy), expected);
    assert!(!stored);
}

#[tokio::test]
async fn post_content_length_range() {
    let t = case("post_content_length_range").await;
    let bucket = t.fresh_bucket().await;
    let upload = |key: &str, len: usize| {
        base(&t, &bucket, key)
            .signed(
                conds(json!([
                    {"bucket": bucket},
                    ["starts-with", "$key", "len/"],
                    ["content-length-range", 5, 10],
                ])),
                soon(),
            )
            .file("f", None, vec![b'x'; len])
            .send()
    };
    let five = upload("len/5", 5).await;
    let ten = upload("len/10", 10).await;
    let eleven = upload("len/11", 11).await;
    let four = upload("len/4", 4).await;
    let stored = (
        exists(&t, &bucket, "len/11").await,
        exists(&t, &bucket, "len/4").await,
    );
    t.destroy_bucket(&bucket).await;

    assert_eq!(five.status, StatusCode::NO_CONTENT, "{:?}", five.body);
    assert_eq!(ten.status, StatusCode::NO_CONTENT, "{:?}", ten.body);
    assert_eq!(status_and_code(&eleven), bad("EntityTooLarge"));
    assert_eq!(status_and_code(&four), bad("EntityTooSmall"));
    assert_eq!(stored, (false, false));
}

fn raw_form(key: Option<&str>, file: bool) -> String {
    let mut body = String::new();
    if let Some(key) = key {
        body.push_str(&format!(
            "--b0und4ry\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\n{key}\r\n"
        ));
    }
    if file {
        body.push_str(
            "--b0und4ry\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\nx\r\n",
        );
    }
    body.push_str("--b0und4ry--\r\n");
    body
}

async fn raw_post(t: &Target, path: &str, body: String) -> RawResponse {
    t.raw()
        .request(Method::POST, path)
        .header("content-type", "multipart/form-data; boundary=b0und4ry")
        .body(body)
        .unsigned()
        .send()
        .await
}

// source: observed on AWS 2026-11-30 run 2 (400 InvalidArgument: body with no part)
// unverified: the message for a body with no part; the answers to the rows after it; the exact code and message for one 21,000-byte field before the file (earlier runs passed a prefix check; asserted as AWS answered 250 fields of 100 bytes in run 7)
// unverified: whether AWS adds ArgumentName and ArgumentValue to these InvalidArgument answers (not recorded; Mucket sends Code and Message only)
#[tokio::test]
async fn post_malformed_requests() {
    let t = case("post_malformed_requests").await;
    let bucket = t.fresh_bucket().await;
    let no_key = t.post_form(&bucket).file("f", None, &b"x"[..]).send().await;
    let no_file = raw_post(&t, &format!("/{bucket}"), raw_form(Some("k"), false)).await;
    let junk = t
        .raw()
        .request(Method::POST, &format!("/{bucket}"))
        .header("content-type", "multipart/form-data; boundary=x")
        .body("junk")
        .unsigned()
        .send()
        .await;
    let too_large = base(&t, &bucket, "k")
        .field("x-ignore-pad", &"p".repeat(21_000))
        .file("f", None, &b"x"[..])
        .send()
        .await;
    let object_url = raw_post(&t, &format!("/{bucket}/k"), raw_form(Some("k"), true)).await;
    let short_name = base(&t, "ab", "k").file("f", None, &b"x"[..]).send().await;
    let no_bucket = base(&t, &random_bucket_name(), "k")
        .file("f", None, &b"x"[..])
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(status_and_code(&no_key), bad("InvalidArgument"));
    assert_eq!(
        message(&no_key),
        "Bucket POST must contain a field named 'key'.  If it is specified, please check the order of the fields."
    );
    assert_eq!(status_and_code(&no_file), bad("InvalidArgument"));
    assert_eq!(status_and_code(&junk), bad("InvalidArgument"));
    assert_eq!(
        status_and_code(&too_large),
        bad("MaxPostPreDataLengthExceeded"),
        "{:?}",
        too_large.body
    );
    assert_eq!(
        message(&too_large),
        "Your POST request fields preceeding the upload file was too large."
    );
    assert_eq!(
        status_and_code(&object_url),
        (
            StatusCode::METHOD_NOT_ALLOWED,
            Some("MethodNotAllowed".to_owned())
        )
    );
    assert_eq!(status_and_code(&short_name), bad("InvalidBucketName"));
    assert_eq!(
        status_and_code(&no_bucket),
        (StatusCode::NOT_FOUND, Some("NoSuchBucket".to_owned()))
    );
}

// source: observed on AWS 2026-11-30 run 2 (400 InvalidRequest: form with an Authorization header)
// source: observed on AWS 2026-11-30 run 3 (403 AccessDenied: an unsigned form posted to ?X-Amz-Security-Token=abc)
// unverified: the message; an Authorization header scoped to iam is refused the same way
#[tokio::test]
async fn post_with_request_credentials_is_refused() {
    let t = case("post_with_request_credentials_is_refused").await;
    let bucket = t.fresh_bucket().await;
    let with_header = covered(&t, &bucket, "c/a", &[])
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=AKIAX/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00",
        )
        .send()
        .await;
    let with_iam_header = covered(&t, &bucket, "c/c", &[])
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=AKIAX/20260101/us-east-1/iam/aws4_request, SignedHeaders=host, Signature=00",
        )
        .send()
        .await;
    let with_query = raw_post(
        &t,
        &format!("/{bucket}?X-Amz-Security-Token=abc"),
        raw_form(Some("c/b"), true),
    )
    .await;
    let stored = (
        exists(&t, &bucket, "c/a").await,
        exists(&t, &bucket, "c/b").await,
    );
    t.destroy_bucket(&bucket).await;

    assert_eq!(status_and_code(&with_header), bad("InvalidRequest"));
    assert_eq!(status_and_code(&with_query), denied("AccessDenied"));
    assert_eq!(status_and_code(&with_iam_header), bad("InvalidRequest"));
    assert_eq!(stored, (false, false));
}

#[tokio::test]
async fn post_fields_after_file_are_ignored() {
    let t = case("post_fields_after_file_are_ignored").await;
    let bucket = t.fresh_bucket().await;
    let resp = covered(&t, &bucket, "late", &[])
        .after_file("submit", "Upload")
        .after_file("x-amz-meta-late", "1")
        .send()
        .await;
    let meta = head(&t, &bucket, "late").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::NO_CONTENT, "{:?}", resp.body);
    assert_eq!(meta.status, StatusCode::OK);
    assert_eq!(meta.header("x-amz-meta-late"), None);
}

#[tokio::test]
async fn post_into_versioned_bucket() {
    let t = case("post_into_versioned_bucket").await;
    let bucket = versioned_bucket(&t).await;
    let one = covered(&t, &bucket, "v", &[]).send().await;
    let two = covered(&t, &bucket, "v", &[]).send().await;
    let versions = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(one.status, StatusCode::NO_CONTENT, "{:?}", one.body);
    assert_eq!(two.status, StatusCode::NO_CONTENT, "{:?}", two.body);
    let (v1, v2) = (
        one.header("x-amz-version-id").unwrap_or_default(),
        two.header("x-amz-version-id").unwrap_or_default(),
    );
    assert!(!v1.is_empty() && !v2.is_empty() && v1 != v2, "{v1} {v2}");
    assert_eq!(versions.len(), 2, "{versions:?}");
    let latest: Vec<&str> = versions
        .iter()
        .filter(|v| v.is_latest)
        .map(|v| v.version_id.as_str())
        .collect();
    assert_eq!(latest, [v2]);
    assert!(versions.iter().any(|v| v.version_id == v1 && !v.is_latest));
}

// Observation only: the documented checksum-value precedence does not cover this form.
#[tokio::test]
async fn post_checksum_selector_only_probe() {
    let t = case("post_checksum_selector_only_probe").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let control = covered(
        &t,
        &bucket,
        "with-value",
        &[
            ("x-amz-checksum-algorithm", "CRC32"),
            ("x-amz-checksum-crc32", HELLO_CRC32),
        ],
    )
    .send()
    .await;
    let reply = covered(
        &t,
        &bucket,
        "selector-only",
        &[("x-amz-checksum-algorithm", "CRC32")],
    )
    .send()
    .await;
    let written = exists(&t, &bucket, "selector-only").await;
    t.destroy_bucket(&bucket).await;
    assert_eq!(
        control.status,
        StatusCode::NO_CONTENT,
        "{}",
        control.probe()
    );
    eprintln!(
        "AWS-PROBE: selector-only POST: {}; stored={written}",
        reply.probe()
    );
}

// source: observed on AWS 2026-11-30 run 2 (204: x-amz-checksum-algorithm SHA256 with a correct x-amz-checksum-crc32)
// unverified: the supplied CRC32 is still verified, stored and returned, and no SHA-256 is
#[tokio::test]
async fn post_checksum_mismatch_is_bad_digest() {
    let t = case("post_checksum_mismatch_is_bad_digest").await;
    let bucket = t.fresh_bucket().await;
    let crc32 = covered(
        &t,
        &bucket,
        "c/ok",
        &[
            ("x-amz-checksum-algorithm", "CRC32"),
            ("x-amz-checksum-crc32", HELLO_CRC32),
        ],
    )
    .send()
    .await;
    let wrong = covered(
        &t,
        &bucket,
        "c/wrong",
        &[
            ("x-amz-checksum-algorithm", "CRC32"),
            ("x-amz-checksum-crc32", "AAAAAA=="),
        ],
    )
    .send()
    .await;
    let other_md5 = BASE64.encode(Md5::digest(b"other"));
    let md5 = covered(&t, &bucket, "c/md5", &[("content-md5", &other_md5)])
        .send()
        .await;
    let mismatch = covered(
        &t,
        &bucket,
        "c/algo",
        &[
            ("x-amz-checksum-algorithm", "SHA256"),
            ("x-amz-checksum-crc32", HELLO_CRC32),
        ],
    )
    .send()
    .await;
    let mismatch_wrong = covered(
        &t,
        &bucket,
        "c/algo-wrong",
        &[
            ("x-amz-checksum-algorithm", "SHA256"),
            ("x-amz-checksum-crc32", "AAAAAA=="),
        ],
    )
    .send()
    .await;
    let kept = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/c/algo"))
        .header("x-amz-checksum-mode", "ENABLED")
        .send()
        .await;
    let stored = (
        exists(&t, &bucket, "c/wrong").await,
        exists(&t, &bucket, "c/md5").await,
        exists(&t, &bucket, "c/algo-wrong").await,
    );
    t.destroy_bucket(&bucket).await;

    assert_eq!(crc32.status, StatusCode::NO_CONTENT, "{:?}", crc32.body);
    assert_eq!(crc32.header("x-amz-checksum-crc32"), Some(HELLO_CRC32));
    assert_eq!(status_and_code(&wrong), bad("BadDigest"));
    assert_eq!(status_and_code(&md5), bad("BadDigest"));
    assert_eq!(
        mismatch.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        mismatch.body
    );
    assert!(mismatch.body.is_empty());
    assert_eq!(mismatch.header("x-amz-checksum-crc32"), Some(HELLO_CRC32));
    assert_eq!(mismatch.header("x-amz-checksum-sha256"), None);
    assert_eq!(kept.status, StatusCode::OK);
    assert_eq!(kept.header("x-amz-checksum-crc32"), Some(HELLO_CRC32));
    assert_eq!(kept.header("x-amz-checksum-sha256"), None);
    assert_eq!(status_and_code(&mismatch_wrong), bad("BadDigest"));
    assert_eq!(stored, (false, false, false));
}

#[tokio::test]
async fn post_object_fields() {
    let t = case("post_object_fields").await;
    let bucket = t.fresh_bucket().await;
    let tagging = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";
    let resp = covered(
        &t,
        &bucket,
        "f/a",
        &[
            ("x-amz-storage-class", "STANDARD_IA"),
            ("tagging", tagging),
            ("x-amz-website-redirect-location", "/x"),
            ("cache-control", "max-age=60"),
            ("content-language", "en"),
            ("x-amz-server-side-encryption", "AES256"),
            ("acl", "private"),
        ],
    )
    .send()
    .await;
    let meta = head(&t, &bucket, "f/a").await;
    let tags = t
        .client
        .get_object_tagging()
        .bucket(&bucket)
        .key("f/a")
        .send()
        .await
        .unwrap();
    let tags: Vec<(String, String)> = tags
        .tag_set()
        .iter()
        .map(|tag| (tag.key().to_owned(), tag.value().to_owned()))
        .collect();
    let class = covered(&t, &bucket, "f/b", &[("x-amz-storage-class", "NOPE")])
        .send()
        .await;
    let redirect = covered(
        &t,
        &bucket,
        "f/c",
        &[("x-amz-website-redirect-location", "x")],
    )
    .send()
    .await;
    let bad_tagging = covered(&t, &bucket, "f/d", &[("tagging", "<bad")])
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::NO_CONTENT, "{:?}", resp.body);
    assert_eq!(meta.header("x-amz-storage-class"), Some("STANDARD_IA"));
    assert_eq!(meta.header("cache-control"), Some("max-age=60"));
    assert_eq!(meta.header("content-language"), Some("en"));
    assert_eq!(meta.header("x-amz-website-redirect-location"), Some("/x"));
    assert_eq!(meta.header("x-amz-server-side-encryption"), Some("AES256"));
    assert_eq!(tags, [("a".to_owned(), "1".to_owned())]);
    assert_eq!(status_and_code(&class), bad("InvalidStorageClass"));
    assert_eq!(status_and_code(&redirect), bad("InvalidRedirectLocation"));
    assert_eq!(status_and_code(&bad_tagging), bad("MalformedXML"));
}

#[tokio::test]
async fn post_is_authorized_as_put_object() {
    let t = case("post_is_authorized_as_put_object").await;
    let bucket = t.fresh_bucket().await;
    let put_up = format!(
        r#"{{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::{bucket}/up/*"}}"#
    );
    let u1 = t.user_with_policy(Some(&put_up)).await;
    let u2 = t.fresh_user().await;
    let tagger = t
        .user_with_policy(Some(&format!(
            r#"{{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging"],"Resource":"arn:aws:s3:::{bucket}/up/*"}}"#
        )))
        .await;
    let form = |creds: &Creds, key: &str, tagging: bool| {
        let mut conditions = vec![json!({"bucket": bucket}), json!({"key": key})];
        let mut form = base(&t, &bucket, key);
        if tagging {
            let xml = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";
            conditions.push(json!({"tagging": xml}));
            form = form.field("tagging", xml);
        }
        form.signed_as(creds, Value::Array(conditions), soon())
            .file("f", None, &b"hello"[..])
    };
    let allowed = settle_post(
        &t,
        || form(&u1.creds, "up/a", false),
        is(StatusCode::NO_CONTENT),
    )
    .await;
    let other_key = form(&u1.creds, "other/a", false).send().await;
    let no_policy = form(&u2.creds, "up/a", false).send().await;
    let untagged_only = form(&u1.creds, "up/t", true).send().await;
    let tagged = settle_post(
        &t,
        || form(&tagger.creds, "up/t", true),
        is(StatusCode::NO_CONTENT),
    )
    .await;
    put_bucket_policy(
        &t,
        &bucket,
        &format!(
            r#"{{"Effect":"Deny","Principal":{{"AWS":"{}"}},"Action":"s3:PutObject","Resource":"arn:aws:s3:::{bucket}/*"}}"#,
            t.user_arn(&u1.name)
        ),
    )
    .await;
    let bucket_deny = settle_post_change(
        &t,
        || form(&u1.creds, "up/b", false),
        is(StatusCode::FORBIDDEN),
    )
    .await;
    let stored = (
        exists(&t, &bucket, "other/a").await,
        exists(&t, &bucket, "up/b").await,
    );
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&u1.name).await;
    t.destroy_user(&u2.name).await;
    t.destroy_user(&tagger.name).await;

    assert_eq!(allowed.status, StatusCode::NO_CONTENT, "{:?}", allowed.body);
    assert_eq!(status_and_code(&other_key), denied("AccessDenied"));
    assert_eq!(status_and_code(&no_policy), denied("AccessDenied"));
    assert_eq!(status_and_code(&untagged_only), denied("AccessDenied"));
    assert_eq!(tagged.status, StatusCode::NO_CONTENT, "{:?}", tagged.body);
    assert_eq!(status_and_code(&bucket_deny), denied("AccessDenied"));
    assert_eq!(stored, (false, false));
}

// source: observed on AWS 2026-11-30 run 2 (403 InvalidAccessKeyId: session A's signature with session B's token)
// unverified: an expired session's form answers 400 ExpiredToken
#[tokio::test]
async fn post_with_temporary_credentials() {
    let t = case("post_with_temporary_credentials").await;
    let bucket = t.fresh_bucket().await;
    let user = t
        .user_with_policy(Some(&format!(
            r#"{{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::{bucket}/*"}}"#
        )))
        .await;
    let session = t.session_token(&user.creds).await;
    let other = t.session_token(&user.creds).await;
    let form = |key: &str| {
        base(&t, &bucket, key)
            .signed_as(
                &session,
                conds(json!([{"bucket": bucket}, ["starts-with", "$key", "s/"]])),
                soon(),
            )
            .file("f", None, &b"hello"[..])
    };
    let with_token = settle_post(&t, || form("s/a"), is(StatusCode::NO_CONTENT)).await;
    let without = form("s/b").remove("x-amz-security-token").send().await;
    let replaced = form("s/c")
        .set(
            "x-amz-security-token",
            other.session_token.as_deref().unwrap_or_default(),
        )
        .send()
        .await;
    let expired = if t.expire_session(&session).await {
        Some(form("s/d").send().await)
    } else {
        None
    };
    let stored = (
        exists(&t, &bucket, "s/b").await,
        exists(&t, &bucket, "s/c").await,
        exists(&t, &bucket, "s/d").await,
    );
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    assert_eq!(
        with_token.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        with_token.body
    );
    assert_eq!(status_and_code(&without), denied("InvalidAccessKeyId"));
    assert_eq!(status_and_code(&replaced), denied("InvalidAccessKeyId"));
    if let Some(expired) = expired {
        assert_eq!(status_and_code(&expired), bad("ExpiredToken"));
    }
    assert_eq!(stored, (false, false, false));
}

#[tokio::test]
async fn anonymous_post_needs_public_policy() {
    let t = case("anonymous_post_needs_public_policy").await;
    let bucket = t.fresh_bucket().await;
    let anonymous = |key: &str| {
        base(&t, &bucket, key)
            .field("submit", "Upload")
            .file("f", None, &b"hello"[..])
    };
    let before = anonymous("pub/a").send().await;
    let before_stored = exists(&t, &bucket, "pub/a").await;
    t.allow_public_policies(&bucket).await;
    put_bucket_policy(
        &t,
        &bucket,
        &format!(
            r#"{{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::{bucket}/pub/*"}}"#
        ),
    )
    .await;
    let public = settle_post(&t, || anonymous("pub/a"), is(StatusCode::NO_CONTENT)).await;
    let private = anonymous("priv/a").send().await;
    t.client
        .put_public_access_block()
        .bucket(&bucket)
        .public_access_block_configuration(
            PublicAccessBlockConfiguration::builder()
                .restrict_public_buckets(true)
                .build(),
        )
        .send()
        .await
        .unwrap();
    let restricted = settle_post(&t, || anonymous("pub/b"), is(StatusCode::FORBIDDEN)).await;
    let stored = (
        exists(&t, &bucket, "priv/a").await,
        exists(&t, &bucket, "pub/b").await,
    );
    t.destroy_bucket(&bucket).await;

    assert_eq!(status_and_code(&before), denied("AccessDenied"));
    assert!(!before_stored);
    assert_eq!(public.status, StatusCode::NO_CONTENT, "{:?}", public.body);
    assert_eq!(status_and_code(&private), denied("AccessDenied"));
    assert_eq!(status_and_code(&restricted), denied("AccessDenied"));
    assert_eq!(stored, (false, false));
}

#[tokio::test]
async fn post_unsupported_fields_are_501() {
    let t = case("post_unsupported_fields_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut answers = Vec::new();
    for (i, field) in [
        ("x-amz-server-side-encryption", "aws:kms"),
        ("x-amz-server-side-encryption-aws-kms-key-id", "k"),
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-checksum-md5", "XUFAKrxLKna5cZ2REBfFkg=="),
        ("if-none-match", "*"),
        ("AWSAccessKeyId", "AKIAX"),
    ]
    .into_iter()
    .enumerate()
    {
        let key = format!("n/{i}");
        let resp = covered(&t, &bucket, &key, &[field]).send().await;
        answers.push((field, resp, exists(&t, &bucket, &key).await));
    }
    t.destroy_bucket(&bucket).await;

    for (field, resp, stored) in answers {
        assert_eq!(
            status_and_code(&resp),
            (
                StatusCode::NOT_IMPLEMENTED,
                Some("NotImplemented".to_owned())
            ),
            "{field:?}"
        );
        assert!(!stored, "{field:?}");
    }
}

#[tokio::test]
async fn post_response_gets_cors_headers() {
    let t = case("post_response_gets_cors_headers").await;
    let bucket = t.fresh_bucket().await;
    let config = CorsConfiguration::builder()
        .cors_rules(
            CorsRule::builder()
                .allowed_origins("https://app.example")
                .allowed_methods("POST")
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    t.eventually("PutBucketCors", || {
        t.client
            .put_bucket_cors()
            .bucket(&bucket)
            .cors_configuration(config.clone())
            .send()
    })
    .await;
    let ok = settle_post(
        &t,
        || covered(&t, &bucket, "cors/a", &[]).header("origin", "https://app.example"),
        |r| r.header("access-control-allow-origin").is_some(),
    )
    .await;
    let failed = base(&t, &bucket, "cors/b")
        .header("origin", "https://app.example")
        .signed(
            conds(json!([{"bucket": bucket}, {"key": "cors/b"}])),
            SystemTime::now() - Duration::from_secs(60),
        )
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(ok.status, StatusCode::NO_CONTENT, "{:?}", ok.body);
    assert_eq!(
        ok.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert_eq!(status_and_code(&failed), denied("AccessDenied"));
    assert_eq!(
        failed.header("access-control-allow-origin"),
        Some("https://app.example")
    );
}

async fn form_data_create_upload(t: &Target, bucket: &str) -> RawResponse {
    t.raw()
        .request(Method::POST, &format!("/{bucket}/k?uploads"))
        .header("content-type", "multipart/form-data; boundary=b")
        .send()
        .await
}

#[tokio::test]
async fn form_data_post_to_object_url() {
    let t = case("form_data_post_to_object_url").await;
    let bucket = t.fresh_bucket().await;
    let resp = form_data_create_upload(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::OK, "{:?}", resp.body);
}

// source: observed on AWS 2026-12-07 (run 11): a signed multipart/form-data POST /<bucket>?delete is DeleteObjects, 400 InvalidRequest "Missing required header for this request: Content-MD5 OR x-amz-checksum-*"
// unverified: a form POST to a bucket with ?metadataConfiguration or ?metadataTable is routed as that operation too (only ?delete observed); the integrity-header check runs for every caller, anonymous included, after authorization and the bucket lookup (NoSuchBucket) and before the anonymous budget and the body; its message is also what PutBucketTagging, PutBucketCors and the other operations that require Content-MD5 answer without one (only DeleteObjects observed)
#[tokio::test]
async fn form_data_post_to_bucket_query_is_delete_objects() {
    let t = case("form_data_post_to_bucket_query_is_delete_objects").await;
    let bucket = t.fresh_bucket().await;
    let bucket_query = t
        .raw()
        .request(Method::POST, &format!("/{bucket}?delete"))
        .header("content-type", "multipart/form-data; boundary=b")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(status_and_code(&bucket_query), bad("InvalidRequest"));
    assert_eq!(
        message(&bucket_query),
        "Missing required header for this request: Content-MD5 OR x-amz-checksum-*"
    );
}

// source: observed on AWS 2026-11-30 run 2 (204: POST with x-amz-expected-bucket-owner of another account)
// unverified: the object of the mismatched POST is stored
#[tokio::test]
async fn post_expected_bucket_owner() {
    let t = case("post_expected_bucket_owner").await;
    let bucket = t.fresh_bucket().await;
    let wrong = covered(&t, &bucket, "o/a", &[])
        .header("x-amz-expected-bucket-owner", "000000000000")
        .send()
        .await;
    let right = covered(&t, &bucket, "o/b", &[])
        .header("x-amz-expected-bucket-owner", &t.account_id)
        .send()
        .await;
    let stored = exists(&t, &bucket, "o/a").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(wrong.status, StatusCode::NO_CONTENT, "{:?}", wrong.body);
    assert_eq!(right.status, StatusCode::NO_CONTENT, "{:?}", right.body);
    assert!(stored);
}

#[tokio::test]
async fn post_content_type_from_field_only() {
    let t = case("post_content_type_from_field_only").await;
    let bucket = t.fresh_bucket().await;
    let without = covered(&t, &bucket, "ct/a", &[])
        .file("a.html", Some("text/html"), &b"<p>"[..])
        .send()
        .await;
    let without_head = head(&t, &bucket, "ct/a").await;
    let with = covered(&t, &bucket, "ct/b", &[("Content-Type", "text/plain")])
        .file("b.html", Some("text/html"), &b"<p>"[..])
        .send()
        .await;
    let with_head = head(&t, &bucket, "ct/b").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(without.status, StatusCode::NO_CONTENT, "{:?}", without.body);
    assert_eq!(
        without_head.header("content-type"),
        Some("binary/octet-stream")
    );
    assert_eq!(with.status, StatusCode::NO_CONTENT, "{:?}", with.body);
    assert_eq!(with_head.header("content-type"), Some("text/plain"));
}

// source: observed on AWS 2026-11-30 run 3 (204: a Content-Type field of "text/plain\r\nx: y")
// source: observed on AWS 2026-12-02 run 5 (204: a Content-Type field of "text/plain\r\nx: y", a 3rd time)
// source: observed on AWS 2026-12-02 run 6 (204 and stored with Content-Type "text/plain  x: y": a Content-Type field of "text/plain\r\nx: y"; 204 and stored: a metadata field named "x-amz-meta-a b(é)" or "x-amz-meta-", x-amz-meta-m "a\r\nb", cache-control "a\0b", content-disposition "é", content-encoding "\x01", content-language "e\x7fn", expires "zz\n", x-amz-website-redirect-location "/a\0"; 400 InvalidDigest "The Content-MD5 you specified was invalid.": content-md5 "é"; 400 InvalidRequest "Value for x-amz-checksum-crc32 header is invalid.": x-amz-checksum-crc32 "AAAA\r\n"; 400 without an error code: x-amz-storage-class "STANDARD\x01"; none of the refused ones stored)
// source: observed on AWS 2026-12-07 (run 11) (HEAD after the 9 fields AWS accepts and Mucket refuses: x-amz-meta-m "a  b", cache-control "a b", content-language "e n", expires "zz", x-amz-website-redirect-location "/a", content-encoding "", content-disposition the raw byte 0xE9, content-type "text/plain  x: y"; the two invalid metadata names absent, with x-amz-missing-meta "1")
// unverified: AWS's error code for an x-amz-storage-class field holding a control byte (its 400 had no parsable code; Mucket answers 400 InvalidArgument "Invalid value for POST form field x-amz-storage-class"); whether AWS checks a policy condition on Content-Type against the field as sent or with CR and LF replaced (Mucket checks it as sent and replaces them after)
#[tokio::test]
async fn post_unrenderable_fields_are_refused() {
    let t = case("post_unrenderable_fields_are_refused").await;
    let bucket = t.fresh_bucket().await;
    let mut answers = Vec::new();
    for (i, (name, value)) in [
        ("Content-Type", "text/plain\r\nx: y"),
        ("x-amz-meta-a b(\u{e9})", "v"),
        ("x-amz-meta-", "v"),
        ("x-amz-meta-m", "a\r\nb"),
        ("cache-control", "a\0b"),
        ("content-disposition", "\u{e9}"),
        ("content-encoding", "\u{1}"),
        ("content-language", "e\u{7f}n"),
        ("expires", "zz\n"),
        ("x-amz-storage-class", "STANDARD\u{1}"),
        ("x-amz-checksum-crc32", "AAAA\r\n"),
        ("content-md5", "\u{e9}"),
        ("x-amz-website-redirect-location", "/a\u{0}"),
    ]
    .into_iter()
    .enumerate()
    {
        let key = format!("h/{i}");
        let resp = covered(&t, &bucket, &key, &[(name, value)]).send().await;
        let stored = head(&t, &bucket, &key).await;
        answers.push((name, value, resp, stored));
    }
    t.destroy_bucket(&bucket).await;

    if t.is_aws {
        for (name, value, resp, stored) in &answers {
            let headers: Vec<String> = stored
                .headers
                .iter()
                .map(|(n, v)| format!("{n}: {v:?}"))
                .collect();
            eprintln!(
                "AWS-PROBE: POST field {name:?} = {value:?}: {} {:?} {:?}; HEAD {} {headers:?}",
                resp.status,
                resp.error_code(),
                resp.error_field("Message"),
                stored.status,
            );
        }
    }
    for (name, _, resp, stored) in answers {
        let refused = |code: &str, text: &str| {
            assert_eq!(status_and_code(&resp), bad(code), "{name:?}");
            assert_eq!(message(&resp), text, "{name:?}");
            assert_eq!(stored.status, StatusCode::NOT_FOUND, "{name:?}");
        };
        match name {
            "Content-Type" => {
                assert_eq!(
                    resp.status,
                    StatusCode::NO_CONTENT,
                    "{name:?}: {:?}",
                    resp.body
                );
                assert_eq!(stored.status, StatusCode::OK, "{name:?}");
                assert_eq!(stored.header("content-type"), Some("text/plain  x: y"));
            }
            "content-md5" => refused(
                "InvalidDigest",
                "The Content-MD5 you specified was invalid.",
            ),
            "x-amz-checksum-crc32" => refused(
                "InvalidRequest",
                "Value for x-amz-checksum-crc32 header is invalid.",
            ),
            "x-amz-storage-class" if t.is_aws => {
                assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{name:?}");
                assert_eq!(stored.status, StatusCode::NOT_FOUND, "{name:?}");
            }
            _ if t.is_aws => {
                assert_eq!(
                    resp.status,
                    StatusCode::NO_CONTENT,
                    "{name:?}: {:?}",
                    resp.body
                );
                assert_eq!(stored.status, StatusCode::OK, "{name:?}");
            }
            _ => refused(
                "InvalidArgument",
                &format!(
                    "Invalid value for POST form field {}",
                    name.to_ascii_lowercase()
                ),
            ),
        }
    }
}

#[tokio::test]
async fn multipart_content_types_reach_s3() {
    let t = case("multipart_content_types_reach_s3").await;
    let bucket = t.fresh_bucket().await;
    let mut types = Vec::new();
    for (key, content_type) in [
        ("m/mixed", "multipart/mixed; boundary=zz"),
        ("m/related", "multipart/related; type=\"text/xml\""),
    ] {
        let upload = t
            .client
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .content_type(content_type)
            .send()
            .await
            .unwrap();
        let upload_id = upload.upload_id().unwrap().to_owned();
        let part = t
            .client
            .upload_part()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .part_number(1)
            .body(aws_sdk_s3::primitives::ByteStream::from_static(b"part"))
            .send()
            .await
            .unwrap();
        t.client
            .complete_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(
                aws_sdk_s3::types::CompletedMultipartUpload::builder()
                    .parts(
                        aws_sdk_s3::types::CompletedPart::builder()
                            .part_number(1)
                            .e_tag(part.e_tag().unwrap())
                            .build(),
                    )
                    .build(),
            )
            .send()
            .await
            .unwrap();
        let stored = head(&t, &bucket, key).await;
        types.push((
            content_type,
            stored.header("content-type").map(str::to_owned),
        ));
    }
    let delete = "<Delete><Object><Key>m/mixed</Key></Object></Delete>";
    let deleted = t
        .raw()
        .request(Method::POST, &format!("/{bucket}?delete"))
        .header("content-type", "multipart/mixed; boundary=zz")
        .header(
            "content-md5",
            &BASE64.encode(Md5::digest(delete.as_bytes())),
        )
        .body(delete)
        .send()
        .await;
    let left = exists(&t, &bucket, "m/mixed").await;
    t.destroy_bucket(&bucket).await;

    for (content_type, stored) in types {
        assert_eq!(stored.as_deref(), Some(content_type));
    }
    assert_eq!(deleted.status, StatusCode::OK, "{:?}", deleted.body);
    assert!(!left);
}

// unverified: a bucket field naming another bucket under a policy that passes is 400 InvalidArgument
// source: observed on AWS 2026-11-30 run 2 (400 InvalidArgument: the region 'eu-west-3' is wrong; expecting 'us-east-1')
// source: observed on AWS 2026-11-30 run 3 (403 AccessDenied: an unsigned form whose only signing field is x-amz-security-token)
// source: observed on AWS 2026-12-01 run 4 (400 InvalidArgument: a form whose only signing field is x-amz-date; 403 AccessDenied "Policy Condition failed: ["eq", "$bucket", "some-other-bucket"]": a bucket field naming another bucket, so $bucket is the request's bucket and the policy is checked first)
// source: observed on AWS 2026-12-02 run 5 (403 SignatureDoesNotMatch: an uppercase-hex x-amz-signature; every malformed signing-field row answered as asserted)
#[tokio::test]
async fn post_signing_field_checks() {
    let t = case("post_signing_field_checks").await;
    let bucket = t.fresh_bucket().await;
    let signed = || {
        base(&t, &bucket, "g/a")
            .signed(conds(json!([{"bucket": bucket}, {"key": "g/a"}])), soon())
            .file("f", None, &b"hello"[..])
    };
    let credential = |part: usize, value: &str| {
        let form = signed();
        let mut parts: Vec<String> = form
            .value("x-amz-credential")
            .unwrap()
            .split('/')
            .map(str::to_owned)
            .collect();
        parts[part] = value.to_owned();
        form.set("x-amz-credential", &parts.join("/"))
    };
    let other_region = if t.region == "eu-west-3" {
        "us-west-2"
    } else {
        "eu-west-3"
    };
    let other_day = {
        let date = signed().value("x-amz-date").unwrap();
        let year: u32 = date[..4].parse().unwrap();
        credential(1, &format!("{}{}", year - 1, &date[4..8]))
    };
    let uppercase = {
        let form = signed();
        let signature = form.value("x-amz-signature").unwrap().to_ascii_uppercase();
        form.set("x-amz-signature", &signature)
    };
    let wrong_region = credential(2, other_region);
    let wrong_credential = wrong_region.value("x-amz-credential").unwrap();
    let wrong_region = wrong_region.send().await;
    let anonymous_with = |name: &str, value: &str| {
        base(&t, &bucket, "g/a")
            .field(name, value)
            .file("f", None, &b"hello"[..])
    };
    let answers = vec![
        (
            "service iam",
            credential(3, "iam").send().await,
            bad("InvalidArgument"),
        ),
        (
            "service sts",
            credential(3, "sts").send().await,
            bad("InvalidArgument"),
        ),
        (
            "service xyz",
            credential(3, "xyz").send().await,
            bad("InvalidArgument"),
        ),
        (
            "date",
            other_day.send().await,
            denied("SignatureDoesNotMatch"),
        ),
        (
            "algorithm",
            signed()
                .set("x-amz-algorithm", "AWS4-HMAC-SHA512")
                .send()
                .await,
            bad("InvalidArgument"),
        ),
        (
            "uppercase signature",
            uppercase.send().await,
            denied("SignatureDoesNotMatch"),
        ),
        (
            "only a token",
            anonymous_with("x-amz-security-token", "abc").send().await,
            denied("AccessDenied"),
        ),
        (
            "only a date",
            anonymous_with("x-amz-date", "20260101T000000Z")
                .send()
                .await,
            bad("InvalidArgument"),
        ),
        (
            "bucket field",
            base(&t, &bucket, "g/a")
                .field("bucket", "some-other-bucket")
                .signed(
                    conds(json!([
                        {"bucket": bucket},
                        {"key": "g/a"},
                        {"bucket": "some-other-bucket"},
                    ])),
                    soon(),
                )
                .file("f", None, &b"hello"[..])
                .send()
                .await,
            denied("AccessDenied"),
        ),
    ];
    let stored = exists(&t, &bucket, "g/a").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        status_and_code(&wrong_region),
        bad("InvalidArgument"),
        "{:?}",
        wrong_region.body
    );
    assert_eq!(
        message(&wrong_region),
        format!(
            "the region '{other_region}' is wrong; expecting '{}'",
            t.region
        )
    );
    let detail = |name: &str| wrong_region.error_field(name);
    assert_eq!(detail("ArgumentName").as_deref(), Some("X-Amz-Credential"));
    assert_eq!(detail("ArgumentValue"), Some(wrong_credential));
    assert_eq!(detail("Region").as_deref(), Some(t.region.as_str()));
    for (what, resp, expected) in &answers {
        assert_eq!(&status_and_code(resp), expected, "{what}: {:?}", resp.body);
    }
    let bucket_field = answers
        .iter()
        .find(|(what, ..)| *what == "bucket field")
        .map(|(_, resp, _)| message(resp));
    assert_eq!(
        bucket_field.as_deref(),
        Some(
            r#"Invalid according to Policy: Policy Condition failed: ["eq", "$bucket", "some-other-bucket"]"#
        )
    );
    assert!(!stored);
}

// source: observed on AWS 2026-11-30 run 2 (400 InvalidArgument: POST only supports one key parameter per request.)
// unverified: nothing is stored for two keys; a repeated policy or x-amz-signature field is joined with a comma and no longer matches (403 SignatureDoesNotMatch)
#[tokio::test]
async fn post_duplicated_fields() {
    let t = case("post_duplicated_fields").await;
    let bucket = t.fresh_bucket().await;
    let signed = |keys: &[&str]| {
        let mut form = t.post_form(&bucket);
        for key in keys {
            form = form.field("key", key);
        }
        form.signed(
            conds(json!([{"bucket": bucket}, ["starts-with", "$key", "d"]])),
            soon(),
        )
        .file("f", None, &b"hello"[..])
    };
    let keys = signed(&["d1", "d2"]).send().await;
    let stored = (
        exists(&t, &bucket, "d1").await,
        exists(&t, &bucket, "d2").await,
        exists(&t, &bucket, "d1,d2").await,
    );
    let policy = {
        let form = signed(&["d1"]);
        let value = form.value("policy").unwrap();
        form.field("policy", &value).send().await
    };
    let signature = {
        let form = signed(&["d1"]);
        let value = form.value("x-amz-signature").unwrap();
        form.field("x-amz-signature", &value).send().await
    };
    t.destroy_bucket(&bucket).await;

    assert_eq!(status_and_code(&keys), bad("InvalidArgument"));
    assert_eq!(
        message(&keys),
        "POST only supports one key parameter per request."
    );
    assert_eq!(keys.error_field("ArgumentName").as_deref(), Some("key"));
    assert_eq!(keys.error_field("ArgumentValue").as_deref(), Some("2"));
    assert_eq!(stored, (false, false, false));
    assert_eq!(status_and_code(&policy), denied("SignatureDoesNotMatch"));
    assert_eq!(status_and_code(&signature), denied("SignatureDoesNotMatch"));
}

// unverified: nothing is stored
// source: observed on AWS 2026-11-30 run 2 (403 AccessDenied: Invalid according to Policy: Extra input fields: bucket)
#[tokio::test]
async fn post_policy_replay_across_buckets() {
    let t = case("post_policy_replay_across_buckets").await;
    let first = t.fresh_bucket().await;
    let second = t.fresh_bucket().await;
    let with_condition = base(&t, &second, "r/a")
        .signed(conds(json!([{"bucket": first}, {"key": "r/a"}])), soon())
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    let without_condition = base(&t, &second, "r/b")
        .signed(conds(json!([{"key": "r/b"}])), soon())
        .file("f", None, &b"hello"[..])
        .send()
        .await;
    let stored = (
        exists(&t, &second, "r/a").await,
        exists(&t, &second, "r/b").await,
    );
    t.destroy_bucket(&first).await;
    t.destroy_bucket(&second).await;

    assert_eq!(status_and_code(&with_condition), denied("AccessDenied"));
    assert!(
        message(&with_condition)
            .starts_with("Invalid according to Policy: Policy Condition failed"),
        "{}",
        message(&with_condition)
    );
    assert_eq!(status_and_code(&without_condition), denied("AccessDenied"));
    assert_eq!(
        message(&without_condition),
        "Invalid according to Policy: Extra input fields: bucket"
    );
    assert_eq!(stored, (false, false));
}

#[tokio::test]
async fn user_metadata_is_limited_to_2_kb() {
    let t = case("user_metadata_is_limited_to_2_kb").await;
    let bucket = t.fresh_bucket().await;
    let (a, under, over) = ("a".repeat(1000), "b".repeat(1045), "b".repeat(1046));
    let put = |key: &'static str, bb: &str| {
        t.raw()
            .request(Method::PUT, &format!("/{bucket}/{key}"))
            .header("x-amz-meta-a", &a)
            .header("x-amz-meta-bb", bb)
            .body("x")
            .send()
    };
    let put_under = put("put/under", &under).await;
    let put_over = put("put/over", &over).await;
    let post = |key: &str, bb: &str| {
        covered(
            &t,
            &bucket,
            key,
            &[("x-amz-meta-a", &a), ("x-amz-meta-bb", bb)],
        )
        .send()
    };
    let post_under = post("post/under", &under).await;
    let post_over = post("post/over", &over).await;
    let stored = (
        exists(&t, &bucket, "put/over").await,
        exists(&t, &bucket, "post/over").await,
    );
    t.destroy_bucket(&bucket).await;

    assert_eq!(put_under.status, StatusCode::OK, "{:?}", put_under.body);
    assert_eq!(status_and_code(&put_over), bad("MetadataTooLarge"));
    assert_eq!(
        post_under.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        post_under.body
    );
    assert_eq!(status_and_code(&post_over), bad("MetadataTooLarge"));
    assert_eq!(stored, (false, false));
}

/// A form whose parts before the file carry 9,000 bytes of field names and values but 30,000
/// bytes of part headers: over the bytes read before the file, not over the field bytes.
fn header_padded_form(key: &str) -> String {
    let mut body =
        format!("--b0und4ry\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\n{key}\r\n");
    for i in 0..5 {
        body.push_str(&format!(
            "--b0und4ry\r\nContent-Disposition: form-data; name=\"x-ignore-{i}\"\r\n\
             X-Pad: {}\r\n\r\n{}\r\n",
            "p".repeat(6_000),
            "v".repeat(1_800)
        ));
    }
    body.push_str(&raw_form(None, true));
    body
}

/// `header_padded_form` with a single 10-byte `X-Pad` part header: parsed, then refused to the
/// anonymous caller like any form.
fn one_pad_form(key: &str) -> String {
    let mut body =
        format!("--b0und4ry\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\n{key}\r\n");
    body.push_str(
        "--b0und4ry\r\nContent-Disposition: form-data; name=\"x-ignore-0\"\r\nX-Pad: pppppppppp\r\n\r\nv\r\n",
    );
    body.push_str(&raw_form(None, true));
    body
}

/// 250 `x-ignore-*` fields of 100 bytes before the file: Σ(fields) ≈ 28 KB, framing ≈ 14 KB. Mucket's
/// 28,672-byte pre-file budget trips before Σ(fields) reaches 20,480; with no extra part header
/// it answers as for the fields.
fn many_fields_form(key: &str) -> String {
    let mut body =
        format!("--b0und4ry\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\n{key}\r\n");
    for i in 0..250 {
        body.push_str(&format!(
            "--b0und4ry\r\nContent-Disposition: form-data; name=\"x-ignore-{i}\"\r\n\r\n{}\r\n",
            "v".repeat(100)
        ));
    }
    body.push_str(&raw_form(None, true));
    body
}

// source: observed on AWS 2026-11-30 run 3 (400 MalformedPOSTRequest: a form with 30,000 bytes of part headers before the file)
// source: observed on AWS 2026-12-02 run 5 (400 MalformedPOSTRequest: 30,000 bytes of X-Pad part headers before the file, a 3rd time)
// source: observed on AWS 2026-12-02 run 6 (403 AccessDenied, not stored: an anonymous POST with one 10-byte X-Pad part header before the file)
// source: observed on AWS 2026-12-02 run 7 (400 MaxPostPreDataLengthExceeded "Your POST request fields preceeding the upload file was too large.", not stored: an anonymous POST with 250 x-ignore fields of 100 bytes before the file)
// unverified: AWS's threshold for part headers and framing before the file (Mucket refuses over 28,672 bytes, deviation post-pre-file-part-headers)
#[tokio::test]
async fn post_pre_file_framing_is_capped() {
    let t = case("post_pre_file_framing_is_capped").await;
    let bucket = t.fresh_bucket().await;
    let padded = raw_post(&t, &format!("/{bucket}"), header_padded_form("pad/a")).await;
    let stored = exists(&t, &bucket, "pad/a").await;
    let one_pad = raw_post(&t, &format!("/{bucket}"), one_pad_form("pad/b")).await;
    let one_pad_stored = exists(&t, &bucket, "pad/b").await;
    let many_fields = raw_post(&t, &format!("/{bucket}"), many_fields_form("pad/c")).await;
    let many_fields_stored = exists(&t, &bucket, "pad/c").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        status_and_code(&padded),
        bad("MalformedPOSTRequest"),
        "{:?}",
        padded.body
    );
    assert!(!stored);
    assert_eq!(
        status_and_code(&one_pad),
        denied("AccessDenied"),
        "{:?}",
        one_pad.body
    );
    assert!(!one_pad_stored);
    assert_eq!(
        status_and_code(&many_fields),
        bad("MaxPostPreDataLengthExceeded"),
        "{:?}",
        many_fields.body
    );
    assert_eq!(
        message(&many_fields),
        "Your POST request fields preceeding the upload file was too large."
    );
    assert!(!many_fields_stored);
}

#[tokio::test]
async fn post_malformed_signing_values() {
    let t = case("post_malformed_signing_values").await;
    let bucket = t.fresh_bucket().await;
    let signed = || {
        base(&t, &bucket, "m/a")
            .signed(conds(json!([{"bucket": bucket}, {"key": "m/a"}])), soon())
            .file("f", None, &b"hello"[..])
    };
    let bad_date = signed().set("x-amz-date", "yesterday").send().await;
    let bad_policy = {
        let policy = BASE64.encode("not json");
        let key = v4::generate_signing_key(&t.secret_key, SystemTime::now(), &t.region, "s3");
        let signature = v4::calculate_signature(key, policy.as_bytes());
        signed()
            .set("policy", &policy)
            .set("x-amz-signature", &signature)
            .send()
            .await
    };
    let stored = exists(&t, &bucket, "m/a").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(status_and_code(&bad_date), bad("InvalidArgument"));
    assert_eq!(status_and_code(&bad_policy), bad("InvalidPolicyDocument"));
    assert!(!stored);
}

#[tokio::test]
async fn post_storage_class_condition_denies() {
    let t = case("post_storage_class_condition_denies").await;
    let bucket = t.fresh_bucket().await;
    put_bucket_policy(
        &t,
        &bucket,
        &format!(
            r#"{{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::{bucket}/*","Condition":{{"StringEquals":{{"s3:x-amz-storage-class":"STANDARD_IA"}}}}}}"#
        ),
    )
    .await;
    let denied_post = settle_post(
        &t,
        || {
            covered(
                &t,
                &bucket,
                "sc/ia",
                &[("x-amz-storage-class", "STANDARD_IA")],
            )
        },
        is(StatusCode::FORBIDDEN),
    )
    .await;
    let standard = covered(
        &t,
        &bucket,
        "sc/std",
        &[("x-amz-storage-class", "STANDARD")],
    )
    .send()
    .await;
    let stored = exists(&t, &bucket, "sc/ia").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(status_and_code(&denied_post), denied("AccessDenied"));
    assert_eq!(
        standard.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        standard.body
    );
    assert!(!stored);
}

// source: observed on AWS 2026-11-30 run 2 (204 without x-amz-version-id into a Suspended bucket)
// unverified: the versions left behind and the latest object's Content-Type
#[tokio::test]
async fn post_into_suspended_bucket() {
    let t = case("post_into_suspended_bucket").await;
    let bucket = versioned_bucket(&t).await;
    let versioned = covered(&t, &bucket, "s", &[]).send().await;
    set_versioning(&t, &bucket, BucketVersioningStatus::Suspended).await;
    let one = covered(&t, &bucket, "s", &[]).send().await;
    let two = covered(&t, &bucket, "s", &[("Content-Type", "text/plain")])
        .send()
        .await;
    let versions = all_versions(&t, &bucket).await;
    let latest = head(&t, &bucket, "s").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        versioned.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        versioned.body
    );
    let kept = versioned.header("x-amz-version-id").unwrap_or_default();
    for resp in [&one, &two] {
        assert_eq!(resp.status, StatusCode::NO_CONTENT, "{:?}", resp.body);
        assert_eq!(resp.header("x-amz-version-id"), None);
    }
    let mut ids: Vec<&str> = versions.iter().map(|v| v.version_id.as_str()).collect();
    ids.sort_unstable();
    let mut expected = vec![kept, "null"];
    expected.sort_unstable();
    assert_eq!(ids, expected, "{versions:?}");
    assert!(
        versions
            .iter()
            .any(|v| v.version_id == "null" && v.is_latest)
    );
    assert_eq!(latest.header("content-type"), Some("text/plain"));
}

#[tokio::test]
async fn post_zero_length_file() {
    let t = case("post_zero_length_file").await;
    let bucket = t.fresh_bucket().await;
    let resp = base(&t, &bucket, "z/empty")
        .signed(
            conds(json!([{"bucket": bucket}, {"key": "z/empty"}])),
            soon(),
        )
        .file("empty", None, Vec::new())
        .send()
        .await;
    let get = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/z/empty"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::NO_CONTENT, "{:?}", resp.body);
    assert_eq!(
        resp.header("etag"),
        Some("\"d41d8cd98f00b204e9800998ecf8427e\"")
    );
    assert_eq!(get.status, StatusCode::OK);
    assert_eq!(get.header("content-length"), Some("0"));
    assert!(get.body.is_empty());
}
