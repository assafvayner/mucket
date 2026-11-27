use std::time::{Duration, SystemTime};

use aws_sdk_s3::primitives::{ByteStream, DateTime, DateTimeFormat};
use conformance::{RawResponse, Target, case};
use http::{Method, StatusCode};

const BODY: &[u8] = b"hello world";

async fn bucket_with(t: &Target, key: &str, body: &'static [u8]) -> (String, String) {
    let bucket = t.fresh_bucket().await;
    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key(key)
        .body(ByteStream::from_static(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key}: {e:?}"));
    let etag = put.e_tag().expect("ETag").to_owned();
    (bucket, etag)
}

async fn cleanup(t: &Target, bucket: &str, key: &str) {
    t.client
        .delete_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("deleting {bucket}/{key}: {e:?}"));
    t.client
        .delete_bucket()
        .bucket(bucket)
        .send()
        .await
        .unwrap_or_else(|e| panic!("deleting bucket {bucket}: {e:?}"));
}

async fn request(t: &Target, method: Method, path: &str, headers: &[(&str, &str)]) -> RawResponse {
    let mut req = t.raw().request(method, path);
    for (name, value) in headers {
        req = req.header(name, value);
    }
    req.send().await
}

fn http_date(time: SystemTime) -> String {
    DateTime::from(time).fmt(DateTimeFormat::HttpDate).unwrap()
}

#[tokio::test]
async fn ranges() {
    let t = case("ranges").await;
    let (bucket, _) = bucket_with(&t, "k", BODY).await;
    let path = format!("/{bucket}/k");
    let mut gets = Vec::new();
    for range in [
        "bytes=0-4",
        "bytes=6-",
        "bytes=-5",
        "bytes=0-99",
        "bytes=11-",
    ] {
        gets.push((
            range,
            request(&t, Method::GET, &path, &[("range", range)]).await,
        ));
    }
    let head = request(&t, Method::HEAD, &path, &[("range", "bytes=0-4")]).await;
    cleanup(&t, &bucket, "k").await;

    let mut gets = gets.into_iter();
    let mut next = |expected: &str| {
        let (range, resp) = gets.next().unwrap();
        assert_eq!(range, expected);
        resp
    };

    let r = next("bytes=0-4");
    assert_eq!(r.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&r.body[..], b"hello");
    assert_eq!(r.header("content-range"), Some("bytes 0-4/11"));
    assert_eq!(r.header("content-length"), Some("5"));

    let r = next("bytes=6-");
    assert_eq!(r.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&r.body[..], b"world");
    assert_eq!(r.header("content-range"), Some("bytes 6-10/11"));

    let r = next("bytes=-5");
    assert_eq!(r.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&r.body[..], b"world");
    assert_eq!(r.header("content-range"), Some("bytes 6-10/11"));

    let r = next("bytes=0-99");
    assert_eq!(r.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&r.body[..], BODY);
    assert_eq!(r.header("content-range"), Some("bytes 0-10/11"));

    let r = next("bytes=11-");
    assert_eq!(r.status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(r.error_code().as_deref(), Some("InvalidRange"));

    assert_eq!(head.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(head.header("content-length"), Some("5"));
    assert_eq!(head.header("content-range"), Some("bytes 0-4/11"));
    assert!(head.body.is_empty());
}

#[tokio::test]
#[ignore = "s3s 0.17 rejects a Range header it cannot parse with 400 InvalidArgument before \
            GetObject runs; needs a decision on how to bypass it"]
async fn unusable_ranges_are_ignored() {
    let t = case("unusable_ranges_are_ignored").await;
    let (bucket, _) = bucket_with(&t, "k", BODY).await;
    let path = format!("/{bucket}/k");
    let mut gets = Vec::new();
    for range in ["bytes=0-1,3-4", "garbage"] {
        gets.push((
            range,
            request(&t, Method::GET, &path, &[("range", range)]).await,
        ));
    }
    cleanup(&t, &bucket, "k").await;

    for (unusable, r) in gets {
        assert_eq!(r.status, StatusCode::OK, "{unusable}");
        assert_eq!(&r.body[..], BODY, "{unusable}");
        assert_eq!(r.header("content-range"), None, "{unusable}");
    }
}

#[tokio::test]
async fn range_on_empty_object_is_416() {
    let t = case("range_on_empty_object_is_416").await;
    let (bucket, _) = bucket_with(&t, "empty", b"").await;
    let resp = request(
        &t,
        Method::GET,
        &format!("/{bucket}/empty"),
        &[("range", "bytes=0-")],
    )
    .await;
    cleanup(&t, &bucket, "empty").await;
    assert_eq!(resp.status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(resp.error_code().as_deref(), Some("InvalidRange"));
}

#[tokio::test]
async fn conditional_reads() {
    let t = case("conditional_reads").await;
    let (bucket, etag) = bucket_with(&t, "k", BODY).await;
    let path = format!("/{bucket}/k");
    let now = SystemTime::now();
    let future = http_date(now + Duration::from_secs(3600));
    let past = http_date(now - Duration::from_secs(3600));
    let cases: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("if-match etag", vec![("if-match", &etag)]),
        ("if-match nope", vec![("if-match", "\"nope\"")]),
        ("if-none-match etag", vec![("if-none-match", &etag)]),
        ("if-none-match nope", vec![("if-none-match", "\"nope\"")]),
        (
            "if-modified-since future",
            vec![("if-modified-since", &future)],
        ),
        (
            "if-unmodified-since past",
            vec![("if-unmodified-since", &past)],
        ),
        (
            "if-match etag + if-unmodified-since past",
            vec![("if-match", &etag), ("if-unmodified-since", &past)],
        ),
        (
            "if-none-match nope + if-modified-since future",
            vec![
                ("if-none-match", "\"nope\""),
                ("if-modified-since", &future),
            ],
        ),
    ];
    let mut results = Vec::new();
    for (name, headers) in &cases {
        results.push((*name, request(&t, Method::GET, &path, headers).await));
    }
    cleanup(&t, &bucket, "k").await;

    let expected = [
        StatusCode::OK,
        StatusCode::PRECONDITION_FAILED,
        StatusCode::NOT_MODIFIED,
        StatusCode::OK,
        StatusCode::NOT_MODIFIED,
        StatusCode::PRECONDITION_FAILED,
        StatusCode::OK,
        StatusCode::OK,
    ];
    for ((name, resp), status) in results.iter().zip(expected) {
        assert_eq!(resp.status, status, "{name}");
        match status {
            StatusCode::OK => assert_eq!(&resp.body[..], BODY, "{name}"),
            StatusCode::NOT_MODIFIED => {
                assert!(resp.body.is_empty(), "{name}");
                assert_eq!(resp.header("etag"), Some(etag.as_str()), "{name}");
                assert!(resp.header("last-modified").is_some(), "{name}");
            }
            _ => assert_eq!(
                resp.error_code().as_deref(),
                Some("PreconditionFailed"),
                "{name}"
            ),
        }
    }
}

#[tokio::test]
async fn response_header_overrides() {
    let t = case("response_header_overrides").await;
    let (bucket, _) = bucket_with(&t, "k", BODY).await;
    let resp = request(
        &t,
        Method::GET,
        &format!(
            "/{bucket}/k?response-content-type=text%2Fx&response-content-disposition=attachment"
        ),
        &[],
    )
    .await;
    cleanup(&t, &bucket, "k").await;
    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(resp.header("content-type"), Some("text/x"));
    assert_eq!(resp.header("content-disposition"), Some("attachment"));
    assert_eq!(&resp.body[..], BODY);
}
