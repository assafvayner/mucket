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
    t.destroy_bucket(&bucket).await;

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
    t.destroy_bucket(&bucket).await;

    for (unusable, r) in gets {
        assert_eq!(r.status, StatusCode::OK, "{unusable}");
        assert_eq!(&r.body[..], BODY, "{unusable}");
        assert_eq!(r.header("content-range"), None, "{unusable}");
    }
}

/// Mucket's answer to each row is `expected`; on AWS the answers are `AWS-PROBE:` lines.
fn assert_rows(
    t: &Target,
    rows: &[(String, RawResponse)],
    expected: &[(StatusCode, Option<&str>)],
) {
    if t.is_aws {
        for (what, r) in rows {
            eprintln!(
                "AWS-PROBE: {what}: {} ETag {:?} Last-Modified {:?}",
                r.probe(),
                r.header("etag"),
                r.header("last-modified")
            );
        }
        return;
    }
    assert_eq!(rows.len(), expected.len());
    for ((what, r), (status, code)) in rows.iter().zip(expected) {
        assert_eq!(r.status, *status, "{what}: {:?}", r.body);
        assert_eq!(r.error_code().as_deref(), *code, "{what}");
    }
}

#[tokio::test]
async fn invalid_conditional_date_current_behavior() {
    let t = case("invalid_conditional_date_current_behavior").await;
    let (bucket, _) = bucket_with(&t, "k", BODY).await;
    let path = format!("/{bucket}/k");
    let head = request(&t, Method::HEAD, &path, &[]).await;
    let modified = head
        .header("last-modified")
        .and_then(|v| DateTime::from_str(v, DateTimeFormat::HttpDate).ok())
        .expect("Last-Modified");
    let iso = |secs: i64| {
        DateTime::from_secs(modified.secs() + secs)
            .fmt(DateTimeFormat::DateTime)
            .unwrap()
    };
    // Read as dates, the ISO 8601 values answer 304 and 412; ignored, 200.
    let (at_modified, hour_before) = (iso(0), iso(-3600));
    let mut rows = Vec::new();
    for method in [Method::GET, Method::HEAD] {
        for (name, value) in [
            ("if-modified-since", "garbage"),
            ("if-unmodified-since", "garbage"),
            ("if-modified-since", at_modified.as_str()),
            ("if-unmodified-since", hour_before.as_str()),
        ] {
            rows.push((
                format!("{method} {name}: {value}"),
                request(&t, method.clone(), &path, &[(name, value)]).await,
            ));
        }
    }
    t.destroy_bucket(&bucket).await;

    let invalid = (StatusCode::BAD_REQUEST, Some("InvalidArgument"));
    let head_invalid = (StatusCode::BAD_REQUEST, None);
    assert_rows(
        &t,
        &rows,
        &[
            invalid,
            invalid,
            invalid,
            invalid,
            head_invalid,
            head_invalid,
            head_invalid,
            head_invalid,
        ],
    );
}

#[tokio::test]
async fn unquoted_if_match_list_current_behavior() {
    let t = case("unquoted_if_match_list_current_behavior").await;
    let (bucket, etag) = bucket_with(&t, "k", BODY).await;
    let path = format!("/{bucket}/k");
    let bare = etag.trim_matches('"').to_owned();
    let mut rows = Vec::new();
    for (name, value) in [
        ("if-match", format!("{bare}, abc")),
        ("if-match", bare.clone()),
        ("if-match", format!("x, {bare}")),
        ("if-match", "0123456789abcdef0123456789abcdef".to_owned()),
        ("if-none-match", bare.clone()),
    ] {
        rows.push((
            format!("GET {name}: {value}"),
            request(&t, Method::GET, &path, &[(name, &value)]).await,
        ));
    }
    rows.push((
        format!("PutObject if-match: {bare}"),
        t.raw()
            .request(Method::PUT, &path)
            .header("if-match", &bare)
            .body("new")
            .send()
            .await,
    ));
    let after = request(&t, Method::GET, &path, &[]).await;
    t.destroy_bucket(&bucket).await;

    if t.is_aws {
        eprintln!(
            "AWS-PROBE: GET after the unquoted If-Match PutObject: {} {:?}",
            after.status.as_u16(),
            String::from_utf8_lossy(&after.body)
        );
    } else {
        assert_eq!(&after.body[..], b"new");
    }
    let invalid = (StatusCode::BAD_REQUEST, Some("InvalidArgument"));
    assert_rows(
        &t,
        &rows,
        &[
            invalid,
            (StatusCode::OK, None),
            invalid,
            (StatusCode::PRECONDITION_FAILED, Some("PreconditionFailed")),
            (StatusCode::NOT_MODIFIED, None),
            (StatusCode::OK, None),
        ],
    );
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
    t.destroy_bucket(&bucket).await;
    assert_eq!(resp.status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(resp.error_code().as_deref(), Some("InvalidRange"));
}

// source: observed on AWS 2026-11-30 run 2 (200: GetObject with an If-Modified-Since in the future)
// unverified: the rows after if-modified-since future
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
    t.destroy_bucket(&bucket).await;

    let expected = [
        StatusCode::OK,
        StatusCode::PRECONDITION_FAILED,
        StatusCode::NOT_MODIFIED,
        StatusCode::OK,
        StatusCode::OK,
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
    let query = "response-content-type=text%2Fx\
                 &response-content-disposition=attachment\
                 &response-content-language=fr\
                 &response-expires=Wed%2C%2021%20Oct%202037%2007%3A28%3A00%20GMT\
                 &response-cache-control=no-cache\
                 &response-content-encoding=identity";
    let path = format!("/{bucket}/k?{query}");
    let get = request(&t, Method::GET, &path, &[]).await;
    let head = request(&t, Method::HEAD, &path, &[]).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(&get.body[..], BODY);
    assert!(head.body.is_empty());
    for (what, resp) in [("GET", &get), ("HEAD", &head)] {
        assert_eq!(resp.status, StatusCode::OK, "{what}");
        assert_eq!(resp.header("content-type"), Some("text/x"), "{what}");
        assert_eq!(
            resp.header("content-disposition"),
            Some("attachment"),
            "{what}"
        );
        assert_eq!(resp.header("content-language"), Some("fr"), "{what}");
        assert_eq!(
            resp.header("expires"),
            Some("Wed, 21 Oct 2037 07:28:00 GMT"),
            "{what}"
        );
        assert_eq!(resp.header("cache-control"), Some("no-cache"), "{what}");
        assert_eq!(resp.header("content-encoding"), Some("identity"), "{what}");
    }
}

#[tokio::test]
async fn conditional_head() {
    let t = case("conditional_head").await;
    let (bucket, etag) = bucket_with(&t, "k", BODY).await;
    let path = format!("/{bucket}/k");
    let none_match = request(&t, Method::HEAD, &path, &[("if-none-match", &etag)]).await;
    let match_fails = request(&t, Method::HEAD, &path, &[("if-match", "\"nope\"")]).await;
    let match_any = request(&t, Method::HEAD, &path, &[("if-match", "*")]).await;
    let none_match_any = request(&t, Method::HEAD, &path, &[("if-none-match", "*")]).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(none_match.status, StatusCode::NOT_MODIFIED);
    assert_eq!(none_match.header("etag"), Some(etag.as_str()));
    assert!(none_match.header("last-modified").is_some());
    assert!(none_match.body.is_empty());

    assert_eq!(match_fails.status, StatusCode::PRECONDITION_FAILED);
    assert!(match_fails.body.is_empty());

    assert_eq!(match_any.status, StatusCode::OK);
    assert_eq!(match_any.header("etag"), Some(etag.as_str()));

    assert_eq!(none_match_any.status, StatusCode::NOT_MODIFIED);
    assert!(none_match_any.body.is_empty());
}
