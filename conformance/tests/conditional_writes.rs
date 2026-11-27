use conformance::{Target, case, get_body};
use http::{Method, StatusCode};

async fn put_raw(
    t: &Target,
    bucket: &str,
    key: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> conformance::RawResponse {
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

#[tokio::test]
async fn put_if_none_match_etag_is_501() {
    let t = case("put_if_none_match_etag_is_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let put = put_raw(&t, &bucket, "k", &[("if-none-match", "\"abc\"")], "x").await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(put.error_code().as_deref(), Some("NotImplemented"));
    assert_eq!(head.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn put_if_match_with_if_none_match_is_501() {
    let t = case("put_if_match_with_if_none_match_is_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let put = put_raw(
        &t,
        &bucket,
        "k",
        &[("if-match", "\"abc\""), ("if-none-match", "*")],
        "x",
    )
    .await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(put.status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(put.error_code().as_deref(), Some("NotImplemented"));
    assert_eq!(head.status, StatusCode::NOT_FOUND);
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
