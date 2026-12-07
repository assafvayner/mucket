use std::collections::BTreeSet;

use conformance::op_requests::{OP_REQUESTS, OpRequest, UNROUTABLE};
use conformance::{RawResponse, Target, case, put};
use http::{Method, StatusCode};
use mucket_s3::{OP_TABLE, Support, support};

const KEY: &str = "probe";

/// The rows that delete the bucket or the object run after every other row.
const LAST: [&str; 2] = ["DeleteObject", "DeleteBucket"];

fn ordered() -> Vec<&'static OpRequest> {
    let (last, first): (Vec<_>, Vec<_>) = OP_REQUESTS.iter().partition(|r| LAST.contains(&r.op));
    let mut rows = first;
    rows.extend(
        LAST.iter()
            .map(|op| *last.iter().find(|r| r.op == *op).expect("LAST names rows")),
    );
    rows
}

async fn send(t: &Target, row: &OpRequest, bucket: &str, signed: bool) -> RawResponse {
    let fill = |s: &str| s.replace("{b}", bucket).replace("{k}", KEY);
    let method = Method::from_bytes(row.method.as_bytes()).expect("valid method");
    let mut req = t.raw().request(method, &fill(row.target));
    for (name, value) in row.headers {
        req = req.header(name, &fill(value));
    }
    if !signed {
        req = req.unsigned();
    }
    req.send().await
}

/// A fresh bucket holding `KEY`.
async fn fixture(t: &Target) -> String {
    let bucket = t.fresh_bucket().await;
    put(t, &bucket, KEY, b"probe").await;
    bucket
}

async fn bucket_exists(t: &Target, bucket: &str) -> bool {
    t.client.head_bucket().bucket(bucket).send().await.is_ok()
}

#[test]
fn every_operation_has_a_request() {
    let routed: Vec<&str> = OP_REQUESTS.iter().map(|r| r.op).collect();
    for pair in routed.windows(2) {
        assert!(pair[0] < pair[1], "OP_REQUESTS: {} !< {}", pair[0], pair[1]);
    }
    let routed: BTreeSet<&str> = routed.into_iter().collect();
    let unroutable: BTreeSet<&str> = UNROUTABLE.iter().map(|(op, _)| *op).collect();
    let both: Vec<&&str> = routed.intersection(&unroutable).collect();
    assert!(both.is_empty(), "in OP_REQUESTS and UNROUTABLE: {both:?}");
    let probed: BTreeSet<&str> = routed.union(&unroutable).copied().collect();
    let table: BTreeSet<&str> = OP_TABLE.iter().map(|(op, _)| *op).collect();
    assert_eq!(probed, table);
    for (op, reason) in UNROUTABLE {
        assert!(!reason.is_empty(), "{op} has no reason");
        assert!(
            *op == "PostObject" || support(op) == Some(Support::NotImplemented),
            "{op} is unroutable but {:?}",
            support(op)
        );
    }
}

#[tokio::test]
async fn every_operation_answers_what_the_table_says() {
    let t = case("operation_table_matches_the_server").await;
    if t.is_aws {
        return;
    }
    let mut bucket = fixture(&t).await;
    let mut failures = Vec::new();
    for row in ordered() {
        let resp = send(&t, row, &bucket, true).await;
        let code = resp.error_code();
        let expected = support(row.op).expect("row names a table operation");
        let ok = match expected {
            Support::NotImplemented => {
                resp.status == StatusCode::NOT_IMPLEMENTED
                    && code.as_deref() == Some("NotImplemented")
            }
            Support::Implemented | Support::Stubbed => {
                resp.status != StatusCode::NOT_IMPLEMENTED
                    && code.as_deref() != Some("NotImplemented")
            }
        };
        if !ok {
            failures.push(format!(
                "{} ({} {}): {expected:?} but {} {code:?}",
                row.op, row.method, row.target, resp.status
            ));
        }
        if !bucket_exists(&t, &bucket).await {
            bucket = fixture(&t).await;
        }
    }
    t.destroy_bucket(&bucket).await;
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// Every unsigned request is denied before Mucket reveals whether it implements the operation,
/// except DeleteObjects, which decides each entry after reading the body as AWS does (run 2:
/// anonymous DeleteObjects without a policy answers 200 with per-entry AccessDenied); sent here
/// without Content-MD5 or x-amz-checksum-* it answers 400 InvalidRequest.
#[tokio::test]
async fn unsigned_requests_never_reveal_the_table() {
    let t = case("operation_table_matches_the_server").await;
    if t.is_aws {
        return;
    }
    let bucket = fixture(&t).await;
    let mut failures = Vec::new();
    for row in ordered() {
        let resp = send(&t, row, &bucket, false).await;
        let code = resp.error_code();
        let denied = resp.status == StatusCode::FORBIDDEN
            && (row.method == "HEAD" || code.as_deref() == Some("AccessDenied"));
        let decided_per_entry = row.op == "DeleteObjects"
            && resp.status == StatusCode::BAD_REQUEST
            && code.as_deref() == Some("InvalidRequest");
        if !denied && !decided_per_entry {
            failures.push(format!(
                "{} ({} {}): {} {code:?}",
                row.op, row.method, row.target, resp.status
            ));
        }
    }
    t.destroy_bucket(&bucket).await;
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
