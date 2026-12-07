use std::time::Duration;

use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumType, EncodingType, ObjectStorageClass};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawResponse, Target, case, put};
use http::{Method, StatusCode};
use md5::{Digest as _, Md5};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const FIXTURE: [&str; 8] = ["a", "a/b", "a/c/d", "b", "c/x", "c/y", "é", "~"];

async fn fixture_bucket(t: &Target, keys: &[&str]) -> String {
    let bucket = t.fresh_bucket().await;
    for key in keys {
        put(t, &bucket, key, b"x").await;
    }
    bucket
}

fn sorted(keys: &[&str]) -> Vec<String> {
    let mut keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
    keys.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    keys
}

fn xml_texts(resp: &RawResponse, path: &[&str]) -> Vec<String> {
    let text = std::str::from_utf8(&resp.body).expect("UTF-8 body");
    let doc = roxmltree::Document::parse(text).unwrap_or_else(|e| panic!("{e}: {text}"));
    let mut nodes = vec![doc.root_element()];
    for name in path {
        nodes = nodes
            .into_iter()
            .flat_map(|n| n.children().filter(|c| c.tag_name().name() == *name))
            .collect();
    }
    nodes
        .into_iter()
        .map(|n| n.text().unwrap_or_default().to_owned())
        .collect()
}

#[tokio::test]
async fn response_shape() {
    let t = case("response_shape").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let listed = t.client.list_objects_v2().bucket(&bucket).send().await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    assert_eq!(listed.name(), Some(bucket.as_str()));
    assert_eq!(listed.prefix(), Some(""));
    assert_eq!(listed.max_keys(), Some(1000));
    assert_eq!(listed.key_count(), Some(8));
    assert_eq!(listed.is_truncated(), Some(false));
    assert!(listed.next_continuation_token().is_none());
    assert!(listed.continuation_token().is_none());
    assert!(listed.start_after().is_none());
    assert!(listed.delimiter().is_none());
    assert!(listed.common_prefixes().is_empty());
    let keys: Vec<&str> = listed.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, sorted(&FIXTURE));
    for object in listed.contents() {
        assert_eq!(
            object.e_tag(),
            Some("\"9dd4e461268c8034f5c8564e155c67a6\""),
            "{object:?}"
        );
        assert_eq!(object.size(), Some(1));
        assert!(object.last_modified().is_some(), "{object:?}");
        assert_eq!(
            object.storage_class(),
            Some(&ObjectStorageClass::Standard),
            "{object:?}"
        );
        assert!(object.owner().is_none(), "{object:?}");
        assert_eq!(
            object.checksum_algorithm(),
            [ChecksumAlgorithm::Crc32],
            "{object:?}"
        );
        assert_eq!(object.checksum_type(), Some(&ChecksumType::FullObject));
    }
}

#[tokio::test]
async fn delimiter_and_prefix() {
    let t = case("delimiter_and_prefix").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let top = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .delimiter("/")
        .send()
        .await;
    let under_a = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .prefix("a/")
        .delimiter("/")
        .send()
        .await;
    let under_c = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .prefix("c")
        .delimiter("/")
        .send()
        .await;
    let empty_delimiter = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .delimiter("")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let top = top.unwrap();
    let keys: Vec<&str> = top.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["a", "b", "~", "é"]);
    let prefixes: Vec<&str> = top
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect();
    assert_eq!(prefixes, ["a/", "c/"]);
    assert_eq!(top.key_count(), Some(6));
    assert_eq!(top.delimiter(), Some("/"));

    let under_a = under_a.unwrap();
    let keys: Vec<&str> = under_a.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["a/b"]);
    let prefixes: Vec<&str> = under_a
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect();
    assert_eq!(prefixes, ["a/c/"]);
    assert_eq!(under_a.key_count(), Some(2));
    assert_eq!(under_a.prefix(), Some("a/"));

    let under_c = under_c.unwrap();
    assert!(under_c.contents().is_empty());
    let prefixes: Vec<&str> = under_c
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect();
    assert_eq!(prefixes, ["c/"]);
    assert_eq!(under_c.key_count(), Some(1));

    let empty_delimiter = empty_delimiter.unwrap();
    assert_eq!(empty_delimiter.key_count(), Some(8));
    assert!(empty_delimiter.common_prefixes().is_empty());
}

#[tokio::test]
async fn pagination_with_tokens() {
    let t = case("pagination_with_tokens").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let mut pages = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let page = t
            .client
            .list_objects_v2()
            .bucket(&bucket)
            .max_keys(3)
            .set_continuation_token(token.clone())
            .send()
            .await;
        let Ok(page) = page else {
            pages.push(page);
            break;
        };
        token = page.next_continuation_token().map(str::to_owned);
        let done = !page.is_truncated().unwrap_or(false);
        pages.push(Ok(page));
        if done || pages.len() > 10 {
            break;
        }
    }
    t.destroy_bucket(&bucket).await;

    let mut all = Vec::new();
    let mut previous_token: Option<String> = None;
    let last = pages.len() - 1;
    for (i, page) in pages.into_iter().enumerate() {
        let page = page.unwrap();
        assert_eq!(page.max_keys(), Some(3));
        assert_eq!(page.continuation_token(), previous_token.as_deref());
        all.extend(
            page.contents()
                .iter()
                .filter_map(|o| o.key().map(str::to_owned)),
        );
        if i < last {
            assert_eq!(page.is_truncated(), Some(true));
            assert_eq!(page.key_count(), Some(3));
            let next = page.next_continuation_token().expect("next token");
            assert!(!next.is_empty());
            previous_token = Some(next.to_owned());
        } else {
            assert_eq!(page.is_truncated(), Some(false));
            assert!(page.next_continuation_token().is_none());
        }
    }
    assert_eq!(all, sorted(&FIXTURE));
}

#[tokio::test]
async fn start_after_is_echoed_and_applied() {
    let t = case("start_after_is_echoed_and_applied").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .start_after("a/c/d")
        .send()
        .await;
    let past_end = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .start_after("~")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    assert_eq!(listed.start_after(), Some("a/c/d"));
    let keys: Vec<&str> = listed.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["b", "c/x", "c/y", "~", "é"]);
    assert_eq!(listed.key_count(), Some(5));
    let past_end = past_end.unwrap();
    let keys: Vec<&str> = past_end.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["é"]);
}

// source: observed on AWS 2026-11-30 run 2 (200: MaxKeys 5000 echoed)
// unverified: KeyCount 8 alongside the echoed MaxKeys
#[tokio::test]
async fn max_keys_above_limit_is_echoed() {
    let t = case("max_keys_above_limit_is_echoed").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .max_keys(5000)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    assert_eq!(listed.max_keys(), Some(5000));
    assert_eq!(listed.key_count(), Some(8));
}

#[tokio::test]
async fn max_keys_zero() {
    let t = case("max_keys_zero").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .max_keys(0)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    assert_eq!(listed.max_keys(), Some(0));
    assert_eq!(listed.key_count(), Some(0));
    assert_eq!(listed.is_truncated(), Some(false));
    assert!(listed.contents().is_empty());
    assert!(listed.next_continuation_token().is_none());
}

#[tokio::test]
async fn negative_or_garbage_max_keys() {
    let t = case("negative_or_garbage_max_keys").await;
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for value in ["-1", "x"] {
        let resp = t
            .raw()
            .request(
                Method::GET,
                &format!("/{bucket}?list-type=2&max-keys={value}"),
            )
            .send()
            .await;
        results.push((value, resp));
    }
    t.destroy_bucket(&bucket).await;

    for (value, resp) in results {
        assert_eq!(resp.status, StatusCode::BAD_REQUEST, "max-keys={value}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("InvalidArgument"),
            "max-keys={value}"
        );
    }
}

#[tokio::test]
async fn bad_continuation_token() {
    let t = case("bad_continuation_token").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .continuation_token("not-a-token")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let err = listed.unwrap_err();
    assert_eq!(err.code(), Some("InvalidArgument"), "{err:?}");
    assert_eq!(err.raw_response().map(|r| r.status().as_u16()), Some(400));
}

// source: observed on AWS 2026-12-03 run 9 (400 InvalidArgument "The continuation token provided is incorrect", ArgumentName continuation-token: ListObjectsV2 with continuation-token= (empty))
// source: s3-tests test_bucket_listv2_continuationtoken_empty expects 200 (tagged rgw-specific)
// unverified: AWS's ArgumentValue (not recorded; Mucket sends none); the same ArgumentName for a non-empty token that does not decode (AWS-PROBE lines for both tokens)
#[tokio::test]
async fn empty_continuation_token_is_invalid() {
    let t = case("empty_continuation_token_is_invalid").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let resp = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?list-type=2&continuation-token="),
        )
        .send()
        .await;
    let undecodable = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?list-type=2&continuation-token=garbage"),
        )
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    if t.is_aws {
        for (token, r) in [("", &resp), ("garbage", &undecodable)] {
            eprintln!(
                "AWS-PROBE: ListObjectsV2 continuation-token={token:?}: {} ArgumentName {:?} ArgumentValue {:?}",
                r.probe(),
                r.error_field("ArgumentName"),
                r.error_field("ArgumentValue")
            );
        }
    }

    assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{:?}", resp.body);
    assert_eq!(resp.error_code().as_deref(), Some("InvalidArgument"));
    assert_eq!(
        resp.error_field("Message").as_deref(),
        Some("The continuation token provided is incorrect")
    );
    assert_eq!(
        resp.error_field("ArgumentName").as_deref(),
        Some("continuation-token")
    );
}

// source: observed on AWS 2026-11-30 run 2 (200: Prefix sp+ace/)
// unverified: Delimiter, StartAfter, Contents Key and CommonPrefixes use the same encoder as Prefix
#[tokio::test]
async fn encoding_type_url() {
    let t = case("encoding_type_url").await;
    let bucket = fixture_bucket(&t, &["sp ace/ü+", "sp ace/ü+/z", "other"]).await;
    let resp = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?list-type=2&encoding-type=url&prefix=sp%20ace%2F&delimiter=%C3%BC"),
        )
        .send()
        .await;
    let after = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?list-type=2&encoding-type=url&start-after=sp%20ace%2F%C3%BC%2B"),
        )
        .send()
        .await;
    let both = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?list-type=2&encoding-type=url&delimiter=%2F"),
        )
        .send()
        .await;
    let plain = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .prefix("sp ace/")
        .encoding_type(EncodingType::Url)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::OK, "{:?}", resp.body);
    assert_eq!(xml_texts(&resp, &["EncodingType"]), ["url"]);
    assert_eq!(xml_texts(&resp, &["Prefix"]), ["sp+ace/"]);
    assert_eq!(xml_texts(&resp, &["Delimiter"]), ["%C3%BC"]);
    assert_eq!(xml_texts(&after, &["StartAfter"]), ["sp+ace/%C3%BC%2B"]);
    assert_eq!(
        xml_texts(&after, &["Contents", "Key"]),
        ["sp+ace/%C3%BC%2B/z"]
    );
    assert_eq!(xml_texts(&resp, &["Contents", "Key"]), Vec::<String>::new());
    assert_eq!(
        xml_texts(&resp, &["CommonPrefixes", "Prefix"]),
        ["sp+ace/%C3%BC"]
    );

    assert_eq!(xml_texts(&both, &["Contents", "Key"]), ["other"]);
    assert_eq!(xml_texts(&both, &["CommonPrefixes", "Prefix"]), ["sp+ace/"]);

    let plain = plain.unwrap();
    assert_eq!(plain.encoding_type(), Some(&EncodingType::Url));
    let keys: Vec<&str> = plain.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["sp+ace/%C3%BC%2B", "sp+ace/%C3%BC%2B/z"]);
}

// source: observed on AWS 2026-11-30 run 2 (200: Contents Key sp+ace/1)
// unverified: the second page (the token echoed verbatim, Contents Key sp+ace/2)
#[tokio::test]
async fn encoding_type_url_keeps_continuation_token_verbatim() {
    let t = case("encoding_type_url_keeps_continuation_token_verbatim").await;
    let bucket = fixture_bucket(&t, &["sp ace/1", "sp ace/2", "sp ace/3"]).await;
    let first = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?list-type=2&encoding-type=url&max-keys=1"),
        )
        .send()
        .await;
    let token = xml_texts(&first, &["NextContinuationToken"]);
    let token = token.first().cloned().unwrap_or_default();
    let second = t
        .raw()
        .request(
            Method::GET,
            &format!(
                "/{bucket}?list-type=2&encoding-type=url&max-keys=1&continuation-token={}",
                token
                    .replace('+', "%2B")
                    .replace('/', "%2F")
                    .replace('=', "%3D")
            ),
        )
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert!(!token.is_empty());
    assert_eq!(xml_texts(&first, &["Contents", "Key"]), ["sp+ace/1"]);
    assert_eq!(xml_texts(&second, &["ContinuationToken"]), [token]);
    assert_eq!(xml_texts(&second, &["Contents", "Key"]), ["sp+ace/2"]);
}

// source: observed on AWS 2026-11-30 run 3 (400, empty body: PutObject "../x" while building the fixture)
// Deviation dot-segment-keys-accepted: "../x" is listed on Mucket only; AWS answered its PutObject 400.
#[tokio::test]
async fn list_awkward_keys() {
    let t = case("list_awkward_keys").await;
    let long = "x".repeat(1024);
    let mut keys = vec![
        "a",
        "a/b",
        "/lead",
        "sp ace",
        "pl+us",
        "pct%25",
        "ünï/çødé",
        long.as_str(),
    ];
    if !t.is_aws {
        keys.push("../x");
    }
    let bucket = fixture_bucket(&t, &keys).await;
    let mut pages = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .max_keys(4)
        .into_paginator()
        .send();
    let mut listed = Vec::new();
    while let Some(page) = pages.next().await {
        listed.push(page);
    }
    t.destroy_bucket(&bucket).await;

    let found: Vec<String> = listed
        .into_iter()
        .flat_map(|p| p.unwrap().contents().to_vec())
        .map(|o| o.key().expect("key").to_owned())
        .collect();
    assert_eq!(found, sorted(&keys));
}

/// A signed PutObject of "x" written to a plain TCP connection, so that the request line holds
/// `sent` verbatim (reqwest removes dot segments); the signature covers the path `signed`.
/// The status and the rest of the response.
async fn verbatim_put(t: &Target, sent: &str, signed: &str) -> (u16, String) {
    let req = t.raw().request(Method::PUT, signed).body("x").into_http();
    let host = req.uri().host().expect("endpoint has a host").to_owned();
    let port = if t.is_aws {
        80
    } else {
        req.uri().port_u16().unwrap_or(80)
    };
    let mut head = format!("PUT {sent} HTTP/1.1\r\n");
    for (name, value) in req.headers() {
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    head.push_str("content-length: 1\r\nconnection: close\r\n\r\nx");
    let mut response = Vec::new();
    let exchange = async {
        let mut socket = TcpStream::connect((host.as_str(), port)).await?;
        socket.write_all(head.as_bytes()).await?;
        socket.read_to_end(&mut response).await
    };
    if let Err(e) = tokio::time::timeout(Duration::from_secs(10), exchange).await {
        return (0, format!("no answer: {e}"));
    }
    let response = String::from_utf8_lossy(&response).into_owned();
    let status = response
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let rest = response
        .split_once("\r\n\r\n")
        .map_or(String::new(), |(_, body)| body.to_owned());
    (status, rest)
}

// unverified: S3's answers (AWS-PROBE lines) to PutObject with the paths /<bucket>/../x, ./x, a/../b, a/./b, .., ., %2E%2E/x and a/%2E%2E/b sent verbatim (the %2E forms signed as sent and with .. in their place) and to SDK PutObjects of a/../b and ./x, and the keys listed after each; Mucket stores every key as sent and signs over the decoded key re-encoded, so a %2E path signed as sent is 403 SignatureDoesNotMatch
#[tokio::test]
async fn dot_segment_keys_probe() {
    let t = case("dot_segment_keys_probe").await;
    let bucket = t.fresh_bucket().await;
    let mut raw = Vec::new();
    for (key, signed_key) in [
        ("../x", "../x"),
        ("./x", "./x"),
        ("a/../b", "a/../b"),
        ("a/./b", "a/./b"),
        ("..", ".."),
        (".", "."),
        ("%2E%2E/x", "%2E%2E/x"),
        ("%2E%2E/x", "../x"),
        ("a/%2E%2E/b", "a/%2E%2E/b"),
        ("a/%2E%2E/b", "a/../b"),
    ] {
        let (sent, signed) = (
            format!("/{bucket}/{key}"),
            format!("/{bucket}/{signed_key}"),
        );
        raw.push((key, signed_key, verbatim_put(&t, &sent, &signed).await));
    }
    let raw_listed = listed_keys(&t, &bucket).await;
    let mut sdk = Vec::new();
    for key in ["a/../b", "./x"] {
        let put = t
            .client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"x"))
            .send()
            .await;
        sdk.push((
            key,
            put.map(|_| ()).map_err(|e| {
                (
                    e.raw_response().map(|r| r.status().as_u16()),
                    e.code().map(str::to_owned),
                    e.raw_response()
                        .and_then(|r| r.body().bytes())
                        .map(|b| String::from_utf8_lossy(b).into_owned()),
                )
            }),
        ));
    }
    let sdk_listed = listed_keys(&t, &bucket).await;
    if t.is_aws {
        for (key, signed_key, (status, rest)) in &raw {
            eprintln!(
                "AWS-PROBE: PutObject with the path /<bucket>/{key} verbatim (signed over /<bucket>/{signed_key}): {status} {rest:?}"
            );
        }
        eprintln!("AWS-PROBE: keys listed after the verbatim PutObjects: {raw_listed:?}");
        for (key, put) in &sdk {
            eprintln!("AWS-PROBE: SDK PutObject of {key:?}: {put:?}");
        }
        eprintln!("AWS-PROBE: keys listed after the SDK PutObjects: {sdk_listed:?}");
    }
    // The keys listed, or when the listing failed every key the PUTs could have made, deleted
    // through DeleteObjects (keys in the XML body), then the bucket listed again.
    let mut candidates: Vec<String> =
        [".", "..", "../x", "./x", "a/../b", "a/./b", "x", "b", "a/b"]
            .map(str::to_owned)
            .to_vec();
    if let Ok(keys) = &sdk_listed {
        candidates.extend(keys.iter().cloned());
    }
    candidates.sort();
    candidates.dedup();
    let cleared = delete_keys(&t, &bucket, &candidates).await;
    let after = listed_keys(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(cleared.status, StatusCode::OK, "{:?}", cleared.body);
    let cleared_body = String::from_utf8_lossy(&cleared.body);
    assert!(!cleared_body.contains("<Error>"), "{cleared_body}");
    assert_eq!(after, Ok(Vec::new()), "keys left after DeleteObjects");
    if t.is_aws {
        return;
    }
    // Mucket signs over the decoded key re-encoded, in which %2E is "."; it removes no dot segment.
    for (key, signed_key, (status, rest)) in &raw {
        if key.contains("%2E") && key == signed_key {
            assert_eq!(*status, 403, "{key} signed as {signed_key}: {rest}");
            assert!(
                rest.contains("<Code>SignatureDoesNotMatch</Code>"),
                "{key}: {rest}"
            );
        } else {
            assert_eq!(*status, 200, "{key} signed as {signed_key}: {rest}");
        }
    }
    for (key, put) in &sdk {
        assert_eq!(*put, Ok(()), "{key}");
    }
    let keys: Vec<String> = [".", "..", "../x", "./x", "a/../b", "a/./b"]
        .map(str::to_owned)
        .to_vec();
    assert_eq!(raw_listed.as_ref(), Ok(&keys));
    assert_eq!(sdk_listed, Ok(keys));
}

/// DeleteObjects of `keys` (not quiet: each key is answered `Deleted` or `Error`), which carries
/// each key, XML-escaped, in its body.
async fn delete_keys(t: &Target, bucket: &str, keys: &[String]) -> RawResponse {
    let objects: String = keys
        .iter()
        .map(|key| format!("<Object><Key>{}</Key></Object>", xml_escape(key)))
        .collect();
    let body = format!("<Delete>{objects}</Delete>");
    t.raw()
        .request(Method::POST, &format!("/{bucket}?delete"))
        .header("content-md5", &BASE64.encode(Md5::digest(body.as_bytes())))
        .body(body)
        .send()
        .await
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

async fn listed_keys(t: &Target, bucket: &str) -> Result<Vec<String>, String> {
    t.client
        .list_objects_v2()
        .bucket(bucket)
        .send()
        .await
        .map(|out| {
            out.contents()
                .iter()
                .filter_map(|o| o.key().map(str::to_owned))
                .collect()
        })
        .map_err(|e| format!("{e:?}"))
}

#[tokio::test]
async fn list_missing_bucket() {
    let t = case("list_missing_bucket").await;
    let listed = t
        .client
        .list_objects_v2()
        .bucket(conformance::random_bucket_name())
        .send()
        .await;

    let err = listed.unwrap_err();
    assert_eq!(err.code(), Some("NoSuchBucket"), "{err:?}");
    assert_eq!(err.raw_response().map(|r| r.status().as_u16()), Some(404));
}

#[tokio::test]
async fn fetch_owner() {
    let t = case("fetch_owner").await;
    let bucket = fixture_bucket(&t, &["a", "b"]).await;
    let with = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .fetch_owner(true)
        .send()
        .await;
    let without = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .fetch_owner(false)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let with = with.unwrap();
    let ids: Vec<Option<&str>> = with
        .contents()
        .iter()
        .map(|o| o.owner().and_then(|owner| owner.id()))
        .collect();
    assert_eq!(ids.len(), 2);
    assert!(ids[0].is_some_and(|id| !id.is_empty()), "{ids:?}");
    assert_eq!(ids[0], ids[1]);
    assert!(
        without
            .unwrap()
            .contents()
            .iter()
            .all(|o| o.owner().is_none())
    );
}

#[tokio::test]
async fn unsupported_list_inputs_are_501() {
    let t = case("unsupported_list_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = fixture_bucket(&t, &["a"]).await;
    let mut results = Vec::new();
    for query in ["list-type=2", "max-keys=10"] {
        for header in [
            ("x-amz-request-payer", "requester"),
            ("x-amz-optional-object-attributes", "RestoreStatus"),
        ] {
            let resp = t
                .raw()
                .request(Method::GET, &format!("/{bucket}?{query}"))
                .header(header.0, header.1)
                .send()
                .await;
            results.push((format!("{query} {}", header.0), resp));
        }
    }
    t.destroy_bucket(&bucket).await;

    for (label, resp) in results {
        assert_eq!(resp.status, StatusCode::NOT_IMPLEMENTED, "{label}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("NotImplemented"),
            "{label}"
        );
    }
}

// source: observed on AWS 2026-11-30 run 2 (200: no StartAfter on a continuation page)
// unverified: the pages together list every key after a
#[tokio::test]
async fn start_after_with_continuation_token() {
    let t = case("start_after_with_continuation_token").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let mut pages = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let page = t
            .client
            .list_objects_v2()
            .bucket(&bucket)
            .start_after("a")
            .max_keys(2)
            .set_continuation_token(token.clone())
            .send()
            .await;
        let Ok(page) = page else {
            pages.push(page);
            break;
        };
        token = page.next_continuation_token().map(str::to_owned);
        let done = !page.is_truncated().unwrap_or(false);
        pages.push(Ok(page));
        if done || pages.len() > 10 {
            break;
        }
    }
    t.destroy_bucket(&bucket).await;

    let mut all = Vec::new();
    for (i, page) in pages.into_iter().enumerate() {
        let page = page.unwrap();
        let echoed = (i == 0).then_some("a");
        assert_eq!(page.start_after(), echoed, "page {i}");
        all.extend(
            page.contents()
                .iter()
                .filter_map(|o| o.key().map(str::to_owned)),
        );
    }
    let want: Vec<String> = sorted(&FIXTURE).into_iter().filter(|k| k != "a").collect();
    assert_eq!(all, want);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
#[tokio::test]
async fn start_after_equal_to_common_prefix_skips_it() {
    let t = case("start_after_equal_to_common_prefix_skips_it").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .delimiter("/")
        .start_after("a/")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    let prefixes: Vec<&str> = listed
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect();
    assert_eq!(prefixes, ["c/"]);
    let keys: Vec<&str> = listed.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["b", "~", "é"]);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
#[tokio::test]
async fn start_after_inside_common_prefix_filters_it() {
    let t = case("start_after_inside_common_prefix_filters_it").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .delimiter("/")
        .start_after("a/b")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    let prefixes: Vec<&str> = listed
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect();
    assert_eq!(prefixes, ["c/"]);
    let keys: Vec<&str> = listed.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["b", "~", "é"]);
}

#[tokio::test]
async fn prefix_without_trailing_delimiter() {
    let t = case("prefix_without_trailing_delimiter").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let c = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .prefix("c")
        .delimiter("/")
        .send()
        .await;
    let a_c = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .prefix("a/c")
        .delimiter("/")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    for (listed, want) in [(c.unwrap(), "c/"), (a_c.unwrap(), "a/c/")] {
        let prefixes: Vec<&str> = listed
            .common_prefixes()
            .iter()
            .filter_map(|p| p.prefix())
            .collect();
        assert_eq!(prefixes, [want]);
        assert!(listed.contents().is_empty());
    }
}

#[tokio::test]
async fn delimiter_at_key_start() {
    let t = case("delimiter_at_key_start").await;
    let keys = ["/lead", "a", "a/b", "b"];
    let bucket = fixture_bucket(&t, &keys).await;
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .delimiter("/")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    let prefixes: Vec<&str> = listed
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect();
    assert_eq!(prefixes, ["/", "a/"]);
    let keys: Vec<&str> = listed.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["a", "b"]);
}

#[tokio::test]
async fn invalid_encoding_type() {
    let t = case("invalid_encoding_type").await;
    let bucket = t.fresh_bucket().await;
    let resp = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?list-type=2&encoding-type=foo"),
        )
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    assert_eq!(resp.error_code().as_deref(), Some("InvalidArgument"));
}
