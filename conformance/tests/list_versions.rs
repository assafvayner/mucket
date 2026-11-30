use std::collections::BTreeSet;

use aws_sdk_s3::operation::list_object_versions::ListObjectVersionsOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::ObjectVersionStorageClass;
use conformance::{RawResponse, Target, all_versions, case, put, versioned_bucket};
use http::{Method, StatusCode};
use md5::{Digest as _, Md5};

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

/// `(element name, Key, byte offset)` of every `Version` and `DeleteMarker` element, in document
/// order.
fn entry_offsets(resp: &RawResponse) -> Vec<(String, String, usize)> {
    let text = std::str::from_utf8(&resp.body).expect("UTF-8 body");
    let doc = roxmltree::Document::parse(text).unwrap_or_else(|e| panic!("{e}: {text}"));
    doc.root_element()
        .children()
        .filter(|n| matches!(n.tag_name().name(), "Version" | "DeleteMarker"))
        .map(|n| {
            let key = n
                .children()
                .find(|c| c.tag_name().name() == "Key")
                .and_then(|c| c.text())
                .unwrap_or_default()
                .to_owned();
            (n.tag_name().name().to_owned(), key, n.range().start)
        })
        .collect()
}

fn quoted_md5(body: &[u8]) -> String {
    format!("\"{:x}\"", Md5::digest(body))
}

async fn put_bytes(t: &Target, bucket: &str, key: &str, body: &'static [u8]) {
    t.client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from_static(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key}: {e:?}"));
}

async fn delete(t: &Target, bucket: &str, key: &str) {
    t.client
        .delete_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("deleting {bucket}/{key}: {e:?}"));
}

/// Enabled; `a` ← `1`, `a` ← `22`, `b` ← `3`, then `b` deleted.
async fn shape_fixture(t: &Target) -> String {
    let bucket = versioned_bucket(t).await;
    put_bytes(t, &bucket, "a", b"1").await;
    put_bytes(t, &bucket, "a", b"22").await;
    put_bytes(t, &bucket, "b", b"3").await;
    delete(t, &bucket, "b").await;
    bucket
}

async fn list_raw(t: &Target, bucket: &str, query: &str) -> RawResponse {
    t.raw()
        .request(Method::GET, &format!("/{bucket}?versions{query}"))
        .send()
        .await
}

fn page_entries(page: &ListObjectVersionsOutput) -> Vec<(String, String)> {
    let versions = page.versions().iter().map(|v| (v.key(), v.version_id()));
    let markers = page
        .delete_markers()
        .iter()
        .map(|m| (m.key(), m.version_id()));
    versions
        .chain(markers)
        .map(|(k, v)| {
            (
                k.expect("entry has a key").to_owned(),
                v.expect("entry has a version id").to_owned(),
            )
        })
        .collect()
}

fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, name: &str) {
    assert_eq!(resp.status, status, "{name}");
    assert_eq!(resp.error_code().as_deref(), Some(code), "{name}");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
#[tokio::test]
async fn list_versions_shape_and_order() {
    let t = case("list_versions_shape_and_order").await;
    let bucket = shape_fixture(&t).await;
    let listed = t.client.list_object_versions().bucket(&bucket).send().await;
    let raw = list_raw(&t, &bucket, "").await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    assert_eq!(listed.name(), Some(bucket.as_str()));
    assert_eq!(listed.prefix(), Some(""));
    assert_eq!(listed.max_keys(), Some(1000));
    assert_eq!(listed.is_truncated(), Some(false));
    assert!(listed.next_key_marker().is_none());
    assert!(listed.next_version_id_marker().is_none());
    assert_eq!(raw.status, StatusCode::OK);
    assert_eq!(xml_texts(&raw, &["KeyMarker"]), [""]);
    assert_eq!(xml_texts(&raw, &["VersionIdMarker"]), [""]);

    let versions = listed.versions();
    let got: Vec<(&str, i64, bool)> = versions
        .iter()
        .map(|v| (v.key().unwrap(), v.size().unwrap(), v.is_latest().unwrap()))
        .collect();
    assert_eq!(got, [("a", 2, true), ("a", 1, false), ("b", 1, false)]);
    for (v, body) in versions.iter().zip([&b"22"[..], b"1", b"3"]) {
        assert_eq!(v.e_tag(), Some(quoted_md5(body).as_str()), "{v:?}");
        assert_eq!(
            v.storage_class(),
            Some(&ObjectVersionStorageClass::Standard),
            "{v:?}"
        );
        assert!(v.owner().and_then(|o| o.id()).is_some(), "{v:?}");
        assert!(v.last_modified().is_some(), "{v:?}");
    }
    let markers = listed.delete_markers();
    assert_eq!(markers.len(), 1, "{markers:?}");
    let marker = &markers[0];
    assert_eq!(marker.key(), Some("b"));
    assert_eq!(marker.is_latest(), Some(true));
    assert!(marker.owner().and_then(|o| o.id()).is_some(), "{marker:?}");
    assert!(marker.last_modified().is_some(), "{marker:?}");

    let ids: Vec<&str> = versions
        .iter()
        .map(|v| v.version_id().unwrap())
        .chain([marker.version_id().unwrap()])
        .collect();
    let distinct: BTreeSet<&str> = ids.iter().copied().collect();
    assert_eq!(distinct.len(), 4, "{ids:?}");
    assert!(
        ids.iter().all(|id| !id.is_empty() && *id != "null"),
        "{ids:?}"
    );
}

// unverified: next markers name the last returned entry; a null version-id marker carries no sequence number, so if the key's null version is replaced or deleted between pages the next page repeats (never skips) that key's entries
#[tokio::test]
async fn list_versions_pagination() {
    let t = case("list_versions_pagination").await;
    let bucket = shape_fixture(&t).await;
    let mut pages = Vec::new();
    let (mut key_marker, mut version_id_marker) = (None, None);
    loop {
        let page = t
            .client
            .list_object_versions()
            .bucket(&bucket)
            .max_keys(2)
            .set_key_marker(key_marker)
            .set_version_id_marker(version_id_marker)
            .send()
            .await;
        let Ok(page) = page else {
            pages.push(page);
            break;
        };
        key_marker = page.next_key_marker().map(str::to_owned);
        version_id_marker = page.next_version_id_marker().map(str::to_owned);
        let done = page.is_truncated() != Some(true);
        pages.push(Ok(page));
        if done || pages.len() > 10 {
            break;
        }
    }
    t.destroy_bucket(&bucket).await;

    let pages: Vec<ListObjectVersionsOutput> = pages.into_iter().map(Result::unwrap).collect();
    let mut seen = Vec::new();
    for page in &pages {
        let entries = page_entries(page);
        assert!(
            entries.len() + page.common_prefixes().len() <= 2,
            "{page:?}"
        );
        seen.extend(entries);
    }
    let distinct: BTreeSet<&(String, String)> = seen.iter().collect();
    assert_eq!(seen.len(), 4, "{seen:?}");
    assert_eq!(distinct.len(), 4, "{seen:?}");
    let last = pages.last().unwrap();
    assert_eq!(last.is_truncated(), Some(false));
    assert!(last.next_key_marker().is_none());
    assert!(last.next_version_id_marker().is_none());
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
#[tokio::test]
async fn list_versions_key_marker_alone() {
    let t = case("list_versions_key_marker_alone").await;
    let bucket = shape_fixture(&t).await;
    let listed = t
        .client
        .list_object_versions()
        .bucket(&bucket)
        .key_marker("a")
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    assert_eq!(listed.key_marker(), Some("a"));
    let versions: Vec<&str> = listed.versions().iter().filter_map(|v| v.key()).collect();
    let markers: Vec<&str> = listed
        .delete_markers()
        .iter()
        .filter_map(|m| m.key())
        .collect();
    assert_eq!(versions, ["b"]);
    assert_eq!(markers, ["b"]);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
#[tokio::test]
async fn list_versions_prefix_and_delimiter() {
    let t = case("list_versions_prefix_and_delimiter").await;
    let bucket = versioned_bucket(&t).await;
    for key in ["x/1", "x/1", "x/2", "y"] {
        put(&t, &bucket, key, b"x").await;
    }
    let list = || t.client.list_object_versions().bucket(&bucket);
    let grouped = list().delimiter("/").send().await;
    let prefixed = list().prefix("x/").send().await;
    let first = list().delimiter("/").max_keys(1).send().await;
    let rest = list().delimiter("/").key_marker("x/").send().await;
    t.destroy_bucket(&bucket).await;

    let keys = |page: &ListObjectVersionsOutput| -> Vec<String> {
        page.versions()
            .iter()
            .filter_map(|v| v.key().map(str::to_owned))
            .collect()
    };
    let prefixes = |page: &ListObjectVersionsOutput| -> Vec<String> {
        page.common_prefixes()
            .iter()
            .filter_map(|p| p.prefix().map(str::to_owned))
            .collect()
    };
    let grouped = grouped.unwrap();
    assert_eq!(prefixes(&grouped), ["x/"]);
    assert_eq!(keys(&grouped), ["y"]);
    assert_eq!(grouped.delimiter(), Some("/"));
    let prefixed = prefixed.unwrap();
    assert_eq!(keys(&prefixed), ["x/1", "x/1", "x/2"]);
    assert!(prefixed.common_prefixes().is_empty());
    let first = first.unwrap();
    assert_eq!(prefixes(&first), ["x/"]);
    assert!(first.versions().is_empty());
    assert_eq!(first.is_truncated(), Some(true));
    assert_eq!(first.next_key_marker(), Some("x/"));
    let rest = rest.unwrap();
    assert_eq!(keys(&rest), ["y"]);
    assert!(rest.common_prefixes().is_empty());
    assert_eq!(rest.is_truncated(), Some(false));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
// source: observed on AWS 2026-11-30 run 2 (200: Prefix sp+ace/)
// unverified: Delimiter, KeyMarker, NextKeyMarker, Version Key and CommonPrefixes use the same encoder as Prefix
#[tokio::test]
async fn list_versions_encoding_type_url() {
    let t = case("list_versions_encoding_type_url").await;
    let bucket = versioned_bucket(&t).await;
    put_bytes(&t, &bucket, "sp ace/ü+", b"1").await;
    put_bytes(&t, &bucket, "sp ace/ü+", b"22").await;
    put_bytes(&t, &bucket, "sp ace/a b", b"3").await;
    let first = list_raw(
        &t,
        &bucket,
        "&encoding-type=url&prefix=sp%20ace%2F&delimiter=%20&max-keys=2",
    )
    .await;
    let next_id = xml_texts(&first, &["NextVersionIdMarker"]);
    let second = match next_id.first() {
        Some(id) => Some(
            list_raw(
                &t,
                &bucket,
                &format!(
                    "&encoding-type=url&prefix=sp%20ace%2F&delimiter=%20&max-keys=2\
                     &key-marker=sp%20ace%2F%C3%BC%2B&version-id-marker={id}"
                ),
            )
            .await,
        ),
        None => None,
    };
    t.destroy_bucket(&bucket).await;

    let encoded = "sp+ace/%C3%BC%2B";
    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(xml_texts(&first, &["EncodingType"]), ["url"]);
    assert_eq!(xml_texts(&first, &["Prefix"]), ["sp+ace/"]);
    assert_eq!(xml_texts(&first, &["Delimiter"]), ["+"]);
    assert_eq!(xml_texts(&first, &["KeyMarker"]), [""]);
    assert_eq!(xml_texts(&first, &["Version", "Key"]), [encoded]);
    assert_eq!(
        xml_texts(&first, &["CommonPrefixes", "Prefix"]),
        ["sp+ace/a+"]
    );
    assert_eq!(xml_texts(&first, &["IsTruncated"]), ["true"]);
    assert_eq!(xml_texts(&first, &["NextKeyMarker"]), [encoded]);
    let first_id = xml_texts(&first, &["Version", "VersionId"]);
    assert_eq!(next_id, first_id);

    let second = second.expect("first page has a NextVersionIdMarker");
    assert_eq!(second.status, StatusCode::OK);
    assert_eq!(xml_texts(&second, &["KeyMarker"]), [encoded]);
    assert_eq!(xml_texts(&second, &["VersionIdMarker"]), next_id);
    assert_eq!(xml_texts(&second, &["Version", "Key"]), [encoded]);
    assert!(xml_texts(&second, &["CommonPrefixes", "Prefix"]).is_empty());
    let second_id = xml_texts(&second, &["Version", "VersionId"]);
    assert_eq!(second_id.len(), 1);
    assert_ne!(second_id, first_id);
    assert_eq!(xml_texts(&second, &["IsTruncated"]), ["false"]);
}

// source: observed on AWS 2026-11-30 run 2 (200: MaxKeys 5000 echoed)
// unverified: a negative max-keys is 400 InvalidArgument, as in ListObjectsV2
#[tokio::test]
async fn list_versions_max_keys() {
    let t = case("list_versions_max_keys").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "a", b"x").await;
    put(&t, &bucket, "b", b"x").await;
    let list = || t.client.list_object_versions().bucket(&bucket);
    let zero = list().max_keys(0).send().await;
    let large = list().max_keys(5000).send().await;
    let negative = list_raw(&t, &bucket, "&max-keys=-1").await;
    t.destroy_bucket(&bucket).await;

    let zero = zero.unwrap();
    assert!(zero.versions().is_empty() && zero.delete_markers().is_empty());
    assert_eq!(zero.is_truncated(), Some(false));
    let large = large.unwrap();
    assert_eq!(large.max_keys(), Some(5000));
    assert_eq!(large.versions().len(), 2);
    assert_error(
        &negative,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "max-keys=-1",
    );
}

// unverified: 400 InvalidArgument for a version-id-marker without a key-marker and for a malformed version-id-marker, also when the key-marker lies inside a common prefix
#[tokio::test]
async fn list_versions_marker_errors() {
    let t = case("list_versions_marker_errors").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "a", b"x").await;
    let id = all_versions(&t, &bucket).await[0].version_id.clone();
    let alone = list_raw(&t, &bucket, &format!("&version-id-marker={id}")).await;
    let malformed = list_raw(&t, &bucket, "&key-marker=a&version-id-marker=abc").await;
    let in_prefix = list_raw(
        &t,
        &bucket,
        "&delimiter=%2F&key-marker=x%2F1&version-id-marker=abc",
    )
    .await;
    t.destroy_bucket(&bucket).await;

    for (name, resp) in [
        ("version-id-marker alone", &alone),
        ("malformed version-id-marker", &malformed),
        ("malformed marker inside a common prefix", &in_prefix),
    ] {
        assert_error(resp, StatusCode::BAD_REQUEST, "InvalidArgument", name);
    }
}

// unverified: a never-versioned bucket lists each object once with VersionId null and IsLatest true
#[tokio::test]
async fn list_versions_unversioned_bucket() {
    let t = case("list_versions_unversioned_bucket").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "a", b"x").await;
    put(&t, &bucket, "b", b"x").await;
    let listed = all_versions(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    let got: Vec<(&str, &str, bool, bool)> = listed
        .iter()
        .map(|l| {
            (
                l.key.as_str(),
                l.version_id.as_str(),
                l.is_latest,
                l.is_delete_marker,
            )
        })
        .collect();
    assert_eq!(
        got,
        [("a", "null", true, false), ("b", "null", true, false)]
    );
}

// unverified: 404 NoSuchBucket from ListObjectVersions on a missing bucket
#[tokio::test]
async fn list_versions_missing_bucket() {
    let t = case("list_versions_missing_bucket").await;
    let resp = list_raw(&t, &conformance::random_bucket_name(), "").await;

    assert_error(
        &resp,
        StatusCode::NOT_FOUND,
        "NoSuchBucket",
        "missing bucket",
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
#[tokio::test]
async fn list_versions_interleaves_markers_and_versions() {
    let t = case("list_versions_interleaves_markers_and_versions").await;
    if !t.is_aws {
        return;
    }
    let bucket = shape_fixture(&t).await;
    let raw = list_raw(&t, &bucket, "").await;
    t.destroy_bucket(&bucket).await;

    let entries = entry_offsets(&raw);
    let offset = |tag: &str, key: &str| -> Vec<usize> {
        entries
            .iter()
            .filter(|(t, k, _)| t == tag && k == key)
            .map(|(_, _, at)| *at)
            .collect()
    };
    let last_a = *offset("Version", "a").last().expect("versions of a");
    let marker_b = offset("DeleteMarker", "b")[0];
    let version_b = offset("Version", "b")[0];
    assert!(last_a < marker_b && marker_b < version_b, "{entries:?}");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
#[tokio::test]
async fn list_versions_xml_order_current_behavior() {
    let t = case("list_versions_xml_order_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = shape_fixture(&t).await;
    let raw = list_raw(&t, &bucket, "").await;
    t.destroy_bucket(&bucket).await;

    let entries = entry_offsets(&raw);
    let marker = entries
        .iter()
        .find(|(tag, _, _)| tag == "DeleteMarker")
        .map(|(_, _, at)| *at)
        .expect("a DeleteMarker element");
    let versions: Vec<usize> = entries
        .iter()
        .filter(|(tag, _, _)| tag == "Version")
        .map(|(_, _, at)| *at)
        .collect();
    assert_eq!(versions.len(), 3, "{entries:?}");
    assert!(versions.iter().all(|at| marker < *at), "{entries:?}");
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
#[tokio::test]
async fn list_versions_unsupported_inputs_are_501() {
    let t = case("list_versions_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for (name, value) in [
        ("x-amz-request-payer", "requester"),
        ("x-amz-optional-object-attributes", "RestoreStatus"),
    ] {
        let resp = t
            .raw()
            .request(Method::GET, &format!("/{bucket}?versions"))
            .header(name, value)
            .send()
            .await;
        results.push((name, resp));
    }
    t.destroy_bucket(&bucket).await;

    for (name, resp) in results {
        assert_error(&resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", name);
    }
}

// unverified: a listing resumes exactly after next markers that name versions deleted since the previous page
#[tokio::test]
async fn delete_everything_page_by_page() {
    let t = case("delete_everything_page_by_page").await;
    let bucket = versioned_bucket(&t).await;
    for i in 0..5 {
        for _ in 0..3 {
            put(&t, &bucket, &format!("k{i}"), b"x").await;
        }
    }
    delete(&t, &bucket, "k1").await;
    delete(&t, &bucket, "k3").await;

    let mut statuses = Vec::new();
    let mut page_sizes = Vec::new();
    let (mut key_marker, mut version_id_marker) = (None, None);
    loop {
        let page = t
            .client
            .list_object_versions()
            .bucket(&bucket)
            .max_keys(4)
            .set_key_marker(key_marker)
            .set_version_id_marker(version_id_marker)
            .send()
            .await
            .unwrap_or_else(|e| panic!("listing versions of {bucket}: {e:?}"));
        let entries = page_entries(&page);
        page_sizes.push(entries.len());
        for (key, id) in entries {
            let resp = t
                .raw()
                .request(Method::DELETE, &format!("/{bucket}/{key}?versionId={id}"))
                .send()
                .await;
            statuses.push((key, id, resp.status));
        }
        if page.is_truncated() != Some(true) || page_sizes.len() > 10 {
            break;
        }
        key_marker = page.next_key_marker().map(str::to_owned);
        version_id_marker = page.next_version_id_marker().map(str::to_owned);
    }
    let left = all_versions(&t, &bucket).await;
    let delete_bucket = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}"))
        .send()
        .await;
    if delete_bucket.status != StatusCode::NO_CONTENT {
        t.destroy_bucket(&bucket).await;
    }

    assert!(page_sizes.iter().all(|n| *n <= 4), "{page_sizes:?}");
    assert_eq!(statuses.len(), 17, "{statuses:?}");
    assert!(
        statuses
            .iter()
            .all(|(_, _, s)| *s == StatusCode::NO_CONTENT),
        "{statuses:?}"
    );
    assert!(left.is_empty(), "{left:?}");
    assert_eq!(delete_bucket.status, StatusCode::NO_CONTENT);
}
