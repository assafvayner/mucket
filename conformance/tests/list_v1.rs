use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::ObjectStorageClass;
use conformance::{RawResponse, Target, case, put};
use http::{Method, StatusCode};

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
async fn list_v1_preserves_carriage_returns_in_xml() {
    let t = case("list_v1_preserves_carriage_returns_in_xml").await;
    let bucket = fixture_bucket(&t, &["a", "b\r\n<&", "c"]).await;
    let listed = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?marker=b%0D&delimiter=%2F&max-keys=1"),
        )
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(listed.status, StatusCode::OK);
    assert!(!listed.body.contains(&b'\r'), "raw carriage return in XML");
    assert_eq!(xml_texts(&listed, &["Marker"]), ["b\r"]);
    assert_eq!(xml_texts(&listed, &["Contents", "Key"]), ["b\r\n<&"]);
    assert_eq!(xml_texts(&listed, &["NextMarker"]), ["b\r\n<&"]);
}

#[tokio::test]
async fn list_v1_response_shape() {
    let t = case("list_v1_response_shape").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let listed = t.client.list_objects().bucket(&bucket).send().await;
    let buckets = t.client.list_buckets().send().await;
    t.destroy_bucket(&bucket).await;

    let listed = listed.unwrap();
    let owner_id = buckets
        .unwrap()
        .owner()
        .and_then(|o| o.id())
        .expect("bucket owner id")
        .to_owned();
    assert_eq!(listed.name(), Some(bucket.as_str()));
    assert_eq!(listed.prefix(), Some(""));
    assert_eq!(listed.marker(), Some(""));
    assert_eq!(listed.max_keys(), Some(1000));
    assert_eq!(listed.is_truncated(), Some(false));
    assert!(listed.next_marker().is_none());
    assert!(listed.delimiter().is_none());
    assert!(listed.common_prefixes().is_empty());
    let keys: Vec<&str> = listed.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, sorted(&FIXTURE));
    for object in listed.contents() {
        assert_eq!(
            object.owner().and_then(|o| o.id()),
            Some(owner_id.as_str()),
            "{object:?}"
        );
        assert_eq!(
            object.storage_class(),
            Some(&ObjectStorageClass::Standard),
            "{object:?}"
        );
        assert_eq!(object.size(), Some(1));
        assert!(object.e_tag().is_some() && object.last_modified().is_some());
    }
}

#[tokio::test]
async fn list_v1_marker_pagination_without_delimiter() {
    let t = case("list_v1_marker_pagination_without_delimiter").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let mut pages = Vec::new();
    let mut marker: Option<String> = None;
    loop {
        let page = t
            .client
            .list_objects()
            .bucket(&bucket)
            .max_keys(3)
            .set_marker(marker.clone())
            .send()
            .await;
        let Ok(page) = page else {
            pages.push(page);
            break;
        };
        marker = page
            .contents()
            .last()
            .and_then(|o| o.key().map(str::to_owned));
        let done = !page.is_truncated().unwrap_or(false);
        pages.push(Ok(page));
        if done || pages.len() > 10 {
            break;
        }
    }
    t.destroy_bucket(&bucket).await;

    let last = pages.len() - 1;
    let mut all = Vec::new();
    for (i, page) in pages.into_iter().enumerate() {
        let page = page.unwrap();
        assert!(page.next_marker().is_none(), "page {i}");
        assert_eq!(page.is_truncated(), Some(i < last), "page {i}");
        all.extend(
            page.contents()
                .iter()
                .filter_map(|o| o.key().map(str::to_owned)),
        );
    }
    assert_eq!(all, sorted(&FIXTURE));
}

#[tokio::test]
async fn list_v1_next_marker_with_delimiter() {
    let t = case("list_v1_next_marker_with_delimiter").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let first = t
        .client
        .list_objects()
        .bucket(&bucket)
        .delimiter("/")
        .max_keys(2)
        .send()
        .await;
    let from_prefix = t
        .client
        .list_objects()
        .bucket(&bucket)
        .delimiter("/")
        .marker("a/")
        .send()
        .await;
    let mut visited = Vec::new();
    let mut marker: Option<String> = None;
    let mut error = None;
    for _ in 0..10 {
        let page = t
            .client
            .list_objects()
            .bucket(&bucket)
            .delimiter("/")
            .max_keys(2)
            .set_marker(marker.clone())
            .send()
            .await;
        match page {
            Ok(page) => {
                visited.extend(
                    page.contents()
                        .iter()
                        .filter_map(|o| o.key())
                        .map(str::to_owned),
                );
                visited.extend(
                    page.common_prefixes()
                        .iter()
                        .filter_map(|p| p.prefix())
                        .map(str::to_owned),
                );
                if !page.is_truncated().unwrap_or(false) {
                    break;
                }
                marker = page.next_marker().map(str::to_owned);
            }
            Err(e) => {
                error = Some(e);
                break;
            }
        }
    }
    t.destroy_bucket(&bucket).await;

    assert!(error.is_none(), "{error:?}");
    let first = first.unwrap();
    let keys: Vec<&str> = first.contents().iter().filter_map(|o| o.key()).collect();
    assert_eq!(keys, ["a"]);
    let prefixes: Vec<&str> = first
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect();
    assert_eq!(prefixes, ["a/"]);
    assert_eq!(first.is_truncated(), Some(true));
    assert_eq!(first.next_marker(), Some("a/"));

    let from_prefix = from_prefix.unwrap();
    let keys: Vec<&str> = from_prefix
        .contents()
        .iter()
        .filter_map(|o| o.key())
        .collect();
    assert_eq!(keys.first(), Some(&"b"));
    assert_eq!(from_prefix.marker(), Some("a/"));
    assert!(
        from_prefix
            .common_prefixes()
            .iter()
            .all(|p| p.prefix() != Some("a/"))
    );

    visited.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert_eq!(visited, ["a", "a/", "b", "c/", "~", "é"]);
}

// source: observed on AWS 2026-11-30 run 2 (200: Prefix sp+ace/)
// unverified: Delimiter, Marker, NextMarker, Contents Key and CommonPrefixes use the same encoder as Prefix
#[tokio::test]
async fn list_v1_encoding_type_url() {
    let t = case("list_v1_encoding_type_url").await;
    let bucket = fixture_bucket(&t, &["sp ace/ü+", "sp ace/ü+/z", "other", "z+z"]).await;
    let by_prefix = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?encoding-type=url&prefix=sp%20ace%2F&delimiter=%C3%BC"),
        )
        .send()
        .await;
    let after_marker = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?encoding-type=url&marker=sp%20ace%2F%C3%BC%2B"),
        )
        .send()
        .await;
    let truncated = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?encoding-type=url&delimiter=%2F&max-keys=1&marker=other"),
        )
        .send()
        .await;
    let keys = t
        .raw()
        .request(
            Method::GET,
            &format!("/{bucket}?encoding-type=url&max-keys=1"),
        )
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(by_prefix.status, StatusCode::OK, "{:?}", by_prefix.body);
    assert_eq!(xml_texts(&by_prefix, &["EncodingType"]), ["url"]);
    assert_eq!(xml_texts(&by_prefix, &["Prefix"]), ["sp+ace/"]);
    assert_eq!(xml_texts(&by_prefix, &["Delimiter"]), ["%C3%BC"]);
    assert_eq!(
        xml_texts(&by_prefix, &["CommonPrefixes", "Prefix"]),
        ["sp+ace/%C3%BC"]
    );
    assert_eq!(xml_texts(&after_marker, &["Marker"]), ["sp+ace/%C3%BC%2B"]);
    assert_eq!(
        xml_texts(&after_marker, &["Contents", "Key"]),
        ["sp+ace/%C3%BC%2B/z", "z%2Bz"]
    );
    assert_eq!(xml_texts(&truncated, &["IsTruncated"]), ["true"]);
    assert_eq!(xml_texts(&truncated, &["NextMarker"]), ["sp+ace/"]);
    assert_eq!(xml_texts(&truncated, &["Delimiter"]), ["/"]);
    assert_eq!(xml_texts(&keys, &["Contents", "Key"]), ["other"]);
}

// source: observed on AWS 2026-11-30 run 2 (200: MaxKeys 5000 echoed)
// unverified: the rows around the echo: max-keys=0 lists nothing untruncated, max-keys=5000 lists all 8 keys, max-keys=-1 is 400 InvalidArgument
#[tokio::test]
async fn list_v1_max_keys() {
    let t = case("list_v1_max_keys").await;
    let bucket = fixture_bucket(&t, &FIXTURE).await;
    let zero = t
        .client
        .list_objects()
        .bucket(&bucket)
        .max_keys(0)
        .send()
        .await;
    let large = t
        .client
        .list_objects()
        .bucket(&bucket)
        .max_keys(5000)
        .send()
        .await;
    let negative = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?max-keys=-1"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let zero = zero.unwrap();
    assert_eq!(zero.max_keys(), Some(0));
    assert!(zero.contents().is_empty());
    assert_eq!(zero.is_truncated(), Some(false));
    assert!(zero.next_marker().is_none());
    let large = large.unwrap();
    assert_eq!(large.max_keys(), Some(5000));
    assert_eq!(large.contents().len(), 8);
    assert_eq!(negative.status, StatusCode::BAD_REQUEST);
    assert_eq!(negative.error_code().as_deref(), Some("InvalidArgument"));
}

#[tokio::test]
async fn list_v1_missing_bucket() {
    let t = case("list_v1_missing_bucket").await;
    let listed = t
        .client
        .list_objects()
        .bucket(conformance::random_bucket_name())
        .send()
        .await;

    let err = listed.unwrap_err();
    assert_eq!(err.code(), Some("NoSuchBucket"), "{err:?}");
    assert_eq!(err.raw_response().map(|r| r.status().as_u16()), Some(404));
}
