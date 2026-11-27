use std::path::Path;

use mucket_store::{
    Bucket, Deletion, ListQuery, ObjectMeta, Store, StoreError, StoreOptions, UploadListQuery,
    VersionListPage, VersionListQuery, VersionSelector,
};

fn open(dir: &Path) -> Store {
    Store::open(
        dir,
        StoreOptions {
            fsync: false,
            ..StoreOptions::default()
        },
    )
    .unwrap()
}

async fn put(s: &Store, b: &Bucket, key: &str) -> String {
    let mut w = s.begin_blob().await.unwrap();
    w.write(key.as_bytes()).await.unwrap();
    let blob = w.finish().await.unwrap();
    s.put_object(b, key, blob, ObjectMeta::default())
        .await
        .unwrap()
        .version_id
}

fn entry(key: &str, version_id: &str) -> (String, String) {
    (key.to_owned(), version_id.to_owned())
}

/// `a`: V1, V2 · `b`: V1, M · `c/1`: V1 · `c/2`: V1, V2 · `d`: null, V1. Returns the expected
/// full listing order as (key, version id).
async fn fixture(s: &Store) -> (Bucket, Vec<(String, String)>) {
    let b = s.create_bucket("b").await.unwrap();
    let d_null = put(s, &b, "d").await;
    s.set_bucket_versioning(&b, true).await.unwrap();
    let a1 = put(s, &b, "a").await;
    let a2 = put(s, &b, "a").await;
    let b1 = put(s, &b, "b").await;
    let m = match s
        .delete_object(&b, "b", &VersionSelector::Latest)
        .await
        .unwrap()
    {
        Deletion::MarkerCreated { version_id } => version_id,
        other => panic!("expected a marker, got {other:?}"),
    };
    let c1 = put(s, &b, "c/1").await;
    let c21 = put(s, &b, "c/2").await;
    let c22 = put(s, &b, "c/2").await;
    let d1 = put(s, &b, "d").await;
    let e = vec![
        entry("a", &a2),
        entry("a", &a1),
        entry("b", &m),
        entry("b", &b1),
        entry("c/1", &c1),
        entry("c/2", &c22),
        entry("c/2", &c21),
        entry("d", &d1),
        entry("d", &d_null),
    ];
    (b, e)
}

fn q(key_marker: Option<&str>, version_id_marker: Option<&str>, max_keys: u32) -> VersionListQuery {
    VersionListQuery {
        key_marker: key_marker.map(str::to_owned),
        version_id_marker: version_id_marker.map(str::to_owned),
        max_keys,
        ..VersionListQuery::default()
    }
}

fn entries(p: &VersionListPage) -> Vec<(String, String)> {
    p.versions
        .iter()
        .map(|v| (v.key.clone(), v.version_id.clone()))
        .collect()
}

fn selector(s: &Store, version_id: &str) -> VersionSelector {
    s.version_selector(Some(version_id)).unwrap()
}

async fn delete_found(s: &Store, b: &Bucket, (key, version_id): &(String, String)) {
    match s
        .delete_object(b, key, &selector(s, version_id))
        .await
        .unwrap()
    {
        Deletion::VersionRemoved { found: true, .. } => {}
        other => panic!("delete of {key} {version_id}: {other:?}"),
    }
}

#[tokio::test]
async fn orders_by_key_then_newest_first() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let p = s.list_versions(&b, q(None, None, 1000)).await.unwrap();
    assert_eq!(entries(&p), e);
    let latest: Vec<bool> = p.versions.iter().map(|v| v.is_latest).collect();
    assert_eq!(
        latest,
        [true, false, true, false, true, true, false, true, false]
    );
    let markers: Vec<bool> = p.versions.iter().map(|v| v.is_delete_marker).collect();
    assert_eq!(
        markers,
        [false, false, true, false, false, false, false, false, false]
    );
    assert!(p.common_prefixes.is_empty());
    assert!(!p.is_truncated);
    assert!(p.next_key_marker.is_none() && p.next_version_id_marker.is_none());
}

#[tokio::test]
async fn pages_on_key_and_version_markers() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let mut all = Vec::new();
    let (mut key, mut vid) = (None, None);
    loop {
        let p = s
            .list_versions(&b, q(key.as_deref(), vid.as_deref(), 2))
            .await
            .unwrap();
        let got = entries(&p);
        all.extend(got.clone());
        if !p.is_truncated {
            break;
        }
        let last = got.last().unwrap();
        assert_eq!(p.next_key_marker.as_ref(), Some(&last.0));
        assert_eq!(p.next_version_id_marker.as_ref(), Some(&last.1));
        key = p.next_key_marker;
        vid = p.next_version_id_marker;
    }
    assert_eq!(all, e);
}

#[tokio::test]
async fn marker_naming_a_deleted_version_resumes_exactly() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let p = s.list_versions(&b, q(None, None, 3)).await.unwrap();
    assert_eq!(entries(&p), e[..3]);
    for x in &e[..3] {
        delete_found(&s, &b, x).await;
    }
    let p2 = s
        .list_versions(
            &b,
            q(
                p.next_key_marker.as_deref(),
                p.next_version_id_marker.as_deref(),
                1000,
            ),
        )
        .await
        .unwrap();
    assert_eq!(p.next_key_marker.as_deref(), Some("b"));
    assert_eq!(entries(&p2)[0], e[3]);

    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let mut deleted = Vec::new();
    let (mut key, mut vid) = (None, None);
    loop {
        let p = s
            .list_versions(&b, q(key.as_deref(), vid.as_deref(), 4))
            .await
            .unwrap();
        for x in entries(&p) {
            delete_found(&s, &b, &x).await;
            deleted.push(x);
        }
        if !p.is_truncated {
            break;
        }
        key = p.next_key_marker;
        vid = p.next_version_id_marker;
    }
    assert_eq!(deleted, e);
    let p = s.list_versions(&b, q(None, None, 1000)).await.unwrap();
    assert!(p.versions.is_empty());
    assert_eq!(s.version_invariant_violations().await.unwrap(), 0);
}

#[tokio::test]
async fn key_marker_alone_skips_the_whole_key() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let p = s.list_versions(&b, q(Some("a"), None, 1000)).await.unwrap();
    assert_eq!(entries(&p), e[2..]);
}

#[tokio::test]
async fn null_version_id_marker() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let p = s
        .list_versions(&b, q(Some("d"), Some(&e[7].1), 1000))
        .await
        .unwrap();
    assert_eq!(entries(&p), [e[8].clone()]);
    let p = s
        .list_versions(&b, q(Some("d"), Some("null"), 1000))
        .await
        .unwrap();
    assert!(p.versions.is_empty());
    s.delete_object(&b, "d", &VersionSelector::Null)
        .await
        .unwrap();
    let p = s
        .list_versions(&b, q(Some("d"), Some("null"), 1000))
        .await
        .unwrap();
    assert_eq!(entries(&p), [e[7].clone()]);
}

#[tokio::test]
async fn delimiter_groups_and_counts_once() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let with_delim = |key_marker: Option<&str>, max_keys| VersionListQuery {
        delimiter: Some("/".to_owned()),
        ..q(key_marker, None, max_keys)
    };
    for i in 0..300 {
        put(&s, &b, &format!("c/x{i:03}")).await;
    }
    let p = s.list_versions(&b, with_delim(None, 1000)).await.unwrap();
    let fetched = s.last_list_rows_fetched();
    assert!((1..30).contains(&fetched), "fetched {fetched} rows");
    let mut want = e[..4].to_vec();
    want.extend_from_slice(&e[7..]);
    assert_eq!(entries(&p), want);
    assert_eq!(p.common_prefixes, ["c/"]);
    assert!(!p.is_truncated);

    let p = s.list_versions(&b, with_delim(None, 5)).await.unwrap();
    assert_eq!(entries(&p), e[..4]);
    assert_eq!(p.common_prefixes, ["c/"]);
    assert!(p.is_truncated);
    assert_eq!(p.next_key_marker.as_deref(), Some("c/"));
    assert_eq!(p.next_version_id_marker, None);

    let p = s
        .list_versions(&b, with_delim(p.next_key_marker.as_deref(), 5))
        .await
        .unwrap();
    assert_eq!(entries(&p), e[7..]);
    assert!(p.common_prefixes.is_empty());
    assert!(!p.is_truncated);
}

#[tokio::test]
async fn prefix_filter() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    for delimiter in [None, Some("/".to_owned())] {
        let p = s
            .list_versions(
                &b,
                VersionListQuery {
                    prefix: "c/".to_owned(),
                    delimiter,
                    max_keys: 1000,
                    ..VersionListQuery::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(entries(&p), e[4..7]);
        assert!(p.common_prefixes.is_empty());
    }
}

#[tokio::test]
async fn malformed_version_marker_is_invalid() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, _) = fixture(&s).await;
    let r = s.list_versions(&b, q(Some("a"), Some("abc"), 1000)).await;
    assert!(matches!(r, Err(StoreError::InvalidVersionId)), "{r:?}");
}

#[tokio::test]
async fn unversioned_bucket_lists_null_versions() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("b").await.unwrap();
    for k in ["x", "y", "z"] {
        put(&s, &b, k).await;
    }
    let p = s.list_versions(&b, q(None, None, 1000)).await.unwrap();
    let got: Vec<(&str, &str, bool)> = p
        .versions
        .iter()
        .map(|v| (v.key.as_str(), v.version_id.as_str(), v.is_latest))
        .collect();
    assert_eq!(
        got,
        [
            ("x", "null", true),
            ("y", "null", true),
            ("z", "null", true)
        ]
    );
}

#[tokio::test]
async fn zero_limits_still_check_the_bucket() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("b").await.unwrap();
    let versions = VersionListQuery::default();
    let objects = ListQuery::default();
    let uploads = UploadListQuery::default();
    let p = s.list_versions(&b, versions.clone()).await.unwrap();
    assert!(p.versions.is_empty() && p.common_prefixes.is_empty() && !p.is_truncated);
    let p = s.list_objects(&b, objects.clone()).await.unwrap();
    assert!(p.objects.is_empty() && p.common_prefixes.is_empty() && !p.is_truncated);
    let p = s.list_uploads(&b, uploads.clone()).await.unwrap();
    assert!(p.uploads.is_empty() && p.common_prefixes.is_empty() && !p.is_truncated);
    s.delete_bucket("b").await.unwrap();
    assert!(matches!(
        s.list_versions(&b, versions).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert!(matches!(
        s.list_objects(&b, objects).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert!(matches!(
        s.list_uploads(&b, uploads).await,
        Err(StoreError::NoSuchBucket)
    ));
}

#[tokio::test]
async fn pages_inside_one_key() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("b").await.unwrap();
    s.set_bucket_versioning(&b, true).await.unwrap();
    let mut want = Vec::new();
    for _ in 0..10 {
        want.push(entry("k", &put(&s, &b, "k").await));
    }
    want.reverse();
    want.push(entry("l", &put(&s, &b, "l").await));
    let mut all = Vec::new();
    let mut sizes = Vec::new();
    let (mut key, mut vid) = (None, None);
    loop {
        let p = s
            .list_versions(&b, q(key.as_deref(), vid.as_deref(), 3))
            .await
            .unwrap();
        sizes.push(p.versions.len());
        all.extend(entries(&p));
        if !p.is_truncated {
            break;
        }
        key = p.next_key_marker;
        vid = p.next_version_id_marker;
    }
    assert_eq!(sizes, [3, 3, 3, 2]);
    assert_eq!(all, want);
}

#[tokio::test]
async fn key_marker_of_a_vanished_key() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let p = s
        .list_versions(&b, q(Some("bb"), None, 1000))
        .await
        .unwrap();
    assert_eq!(entries(&p), e[4..]);
    for x in &e[..2] {
        delete_found(&s, &b, x).await;
    }
    let p = s.list_versions(&b, q(Some("a"), None, 1000)).await.unwrap();
    assert_eq!(entries(&p), e[2..]);
    let p = s
        .list_versions(&b, q(Some("a"), Some(&e[0].1), 1000))
        .await
        .unwrap();
    assert_eq!(entries(&p), e[2..]);
}

#[tokio::test]
async fn key_marker_outside_the_prefix() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    let with_prefix = |key_marker| VersionListQuery {
        prefix: "c/".to_owned(),
        ..q(Some(key_marker), None, 1000)
    };
    let p = s.list_versions(&b, with_prefix("a")).await.unwrap();
    assert_eq!(entries(&p), e[4..7]);
    let p = s.list_versions(&b, with_prefix("z")).await.unwrap();
    assert!(p.versions.is_empty() && p.common_prefixes.is_empty() && !p.is_truncated);
}

#[tokio::test]
async fn version_marker_inside_a_common_prefix_is_ignored() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let (b, e) = fixture(&s).await;
    for (key, version_id) in [&e[4], &e[5], &e[6]] {
        let p = s
            .list_versions(
                &b,
                VersionListQuery {
                    delimiter: Some("/".to_owned()),
                    ..q(Some(key), Some(version_id), 1000)
                },
            )
            .await
            .unwrap();
        assert_eq!(entries(&p), e[7..], "{key} {version_id}");
        assert!(p.common_prefixes.is_empty());
    }
}
