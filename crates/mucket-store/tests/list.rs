use mucket_store::{Bucket, ListPage, ListQuery, ObjectMeta, Store, StoreError, StoreOptions};

async fn setup(keys: &[&str]) -> (tempfile::TempDir, Store, Bucket) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
    let bucket = store.create_bucket("b").await.unwrap();
    for k in keys {
        put(&store, &bucket, k).await;
    }
    (dir, store, bucket)
}

async fn setup_fast() -> (tempfile::TempDir, Store, Bucket) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(
        dir.path(),
        StoreOptions {
            fsync: false,
            ..StoreOptions::default()
        },
    )
    .unwrap();
    let bucket = store.create_bucket("b").await.unwrap();
    (dir, store, bucket)
}

async fn put(store: &Store, bucket: &Bucket, key: &str) {
    let mut w = store.begin_blob().await.unwrap();
    w.write(b"x").await.unwrap();
    let blob = w.finish().await.unwrap();
    store
        .put_object(bucket, key, blob, ObjectMeta::default())
        .await
        .unwrap();
}

const FIXTURE: [&str; 8] = ["a", "a/b", "a/c/d", "b", "c/x", "c/y", "é", "~"];

fn keys(p: &ListPage) -> Vec<&str> {
    p.objects.iter().map(|o| o.key.as_str()).collect()
}

fn q(prefix: &str, delimiter: Option<&str>, max_keys: u32) -> ListQuery {
    ListQuery {
        prefix: prefix.to_owned(),
        delimiter: delimiter.map(str::to_owned),
        max_keys,
        ..ListQuery::default()
    }
}

#[tokio::test]
async fn flat_list_is_byte_ordered() {
    let (_d, s, b) = setup(&FIXTURE).await;
    let p = s.list_objects(&b, q("", None, 1000)).await.unwrap();
    assert_eq!(keys(&p), ["a", "a/b", "a/c/d", "b", "c/x", "c/y", "~", "é"]);
    assert!(p.common_prefixes.is_empty());
    assert!(!p.is_truncated);
    assert!(p.next_continuation.is_none());
}

#[tokio::test]
async fn delimiter_groups() {
    let (_d, s, b) = setup(&FIXTURE).await;
    let p = s.list_objects(&b, q("", Some("/"), 1000)).await.unwrap();
    assert_eq!(keys(&p), ["a", "b", "~", "é"]);
    assert_eq!(p.common_prefixes, ["a/", "c/"]);
}

#[tokio::test]
async fn prefix_with_delimiter() {
    let (_d, s, b) = setup(&FIXTURE).await;
    let p = s.list_objects(&b, q("a/", Some("/"), 1000)).await.unwrap();
    assert_eq!(keys(&p), ["a/b"]);
    assert_eq!(p.common_prefixes, ["a/c/"]);
}

#[tokio::test]
async fn multi_char_delimiter() {
    let (_d, s, b) = setup(&FIXTURE).await;
    let p = s.list_objects(&b, q("", Some("/c"), 1000)).await.unwrap();
    assert_eq!(p.common_prefixes, ["a/c"]);
    assert_eq!(keys(&p), ["a", "a/b", "b", "c/x", "c/y", "~", "é"]);
}

#[tokio::test]
async fn max_keys_zero() {
    let (_d, s, b) = setup(&FIXTURE).await;
    let p = s.list_objects(&b, q("", None, 0)).await.unwrap();
    assert!(p.objects.is_empty() && p.common_prefixes.is_empty());
    assert!(!p.is_truncated);
    assert!(p.next_continuation.is_none());
}

async fn collect(
    s: &Store,
    b: &Bucket,
    delimiter: Option<&str>,
    page: u32,
) -> (Vec<String>, Vec<String>) {
    let mut objects = Vec::new();
    let mut prefixes = Vec::new();
    let mut token = None;
    loop {
        let mut query = q("", delimiter, page);
        query.continuation = token;
        let p = s.list_objects(b, query).await.unwrap();
        assert!(p.objects.len() + p.common_prefixes.len() <= page as usize);
        assert_eq!(p.is_truncated, p.next_continuation.is_some());
        objects.extend(p.objects.iter().map(|o| o.key.clone()));
        prefixes.extend(p.common_prefixes.clone());
        if !p.is_truncated {
            return (objects, prefixes);
        }
        token = p.next_continuation;
    }
}

#[tokio::test]
async fn pagination_visits_everything_once() {
    let (_d, s, b) = setup(&FIXTURE).await;
    for delimiter in [None, Some("/")] {
        let whole = s.list_objects(&b, q("", delimiter, 1000)).await.unwrap();
        let want_objects: Vec<String> = whole.objects.iter().map(|o| o.key.clone()).collect();
        for page in 1..=9 {
            let (objects, prefixes) = collect(&s, &b, delimiter, page).await;
            assert_eq!(objects, want_objects, "page {page} delimiter {delimiter:?}");
            assert_eq!(
                prefixes, whole.common_prefixes,
                "page {page} delimiter {delimiter:?}"
            );
        }
    }
}

#[tokio::test]
async fn page_ending_on_common_prefix_does_not_repeat_it() {
    let (_d, s, b) = setup(&FIXTURE).await;
    let p1 = s.list_objects(&b, q("", Some("/"), 2)).await.unwrap();
    assert_eq!(keys(&p1), ["a"]);
    assert_eq!(p1.common_prefixes, ["a/"]);
    assert!(p1.is_truncated);
    let mut query = q("", Some("/"), 2);
    query.continuation = p1.next_continuation;
    let p2 = s.list_objects(&b, query).await.unwrap();
    assert_eq!(keys(&p2), ["b"]);
    assert_eq!(p2.common_prefixes, ["c/"]);
}

#[tokio::test]
async fn start_after_inside_common_prefix() {
    let (_d, s, b) = setup(&FIXTURE).await;
    let mut query = q("", Some("/"), 1000);
    query.start_after = Some("a/b".to_owned());
    let p = s.list_objects(&b, query).await.unwrap();
    assert_eq!(p.common_prefixes, ["c/"]);
    assert_eq!(keys(&p), ["b", "~", "é"]);
}

#[tokio::test]
async fn start_after_equal_to_common_prefix_skips_it() {
    let (_d, s, b) = setup(&FIXTURE).await;
    let mut query = q("", Some("/"), 1000);
    query.start_after = Some("a/".to_owned());
    let p = s.list_objects(&b, query).await.unwrap();
    assert_eq!(p.common_prefixes, ["c/"]);
    assert_eq!(keys(&p), ["b", "~", "é"]);
}

#[tokio::test]
async fn two_thousand_five_hundred_keys() {
    let (_d, store, b) = setup_fast().await;
    for i in 0..2500 {
        put(&store, &b, &format!("k{i:05}")).await;
    }
    let mut sizes = Vec::new();
    let mut seen = Vec::new();
    let mut token = None;
    loop {
        let mut query = q("", None, 1000);
        query.continuation = token;
        let p = store.list_objects(&b, query).await.unwrap();
        sizes.push(p.objects.len());
        seen.extend(p.objects.iter().map(|o| o.key.clone()));
        if !p.is_truncated {
            break;
        }
        token = p.next_continuation;
    }
    assert_eq!(sizes, [1000, 1000, 500]);
    assert!(seen.windows(2).all(|w| w[0] < w[1]));
}

#[tokio::test]
async fn garbage_token_is_rejected() {
    let (_d, s, b) = setup(&FIXTURE).await;
    for token in ["", "garbage", "1.", "1.!!!", "2.AGE", "1.Ag"] {
        let mut query = q("", None, 10);
        query.continuation = Some(token.to_owned());
        let r = s.list_objects(&b, query).await;
        assert!(
            matches!(r, Err(StoreError::InvalidContinuationToken)),
            "token {token:?}"
        );
    }
}

#[tokio::test]
async fn common_prefix_with_many_children_is_one_seek() {
    let (_d, store, b) = setup_fast().await;
    for i in 0..5000 {
        put(&store, &b, &format!("big/{i:05}")).await;
    }
    put(&store, &b, "z").await;
    let p = store.list_objects(&b, q("", Some("/"), 2)).await.unwrap();
    assert_eq!(p.common_prefixes, ["big/"]);
    assert_eq!(keys(&p), ["z"]);
    assert!(!p.is_truncated);
    let fetched = store.last_list_rows_fetched();
    assert!(fetched < 10, "fetched {fetched} rows");
}
