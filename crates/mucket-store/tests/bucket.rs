use std::collections::BTreeMap;

use mucket_store::{
    ListQuery, ObjectMeta, PublicAccessBlock, Store, StoreError, StoreOptions, VersionSelector,
};

fn open(dir: &std::path::Path) -> Store {
    Store::open(dir, StoreOptions::default()).unwrap()
}

#[tokio::test]
async fn bucket_page_uses_exclusive_cursor_and_stops_at_prefix_end() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for name in ["aa", "p-00", "p-01", "p-02", "p-03", "q-00"] {
        store.create_bucket(name).await.unwrap();
    }
    for (after, limit, expected) in [
        (Some("a"), Some(2), &["p-00", "p-01"][..]),
        (Some("p-01"), None, &["p-02", "p-03"][..]),
        (Some("q-00"), Some(2), &[][..]),
    ] {
        let page = store
            .list_bucket_page("p-".to_owned(), after.map(str::to_owned), limit)
            .await
            .unwrap();
        assert_eq!(
            page.iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[tokio::test]
async fn create_then_get() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("photos").await.unwrap();
    let got = s.get_bucket("photos").await.unwrap();
    assert_eq!(got.id, b.id);
    assert_eq!(got.uuid, b.uuid);
    assert_eq!(got.name, "photos");
    assert_eq!(got.created, b.created);
    assert_eq!(b.uuid.len(), 36);
    assert!(d.path().join("blobs").join(&b.uuid).is_dir());
}

#[tokio::test]
async fn create_twice_is_already_exists() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_bucket("a").await.unwrap();
    assert!(matches!(
        s.create_bucket("a").await,
        Err(StoreError::BucketAlreadyExists)
    ));
}

#[tokio::test]
async fn list_is_sorted_by_name() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    for n in ["b", "a", "c"] {
        s.create_bucket(n).await.unwrap();
    }
    let names: Vec<_> = s
        .list_buckets()
        .await
        .unwrap()
        .into_iter()
        .map(|b| b.name)
        .collect();
    assert_eq!(names, ["a", "b", "c"]);
}

#[tokio::test]
async fn get_missing_is_no_such_bucket() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    assert!(matches!(
        s.get_bucket("nope").await,
        Err(StoreError::NoSuchBucket)
    ));
}

#[tokio::test]
async fn delete_missing_is_no_such_bucket() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    assert!(matches!(
        s.delete_bucket("nope").await,
        Err(StoreError::NoSuchBucket)
    ));
}

#[tokio::test]
async fn delete_removes_blob_dir() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let dir = d.path().join("blobs").join(&b.uuid);
    assert!(dir.is_dir());
    s.delete_bucket("a").await.unwrap();
    assert!(!dir.exists());
    assert!(matches!(
        s.get_bucket("a").await,
        Err(StoreError::NoSuchBucket)
    ));
}

#[tokio::test]
async fn buckets_survive_reopen() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    drop(s);
    let s = open(d.path());
    let got = s.get_bucket("a").await.unwrap();
    assert_eq!(got.uuid, b.uuid);
    assert_eq!(got.created, b.created);
}

#[tokio::test]
async fn gc_removes_orphan_bucket_dirs() {
    let d = tempfile::tempdir().unwrap();
    let s = Store::open(
        d.path(),
        StoreOptions {
            gc_grace: std::time::Duration::ZERO,
            ..StoreOptions::default()
        },
    )
    .unwrap();
    let b = s.create_bucket("a").await.unwrap();
    let orphan = d
        .path()
        .join("blobs")
        .join("00000000-0000-4000-8000-000000000000");
    let blob = orphan.join("ab").join(format!("ab{}", "0".repeat(30)));
    std::fs::create_dir_all(blob.parent().unwrap()).unwrap();
    std::fs::write(&blob, b"x").unwrap();
    s.gc().await.unwrap();
    assert!(!orphan.exists());
    let live = d.path().join("blobs").join(&b.uuid);
    assert_eq!(std::fs::read_dir(&live).unwrap().count(), 256);
    s.get_bucket("a").await.unwrap();
}

#[tokio::test]
async fn new_bucket_has_all_prefix_dirs() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let dir = d.path().join("blobs").join(&b.uuid);
    let mut names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            assert!(e.file_type().unwrap().is_dir());
            e.file_name().into_string().unwrap()
        })
        .collect();
    names.sort();
    let expected: Vec<String> = (0..=255u8).map(|i| format!("{i:02x}")).collect();
    assert_eq!(names, expected);
}

#[tokio::test]
async fn stale_bucket_handle_never_reaches_a_new_bucket() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let stale = s.create_bucket("old").await.unwrap();
    s.delete_bucket("old").await.unwrap();
    let new = s.create_bucket("new").await.unwrap();
    assert_ne!(new.id, stale.id, "bucket id reused");

    let mut w = s.begin_blob().await.unwrap();
    w.write(b"x").await.unwrap();
    s.put_object(&new, "k", w.finish().await.unwrap(), ObjectMeta::default())
        .await
        .unwrap();
    let mut impostor = new.clone();
    impostor.uuid = stale.uuid.clone();

    for handle in [&stale, &impostor] {
        let mut w = s.begin_blob().await.unwrap();
        w.write(b"y").await.unwrap();
        let blob = w.finish().await.unwrap();
        let put = s.put_object(handle, "k", blob, ObjectMeta::default()).await;
        assert!(matches!(put, Err(StoreError::NoSuchBucket)), "{put:?}");
        let get = s
            .get_object(handle, "k", &VersionSelector::Latest)
            .await
            .map(|(v, _)| v);
        assert!(matches!(get, Err(StoreError::NoSuchBucket)), "{get:?}");
        let head = s.head_object(handle, "k", &VersionSelector::Latest).await;
        assert!(matches!(head, Err(StoreError::NoSuchBucket)), "{head:?}");
        let list = s
            .list_objects(
                handle,
                ListQuery {
                    max_keys: 1000,
                    ..ListQuery::default()
                },
            )
            .await;
        assert!(matches!(list, Err(StoreError::NoSuchBucket)), "{list:?}");
        let delete = s.delete_object(handle, "k", &VersionSelector::Latest).await;
        assert!(
            matches!(delete, Err(StoreError::NoSuchBucket)),
            "{delete:?}"
        );
    }
    assert_eq!(
        s.head_object(&new, "k", &VersionSelector::Latest)
            .await
            .unwrap()
            .size,
        1
    );
}

#[tokio::test]
async fn bucket_tags_round_trip() {
    let d = tempfile::tempdir().unwrap();
    let want = BTreeMap::from([("a".to_owned(), "1".to_owned())]);
    {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        assert_eq!(s.bucket_tags(&b).await.unwrap(), None);
        s.set_bucket_tags(&b, Some(want.clone())).await.unwrap();
        assert_eq!(s.bucket_tags(&b).await.unwrap(), Some(want.clone()));
    }
    let s = open(d.path());
    let b = s.get_bucket("a").await.unwrap();
    assert_eq!(s.bucket_tags(&b).await.unwrap(), Some(want));
    s.set_bucket_tags(&b, None).await.unwrap();
    assert_eq!(s.bucket_tags(&b).await.unwrap(), None);
    s.delete_bucket("a").await.unwrap();
    assert!(matches!(
        s.bucket_tags(&b).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert!(matches!(
        s.set_bucket_tags(&b, None).await,
        Err(StoreError::NoSuchBucket)
    ));
}

#[tokio::test]
async fn bucket_policy_and_public_access_block_columns() {
    let d = tempfile::tempdir().unwrap();
    let doc = r#"{"Version":"2012-10-17"}"#;
    let partial = PublicAccessBlock {
        block_public_policy: true,
        ..PublicAccessBlock::default()
    };
    {
        let s = open(d.path());
        let a = s.create_bucket("a").await.unwrap();
        assert_eq!(a.policy, None);
        assert_eq!(a.public_access_block, None);
        let locked = s
            .create_bucket_with("locked", Some(PublicAccessBlock::ALL))
            .await
            .unwrap();
        assert_eq!(locked.public_access_block, Some(PublicAccessBlock::ALL));
        assert_eq!(
            s.get_bucket("locked").await.unwrap().public_access_block,
            Some(PublicAccessBlock::ALL)
        );

        s.set_bucket_policy(&a, Some(doc.to_owned())).await.unwrap();
        assert_eq!(
            s.get_bucket("a").await.unwrap().policy.as_deref(),
            Some(doc)
        );
        s.set_bucket_policy(&a, None).await.unwrap();
        assert_eq!(s.get_bucket("a").await.unwrap().policy, None);

        s.set_public_access_block(&a, Some(partial)).await.unwrap();
        assert_eq!(
            s.get_bucket("a").await.unwrap().public_access_block,
            Some(partial)
        );
        s.set_public_access_block(&a, None).await.unwrap();
        assert_eq!(s.get_bucket("a").await.unwrap().public_access_block, None);
        for bits in 0..16u8 {
            let config = PublicAccessBlock {
                block_public_acls: bits & 1 != 0,
                ignore_public_acls: bits & 2 != 0,
                block_public_policy: bits & 4 != 0,
                restrict_public_buckets: bits & 8 != 0,
            };
            s.set_public_access_block(&a, Some(config)).await.unwrap();
            assert_eq!(
                s.get_bucket("a").await.unwrap().public_access_block,
                Some(config),
                "{bits}"
            );
        }

        s.set_bucket_policy(&a, Some(doc.to_owned())).await.unwrap();
        s.set_public_access_block(&a, Some(partial)).await.unwrap();
        s.delete_bucket("locked").await.unwrap();
        assert!(matches!(
            s.set_bucket_policy(&locked, None).await,
            Err(StoreError::NoSuchBucket)
        ));
        assert!(matches!(
            s.set_public_access_block(&locked, None).await,
            Err(StoreError::NoSuchBucket)
        ));
    }
    let s = open(d.path());
    let a = s.get_bucket("a").await.unwrap();
    assert_eq!(a.policy.as_deref(), Some(doc));
    assert_eq!(a.public_access_block, Some(partial));
    assert_eq!(
        s.list_buckets().await.unwrap()[0].policy.as_deref(),
        Some(doc)
    );
}

#[tokio::test]
async fn cors_and_website_documents_round_trip() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("b").await.unwrap();
    assert_eq!(s.bucket_cors("b").await.unwrap(), None);
    assert_eq!(s.bucket_website(&b).await.unwrap(), None);

    let cors = r#"{"rules":[]}"#.to_owned();
    s.set_bucket_cors(&b, Some(cors.clone())).await.unwrap();
    assert_eq!(s.bucket_cors("b").await.unwrap(), Some(cors.clone()));
    assert_eq!(s.bucket_website(&b).await.unwrap(), None);

    s.set_bucket_website(&b, Some("w".to_owned()))
        .await
        .unwrap();
    assert_eq!(s.bucket_website(&b).await.unwrap().as_deref(), Some("w"));
    assert_eq!(s.bucket_cors("b").await.unwrap(), Some(cors));

    s.set_bucket_cors(&b, None).await.unwrap();
    assert_eq!(s.bucket_cors("b").await.unwrap(), None);
    assert_eq!(s.bucket_website(&b).await.unwrap().as_deref(), Some("w"));
    s.set_bucket_website(&b, None).await.unwrap();
    assert_eq!(s.bucket_website(&b).await.unwrap(), None);

    let big = "x".repeat(200_000);
    s.set_bucket_cors(&b, Some(big.clone())).await.unwrap();
    s.set_bucket_website(&b, Some(big.clone())).await.unwrap();
    assert_eq!(s.bucket_cors("b").await.unwrap().as_ref(), Some(&big));
    assert_eq!(s.bucket_website(&b).await.unwrap(), Some(big));
}

#[tokio::test]
async fn config_accessors_check_the_bucket() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    assert!(matches!(
        s.bucket_cors("nope").await,
        Err(StoreError::NoSuchBucket)
    ));

    let old = s.create_bucket("b").await.unwrap();
    s.set_bucket_cors(&old, Some("c".to_owned())).await.unwrap();
    s.set_bucket_website(&old, Some("w".to_owned()))
        .await
        .unwrap();
    s.delete_bucket("b").await.unwrap();
    assert!(matches!(
        s.bucket_cors("b").await,
        Err(StoreError::NoSuchBucket)
    ));
    let new = s.create_bucket("b").await.unwrap();

    assert!(matches!(
        s.set_bucket_cors(&old, Some("c2".to_owned())).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert!(matches!(
        s.set_bucket_website(&old, Some("w2".to_owned())).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert!(matches!(
        s.bucket_website(&old).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert_eq!(s.bucket_cors("b").await.unwrap(), None);
    assert_eq!(s.bucket_website(&new).await.unwrap(), None);
}

#[tokio::test]
async fn reopen_preserves_bucket_configs() {
    let d = tempfile::tempdir().unwrap();
    let cors = r#"{"rules":[{"origins":["*"]}]}"#;
    let website = r#"{"index":"index.html"}"#;
    {
        let s = open(d.path());
        let b = s.create_bucket("b").await.unwrap();
        s.set_bucket_cors(&b, Some(cors.to_owned())).await.unwrap();
        s.set_bucket_website(&b, Some(website.to_owned()))
            .await
            .unwrap();
    }
    {
        let s = open(d.path());
        let b = s.get_bucket("b").await.unwrap();
        assert_eq!(s.bucket_cors("b").await.unwrap().as_deref(), Some(cors));
        assert_eq!(
            s.bucket_website(&b).await.unwrap().as_deref(),
            Some(website)
        );
        s.set_bucket_cors(&b, None).await.unwrap();
    }
    let s = open(d.path());
    let b = s.get_bucket("b").await.unwrap();
    assert_eq!(s.bucket_cors("b").await.unwrap(), None);
    assert_eq!(
        s.bucket_website(&b).await.unwrap().as_deref(),
        Some(website)
    );
}

#[tokio::test]
async fn encryption_document_round_trips_and_survives_reopen() {
    let d = tempfile::tempdir().unwrap();
    let doc = r#"{"bucket_key_enabled":true}"#.to_owned();
    {
        let s = open(d.path());
        let b = s.create_bucket("b").await.unwrap();
        assert_eq!(s.bucket_encryption(&b).await.unwrap(), None);
        s.set_bucket_encryption(&b, Some(doc.clone()))
            .await
            .unwrap();
        assert_eq!(s.bucket_encryption(&b).await.unwrap(), Some(doc.clone()));
    }
    let s = open(d.path());
    let b = s.get_bucket("b").await.unwrap();
    assert_eq!(s.bucket_encryption(&b).await.unwrap(), Some(doc.clone()));
    s.set_bucket_encryption(&b, None).await.unwrap();
    assert_eq!(s.bucket_encryption(&b).await.unwrap(), None);

    s.set_bucket_encryption(&b, Some(doc.clone()))
        .await
        .unwrap();
    s.delete_bucket("b").await.unwrap();
    let new = s.create_bucket("b").await.unwrap();
    assert!(matches!(
        s.bucket_encryption(&b).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert!(matches!(
        s.set_bucket_encryption(&b, Some(doc)).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert_eq!(s.bucket_encryption(&new).await.unwrap(), None);
}
