use bucketd_store::{Store, StoreError, StoreOptions};

fn open(dir: &std::path::Path) -> Store {
    Store::open(dir, StoreOptions::default()).unwrap()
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
