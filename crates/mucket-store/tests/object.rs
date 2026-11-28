use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use futures_util::TryStreamExt as _;
use mucket_store::{
    Bucket, ChecksumKind, Deletion, ObjectMeta, ObjectReader, ObjectVersion, PendingBlob, Store,
    StoreError, StoreOptions, StoredChecksum, VersionSelector, WriteCondition,
};

fn open(dir: &Path) -> Store {
    Store::open(dir, StoreOptions::default()).unwrap()
}

fn open_with_grace(dir: &Path, gc_grace: Duration) -> Store {
    Store::open(
        dir,
        StoreOptions {
            gc_grace,
            ..StoreOptions::default()
        },
    )
    .unwrap()
}

async fn put(store: &Store, bucket: &Bucket, key: &str, bytes: &[u8]) -> ObjectVersion {
    let mut w = store.begin_blob().await.unwrap();
    w.write(bytes).await.unwrap();
    let blob = w.finish().await.unwrap();
    store
        .put_object(bucket, key, blob, ObjectMeta::default())
        .await
        .unwrap()
}

async fn read_all(reader: ObjectReader) -> Vec<u8> {
    let chunks: Vec<_> = reader
        .into_stream(0..u64::MAX, 64 << 10)
        .try_collect()
        .await
        .unwrap();
    chunks.concat()
}

async fn get_bytes(store: &Store, bucket: &Bucket, key: &str) -> (ObjectVersion, Vec<u8>) {
    let (v, reader) = store
        .get_object(bucket, key, &VersionSelector::Latest)
        .await
        .unwrap();
    (v, read_all(reader).await)
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return out;
    };
    for e in entries {
        let e = e.unwrap();
        let ft = e.file_type().unwrap();
        if ft.is_dir() {
            out.extend(files_under(&e.path()));
        } else if ft.is_file() {
            out.push(e.path());
        }
    }
    out
}

fn bucket_dir(root: &Path, b: &Bucket) -> PathBuf {
    root.join("blobs").join(&b.uuid)
}

fn version_rows(root: &Path) -> i64 {
    let conn = rusqlite::Connection::open(root.join("meta.sqlite")).unwrap();
    conn.query_row("SELECT COUNT(*) FROM versions", [], |r| r.get(0))
        .unwrap()
}

fn tmp_entries(root: &Path) -> usize {
    fs::read_dir(root.join("tmp")).unwrap().count()
}

#[tokio::test]
async fn put_get_round_trip() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let v = put(&s, &b, "k", b"hello world").await;
    assert_eq!(v.key, "k");
    assert_eq!(v.size, 11);
    assert_eq!(v.etag, "5eb63bbbe01eeed093cb22bb8f5acdc3");
    assert_eq!(v.version_id, "null");
    let (got, body) = get_bytes(&s, &b, "k").await;
    assert_eq!(got.key, v.key);
    assert_eq!(got.version_id, v.version_id);
    assert_eq!(got.size, v.size);
    assert_eq!(got.etag, v.etag);
    assert_eq!(got.last_modified, v.last_modified);
    assert_eq!(got.meta, v.meta);
    assert_eq!(body, b"hello world");
    let head = s
        .head_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(head.etag, v.etag);
    assert_eq!(head.last_modified, v.last_modified);
}

#[tokio::test]
async fn zero_byte_object() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let v = put(&s, &b, "empty", b"").await;
    assert_eq!(v.size, 0);
    assert_eq!(v.etag, "d41d8cd98f00b204e9800998ecf8427e");
    let (got, body) = get_bytes(&s, &b, "empty").await;
    assert_eq!(got.size, 0);
    assert!(body.is_empty());
}

#[tokio::test]
async fn overwrite_replaces_and_unlinks_old_blob() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put(&s, &b, "k", b"one").await;
    put(&s, &b, "k", b"two").await;
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 1);
    assert_eq!(version_rows(d.path()), 1);
    let (_, body) = get_bytes(&s, &b, "k").await;
    assert_eq!(body, b"two");
}

#[tokio::test]
async fn a_and_a_slash_b_coexist() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put(&s, &b, "a", b"top").await;
    put(&s, &b, "a/b", b"nested").await;
    assert_eq!(get_bytes(&s, &b, "a").await.1, b"top");
    assert_eq!(get_bytes(&s, &b, "a/b").await.1, b"nested");
}

#[tokio::test]
async fn delete_then_get_is_no_such_key() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put(&s, &b, "k", b"x").await;
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 1);
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    assert!(matches!(
        s.get_object(&b, "k", &VersionSelector::Latest).await,
        Err(StoreError::NoSuchKey)
    ));
    assert!(matches!(
        s.head_object(&b, "k", &VersionSelector::Latest).await,
        Err(StoreError::NoSuchKey)
    ));
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: false }
    );
    assert!(files_under(&bucket_dir(d.path(), &b)).is_empty());
}

#[tokio::test]
async fn delete_objects_one_transaction() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put(&s, &b, "a", b"1").await;
    put(&s, &b, "b", b"2").await;
    let targets = ["a", "b", "missing", "a"]
        .map(|k| (k.to_owned(), VersionSelector::Latest))
        .to_vec();
    assert_eq!(
        s.delete_objects(&b, targets).await.unwrap(),
        [true, true, false, false].map(|existed| Deletion::Plain { existed })
    );
    assert!(files_under(&bucket_dir(d.path(), &b)).is_empty());
    assert_eq!(version_rows(d.path()), 0);
}

#[tokio::test]
async fn open_reader_survives_overwrite_and_delete() {
    const LEN: usize = 8 << 20;
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put(&s, &b, "k", &vec![0x01; LEN]).await;
    let (_, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    put(&s, &b, "k", &vec![0x02; LEN]).await;
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    let buf = read_all(reader).await;
    assert_eq!(buf.len(), LEN);
    assert!(buf.iter().all(|&x| x == 0x01));
}

#[tokio::test]
async fn abandoned_writer_leaves_nothing() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let mut w = s.begin_blob().await.unwrap();
    w.write(&vec![7; 1 << 20]).await.unwrap();
    drop(w);
    assert_eq!(tmp_entries(d.path()), 0);

    let mut w = s.begin_blob().await.unwrap();
    w.write(&vec![7; 1 << 20]).await.unwrap();
    let blob = w.finish().await.unwrap();
    assert_eq!(blob.size, 1 << 20);
    assert_eq!(tmp_entries(d.path()), 1);
    drop(blob);
    assert_eq!(tmp_entries(d.path()), 0);
}

#[tokio::test]
async fn meta_round_trips() {
    let d = tempfile::tempdir().unwrap();
    let meta = ObjectMeta {
        content_type: Some("text/plain".into()),
        headers: BTreeMap::from([
            ("cache-control".into(), "no-cache".into()),
            ("content-disposition".into(), "inline".into()),
            (
                "x-amz-website-redirect-location".into(),
                "/other.html".into(),
            ),
        ]),
        user_meta: BTreeMap::from([
            ("color".into(), "blue".into()),
            ("shape".into(), "round".into()),
        ]),
        checksum: Some(StoredChecksum {
            algo: "CRC32".into(),
            value: "DUoRhQ==".into(),
            kind: ChecksumKind::FullObject,
        }),
        storage_class: Some("GLACIER".into()),
        tags: BTreeMap::from([("env".into(), "prod".into())]),
    };
    let put_v = {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        let mut w = s.begin_blob().await.unwrap();
        w.write(b"hello world").await.unwrap();
        let blob = w.finish().await.unwrap();
        let v = s.put_object(&b, "k", blob, meta.clone()).await.unwrap();
        assert_eq!(v.meta, meta);
        v
    };
    let s = open(d.path());
    let b = s.get_bucket("a").await.unwrap();
    let v = s
        .head_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(v.meta, meta);
    assert_eq!(v.last_modified, put_v.last_modified);
    assert_eq!(v.etag, put_v.etag);
}

#[tokio::test]
async fn non_empty_bucket_cannot_be_deleted() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put(&s, &b, "k", b"x").await;
    assert!(matches!(
        s.delete_bucket("a").await,
        Err(StoreError::BucketNotEmpty)
    ));
}

#[tokio::test]
async fn gc_removes_unreferenced_blobs_past_grace() {
    let d = tempfile::tempdir().unwrap();
    let stray_id = format!("ab{}", "0".repeat(30));
    let (b, stray) = {
        let s = open_with_grace(d.path(), Duration::ZERO);
        let b = s.create_bucket("a").await.unwrap();
        put(&s, &b, "k", b"keep me").await;
        let stray = bucket_dir(d.path(), &b).join("ab").join(&stray_id);
        fs::create_dir_all(stray.parent().unwrap()).unwrap();
        fs::write(&stray, b"stray").unwrap();
        let report = s.gc().await.unwrap();
        assert_eq!(report.blobs_removed, 1);
        assert!(!stray.exists());
        assert_eq!(get_bytes(&s, &b, "k").await.1, b"keep me");
        assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 1);
        (b, stray)
    };

    let s = open_with_grace(d.path(), Duration::from_secs(3600));
    fs::write(&stray, b"stray").unwrap();
    let report = s.gc().await.unwrap();
    assert_eq!(report.blobs_removed, 0);
    assert!(stray.exists());
    assert_eq!(get_bytes(&s, &b, "k").await.1, b"keep me");
}

#[tokio::test]
async fn last_writer_wins_under_concurrency() {
    const LEN: usize = 64 << 10;
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let mut tasks = Vec::new();
    for i in 0..32u8 {
        let s = s.clone();
        let b = b.clone();
        tasks.push(tokio::spawn(async move {
            put(&s, &b, "k", &vec![i; LEN]).await;
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let (v, body) = get_bytes(&s, &b, "k").await;
    assert_eq!(v.size, LEN as u64);
    assert_eq!(body.len(), LEN);
    assert!(body.iter().all(|&x| x == body[0]));
    assert!(body[0] < 32);
    assert_eq!(version_rows(d.path()), 1);
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 1);
}

#[tokio::test]
async fn pending_blob_held_past_grace_survives_gc() {
    let grace = Duration::from_secs(3600);
    let d = tempfile::tempdir().unwrap();
    let s = open_with_grace(d.path(), grace);
    let b = s.create_bucket("a").await.unwrap();
    let mut w = s.begin_blob().await.unwrap();
    w.write(b"late").await.unwrap();
    let blob = w.finish().await.unwrap();
    fs::File::options()
        .write(true)
        .open(blob.tmp_path())
        .unwrap()
        .set_modified(SystemTime::now() - 2 * grace)
        .unwrap();
    put_with(&s, &b, "k", blob).await;
    let files = files_under(&bucket_dir(d.path(), &b));
    assert_eq!(files.len(), 1);
    let age = fs::metadata(&files[0])
        .unwrap()
        .modified()
        .unwrap()
        .elapsed()
        .unwrap_or_default();
    assert!(age < grace, "installed blob mtime is {age:?} old");
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert_eq!(get_bytes(&s, &b, "k").await.1, b"late");
}

async fn put_with(store: &Store, bucket: &Bucket, key: &str, blob: PendingBlob) {
    store
        .put_object(bucket, key, blob, ObjectMeta::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn missing_blob_file_is_an_error_not_no_such_key() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put(&s, &b, "k", b"gone").await;
    for f in files_under(&bucket_dir(d.path(), &b)) {
        fs::remove_file(f).unwrap();
    }
    let err = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap_err();
    assert!(!matches!(err, StoreError::NoSuchKey), "{err:?}");
}

#[tokio::test]
async fn gc_spread_across_prefix_dirs_removes_only_unreferenced_blobs() {
    let d = tempfile::tempdir().unwrap();
    let s = open_with_grace(d.path(), Duration::ZERO);
    let b = s.create_bucket("a").await.unwrap();
    let mut expected = BTreeMap::new();
    for i in 0..200u32 {
        let key = format!("k{i}");
        let body = key.clone().into_bytes();
        put(&s, &b, &key, &body).await;
        expected.insert(key, body);
    }
    let mut kept = files_under(&bucket_dir(d.path(), &b));
    kept.sort();
    assert_eq!(kept.len(), 200);

    let mut strays = Vec::new();
    for prefix in 0..=255u32 {
        let id = format!("{prefix:02x}{}", "f".repeat(30));
        strays.push(bucket_dir(d.path(), &b).join(&id[..2]).join(&id));
    }
    for i in 0..1200u32 {
        let id = format!("ab{i:030x}");
        strays.push(bucket_dir(d.path(), &b).join("ab").join(&id));
    }
    for stray in &strays {
        fs::create_dir_all(stray.parent().unwrap()).unwrap();
        fs::write(stray, b"stray").unwrap();
    }

    let report = s.gc().await.unwrap();
    assert_eq!(report.blobs_removed, strays.len() as u64);
    assert!(strays.iter().all(|p| !p.exists()));
    let mut remaining = files_under(&bucket_dir(d.path(), &b));
    remaining.sort();
    assert_eq!(remaining, kept);
    for (key, body) in expected {
        assert_eq!(get_bytes(&s, &b, &key).await.1, body);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn get_during_overwrites_always_returns_a_whole_version() {
    const LEN: usize = 4096;
    const VERSIONS: u32 = 300;
    let d = tempfile::tempdir().unwrap();
    let s = Store::open(
        d.path(),
        StoreOptions {
            fsync: false,
            ..StoreOptions::default()
        },
    )
    .unwrap();
    let b = s.create_bucket("a").await.unwrap();
    let body = |i: u32| vec![(i % 251) as u8; LEN];
    put(&s, &b, "k", &body(0)).await;

    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let (s, b, done) = (s.clone(), b.clone(), done.clone());
        readers.push(tokio::spawn(async move {
            let mut reads = 0u32;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                let (v, reader) = s
                    .get_object(&b, "k", &VersionSelector::Latest)
                    .await
                    .unwrap_or_else(|e| panic!("get failed after {reads} reads: {e:?}"));
                let buf = read_all(reader).await;
                assert_eq!(v.size, LEN as u64);
                assert_eq!(buf.len(), LEN);
                assert!(buf.iter().all(|&x| x == buf[0]));
                reads += 1;
            }
            reads
        }));
    }
    for i in 1..=VERSIONS {
        put(&s, &b, "k", &body(i)).await;
    }
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    for r in readers {
        assert!(r.await.unwrap() > 0);
    }
}

async fn pending(store: &Store, bytes: &[u8]) -> PendingBlob {
    let mut w = store.begin_blob().await.unwrap();
    w.write(bytes).await.unwrap();
    w.finish().await.unwrap()
}

#[tokio::test]
async fn failed_condition_unlinks_blob() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put(&s, &b, "k", b"old").await;

    let blob = pending(&s, b"new").await;
    let err = s
        .put_object_if(
            &b,
            "k",
            blob,
            ObjectMeta::default(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::PreconditionFailed), "{err:?}");

    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 1);
    assert_eq!(tmp_entries(d.path()), 0);
    assert_eq!(version_rows(d.path()), 1);
    let (_, body) = get_bytes(&s, &b, "k").await;
    assert_eq!(body, b"old");
}

#[tokio::test]
async fn if_match_on_missing_key() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    for cond in [
        WriteCondition::IfMatch("x".into()),
        WriteCondition::IfMatch("*".into()),
    ] {
        let blob = pending(&s, b"new").await;
        let err = s
            .put_object_if(&b, "k", blob, ObjectMeta::default(), cond)
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::NoSuchKey), "{err:?}");
    }
    assert!(files_under(&bucket_dir(d.path(), &b)).is_empty());
    assert_eq!(tmp_entries(d.path()), 0);
    assert_eq!(version_rows(d.path()), 0);
}

#[tokio::test]
async fn if_match_and_if_absent_succeed_when_satisfied() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let blob = pending(&s, b"one").await;
    let first = s
        .put_object_if(
            &b,
            "k",
            blob,
            ObjectMeta::default(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap()
        .version;
    for cond in [
        WriteCondition::IfMatch(first.etag.clone()),
        WriteCondition::IfMatch("*".into()),
    ] {
        let blob = pending(&s, b"two").await;
        s.put_object_if(&b, "k", blob, ObjectMeta::default(), cond)
            .await
            .unwrap();
    }
    let blob = pending(&s, b"three").await;
    let err = s
        .put_object_if(
            &b,
            "k",
            blob,
            ObjectMeta::default(),
            WriteCondition::IfMatch(first.etag),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::PreconditionFailed), "{err:?}");
    let (_, body) = get_bytes(&s, &b, "k").await;
    assert_eq!(body, b"two");
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 1);
}

fn tags(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[tokio::test]
async fn set_object_tags_keeps_etag_and_last_modified() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let before = put(&s, &b, "k", b"data").await;
    s.set_object_tags(&b, "k", &VersionSelector::Latest, tags(&[("a", "1")]))
        .await
        .unwrap();
    let after = s
        .head_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(after.etag, before.etag);
    assert_eq!(after.last_modified, before.last_modified);
    assert_eq!(after.meta.tags, tags(&[("a", "1")]));
    s.set_object_tags(&b, "k", &VersionSelector::Latest, BTreeMap::new())
        .await
        .unwrap();
    assert!(
        s.head_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap()
            .meta
            .tags
            .is_empty()
    );
    let err = s
        .set_object_tags(&b, "missing", &VersionSelector::Latest, BTreeMap::new())
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::NoSuchKey), "{err:?}");
}

#[tokio::test]
async fn tags_round_trip_and_survive_reopen() {
    let d = tempfile::tempdir().unwrap();
    {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        put(&s, &b, "k", b"data").await;
        s.set_object_tags(
            &b,
            "k",
            &VersionSelector::Latest,
            tags(&[("a", "1"), ("b", "x y")]),
        )
        .await
        .unwrap();
        put(&s, &b, "other", b"data").await;
    }
    let s = open(d.path());
    let b = s.get_bucket("a").await.unwrap();
    let (v, _) = get_bytes(&s, &b, "k").await;
    assert_eq!(v.meta.tags, tags(&[("a", "1"), ("b", "x y")]));
    assert!(
        s.head_object(&b, "other", &VersionSelector::Latest)
            .await
            .unwrap()
            .meta
            .tags
            .is_empty()
    );
    put(&s, &b, "k", b"replaced").await;
    assert!(
        s.head_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap()
            .meta
            .tags
            .is_empty()
    );
}
