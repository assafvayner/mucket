use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use futures_util::TryStreamExt as _;
use mucket_store::{
    Bucket, ChecksumKind, Completion, NewPart, ObjectMeta, ObjectVersion, PartInfo, Store,
    StoreError, StoreOptions, StoredChecksum, Upload, UploadListQuery, VersionSelector,
    WriteCondition,
};

fn initiator() -> String {
    "arn:aws:iam::123456789012:user/u".to_owned()
}

const GRACE: Duration = Duration::from_secs(3600);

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
    out.sort();
    out
}

fn bucket_dir(root: &Path, b: &Bucket) -> PathBuf {
    root.join("blobs").join(&b.uuid)
}

fn tmp_entries(root: &Path) -> usize {
    fs::read_dir(root.join("tmp")).unwrap().count()
}

fn age(path: &Path, by: Duration) {
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(SystemTime::now() - by)
        .unwrap();
}

fn count_rows(root: &Path, table: &str) -> i64 {
    let conn = rusqlite::Connection::open(root.join("meta.sqlite")).unwrap();
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

async fn create(s: &Store, b: &Bucket, key: &str) -> Upload {
    s.create_upload(b, key, ObjectMeta::default(), None, initiator())
        .await
        .unwrap()
}

async fn new_part(s: &Store, bytes: &[u8]) -> NewPart {
    let mut w = s.begin_blob().await.unwrap();
    w.write(bytes).await.unwrap();
    NewPart {
        blob: w.finish().await.unwrap(),
        checksum: None,
        crc64nvme: format!("crc-of-{}", String::from_utf8_lossy(bytes)),
    }
}

async fn upload(s: &Store, b: &Bucket, key: &str, id: &str, n: u32, bytes: &[u8]) -> PartInfo {
    let part = new_part(s, bytes).await;
    s.upload_part(b, key, id, n, part).await.unwrap()
}

async fn parts(s: &Store, b: &Bucket, key: &str, id: &str) -> Vec<PartInfo> {
    s.list_parts(b, key, id, 0, 1000).await.unwrap().1
}

fn numbers(parts: &[PartInfo]) -> Vec<u32> {
    parts.iter().map(|p| p.part_number).collect()
}

fn etags(parts: &[PartInfo]) -> Vec<String> {
    parts.iter().map(|p| p.etag.clone()).collect()
}

#[tokio::test]
async fn upload_survives_reopen() {
    let d = tempfile::tempdir().unwrap();
    let (b, id, before) = {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        let mut meta = ObjectMeta {
            content_type: Some("text/plain".to_owned()),
            storage_class: Some("GLACIER".to_owned()),
            ..ObjectMeta::default()
        };
        meta.user_meta.insert("k".to_owned(), "v".to_owned());
        meta.tags.insert("t".to_owned(), "1".to_owned());
        let up = s
            .create_upload(&b, "key", meta, None, initiator())
            .await
            .unwrap();
        let info = upload(&s, &b, "key", &up.upload_id, 1, b"hello").await;
        assert_eq!(info.etag, "5d41402abc4b2a76b9719d911017c592");
        assert_eq!(info.size, 5);
        (b, up.upload_id, info)
    };
    let s = open(d.path());
    let (up, listed, truncated) = s.list_parts(&b, "key", &id, 0, 1000).await.unwrap();
    assert!(!truncated);
    assert_eq!(up.upload_id, id);
    assert_eq!(up.key, "key");
    assert_eq!(up.meta.content_type.as_deref(), Some("text/plain"));
    assert_eq!(up.meta.storage_class.as_deref(), Some("GLACIER"));
    assert_eq!(up.meta.user_meta.get("k").map(String::as_str), Some("v"));
    assert_eq!(up.meta.tags.get("t").map(String::as_str), Some("1"));
    assert_eq!(up.initiator, initiator());
    assert_eq!(listed.len(), 1);
    let after = &listed[0];
    assert_eq!(after.part_number, 1);
    assert_eq!(after.etag, before.etag);
    assert_eq!(after.size, before.size);
    assert_eq!(after.crc64nvme, before.crc64nvme);
    assert_eq!(after.checksum, before.checksum);
    assert_eq!(after.last_modified, before.last_modified);
}

#[tokio::test]
async fn redirect_location_survives_reopen_of_pending_upload() {
    const REDIRECT: &str = "x-amz-website-redirect-location";
    let d = tempfile::tempdir().unwrap();
    let (b, id, p1) = {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        let mut meta = ObjectMeta::default();
        meta.headers.insert(REDIRECT.to_owned(), "/mp".to_owned());
        let up = s
            .create_upload(&b, "k", meta, None, initiator())
            .await
            .unwrap();
        let p1 = upload(&s, &b, "k", &up.upload_id, 1, b"x").await;
        (b, up.upload_id, p1)
    };
    let s = open(d.path());
    let (up, _, _) = s.list_parts(&b, "k", &id, 0, 1000).await.unwrap();
    assert_eq!(
        up.meta.headers.get(REDIRECT).map(String::as_str),
        Some("/mp")
    );
    s.complete_upload(&b, "k", &id, completion(&[(1, &p1.etag)], 0))
        .await
        .unwrap();
    drop(s);
    let s = open(d.path());
    let v = s
        .head_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(
        v.meta.headers.get(REDIRECT).map(String::as_str),
        Some("/mp")
    );
}

#[tokio::test]
async fn reupload_replaces_and_unlinks_old_part() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let up = create(&s, &b, "k").await;
    upload(&s, &b, "k", &up.upload_id, 2, b"first").await;
    let second = upload(&s, &b, "k", &up.upload_id, 2, b"second").await;
    let listed = parts(&s, &b, "k", &up.upload_id).await;
    assert_eq!(numbers(&listed), [2]);
    assert_eq!(listed[0].etag, second.etag);
    assert_eq!(count_rows(d.path(), "parts"), 1);
    let files = files_under(&bucket_dir(d.path(), &b));
    assert_eq!(files.len(), 1);
    assert_eq!(fs::read(&files[0]).unwrap(), b"second");
}

#[tokio::test]
async fn abort_unlinks_part_blobs() {
    let d = tempfile::tempdir().unwrap();
    let (b, id) = {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        let up = create(&s, &b, "k").await;
        for n in 1..=3 {
            upload(&s, &b, "k", &up.upload_id, n, b"part").await;
        }
        assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 3);
        s.abort_upload(&b, "k", &up.upload_id).await.unwrap();
        assert_eq!(
            files_under(&bucket_dir(d.path(), &b)),
            Vec::<PathBuf>::new()
        );
        assert!(matches!(
            s.list_parts(&b, "k", &up.upload_id, 0, 1000).await,
            Err(StoreError::NoSuchUpload)
        ));
        (b, up.upload_id)
    };
    let s = open(d.path());
    assert!(matches!(
        s.list_parts(&b, "k", &id, 0, 1000).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert_eq!(count_rows(d.path(), "parts"), 0);
}

#[tokio::test]
async fn abort_again_succeeds_across_reopen_and_unknown_ids_stay_missing() {
    let d = tempfile::tempdir().unwrap();
    let (b, id) = {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        let up = create(&s, &b, "k").await;
        s.abort_upload(&b, "k", &up.upload_id).await.unwrap();
        s.abort_upload(&b, "k", &up.upload_id).await.unwrap();
        (b, up.upload_id)
    };
    let s = open(d.path());
    s.abort_upload(&b, "k", &id).await.unwrap();
    assert!(matches!(
        s.list_parts(&b, "k", &id, 0, 1000).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert!(matches!(
        s.abort_upload(&b, "other", &id).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert!(matches!(
        s.abort_upload(&b, "k", "never-issued").await,
        Err(StoreError::NoSuchUpload)
    ));
    let other = s.create_bucket("b").await.unwrap();
    assert!(matches!(
        s.abort_upload(&other, "k", &id).await,
        Err(StoreError::NoSuchUpload)
    ));
    s.delete_bucket("a").await.unwrap();
    assert_eq!(count_rows(d.path(), "aborted_uploads"), 0);
}

#[tokio::test]
async fn purge_forgets_old_abort_tombstones() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let first = create(&s, &b, "k").await.upload_id;
    let second = create(&s, &b, "k").await.upload_id;
    s.abort_upload(&b, "k", &first).await.unwrap();
    s.abort_upload(&b, "k", &second).await.unwrap();
    assert_eq!(
        s.purge_aborted_uploads(SystemTime::UNIX_EPOCH)
            .await
            .unwrap(),
        0
    );
    s.abort_upload(&b, "k", &first).await.unwrap();
    let later = SystemTime::now() + Duration::from_secs(3600);
    assert_eq!(s.purge_aborted_uploads(later).await.unwrap(), 2);
    assert_eq!(count_rows(d.path(), "aborted_uploads"), 0);
    for id in [&first, &second] {
        assert!(matches!(
            s.abort_upload(&b, "k", id).await,
            Err(StoreError::NoSuchUpload)
        ));
    }
    assert_eq!(s.purge_aborted_uploads(later).await.unwrap(), 0);
}

#[tokio::test]
async fn upload_part_after_abort_leaves_no_blob() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let up = create(&s, &b, "k").await;
    s.abort_upload(&b, "k", &up.upload_id).await.unwrap();
    let part = new_part(&s, b"late").await;
    assert!(matches!(
        s.upload_part(&b, "k", &up.upload_id, 1, part).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert_eq!(
        files_under(&bucket_dir(d.path(), &b)),
        Vec::<PathBuf>::new()
    );
    assert_eq!(tmp_entries(d.path()), 0);
}

#[tokio::test]
async fn wrong_key_is_no_such_upload() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let up = create(&s, &b, "k").await;
    let other = s.create_bucket("b").await.unwrap();

    let part = new_part(&s, b"x").await;
    assert!(matches!(
        s.upload_part(&b, "other", &up.upload_id, 1, part).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert!(matches!(
        s.list_parts(&b, "other", &up.upload_id, 0, 1000).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert!(matches!(
        s.abort_upload(&b, "other", &up.upload_id).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert!(matches!(
        s.list_parts(&other, "k", &up.upload_id, 0, 1000).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert_eq!(
        files_under(&bucket_dir(d.path(), &b)),
        Vec::<PathBuf>::new()
    );

    assert!(parts(&s, &b, "k", &up.upload_id).await.is_empty());
    s.abort_upload(&b, "k", &up.upload_id).await.unwrap();
}

#[tokio::test]
async fn gc_keeps_aged_blobs_of_open_upload() {
    let d = tempfile::tempdir().unwrap();
    let (b, id, before) = {
        let s = open_with_grace(d.path(), GRACE);
        let b = s.create_bucket("a").await.unwrap();
        let up = create(&s, &b, "k").await;
        upload(&s, &b, "k", &up.upload_id, 1, b"one").await;
        upload(&s, &b, "k", &up.upload_id, 2, b"two").await;
        let files = files_under(&bucket_dir(d.path(), &b));
        assert_eq!(files.len(), 2);
        for f in &files {
            age(f, 2 * GRACE);
        }
        assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
        assert!(files.iter().all(|f| f.exists()));
        let before = parts(&s, &b, "k", &up.upload_id).await;
        (b, up.upload_id, before)
    };
    let s = open_with_grace(d.path(), GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 2);
    let after = parts(&s, &b, "k", &id).await;
    assert_eq!(numbers(&after), [1, 2]);
    assert_eq!(etags(&after), etags(&before));
}

#[tokio::test]
async fn crash_after_part_install_leaves_unlisted_orphan() {
    let d = tempfile::tempdir().unwrap();
    let (b, id, part1, orphan) = {
        let s = open_with_grace(d.path(), GRACE);
        let b = s.create_bucket("a").await.unwrap();
        let up = create(&s, &b, "k").await;
        upload(&s, &b, "k", &up.upload_id, 1, b"one").await;
        let part1 = files_under(&bucket_dir(d.path(), &b));
        assert_eq!(part1.len(), 1);

        let mut w = s.begin_blob().await.unwrap();
        w.write(b"orphan").await.unwrap();
        let pending = w.finish().await.unwrap();
        let id = pending
            .tmp_path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let prefix = bucket_dir(d.path(), &b).join(&id[..2]);
        fs::create_dir_all(&prefix).unwrap();
        let orphan = prefix.join(&id);
        fs::rename(pending.tmp_path(), &orphan).unwrap();
        drop(pending);
        (b, up.upload_id, part1[0].clone(), orphan)
    };

    let s = open_with_grace(d.path(), GRACE);
    assert_eq!(numbers(&parts(&s, &b, "k", &id).await), [1]);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert!(orphan.exists());

    age(&orphan, 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 1);
    assert!(!orphan.exists());
    assert!(part1.exists());

    age(&part1, 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert!(part1.exists());
    assert_eq!(numbers(&parts(&s, &b, "k", &id).await), [1]);
}

#[tokio::test]
async fn abort_leftover_blobs_are_collected() {
    let d = tempfile::tempdir().unwrap();
    let (b, id, saved) = {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        let up = create(&s, &b, "k").await;
        upload(&s, &b, "k", &up.upload_id, 1, b"one").await;
        upload(&s, &b, "k", &up.upload_id, 2, b"two").await;
        let saved: Vec<(PathBuf, Vec<u8>)> = files_under(&bucket_dir(d.path(), &b))
            .into_iter()
            .map(|f| {
                let bytes = fs::read(&f).unwrap();
                (f, bytes)
            })
            .collect();
        assert_eq!(saved.len(), 2);
        s.abort_upload(&b, "k", &up.upload_id).await.unwrap();
        for (path, bytes) in &saved {
            assert!(!path.exists());
            fs::write(path, bytes).unwrap();
        }
        (b, up.upload_id, saved)
    };

    let s = open_with_grace(d.path(), GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    for (path, _) in &saved {
        age(path, 2 * GRACE);
    }
    assert_eq!(s.gc().await.unwrap().blobs_removed, 2);
    assert!(saved.iter().all(|(path, _)| !path.exists()));
    assert!(matches!(
        s.list_parts(&b, "k", &id, 0, 1000).await,
        Err(StoreError::NoSuchUpload)
    ));
}

#[tokio::test]
async fn delete_bucket_discards_uploads() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let up = create(&s, &b, "k").await;
    upload(&s, &b, "k", &up.upload_id, 1, b"one").await;
    s.delete_bucket("a").await.unwrap();
    assert_eq!(count_rows(d.path(), "uploads"), 0);
    assert_eq!(count_rows(d.path(), "parts"), 0);
    assert!(!bucket_dir(d.path(), &b).exists());
}

#[tokio::test]
async fn list_parts_pages() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let up = create(&s, &b, "k").await;
    for n in 1..=5 {
        upload(&s, &b, "k", &up.upload_id, n, &[b'0' + n as u8]).await;
    }
    let (_, page, truncated) = s.list_parts(&b, "k", &up.upload_id, 2, 2).await.unwrap();
    assert_eq!(numbers(&page), [3, 4]);
    assert!(truncated);
    let (_, page, truncated) = s.list_parts(&b, "k", &up.upload_id, 4, 2).await.unwrap();
    assert_eq!(numbers(&page), [5]);
    assert!(!truncated);
    let (_, page, truncated) = s.list_parts(&b, "k", &up.upload_id, 0, 0).await.unwrap();
    assert!(page.is_empty());
    assert!(!truncated);
}

#[tokio::test]
async fn upload_ids_sort_in_initiation_order() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(create(&s, &b, "k").await.upload_id);
    }
    assert!(ids.iter().all(|id| id.len() == 48));
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(sorted, ids);
}

fn completion(listed: &[(u32, &str)], min_part_size: u64) -> Completion {
    Completion {
        parts: listed.iter().map(|(n, e)| (*n, (*e).to_owned())).collect(),
        etag: "combined-etag".to_owned(),
        checksum: None,
        cond: WriteCondition::Always,
        min_part_size,
    }
}

async fn read_all(s: &Store, b: &Bucket, key: &str) -> Vec<u8> {
    let (v, reader) = s
        .get_object(b, key, &VersionSelector::Latest)
        .await
        .unwrap();
    let chunks: Vec<_> = reader
        .into_stream(0..v.size, 64 << 10)
        .try_collect()
        .await
        .unwrap();
    chunks.concat()
}

#[tokio::test]
async fn complete_validation_leaves_upload_intact() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let up = create(&s, &b, "k").await;
    let id = up.upload_id.as_str();
    let p1 = upload(&s, &b, "k", id, 1, b"aaaa").await;
    let p2 = upload(&s, &b, "k", id, 2, b"bb").await;
    let p3 = upload(&s, &b, "k", id, 3, b"c").await;
    let (e1, e2, e3) = (p1.etag.as_str(), p2.etag.as_str(), p3.etag.as_str());
    let wrong = "0".repeat(32);
    for (what, listed, min, expected) in [
        ("descending", vec![(2, e2), (1, e1)], 0, "InvalidPartOrder"),
        ("repeated", vec![(1, e1), (1, e1)], 0, "InvalidPartOrder"),
        ("unknown part", vec![(1, e1), (7, e3)], 0, "InvalidPart"),
        (
            "wrong etag",
            vec![(1, e1), (2, wrong.as_str())],
            0,
            "InvalidPart",
        ),
        (
            "middle part small",
            vec![(1, e1), (2, e2), (3, e3)],
            4,
            "EntityTooSmall",
        ),
        (
            "first part small",
            vec![(2, e2), (3, e3)],
            4,
            "EntityTooSmall",
        ),
        (
            "small part before an unknown one",
            vec![(2, e2), (7, e3)],
            4,
            "EntityTooSmall",
        ),
        (
            "unknown part before a small one",
            vec![(1, wrong.as_str()), (2, e2), (3, e3)],
            4,
            "InvalidPart",
        ),
    ] {
        let err = s
            .complete_upload(&b, "k", id, completion(&listed, min))
            .await
            .unwrap_err();
        let code = match err {
            StoreError::InvalidPartOrder => "InvalidPartOrder",
            StoreError::InvalidPart => "InvalidPart",
            StoreError::EntityTooSmall => "EntityTooSmall",
            other => panic!("{what}: {other:?}"),
        };
        assert_eq!(code, expected, "{what}");
        assert_eq!(numbers(&parts(&s, &b, "k", id).await), [1, 2, 3], "{what}");
        assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 3, "{what}");
        assert_eq!(count_rows(d.path(), "versions"), 0, "{what}");
    }
    assert!(matches!(
        s.complete_upload(&b, "other", id, completion(&[(1, e1)], 0))
            .await,
        Err(StoreError::NoSuchUpload)
    ));

    let v = s
        .complete_upload(&b, "k", id, completion(&[(1, e1), (3, e3)], 4))
        .await
        .unwrap()
        .version;
    assert_eq!(v.size, 5);
    assert_eq!(read_all(&s, &b, "k").await, b"aaaac");
    assert!(matches!(
        s.complete_upload(&b, "k", id, completion(&[(1, e1), (3, e3)], 4))
            .await,
        Err(StoreError::NoSuchUpload)
    ));
}

#[tokio::test]
async fn completed_object_survives_reopen() {
    let d = tempfile::tempdir().unwrap();
    let checksum = StoredChecksum {
        algo: "CRC64NVME".to_owned(),
        value: "AAAAAAAAAAA=".to_owned(),
        kind: ChecksumKind::FullObject,
    };
    let (b, id, up, done, listed) = {
        let s = open(d.path());
        let b = s.create_bucket("a").await.unwrap();
        let mut meta = ObjectMeta {
            content_type: Some("text/plain".to_owned()),
            storage_class: Some("STANDARD_IA".to_owned()),
            ..ObjectMeta::default()
        };
        meta.user_meta.insert("color".to_owned(), "blue".to_owned());
        meta.tags.insert("a".to_owned(), "1".to_owned());
        let up = s
            .create_upload(&b, "k", meta, None, initiator())
            .await
            .unwrap();
        let p1 = upload(&s, &b, "k", &up.upload_id, 1, b"first-").await;
        let p2 = upload(&s, &b, "k", &up.upload_id, 2, b"second").await;
        let mut c = completion(&[(1, &p1.etag), (2, &p2.etag)], 0);
        c.checksum = Some(checksum.clone());
        let done = s
            .complete_upload(&b, "k", &up.upload_id, c)
            .await
            .unwrap()
            .version;
        let listed = [(1, p1.etag), (2, p2.etag)];
        (b, up.upload_id.clone(), up, done, listed)
    };
    let s = open(d.path());
    let v = s
        .head_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(v.etag, "combined-etag");
    assert_eq!(v.size, 12);
    assert_eq!(v.parts_count, Some(2));
    assert_eq!(v.last_modified, up.initiated);
    assert_eq!(v.last_modified, done.last_modified);
    assert_eq!(v.meta.content_type.as_deref(), Some("text/plain"));
    assert_eq!(v.meta.storage_class.as_deref(), Some("STANDARD_IA"));
    assert_eq!(v.meta.user_meta, up.meta.user_meta);
    assert_eq!(v.meta.tags, up.meta.tags);
    assert_eq!(v.meta.checksum, Some(checksum));
    assert_eq!(read_all(&s, &b, "k").await, b"first-second");
    assert!(matches!(
        s.list_parts(&b, "k", &id, 0, 1000).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert_eq!(
        s.retried_completion(&b, "k", &id, &listed)
            .await
            .unwrap()
            .map(|v| v.etag),
        Some("combined-etag".to_owned())
    );
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
}

#[tokio::test]
async fn reopen_between_every_step_preserves_state() {
    let d = tempfile::tempdir().unwrap();
    let reopen = |s: Store| {
        drop(s);
        open_with_grace(d.path(), GRACE)
    };
    let s = open_with_grace(d.path(), GRACE);
    let b = s.create_bucket("a").await.unwrap();
    let id = create(&s, &b, "k").await.upload_id;

    let s = reopen(s);
    let (up, listed, _) = s.list_parts(&b, "k", &id, 0, 1000).await.unwrap();
    assert_eq!(up.upload_id, id);
    assert!(listed.is_empty());

    let p1 = upload(&s, &b, "k", &id, 1, b"part-one").await;
    let s = reopen(s);
    let listed = parts(&s, &b, "k", &id).await;
    assert_eq!(numbers(&listed), [1]);
    assert_eq!(listed[0].etag, p1.etag);
    assert_eq!(listed[0].size, p1.size);
    assert_eq!(listed[0].crc64nvme, p1.crc64nvme);

    let p2 = upload(&s, &b, "k", &id, 2, b"part-two").await;
    let s = reopen(s);
    assert_eq!(
        etags(&parts(&s, &b, "k", &id).await),
        [p1.etag.clone(), p2.etag.clone()]
    );

    let p2b = upload(&s, &b, "k", &id, 2, b"part-two-replaced").await;
    assert_ne!(p2b.etag, p2.etag);
    let s = reopen(s);
    let listed = parts(&s, &b, "k", &id).await;
    assert_eq!(numbers(&listed), [1, 2]);
    assert_eq!(etags(&listed), [p1.etag.clone(), p2b.etag.clone()]);
    assert_eq!(listed[1].size, p2b.size);
    assert_eq!(listed[1].crc64nvme, p2b.crc64nvme);
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 2);

    let done = s
        .complete_upload(
            &b,
            "k",
            &id,
            completion(&[(1, &p1.etag), (2, &p2b.etag)], 0),
        )
        .await
        .unwrap()
        .version;
    let s = reopen(s);
    assert_eq!(read_all(&s, &b, "k").await, b"part-onepart-two-replaced");
    let completed = s
        .retried_completion(&b, "k", &id, &[(1, p1.etag.clone()), (2, p2b.etag.clone())])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.etag, done.etag);
    assert!(matches!(
        s.list_parts(&b, "k", &id, 0, 1000).await,
        Err(StoreError::NoSuchUpload)
    ));
    for f in files_under(&bucket_dir(d.path(), &b)) {
        age(&f, 2 * GRACE);
    }
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);

    let second = create(&s, &b, "k").await.upload_id;
    upload(&s, &b, "k", &second, 1, b"abandoned").await;
    s.abort_upload(&b, "k", &second).await.unwrap();
    let s = reopen(s);
    assert!(matches!(
        s.list_parts(&b, "k", &second, 0, 1000).await,
        Err(StoreError::NoSuchUpload)
    ));
    assert_eq!(read_all(&s, &b, "k").await, b"part-onepart-two-replaced");
    assert_eq!(
        s.head_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap()
            .etag,
        done.etag
    );
    for f in files_under(&bucket_dir(d.path(), &b)) {
        age(&f, 2 * GRACE);
    }
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 2);
}

fn upload_keys(page: &mucket_store::UploadListPage) -> Vec<&str> {
    page.uploads.iter().map(|u| u.key.as_str()).collect()
}

#[tokio::test]
async fn list_uploads_orders_and_pages() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let mut ids = Vec::new();
    for key in ["b", "a", "a", "x/1", "x/2"] {
        ids.push(create(&s, &b, key).await.upload_id);
    }
    let all = s
        .list_uploads(
            &b,
            UploadListQuery {
                max_uploads: 1000,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(upload_keys(&all), ["a", "a", "b", "x/1", "x/2"]);
    let listed: Vec<&str> = all.uploads.iter().map(|u| u.upload_id.as_str()).collect();
    assert_eq!(listed, [&ids[1], &ids[2], &ids[0], &ids[3], &ids[4]]);
    assert!(all.uploads.iter().all(|u| u.initiator == initiator()));
    assert!(!all.is_truncated);
    assert_eq!(all.next_key_marker.as_deref(), Some("x/2"));
    assert_eq!(all.next_upload_id_marker.as_deref(), Some(ids[4].as_str()));

    let mut seen = Vec::new();
    let (mut key_marker, mut id_marker) = (None, None);
    loop {
        let page = s
            .list_uploads(
                &b,
                UploadListQuery {
                    key_marker: key_marker.clone(),
                    upload_id_marker: id_marker.clone(),
                    max_uploads: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        seen.extend(page.uploads.iter().map(|u| u.upload_id.clone()));
        if !page.is_truncated {
            break;
        }
        key_marker = page.next_key_marker;
        id_marker = page.next_upload_id_marker;
    }
    assert_eq!(seen, [1, 2, 0, 3, 4].map(|i| ids[i].clone()));

    let grouped = s
        .list_uploads(
            &b,
            UploadListQuery {
                delimiter: Some("/".to_owned()),
                max_uploads: 1000,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(upload_keys(&grouped), ["a", "a", "b"]);
    assert_eq!(grouped.common_prefixes, ["x/"]);
}

#[tokio::test]
async fn list_uploads_markers_and_prefix_skip() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let mut ids = Vec::new();
    for key in ["a", "a", "b", "x/1", "x/2", "y"] {
        ids.push(create(&s, &b, key).await.upload_id);
    }
    let query =
        |key_marker: &str, id_marker: Option<&str>, delimiter: Option<&str>| UploadListQuery {
            key_marker: Some(key_marker.to_owned()),
            upload_id_marker: id_marker.map(str::to_owned),
            delimiter: delimiter.map(str::to_owned),
            max_uploads: 1000,
            ..Default::default()
        };

    let page = s.list_uploads(&b, query("a", None, None)).await.unwrap();
    assert_eq!(upload_keys(&page), ["b", "x/1", "x/2", "y"]);

    let page = s
        .list_uploads(&b, query("a", Some(&ids[0]), None))
        .await
        .unwrap();
    assert_eq!(upload_keys(&page), ["a", "b", "x/1", "x/2", "y"]);
    assert_eq!(page.uploads[0].upload_id, ids[1]);

    let alone = UploadListQuery {
        upload_id_marker: Some(ids[0].clone()),
        max_uploads: 1000,
        ..Default::default()
    };
    assert_eq!(
        upload_keys(&s.list_uploads(&b, alone).await.unwrap()).len(),
        6
    );

    let page = s
        .list_uploads(&b, query("x/1", None, Some("/")))
        .await
        .unwrap();
    assert_eq!(upload_keys(&page), ["y"]);
    assert!(page.common_prefixes.is_empty());

    let page = s
        .list_uploads(&b, query("b", None, Some("/")))
        .await
        .unwrap();
    assert_eq!(upload_keys(&page), ["y"]);
    assert_eq!(page.common_prefixes, ["x/"]);
}

#[tokio::test]
async fn list_uploads_prefix_pages_and_zero() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    for key in ["a", "x/1", "x/2", "x/3", "y/1", "y/2"] {
        create(&s, &b, key).await;
    }
    let page = s
        .list_uploads(
            &b,
            UploadListQuery {
                delimiter: Some("/".to_owned()),
                max_uploads: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(upload_keys(&page), ["a"]);
    assert_eq!(page.common_prefixes, ["x/"]);
    assert!(page.is_truncated);
    assert_eq!(page.next_key_marker.as_deref(), Some("x/"));
    assert_eq!(page.next_upload_id_marker, None);

    let page = s
        .list_uploads(
            &b,
            UploadListQuery {
                delimiter: Some("/".to_owned()),
                key_marker: page.next_key_marker,
                max_uploads: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.common_prefixes, ["y/"]);
    assert!(!page.is_truncated);

    let page = s
        .list_uploads(
            &b,
            UploadListQuery {
                prefix: "x/".to_owned(),
                max_uploads: 1000,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(upload_keys(&page), ["x/1", "x/2", "x/3"]);

    let page = s
        .list_uploads(&b, UploadListQuery::default())
        .await
        .unwrap();
    assert!(page.uploads.is_empty() && !page.is_truncated);
}

#[tokio::test]
async fn part_checksums_survive_reopen_into_manifest() {
    let d = tempfile::tempdir().unwrap();
    let reopen = |s: Store| {
        drop(s);
        open(d.path())
    };
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let up = s
        .create_upload(
            &b,
            "k",
            ObjectMeta::default(),
            Some(("CRC32".to_owned(), ChecksumKind::Composite)),
            initiator(),
        )
        .await
        .unwrap();
    let id = up.upload_id;
    let mut before = Vec::new();
    for (n, bytes, value) in [(1, b"one".as_slice(), "AAAAAQ=="), (2, b"two", "AAAAAg==")] {
        let mut part = new_part(&s, bytes).await;
        part.checksum = Some(value.to_owned());
        before.push(s.upload_part(&b, "k", &id, n, part).await.unwrap());
    }

    let s = reopen(s);
    let (up, listed, _) = s.list_parts(&b, "k", &id, 0, 1000).await.unwrap();
    assert_eq!(
        up.checksum,
        Some(("CRC32".to_owned(), ChecksumKind::Composite))
    );
    let values = |parts: &[PartInfo]| -> Vec<Option<String>> {
        parts.iter().map(|p| p.checksum.clone()).collect()
    };
    assert_eq!(
        values(&listed),
        [Some("AAAAAQ==".to_owned()), Some("AAAAAg==".to_owned())]
    );
    assert_eq!(values(&listed), values(&before));

    let object = StoredChecksum {
        algo: "CRC32".to_owned(),
        value: format!(
            "{}{}-2",
            listed[0].checksum.as_deref().unwrap(),
            listed[1].checksum.as_deref().unwrap()
        ),
        kind: ChecksumKind::Composite,
    };
    let mut c = completion(&[(1, &listed[0].etag), (2, &listed[1].etag)], 0);
    c.checksum = Some(object.clone());
    s.complete_upload(&b, "k", &id, c).await.unwrap();

    let s = reopen(s);
    assert_eq!(
        s.head_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap()
            .meta
            .checksum,
        Some(object.clone())
    );
    let retried = s
        .retried_completion(
            &b,
            "k",
            &id,
            &[(1, listed[0].etag.clone()), (2, listed[1].etag.clone())],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retried.meta.checksum, Some(object));
    let conn = rusqlite::Connection::open(d.path().join("meta.sqlite")).unwrap();
    let manifest: Vec<(u32, Option<String>)> = conn
        .prepare("SELECT part_number, checksum_value FROM version_parts ORDER BY part_number")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        manifest,
        [
            (1, Some("AAAAAQ==".to_owned())),
            (2, Some("AAAAAg==".to_owned()))
        ]
    );
}

async fn complete_three(s: &Store, b: &Bucket, key: &str, sizes: [&[u8]; 3]) {
    let up = create(s, b, key).await;
    let mut listed = Vec::new();
    for (i, bytes) in sizes.iter().enumerate() {
        let n = i as u32 + 1;
        let part = upload(s, b, key, &up.upload_id, n, bytes).await;
        listed.push((n, part.etag));
    }
    let list: Vec<(u32, &str)> = listed.iter().map(|(n, e)| (*n, e.as_str())).collect();
    s.complete_upload(b, key, &up.upload_id, completion(&list, 0))
        .await
        .unwrap();
}

#[tokio::test]
async fn head_part_ranges() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    complete_three(&s, &b, "k", [b"abc", b"d", b"efgh"]).await;
    let range = |loc: Option<mucket_store::PartLocation>| loc.map(|l| l.range);
    assert_eq!(
        range(
            s.head_part(&b, "k", &VersionSelector::Latest, 1)
                .await
                .unwrap()
                .1
        ),
        Some(0..3)
    );
    let (version, second) = s
        .head_part(&b, "k", &VersionSelector::Latest, 2)
        .await
        .unwrap();
    assert_eq!(version.parts_count, Some(3));
    assert_eq!(range(second), Some(3..4));
    assert_eq!(
        range(
            s.head_part(&b, "k", &VersionSelector::Latest, 3)
                .await
                .unwrap()
                .1
        ),
        Some(4..8)
    );
    assert!(
        s.head_part(&b, "k", &VersionSelector::Latest, 4)
            .await
            .unwrap()
            .1
            .is_none()
    );
    assert!(
        s.head_part(&b, "k", &VersionSelector::Latest, 0)
            .await
            .unwrap()
            .1
            .is_none()
    );

    let mut w = s.begin_blob().await.unwrap();
    w.write(b"hello").await.unwrap();
    s.put_object(
        &b,
        "single",
        w.finish().await.unwrap(),
        ObjectMeta::default(),
    )
    .await
    .unwrap();
    let (version, first) = s
        .head_part(&b, "single", &VersionSelector::Latest, 1)
        .await
        .unwrap();
    assert_eq!(version.parts_count, None);
    assert_eq!(range(first), Some(0..5));
    assert!(
        s.head_part(&b, "single", &VersionSelector::Latest, 2)
            .await
            .unwrap()
            .1
            .is_none()
    );
    assert!(matches!(
        s.head_part(&b, "missing", &VersionSelector::Latest, 1)
            .await,
        Err(StoreError::NoSuchKey)
    ));
}

#[tokio::test]
async fn object_parts_pages() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    complete_three(&s, &b, "k", [b"abc", b"d", b"efgh"]).await;
    let (_, first, truncated) = s
        .object_parts(&b, "k", &VersionSelector::Latest, 0, 2)
        .await
        .unwrap();
    assert_eq!(
        first
            .iter()
            .map(|p| (p.part_number, p.size))
            .collect::<Vec<_>>(),
        [(1, 3), (2, 1)]
    );
    assert!(truncated);
    let (_, rest, truncated) = s
        .object_parts(&b, "k", &VersionSelector::Latest, 2, 2)
        .await
        .unwrap();
    assert_eq!(rest.iter().map(|p| p.part_number).collect::<Vec<_>>(), [3]);
    assert!(!truncated);
    assert!(rest[0].checksum.is_none());

    let mut w = s.begin_blob().await.unwrap();
    w.write(b"hello").await.unwrap();
    s.put_object(
        &b,
        "single",
        w.finish().await.unwrap(),
        ObjectMeta::default(),
    )
    .await
    .unwrap();
    let (version, parts, truncated) = s
        .object_parts(&b, "single", &VersionSelector::Latest, 0, 1000)
        .await
        .unwrap();
    assert_eq!(version.parts_count, None);
    assert!(parts.is_empty() && !truncated);
}

async fn put_bytes(s: &Store, b: &Bucket, key: &str, bytes: &[u8]) -> ObjectVersion {
    let mut w = s.begin_blob().await.unwrap();
    w.write(bytes).await.unwrap();
    s.put_object(b, key, w.finish().await.unwrap(), ObjectMeta::default())
        .await
        .unwrap()
}

async fn complete_two(
    s: &Store,
    b: &Bucket,
    key: &str,
    bodies: [&[u8]; 2],
) -> (String, ObjectVersion, Vec<(u32, String)>) {
    let up = create(s, b, key).await;
    let p1 = upload(s, b, key, &up.upload_id, 1, bodies[0]).await;
    let p2 = upload(s, b, key, &up.upload_id, 2, bodies[1]).await;
    let c = completion(&[(1, &p1.etag), (2, &p2.etag)], 0);
    let v = s.complete_upload(b, key, &up.upload_id, c).await.unwrap();
    (up.upload_id, v.version, vec![(1, p1.etag), (2, p2.etag)])
}

fn version_ids(root: &Path, key: &str) -> Vec<(String, bool)> {
    let conn = rusqlite::Connection::open(root.join("meta.sqlite")).unwrap();
    let mut stmt = conn
        .prepare("SELECT version_id, is_latest FROM versions WHERE key = ?1 ORDER BY seq DESC")
        .unwrap();
    stmt.query_map([key.as_bytes()], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[tokio::test]
async fn complete_upload_per_state() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    s.set_bucket_versioning(&b, true).await.unwrap();
    let v1 = put_bytes(&s, &b, "k", b"v1").await;
    let (_, u1, _) = complete_two(&s, &b, "k", [b"u1-a", b"u1-b"]).await;
    assert_ne!(u1.version_id, "null");
    assert_eq!(
        version_ids(d.path(), "k"),
        [
            (u1.version_id.clone(), true),
            (v1.version_id.clone(), false)
        ]
    );
    s.set_bucket_versioning(&b, false).await.unwrap();
    let (_, u2, _) = complete_two(&s, &b, "k", [b"u2-a", b"u2-b"]).await;
    assert_eq!(u2.version_id, "null");
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 5);
    assert_eq!(count_rows(d.path(), "version_parts"), 4);
    let (_, u3, _) = complete_two(&s, &b, "k", [b"u3-a", b"u3-b"]).await;
    assert_eq!(u3.version_id, "null");
    assert_eq!(
        version_ids(d.path(), "k"),
        [
            ("null".to_owned(), true),
            (u1.version_id.clone(), false),
            (v1.version_id.clone(), false)
        ]
    );
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 5);
    assert_eq!(count_rows(d.path(), "version_parts"), 4);
    assert_eq!(read_all(&s, &b, "k").await, b"u3-au3-b");
    assert_eq!(s.version_invariant_violations().await.unwrap(), 0);
}

#[tokio::test]
async fn retried_completion_finds_noncurrent_version() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    s.set_bucket_versioning(&b, true).await.unwrap();
    let (id, v, listed) = complete_two(&s, &b, "k", [b"a", b"b"]).await;
    put_bytes(&s, &b, "k", b"over").await;
    let r = s
        .retried_completion(&b, "k", &id, &listed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.version_id, v.version_id);

    let plain = s.create_bucket("plain").await.unwrap();
    let (id, _, listed) = complete_two(&s, &plain, "k", [b"a", b"b"]).await;
    put_bytes(&s, &plain, "k", b"over").await;
    assert!(
        s.retried_completion(&plain, "k", &id, &listed)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(s.version_invariant_violations().await.unwrap(), 0);
}

async fn put_object(s: &Store, b: &Bucket, key: &str, bytes: &[u8]) {
    let mut w = s.begin_blob().await.unwrap();
    w.write(bytes).await.unwrap();
    let blob = w.finish().await.unwrap();
    s.put_object(b, key, blob, ObjectMeta::default())
        .await
        .unwrap();
}

fn if_absent(listed: &[(u32, &str)]) -> Completion {
    Completion {
        cond: WriteCondition::IfAbsent,
        ..completion(listed, 0)
    }
}

#[tokio::test]
async fn if_absent_completion_conflicts_after_a_delete_of_the_key() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    put_object(&s, &b, "k", b"old").await;
    let before = create(&s, &b, "k").await;
    let p = upload(&s, &b, "k", &before.upload_id, 1, b"new").await;
    s.delete_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    let after = create(&s, &b, "k").await;
    let q = upload(&s, &b, "k", &after.upload_id, 1, b"newer").await;
    let absent = create(&s, &b, "never-written").await;
    let r = upload(&s, &b, "never-written", &absent.upload_id, 1, b"x").await;
    s.delete_object(&b, "never-written", &VersionSelector::Latest)
        .await
        .unwrap();
    let recreated = create(&s, &b, "back").await;
    let t = upload(&s, &b, "back", &recreated.upload_id, 1, b"x").await;
    s.delete_object(&b, "back", &VersionSelector::Latest)
        .await
        .unwrap();
    put_object(&s, &b, "back", b"again").await;

    drop(s);
    let s = open(d.path());
    assert!(matches!(
        s.complete_upload(&b, "k", &before.upload_id, if_absent(&[(1, &p.etag)]))
            .await,
        Err(StoreError::ConditionalRequestConflict)
    ));
    assert_eq!(numbers(&parts(&s, &b, "k", &before.upload_id).await), [1]);
    s.complete_upload(&b, "k", &after.upload_id, if_absent(&[(1, &q.etag)]))
        .await
        .unwrap();
    assert!(matches!(
        s.complete_upload(
            &b,
            "never-written",
            &absent.upload_id,
            if_absent(&[(1, &r.etag)]),
        )
        .await,
        Err(StoreError::ConditionalRequestConflict)
    ));
    assert!(matches!(
        s.complete_upload(&b, "back", &recreated.upload_id, if_absent(&[(1, &t.etag)]))
            .await,
        Err(StoreError::PreconditionFailed)
    ));
    s.complete_upload(&b, "k", &before.upload_id, completion(&[(1, &p.etag)], 0))
        .await
        .unwrap();
}

#[tokio::test]
async fn delete_marker_and_version_deletes_conflict_too() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    s.set_bucket_versioning(&b, true).await.unwrap();
    let marked = create(&s, &b, "m").await;
    let p = upload(&s, &b, "m", &marked.upload_id, 1, b"m").await;
    s.delete_objects(&b, vec![("m".to_owned(), VersionSelector::Latest)])
        .await
        .unwrap();
    put_object(&s, &b, "v", b"one").await;
    let version = s
        .head_object(&b, "v", &VersionSelector::Latest)
        .await
        .unwrap()
        .version_id;
    let removed = create(&s, &b, "v").await;
    let q = upload(&s, &b, "v", &removed.upload_id, 1, b"v").await;
    let sel = s.version_selector(Some(&version)).unwrap();
    s.delete_object(&b, "v", &sel).await.unwrap();

    for (key, id, etag) in [
        ("m", &marked.upload_id, &p.etag),
        ("v", &removed.upload_id, &q.etag),
    ] {
        assert!(
            matches!(
                s.complete_upload(&b, key, id, if_absent(&[(1, etag)]))
                    .await,
                Err(StoreError::ConditionalRequestConflict)
            ),
            "{key}"
        );
    }
}
