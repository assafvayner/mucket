use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use futures_util::TryStreamExt as _;
use mucket_store::{
    Bucket, Completion, Deletion, NewPart, ObjectMeta, ObjectReader, ObjectVersion, PartInfo,
    Store, StoreError, StoreOptions, VersionSelector, WriteCondition,
};

fn initiator() -> String {
    "i".to_owned()
}

const GRACE: Duration = Duration::from_secs(3600);
const MIB: usize = 1 << 20;

fn open(dir: &Path) -> Store {
    Store::open(dir, StoreOptions::default()).unwrap()
}

fn open_with_grace(dir: &Path) -> Store {
    Store::open(
        dir,
        StoreOptions {
            gc_grace: GRACE,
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

fn age_all(dir: &Path, by: Duration) {
    for f in files_under(dir) {
        fs::File::options()
            .write(true)
            .open(&f)
            .unwrap()
            .set_modified(SystemTime::now() - by)
            .unwrap();
    }
}

/// A reader's deferred unlink runs on the blocking pool after its last pin drops.
async fn assert_files_left(dir: &Path, expected: usize) -> Vec<PathBuf> {
    for _ in 0..500 {
        let files = files_under(dir);
        if files.len() == expected {
            return files;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let files = files_under(dir);
    assert_eq!(files.len(), expected, "{files:?}");
    files
}

fn count_rows(root: &Path, table: &str) -> i64 {
    let conn = rusqlite::Connection::open(root.join("meta.sqlite")).unwrap();
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

async fn collect(reader: ObjectReader, range: Range<u64>, chunk: usize) -> Vec<u8> {
    let chunks: Vec<_> = reader
        .into_stream(range, chunk)
        .try_collect()
        .await
        .unwrap();
    assert!(chunks.iter().all(|c| !c.is_empty() && c.len() <= chunk));
    chunks.concat()
}

async fn read_all(s: &Store, b: &Bucket, key: &str) -> Vec<u8> {
    let (v, reader) = s
        .get_object(b, key, &VersionSelector::Latest)
        .await
        .unwrap();
    collect(reader, 0..v.size, 64 << 10).await
}

async fn put(s: &Store, b: &Bucket, key: &str, bytes: &[u8]) -> ObjectVersion {
    let mut w = s.begin_blob().await.unwrap();
    w.write(bytes).await.unwrap();
    s.put_object(b, key, w.finish().await.unwrap(), ObjectMeta::default())
        .await
        .unwrap()
}

async fn upload(s: &Store, b: &Bucket, key: &str, id: &str, n: u32, bytes: &[u8]) -> PartInfo {
    let mut w = s.begin_blob().await.unwrap();
    w.write(bytes).await.unwrap();
    let part = NewPart {
        blob: w.finish().await.unwrap(),
        checksum: None,
        crc64nvme: String::new(),
    };
    s.upload_part(b, key, id, n, part).await.unwrap()
}

fn completion(parts: &[&PartInfo]) -> Completion {
    Completion {
        parts: parts
            .iter()
            .map(|p| (p.part_number, p.etag.clone()))
            .collect(),
        etag: format!("test-{}", parts.len()),
        checksum: None,
        cond: WriteCondition::Always,
        min_part_size: 0,
    }
}

/// Creates an upload of `key`, uploads `bodies` as parts 1.., and returns the upload id and parts.
async fn upload_all(
    s: &Store,
    b: &Bucket,
    key: &str,
    bodies: &[Vec<u8>],
) -> (String, Vec<PartInfo>) {
    let up = s
        .create_upload(b, key, ObjectMeta::default(), None, initiator())
        .await
        .unwrap();
    let mut parts = Vec::new();
    for (i, body) in bodies.iter().enumerate() {
        parts.push(upload(s, b, key, &up.upload_id, i as u32 + 1, body).await);
    }
    (up.upload_id, parts)
}

async fn multipart(s: &Store, b: &Bucket, key: &str, bodies: &[Vec<u8>]) -> ObjectVersion {
    let (id, parts) = upload_all(s, b, key, bodies).await;
    let all: Vec<&PartInfo> = parts.iter().collect();
    s.complete_upload(b, key, &id, completion(&all))
        .await
        .unwrap()
        .version
}

#[tokio::test]
async fn ranges_across_parts_are_exact() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let mut next = 0u8;
    let bodies: Vec<Vec<u8>> = [3usize, 1, 4, 1, 5]
        .iter()
        .map(|&len| {
            (0..len)
                .map(|_| {
                    next += 1;
                    next
                })
                .collect()
        })
        .collect();
    let whole = bodies.concat();
    let v = multipart(&s, &b, "k", &bodies).await;
    assert_eq!(v.size, 14);
    assert_eq!(v.parts_count, Some(5));
    for start in 0..14u64 {
        for end in start + 1..=14 {
            let (_, reader) = s
                .get_object(&b, "k", &VersionSelector::Latest)
                .await
                .unwrap();
            assert_eq!(
                collect(reader, start..end, 2).await,
                whole[start as usize..end as usize],
                "{start}..{end}"
            );
        }
    }
    let (_, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(reader.part_range(1), Some(0..3));
    assert_eq!(reader.part_range(3), Some(4..8));
    assert_eq!(reader.part_range(5), Some(9..14));
    assert_eq!(reader.part_range(6), None);
}

#[tokio::test]
async fn multipart_reader_survives_overwrite_and_delete() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let bodies = vec![vec![0x01; MIB], vec![0x02; MIB], vec![0x03; MIB]];
    multipart(&s, &b, "k", &bodies).await;
    let (v, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    put(&s, &b, "k", b"replacement").await;
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 3);
    assert_eq!(collect(reader, 0..v.size, 64 << 10).await, bodies.concat());
    assert!(
        s.head_object(&b, "k", &VersionSelector::Latest)
            .await
            .is_err()
    );
    assert_files_left(&bucket_dir(d.path(), &b), 0).await;
}

#[tokio::test]
async fn gc_keeps_aged_manifest_blobs() {
    let d = tempfile::tempdir().unwrap();
    let bodies = vec![b"p1".to_vec(), b"p2".to_vec(), b"p3".to_vec()];
    let b = {
        let s = open_with_grace(d.path());
        let b = s.create_bucket("a").await.unwrap();
        multipart(&s, &b, "k", &bodies).await;
        age_all(&bucket_dir(d.path(), &b), 2 * GRACE);
        assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
        b
    };
    let s = open_with_grace(d.path());
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert_eq!(read_all(&s, &b, "k").await, b"p1p2p3");
}

#[tokio::test]
async fn gc_skips_blobs_pinned_by_reader() {
    let d = tempfile::tempdir().unwrap();
    let s = open_with_grace(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let bodies = vec![vec![1; 64 << 10], vec![2; 64 << 10], vec![3; 64 << 10]];
    multipart(&s, &b, "k", &bodies).await;
    age_all(&bucket_dir(d.path(), &b), 2 * GRACE);
    let (v, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 3);
    assert_eq!(collect(reader, 0..v.size, 64 << 10).await, bodies.concat());
    assert_files_left(&bucket_dir(d.path(), &b), 0).await;
}

#[tokio::test]
async fn deferred_unlink_lost_in_crash_is_collected() {
    let d = tempfile::tempdir().unwrap();
    let b = {
        let s = open_with_grace(d.path());
        let b = s.create_bucket("a").await.unwrap();
        multipart(&s, &b, "k", &[b"one".to_vec(), b"two".to_vec()]).await;
        let (_, reader) = s
            .get_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap();
        assert_eq!(
            s.delete_object(&b, "k", &VersionSelector::Latest)
                .await
                .unwrap(),
            Deletion::Plain { existed: true }
        );
        std::mem::forget(reader);
        b
    };
    let s = open_with_grace(d.path());
    assert!(matches!(
        s.head_object(&b, "k", &VersionSelector::Latest).await,
        Err(StoreError::NoSuchKey)
    ));
    let files = files_under(&bucket_dir(d.path(), &b));
    assert_eq!(files.len(), 2);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    age_all(&bucket_dir(d.path(), &b), 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 2);
    assert!(files.iter().all(|f| !f.exists()));
}

#[tokio::test]
async fn complete_unlinks_unlisted_parts() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let bodies = vec![b"p1".to_vec(), b"p2".to_vec(), b"p3".to_vec()];
    let (id, parts) = upload_all(&s, &b, "k", &bodies).await;
    let v = s
        .complete_upload(&b, "k", &id, completion(&[&parts[0], &parts[2]]))
        .await
        .unwrap()
        .version;
    assert_eq!(v.parts_count, Some(2));
    assert_eq!(v.size, 4);
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 2);
    assert_eq!(read_all(&s, &b, "k").await, b"p1p3");
    assert_eq!(count_rows(d.path(), "parts"), 0);
    assert_eq!(count_rows(d.path(), "uploads"), 0);
    assert_eq!(count_rows(d.path(), "version_parts"), 2);
}

#[tokio::test]
async fn complete_rechecks_etags_in_transaction() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let (id, parts) = upload_all(&s, &b, "k", &[b"p1".to_vec(), b"p2".to_vec()]).await;
    let mut c = completion(&[&parts[0], &parts[1]]);
    c.parts[1].1 = "0".repeat(32);
    assert!(matches!(
        s.complete_upload(&b, "k", &id, c).await,
        Err(StoreError::InvalidPart)
    ));
    let (_, listed, _) = s.list_parts(&b, "k", &id, 0, 1000).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 2);
    assert!(matches!(
        s.head_object(&b, "k", &VersionSelector::Latest).await,
        Err(StoreError::NoSuchKey)
    ));
    s.complete_upload(&b, "k", &id, completion(&[&parts[0], &parts[1]]))
        .await
        .unwrap();
    assert_eq!(read_all(&s, &b, "k").await, b"p1p2");
}

#[tokio::test]
async fn retried_completion_finds_the_upload() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let (id, parts) = upload_all(&s, &b, "k", &[b"p1".to_vec()]).await;
    let listed = completion(&[&parts[0]]).parts;
    let found = |key: &'static str| {
        let (s, b, id, listed) = (&s, &b, &id, &listed);
        async move {
            s.retried_completion(b, key, id, listed)
                .await
                .unwrap()
                .map(|r| r.version)
        }
    };
    assert!(found("k").await.is_none());
    let v = s
        .complete_upload(&b, "k", &id, completion(&[&parts[0]]))
        .await
        .unwrap()
        .version;
    let completed = found("k").await.unwrap();
    assert_eq!(completed.etag, v.etag);
    assert_eq!(completed.parts_count, Some(1));
    assert!(found("other").await.is_none());
    put(&s, &b, "k", b"plain").await;
    assert!(found("k").await.is_none());
}

#[tokio::test]
async fn complete_respects_write_condition() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let existing = put(&s, &b, "k", b"old").await;
    let (id, parts) = upload_all(&s, &b, "k", &[b"new".to_vec()]).await;
    for (cond, expected) in [
        (WriteCondition::IfAbsent, "PreconditionFailed"),
        (WriteCondition::IfMatch("0".into()), "PreconditionFailed"),
    ] {
        let mut c = completion(&[&parts[0]]);
        c.cond = cond;
        let err = s.complete_upload(&b, "k", &id, c).await.unwrap_err();
        assert!(
            matches!(err, StoreError::PreconditionFailed),
            "{expected}: {err:?}"
        );
        let (_, listed, _) = s.list_parts(&b, "k", &id, 0, 1000).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(read_all(&s, &b, "k").await, b"old");
    }
    let mut c = completion(&[&parts[0]]);
    c.cond = WriteCondition::IfMatch(existing.etag);
    s.complete_upload(&b, "k", &id, c).await.unwrap();
    assert_eq!(read_all(&s, &b, "k").await, b"new");
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 1);

    let (id, parts) = upload_all(&s, &b, "missing", &[b"x".to_vec()]).await;
    let mut c = completion(&[&parts[0]]);
    c.cond = WriteCondition::IfMatch("*".into());
    assert!(matches!(
        s.complete_upload(&b, "missing", &id, c).await,
        Err(StoreError::NoSuchKey)
    ));
    let mut c = completion(&[&parts[0]]);
    c.cond = WriteCondition::IfAbsent;
    s.complete_upload(&b, "missing", &id, c).await.unwrap();
    assert_eq!(read_all(&s, &b, "missing").await, b"x");
}

#[tokio::test]
async fn ten_thousand_parts() {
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
    let bodies: Vec<Vec<u8>> = (0..10_000u32).map(|i| vec![(i % 251) as u8]).collect();
    let v = multipart(&s, &b, "k", &bodies).await;
    assert_eq!(v.parts_count, Some(10_000));
    assert_eq!(v.size, 10_000);
    let (got, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(got.parts_count, Some(10_000));
    assert_eq!(reader.part_range(10_000), Some(9_999..10_000));
    assert_eq!(
        collect(reader, 0..got.size, 64 << 10).await,
        bodies.concat()
    );
}

#[tokio::test]
async fn delete_unlinks_every_part_blob() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let bodies = vec![b"p1".to_vec(), b"p2".to_vec(), b"p3".to_vec()];
    multipart(&s, &b, "k", &bodies).await;
    multipart(&s, &b, "other", &bodies).await;
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 6);
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 3);
    assert_eq!(
        s.delete_objects(&b, vec![("other".to_owned(), VersionSelector::Latest)])
            .await
            .unwrap(),
        [Deletion::Plain { existed: true }]
    );
    assert_eq!(
        files_under(&bucket_dir(d.path(), &b)),
        Vec::<PathBuf>::new()
    );
    assert_eq!(count_rows(d.path(), "version_parts"), 0);
    assert_eq!(count_rows(d.path(), "versions"), 0);
}

fn age_dir(dir: &Path, by: Duration) {
    fs::File::open(dir)
        .unwrap()
        .set_modified(SystemTime::now() - by)
        .unwrap();
}

#[tokio::test]
async fn reader_survives_delete_bucket() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let bodies = vec![vec![0x01; MIB], vec![0x02; MIB], vec![0x03; MIB]];
    multipart(&s, &b, "k", &bodies).await;
    let (v, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    s.delete_bucket("a").await.unwrap();
    assert_eq!(collect(reader, 0..v.size, 64 << 10).await, bodies.concat());
    assert_files_left(&bucket_dir(d.path(), &b), 0).await;
}

#[tokio::test]
async fn single_blob_reader_survives_delete_bucket() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let body = vec![0x07; 3 * MIB];
    put(&s, &b, "k", &body).await;
    let (v, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    s.delete_bucket("a").await.unwrap();
    assert!(!bucket_dir(d.path(), &b).exists());
    assert_eq!(collect(reader, 0..v.size, 64 << 10).await, body);
}

#[tokio::test]
async fn delete_bucket_without_readers_removes_dir() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    multipart(&s, &b, "k", &[b"p1".to_vec(), b"p2".to_vec()]).await;
    let (_, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    drop(reader);
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    s.delete_bucket("a").await.unwrap();
    assert!(!bucket_dir(d.path(), &b).exists());
}

#[tokio::test]
async fn gc_keeps_pinned_orphan_bucket_dir_until_reader_drops() {
    let d = tempfile::tempdir().unwrap();
    let s = open_with_grace(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let bodies = vec![vec![1; 64 << 10], vec![2; 64 << 10]];
    multipart(&s, &b, "k", &bodies).await;
    let (v, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(
        s.delete_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap(),
        Deletion::Plain { existed: true }
    );
    s.delete_bucket("a").await.unwrap();
    let dir = bucket_dir(d.path(), &b);
    assert!(dir.exists());
    age_all(&dir, 2 * GRACE);
    age_dir(&dir, 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert!(dir.exists());
    assert_eq!(collect(reader, 0..v.size, 64 << 10).await, bodies.concat());
    assert_files_left(&dir, 0).await;
    age_dir(&dir, 2 * GRACE);
    s.gc().await.unwrap();
    assert!(!dir.exists());
}

/// The file of the part whose bytes are `body`.
fn part_file(dir: &Path, body: &[u8]) -> PathBuf {
    files_under(dir)
        .into_iter()
        .find(|f| fs::read(f).unwrap() == body)
        .unwrap()
}

async fn stream_result(reader: ObjectReader, size: u64) -> (usize, bool) {
    let mut stream = reader.into_stream(0..size, 4);
    let mut read = 0;
    while let Some(chunk) = futures_util::StreamExt::next(&mut stream).await {
        match chunk {
            Ok(c) => read += c.len(),
            Err(_) => return (read, true),
        }
    }
    (read, false)
}

#[tokio::test]
async fn truncated_part_file_is_a_stream_error() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let bodies = vec![
        b"first---".to_vec(),
        b"second--".to_vec(),
        b"third---".to_vec(),
    ];
    multipart(&s, &b, "k", &bodies).await;
    let file = part_file(&bucket_dir(d.path(), &b), b"second--");
    fs::File::options()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(3)
        .unwrap();
    let (v, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    let (read, failed) = stream_result(reader, v.size).await;
    assert!(failed, "stream ended cleanly after {read} bytes");
    assert!(read < 24);
}

#[tokio::test]
async fn removed_part_file_is_a_stream_error() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let bodies = vec![b"first---".to_vec(), b"second--".to_vec()];
    multipart(&s, &b, "k", &bodies).await;
    fs::remove_file(part_file(&bucket_dir(d.path(), &b), b"second--")).unwrap();
    let (v, reader) = s
        .get_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    let (read, failed) = stream_result(reader, v.size).await;
    assert!(failed, "stream ended cleanly after {read} bytes");
    assert_eq!(read, 8);
}

#[tokio::test]
async fn retried_completion_must_list_the_completed_parts() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = s.create_bucket("a").await.unwrap();
    let (id, parts) = upload_all(&s, &b, "k", &[b"p1".to_vec(), b"p2".to_vec()]).await;
    let listed = completion(&[&parts[0], &parts[1]]).parts;
    assert!(
        s.retried_completion(&b, "k", &id, &listed)
            .await
            .unwrap()
            .is_none()
    );
    let done = s
        .complete_upload(&b, "k", &id, completion(&[&parts[0], &parts[1]]))
        .await
        .unwrap()
        .version;
    let same = s
        .retried_completion(&b, "k", &id, &listed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(same.version.etag, done.etag);
    assert_eq!(same.part_checksums, [None, None]);
    let mut wrong_etag = listed.clone();
    wrong_etag[1].1 = "0".repeat(32);
    for (what, parts) in [
        ("subset", listed[..1].to_vec()),
        ("wrong etag", wrong_etag),
        (
            "extra part",
            [listed.clone(), vec![(3, parts[0].etag.clone())]].concat(),
        ),
    ] {
        assert!(
            matches!(
                s.retried_completion(&b, "k", &id, &parts).await,
                Err(StoreError::InvalidPart)
            ),
            "{what}"
        );
    }
}

#[tokio::test]
async fn reader_of_deleted_version_finishes() {
    let d = tempfile::tempdir().unwrap();
    let s = open_with_grace(d.path());
    let b = s.create_bucket("a").await.unwrap();
    s.set_bucket_versioning(&b, true).await.unwrap();
    let bodies = vec![vec![1; 64 << 10], vec![2; 64 << 10], vec![3; 64 << 10]];
    let m1 = multipart(&s, &b, "k", &bodies).await;
    let v2 = put(&s, &b, "k", b"second").await;
    let m1_sel = s.version_selector(Some(&m1.version_id)).unwrap();
    let v2_sel = s.version_selector(Some(&v2.version_id)).unwrap();
    let (r1_version, r1) = s.get_object(&b, "k", &m1_sel).await.unwrap();
    let (r2_version, r2) = s.get_object(&b, "k", &v2_sel).await.unwrap();
    s.delete_object(&b, "k", &m1_sel).await.unwrap();
    s.delete_object(&b, "k", &v2_sel).await.unwrap();
    put(&s, &b, "k", b"third").await;
    let dir = bucket_dir(d.path(), &b);
    age_all(&dir, 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert_eq!(files_under(&dir).len(), 4);
    assert_eq!(
        collect(r1, 0..r1_version.size, 64 << 10).await,
        bodies.concat()
    );
    assert_eq!(collect(r2, 0..r2_version.size, 64 << 10).await, b"second");
    let left = assert_files_left(&dir, 1).await;
    assert_eq!(fs::read(&left[0]).unwrap(), b"third");
    assert_eq!(read_all(&s, &b, "k").await, b"third");
}

async fn read_version(s: &Store, b: &Bucket, key: &str, id: &str) -> Vec<u8> {
    let sel = s.version_selector(Some(id)).unwrap();
    let (v, reader) = s.get_object(b, key, &sel).await.unwrap();
    collect(reader, 0..v.size, 64 << 10).await
}

/// A pinned noncurrent multipart version deleted by id defers its unlinks to the reader; a crash
/// before the reader drops loses only that in-memory deferral: after reopen the row stays
/// deleted, the other versions read back, and GC removes exactly the version's part blobs once
/// they are past grace.
#[tokio::test]
async fn pinned_noncurrent_version_deleted_before_crash_is_collected() {
    let d = tempfile::tempdir().unwrap();
    let (b, v1, m, v3, m_files) = {
        let s = open_with_grace(d.path());
        let b = s.create_bucket("a").await.unwrap();
        s.set_bucket_versioning(&b, true).await.unwrap();
        let v1 = put(&s, &b, "k", b"v1").await.version_id;
        let before = files_under(&bucket_dir(d.path(), &b));
        let m = multipart(&s, &b, "k", &[b"one".to_vec(), b"two".to_vec()])
            .await
            .version_id;
        let m_files: Vec<PathBuf> = files_under(&bucket_dir(d.path(), &b))
            .into_iter()
            .filter(|f| !before.contains(f))
            .collect();
        assert_eq!(m_files.len(), 2);
        let v3 = put(&s, &b, "k", b"v3").await.version_id;
        let sel = s.version_selector(Some(&m)).unwrap();
        let (_, reader) = s.get_object(&b, "k", &sel).await.unwrap();
        assert_eq!(
            s.delete_object(&b, "k", &sel).await.unwrap(),
            Deletion::VersionRemoved {
                version_id: m.clone(),
                found: true,
                was_marker: false
            }
        );
        assert!(m_files.iter().all(|f| f.exists()), "unlink not deferred");
        std::mem::forget(reader);
        (b, v1, m, v3, m_files)
    };
    let s = open_with_grace(d.path());
    let sel = s.version_selector(Some(&m)).unwrap();
    assert!(matches!(
        s.head_object(&b, "k", &sel).await,
        Err(StoreError::NoSuchVersion)
    ));
    assert_eq!(read_version(&s, &b, "k", &v1).await, b"v1");
    assert_eq!(read_version(&s, &b, "k", &v3).await, b"v3");
    assert_eq!(read_all(&s, &b, "k").await, b"v3");
    assert_eq!(s.version_invariant_violations().await.unwrap(), 0);
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 4);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    age_all(&bucket_dir(d.path(), &b), 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 2);
    assert!(m_files.iter().all(|f| !f.exists()));
    assert_eq!(files_under(&bucket_dir(d.path(), &b)).len(), 2);
    assert_eq!(read_version(&s, &b, "k", &v1).await, b"v1");
    assert_eq!(read_version(&s, &b, "k", &v3).await, b"v3");
    assert_eq!(s.version_invariant_violations().await.unwrap(), 0);
}
