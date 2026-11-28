use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::TryStreamExt as _;
use mucket_store::{
    Bucket, Completion, Deletion, ListQuery, NewPart, ObjectMeta, ObjectVersion, Store, StoreError,
    StoreOptions, VersionListQuery, VersionSelector, Versioning, WriteCondition,
};

fn initiator() -> String {
    "i".to_owned()
}

const GRACE: Duration = Duration::from_secs(3600);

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

fn open_with_grace(dir: &Path) -> Store {
    Store::open(
        dir,
        StoreOptions {
            fsync: false,
            gc_grace: GRACE,
        },
    )
    .unwrap()
}

fn age(path: &Path, by: Duration) {
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(SystemTime::now() - by)
        .unwrap();
}

fn age_all(dir: &Path, by: Duration) {
    for f in files_under(dir) {
        age(&f, by);
    }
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

fn blob_files(root: &Path, b: &Bucket) -> usize {
    files_under(&bucket_dir(root, b)).len()
}

fn rows(root: &Path, key: &str) -> Vec<(String, bool, bool)> {
    let conn = rusqlite::Connection::open(root.join("meta.sqlite")).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT version_id, is_latest, is_delete_marker FROM versions WHERE key = ?1 \
             ORDER BY seq DESC",
        )
        .unwrap();
    stmt.query_map([key.as_bytes()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

async fn put_if(
    s: &Store,
    b: &Bucket,
    key: &str,
    bytes: &[u8],
    cond: WriteCondition,
) -> Result<ObjectVersion, StoreError> {
    let mut w = s.begin_blob().await.unwrap();
    w.write(bytes).await.unwrap();
    let blob = w.finish().await.unwrap();
    s.put_object_if(b, key, blob, ObjectMeta::default(), cond)
        .await
        .map(|written| written.version)
}

async fn put(s: &Store, b: &Bucket, key: &str, bytes: &[u8]) -> ObjectVersion {
    put_if(s, b, key, bytes, WriteCondition::Always)
        .await
        .unwrap()
}

async fn get_bytes(s: &Store, b: &Bucket, key: &str, sel: &VersionSelector) -> Vec<u8> {
    let (_, reader) = s.get_object(b, key, sel).await.unwrap();
    let chunks: Vec<_> = reader
        .into_stream(0..u64::MAX, 64 << 10)
        .try_collect()
        .await
        .unwrap();
    chunks.concat()
}

async fn bucket(s: &Store, state: Versioning) -> Bucket {
    let b = s.create_bucket("b").await.unwrap();
    match state {
        Versioning::Unversioned => {}
        Versioning::Enabled => s.set_bucket_versioning(&b, true).await.unwrap(),
        Versioning::Suspended => s.set_bucket_versioning(&b, false).await.unwrap(),
    }
    b
}

fn by_id(s: &Store, id: &str) -> VersionSelector {
    s.version_selector(Some(id)).unwrap()
}

async fn delete(s: &Store, b: &Bucket, key: &str, sel: &VersionSelector) -> Deletion {
    s.delete_object(b, key, sel).await.unwrap()
}

fn marker_id(d: Deletion) -> String {
    match d {
        Deletion::MarkerCreated { version_id } => version_id,
        other => panic!("expected a marker, got {other:?}"),
    }
}

async fn assert_invariant(s: &Store) {
    assert_eq!(s.version_invariant_violations().await.unwrap(), 0);
}

#[tokio::test]
async fn versioning_state_machine() {
    let d = tempfile::tempdir().unwrap();
    {
        let s = open(d.path());
        let b = s.create_bucket("b").await.unwrap();
        assert_eq!(b.versioning, Versioning::Unversioned);
        s.set_bucket_versioning(&b, true).await.unwrap();
        assert_eq!(
            s.get_bucket("b").await.unwrap().versioning,
            Versioning::Enabled
        );
        s.set_bucket_versioning(&b, false).await.unwrap();
        assert_eq!(
            s.get_bucket("b").await.unwrap().versioning,
            Versioning::Suspended
        );
        s.set_bucket_versioning(&b, true).await.unwrap();
        assert_eq!(
            s.get_bucket("b").await.unwrap().versioning,
            Versioning::Enabled
        );
    }
    let s = open(d.path());
    let b = s.get_bucket("b").await.unwrap();
    assert_eq!(b.versioning, Versioning::Enabled);
    s.delete_bucket("b").await.unwrap();
    assert!(matches!(
        s.set_bucket_versioning(&b, false).await,
        Err(StoreError::NoSuchBucket)
    ));
    assert_invariant(&s).await;
}

#[tokio::test]
async fn enabled_put_keeps_old_versions() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let a = put(&s, &b, "k", b"a").await;
    let bv = put(&s, &b, "k", b"b").await;
    let c = put(&s, &b, "k", b"c").await;
    let ids = [&c.version_id, &bv.version_id, &a.version_id];
    assert_ne!(ids[0], ids[1]);
    assert_ne!(ids[1], ids[2]);
    assert_ne!(ids[0], ids[2]);
    assert!(ids.iter().all(|id| *id != "null"));
    let got = rows(d.path(), "k");
    assert_eq!(
        got,
        [
            (c.version_id.clone(), true, false),
            (bv.version_id.clone(), false, false),
            (a.version_id.clone(), false, false),
        ]
    );
    assert_eq!(blob_files(d.path(), &b), 3);
    assert_eq!(
        s.head_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap()
            .etag,
        c.etag
    );
    assert_invariant(&s).await;
}

#[tokio::test]
async fn suspended_put_replaces_noncurrent_null_version() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Unversioned).await;
    let n0 = put(&s, &b, "k", b"n0").await;
    assert_eq!(n0.version_id, "null");
    s.set_bucket_versioning(&b, true).await.unwrap();
    let v1 = put(&s, &b, "k", b"v1").await;
    s.set_bucket_versioning(&b, false).await.unwrap();
    let n1 = put(&s, &b, "k", b"n1").await;
    assert_eq!(n1.version_id, "null");
    assert_eq!(
        rows(d.path(), "k"),
        [
            ("null".to_owned(), true, false),
            (v1.version_id.clone(), false, false)
        ]
    );
    assert_eq!(blob_files(d.path(), &b), 2);
    put(&s, &b, "k", b"n2").await;
    assert_eq!(rows(d.path(), "k").len(), 2);
    assert_eq!(blob_files(d.path(), &b), 2);
    assert_eq!(
        get_bytes(&s, &b, "k", &VersionSelector::Latest).await,
        b"n2"
    );
    assert_invariant(&s).await;
}

#[tokio::test]
async fn enabled_delete_inserts_marker() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await;
    let m1 = marker_id(delete(&s, &b, "k", &VersionSelector::Latest).await);
    assert_ne!(m1, "null");
    assert_eq!(
        rows(d.path(), "k"),
        [(m1, true, true), (v1.version_id.clone(), false, false)]
    );
    assert_eq!(blob_files(d.path(), &b), 1);
    assert!(matches!(
        s.head_object(&b, "k", &VersionSelector::Latest).await,
        Err(StoreError::DeleteMarker { .. })
    ));
    marker_id(delete(&s, &b, "k", &VersionSelector::Latest).await);
    assert_eq!(rows(d.path(), "k").len(), 3);
    marker_id(delete(&s, &b, "never", &VersionSelector::Latest).await);
    assert_eq!(rows(d.path(), "never").len(), 1);
    assert_invariant(&s).await;
}

#[tokio::test]
async fn suspended_delete_replaces_null_with_null_marker() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await;
    s.set_bucket_versioning(&b, false).await.unwrap();
    put(&s, &b, "k", b"n").await;
    assert_eq!(
        delete(&s, &b, "k", &VersionSelector::Latest).await,
        Deletion::MarkerCreated {
            version_id: "null".to_owned()
        }
    );
    let expected = [
        ("null".to_owned(), true, true),
        (v1.version_id.clone(), false, false),
    ];
    assert_eq!(rows(d.path(), "k"), expected);
    assert_eq!(blob_files(d.path(), &b), 1);
    delete(&s, &b, "k", &VersionSelector::Latest).await;
    assert_eq!(rows(d.path(), "k"), expected);
    assert_invariant(&s).await;
}

#[tokio::test]
async fn unversioned_delete_is_plain() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Unversioned).await;
    put(&s, &b, "k", b"x").await;
    assert_eq!(
        delete(&s, &b, "k", &VersionSelector::Latest).await,
        Deletion::Plain { existed: true }
    );
    assert_eq!(
        delete(&s, &b, "k", &VersionSelector::Latest).await,
        Deletion::Plain { existed: false }
    );
    assert!(rows(d.path(), "k").is_empty());
    assert_eq!(blob_files(d.path(), &b), 0);
    assert_invariant(&s).await;
}

#[tokio::test]
async fn removing_latest_promotes_previous() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await;
    let v2 = put(&s, &b, "k", b"v2").await;
    let m = marker_id(delete(&s, &b, "k", &VersionSelector::Latest).await);
    assert_eq!(
        delete(&s, &b, "k", &by_id(&s, &m)).await,
        Deletion::VersionRemoved {
            version_id: m.clone(),
            found: true,
            was_marker: true
        }
    );
    assert_eq!(
        rows(d.path(), "k"),
        [
            (v2.version_id.clone(), true, false),
            (v1.version_id.clone(), false, false)
        ]
    );
    assert_eq!(
        delete(&s, &b, "k", &by_id(&s, &v2.version_id)).await,
        Deletion::VersionRemoved {
            version_id: v2.version_id.clone(),
            found: true,
            was_marker: false
        }
    );
    assert_eq!(rows(d.path(), "k"), [(v1.version_id.clone(), true, false)]);
    assert_eq!(blob_files(d.path(), &b), 1);
    delete(&s, &b, "k", &by_id(&s, &v1.version_id)).await;
    assert!(rows(d.path(), "k").is_empty());
    assert_eq!(blob_files(d.path(), &b), 0);
    assert_eq!(
        delete(&s, &b, "k", &by_id(&s, &v1.version_id)).await,
        Deletion::VersionRemoved {
            version_id: v1.version_id.clone(),
            found: false,
            was_marker: false
        }
    );
    assert_invariant(&s).await;
}

#[tokio::test]
async fn removing_noncurrent_version_keeps_latest() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await;
    let v2 = put(&s, &b, "k", b"v2").await;
    let v3 = put(&s, &b, "k", b"v3").await;
    delete(&s, &b, "k", &by_id(&s, &v2.version_id)).await;
    assert_eq!(
        rows(d.path(), "k"),
        [
            (v3.version_id.clone(), true, false),
            (v1.version_id.clone(), false, false)
        ]
    );
    assert_eq!(blob_files(d.path(), &b), 2);
    assert_invariant(&s).await;
}

#[tokio::test]
async fn removing_latest_promotes_delete_marker() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await;
    let m = marker_id(delete(&s, &b, "k", &VersionSelector::Latest).await);
    let v2 = put(&s, &b, "k", b"v2").await;
    delete(&s, &b, "k", &by_id(&s, &v2.version_id)).await;
    assert_eq!(
        rows(d.path(), "k"),
        [
            (m.clone(), true, true),
            (v1.version_id.clone(), false, false)
        ]
    );
    let latest = VersionSelector::Latest;
    assert_marker(s.head_object(&b, "k", &latest).await.map(drop), &m, false);
    assert_marker(s.get_object(&b, "k", &latest).await.map(drop), &m, false);
    assert_invariant(&s).await;
}

#[tokio::test]
async fn delete_null_version_by_selector() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Unversioned).await;
    put(&s, &b, "k", b"x").await;
    assert_eq!(
        delete(&s, &b, "k", &VersionSelector::Null).await,
        Deletion::VersionRemoved {
            version_id: "null".to_owned(),
            found: true,
            was_marker: false
        }
    );
    assert!(rows(d.path(), "k").is_empty());
    s.set_bucket_versioning(&b, true).await.unwrap();
    let other = put(&s, &b, "other", b"o").await;
    assert_eq!(
        delete(&s, &b, "k", &by_id(&s, &other.version_id)).await,
        Deletion::VersionRemoved {
            version_id: other.version_id.clone(),
            found: false,
            was_marker: false
        }
    );
    assert_eq!(rows(d.path(), "other").len(), 1);
    assert_invariant(&s).await;
}

#[tokio::test]
async fn delete_objects_mixed_targets_one_transaction() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    put(&s, &b, "a", b"a1").await;
    let b1 = put(&s, &b, "b", b"b1").await;
    let b2 = put(&s, &b, "b", b"b2").await;
    let targets = vec![
        ("a".to_owned(), VersionSelector::Latest),
        ("b".to_owned(), by_id(&s, &b1.version_id)),
        ("b".to_owned(), by_id(&s, &b1.version_id)),
        ("c".to_owned(), VersionSelector::Latest),
    ];
    let got = s.delete_objects(&b, targets).await.unwrap();
    assert_eq!(got.len(), 4);
    assert!(matches!(got[0], Deletion::MarkerCreated { .. }), "{got:?}");
    assert_eq!(
        got[1],
        Deletion::VersionRemoved {
            version_id: b1.version_id.clone(),
            found: true,
            was_marker: false
        }
    );
    assert_eq!(
        got[2],
        Deletion::VersionRemoved {
            version_id: b1.version_id.clone(),
            found: false,
            was_marker: false
        }
    );
    assert!(matches!(got[3], Deletion::MarkerCreated { .. }), "{got:?}");
    assert_eq!(rows(d.path(), "b"), [(b2.version_id.clone(), true, false)]);
    assert_invariant(&s).await;
}

#[tokio::test]
async fn conditions_treat_latest_marker_as_absent() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await;
    delete(&s, &b, "k", &VersionSelector::Latest).await;
    let v2 = put_if(&s, &b, "k", b"v2", WriteCondition::IfAbsent)
        .await
        .unwrap();
    assert_eq!(rows(d.path(), "k")[0], (v2.version_id.clone(), true, false));

    delete(&s, &b, "k", &VersionSelector::Latest).await;
    let files = blob_files(d.path(), &b);
    let err = put_if(&s, &b, "k", b"v3", WriteCondition::IfMatch(v1.etag.clone()))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::NoSuchKey), "{err:?}");
    assert_eq!(blob_files(d.path(), &b), files);

    let v4 = put(&s, &b, "k", b"v4").await;
    let err = put_if(&s, &b, "k", b"v5", WriteCondition::IfAbsent)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::PreconditionFailed), "{err:?}");
    let v6 = put_if(&s, &b, "k", b"v6", WriteCondition::IfMatch(v4.etag.clone()))
        .await
        .unwrap();
    let got = rows(d.path(), "k");
    assert_eq!(got[0], (v6.version_id.clone(), true, false));
    assert_eq!(got[1], (v4.version_id.clone(), false, false));
    assert_invariant(&s).await;
}

#[tokio::test]
async fn list_objects_cost_ignores_noncurrent_versions_and_markers() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    for i in 0..200 {
        let key = format!("k{i:03}");
        for v in 0..5 {
            put(&s, &b, &key, format!("{v}").as_bytes()).await;
        }
        let key = format!("d{i:03}");
        put(&s, &b, &key, b"x").await;
        delete(&s, &b, &key, &VersionSelector::Latest).await;
    }
    let page = s
        .list_objects(
            &b,
            ListQuery {
                max_keys: 10,
                ..ListQuery::default()
            },
        )
        .await
        .unwrap();
    let keys: Vec<&str> = page.objects.iter().map(|o| o.key.as_str()).collect();
    let expected: Vec<String> = (0..10).map(|i| format!("k{i:03}")).collect();
    assert_eq!(keys, expected);
    assert!(page.is_truncated);
    let fetched = s.last_list_rows_fetched();
    assert!(fetched <= 14, "fetched {fetched} rows");

    let page = s
        .list_objects(
            &b,
            ListQuery {
                prefix: "d".to_owned(),
                max_keys: 10,
                ..ListQuery::default()
            },
        )
        .await
        .unwrap();
    assert!(page.objects.is_empty());
    assert!(!page.is_truncated);
    assert_eq!(s.last_list_rows_fetched(), 0);
    assert_invariant(&s).await;
}

fn assert_marker(r: Result<(), StoreError>, id: &str, want_explicit: bool) {
    match r {
        Err(StoreError::DeleteMarker {
            version_id,
            last_modified,
            explicit,
        }) => {
            assert_eq!(version_id, id);
            assert_eq!(explicit, want_explicit);
            let age = SystemTime::now()
                .duration_since(last_modified)
                .unwrap_or_default();
            assert!(age < Duration::from_secs(5), "{age:?}");
        }
        other => panic!("expected a delete marker, got {other:?}"),
    }
}

#[tokio::test]
async fn reads_address_versions() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"one").await;
    let v2 = put(&s, &b, "k", b"second").await;
    let latest = s
        .head_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert_eq!(latest.version_id, v2.version_id);
    assert!(latest.is_latest);
    let old = s
        .head_object(&b, "k", &by_id(&s, &v1.version_id))
        .await
        .unwrap();
    assert_eq!(old.size, 3);
    assert_eq!(old.etag, v1.etag);
    assert!(!old.is_latest);
    assert_eq!(
        get_bytes(&s, &b, "k", &by_id(&s, &v1.version_id)).await,
        b"one"
    );
    assert!(matches!(
        s.head_object(&b, "k", &VersionSelector::Null).await,
        Err(StoreError::NoSuchVersion)
    ));
    let other = put(&s, &b, "other", b"o").await;
    assert!(matches!(
        s.head_object(&b, "k", &by_id(&s, &other.version_id)).await,
        Err(StoreError::NoSuchVersion)
    ));
    assert!(matches!(
        s.head_object(&b, "missing", &VersionSelector::Latest).await,
        Err(StoreError::NoSuchKey)
    ));
    assert!(matches!(
        s.head_object(&b, "missing", &VersionSelector::Null).await,
        Err(StoreError::NoSuchVersion)
    ));
    assert_invariant(&s).await;
}

#[tokio::test]
async fn null_version_addressable_in_every_state() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Unversioned).await;
    put(&s, &b, "k", b"first").await;
    assert_eq!(
        get_bytes(&s, &b, "k", &VersionSelector::Null).await,
        b"first"
    );
    s.set_bucket_versioning(&b, true).await.unwrap();
    put(&s, &b, "k", b"v1").await;
    assert_eq!(
        get_bytes(&s, &b, "k", &VersionSelector::Null).await,
        b"first"
    );
    assert_eq!(
        get_bytes(&s, &b, "k", &VersionSelector::Latest).await,
        b"v1"
    );
    s.set_bucket_versioning(&b, false).await.unwrap();
    assert_eq!(
        get_bytes(&s, &b, "k", &VersionSelector::Null).await,
        b"first"
    );
    assert_eq!(
        get_bytes(&s, &b, "k", &VersionSelector::Latest).await,
        b"v1"
    );
    assert_invariant(&s).await;
}

#[tokio::test]
async fn delete_marker_reads() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await;
    let m = marker_id(delete(&s, &b, "k", &VersionSelector::Latest).await);
    for (sel, explicit) in [(VersionSelector::Latest, false), (by_id(&s, &m), true)] {
        assert_marker(s.head_object(&b, "k", &sel).await.map(drop), &m, explicit);
        assert_marker(s.get_object(&b, "k", &sel).await.map(drop), &m, explicit);
        assert_marker(
            s.set_object_tags(&b, "k", &sel, BTreeMap::new())
                .await
                .map(drop),
            &m,
            explicit,
        );
        assert_marker(s.head_part(&b, "k", &sel, 1).await.map(drop), &m, explicit);
        assert_marker(
            s.object_parts(&b, "k", &sel, 0, 1000).await.map(drop),
            &m,
            explicit,
        );
    }
    s.head_object(&b, "k", &by_id(&s, &v1.version_id))
        .await
        .unwrap();
    assert_invariant(&s).await;
}

#[tokio::test]
async fn tags_are_per_version() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await;
    put(&s, &b, "k", b"v2").await;
    let tags = BTreeMap::from([("a".to_owned(), "1".to_owned())]);
    let tagged = s
        .set_object_tags(&b, "k", &by_id(&s, &v1.version_id), tags.clone())
        .await
        .unwrap();
    assert_eq!(tagged.version_id, v1.version_id);
    assert_eq!(tagged.meta.tags, tags);
    let latest = s
        .head_object(&b, "k", &VersionSelector::Latest)
        .await
        .unwrap();
    assert!(latest.meta.tags.is_empty());
    let old = s
        .head_object(&b, "k", &by_id(&s, &v1.version_id))
        .await
        .unwrap();
    assert_eq!(old.meta.tags, tags);
    assert_eq!(old.etag, v1.etag);
    assert_eq!(old.last_modified, v1.last_modified);
    assert_eq!(rows(d.path(), "k").len(), 2);
    assert_invariant(&s).await;
}

#[tokio::test]
async fn gc_keeps_aged_noncurrent_versions() {
    let d = tempfile::tempdir().unwrap();
    let bodies: [&[u8]; 3] = [b"one", b"two", b"three"];
    let (b, ids) = {
        let s = open_with_grace(d.path());
        let b = bucket(&s, Versioning::Enabled).await;
        let mut ids = Vec::new();
        for body in bodies {
            ids.push(put(&s, &b, "k", body).await.version_id);
        }
        delete(&s, &b, "k", &VersionSelector::Latest).await;
        age_all(&bucket_dir(d.path(), &b), 2 * GRACE);
        assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
        (b, ids)
    };
    let s = open_with_grace(d.path());
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    for (id, body) in ids.iter().zip(bodies) {
        assert_eq!(get_bytes(&s, &b, "k", &by_id(&s, id)).await, body);
    }
    assert_invariant(&s).await;
}

#[tokio::test]
async fn crash_between_delete_commit_and_unlink_leaves_orphan_only() {
    let d = tempfile::tempdir().unwrap();
    let (b, v1, v2, path) = {
        let s = open_with_grace(d.path());
        let b = bucket(&s, Versioning::Enabled).await;
        let v1 = put(&s, &b, "k", b"one").await;
        let files = files_under(&bucket_dir(d.path(), &b));
        assert_eq!(files.len(), 1);
        let path = files[0].clone();
        let v2 = put(&s, &b, "k", b"two").await;
        let bytes = fs::read(&path).unwrap();
        delete(&s, &b, "k", &by_id(&s, &v1.version_id)).await;
        assert!(!path.exists());
        fs::write(&path, bytes).unwrap();
        (b, v1, v2, path)
    };
    let s = open_with_grace(d.path());
    assert!(matches!(
        s.head_object(&b, "k", &by_id(&s, &v1.version_id)).await,
        Err(StoreError::NoSuchVersion)
    ));
    assert_invariant(&s).await;
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    age(&path, 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 1);
    assert!(!path.exists());
    assert_eq!(
        get_bytes(&s, &b, "k", &by_id(&s, &v2.version_id)).await,
        b"two"
    );
}

#[tokio::test]
async fn crash_between_install_and_commit_adds_no_version() {
    let d = tempfile::tempdir().unwrap();
    let (b, v1) = {
        let s = open_with_grace(d.path());
        let b = bucket(&s, Versioning::Enabled).await;
        let v1 = put(&s, &b, "k", b"v1").await;
        let mut w = s.begin_blob().await.unwrap();
        w.write(b"uncommitted").await.unwrap();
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
        fs::rename(pending.tmp_path(), prefix.join(&id)).unwrap();
        drop(pending);
        (b, v1)
    };
    let s = open_with_grace(d.path());
    assert_eq!(rows(d.path(), "k"), [(v1.version_id.clone(), true, false)]);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    age_all(&bucket_dir(d.path(), &b), 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 1);
    assert_eq!(
        get_bytes(&s, &b, "k", &VersionSelector::Latest).await,
        b"v1"
    );
    assert_invariant(&s).await;
}

/// Drops `s`, reopens the data dir with fsync on, and checks the version invariant.
async fn reopen(s: Store, dir: &Path) -> (Store, Bucket) {
    drop(s);
    let s = Store::open(dir, StoreOptions::default()).unwrap();
    assert_invariant(&s).await;
    let b = s.get_bucket("b").await.unwrap();
    (s, b)
}

#[tokio::test]
async fn reopen_between_every_versioned_step_preserves_state() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let s = Store::open(dir, StoreOptions::default()).unwrap();
    let b = s.create_bucket("b").await.unwrap();

    put(&s, &b, "k", b"n0").await;
    let n0_blob = files_under(&bucket_dir(dir, &b));
    assert_eq!(n0_blob.len(), 1);
    let (s, b) = reopen(s, dir).await;
    assert_eq!(rows(dir, "k"), [("null".to_owned(), true, false)]);

    s.set_bucket_versioning(&b, true).await.unwrap();
    let (s, b) = reopen(s, dir).await;
    assert_eq!(b.versioning, Versioning::Enabled);
    assert_eq!(rows(dir, "k"), [("null".to_owned(), true, false)]);

    let v1 = put(&s, &b, "k", b"v1").await.version_id;
    let (s, b) = reopen(s, dir).await;
    assert_eq!(
        rows(dir, "k"),
        [(v1.clone(), true, false), ("null".to_owned(), false, false)]
    );

    let m = marker_id(delete(&s, &b, "k", &VersionSelector::Latest).await);
    let (s, b) = reopen(s, dir).await;
    assert_eq!(
        rows(dir, "k"),
        [
            (m.clone(), true, true),
            (v1.clone(), false, false),
            ("null".to_owned(), false, false)
        ]
    );

    delete(&s, &b, "k", &by_id(&s, &m)).await;
    let (s, b) = reopen(s, dir).await;
    assert_eq!(
        rows(dir, "k"),
        [(v1.clone(), true, false), ("null".to_owned(), false, false)]
    );

    s.set_bucket_versioning(&b, false).await.unwrap();
    let (s, b) = reopen(s, dir).await;
    assert_eq!(b.versioning, Versioning::Suspended);

    put(&s, &b, "k", b"n1").await;
    let (s, b) = reopen(s, dir).await;
    assert_eq!(
        rows(dir, "k"),
        [("null".to_owned(), true, false), (v1.clone(), false, false)]
    );
    assert!(!n0_blob[0].exists(), "replaced null version's blob kept");
    assert_eq!(blob_files(dir, &b), 2);
    assert_eq!(get_bytes(&s, &b, "k", &VersionSelector::Null).await, b"n1");
    assert_eq!(get_bytes(&s, &b, "k", &by_id(&s, &v1)).await, b"v1");
    age_all(&bucket_dir(dir, &b), 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert_eq!(blob_files(dir, &b), 2);
    assert_eq!(get_bytes(&s, &b, "k", &VersionSelector::Null).await, b"n1");
    assert_eq!(get_bytes(&s, &b, "k", &by_id(&s, &v1)).await, b"v1");

    delete(&s, &b, "k", &VersionSelector::Latest).await;
    let (s, b) = reopen(s, dir).await;
    assert_eq!(
        rows(dir, "k"),
        [("null".to_owned(), true, true), (v1.clone(), false, false)]
    );
    assert_eq!(blob_files(dir, &b), 1);

    delete(&s, &b, "k", &by_id(&s, &v1)).await;
    let (s, b) = reopen(s, dir).await;
    assert_eq!(rows(dir, "k"), [("null".to_owned(), true, true)]);
    assert_eq!(blob_files(dir, &b), 0);

    delete(&s, &b, "k", &VersionSelector::Null).await;
    let (_s, b) = reopen(s, dir).await;
    assert!(rows(dir, "k").is_empty());
    assert_eq!(blob_files(dir, &b), 0);
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    /// The blob cannot be installed: its bucket directory is gone during the call.
    Install,
    /// The write transaction aborts at its `versions` insert, after any `null` row was removed.
    Transaction,
    /// The upload-part transaction aborts at its `parts` insert.
    PartTransaction,
    /// Every statement succeeds and `COMMIT` fails: the insert leaves a deferred foreign key
    /// violation that SQLite checks only at commit.
    Commit,
}

async fn with_fault<T>(dir: &Path, b: &Bucket, fault: Fault, call: impl Future<Output = T>) -> T {
    let conn = rusqlite::Connection::open(dir.join("meta.sqlite")).unwrap();
    let aside = dir.join("bucket-aside");
    match fault {
        Fault::Install => fs::rename(bucket_dir(dir, b), &aside).unwrap(),
        Fault::Transaction => conn
            .execute_batch(
                "CREATE TRIGGER inject_fault BEFORE INSERT ON versions \
                 BEGIN SELECT RAISE(ABORT, 'injected fault'); END",
            )
            .unwrap(),
        Fault::PartTransaction => conn
            .execute_batch(
                "CREATE TRIGGER inject_fault BEFORE INSERT ON parts \
                 BEGIN SELECT RAISE(ABORT, 'injected fault'); END",
            )
            .unwrap(),
        Fault::Commit => conn
            .execute_batch(
                "CREATE TABLE fault_parent (id INTEGER PRIMARY KEY); \
                 CREATE TABLE fault_child (parent INTEGER \
                   REFERENCES fault_parent(id) DEFERRABLE INITIALLY DEFERRED); \
                 CREATE TRIGGER inject_fault_versions AFTER INSERT ON versions \
                 BEGIN INSERT INTO fault_child VALUES (1); END; \
                 CREATE TRIGGER inject_fault_parts AFTER INSERT ON parts \
                 BEGIN INSERT INTO fault_child VALUES (1); END;",
            )
            .unwrap(),
    }
    let out = call.await;
    match fault {
        Fault::Install => fs::rename(&aside, bucket_dir(dir, b)).unwrap(),
        Fault::Transaction | Fault::PartTransaction => {
            conn.execute_batch("DROP TRIGGER inject_fault").unwrap()
        }
        Fault::Commit => conn
            .execute_batch(
                "DROP TRIGGER inject_fault_versions; DROP TRIGGER inject_fault_parts; \
                 DROP TABLE fault_child; DROP TABLE fault_parent;",
            )
            .unwrap(),
    }
    out
}

fn assert_fault<T: std::fmt::Debug>(fault: Fault, got: Result<T, StoreError>) {
    match (fault, got) {
        (Fault::Install, Err(StoreError::NoSuchBucket)) => {}
        (Fault::Transaction | Fault::PartTransaction, Err(e))
            if e.to_string().contains("injected fault") => {}
        (Fault::Commit, Err(e)) if e.to_string().contains("FOREIGN KEY constraint failed") => {}
        (fault, other) => panic!("{fault:?}: {other:?}"),
    }
}

fn sorted_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = files_under(dir);
    files.sort();
    files
}

/// `k` is still `[null "n" latest, v1 "v1"]` with exactly `files` on disk and an empty tmp/.
async fn assert_unchanged(s: &Store, dir: &Path, b: &Bucket, v1: &str, files: &[PathBuf]) {
    assert_eq!(
        rows(dir, "k"),
        [
            ("null".to_owned(), true, false),
            (v1.to_owned(), false, false)
        ]
    );
    assert_eq!(get_bytes(s, b, "k", &VersionSelector::Latest).await, b"n");
    assert_eq!(get_bytes(s, b, "k", &VersionSelector::Null).await, b"n");
    assert_eq!(get_bytes(s, b, "k", &by_id(s, v1)).await, b"v1");
    assert_eq!(sorted_files(&bucket_dir(dir, b)), files);
    assert!(files_under(&dir.join("tmp")).is_empty());
    assert_invariant(s).await;
}

/// A PUT or simple DELETE that fails after its blob was written (install failure) or inside its
/// transaction (after the `null` row it replaces was deleted) returns an error and leaves no
/// trace: no row, no blob, the previous versions latest and byte-exact, in both versioning
/// states and after a reopen.
#[tokio::test]
async fn failed_write_leaves_previous_state() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let s = open_with_grace(dir);
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await.version_id;
    s.set_bucket_versioning(&b, false).await.unwrap();
    put(&s, &b, "k", b"n").await;
    let files = sorted_files(&bucket_dir(dir, &b));
    assert_eq!(files.len(), 2);
    assert_unchanged(&s, dir, &b, &v1, &files).await;

    for enabled in [false, true] {
        s.set_bucket_versioning(&b, enabled).await.unwrap();
        for fault in [Fault::Install, Fault::Transaction] {
            let put = with_fault(dir, &b, fault, async {
                put_if(&s, &b, "k", b"new", WriteCondition::Always).await
            })
            .await;
            assert_fault(fault, put);
            assert_unchanged(&s, dir, &b, &v1, &files).await;
        }
        let deleted = with_fault(dir, &b, Fault::Transaction, async {
            s.delete_object(&b, "k", &VersionSelector::Latest).await
        })
        .await;
        assert_fault(Fault::Transaction, deleted);
        assert_unchanged(&s, dir, &b, &v1, &files).await;
    }

    drop(s);
    let s = open_with_grace(dir);
    let b = s.get_bucket("b").await.unwrap();
    assert_unchanged(&s, dir, &b, &v1, &files).await;
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    age_all(&bucket_dir(dir, &b), 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    assert_unchanged(&s, dir, &b, &v1, &files).await;
}

fn seq_and_id(root: &Path, key: &str) -> Vec<(i64, String)> {
    let conn = rusqlite::Connection::open(root.join("meta.sqlite")).unwrap();
    let mut stmt = conn
        .prepare("SELECT seq, version_id FROM versions WHERE key = ?1 ORDER BY seq")
        .unwrap();
    stmt.query_map([key.as_bytes()], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// `seq` as the unkeyed scheme `bytes[16..24] XOR bytes[0..8]` would recover it from an id.
fn unkeyed_seq(id: &str) -> i64 {
    let raw = URL_SAFE_NO_PAD.decode(id.replace('.', "-")).unwrap();
    assert_eq!(raw.len(), 24, "{id}");
    let mut seq = [0u8; 8];
    for (i, b) in seq.iter_mut().enumerate() {
        *b = raw[16 + i] ^ raw[i];
    }
    i64::from_be_bytes(seq)
}

fn decoded(s: &Store, id: &str) -> Option<i64> {
    match s.version_selector(Some(id)) {
        Ok(VersionSelector::Id { seq, .. }) => Some(seq),
        _ => None,
    }
}

fn version_id_key(root: &Path) -> Vec<u8> {
    rusqlite::Connection::open(root.join("meta.sqlite"))
        .unwrap()
        .query_row(
            "SELECT value FROM secrets WHERE name = 'version_id_key'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[tokio::test]
async fn version_ids_do_not_reveal_the_write_counter() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    for i in 0..64u8 {
        put(&s, &b, "k", &[i]).await;
    }
    let issued = seq_and_id(d.path(), "k");
    assert_eq!(issued.len(), 64);
    let recovered: Vec<i64> = issued.iter().map(|(_, id)| unkeyed_seq(id)).collect();
    for ((seq, id), naive) in issued.iter().zip(&recovered) {
        assert_ne!(naive, seq, "{id} reveals its seq");
    }
    assert!(
        recovered.windows(2).all(|w| w[1].wrapping_sub(w[0]) != 1),
        "consecutive ids decode to consecutive values: {recovered:?}"
    );
}

#[tokio::test]
async fn version_ids_of_another_data_dir_do_not_resolve() {
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (sa, sb) = (open(da.path()), open(db.path()));
    let ba = bucket(&sa, Versioning::Enabled).await;
    let bb = bucket(&sb, Versioning::Enabled).await;
    for i in 0..32u8 {
        put(&sa, &ba, "k", &[i]).await;
        put(&sb, &bb, "k", &[i]).await;
    }
    let (a, b) = (seq_and_id(da.path(), "k"), seq_and_id(db.path(), "k"));
    assert_eq!(
        a.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        b.iter().map(|(seq, _)| *seq).collect::<Vec<_>>()
    );
    assert_ne!(version_id_key(da.path()), version_id_key(db.path()));
    for ((seq, id_a), (_, id_b)) in a.iter().zip(&b) {
        assert_eq!(decoded(&sa, id_a), Some(*seq), "{id_a}");
        assert_eq!(decoded(&sb, id_b), Some(*seq), "{id_b}");
        assert_ne!(decoded(&sb, id_a), Some(*seq), "{id_a}");
        assert_ne!(decoded(&sa, id_b), Some(*seq), "{id_b}");
    }
}

#[tokio::test]
async fn reopen_keeps_the_version_id_key() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let s = open(dir);
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await.version_id;
    let key = version_id_key(dir);
    assert_eq!(key.len(), 32);
    let (s, b) = reopen(s, dir).await;
    assert_eq!(get_bytes(&s, &b, "k", &by_id(&s, &v1)).await, b"v1");
    let (s, b) = reopen(s, dir).await;
    assert_eq!(version_id_key(dir), key);
    let v2 = put(&s, &b, "k", b"v2").await.version_id;
    assert_eq!(get_bytes(&s, &b, "k", &by_id(&s, &v1)).await, b"v1");
    assert_eq!(get_bytes(&s, &b, "k", &by_id(&s, &v2)).await, b"v2");
    let rows: i64 = rusqlite::Connection::open(dir.join("meta.sqlite"))
        .unwrap()
        .query_row("SELECT count(*) FROM secrets", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 1);
}

/// A write whose `COMMIT` fails may still be durable (WAL recovery can replay a commit frame
/// whose fsync failed), so its new blob stays on disk; unreferenced, GC removes it after grace.
#[tokio::test]
async fn put_failing_at_commit_keeps_new_blob_for_gc() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let s = open_with_grace(dir);
    let b = bucket(&s, Versioning::Enabled).await;
    let v1 = put(&s, &b, "k", b"v1").await.version_id;
    let before = sorted_files(&bucket_dir(dir, &b));
    let got = with_fault(dir, &b, Fault::Commit, async {
        put_if(&s, &b, "k", b"new", WriteCondition::Always).await
    })
    .await;
    assert_fault(Fault::Commit, got);
    assert_eq!(rows(dir, "k"), [(v1.clone(), true, false)]);
    let after = sorted_files(&bucket_dir(dir, &b));
    assert_eq!(after.len(), before.len() + 1, "{after:?}");
    let new: Vec<&PathBuf> = after.iter().filter(|f| !before.contains(f)).collect();
    assert_eq!(fs::read(new[0]).unwrap(), b"new");
    assert_invariant(&s).await;

    drop(s);
    let s = open_with_grace(dir);
    let b = s.get_bucket("b").await.unwrap();
    assert_eq!(s.gc().await.unwrap().blobs_removed, 0);
    age_all(&bucket_dir(dir, &b), 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 1);
    assert_eq!(sorted_files(&bucket_dir(dir, &b)), before);
    assert_eq!(get_bytes(&s, &b, "k", &by_id(&s, &v1)).await, b"v1");
}

/// UploadPart: a fault inside the transaction unlinks the new part blob at once; a failed
/// `COMMIT` keeps it for GC.
#[tokio::test]
async fn upload_part_unlinks_its_blob_only_before_commit() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let s = open_with_grace(dir);
    let b = bucket(&s, Versioning::Enabled).await;
    let up = s
        .create_upload(&b, "k", ObjectMeta::default(), None, initiator())
        .await
        .unwrap();
    let part = |bytes: &'static [u8]| {
        let s = s.clone();
        async move {
            let mut w = s.begin_blob().await.unwrap();
            w.write(bytes).await.unwrap();
            NewPart {
                blob: w.finish().await.unwrap(),
                checksum: None,
                crc64nvme: String::new(),
            }
        }
    };
    let p = part(b"aborted").await;
    let got = with_fault(dir, &b, Fault::PartTransaction, async {
        s.upload_part(&b, "k", &up.upload_id, 1, p).await
    })
    .await;
    assert_fault(Fault::PartTransaction, got);
    assert!(files_under(&bucket_dir(dir, &b)).is_empty());

    let p = part(b"commit-failed").await;
    let got = with_fault(dir, &b, Fault::Commit, async {
        s.upload_part(&b, "k", &up.upload_id, 1, p).await
    })
    .await;
    assert_fault(Fault::Commit, got);
    let kept = files_under(&bucket_dir(dir, &b));
    assert_eq!(kept.len(), 1);
    assert_eq!(fs::read(&kept[0]).unwrap(), b"commit-failed");
    assert!(
        s.list_parts(&b, "k", &up.upload_id, 0, 1000)
            .await
            .unwrap()
            .1
            .is_empty()
    );

    age_all(&bucket_dir(dir, &b), 2 * GRACE);
    assert_eq!(s.gc().await.unwrap().blobs_removed, 1);
    assert!(files_under(&bucket_dir(dir, &b)).is_empty());
}

/// PUT and Complete report the versioning state their own transaction read, not the state in
/// the caller's (possibly stale) bucket handle.
#[tokio::test]
async fn writes_report_the_versioning_state_of_their_transaction() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let stale = bucket(&s, Versioning::Unversioned).await;
    let written = {
        let mut w = s.begin_blob().await.unwrap();
        w.write(b"before").await.unwrap();
        let blob = w.finish().await.unwrap();
        s.put_object_if(
            &stale,
            "k",
            blob,
            ObjectMeta::default(),
            WriteCondition::Always,
        )
        .await
        .unwrap()
    };
    assert_eq!(written.versioning, Versioning::Unversioned);

    s.set_bucket_versioning(&stale, false).await.unwrap();
    assert_eq!(stale.versioning, Versioning::Unversioned);
    let mut w = s.begin_blob().await.unwrap();
    w.write(b"suspended").await.unwrap();
    let blob = w.finish().await.unwrap();
    let written = s
        .put_object_if(
            &stale,
            "k",
            blob,
            ObjectMeta::default(),
            WriteCondition::Always,
        )
        .await
        .unwrap();
    assert_eq!(written.versioning, Versioning::Suspended);
    assert_eq!(written.version.version_id, "null");

    let up = s
        .create_upload(&stale, "m", ObjectMeta::default(), None, initiator())
        .await
        .unwrap();
    let mut w = s.begin_blob().await.unwrap();
    w.write(b"part").await.unwrap();
    let part = NewPart {
        blob: w.finish().await.unwrap(),
        checksum: None,
        crc64nvme: String::new(),
    };
    let info = s
        .upload_part(&stale, "m", &up.upload_id, 1, part)
        .await
        .unwrap();
    s.set_bucket_versioning(&stale, true).await.unwrap();
    let completion = Completion {
        parts: vec![(1, info.etag)],
        etag: "e-1".to_owned(),
        checksum: None,
        cond: WriteCondition::Always,
        min_part_size: 0,
    };
    let written = s
        .complete_upload(&stale, "m", &up.upload_id, completion)
        .await
        .unwrap();
    assert_eq!(written.versioning, Versioning::Enabled);
    assert_ne!(written.version.version_id, "null");
}

/// `id` with `delta` XORed into its masked `seq` bytes: still well formed.
fn tampered(id: &str, delta: [u8; 8]) -> String {
    let mut raw = URL_SAFE_NO_PAD.decode(id.replace('.', "-")).unwrap();
    for (i, d) in delta.into_iter().enumerate() {
        raw[16 + i] ^= d;
    }
    URL_SAFE_NO_PAD.encode(raw).replace('-', ".")
}

#[tokio::test]
async fn out_of_range_version_ids_answer_like_unknown_ones() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let b = bucket(&s, Versioning::Enabled).await;
    put(&s, &b, "k", b"v1").await;
    let v2 = put(&s, &b, "k", b"v2").await.version_id;
    let issued = seq_and_id(d.path(), "k");
    let seq = issued.last().unwrap().0;
    let mut deltas: Vec<[u8; 8]> = (0..64).map(|bit| (1u64 << bit).to_be_bytes()).collect();
    deltas.push(seq.to_be_bytes());
    deltas.push((seq ^ -1).to_be_bytes());
    deltas.push((seq ^ i64::MIN).to_be_bytes());
    for delta in deltas {
        let id = tampered(&v2, delta);
        let sel = s
            .version_selector(Some(&id))
            .unwrap_or_else(|e| panic!("{id}: {e:?}"));
        assert!(
            matches!(
                s.head_object(&b, "k", &sel).await,
                Err(StoreError::NoSuchVersion)
            ),
            "{id}"
        );
        match s.delete_object(&b, "k", &sel).await.unwrap() {
            Deletion::VersionRemoved { found, .. } => assert!(!found, "{id}"),
            other => panic!("{id}: {other:?}"),
        }
        let listed = s
            .list_versions(
                &b,
                VersionListQuery {
                    key_marker: Some("k".to_owned()),
                    version_id_marker: Some(id.clone()),
                    max_keys: 1000,
                    ..VersionListQuery::default()
                },
            )
            .await;
        assert!(listed.is_ok(), "{id}: {listed:?}");
    }
    assert_eq!(seq_and_id(d.path(), "k"), issued);
}
