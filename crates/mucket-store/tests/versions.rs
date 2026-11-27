use std::fs;
use std::path::{Path, PathBuf};

use futures_util::TryStreamExt as _;
use mucket_store::{
    Bucket, Deletion, ListQuery, ObjectMeta, ObjectVersion, Store, StoreError, StoreOptions,
    VersionSelector, Versioning, WriteCondition,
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
}

async fn put(s: &Store, b: &Bucket, key: &str, bytes: &[u8]) -> ObjectVersion {
    put_if(s, b, key, bytes, WriteCondition::Always)
        .await
        .unwrap()
}

async fn get_bytes(s: &Store, b: &Bucket, key: &str) -> Vec<u8> {
    let (_, reader) = s.get_object(b, key).await.unwrap();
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

fn by_id(id: &str) -> VersionSelector {
    VersionSelector::parse(Some(id)).unwrap()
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
    assert_eq!(s.head_object(&b, "k").await.unwrap().etag, c.etag);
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
    assert_eq!(get_bytes(&s, &b, "k").await, b"n2");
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
        s.head_object(&b, "k").await,
        Err(StoreError::NoSuchKey)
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
        delete(&s, &b, "k", &by_id(&m)).await,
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
        delete(&s, &b, "k", &by_id(&v2.version_id)).await,
        Deletion::VersionRemoved {
            version_id: v2.version_id.clone(),
            found: true,
            was_marker: false
        }
    );
    assert_eq!(rows(d.path(), "k"), [(v1.version_id.clone(), true, false)]);
    assert_eq!(blob_files(d.path(), &b), 1);
    delete(&s, &b, "k", &by_id(&v1.version_id)).await;
    assert!(rows(d.path(), "k").is_empty());
    assert_eq!(blob_files(d.path(), &b), 0);
    assert_eq!(
        delete(&s, &b, "k", &by_id(&v1.version_id)).await,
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
    delete(&s, &b, "k", &by_id(&v2.version_id)).await;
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
        delete(&s, &b, "k", &by_id(&other.version_id)).await,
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
        ("b".to_owned(), by_id(&b1.version_id)),
        ("b".to_owned(), by_id(&b1.version_id)),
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
