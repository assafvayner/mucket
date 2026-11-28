use std::fs;
use std::os::unix::fs::PermissionsExt;

use mucket_store::{FORMAT_VERSION, Store, StoreError, StoreOptions};

#[test]
fn open_creates_layout() {
    let d = tempfile::tempdir().unwrap();
    Store::open(d.path(), StoreOptions::default()).unwrap();
    for p in ["meta.sqlite", "blobs", "tmp", "LOCK"] {
        assert!(d.path().join(p).exists(), "{p}");
    }
}

#[test]
fn second_open_is_locked() {
    let d = tempfile::tempdir().unwrap();
    let _a = Store::open(d.path(), StoreOptions::default()).unwrap();
    assert!(matches!(
        Store::open(d.path(), StoreOptions::default()),
        Err(StoreError::Locked)
    ));
}

#[test]
fn reopen_after_drop_succeeds() {
    let d = tempfile::tempdir().unwrap();
    let a = Store::open(d.path(), StoreOptions::default()).unwrap();
    drop(a);
    Store::open(d.path(), StoreOptions::default()).unwrap();
}

#[test]
fn newer_format_is_refused_and_untouched() {
    let d = tempfile::tempdir().unwrap();
    drop(Store::open(d.path(), StoreOptions::default()).unwrap());
    let db = d.path().join("meta.sqlite");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.pragma_update(None, "user_version", 99).unwrap();
    }
    let before = fs::read(&db).unwrap();
    let res = Store::open(d.path(), StoreOptions::default());
    assert!(matches!(
        res,
        Err(StoreError::UnknownFormat {
            found: 99,
            supported: FORMAT_VERSION
        })
    ));
    assert_eq!(FORMAT_VERSION, 1);
    assert_eq!(fs::read(&db).unwrap(), before);
}

#[test]
fn fresh_store_records_schema_id() {
    let d = tempfile::tempdir().unwrap();
    drop(Store::open(d.path(), StoreOptions::default()).unwrap());
    let id: i32 = rusqlite::Connection::open(d.path().join("meta.sqlite"))
        .unwrap()
        .query_row("PRAGMA application_id", [], |r| r.get(0))
        .unwrap();
    assert_ne!(id, 0);
    Store::open(d.path(), StoreOptions::default()).unwrap();
}

#[test]
fn stale_schema_is_refused_and_untouched() {
    let d = tempfile::tempdir().unwrap();
    drop(Store::open(d.path(), StoreOptions::default()).unwrap());
    let db = d.path().join("meta.sqlite");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.pragma_update(None, "application_id", 0).unwrap();
    }
    let before = fs::read(&db).unwrap();
    let res = Store::open(d.path(), StoreOptions::default());
    let message = res.err().expect("stale schema refused").to_string();
    assert!(
        message.contains(&d.path().display().to_string())
            && message.contains("different (older or newer) pre-release build"),
        "{message}"
    );
    assert_eq!(fs::read(&db).unwrap(), before);
}

#[test]
fn read_only_dir_reports_not_writable() {
    let d = tempfile::tempdir().unwrap();
    fs::set_permissions(d.path(), fs::Permissions::from_mode(0o555)).unwrap();
    if fs::File::create(d.path().join("probe")).is_ok() {
        fs::set_permissions(d.path(), fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping: running as root");
        return;
    }
    let res = Store::open(d.path(), StoreOptions::default());
    fs::set_permissions(d.path(), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(res, Err(StoreError::NotWritable(..))));
}

#[test]
fn tmp_is_emptied_on_open() {
    let d = tempfile::tempdir().unwrap();
    drop(Store::open(d.path(), StoreOptions::default()).unwrap());
    let leftover = d.path().join("tmp/leftover");
    fs::write(&leftover, b"x").unwrap();
    Store::open(d.path(), StoreOptions::default()).unwrap();
    assert!(!leftover.exists());
}

#[tokio::test]
async fn checkpoint_empties_the_wal() {
    let d = tempfile::tempdir().unwrap();
    let store = Store::open(d.path(), StoreOptions::default()).unwrap();
    store.create_bucket("photos").await.unwrap();
    let wal = d.path().join("meta.sqlite-wal");
    assert!(fs::metadata(&wal).unwrap().len() > 0);

    store.checkpoint().await.unwrap();

    assert_eq!(fs::metadata(&wal).map_or(0, |m| m.len()), 0);
    store.get_bucket("photos").await.unwrap();
}

#[test]
fn blob_reference_lookups_use_an_index() {
    let d = tempfile::tempdir().unwrap();
    drop(Store::open(d.path(), StoreOptions::default()).unwrap());
    let conn = rusqlite::Connection::open(d.path().join("meta.sqlite")).unwrap();
    let mut stmt = conn
        .prepare("EXPLAIN QUERY PLAN SELECT blob_id FROM versions WHERE blob_id IN ('a', 'b')")
        .unwrap();
    let plan: Vec<String> = stmt
        .query_map([], |r| r.get(3))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        plan.iter().any(|step| step.contains("versions_blob")),
        "{plan:?}"
    );
}

fn mode(path: &std::path::Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

fn assert_private(data_dir: &std::path::Path) {
    for dir in ["blobs", "tmp"] {
        assert_eq!(mode(&data_dir.join(dir)), 0o700, "{dir}");
    }
    for file in ["meta.sqlite", "meta.sqlite-wal", "meta.sqlite-shm"] {
        assert_eq!(mode(&data_dir.join(file)), 0o600, "{file}");
    }
}

#[test]
fn created_data_dir_and_database_are_private() {
    let d = tempfile::tempdir().unwrap();
    let data_dir = d.path().join("data");
    let store = Store::open(&data_dir, StoreOptions::default()).unwrap();
    assert_eq!(mode(&data_dir), 0o700);
    assert_private(&data_dir);
    drop(store);
}

#[test]
fn existing_data_dir_keeps_its_mode() {
    let d = tempfile::tempdir().unwrap();
    fs::set_permissions(d.path(), fs::Permissions::from_mode(0o755)).unwrap();
    let store = Store::open(d.path(), StoreOptions::default()).unwrap();
    assert_eq!(mode(d.path()), 0o755);
    assert_private(d.path());
    drop(store);
}

#[test]
fn reopen_tightens_an_open_data_dir() {
    let d = tempfile::tempdir().unwrap();
    let store = Store::open(d.path(), StoreOptions::default()).unwrap();
    drop(store);
    for dir in ["blobs", "tmp"] {
        fs::set_permissions(d.path().join(dir), fs::Permissions::from_mode(0o775)).unwrap();
    }
    for file in ["meta.sqlite", "meta.sqlite-wal", "meta.sqlite-shm"] {
        let path = d.path().join(file);
        if path.exists() {
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        }
    }
    let store = Store::open(d.path(), StoreOptions::default()).unwrap();
    assert_private(d.path());
    drop(store);
}

#[test]
fn missing_parents_get_default_modes() {
    let d = tempfile::tempdir().unwrap();
    let reference = d.path().join("reference");
    fs::create_dir(&reference).unwrap();
    let data_dir = d.path().join("a/b/data");
    let store = Store::open(&data_dir, StoreOptions::default()).unwrap();
    for parent in ["a", "a/b"] {
        assert_eq!(mode(&d.path().join(parent)), mode(&reference), "{parent}");
    }
    assert_eq!(mode(&data_dir), 0o700);
    assert_private(&data_dir);
    drop(store);
}
