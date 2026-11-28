use std::fs::{self, DirBuilder, File, OpenOptions, Permissions, TryLockError};
use std::io::ErrorKind;
use std::os::unix::fs::{
    DirBuilderExt as _, MetadataExt, OpenOptionsExt as _, PermissionsExt as _,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension as _, params};

use crate::db::Db;
use crate::error::StoreError;
use crate::reader::ReadPins;
use crate::schema::{FORMAT_VERSION, SCHEMA, schema_id};
use crate::version_id::VersionIdKey;

const VERSION_ID_KEY: &str = "version_id_key";
const PRIVATE_DIR: u32 = 0o700;
const PRIVATE_FILE: u32 = 0o600;
const DB_FILE: &str = "meta.sqlite";

#[derive(Clone, Debug)]
pub struct StoreOptions {
    pub fsync: bool,
    pub gc_grace: Duration,
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            fsync: true,
            gc_grace: Duration::from_secs(3600),
        }
    }
}

#[derive(Clone)]
pub struct Store {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub(crate) data_dir: PathBuf,
    pub(crate) opts: StoreOptions,
    pub(crate) db: Db,
    pub(crate) list_rows_fetched: AtomicU64,
    pub(crate) pins: Arc<ReadPins>,
    pub(crate) version_ids: VersionIdKey,
    _lock: File,
}

impl Store {
    pub fn open(data_dir: &Path, opts: StoreOptions) -> Result<Store, StoreError> {
        let tmp = data_dir.join("tmp");
        prepare_dirs(data_dir, &tmp).map_err(|e| not_writable(data_dir, e))?;

        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(data_dir.join("LOCK"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(StoreError::Locked),
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }

        let db_path = data_dir.join(DB_FILE);
        private_db_files(data_dir, &db_path).map_err(|e| not_writable(data_dir, e))?;
        let conn = Connection::open(&db_path)?;
        let version_ids = init_db(&conn, &opts, data_dir)?;
        let db = Db::new(conn, &db_path)?;

        empty_dir(&tmp)?;

        tracing::info!(
            format_version = FORMAT_VERSION,
            fsync = opts.fsync,
            "store opened"
        );
        Ok(Store {
            inner: Arc::new(Inner {
                data_dir: data_dir.to_path_buf(),
                opts,
                db,
                list_rows_fetched: AtomicU64::new(0),
                pins: Arc::new(ReadPins::new(data_dir.to_path_buf())),
                version_ids,
                _lock: lock,
            }),
        })
    }
}

/// `blobs/` and `tmp/` are made private (0700), also when they exist; the data directory itself
/// only when this call creates it, since an existing one may be a mount point managed elsewhere.
fn prepare_dirs(data_dir: &Path, tmp: &Path) -> std::io::Result<()> {
    let mut private = DirBuilder::new();
    private.recursive(true).mode(PRIVATE_DIR);
    if data_dir.exists() {
        let mode = fs::metadata(data_dir)?.mode() & 0o777;
        if mode & 0o077 != 0 {
            tracing::warn!(
                data_dir = %data_dir.display(),
                mode = format!("{mode:o}"),
                "data directory is accessible to other users; it holds secret keys, restrict it to the owner (chmod 700)"
            );
        }
    } else {
        private.create(data_dir)?;
    }
    for dir in [&data_dir.join("blobs"), tmp] {
        private.create(dir)?;
        fs::set_permissions(dir, Permissions::from_mode(PRIVATE_DIR))?;
    }
    let probe = tmp.join(".probe");
    File::create(&probe)?;
    match fs::remove_file(&probe) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// The database holds plaintext secret keys: it is created 0600 before SQLite opens it (SQLite
/// gives its `-wal` and `-shm` files the database's mode), and an existing database, WAL or
/// shared-memory file is set to 0600.
fn private_db_files(data_dir: &Path, db_path: &Path) -> std::io::Result<()> {
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(PRIVATE_FILE)
        .open(db_path)?;
    for name in [DB_FILE, "meta.sqlite-wal", "meta.sqlite-shm"] {
        match fs::set_permissions(data_dir.join(name), Permissions::from_mode(PRIVATE_FILE)) {
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            res => res?,
        }
    }
    Ok(())
}

fn not_writable(data_dir: &Path, e: std::io::Error) -> StoreError {
    if e.kind() == ErrorKind::PermissionDenied {
        let uid = fs::metadata("/proc/self").map_or(u32::MAX, |m| m.uid());
        StoreError::NotWritable(data_dir.to_path_buf(), uid)
    } else {
        e.into()
    }
}

fn init_db(
    conn: &Connection,
    opts: &StoreOptions,
    data_dir: &Path,
) -> Result<VersionIdKey, StoreError> {
    let version: i32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    let has_tables: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table')",
        [],
        |r| r.get(0),
    )?;
    let fresh = version == 0 && !has_tables;
    if !fresh && version != FORMAT_VERSION {
        return Err(StoreError::UnknownFormat {
            found: version,
            supported: FORMAT_VERSION,
        });
    }

    if !fresh {
        let id: i32 = conn.query_row("PRAGMA application_id", [], |r| r.get(0))?;
        if id != schema_id() {
            return Err(StoreError::StaleSchema(data_dir.to_path_buf()));
        }
    }

    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", if opts.fsync { "FULL" } else { "OFF" })?;
    conn.pragma_update(None, "foreign_keys", "ON")?;

    if fresh {
        let key = VersionIdKey::generate()?;
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch(SCHEMA)?;
        tx.execute(
            "INSERT INTO secrets (name, value) VALUES (?1, ?2)",
            params![VERSION_ID_KEY, key.as_bytes()],
        )?;
        tx.execute_batch(&format!(
            "PRAGMA user_version = {FORMAT_VERSION};\nPRAGMA application_id = {};",
            schema_id()
        ))?;
        tx.commit()?;
    }
    let stored: Option<Vec<u8>> = conn
        .query_row(
            "SELECT value FROM secrets WHERE name = ?1",
            [VERSION_ID_KEY],
            |r| r.get(0),
        )
        .optional()?;
    stored
        .as_deref()
        .and_then(VersionIdKey::from_bytes)
        .ok_or_else(|| {
            StoreError::Io(std::io::Error::new(
                ErrorKind::InvalidData,
                "data directory has no valid version id key",
            ))
        })
}

fn empty_dir(dir: &Path) -> Result<(), StoreError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}
