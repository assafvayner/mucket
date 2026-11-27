use std::fs::{self, File, TryLockError};
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use rusqlite::Connection;

use crate::db::Db;
use crate::error::StoreError;
use crate::reader::ReadPins;
use crate::schema::{FORMAT_VERSION, SCHEMA, schema_id};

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

        let db_path = data_dir.join("meta.sqlite");
        let conn = Connection::open(&db_path)?;
        init_db(&conn, &opts)?;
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
                _lock: lock,
            }),
        })
    }
}

fn prepare_dirs(data_dir: &Path, tmp: &Path) -> std::io::Result<()> {
    fs::create_dir_all(data_dir.join("blobs"))?;
    fs::create_dir_all(tmp)?;
    let probe = tmp.join(".probe");
    File::create(&probe)?;
    match fs::remove_file(&probe) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

fn not_writable(data_dir: &Path, e: std::io::Error) -> StoreError {
    if e.kind() == ErrorKind::PermissionDenied {
        let uid = fs::metadata("/proc/self").map_or(u32::MAX, |m| m.uid());
        StoreError::NotWritable(data_dir.to_path_buf(), uid)
    } else {
        e.into()
    }
}

fn init_db(conn: &Connection, opts: &StoreOptions) -> Result<(), StoreError> {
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
            return Err(StoreError::StaleSchema);
        }
    }

    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", if opts.fsync { "FULL" } else { "OFF" })?;
    conn.pragma_update(None, "foreign_keys", "ON")?;

    if fresh {
        conn.execute_batch(&format!(
            "BEGIN;\n{SCHEMA}\nPRAGMA user_version = {FORMAT_VERSION};\n\
             PRAGMA application_id = {};\nCOMMIT;",
            schema_id()
        ))?;
    }
    Ok(())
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
