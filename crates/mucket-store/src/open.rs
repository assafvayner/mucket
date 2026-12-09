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

use crate::blob::PendingWrites;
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
    pub(crate) pending: Arc<PendingWrites>,
}

impl Store {
    /// Finish active object readers before reopening this path. Reader pins do not hold the lock.
    pub fn open(data_dir: &Path, opts: StoreOptions) -> Result<Store, StoreError> {
        prepare_data_dir(data_dir).map_err(|e| not_writable(data_dir, e))?;

        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(data_dir.join("LOCK"))
            .map_err(|e| not_writable(data_dir, e))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(StoreError::Locked),
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }

        let lock = Arc::new(lock);
        let tmp = data_dir.join("tmp");
        prepare_subdirs(data_dir, &tmp).map_err(|e| not_writable(data_dir, e))?;
        let db_path = data_dir.join(DB_FILE);
        private_db_files(data_dir, &db_path).map_err(|e| not_writable(data_dir, e))?;
        let conn = Connection::open(&db_path)?;
        let version_ids = init_db(&conn, &opts, data_dir)?;
        let db = Db::new(conn, &db_path, lock.clone())?;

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
                pending: Arc::new(PendingWrites::new(lock)),
            }),
        })
    }
}

/// The data directory itself is made private (0700) only when this call creates it (its missing
/// parents get default modes), since an existing one may be a mount point managed elsewhere.
fn prepare_data_dir(data_dir: &Path) -> std::io::Result<()> {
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
        if let Some(parent) = data_dir.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut private = DirBuilder::new();
        private.mode(PRIVATE_DIR);
        create_dir(&private, data_dir)?;
    }
    Ok(())
}

/// `blobs/` and `tmp/` are made private (0700), also when they exist.
fn prepare_subdirs(data_dir: &Path, tmp: &Path) -> std::io::Result<()> {
    let mut private = DirBuilder::new();
    private.mode(PRIVATE_DIR);
    for dir in [&data_dir.join("blobs"), tmp] {
        create_dir(&private, dir)?;
        tighten(dir, PRIVATE_DIR);
    }
    let probe = tmp.join(".probe");
    File::create(&probe)?;
    match fs::remove_file(&probe) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

fn create_dir(builder: &DirBuilder, dir: &Path) -> std::io::Result<()> {
    match builder.create(dir) {
        Err(e) if e.kind() == ErrorKind::AlreadyExists && dir.is_dir() => Ok(()),
        res => res,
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
        tighten(&data_dir.join(name), PRIVATE_FILE);
    }
    Ok(())
}

fn tighten(path: &Path, mode: u32) {
    tighten_with(path, mode, |path, perm| fs::set_permissions(path, perm));
}

/// Sets `mode` on `path` when it differs. A filesystem that refuses (NFS, FUSE, files of another
/// owner) gets a warning, not a refusal to start: the directory worked before this check existed.
fn tighten_with(path: &Path, mode: u32, chmod: impl Fn(&Path, Permissions) -> std::io::Result<()>) {
    let current = match fs::metadata(path) {
        Ok(meta) => meta.mode() & 0o777,
        Err(e) if e.kind() == ErrorKind::NotFound => return,
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "reading mode");
            return;
        }
    };
    if current == mode {
        return;
    }
    if let Err(error) = chmod(path, Permissions::from_mode(mode)) {
        tracing::warn!(
            path = %path.display(),
            mode = format!("{mode:o}"),
            current = format!("{current:o}"),
            %error,
            "could not restrict the mode; it holds secret keys or object data, restrict it by hand"
        );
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

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::io;

    use super::*;

    #[test]
    fn a_refused_chmod_is_not_fatal() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("blobs");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(0o755)).unwrap();
        let refuse = |_: &Path, _: Permissions| Err(io::Error::from(ErrorKind::PermissionDenied));
        tighten_with(&dir, PRIVATE_DIR, refuse);
        assert_eq!(fs::metadata(&dir).unwrap().mode() & 0o777, 0o755);
    }

    #[test]
    fn chmod_only_when_the_mode_differs() {
        let d = tempfile::tempdir().unwrap();
        let file = d.path().join("meta.sqlite");
        fs::write(&file, b"").unwrap();
        fs::set_permissions(&file, Permissions::from_mode(PRIVATE_FILE)).unwrap();
        let calls = Cell::new(0);
        let count = |p: &Path, perm: Permissions| {
            calls.set(calls.get() + 1);
            fs::set_permissions(p, perm)
        };
        tighten_with(&file, PRIVATE_FILE, count);
        assert_eq!(calls.get(), 0);
        fs::set_permissions(&file, Permissions::from_mode(0o644)).unwrap();
        tighten_with(&file, PRIVATE_FILE, count);
        assert_eq!(calls.get(), 1);
        assert_eq!(fs::metadata(&file).unwrap().mode() & 0o777, PRIVATE_FILE);
        tighten_with(&d.path().join("missing"), PRIVATE_FILE, count);
        assert_eq!(calls.get(), 1);
    }
}
