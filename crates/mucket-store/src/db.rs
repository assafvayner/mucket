use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use rusqlite::{Connection, OpenFlags};

use crate::error::StoreError;
use crate::open::Store;

const READERS: usize = 4;

pub(crate) struct Db {
    writer: Arc<Mutex<Connection>>,
    readers: Vec<Arc<Mutex<Connection>>>,
    next_reader: AtomicUsize,
}

fn lock(conn: &Mutex<Connection>) -> MutexGuard<'_, Connection> {
    conn.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn join<T>(res: Result<Result<T, StoreError>, tokio::task::JoinError>) -> Result<T, StoreError> {
    res.map_err(std::io::Error::other)?
}

/// The container image has no writable temp directory, so SQLite must never spill to a temp file.
fn keep_temp_in_memory(conn: &Connection) -> Result<(), StoreError> {
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    Ok(())
}

impl Db {
    pub(crate) fn new(writer: Connection, path: &Path) -> Result<Self, StoreError> {
        keep_temp_in_memory(&writer)?;
        let mut readers = Vec::with_capacity(READERS);
        for _ in 0..READERS {
            let conn = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            keep_temp_in_memory(&conn)?;
            readers.push(Arc::new(Mutex::new(conn)));
        }
        Ok(Self {
            writer: Arc::new(Mutex::new(writer)),
            readers,
            next_reader: AtomicUsize::new(0),
        })
    }

    pub(crate) async fn write<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError>
    where
        T: Send + 'static,
    {
        let conn = self.writer.clone();
        join(tokio::task::spawn_blocking(move || f(&mut lock(&conn))).await)
    }

    pub(crate) async fn read<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError>
    where
        T: Send + 'static,
    {
        let i = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        let conn = self.readers[i].clone();
        join(tokio::task::spawn_blocking(move || f(&mut lock(&conn))).await)
    }

    pub(crate) async fn checkpoint(&self) -> Result<(), StoreError> {
        let busy = self
            .write(|conn| {
                Ok(conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                    r.get::<_, i64>(0)
                })?)
            })
            .await?;
        if busy != 0 {
            return Err(StoreError::Io(std::io::Error::other(
                "WAL checkpoint could not complete: database busy",
            )));
        }
        Ok(())
    }
}

impl Store {
    /// Copies the WAL into the database file and truncates the WAL.
    pub async fn checkpoint(&self) -> Result<(), StoreError> {
        self.inner.db.checkpoint().await
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::open::StoreOptions;

    const MEMORY: i64 = 2;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn temp_store(conn: &Connection) -> Result<i64, StoreError> {
        Ok(conn.query_row("PRAGMA temp_store", [], |r| r.get(0))?)
    }

    /// Paths of SQLite temp files (`etilqs_*`) this process holds open.
    fn open_sqlite_temp_files() -> Vec<String> {
        fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|e| fs::read_link(e.ok()?.path()).ok())
            .map(|p| p.display().to_string())
            .filter(|p| p.contains("etilqs_"))
            .collect()
    }

    #[test]
    fn every_connection_keeps_temp_storage_in_memory() {
        let d = tempfile::tempdir().unwrap();
        let store = Store::open(d.path(), StoreOptions::default()).unwrap();
        runtime().block_on(async {
            let db = &store.inner.db;
            assert_eq!(db.write(|c| temp_store(c)).await.unwrap(), MEMORY);
            for _ in 0..READERS {
                assert_eq!(db.read(|c| temp_store(c)).await.unwrap(), MEMORY);
            }
        });
    }

    #[test]
    fn large_temp_structures_never_touch_a_temp_file() {
        let d = tempfile::tempdir().unwrap();
        let store = Store::open(d.path(), StoreOptions::default()).unwrap();
        let held = runtime().block_on(store.inner.db.write(|conn| {
            conn.execute_batch(
                "PRAGMA temp.cache_size = 16;
                 CREATE TEMP TABLE spill AS
                   WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50000)
                   SELECT i, randomblob(200) AS pad FROM n;",
            )?;
            let sorted: i64 = conn.query_row(
                "SELECT count(*) FROM (SELECT pad FROM spill ORDER BY pad)",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(sorted, 50000);
            let held = open_sqlite_temp_files();
            conn.execute_batch("DROP TABLE temp.spill")?;
            Ok(held)
        }));
        assert_eq!(held.unwrap(), Vec::<String>::new());
    }
}
