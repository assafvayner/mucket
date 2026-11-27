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

impl Db {
    pub(crate) fn new(writer: Connection, path: &Path) -> Result<Self, StoreError> {
        let mut readers = Vec::with_capacity(READERS);
        for _ in 0..READERS {
            let conn = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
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
