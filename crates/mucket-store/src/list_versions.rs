use std::collections::VecDeque;
use std::sync::LazyLock;
use std::sync::atomic::Ordering;

use rusqlite::{Connection, OptionalExtension, ToSql, params};

use crate::bucket::{Bucket, ensure_bucket};
use crate::error::StoreError;
use crate::list::{find, row_key, start_after_cursor, successor};
use crate::object::{COLUMNS, ObjectVersion, from_row};
use crate::open::Store;
use crate::version_id::{NULL_VERSION_ID, VersionIdKey};

const FIRST_BATCH: usize = 2;
const MAX_BATCH: usize = 256;
/// Greater than every key: UTF-8 never contains the byte 0xFF.
const ABOVE_ALL_KEYS: &[u8] = &[0xFF];

/// Rows of one key older than a version, newest first.
pub(crate) static VERSION_TAIL_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT {COLUMNS}, key FROM versions WHERE bucket_id = ?1 AND key = ?2 AND seq < ?3 \
         ORDER BY seq DESC LIMIT ?4"
    )
});

/// Rows of the keys in `[lower, upper)`, by key then newest first.
pub(crate) static VERSION_RANGE_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT {COLUMNS}, key FROM versions WHERE bucket_id = ?1 AND key >= ?2 AND key < ?3 \
         ORDER BY key, seq DESC LIMIT ?4"
    )
});

#[derive(Clone, Debug, Default)]
pub struct VersionListQuery {
    pub prefix: String,
    pub delimiter: Option<String>,
    pub key_marker: Option<String>,
    pub version_id_marker: Option<String>,
    pub max_keys: u32,
}

#[derive(Debug)]
pub struct VersionListPage {
    /// Versions and delete markers in listing order.
    pub versions: Vec<ObjectVersion>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_key_marker: Option<String>,
    pub next_version_id_marker: Option<String>,
}

/// Where the scan resumes.
enum Lower {
    /// The rows of `key` with `seq < below`, then the keys after it.
    Tail { key: String, below: i64 },
    /// Every key at or after these bytes.
    From(Vec<u8>),
}

fn after_key(key: &str) -> Vec<u8> {
    let mut bytes = key.as_bytes().to_vec();
    bytes.push(0);
    bytes
}

enum Entry {
    Version(Box<ObjectVersion>),
    Prefix(String),
}

/// Appends the rows of `sql` to `buf`; returns how many and the `seq` of the last one.
fn fetch(
    conn: &Connection,
    sql: &str,
    args: &[&dyn ToSql],
    buf: &mut VecDeque<ObjectVersion>,
) -> Result<(usize, i64), StoreError> {
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query(args)?;
    let mut count = 0;
    let mut last_seq = 0;
    while let Some(row) = rows.next()? {
        let key = row_key(row)?;
        let (version, stored) = from_row(&key, row)?;
        buf.push_back(version);
        last_seq = stored.seq;
        count += 1;
    }
    Ok((count, last_seq))
}

struct Scan<'a> {
    conn: &'a Connection,
    bucket_id: i64,
    upper: Vec<u8>,
    prefix_len: usize,
    delimiter: Option<&'a [u8]>,
    buf: VecDeque<ObjectVersion>,
    lower: Option<Lower>,
    batch: usize,
    rows_fetched: u64,
}

impl Scan<'_> {
    fn seek(&mut self, bytes: Vec<u8>) {
        self.buf.clear();
        self.lower = Some(Lower::From(bytes));
        self.batch = FIRST_BATCH;
    }

    fn refill(&mut self) -> Result<(), StoreError> {
        while self.buf.is_empty() {
            let Some(lower) = self.lower.take() else {
                return Ok(());
            };
            let limit = self.batch as i64;
            self.lower = match lower {
                Lower::Tail { key, below } => {
                    let args: [&dyn ToSql; 4] = [&self.bucket_id, &key.as_bytes(), &below, &limit];
                    let (count, last_seq) =
                        fetch(self.conn, &VERSION_TAIL_SQL, &args, &mut self.buf)?;
                    self.rows_fetched += count as u64;
                    Some(if count < self.batch {
                        Lower::From(after_key(&key))
                    } else {
                        Lower::Tail {
                            key,
                            below: last_seq,
                        }
                    })
                }
                Lower::From(bytes) => {
                    let args: [&dyn ToSql; 4] = [&self.bucket_id, &bytes, &self.upper, &limit];
                    let (count, last_seq) =
                        fetch(self.conn, &VERSION_RANGE_SQL, &args, &mut self.buf)?;
                    self.rows_fetched += count as u64;
                    match self.buf.back() {
                        Some(last) if count == self.batch => Some(Lower::Tail {
                            key: last.key.clone(),
                            below: last_seq,
                        }),
                        _ => None,
                    }
                }
            };
            self.batch = (self.batch * 2).min(MAX_BATCH);
        }
        Ok(())
    }

    /// Next version or common prefix, or `None` once the prefix range is exhausted. A common
    /// prefix is reported without scanning its children.
    fn next(&mut self) -> Result<Option<Entry>, StoreError> {
        self.refill()?;
        let Some(version) = self.buf.pop_front() else {
            return Ok(None);
        };
        if let Some(delim) = self.delimiter
            && let Some(at) = find(&version.key.as_bytes()[self.prefix_len..], delim)
        {
            let end = self.prefix_len + at + delim.len();
            return Ok(Some(Entry::Prefix(version.key[..end].to_owned())));
        }
        Ok(Some(Entry::Version(Box::new(version))))
    }
}

/// A `version_id_marker` that applies: the key's `null` version, or the version with this `seq`.
enum VersionMarker {
    Null,
    Seq(i64),
}

/// Where a listing starts, before clamping to the prefix.
enum Start {
    Tail(String, VersionMarker),
    From(Vec<u8>),
}

fn start(
    ids: &VersionIdKey,
    q: &VersionListQuery,
    delimiter: Option<&str>,
) -> Result<Start, StoreError> {
    let Some(key_marker) = &q.key_marker else {
        return Ok(Start::From(Vec::new()));
    };
    let cursor = start_after_cursor(&q.prefix, delimiter, key_marker);
    let marker = match q.version_id_marker.as_deref() {
        Some(_) if cursor.inclusive => None,
        Some(NULL_VERSION_ID) => Some(VersionMarker::Null),
        Some(id) => Some(VersionMarker::Seq(
            ids.version_seq(id).ok_or(StoreError::InvalidVersionId)?,
        )),
        None => None,
    };
    Ok(match marker {
        Some(marker) => Start::Tail(key_marker.clone(), marker),
        None if cursor.inclusive => Start::From(cursor.bytes),
        None => Start::From(after_key(key_marker)),
    })
}

fn lower_bound(
    conn: &Connection,
    bucket_id: i64,
    prefix: &str,
    start: Start,
) -> Result<Lower, StoreError> {
    let lower = match start {
        Start::Tail(key, _) if !key.starts_with(prefix) => Lower::From(after_key(&key)),
        Start::Tail(key, VersionMarker::Seq(below)) => Lower::Tail { key, below },
        Start::Tail(key, VersionMarker::Null) => {
            let null_seq: Option<i64> = conn
                .prepare_cached(
                    "SELECT seq FROM versions WHERE bucket_id = ?1 AND key = ?2 \
                     AND version_id = ?3",
                )?
                .query_row(params![bucket_id, key.as_bytes(), NULL_VERSION_ID], |r| {
                    r.get(0)
                })
                .optional()?;
            match null_seq {
                Some(below) => Lower::Tail { key, below },
                None => Lower::From(key.into_bytes()),
            }
        }
        Start::From(bytes) => Lower::From(bytes),
    };
    Ok(match lower {
        Lower::From(bytes) if bytes.as_slice() < prefix.as_bytes() => {
            Lower::From(prefix.as_bytes().to_vec())
        }
        lower => lower,
    })
}

impl Store {
    /// Versions and delete markers in key order, newest first within a key. Versions, delete
    /// markers and common prefixes together are limited to `q.max_keys`.
    pub async fn list_versions(
        &self,
        bucket: &Bucket,
        q: VersionListQuery,
    ) -> Result<VersionListPage, StoreError> {
        let delimiter = q.delimiter.clone().filter(|d| !d.is_empty());
        let start = start(&self.inner.version_ids, &q, delimiter.as_deref())?;
        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let (page, fetched) = self
            .inner
            .db
            .read(move |conn| {
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let mut page = VersionListPage {
                    versions: Vec::new(),
                    common_prefixes: Vec::new(),
                    is_truncated: false,
                    next_key_marker: None,
                    next_version_id_marker: None,
                };
                if q.max_keys == 0 {
                    return Ok((page, 0));
                }
                let prefix = q.prefix.as_bytes();
                let mut scan = Scan {
                    conn: &tx,
                    bucket_id,
                    upper: successor(prefix).unwrap_or_else(|| ABOVE_ALL_KEYS.to_vec()),
                    prefix_len: prefix.len(),
                    delimiter: delimiter.as_deref().map(str::as_bytes),
                    buf: VecDeque::new(),
                    lower: Some(lower_bound(&tx, bucket_id, &q.prefix, start)?),
                    batch: FIRST_BATCH,
                    rows_fetched: 0,
                };
                let mut emitted = 0u32;
                let mut last: Option<(String, Option<String>)> = None;
                while let Some(entry) = scan.next()? {
                    if emitted == q.max_keys {
                        page.is_truncated = true;
                        if let Some((key, version_id)) = last.take() {
                            page.next_key_marker = Some(key);
                            page.next_version_id_marker = version_id;
                        }
                        break;
                    }
                    emitted += 1;
                    match entry {
                        Entry::Version(v) => {
                            last = Some((v.key.clone(), Some(v.version_id.clone())));
                            page.versions.push(*v);
                        }
                        Entry::Prefix(cp) => {
                            let next = successor(cp.as_bytes())
                                .ok_or(StoreError::InvalidContinuationToken)?;
                            last = Some((cp.clone(), None));
                            page.common_prefixes.push(cp);
                            scan.seek(next);
                        }
                    }
                }
                Ok((page, scan.rows_fetched))
            })
            .await?;
        self.inner
            .list_rows_fetched
            .store(fetched, Ordering::Relaxed);
        tracing::debug!(
            bucket = %bucket.name,
            versions = page.versions.len(),
            common_prefixes = page.common_prefixes.len(),
            truncated = page.is_truncated,
            rows_fetched = fetched,
            "listed object versions"
        );
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;
    use rusqlite::types::Null;

    use super::*;
    use crate::schema::SCHEMA;

    fn plan(conn: &Connection, sql: &str) -> Vec<String> {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([Null; 4], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn version_listing_uses_no_sort() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        for sql in [&*VERSION_TAIL_SQL, &*VERSION_RANGE_SQL] {
            let rows = plan(&conn, sql);
            assert!(
                rows.iter()
                    .any(|r| r.starts_with("SEARCH versions USING PRIMARY KEY")),
                "{rows:?}"
            );
            assert!(!rows.iter().any(|r| r.contains("TEMP B-TREE")), "{rows:?}");
        }
    }
}
