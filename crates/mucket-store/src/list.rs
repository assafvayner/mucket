use std::collections::VecDeque;
use std::sync::atomic::Ordering;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rusqlite::types::Type;
use rusqlite::{Connection, Row, ToSql};

use crate::bucket::{Bucket, ensure_bucket};
use crate::error::StoreError;
use crate::object::{COLUMN_COUNT, COLUMNS, ObjectVersion, from_row};
use crate::open::Store;

const TOKEN_VERSION: &str = "1.";
const AFTER_KEY: u8 = 0;
const AT_OR_AFTER: u8 = 1;
const KEY_COLUMN: usize = COLUMN_COUNT;
const FIRST_BATCH: usize = 2;
const MAX_BATCH: usize = 256;

#[derive(Clone, Debug, Default)]
pub struct ListQuery {
    pub prefix: String,
    pub delimiter: Option<String>,
    pub start_after: Option<String>,
    pub continuation: Option<String>,
    pub max_keys: u32,
}

#[derive(Debug)]
pub struct ListPage {
    pub objects: Vec<ObjectVersion>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_continuation: Option<String>,
}

#[derive(Clone)]
pub(crate) struct Cursor {
    pub(crate) bytes: Vec<u8>,
    pub(crate) inclusive: bool,
}

impl Cursor {
    pub(crate) fn after(key: &str) -> Self {
        Self {
            bytes: key.as_bytes().to_vec(),
            inclusive: false,
        }
    }

    fn encode(&self) -> String {
        let mut raw = Vec::with_capacity(self.bytes.len() + 1);
        raw.push(if self.inclusive {
            AT_OR_AFTER
        } else {
            AFTER_KEY
        });
        raw.extend_from_slice(&self.bytes);
        format!("{TOKEN_VERSION}{}", URL_SAFE_NO_PAD.encode(raw))
    }

    fn decode(token: &str) -> Result<Self, StoreError> {
        let raw = token
            .strip_prefix(TOKEN_VERSION)
            .and_then(|t| URL_SAFE_NO_PAD.decode(t).ok())
            .ok_or(StoreError::InvalidContinuationToken)?;
        let (mode, bytes) = raw
            .split_first()
            .ok_or(StoreError::InvalidContinuationToken)?;
        let inclusive = match *mode {
            AFTER_KEY => false,
            AT_OR_AFTER => true,
            _ => return Err(StoreError::InvalidContinuationToken),
        };
        Ok(Self {
            bytes: bytes.to_vec(),
            inclusive,
        })
    }
}

pub(crate) fn successor(bytes: &[u8]) -> Option<Vec<u8>> {
    let end = bytes.iter().rposition(|&b| b != 0xFF)?;
    let mut out = bytes[..=end].to_vec();
    out[end] += 1;
    Some(out)
}

/// A common prefix that `after` lies at or inside is not greater than
/// `after`, so S3 omits it: seek past its whole subtree.
pub(crate) fn start_after_cursor(prefix: &str, delimiter: Option<&str>, after: &str) -> Cursor {
    let Some(delim) = delimiter else {
        return Cursor::after(after);
    };
    let Some(rest) = after.strip_prefix(prefix) else {
        return Cursor::after(after);
    };
    let Some(at) = find(rest.as_bytes(), delim.as_bytes()) else {
        return Cursor::after(after);
    };
    let end = prefix.len() + at + delim.len();
    match successor(&after.as_bytes()[..end]) {
        Some(bytes) => Cursor {
            bytes,
            inclusive: true,
        },
        None => Cursor::after(after),
    }
}

pub(crate) fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn row_key(row: &Row<'_>) -> rusqlite::Result<String> {
    let bytes: Vec<u8> = row.get(KEY_COLUMN)?;
    String::from_utf8(bytes)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(KEY_COLUMN, Type::Blob, Box::new(e)))
}

enum Entry {
    Object(Box<ObjectVersion>),
    Prefix(String),
}

struct Scan<'a> {
    conn: &'a Connection,
    bucket_id: i64,
    upper: Option<Vec<u8>>,
    prefix_len: usize,
    delimiter: Option<&'a [u8]>,
    buf: VecDeque<ObjectVersion>,
    refill_from: Cursor,
    batch: usize,
    rows_fetched: u64,
}

impl Scan<'_> {
    fn seek(&mut self, cursor: Cursor) {
        self.buf.clear();
        self.refill_from = cursor;
        self.batch = FIRST_BATCH;
    }

    fn refill(&mut self) -> Result<(), StoreError> {
        let op = if self.refill_from.inclusive {
            ">="
        } else {
            ">"
        };
        let range = if self.upper.is_some() {
            "AND key < :upper"
        } else {
            ""
        };
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT {COLUMNS}, key FROM versions INDEXED BY versions_current \
             WHERE bucket_id = :bucket AND is_latest = 1 AND is_delete_marker = 0 \
             AND key {op} :lower {range} ORDER BY key LIMIT :limit"
        ))?;
        let limit = self.batch as i64;
        let mut named: Vec<(&str, &dyn ToSql)> = vec![
            (":bucket", &self.bucket_id),
            (":lower", &self.refill_from.bytes),
            (":limit", &limit),
        ];
        if let Some(upper) = &self.upper {
            named.push((":upper", upper));
        }
        let mut rows = stmt.query(named.as_slice())?;
        while let Some(row) = rows.next()? {
            self.rows_fetched += 1;
            let key = row_key(row)?;
            let (version, _) = from_row(&key, row)?;
            self.buf.push_back(version);
        }
        if let Some(last) = self.buf.back() {
            self.refill_from = Cursor::after(&last.key);
        }
        self.batch = (self.batch * 2).min(MAX_BATCH);
        Ok(())
    }

    /// Next object or common prefix, or `None` once the prefix range is
    /// exhausted. A common prefix is reported without scanning its children.
    fn next(&mut self) -> Result<Option<Entry>, StoreError> {
        if self.buf.is_empty() {
            self.refill()?;
        }
        let Some(version) = self.buf.pop_front() else {
            return Ok(None);
        };
        if let Some(delim) = self.delimiter
            && let Some(at) = find(&version.key.as_bytes()[self.prefix_len..], delim)
        {
            let end = self.prefix_len + at + delim.len();
            return Ok(Some(Entry::Prefix(version.key[..end].to_owned())));
        }
        Ok(Some(Entry::Object(Box::new(version))))
    }
}

impl Store {
    pub async fn list_objects(
        &self,
        bucket: &Bucket,
        q: ListQuery,
    ) -> Result<ListPage, StoreError> {
        let delimiter = q.delimiter.clone().filter(|d| !d.is_empty());
        let mut cursor = match (&q.continuation, &q.start_after) {
            (Some(token), _) => Cursor::decode(token)?,
            (None, Some(after)) => start_after_cursor(&q.prefix, delimiter.as_deref(), after),
            (None, None) => Cursor {
                bytes: Vec::new(),
                inclusive: true,
            },
        };
        let mut page = ListPage {
            objects: Vec::new(),
            common_prefixes: Vec::new(),
            is_truncated: false,
            next_continuation: None,
        };
        if q.max_keys == 0 {
            self.inner.list_rows_fetched.store(0, Ordering::Relaxed);
            return Ok(page);
        }

        let bucket_id = bucket.id;
        let uuid = bucket.uuid.clone();
        let (page, fetched) = self
            .inner
            .db
            .read(move |conn| {
                let prefix = q.prefix.as_bytes();
                if cursor.bytes.as_slice() < prefix {
                    cursor = Cursor {
                        bytes: prefix.to_vec(),
                        inclusive: true,
                    };
                }
                let tx = conn.transaction()?;
                ensure_bucket(&tx, bucket_id, &uuid)?;
                let mut scan = Scan {
                    conn: &tx,
                    bucket_id,
                    upper: successor(prefix),
                    prefix_len: prefix.len(),
                    delimiter: delimiter.as_deref().map(str::as_bytes),
                    buf: VecDeque::new(),
                    refill_from: cursor.clone(),
                    batch: FIRST_BATCH,
                    rows_fetched: 0,
                };
                let mut emitted = 0u32;
                while let Some(entry) = scan.next()? {
                    if emitted == q.max_keys {
                        page.is_truncated = true;
                        page.next_continuation = Some(cursor.encode());
                        break;
                    }
                    emitted += 1;
                    match entry {
                        Entry::Object(v) => {
                            cursor = Cursor::after(&v.key);
                            page.objects.push(*v);
                        }
                        Entry::Prefix(cp) => {
                            let next = successor(cp.as_bytes())
                                .ok_or(StoreError::InvalidContinuationToken)?;
                            page.common_prefixes.push(cp);
                            cursor = Cursor {
                                bytes: next,
                                inclusive: true,
                            };
                            scan.seek(cursor.clone());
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
            objects = page.objects.len(),
            common_prefixes = page.common_prefixes.len(),
            truncated = page.is_truncated,
            rows_fetched = fetched,
            "listed objects"
        );
        Ok(page)
    }

    /// Rows the most recent `list_objects` call fetched from SQLite.
    ///
    /// Test instrumentation only: it is a single store-wide value, so it is
    /// racy when lists run concurrently.
    #[doc(hidden)]
    pub fn last_list_rows_fetched(&self) -> u64 {
        self.inner.list_rows_fetched.load(Ordering::Relaxed)
    }
}
