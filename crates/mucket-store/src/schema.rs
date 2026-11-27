use md5::{Digest, Md5};

pub const FORMAT_VERSION: i32 = 1;

pub(crate) fn schema_id() -> i32 {
    let digest = Md5::digest(SCHEMA.as_bytes());
    i32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]])
}

pub(crate) const SCHEMA: &str = "
CREATE TABLE buckets (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  uuid TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL UNIQUE,
  created_ms INTEGER NOT NULL,
  versioning TEXT NOT NULL DEFAULT 'unversioned',
  tags TEXT
);
CREATE TABLE versions (
  bucket_id INTEGER NOT NULL REFERENCES buckets(id),
  key BLOB NOT NULL,
  seq INTEGER NOT NULL,
  version_id TEXT NOT NULL,
  is_latest INTEGER NOT NULL,
  is_delete_marker INTEGER NOT NULL DEFAULT 0,
  size INTEGER NOT NULL,
  etag TEXT NOT NULL,
  blob_id TEXT,
  last_modified_ms INTEGER NOT NULL,
  content_type TEXT,
  headers TEXT NOT NULL,
  user_meta TEXT NOT NULL,
  checksum_algo TEXT,
  checksum_value TEXT,
  checksum_type TEXT,
  storage_class TEXT,
  tags TEXT NOT NULL DEFAULT '{}',
  PRIMARY KEY (bucket_id, key, seq)
) WITHOUT ROWID;
CREATE UNIQUE INDEX versions_latest ON versions (bucket_id, key) WHERE is_latest = 1;
CREATE INDEX versions_blob ON versions (blob_id) WHERE blob_id IS NOT NULL;
CREATE TABLE counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
INSERT INTO counters VALUES ('seq', 0);
";
