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
  versioning TEXT NOT NULL DEFAULT 'unversioned'
    CHECK (versioning IN ('unversioned', 'enabled', 'suspended')),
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
  parts_count INTEGER,
  upload_id TEXT,
  PRIMARY KEY (bucket_id, key, seq DESC)
) WITHOUT ROWID;
CREATE UNIQUE INDEX versions_current ON versions (bucket_id, key)
  WHERE is_latest = 1 AND is_delete_marker = 0;
CREATE UNIQUE INDEX versions_upload ON versions (upload_id) WHERE upload_id IS NOT NULL;
CREATE INDEX versions_blob ON versions (blob_id) WHERE blob_id IS NOT NULL;
CREATE TABLE version_parts (
  seq INTEGER NOT NULL,
  part_number INTEGER NOT NULL,
  offset INTEGER NOT NULL,
  size INTEGER NOT NULL,
  etag TEXT NOT NULL,
  blob_id TEXT NOT NULL,
  checksum_value TEXT,
  PRIMARY KEY (seq, part_number)
) WITHOUT ROWID;
CREATE INDEX version_parts_blob ON version_parts (blob_id);
CREATE TABLE uploads (
  upload_id TEXT PRIMARY KEY,
  bucket_id INTEGER NOT NULL REFERENCES buckets(id),
  key BLOB NOT NULL,
  initiated_ms INTEGER NOT NULL,
  content_type TEXT,
  headers TEXT NOT NULL,
  user_meta TEXT NOT NULL,
  tags TEXT NOT NULL,
  storage_class TEXT,
  checksum_algo TEXT,
  checksum_type TEXT
) WITHOUT ROWID;
CREATE INDEX uploads_by_key ON uploads (bucket_id, key, upload_id);
CREATE TABLE parts (
  upload_id TEXT NOT NULL REFERENCES uploads(upload_id) ON DELETE CASCADE,
  part_number INTEGER NOT NULL,
  size INTEGER NOT NULL,
  etag TEXT NOT NULL,
  blob_id TEXT NOT NULL,
  last_modified_ms INTEGER NOT NULL,
  checksum_value TEXT,
  crc64nvme TEXT NOT NULL,
  PRIMARY KEY (upload_id, part_number)
) WITHOUT ROWID;
CREATE INDEX parts_blob ON parts (blob_id);
CREATE TABLE counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
INSERT INTO counters VALUES ('seq', 0);
CREATE TABLE secrets (name TEXT PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID;
";
