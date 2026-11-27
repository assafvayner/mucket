# bucketd Plan 1 — Core Store and Basic Object API

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A running `bucketd` server that authenticates root SigV4 requests and serves bucket CRUD, `PutObject`, `GetObject`, `HeadObject`, `DeleteObject` and `ListObjectsV2` from a filesystem + SQLite store that survives restarts, with a dual-target conformance harness.

**Architecture:** `bucketd-store` owns the data dir (immutable blob files + one SQLite index, versioning-aware schema). `bucketd-s3` implements `s3s` traits on top of it; an operation table gates every request so unsupported operations return `NotImplemented`. `bucketd` is a lib + bin that wires config, listener, health and request ids. `conformance` runs the AWS SDK against an in-process server or real AWS.

**Tech Stack:** Rust ≥ 1.96, `s3s` 0.17.0, `tokio`, `hyper` / `hyper-util`, `rusqlite` (bundled), `md-5`, `tracing`, `thiserror`, `anyhow` (bin only); tests: `aws-sdk-s3`, `aws-sigv4`, `reqwest`, `tempfile`.

**Spec:** `docs/superpowers/specs/2026-11-27-bucketd-design.md` — read it first. This plan implements build step 1 of §13 plus the single-PUT checksum part of step 2 (current AWS SDKs send a CRC32 trailer by default, so step 1 is unusable without it).

**Later plans (not in scope here):** 2 multipart/copy/tagging/storage classes/`ListObjects` v1/`DeleteObjects`/conditional writes · 3 versioning · 4 IAM/STS/policy/BPA · 5 CORS/POST/website · 6 Docker/bootstrap/`DEVIATIONS.md`/Ceph tests · 7 AWS verification pass.

## Global Constraints

- Real AWS S3 behavior is ground truth; never copy MinIO behavior.
- Never accept-and-ignore: a request selecting an unsupported feature gets `501 NotImplemented`.
- All state lives under the data dir; nothing stored there may contain absolute paths, hostnames or addresses.
- Blob write order: tmp file → verify → fsync → rename → fsync dir → SQLite transaction. Delete order: transaction → unlink.
- No AWS credentials exist yet: every conformance case is `verified = false`.
- Object keys are compared and ordered as raw UTF-8 bytes.
- Limits: key ≤ 1024 bytes; single PUT ≤ 5 GiB; `max-keys` capped at 1000.
- After every task: `cargo +nightly fmt --all` and `cargo clippy --workspace --all-targets -- -D warnings` clean.
- Imports at top of file. Logging through `tracing` with structured fields. No comments that restate code.
- Library crates use `thiserror` enums; `anyhow` only in `crates/bucketd/src/main.rs`.
- Before adding a crate for hashing, checksums, base64 or time, check whether `s3s` already exports it (`s3s::checksum`, `s3s::crypto`, `s3s::dto::Timestamp`).

## Review Focus

1. **Awkward keys** — `a` and `a/b` together, `../x`, a leading `/`, spaces, `+`, `%`, non-ASCII, exactly 1024 bytes: each must round-trip through put/get/list byte-for-byte. → Task 7 `awkward_keys_round_trip`, Task 9 `list_awkward_keys`.
2. **Upload that dies mid-body** — client disconnects or declares a longer `Content-Length`: no object becomes visible, previous object at that key is intact, no tmp file remains. → Task 3 `abandoned_writer_leaves_nothing`, Task 7 `truncated_put_leaves_previous_object`.
3. **Read during overwrite or delete** — a `GetObject` already streaming must finish with the complete old body. → Task 3 `open_reader_survives_overwrite_and_delete`.
4. **Bad data dir** — read-only directory, a second process on the same volume, a database from a newer format: startup fails with a message naming the cause, and nothing is modified. → Task 1 tests.
5. **Page boundaries in listing** — more than 1000 keys, `max-keys=0`, a page ending exactly on a common prefix, `start-after` inside a common prefix. → Task 4 tests.

---

## File Structure

```
Cargo.toml                         workspace, shared dependency versions, lints
rust-toolchain.toml                channel = "1.96" (or newer stable)
.gitignore                         /target, /data
crates/bucketd-store/src/
  lib.rs                           re-exports
  error.rs                         StoreError
  open.rs                          Store::open, layout, lock, format version
  schema.rs                        SQL, FORMAT_VERSION
  db.rs                            writer mutex + reader connections, blocking bridge
  bucket.rs                        bucket CRUD
  blob.rs                          BlobWriter, PendingBlob, paths, GC
  object.rs                        put/get/head/delete, types
  list.rs                          list_objects, cursor tokens
crates/bucketd-s3/
  s3s-ops.txt                      every s3s operation name, one per line
  src/lib.rs                       BucketdS3, re-exports
  src/op_table.rs                  Support, OP_TABLE, lookup
  src/access.rs                    Access (S3Access impl)
  src/auth.rs                      RootAuth (S3Auth impl)
  src/error.rs                     StoreError → S3Error
  src/unsupported.rs               header guards → NotImplemented
  src/bucket_ops.rs                bucket operations
  src/object_ops.rs                object operations
  src/checksum.rs                  checksum select/verify
  src/list_ops.rs                  ListObjectsV2
crates/bucketd/src/
  lib.rs                           re-exports Config, Server
  config.rs                        Config::from_env
  server.rs                        bind/serve, health, request ids
  main.rs                          logging, signals, GC timer
crates/bucketd/tests/restart.rs    process-level restart and lock tests
conformance/
  cases.toml                       case name → ops, verified, deviation
  src/lib.rs                       Target, case(), fresh_bucket(), RawClient
  tests/*.rs                       one file per area
scripts/gen-ops.sh                 regenerates s3s-ops.txt from the s3s source in ~/.cargo
```

---

### Task 1: Workspace and `Store::open`

**Files:**
- Create: `Cargo.toml`, `rust-toolchain.toml`, `.gitignore`, `crates/bucketd-store/{Cargo.toml,src/lib.rs,src/error.rs,src/open.rs,src/schema.rs,src/db.rs}`
- Test: `crates/bucketd-store/tests/open.rs`

**Interfaces — Produces:**

```rust
pub const FORMAT_VERSION: i32 = 1;               // schema.rs, stored in PRAGMA user_version

#[derive(Clone, Debug)]
pub struct StoreOptions { pub fsync: bool, pub gc_grace: std::time::Duration }
impl Default for StoreOptions { /* fsync: true, gc_grace: 1 hour */ }

#[derive(Clone)] pub struct Store { /* Arc<Inner> */ }
impl Store { pub fn open(data_dir: &Path, opts: StoreOptions) -> Result<Store, StoreError>; }

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("data directory {0} is not writable by uid {1}")] NotWritable(PathBuf, u32),
    #[error("data directory is in use by another process")] Locked,
    #[error("data format version {found} is not supported (this build supports {supported})")]
    UnknownFormat { found: i32, supported: i32 },
    #[error("no such bucket")] NoSuchBucket,
    #[error("bucket already exists")] BucketAlreadyExists,
    #[error("bucket not empty")] BucketNotEmpty,
    #[error("no such key")] NoSuchKey,
    #[error("invalid continuation token")] InvalidContinuationToken,
    #[error(transparent)] Io(#[from] std::io::Error),
    #[error(transparent)] Db(#[from] rusqlite::Error),
}
```

Layout created by `open`: `<data>/meta.sqlite`, `<data>/blobs/`, `<data>/tmp/`, `<data>/LOCK`.

- [ ] **Step 1: `git init`, write workspace `Cargo.toml`** with members `crates/*` and `conformance`, `[workspace.dependencies]` pinning `s3s = "=0.17.0"`, and `[workspace.lints.clippy] all = "deny"`. Commit.

- [ ] **Step 2: Write failing tests** in `crates/bucketd-store/tests/open.rs`:

```rust
#[test] fn open_creates_layout() {
    let d = tempfile::tempdir().unwrap();
    Store::open(d.path(), StoreOptions::default()).unwrap();
    for p in ["meta.sqlite", "blobs", "tmp", "LOCK"] { assert!(d.path().join(p).exists(), "{p}"); }
}
#[test] fn second_open_is_locked() {
    let d = tempfile::tempdir().unwrap();
    let _a = Store::open(d.path(), StoreOptions::default()).unwrap();
    assert!(matches!(Store::open(d.path(), StoreOptions::default()), Err(StoreError::Locked)));
}
#[test] fn reopen_after_drop_succeeds() { /* open, drop, open again → Ok */ }
#[test] fn newer_format_is_refused_and_untouched() {
    // open+drop; set PRAGMA user_version = 99 with rusqlite; record file bytes;
    // open → Err(UnknownFormat { found: 99, supported: 1 }); meta.sqlite bytes unchanged
}
#[test] fn read_only_dir_reports_not_writable() {
    // chmod 0o555 on the dir; open → Err(NotWritable(..)); skip when running as root
}
#[test] fn tmp_is_emptied_on_open() { /* create tmp/leftover, drop store, reopen → file gone */ }
```

- [ ] **Step 3: Run** `cargo test -p bucketd-store --test open` → FAIL (unresolved `Store`).

- [ ] **Step 4: Implement.** `open` order: create dirs → writability probe (create+remove a file in `tmp/`) → take exclusive lock on `LOCK` with `File::try_lock` (held for the life of `Inner`) → open SQLite, `journal_mode=WAL`, `synchronous=FULL` when `fsync` else `OFF`, `foreign_keys=ON` → read `user_version`: `0` on a database with no tables → apply schema and set to `FORMAT_VERSION`; equal → continue; anything else → `UnknownFormat` before any write → empty `tmp/`. `db.rs`: one `Mutex<Connection>` writer plus 4 read-only connections; expose `async fn write<T>(&self, f: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static)` and `read` likewise, both via `tokio::task::spawn_blocking`.

Schema (`schema.rs`), all of it now so later plans add columns rather than reshape:

```sql
CREATE TABLE buckets (
  id INTEGER PRIMARY KEY,
  uuid TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL UNIQUE,
  created_ms INTEGER NOT NULL,
  versioning TEXT NOT NULL DEFAULT 'unversioned'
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
  headers TEXT NOT NULL,        -- JSON object: cache-control, content-disposition, content-encoding, content-language, expires
  user_meta TEXT NOT NULL,      -- JSON object
  checksum_algo TEXT,
  checksum_value TEXT,
  PRIMARY KEY (bucket_id, key, seq)
) WITHOUT ROWID;
CREATE UNIQUE INDEX versions_latest ON versions (bucket_id, key) WHERE is_latest = 1;
CREATE TABLE counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
INSERT INTO counters VALUES ('seq', 0);
```

- [ ] **Step 5: Run** `cargo test -p bucketd-store --test open` → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `feat(store): open data dir with lock and format version`.

---

### Task 2: Buckets in the store

**Files:**
- Create: `crates/bucketd-store/src/bucket.rs`
- Test: `crates/bucketd-store/tests/bucket.rs`

**Interfaces — Produces:**

```rust
#[derive(Clone, Debug)]
pub struct Bucket { pub id: i64, pub uuid: String, pub name: String, pub created: std::time::SystemTime }
impl Store {
    pub async fn create_bucket(&self, name: &str) -> Result<Bucket, StoreError>; // BucketAlreadyExists
    pub async fn get_bucket(&self, name: &str) -> Result<Bucket, StoreError>;    // NoSuchBucket
    pub async fn list_buckets(&self) -> Result<Vec<Bucket>, StoreError>;         // ordered by name (bytes)
    pub async fn delete_bucket(&self, name: &str) -> Result<(), StoreError>;     // NoSuchBucket, BucketNotEmpty
}
```

Name validation is not the store's job (Task 6).

- [ ] **Step 1: Failing tests:** `create_then_get`; `create_twice_is_already_exists`; `list_is_sorted_by_name` (create `b`, `a`, `c` → `a,b,c`); `delete_missing_is_no_such_bucket`; `delete_removes_blob_dir` (`blobs/<uuid>/` gone); `buckets_survive_reopen` (create, drop store, reopen, `get_bucket` → same `uuid` and `created`).
- [ ] **Step 2: Run** `cargo test -p bucketd-store --test bucket` → FAIL.
- [ ] **Step 3: Implement.** `uuid` is a v4 UUID; `create_bucket` also creates `blobs/<uuid>/`. `delete_bucket` is `BucketNotEmpty` if any `versions` row exists for the bucket (any version, not only latest); removes the directory after commit. `BucketNotEmpty` gets its own test in Task 3.
- [ ] **Step 4: Run** → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(store): bucket CRUD`.

---

### Task 3: Blobs and objects in the store

**Files:**
- Create: `crates/bucketd-store/src/blob.rs`, `crates/bucketd-store/src/object.rs`
- Test: `crates/bucketd-store/tests/object.rs`

**Interfaces — Produces:**

```rust
pub struct BlobWriter { /* tmp file + md5 state + size */ }
impl BlobWriter {
    pub async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError>;
    pub async fn finish(self) -> Result<PendingBlob, StoreError>; // fsync; file stays in tmp/
}
pub struct PendingBlob { pub size: u64, pub md5: [u8; 16], /* tmp path; Drop removes the file */ }

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ObjectMeta {
    pub content_type: Option<String>,
    pub headers: BTreeMap<String, String>,   // lowercase names
    pub user_meta: BTreeMap<String, String>, // lowercase names without the x-amz-meta- prefix
    pub checksum: Option<(String, String)>,  // (algorithm e.g. "CRC32", base64 value)
}
#[derive(Clone, Debug)]
pub struct ObjectVersion {
    pub key: String, pub version_id: String, pub size: u64,
    pub etag: String,                         // lowercase hex md5, no quotes
    pub last_modified: std::time::SystemTime, // millisecond precision
    pub meta: ObjectMeta,
}
impl Store {
    pub async fn begin_blob(&self) -> Result<BlobWriter, StoreError>;
    pub async fn put_object(&self, bucket: &Bucket, key: &str, blob: PendingBlob, meta: ObjectMeta)
        -> Result<ObjectVersion, StoreError>;
    pub async fn head_object(&self, bucket: &Bucket, key: &str) -> Result<ObjectVersion, StoreError>;
    pub async fn get_object(&self, bucket: &Bucket, key: &str)
        -> Result<(ObjectVersion, tokio::fs::File), StoreError>;
    pub async fn delete_object(&self, bucket: &Bucket, key: &str) -> Result<bool, StoreError>; // true if a row was removed
    pub async fn gc(&self) -> Result<GcReport, StoreError>;
}
#[derive(Debug, Default)] pub struct GcReport { pub tmp_removed: u64, pub blobs_removed: u64 }
```

Blob path: `blobs/<bucket uuid>/<first two hex chars of blob id>/<blob id>`, blob id a v4 UUID in simple (32-hex) form.

- [ ] **Step 1: Failing tests** in `tests/object.rs` (helper `put(store, bucket, key, bytes) -> ObjectVersion`):

```rust
#[tokio::test] async fn put_get_round_trip() {
    // put "k" = b"hello world" → size 11, etag "5eb63bbbe01eeed093cb22bb8f5acdc3", version_id "null"
    // get → same version, file reads b"hello world"
}
#[tokio::test] async fn zero_byte_object() { /* size 0, etag "d41d8cd98f00b204e9800998ecf8427e" */ }
#[tokio::test] async fn overwrite_replaces_and_unlinks_old_blob() {
    // put twice; count regular files under blobs/<uuid>/ == 1; exactly one versions row
}
#[tokio::test] async fn a_and_a_slash_b_coexist() { /* put "a" and "a/b"; both readable */ }
#[tokio::test] async fn delete_then_get_is_no_such_key() { /* delete → true; again → false; blob file gone */ }
#[tokio::test] async fn open_reader_survives_overwrite_and_delete() {
    // get "k" (8 MiB of 0x01) → hold File; put "k" = 0x02s; delete "k"; read File to end → all 0x01, 8 MiB
}
#[tokio::test] async fn abandoned_writer_leaves_nothing() {
    // begin_blob, write 1 MiB, drop writer → tmp/ empty. finish() then drop PendingBlob → tmp/ empty.
}
#[tokio::test] async fn meta_round_trips() { /* content_type, headers, user_meta, checksum equal after reopen */ }
#[tokio::test] async fn non_empty_bucket_cannot_be_deleted() { /* Err(BucketNotEmpty) */ }
#[tokio::test] async fn gc_removes_unreferenced_blobs_past_grace() {
    // gc_grace = 0: drop a stray file into blobs/<uuid>/ab/<id>; gc() → blobs_removed == 1; referenced blob untouched
    // gc_grace = 1h: stray file survives gc()
}
#[tokio::test] async fn last_writer_wins_under_concurrency() {
    // 32 concurrent puts to one key with distinct bodies → final get returns one complete body; one row; one blob file
}
```

- [ ] **Step 2: Run** `cargo test -p bucketd-store --test object` → FAIL.
- [ ] **Step 3: Implement.** `put_object`: rename tmp → final path, fsync parent dir (when `fsync`), then one write transaction: bump `counters.seq`; delete the existing `is_latest` row for the key remembering its `blob_id`; insert the new row with `version_id = 'null'`, `is_latest = 1`. If the transaction fails, unlink the new blob. After commit unlink the old blob. `get_object` opens the blob file inside the read call; if the file is missing because of a racing overwrite, re-read the row once, then `NoSuchKey`. `gc`: remove everything in `tmp/` older than `gc_grace`; remove blob files with no `versions.blob_id` reference whose mtime is older than `gc_grace`.
- [ ] **Step 4: Run** → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(store): blobs and object put/get/head/delete`.

---

### Task 4: Listing in the store

**Files:**
- Create: `crates/bucketd-store/src/list.rs`
- Test: `crates/bucketd-store/tests/list.rs`

**Interfaces — Produces:**

```rust
#[derive(Clone, Debug, Default)]
pub struct ListQuery {
    pub prefix: String,
    pub delimiter: Option<String>,
    pub start_after: Option<String>,
    pub continuation: Option<String>,
    pub max_keys: u32,                // caller has already capped at 1000
}
#[derive(Debug)]
pub struct ListPage {
    pub objects: Vec<ObjectVersion>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_continuation: Option<String>,   // Some iff is_truncated
}
impl Store { pub async fn list_objects(&self, bucket: &Bucket, q: ListQuery) -> Result<ListPage, StoreError>; }
```

Algorithm (the signature does not determine it):

```
cursor = decode(continuation) if present, else start_after bytes, else empty   // exclusive lower bound
loop until max_keys entries emitted (objects + common prefixes counted together):
    row = first latest, non-delete-marker row with key > cursor and key starts with prefix   (ORDER BY key, fetch in batches)
    none → not truncated, stop
    if delimiter is set and it occurs in key[prefix.len()..]:
        cp = key up to and including the first such occurrence
        emit common prefix cp
        cursor = successor(cp)      // cp with its last byte incremented; then use key >= cursor for the next seek
    else:
        emit object; cursor = key
after the loop: is_truncated = another qualifying row exists beyond cursor
next_continuation = "1." + base64url(seek-mode byte + cursor bytes)
```

`successor` is safe because a delimiter's last byte is never `0xFF` in valid UTF-8. `max_keys == 0` → empty page, `is_truncated = false`. A token that fails to decode → `InvalidContinuationToken`. When both `continuation` and `start_after` are given, `continuation` wins.

- [ ] **Step 1: Failing tests:**

```rust
// fixture keys: "a", "a/b", "a/c/d", "b", "c/x", "c/y", "é", "~"
#[tokio::test] async fn flat_list_is_byte_ordered() { /* "a","a/b","a/c/d","b","c/x","c/y","~","é" */ }
#[tokio::test] async fn delimiter_groups() {
    // delimiter "/": objects ["a","b","~","é"], common_prefixes ["a/","c/"]
}
#[tokio::test] async fn prefix_with_delimiter() { /* prefix "a/": objects ["a/b"], common_prefixes ["a/c/"] */ }
#[tokio::test] async fn multi_char_delimiter() { /* delimiter "/c": common_prefixes ["a/c"], objects = the other seven keys */ }
#[tokio::test] async fn max_keys_zero() { /* empty, not truncated, no token */ }
#[tokio::test] async fn pagination_visits_everything_once() {
    // for page size in 1..=9, with and without delimiter: follow tokens; concatenation equals the unpaginated result
}
#[tokio::test] async fn page_ending_on_common_prefix_does_not_repeat_it() {
    // delimiter "/", max_keys 2 → page1: object "a" + prefix "a/"; page2 starts at "b"
}
#[tokio::test] async fn start_after_inside_common_prefix() {
    // delimiter "/", start_after "a/b" → prefixes ["a/","c/"], objects ["b","~","é"]
}
#[tokio::test] async fn two_thousand_five_hundred_keys() { /* max_keys 1000 → pages of 1000, 1000, 500 */ }
#[tokio::test] async fn garbage_token_is_rejected() { /* Err(InvalidContinuationToken) */ }
#[tokio::test] async fn common_prefix_with_many_children_is_one_seek() {
    // 5000 keys under "big/", plus "z"; delimiter "/", max_keys 2 → prefixes ["big/"], objects ["z"], not truncated.
    // Expose a test-only counter of rows fetched by list_objects; assert it is < 10 for this call.
}
```

- [ ] **Step 2: Run** `cargo test -p bucketd-store --test list` → FAIL.
- [ ] **Step 3: Implement** per the algorithm above, reading through the `versions_latest` index.
- [ ] **Step 4: Run** → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(store): ordered listing with delimiter and continuation`.

---

### Task 5: Server skeleton, operation table, conformance harness

**Files:**
- Create: `scripts/gen-ops.sh`, `crates/bucketd-s3/{Cargo.toml,s3s-ops.txt,src/lib.rs,src/op_table.rs,src/access.rs,src/auth.rs,src/error.rs}`, `crates/bucketd/{Cargo.toml,src/lib.rs,src/config.rs,src/server.rs}`, `conformance/{Cargo.toml,cases.toml,src/lib.rs,tests/auth.rs}`
- Test: `crates/bucketd-s3/src/op_table.rs` (unit), `crates/bucketd/src/config.rs` (unit), `conformance/tests/auth.rs`

**Interfaces — Consumes:** `Store`, `StoreError` (Tasks 1–4).

**Interfaces — Produces:**

```rust
// bucketd-s3
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Support { Implemented, Stubbed, NotImplemented }
pub const OP_TABLE: &[(&str, Support)];              // every name in s3s-ops.txt, sorted
pub fn support(op_name: &str) -> Option<Support>;

pub struct BucketdS3 { pub(crate) store: Store, pub(crate) region: String }
impl BucketdS3 { pub fn new(store: Store, region: String) -> Self; }
#[async_trait] impl s3s::S3 for BucketdS3 {}          // methods arrive in Tasks 6–9

pub struct RootAuth { /* access key, secret */ }      // impl s3s::auth::S3Auth; unknown key → InvalidAccessKeyId
impl RootAuth { pub fn new(access_key: String, secret_key: String) -> Self; }

pub struct Access;                                     // impl s3s::access::S3Access
pub fn to_s3_error(e: StoreError) -> s3s::S3Error;

// bucketd
#[derive(Clone, Debug)]
pub struct Config {
    pub root_access_key: String, pub root_secret_key: String,
    pub data_dir: PathBuf,            // BUCKETD_DATA_DIR, default /data
    pub region: String,               // BUCKETD_REGION, default us-east-1
    pub domain: Option<String>,       // BUCKETD_DOMAIN
    pub api_addr: SocketAddr,         // BUCKETD_API_ADDR, default 0.0.0.0:9000
    pub fsync: bool,                  // BUCKETD_FSYNC on|off, default on
}
impl Config { pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError>; }
pub struct Server { /* listener + service */ }
impl Server {
    pub async fn bind(config: Config) -> Result<Server, ServerError>;   // opens the Store
    pub fn local_addr(&self) -> SocketAddr;
    pub fn store(&self) -> Store;
    pub async fn serve(self, shutdown: impl Future<Output = ()> + Send + 'static) -> Result<(), ServerError>;
}

// conformance
pub struct Target {
    pub client: aws_sdk_s3::Client, pub endpoint: String, pub region: String,
    pub access_key: String, pub secret_key: String, pub is_aws: bool,
}
pub async fn case(name: &str) -> Target;      // panics if `name` is absent from cases.toml
impl Target {
    pub async fn fresh_bucket(&self) -> String;          // "bkd-" + 20 lowercase hex chars, already created
    pub async fn destroy_bucket(&self, name: &str);      // empties then deletes; call at end of each test
    pub fn raw(&self) -> RawClient;
}
pub struct RawClient { /* reqwest + aws-sigv4 */ }
impl RawClient {
    pub fn request(&self, method: http::Method, path_and_query: &str) -> RawRequest;
}
impl RawRequest {
    pub fn header(self, name: &str, value: &str) -> Self;
    pub fn body(self, bytes: impl Into<bytes::Bytes>) -> Self;
    pub fn unsigned(self) -> Self;                       // send with no Authorization
    pub fn sign_with(self, access_key: &str, secret_key: &str) -> Self;
    pub fn sign_at(self, time: std::time::SystemTime) -> Self;
    pub async fn send(self) -> RawResponse;              // status, headers, body bytes, error_code() parsed from XML
}
```

`cases.toml` entry shape:

```toml
[unsigned_request_is_denied]
ops = []            # s3s operation names this case exercises
verified = false    # passed against real AWS
# deviation = "id: sentence"   # only when bucketd intentionally differs
```

Target selection: `CONFORMANCE_TARGET=bucketd` (default) starts one in-process `Server` per test binary on `127.0.0.1:0` with a temp data dir, `fsync = false`, keys `bucketdtestkey` / `bucketdtestsecret`, region `us-east-1`, path-style addressing. `CONFORMANCE_TARGET=aws` uses the default AWS credential chain and `AWS_REGION`, and `fresh_bucket` names stay globally unique by the random suffix.

- [ ] **Step 1: Write `scripts/gen-ops.sh`** — locates `s3s-0.17.0/src/s3_trait.rs` under `~/.cargo/registry/src`, extracts every `async fn <name>`, converts to PascalCase, sorts, writes `crates/bucketd-s3/s3s-ops.txt`. Run it; commit the output.

- [ ] **Step 2: Failing unit tests:**

```rust
// op_table.rs
#[test] fn table_covers_exactly_the_s3s_operations() {
    let listed: BTreeSet<&str> = include_str!("../s3s-ops.txt").lines().collect();
    let table: BTreeSet<&str> = OP_TABLE.iter().map(|(n, _)| *n).collect();
    assert_eq!(listed, table);
}
#[test] fn table_is_sorted_and_unique() { /* windows(2) strictly increasing */ }
#[test] fn plan_one_surface() {
    for op in ["CreateBucket","DeleteBucket","HeadBucket","ListBuckets","GetBucketLocation",
               "PutObject","GetObject","HeadObject","DeleteObject","ListObjectsV2"] {
        assert_eq!(support(op), Some(Support::Implemented), "{op}");
    }
    assert_eq!(support("PutBucketLifecycleConfiguration"), Some(Support::NotImplemented));
}
// config.rs
#[test] fn defaults() { /* only the two root keys set → data_dir /data, region us-east-1, api_addr 0.0.0.0:9000, fsync true, domain None */ }
#[test] fn missing_root_key_is_an_error_naming_the_variable() { /* message contains "BUCKETD_ROOT_ACCESS_KEY" */ }
#[test] fn bad_fsync_value_is_an_error() { /* BUCKETD_FSYNC=maybe */ }
```

- [ ] **Step 3: Failing conformance tests** in `conformance/tests/auth.rs` (add each name to `cases.toml`):

```rust
#[tokio::test] async fn health_endpoint() {            // skip when t.is_aws
    // GET /-/health unsigned → 200, body "ok"
}
#[tokio::test] async fn unsigned_request_is_denied() { // GET / unsigned → 403, code "AccessDenied"
}
#[tokio::test] async fn unknown_access_key() {         // sign_with("AKIAUNKNOWN0000000000", "x") → 403 "InvalidAccessKeyId"
}
#[tokio::test] async fn wrong_secret() {               // right key, wrong secret → 403 "SignatureDoesNotMatch"
}
#[tokio::test] async fn skewed_clock() {               // sign_at(now - 20 min) → 403 "RequestTimeTooSkewed"
}
#[tokio::test] async fn unsupported_operation_is_501() { // skip when t.is_aws
    // signed GET /<fresh bucket>?lifecycle → 501 "NotImplemented"
}
#[tokio::test] async fn request_ids_are_present_and_consistent() {
    // signed GET /no-such-bucket-<rand>?location → headers x-amz-request-id and x-amz-id-2 non-empty;
    // <RequestId> in the error XML equals the x-amz-request-id header
}
```

- [ ] **Step 4: Run** `cargo test -p bucketd-s3 -p bucketd --lib && cargo test -p conformance --test auth` → FAIL.

- [ ] **Step 5: Implement.**
  - `OP_TABLE`: the ten operations above are `Implemented`; all others `NotImplemented` (stubs arrive with the plans that own them).
  - `Access::check`: look up `cx.s3_op().name()`; `None` → `InternalError` and `tracing::error!`; `NotImplemented` → `s3_error!(NotImplemented)`; otherwise require `cx.credentials()` else `AccessDenied`. This makes the table the single gate, so an operation cannot be reachable without a table entry.
  - `Server::bind`: `Store::open` → `S3ServiceBuilder::new(BucketdS3)` with `set_auth(RootAuth)`, `set_access(Access)`, and `set_host(SingleDomain::new(domain))` when `domain` is set → wrap in a hyper service that (a) answers `GET /-/health` with `200 ok` before anything else, (b) generates a request id (16 uppercase alphanumerics) and an id-2 (base64 of 32 random bytes), sets both response headers, and makes the request id the `RequestId` of S3 error bodies, (c) opens a `tracing` span carrying `request_id`, method and path.
  - `Server::serve`: accept loop with `hyper_util::server::conn::auto::Builder` and `GracefulShutdown`, as in `s3s-fs`'s `main.rs`.
  - `to_s3_error`: `NoSuchBucket`, `NoSuchKey`, `BucketNotEmpty` map to the same-named S3 codes; `InvalidContinuationToken` → `InvalidArgument`; `Io`/`Db` → `InternalError` (log the source, do not put it in the response).

- [ ] **Step 6: Run** the same commands → PASS. fmt + clippy.
- [ ] **Step 7: Commit** `feat: server skeleton, operation table gate, conformance harness`.

---

### Task 6: Bucket operations

**Files:**
- Create: `crates/bucketd-s3/src/bucket_ops.rs`; modify `crates/bucketd-s3/src/lib.rs`
- Test: `conformance/tests/buckets.rs`, `conformance/cases.toml`

**Interfaces — Consumes:** `Store::{create_bucket,get_bucket,list_buckets,delete_bucket}`, `to_s3_error`, `BucketdS3`.
**Produces:** `s3s::S3` methods `create_bucket`, `delete_bucket`, `head_bucket`, `list_buckets`, `get_bucket_location`.

- [ ] **Step 1: Failing tests** (SDK client unless noted):

```rust
#[tokio::test] async fn create_head_delete() {
    // create → 200 with Location "/<name>"; head → 200 with header x-amz-bucket-region == region; delete → 204; head → 404
}
#[tokio::test] async fn list_buckets_sorted_with_creation_date() { /* three fresh buckets appear in name order; CreationDate within 60 s of now */ }
#[tokio::test] async fn get_location_us_east_1_is_empty() { /* LocationConstraint is None/empty */ }
#[tokio::test] async fn recreate_own_bucket_in_us_east_1_succeeds() { /* second CreateBucket → 200 */ }
#[tokio::test] async fn wrong_location_constraint() {
    // raw PUT /<name> with <LocationConstraint>eu-west-1</LocationConstraint> → 400 "IllegalLocationConstraintException"
}
#[tokio::test] async fn invalid_names() {
    // "ab", "UPPER", "has_underscore", "-lead", "trail-", "a..b", "192.168.0.1", 64 chars → 400 "InvalidBucketName"
}
#[tokio::test] async fn delete_missing_bucket() { /* 404 "NoSuchBucket" */ }
#[tokio::test] async fn head_missing_bucket_has_no_body() { /* raw HEAD → 404, empty body */ }
```

- [ ] **Step 2: Run** `cargo test -p conformance --test buckets` → FAIL.
- [ ] **Step 3: Implement.** Name rules: 3–63 chars, `[a-z0-9.-]`, starts and ends alphanumeric, no `..`, not an IPv4 literal — use `s3s`'s `NameValidation` default if it enforces exactly these, otherwise supply one via `set_validation`. `CreateBucket` on an existing bucket: `200` when region is `us-east-1`, else `409 BucketAlreadyOwnedByYou`. A `LocationConstraint` different from the configured region → `IllegalLocationConstraintException`. `GetBucketLocation`: empty for `us-east-1`, else the region. Reject unsupported `CreateBucket` inputs (ACL/grant headers other than `private`, object-lock enabled, non-default object ownership) with `NotImplemented`.
- [ ] **Step 4: Run** → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(s3): bucket operations`.

---

### Task 7: PutObject, GetObject, HeadObject, DeleteObject

**Files:**
- Create: `crates/bucketd-s3/src/object_ops.rs`, `crates/bucketd-s3/src/unsupported.rs`
- Test: `conformance/tests/objects.rs`, `conformance/tests/get_semantics.rs`, `conformance/cases.toml`

**Interfaces — Consumes:** `Store::{begin_blob,put_object,get_object,head_object,delete_object}`, `ObjectMeta`, `ObjectVersion`.

**Produces:**

```rust
// unsupported.rs — each returns Err(s3_error!(NotImplemented, "<header> is not supported")) naming the header
pub fn check_put_object(input: &PutObjectInput) -> S3Result<()>;
pub fn check_get_object(input: &GetObjectInput) -> S3Result<()>;
pub fn check_head_object(input: &HeadObjectInput) -> S3Result<()>;
pub fn check_delete_object(input: &DeleteObjectInput) -> S3Result<()>;
```

Rejected in this plan (later plans delete entries as features land): SSE of any kind, SSE-C, object-lock mode/retain/legal-hold, ACL and grant headers other than `private`/`bucket-owner-full-control`, `x-amz-tagging`, `x-amz-storage-class` other than `STANDARD`, `x-amz-website-redirect-location`, `If-Match`/`If-None-Match` on `PutObject`, `versionId` on Get/Head/Delete, `partNumber`, `x-amz-mfa`, `x-amz-bypass-governance-retention`, `x-amz-request-payer`.

- [ ] **Step 1: Failing tests, `objects.rs`:**

```rust
#[tokio::test] async fn put_get_head_delete() {
    // put "hello world" → ETag "\"5eb63bbbe01eeed093cb22bb8f5acdc3\""
    // get → body equal, Content-Length 11, same ETag, Last-Modified within 60 s, Accept-Ranges "bytes"
    // head → same headers, no body; delete → 204; get → 404 "NoSuchKey"
}
#[tokio::test] async fn default_content_type() { /* no Content-Type on put → get returns "binary/octet-stream" */ }
#[tokio::test] async fn system_and_user_metadata_round_trip() {
    // Content-Type text/plain, Cache-Control max-age=60, Content-Disposition, Content-Encoding gzip,
    // Content-Language en, Expires, metadata {"Color":"blue"} → get/head return all; metadata key is "color"
}
#[tokio::test] async fn delete_missing_key_is_204() {}
#[tokio::test] async fn get_from_missing_bucket() { /* 404 "NoSuchBucket" */ }
#[tokio::test] async fn head_missing_key_has_no_body() { /* raw HEAD → 404, empty body */ }
#[tokio::test] async fn content_md5_is_checked() {
    // correct → 200; wrong but well-formed → 400 "BadDigest"; "not-base64!" → 400 "InvalidDigest"; no object created in either failure
}
#[tokio::test] async fn awkward_keys_round_trip() {
    // for key in ["a", "a/b", "../x", "/lead", "sp ace", "pl+us", "pct%25", "ünï/çødé", "x".repeat(1024)]:
    //   put distinct body; get returns that body
}
#[tokio::test] async fn key_too_long() { /* 1025 bytes → 400 "KeyTooLongError" */ }
#[tokio::test] async fn zero_byte_object() { /* ETag "\"d41d8cd98f00b204e9800998ecf8427e\"", Content-Length 0 */ }
#[tokio::test] async fn truncated_put_leaves_previous_object() {   // raw TCP
    // put "k" = "old"; open a socket, send signed PUT headers with Content-Length 1048576, send 1000 bytes, close
    // get "k" → "old"
}
#[tokio::test] async fn unsupported_headers_are_501() {             // skip when t.is_aws
    // each of: x-amz-server-side-encryption: aws:kms; x-amz-object-lock-mode: GOVERNANCE; x-amz-tagging: a=b;
    //          x-amz-storage-class: GLACIER; x-amz-acl: public-read  → 501 "NotImplemented"; get → 404
}
#[tokio::test] async fn streaming_chunked_upload() { /* SDK put of 6 MiB via ByteStream from a file → get returns identical bytes */ }
#[tokio::test] async fn presigned_get_and_put() {
    // SDK presign PUT (300 s) → reqwest PUT → 200; presign GET → reqwest GET → body equal
    // raw: same presigned GET with X-Amz-Expires=1, wait 2 s → 403 "AccessDenied"
}
```

- [ ] **Step 2: Failing tests, `get_semantics.rs`** (object = `"hello world"`, 11 bytes):

```rust
#[tokio::test] async fn ranges() {
    // "bytes=0-4"  → 206, body "hello", Content-Range "bytes 0-4/11", Content-Length 5
    // "bytes=6-"   → 206 "world";  "bytes=-5" → 206 "world";  "bytes=0-99" → 206 full, Content-Range "bytes 0-10/11"
    // "bytes=11-"  → 416 "InvalidRange";  "bytes=0-1,3-4" → 200 full body;  "garbage" → 200 full body
    // HEAD with "bytes=0-4" → 206, Content-Length 5
}
#[tokio::test] async fn range_on_empty_object_is_416() {}
#[tokio::test] async fn conditional_reads() {
    // If-Match: etag → 200;            If-Match: "\"nope\"" → 412 "PreconditionFailed"
    // If-None-Match: etag → 304 no body; If-None-Match: "\"nope\"" → 200
    // If-Modified-Since: now+1h → 304; If-Unmodified-Since: now-1h → 412
    // If-Match: etag + If-Unmodified-Since: now-1h → 200
    // If-None-Match: "\"nope\"" + If-Modified-Since: now+1h → 200   (S3 precedence rules)
}
#[tokio::test] async fn response_header_overrides() {
    // signed GET ?response-content-type=text/x&response-content-disposition=attachment → those headers in the response
    // unsigned (anonymous) use is out of scope until Plan 4
}
```

- [ ] **Step 3: Run** `cargo test -p conformance --test objects --test get_semantics` → FAIL.

- [ ] **Step 4: Implement.** `put_object`: guard → `get_bucket` → key length check → stream `input.body` into `BlobWriter` → compare size with declared content length (mismatch → `IncompleteBody`) → verify `Content-MD5` → `Store::put_object`. Response ETag is the hex md5 in double quotes. `get_object`: guard → `Store::get_object` → evaluate conditionals (If-Match, then If-Unmodified-Since unless If-Match was present; If-None-Match, then If-Modified-Since unless If-None-Match was present) → parse range → body is the file wrapped as a `StreamingBlob`, seeked and length-limited for ranges. `head_object` shares the header-building function with `get_object`. Compare `Last-Modified` at second precision.

- [ ] **Step 5: Run** → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `feat(s3): object put/get/head/delete`.

---

### Task 8: Checksums on single PUT

**Files:**
- Create: `crates/bucketd-s3/src/checksum.rs`; modify `crates/bucketd-s3/src/object_ops.rs`
- Test: `conformance/tests/checksums.rs`, `conformance/cases.toml`

**Interfaces — Consumes:** `ObjectMeta.checksum`, `BlobWriter`.

**Produces:**

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Algo { Crc32, Crc32c, Crc64Nvme, Sha1, Sha256 }
impl Algo { pub fn header_name(self) -> &'static str; pub fn s3_name(self) -> &'static str; } // "x-amz-checksum-crc32", "CRC32"
pub struct Hasher { /* one running digest */ }
impl Hasher {
    pub fn new(algo: Algo) -> Self;
    pub fn update(&mut self, chunk: &[u8]);
    pub fn finish_base64(self) -> String;
}
/// Which algorithm the request asks for and the value it claims, from headers or the declared trailer.
pub fn requested(input: &PutObjectInput) -> S3Result<Option<(Algo, Option<String>)>>;
```

- [ ] **Step 1: Failing tests** (body `"hello world"`):

```rust
#[tokio::test] async fn sdk_default_checksum_round_trips() {
    // plain SDK put (sends a CRC32 trailer by default) → 200, response ChecksumCRC32 == "DUoRhQ=="
    // get with checksum_mode(Enabled) → ChecksumCRC32 "DUoRhQ=="; head likewise
    // get without checksum mode → no x-amz-checksum-* headers (raw request)
}
#[tokio::test] async fn each_algorithm() {
    // CRC32C "yZRlqg==", SHA1 "Kq5sNclPz7QV2+lfQIuc6R7oRu0=", SHA256 "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=",
    // CRC64NVME: value computed by the SDK → put with checksum_algorithm(x) → response and later head return the same value
}
#[tokio::test] async fn header_checksum_mismatch() {
    // raw PUT with x-amz-checksum-crc32: "AAAAAA==" → 400 "BadDigest"; get → 404
}
#[tokio::test] async fn trailer_checksum_mismatch() {
    // raw aws-chunked PUT, x-amz-trailer: x-amz-checksum-crc32, trailer value "AAAAAA==" → 400 "BadDigest"; get → 404
}
#[tokio::test] async fn two_checksum_headers_are_rejected() { /* crc32 + sha256 headers → 400 "InvalidRequest" */ }
#[tokio::test] async fn algorithm_header_without_value_is_rejected() {
    // raw PUT with only x-amz-sdk-checksum-algorithm: CRC32 → 400 "InvalidRequest" (S3 requires the matching value)
}
```

- [ ] **Step 2: Run** `cargo test -p conformance --test checksums` → FAIL.
- [ ] **Step 3: Implement.** Feed each body chunk to the `Hasher` alongside the `BlobWriter`. Compare with the claimed value after the body ends (the trailer value is only available then). Store `(s3_name, base64)` in `ObjectMeta.checksum`. Return the checksum header on the `PutObject` response always, and on Get/Head only when `x-amz-checksum-mode: ENABLED` and the request is not a range. Find out first what `s3s` already verifies for trailers and do not verify twice.
- [ ] **Step 4: Run** → PASS; rerun `cargo test -p conformance` (all files) → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(s3): full-object checksums on PutObject`.

---

### Task 9: ListObjectsV2

**Files:**
- Create: `crates/bucketd-s3/src/list_ops.rs`
- Test: `conformance/tests/list_v2.rs`, `conformance/cases.toml`

**Interfaces — Consumes:** `Store::list_objects`, `ListQuery`, `ListPage`.
**Produces:** `s3s::S3::list_objects_v2`.

- [ ] **Step 1: Failing tests** (fixture keys as in Task 4):

```rust
#[tokio::test] async fn response_shape() {
    // Name == bucket; Prefix echoed (empty when absent); MaxKeys 1000; KeyCount 8; IsTruncated false;
    // each entry: Key, quoted ETag, Size, LastModified, StorageClass "STANDARD"; no Owner unless fetch-owner=true
}
#[tokio::test] async fn delimiter_and_prefix() { /* as Task 4; KeyCount counts keys + common prefixes */ }
#[tokio::test] async fn pagination_with_tokens() {
    // max-keys 3 → follow NextContinuationToken; ContinuationToken echoed on later pages; union == all keys, no repeats
}
#[tokio::test] async fn start_after_is_echoed_and_applied() {}
#[tokio::test] async fn max_keys_above_limit_is_capped() { /* max-keys=5000 → MaxKeys 1000 in response */ }
#[tokio::test] async fn max_keys_zero() { /* KeyCount 0, IsTruncated false */ }
#[tokio::test] async fn negative_or_garbage_max_keys() { /* raw ?max-keys=-1 and ?max-keys=x → 400 "InvalidArgument" */ }
#[tokio::test] async fn bad_continuation_token() { /* 400 "InvalidArgument" */ }
#[tokio::test] async fn encoding_type_url() {
    // key "sp ace/ü+" with encoding-type=url → Key "sp%20ace/%C3%BC%2B"; Prefix, Delimiter, StartAfter and CommonPrefixes encoded the same way; EncodingType "url"
}
#[tokio::test] async fn list_awkward_keys() { /* the Task 7 awkward keys all appear, in byte order */ }
#[tokio::test] async fn list_missing_bucket() { /* 404 "NoSuchBucket" */ }
#[tokio::test] async fn fetch_owner() { /* fetch-owner=true → Owner.ID present and equal across entries */ }
```

- [ ] **Step 2: Run** `cargo test -p conformance --test list_v2` → FAIL.
- [ ] **Step 3: Implement.** Cap `max_keys` at 1000 (default 1000). Owner id: a fixed 64-hex-char canonical id constant defined once in `bucketd-s3/src/lib.rs` as `pub const OWNER_ID: &str`. URL encoding follows S3's rule: unreserved characters and `/` stay, everything else percent-encoded uppercase. An empty delimiter is treated as absent.
- [ ] **Step 4: Run** → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(s3): ListObjectsV2`.

---

### Task 10: Binary, restart and volume behavior, coverage check

**Files:**
- Create: `crates/bucketd/src/main.rs`, `crates/bucketd/tests/restart.rs`, `conformance/tests/coverage.rs`, `README.md`
- Modify: `conformance/src/lib.rs` (export the parsed cases), `crates/bucketd-store/src/db.rs` (add `checkpoint`)

**Interfaces — Consumes:** `Config::from_env`, `Server`, `Store::gc`, `OP_TABLE`.
**Produces:** the `bucketd` binary; `impl Store { pub async fn checkpoint(&self) -> Result<(), StoreError>; }`; `pub fn cases() -> BTreeMap<String, CaseInfo>` with `pub struct CaseInfo { pub ops: Vec<String>, pub verified: bool, pub deviation: Option<String> }` in `conformance`.

- [ ] **Step 1: Failing tests, `crates/bucketd/tests/restart.rs`** (spawn `env!("CARGO_BIN_EXE_bucketd")` with env vars, `BUCKETD_API_ADDR=127.0.0.1:<free port>`, wait for `/-/health`):

```rust
#[tokio::test] async fn data_survives_sigterm_restart() {
    // start; create bucket; put 3 objects incl. one 8 MiB; SIGTERM; process exits 0 within 10 s;
    // start again on same dir → list shows 3 keys; bodies, ETags, metadata, Last-Modified identical
}
#[tokio::test] async fn data_survives_sigkill_during_upload() {
    // put "safe"; begin a 64 MiB put of "partial" over a throttled socket; SIGKILL mid-body; restart
    // → "safe" intact, "partial" absent, tmp/ empty after startup
}
#[tokio::test] async fn volume_moves_between_configurations() {
    // start with dir A, region us-east-1, keys K1; put object; stop.
    // move the directory to a new path; start with region eu-west-1 and different root keys K2
    // → K2 can read the object; K1 gets "InvalidAccessKeyId"; GetBucketLocation returns "eu-west-1"
}
#[tokio::test] async fn second_process_on_same_dir_fails_fast() {
    // second instance exits non-zero within 5 s; stderr contains "in use by another process"; first keeps serving
}
#[tokio::test] async fn read_only_data_dir_fails_with_clear_message() { /* stderr contains "not writable"; skip as root */ }
#[tokio::test] async fn missing_root_credentials_fail_with_clear_message() { /* stderr names BUCKETD_ROOT_ACCESS_KEY */ }
```

- [ ] **Step 2: Failing test, `conformance/tests/coverage.rs`:**

```rust
#[test] fn every_implemented_operation_has_a_case() {
    let covered: BTreeSet<String> = conformance::cases().values().flat_map(|c| c.ops.clone()).collect();
    for (op, s) in bucketd_s3::OP_TABLE { if *s == Support::Implemented { assert!(covered.contains(*op), "{op} has no conformance case"); } }
}
#[test] fn cases_reference_only_known_operations() { /* every op named in cases.toml is in OP_TABLE */ }
#[test] fn no_case_is_marked_verified_yet() { /* all verified == false until Plan 7 */ }
```

- [ ] **Step 3: Run** `cargo test -p bucketd --test restart && cargo test -p conformance --test coverage` → FAIL.

- [ ] **Step 4: Implement `main.rs`.** `tracing_subscriber` with `BUCKETD_LOG_FORMAT=text|json` (default text) and `RUST_LOG`-style filtering. `Config::from_env(|k| std::env::var(k).ok())`; on error print the message to stderr and exit `2`. `Server::bind`; print one `info!` line with address, region, data dir. Run `store.gc()` once at start and every hour on a `tokio::time::interval`. Shutdown future resolves on SIGTERM or SIGINT; after `serve` returns, checkpoint the WAL (`PRAGMA wal_checkpoint(TRUNCATE)`, exposed as `Store::checkpoint`) and exit `0`. Startup errors (`Locked`, `NotWritable`, `UnknownFormat`) print their `Display` text and exit `1`.

- [ ] **Step 5: Write `README.md`:** what it is (two sentences), how to run the binary with the environment variables from Task 5, how to run `cargo test --workspace`, how to point the conformance suite at AWS (`CONFORMANCE_TARGET=aws`), a link to the spec, and a "Status" list of implemented operations copied from `OP_TABLE`.

- [ ] **Step 6: Run** `cargo test --workspace` → PASS. fmt + clippy.

- [ ] **Step 7: Manual smoke** with the stock CLI:

```bash
BUCKETD_ROOT_ACCESS_KEY=k BUCKETD_ROOT_SECRET_KEY=s BUCKETD_DATA_DIR=/tmp/bkd BUCKETD_API_ADDR=127.0.0.1:9000 cargo run -p bucketd &
export AWS_ACCESS_KEY_ID=k AWS_SECRET_ACCESS_KEY=s AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://smoke
aws --endpoint-url http://127.0.0.1:9000 s3 cp README.md s3://smoke/readme
aws --endpoint-url http://127.0.0.1:9000 s3 ls s3://smoke
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://smoke/readme - | diff - README.md
```

Expected: `make_bucket: smoke`, an upload line, one listing row for `readme`, empty diff. Small files only — `aws s3 cp` switches to multipart at 8 MiB, which is Plan 2.

- [ ] **Step 8: Commit** `feat: bucketd binary, restart safety, operation coverage check`.
