# Mucket Plan 2 — Multipart, Checksums, Conditionals, Copy, Listing, Tagging, Storage Classes

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build step 2 of spec §13: multipart uploads stored as part-blob manifests, composite and full-object checksums, conditional writes, `CopyObject`/`UploadPartCopy`, `ListObjects` v1 and listing edge cases, `DeleteObjects`, object and bucket tagging, and faked storage classes — every one pinned by a conformance case.

**Architecture:** `mucket-store` gains `uploads`/`parts` tables for in-progress uploads and a `version_parts` manifest for completed multipart objects; part blobs are never concatenated, `Complete` moves ownership of part blobs from `parts` rows to `version_parts` rows in one transaction, and reads walk the manifest through an `ObjectReader` that pins the version so a concurrent delete defers its unlinks. `mucket-s3` adds handlers per operation group and flips 18 operations in `OP_TABLE` to `Implemented`. Checksum combination for full-object multipart CRCs uses `crc-fast`'s `checksum_combine`, already in the lock file through `s3s`.

**Tech Stack:** as Plan 1 (Rust ≥ 1.96, `s3s` 0.17.0, `rusqlite`, `tokio`, `aws-sdk-s3` in tests) plus direct dependencies `crc-fast = "=1.10.0"` (mucket-s3), `bytes`, `futures-util`, `tokio-util` (mucket-store), `md-5` (conformance dev-dependency).

**Spec:** `docs/superpowers/specs/2026-11-27-mucket-design.md` — read §5, §7 and §12 first. This plan implements §13 step 2. Plan 1 (`docs/superpowers/plans/2026-11-27-mucket-01-core.md`) shows the conventions; the code on `main` is the truth where they differ.

**Later plans (not in scope):** 3 versioning (`versionId` anywhere stays `501`) · 4 IAM/STS/policy/BPA, per-key `AccessDenied` in `DeleteObjects` · 5 CORS/POST/website (`x-amz-website-redirect-location` stays `501`) · 6 Docker/bootstrap/`DEVIATIONS.md` · 7 AWS verification.

## Global Constraints

- Real AWS S3 behavior is ground truth; never copy MinIO behavior.
- Never accept-and-ignore: an input that is not implemented answers `501 NotImplemented` through `crate::unsupported` (`reject(present, header)`) or the `OP_TABLE` gate in `access.rs`. Implementing a feature removes its `501`, edits its `*-unsupported*` deviation sentence in `conformance/cases.toml` **and** the identical line in `README.md` in the same commit (`readme_lists_every_deviation` in `conformance/tests/coverage.rs` compares `- \`id\`: sentence\n` byte for byte).
- Every behavior is pinned by a case in `conformance/cases.toml` (`ops = [...]`, `verified = false`) with a test in `conformance/tests/` that runs against in-process Mucket and, unchanged, against AWS (`CONFORMANCE_TARGET=aws`). A known difference from S3: an AWS-only case (`if !t.is_aws { return; }`) asserting S3's behavior + a `<name>_current_behavior` case (`if t.is_aws { return; }`) asserting Mucket's, both carrying the same `deviation = "id: sentence"`. A Mucket-only `501` case carries a deviation too.
- Every op flipped to `Support::Implemented` in `crates/mucket-s3/src/op_table.rs` is added to the `plan_two_surface` unit test there, appears in some case's `ops` (`every_implemented_operation_has_a_case`), and is added to the README "Status" list (alphabetical).
- Schema: `FORMAT_VERSION` stays `1` (pre-release; spec §7 "Format stability"). Edit `SCHEMA` in `crates/mucket-store/src/schema.rs` in place; Task 1's schema-id guard makes a data dir created by an older build refuse to start with `StoreError::StaleSchema` instead of failing at the first query.
- Blob write order: tmp file → verify → fsync → rename → fsync dir → SQLite transaction. Delete/overwrite order: transaction → unlink. A crash leaves an orphan blob, never a row pointing at nothing.
- `referenced_blob_ids` in `crates/mucket-store/src/blob.rs` is the single GC reference query; every table that owns blob ids (`versions.blob_id`, `parts.blob_id`, `version_parts.blob_id`) is consulted there, each through an index on its `blob_id`.
- Memory: no code path buffers a whole object or a whole part; bodies stream through `BlobWriter` and 64 KiB read chunks (`READ_CHUNK` in `object_ops.rs`). XML request bodies are bounded by `S3Config::xml_max_body_size` (20 MiB). Container target 256 MiB (`docs/sizing.md`).
- S3 limits (verbatim): key ≤ 1024 bytes; single PUT and each part ≤ 5 GiB (enforced by s3s `put_object_max_size`, `s3s-0.17.0/src/ops/mod.rs:323-334` → `EntityTooLarge`); part numbers 1–10,000; every part except the last ≥ 5 MiB (5,242,880 bytes); object ≤ 5 TiB; copy source ≤ 5 GiB (5,368,709,120 bytes); `max-keys`, `max-parts`, `max-uploads` capped at 1000; `DeleteObjects` ≤ 1000 keys; object tags ≤ 10, bucket tags ≤ 50, tag key ≤ 128 Unicode chars, tag value ≤ 256.
- Test buckets come from `Target::fresh_bucket()` (`mucket-` + 20 hex chars) and are removed with `destroy_bucket` at the end of the test, before assertions.
- After every task: `cargo +nightly fmt --all`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` clean. Do not run `scripts/bench.sh`, `scripts/spec-probe.sh` or Docker.
- Imports at top of file; no comments restating code; `tracing` with structured fields; `thiserror` in libraries.
- Commit messages follow `git log`: `feat(store): …`, `feat(s3): …`, `test(conformance): …`, `docs: …`.
- TDD per task: the failing conformance (or store) test is written and run red first.

## Review Focus

1. **SDK/CLI default multipart flow** — `CreateMultipartUpload` without a checksum algorithm, each `UploadPart` with the SDK's default CRC32 trailer, `CompletedPart`s carrying only ETag and number: must complete and read back byte-exact. → Task 6 `sdk_default_upload_part_checksum`, Task 13 `three_part_8_mib_upload_round_trips`.
2. **Retried Complete** — the client loses the 200 and retries the same `CompleteMultipartUpload`: S3 answers 200 with the same ETag, the object is unchanged. → Task 7 `complete_is_idempotent_for_retries`.
3. **Read of a multipart object during overwrite or delete** — a GET already streaming must finish with the old bytes; the part blobs are freed afterwards. → Task 7 store test `multipart_reader_survives_overwrite_and_delete`.
4. **Part upload that dies mid-body, or a retried part number** — the previously uploaded part with that number stays listable and intact; no tmp file remains; a complete re-upload replaces it and its old blob is unlinked. → Task 6 `truncated_upload_part_keeps_previous_part`, store `reupload_replaces_and_unlinks_old_part`.
5. **Ranges across part boundaries** — a range starting on the last byte of one part and ending on the first byte of the next, suffix ranges spanning parts, whole-object reads: byte-exact. → Task 7 store `ranges_across_parts_are_exact`, conformance `ranged_get_across_parts`.

---

## Multipart storage design

- **Parts:** each `UploadPart`/`UploadPartCopy` body is its own immutable blob, written with the Plan 1 order (tmp → fsync → rename into `blobs/<bucket-uuid>/<hh>/<blob-id>` → dir fsync → transaction inserting/replacing the `parts` row; a replaced part's blob is unlinked after commit).
- **Complete:** one write transaction checks the listed parts' ETags against `parts`, applies the write condition, removes the previous latest version, inserts the `versions` row (`parts_count = N`, `blob_id = NULL`) and one `version_parts` row per listed part (`offset` = cumulative start), deletes the `uploads` row (cascading `parts`). No bytes move; unlisted parts' blobs and the old version's blobs are unlinked after commit. Complete of a 125-part upload is ~125 row inserts — milliseconds, so no keep-alive body is needed.
- **Reads:** `get_object` reads the version row and its full manifest in one snapshot, registers a pin on the version's `seq` in an in-memory `ReadPins` table, re-checks the row still exists (else retries, like the existing single-blob retry loop), and streams parts by opening each part file lazily. Deletes/overwrites, after commit, unlink a version's blobs only if no pin holds its `seq`; otherwise the unlink is deferred to the last pin's drop. Crash while deferred → orphan → GC. Single-blob objects keep the Plan 1 open-fd behavior.
- **Abandoned uploads:** kept until `AbortMultipartUpload` or `DeleteBucket` (S3's default without a lifecycle rule; lifecycle is a non-goal). They survive restarts (rows + blobs in the data dir). GC never touches blobs referenced by `parts`.

---

## File Structure

```
crates/mucket-store/src/
  schema.rs        + storage_class, tags, checksum_type, parts_count, upload_id on versions; tags on buckets;
                     uploads, parts, version_parts tables; schema_id()
  open.rs          schema-id guard (PRAGMA application_id)
  object.rs        StoredChecksum/ChecksumKind, WriteCondition, put_object_if, tags, delete_objects, remove_latest
  multipart.rs     (new) create/upload_part/abort/list_parts/complete/completed_version/list_uploads/object_parts
  reader.rs        (new) ObjectReader, ReadPins
  blob.rs          referenced_blob_ids over three tables
  bucket.rs        bucket tags; delete_bucket discards uploads
  list.rs          start-after equal to a common prefix skips it
crates/mucket-s3/src/
  storage_class.rs (new) valid classes, mapping
  tagging.rs       (new) tag parsing/validation, object and bucket tagging handlers
  multipart_ops.rs (new) multipart handlers
  copy_ops.rs      (new) CopyObject, UploadPartCopy, copy-source helpers
  attributes.rs    (new) GetObjectAttributes
  checksum.rs      HeaderChecksums, BodyDigest, combine, composite
  object_ops.rs    conditional PUT, tagging/storage class on PUT, partNumber, DeleteObjects, reader streaming
  object_headers.rs storage class, tag count, parts count, checksum type in Get/Head output
  list_ops.rs      ListObjects (v1)
  unsupported.rs   check_* for every new operation
crates/mucket/src/server.rs   XML-body digest gate (PUT ?tagging, POST ?delete)
conformance/tests/  storage_class.rs, conditional_writes.rs, tagging.rs, delete_objects.rs, list_v1.rs,
                    multipart.rs, multipart_checksums.rs, attributes.rs, copy.rs (+ list_v2.rs additions)
crates/mucket-store/tests/  multipart.rs, reader.rs (+ open.rs, list.rs, object.rs additions)
```

---

### Task 1: Storage classes and object-metadata groundwork

**Files:**
- Create: `crates/mucket-s3/src/storage_class.rs`, `conformance/tests/storage_class.rs`
- Modify: `crates/mucket-store/src/{schema.rs,open.rs,error.rs,object.rs,list.rs,lib.rs}`, `crates/mucket-s3/src/{object_ops.rs,object_headers.rs,list_ops.rs,checksum.rs,unsupported.rs,error.rs}`, `conformance/tests/objects.rs` (`unsupported_headers_are_501`), `conformance/cases.toml`, `README.md`
- Test: `crates/mucket-store/tests/open.rs`, `crates/mucket-store/tests/object.rs`, `conformance/tests/storage_class.rs`

**Interfaces:**
- Consumes: `ObjectMeta`, `COLUMNS`/`from_row` (`object.rs`), `KEY_COLUMN` (`list.rs`), `set_output_checksum!`.
- Produces:

```rust
// mucket-store
pub(crate) fn schema_id() -> i32;            // first 4 bytes (big-endian) of md5(SCHEMA), stored in PRAGMA application_id
StoreError::StaleSchema                      // #[error("data directory was created by an older pre-release build with a different schema; remove it and start empty")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChecksumKind { FullObject, Composite }
impl ChecksumKind { pub fn as_str(self) -> &'static str; /* "FULL_OBJECT" | "COMPOSITE" */ pub fn parse(s: &str) -> Option<Self>; }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredChecksum { pub algo: String, pub value: String, pub kind: ChecksumKind }
pub struct ObjectMeta {                      // existing fields kept, plus / changed:
    pub checksum: Option<StoredChecksum>,    // was Option<(String, String)>
    pub storage_class: Option<String>,       // None = STANDARD
}
pub(crate) const COLUMN_COUNT: usize;        // number of columns in COLUMNS; list.rs uses it as KEY_COLUMN
// mucket-s3 storage_class.rs
pub(crate) const STORAGE_CLASSES: [&str; 8] = ["STANDARD", "REDUCED_REDUNDANCY", "STANDARD_IA",
    "ONEZONE_IA", "INTELLIGENT_TIERING", "GLACIER", "DEEP_ARCHIVE", "GLACIER_IR"];
pub(crate) fn stored_storage_class(requested: Option<&StorageClass>) -> S3Result<Option<String>>; // STANDARD/None → None; not in the list → InvalidStorageClass
pub(crate) fn listed_storage_class(stored: Option<&str>) -> ObjectStorageClass;                  // None → STANDARD
// checksum.rs: set_output_checksum!($out, $algo, $value, $kind) — sets checksum_type from $kind
```

Schema additions (columns on `versions`): `storage_class TEXT`, `checksum_type TEXT` (NULL ⇔ `checksum_algo` NULL).

- [ ] **Step 1: Failing store tests.** `open.rs`: `fresh_store_records_schema_id` (after open, `PRAGMA application_id` read with rusqlite equals the value a second open accepts); `stale_schema_is_refused_and_untouched` (open, drop, set `PRAGMA application_id = 0`, record bytes; open → `Err(StaleSchema)`; bytes unchanged). `object.rs`: extend `meta_round_trips` with `storage_class: Some("GLACIER")` and `checksum: Some(StoredChecksum { algo: "CRC32", value: "DUoRhQ==", kind: ChecksumKind::FullObject })`.

- [ ] **Step 2: Failing conformance tests** (`storage_class.rs`, add each to `cases.toml` with `ops`):

```rust
#[tokio::test] async fn storage_class_round_trips() {          // ops PutObject, GetObject, HeadObject, ListObjectsV2
    // for each of STORAGE_CLASSES: SDK put key=<class> with storage_class(<class>)
    // raw HEAD and GET: STANDARD → no x-amz-storage-class header; others → header == class
    // ListObjectsV2: every entry's StorageClass == its class ("STANDARD" for STANDARD)
}
#[tokio::test] async fn invalid_storage_class() {               // ops PutObject, HeadObject
    // raw PUT with x-amz-storage-class in ["FOO", "standard", "OUTPOSTS", "EXPRESS_ONEZONE", "SNOW"]
    //   → 400 "InvalidStorageClass"; HEAD → 404
}
#[tokio::test] async fn archive_class_read_is_invalid_object_state() {   // AWS only; ops PutObject, GetObject, HeadObject
    // GLACIER and DEEP_ARCHIVE: GET → 403 "InvalidObjectState"; HEAD → 200 with x-amz-storage-class
    // GLACIER_IR: GET → 200
}
#[tokio::test] async fn archive_class_read_current_behavior() {          // Mucket only; ops GetObject, RestoreObject
    // GLACIER and DEEP_ARCHIVE: GET → 200, body equal; raw POST /<b>/<k>?restore → 501 "NotImplemented"
}
```

Deviation on the last two: `storage-class-archive-readable: Mucket stores storage classes as labels only; GLACIER and DEEP_ARCHIVE objects stay immediately readable, there is no InvalidObjectState and RestoreObject answers 501 NotImplemented; S3 requires a restore first`.

- [ ] **Step 3: Run** `cargo test -p mucket-store --test open --test object && cargo test -p conformance --test storage_class` → FAIL.

- [ ] **Step 4: Implement.** `open.rs` `init_db`: fresh DB → apply `SCHEMA`, set `user_version = FORMAT_VERSION` and `application_id = schema_id()` in the same transaction; existing DB with `user_version == FORMAT_VERSION` but `application_id != schema_id()` → `StaleSchema` before any write. Replace `ObjectMeta.checksum` with `Option<StoredChecksum>` everywhere (single PUT stores `kind: FullObject`); `set_output_checksum!` gains `$kind`; `list_ops::list_object` reads `ChecksumType` from the stored kind. `put_object`: `stored_storage_class(input.storage_class.as_ref())?` before reading the body; remove the storage-class `reject` from `check_put_object`. `ObjectHeaders` carries `storage_class: Option<String>` → `storage_class` on Get/Head output only when `Some`. List entries use `listed_storage_class`. `to_s3_error`: `StaleSchema` joins the `InternalError` arm. Remove `("x-amz-storage-class", "GLACIER")` from `unsupported_headers_are_501`.

- [ ] **Step 5: Run** the Step 3 commands → PASS; `cargo test --workspace` → PASS. fmt + clippy.

- [ ] **Step 6: Docs.** In `cases.toml` and `README.md` remove `non-STANDARD storage-class, ` from the `unsupported-object-headers` sentence; add the `storage-class-archive-readable` line to README. README "Running": one sentence that a data directory created before this change is refused with the stale-schema message and must be emptied.

- [ ] **Step 7: Commit** `feat: storage classes as labels; schema-id guard`.

---

### Task 2: Conditional writes on PutObject

**Files:**
- Create: `conformance/tests/conditional_writes.rs`
- Modify: `crates/mucket-store/src/{object.rs,error.rs,lib.rs}`, `crates/mucket-s3/src/{object_ops.rs,object_headers.rs,unsupported.rs,error.rs}`, `conformance/cases.toml`, `README.md`
- Test: `crates/mucket-store/tests/object.rs`, `conformance/tests/conditional_writes.rs`

**Interfaces:**
- Consumes: `Store::put_object` internals, `PendingBlob`.
- Produces:

```rust
// mucket-store
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteCondition { Always, IfAbsent, IfMatch(String) }   // IfMatch: unquoted ETag, or "*" = any existing object
impl Store {
    pub async fn put_object_if(&self, bucket: &Bucket, key: &str, blob: PendingBlob, meta: ObjectMeta,
        cond: WriteCondition) -> Result<ObjectVersion, StoreError>;   // put_object = put_object_if(.., Always)
}
StoreError::PreconditionFailed            // → 412 PreconditionFailed; IfMatch on a missing key → NoSuchKey
// mucket-s3 object_headers.rs
pub(crate) fn write_condition(if_match: Option<&ETagCondition>, if_none_match: Option<&ETagCondition>)
    -> S3Result<WriteCondition>;
```

`write_condition` rules: none → `Always`; `If-None-Match: *` → `IfAbsent`; `If-None-Match: <etag>` → `NotImplemented` (S3 supports only `*`); `If-Match: <etag>` → `IfMatch(value)`; `If-Match: *` → `IfMatch("*")`; both headers → `NotImplemented`.

- [ ] **Step 1: Failing store test** `failed_condition_unlinks_blob`: put `k`; `put_object_if(IfAbsent)` → `Err(PreconditionFailed)`; one regular file under the bucket dir, `tmp/` empty, old body intact. `if_match_on_missing_key`: `IfMatch("x")` on absent key → `Err(NoSuchKey)`, no files.

- [ ] **Step 2: Failing conformance tests** (ops `PutObject`, `GetObject`):

```rust
#[tokio::test] async fn put_if_none_match_star() {
    // absent → 200; second PUT If-None-Match: * → 412 "PreconditionFailed"; GET returns the first body
}
#[tokio::test] async fn put_if_match() {
    // If-Match: <quoted etag> → 200; If-Match: "\"0123\"" → 412; If-Match on a missing key → 404 "NoSuchKey"
}
#[tokio::test] async fn put_if_none_match_etag_is_501() {          // S3 itself answers 501 here
    // If-None-Match: "\"abc\"" → 501 "NotImplemented"; HEAD → 404
}
#[tokio::test] async fn concurrent_if_none_match_has_one_winner() {
    // 16 concurrent raw PUTs of distinct bodies with If-None-Match: * → exactly one 200;
    // every other status is 412 (Mucket) or 412/409 (AWS: ConditionalRequestConflict); GET returns the winner's body
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-store --test object && cargo test -p conformance --test conditional_writes` → FAIL.
- [ ] **Step 4: Implement.** Evaluate the condition inside the existing write transaction in `put_object` after `ensure_bucket` and before the `DELETE … RETURNING`; on failure the transaction rolls back and the new blob is unlinked by the existing error path. Remove the `If-Match`/`If-None-Match` rejects from `check_put_object`.
- [ ] **Step 5: Run** → PASS; workspace tests → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** `unsupported-object-headers` (cases.toml + README): replace `x-amz-write-offset-bytes headers and If-Match or If-None-Match on PutObject` with `x-amz-write-offset-bytes headers on PutObject`.
- [ ] **Step 7: Commit** `feat: conditional writes on PutObject`.

---

### Task 3: Object and bucket tagging, XML-body digest gate

**Files:**
- Create: `crates/mucket-s3/src/tagging.rs`, `conformance/tests/tagging.rs`
- Modify: `crates/mucket-store/src/{schema.rs,object.rs,bucket.rs}`, `crates/mucket-s3/src/{lib.rs,op_table.rs,checksum.rs,object_ops.rs,object_headers.rs,unsupported.rs}`, `crates/mucket/src/server.rs`, `conformance/tests/objects.rs`, `conformance/cases.toml`, `README.md`
- Test: `crates/mucket-store/tests/object.rs`, `crates/mucket-store/tests/bucket.rs`, `conformance/tests/tagging.rs`, unit tests in `tagging.rs`

**Interfaces:**
- Consumes: `put_object_if`, `ObjectHeaders`, `Algo`, `Hasher`.
- Produces:

```rust
// mucket-store — versions.tags TEXT NOT NULL DEFAULT '{}' (JSON object); buckets.tags TEXT (NULL = no tag set)
pub struct ObjectMeta { /* … */ pub tags: BTreeMap<String, String> }
impl Store {
    pub async fn set_object_tags(&self, bucket: &Bucket, key: &str, tags: BTreeMap<String, String>)
        -> Result<(), StoreError>;                                     // NoSuchKey; ETag and last_modified unchanged
    pub async fn bucket_tags(&self, bucket: &Bucket) -> Result<Option<BTreeMap<String, String>>, StoreError>;
    pub async fn set_bucket_tags(&self, bucket: &Bucket, tags: Option<BTreeMap<String, String>>)
        -> Result<(), StoreError>;
}
// mucket-s3 tagging.rs
pub(crate) const MAX_OBJECT_TAGS: usize = 10;
pub(crate) const MAX_BUCKET_TAGS: usize = 50;
pub(crate) fn parse_tagging_header(value: &str) -> S3Result<BTreeMap<String, String>>;   // x-amz-tagging, URL-query encoded
pub(crate) fn validate_tags(pairs: Vec<(String, String)>, max: usize) -> S3Result<BTreeMap<String, String>>;
pub(crate) fn tag_set(tags: &BTreeMap<String, String>) -> TagSet;
// mucket-s3 checksum.rs (pub: used by crates/mucket)
#[derive(Clone, Debug)]
pub struct BodyDigest { pub md5: [u8; 16], pub checksum: Option<(Algo, String)> }   // checksum of the algorithm the headers name
pub fn digest_body(headers: &HeaderMap, body: &[u8]) -> BodyDigest;
pub(crate) fn verify_body_digest(headers: &HeaderMap, digest: Option<&BodyDigest>, required: bool) -> S3Result<()>;
// crates/mucket/src/server.rs
const XML_BODY_LIMIT: usize = 20 * 1024 * 1024;   // also set as S3Config::xml_max_body_size in s3_config()
fn needs_body_digest(method: &Method, uri: &Uri) -> bool;   // PUT with query key `tagging`, POST with query key `delete`
```

Validation rules (`validate_tags`): more than `max` → `400 BadRequest` "Object tags cannot be greater than 10" (bucket: "Bucket tag count cannot be greater than 50"); key empty or > 128 chars, value > 256 chars, a character outside Unicode letters, digits, whitespace and `_ . : / = + - @`, a key starting with `aws:`, or a duplicate key → `400 InvalidTag`. `parse_tagging_header`: `k=v` pairs split on `&`, percent-decoded with `+` as space, `k` without `=` has value `""`, undecodable or duplicate → `400 InvalidArgument` "The header 'x-amz-tagging' shall be encoded as UTF-8 then URLEncoded URL query parameters without tag name duplicates.".

Digest gate: s3s does not check `Content-MD5` on XML bodies and drops the raw bytes after parsing, but it forwards HTTP request extensions into `S3Request::extensions` (`s3s-0.17.0/src/ops/mod.rs:102`). So `HttpService::call` reads the body of a `needs_body_digest` request (more than `XML_BODY_LIMIT` → hand-built `400 MaxMessageLengthExceeded`, like `post_object_not_implemented`), inserts `digest_body(..)` into the request extensions and passes `Body::from(bytes)` on. Handlers call `verify_body_digest`: `Content-MD5` present → must match (malformed → `InvalidDigest`, mismatch → `BadDigest`); an `x-amz-checksum-*` header present → must match (`BadDigest`); `required` and neither present → `400 InvalidRequest` "Missing required header for this request: Content-MD5". `required` is true for `PutBucketTagging` and `DeleteObjects`.

- [ ] **Step 1: Failing unit tests** in `tagging.rs`: `parses_header` (`"a=1&b=x%20y&c"` → `{a:1, b:"x y", c:""}`), `rejects_duplicate_header_keys`, `limits` (10 ok / 11 BadRequest; 128-char key and 256-char value ok, 129/257 InvalidTag; `"ключ"` ok; `"a*b"` InvalidTag; `"aws:x"` InvalidTag; duplicate InvalidTag). Store: `set_object_tags_keeps_etag_and_last_modified`, `tags_round_trip_and_survive_reopen`, `bucket_tags_round_trip`.

- [ ] **Step 2: Failing conformance tests** (`tagging.rs`):

```rust
#[tokio::test] async fn put_get_delete_object_tagging() {   // ops PutObjectTagging, GetObjectTagging, DeleteObjectTagging, GetObject, HeadObject
    // put object; PutObjectTagging {a:1,b:2} → 200; GetObjectTagging → {a:1,b:2} (compare as sets)
    // raw GET → x-amz-tagging-count "2"; raw HEAD → no x-amz-tagging-count; ETag and Last-Modified unchanged
    // DeleteObjectTagging → 204; GetObjectTagging → empty TagSet; raw GET → no x-amz-tagging-count
}
#[tokio::test] async fn tagging_header_on_put() {          // ops PutObject, GetObjectTagging
    // PUT with x-amz-tagging "a=1&b=x%20y" → tags {a:"1", b:"x y"}; overwrite without the header → empty TagSet
    // x-amz-tagging with 11 pairs → 400 "BadRequest"; "a=1&a=2" → 400 "InvalidArgument"
}
#[tokio::test] async fn object_tag_limits() {              // ops PutObjectTagging
    // 11 tags → 400 "BadRequest"; key of 129 chars, value of 257, key "aws:x", duplicate keys, key "a*b" → 400 "InvalidTag"
    // key of exactly 128 and value of exactly 256 → 200
}
#[tokio::test] async fn object_tagging_missing_key() {     // GetObjectTagging/PutObjectTagging → 404 "NoSuchKey"
}
#[tokio::test] async fn object_tagging_bad_content_md5() { // raw PUT ?tagging with a wrong Content-MD5 → 400 "BadDigest"
}
#[tokio::test] async fn put_get_delete_bucket_tagging() {  // ops PutBucketTagging, GetBucketTagging, DeleteBucketTagging
    // fresh bucket: GetBucketTagging → 404 "NoSuchTagSet"; Put 2 tags → 204; Get → both; 51 tags → 400 "BadRequest"
    // Delete → 204; Get → 404 "NoSuchTagSet"
}
#[tokio::test] async fn bucket_tagging_requires_content_md5() {
    // raw PUT /<b>?tagging, valid XML, no Content-MD5 and no x-amz-checksum-* → 400 "InvalidRequest"; wrong Content-MD5 → 400 "BadDigest"
}
#[tokio::test] async fn tagging_unsupported_inputs_are_501() {   // Mucket only
    // ?tagging&versionId=null on GET/PUT/DELETE object tagging, x-amz-request-payer, x-amz-expected-bucket-owner → 501
}
```

Deviation: `tagging-unsupported-inputs: Mucket answers 501 NotImplemented for versionId and x-amz-request-payer on object tagging operations and x-amz-expected-bucket-owner on all tagging operations; AWS applies them`.

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib && cargo test -p mucket-store && cargo test -p conformance --test tagging` → FAIL.
- [ ] **Step 4: Implement.** Flip `GetObjectTagging`, `PutObjectTagging`, `DeleteObjectTagging`, `GetBucketTagging`, `PutBucketTagging`, `DeleteBucketTagging`; add them to `plan_two_surface`. `PutBucketTagging` responds `S3Response { status: Some(StatusCode::NO_CONTENT), .. }` (s3s serializes 200 by default, `s3s-0.17.0/src/ops/generated/put_bucket_tagging.rs`). `put_object` parses `x-amz-tagging` into `meta.tags`; remove its `reject`. Get output sets `tag_count` when non-zero; Head never. Add `check_*_tagging` guards to `unsupported.rs`. Remove `("x-amz-tagging", "a=b")` from `unsupported_headers_are_501`.
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** Remove `tagging, ` from the `unsupported-object-headers` sentence (cases.toml + README); add the `tagging-unsupported-inputs` line; Status list.
- [ ] **Step 7: Commit** `feat: object and bucket tagging`.

---

### Task 4: DeleteObjects

**Files:**
- Create: `conformance/tests/delete_objects.rs`
- Modify: `crates/mucket-store/src/object.rs`, `crates/mucket-s3/src/{lib.rs,op_table.rs,object_ops.rs,unsupported.rs}`, `conformance/cases.toml`, `README.md`
- Test: `crates/mucket-store/tests/object.rs`, `conformance/tests/delete_objects.rs`

**Interfaces:**
- Consumes: `verify_body_digest`, `BodyDigest` (Task 3).
- Produces: `impl Store { pub async fn delete_objects(&self, bucket: &Bucket, keys: Vec<String>) -> Result<Vec<bool>, StoreError>; }` — one write transaction, result `i` is whether key `i` had a row; blobs unlinked after commit.

- [ ] **Step 1: Failing store test** `delete_objects_one_transaction`: put `a`, `b`; `delete_objects(["a","b","missing","a"])` → `[true, true, false, false]`; no files left.

- [ ] **Step 2: Failing conformance tests** (ops `DeleteObjects`, plus `PutObject`/`HeadObject` where used):

```rust
#[tokio::test] async fn delete_objects_reports_each_key() {
    // put a, b; delete [a, b, missing] → Deleted keys {a, b, missing}, no Errors; HEAD a, b → 404
}
#[tokio::test] async fn quiet_mode_reports_only_errors() { /* quiet=true → Deleted empty, Errors empty */ }
#[tokio::test] async fn more_than_1000_keys_is_malformed_xml() { /* 1001 keys → 400 "MalformedXML" */ }
#[tokio::test] async fn empty_delete_is_malformed_xml() { /* raw <Delete></Delete> with Content-MD5 → 400 "MalformedXML" */ }
#[tokio::test] async fn delete_objects_requires_content_md5() {
    // raw POST ?delete without digest headers → 400 "InvalidRequest"; wrong Content-MD5 → 400 "BadDigest"; nothing deleted
}
#[tokio::test] async fn delete_objects_awkward_keys() {
    // keys "a&b", "<x>", "sp ace", "ünï", "x".repeat(1024) → all reported Deleted and gone
}
#[tokio::test] async fn delete_objects_unsupported_inputs_are_501() {   // Mucket only
    // an <Object> with <VersionId>, <ETag>, <LastModifiedTime> or <Size>; x-amz-mfa; x-amz-bypass-governance-retention;
    // x-amz-request-payer → 501; nothing deleted
}
```

Deviation: `delete-objects-unsupported-inputs: Mucket answers 501 NotImplemented for DeleteObjects entries with VersionId, ETag, LastModifiedTime or Size and for x-amz-mfa, x-amz-bypass-governance-retention and x-amz-request-payer; AWS applies them`.

- [ ] **Step 3: Run** `cargo test -p conformance --test delete_objects` → FAIL.
- [ ] **Step 4: Implement.** Flip `DeleteObjects`. Handler order: `check_delete_objects` → `verify_body_digest(.., required: true)` → empty or > 1000 objects → `MalformedXML` → key > 1024 bytes yields a per-key `<Error>` with code `KeyTooLongError` → `delete_objects` → `Deleted` entries in request order (omitted when `quiet`). A store failure fails the whole request (`InternalError`).
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs** (deviation line, Status). **Commit** `feat: DeleteObjects`.

---

### Task 5: ListObjects (v1) and listing edge cases

**Files:**
- Create: `conformance/tests/list_v1.rs`
- Modify: `crates/mucket-store/src/list.rs`, `crates/mucket-s3/src/{lib.rs,op_table.rs,list_ops.rs,unsupported.rs}`, `conformance/tests/list_v2.rs`, `conformance/cases.toml`, `README.md`
- Test: `crates/mucket-store/tests/list.rs`, `conformance/tests/list_v1.rs`, `conformance/tests/list_v2.rs`

**Interfaces:**
- Consumes: `Store::list_objects`, `ListQuery`, `ListPage`, `url_encode`, `list_object`.
- Produces: `list_ops::list_objects` (v1); store rule: a `start_after` (or v1 marker) that equals a common prefix under the query's prefix and delimiter skips that prefix's whole subtree (cursor = `successor(marker)`, inclusive). Already covered by Plan 1 and not re-planned: `max-keys` 0 / > 1000 / negative, `encoding-type=url` on v2, bad continuation token, `fetch-owner`.

- [ ] **Step 1: Failing store test** `start_after_equal_to_common_prefix_skips_it`: fixture keys, delimiter `/`, `start_after = "a/"` → prefixes `["c/"]`, objects `["b","~","é"]`. The existing `start_after_inside_common_prefix` (`"a/b"` → `"a/"` re-emitted) stays unchanged.

- [ ] **Step 2: Failing conformance tests.** `list_v1.rs` (ops `ListObjects`; fixture keys as Plan 1):

```rust
#[tokio::test] async fn list_v1_response_shape() {
    // Name, Prefix "", Marker "", MaxKeys 1000, IsTruncated false, no NextMarker;
    // every Contents entry has Owner.ID == the bucket owner id (v1 always includes Owner) and StorageClass
}
#[tokio::test] async fn list_v1_marker_pagination_without_delimiter() {
    // max-keys 3: IsTruncated true and no NextMarker; next marker = last Key; union == all keys, no repeats
}
#[tokio::test] async fn list_v1_next_marker_with_delimiter() {
    // delimiter "/", max-keys 2 → page 1 objects ["a"], prefixes ["a/"], NextMarker "a/";
    // marker "a/" → next page starts at "b" and never repeats "a/"; following NextMarker visits everything once
}
#[tokio::test] async fn list_v1_encoding_type_url() {
    // key "sp ace/ü+": Key, Prefix, Delimiter, Marker, NextMarker percent-encoded; EncodingType "url"
}
#[tokio::test] async fn list_v1_max_keys() { /* 0 → empty, not truncated; 5000 → MaxKeys 1000; -1 → 400 "InvalidArgument" */ }
#[tokio::test] async fn list_v1_missing_bucket() { /* 404 "NoSuchBucket" */ }
```

`list_v2.rs` additions (ops `ListObjectsV2`):

```rust
#[tokio::test] async fn start_after_with_continuation_token() {
    // start-after "a" with max-keys 2, then pages by token while still sending start-after:
    // the token wins; StartAfter is echoed on every page; union == keys after "a", once each
}
#[tokio::test] async fn start_after_equal_to_common_prefix_skips_it() {
    // delimiter "/", start-after "a/" → CommonPrefixes ["c/"], keys ["b","~","é"]
}
#[tokio::test] async fn prefix_without_trailing_delimiter() {
    // prefix "c", delimiter "/" → CommonPrefixes ["c/"]; prefix "a/c", delimiter "/" → ["a/c/"]
}
#[tokio::test] async fn delimiter_at_key_start() { /* key "/lead" + fixture, delimiter "/" → "/" in CommonPrefixes */ }
#[tokio::test] async fn invalid_encoding_type() { /* encoding-type=foo → 400 "InvalidArgument" */ }
```

- [ ] **Step 3: Run** `cargo test -p mucket-store --test list && cargo test -p conformance --test list_v1 --test list_v2` → FAIL.
- [ ] **Step 4: Implement.** Flip `ListObjects`. v1: `marker` → `ListQuery.start_after`; `NextMarker` only when truncated **and** a delimiter is set, equal to the last emitted key or common prefix (whichever is greater); no `KeyCount`; Owner always. `check_list_objects` mirrors `check_list_objects_v2`.
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** `list-unsupported-inputs` sentence: `on ListObjectsV2` → `on ListObjects and ListObjectsV2` (cases.toml + README); Status. **Commit** `feat: ListObjects v1; start-after at a common prefix skips it`.

---

### Task 6: Multipart — create, upload part, abort, list parts

**Files:**
- Create: `crates/mucket-store/src/multipart.rs`, `crates/mucket-s3/src/multipart_ops.rs`, `crates/mucket-store/tests/multipart.rs`, `conformance/tests/multipart.rs`
- Modify: `crates/mucket-store/src/{schema.rs,blob.rs,bucket.rs,error.rs,lib.rs}`, `crates/mucket-s3/src/{lib.rs,op_table.rs,checksum.rs,object_ops.rs,unsupported.rs,error.rs}`, `conformance/src/lib.rs`, `conformance/cases.toml`, `README.md`
- Test: as above

**Interfaces:**
- Consumes: `ObjectMeta`, `ChecksumKind` (Task 1), `parse_tagging_header` (Task 3), `stored_storage_class` (Task 1), `Hasher`, `claimed`, `verify`, `body_error`, `parse_content_md5`.
- Produces:

```sql
CREATE TABLE uploads (
  upload_id TEXT PRIMARY KEY,
  bucket_id INTEGER NOT NULL REFERENCES buckets(id),
  key BLOB NOT NULL,
  initiated_ms INTEGER NOT NULL,
  content_type TEXT, headers TEXT NOT NULL, user_meta TEXT NOT NULL, tags TEXT NOT NULL,
  storage_class TEXT, checksum_algo TEXT, checksum_type TEXT
) WITHOUT ROWID;
CREATE INDEX uploads_by_key ON uploads (bucket_id, key, upload_id);
CREATE TABLE parts (
  upload_id TEXT NOT NULL REFERENCES uploads(upload_id) ON DELETE CASCADE,
  part_number INTEGER NOT NULL,
  size INTEGER NOT NULL, etag TEXT NOT NULL, blob_id TEXT NOT NULL, last_modified_ms INTEGER NOT NULL,
  checksum_value TEXT,          -- value in the upload's algorithm; NULL when the upload has none
  crc64nvme TEXT NOT NULL,      -- always computed; full-object default for uploads without an algorithm
  PRIMARY KEY (upload_id, part_number)
) WITHOUT ROWID;
CREATE INDEX parts_blob ON parts (blob_id);
```

```rust
// mucket-store
#[derive(Clone, Debug)]
pub struct Upload { pub upload_id: String, pub key: String, pub initiated: SystemTime, pub meta: ObjectMeta,
                    pub checksum: Option<(String, ChecksumKind)> }
#[derive(Clone, Debug)]
pub struct PartInfo { pub part_number: u32, pub size: u64, pub etag: String, pub last_modified: SystemTime,
                      pub checksum: Option<String>, pub crc64nvme: String }
pub struct NewPart { pub blob: PendingBlob, pub checksum: Option<String>, pub crc64nvme: String }
impl Store {
    pub async fn create_upload(&self, bucket: &Bucket, key: &str, meta: ObjectMeta,
        checksum: Option<(String, ChecksumKind)>) -> Result<Upload, StoreError>;
    pub async fn upload_part(&self, bucket: &Bucket, key: &str, upload_id: &str, part_number: u32,
        part: NewPart) -> Result<PartInfo, StoreError>;           // replaces an existing part_number
    pub async fn abort_upload(&self, bucket: &Bucket, key: &str, upload_id: &str) -> Result<(), StoreError>;
    pub async fn list_parts(&self, bucket: &Bucket, key: &str, upload_id: &str, after: u32, max: u32)
        -> Result<(Upload, Vec<PartInfo>, bool), StoreError>;    // bool = truncated
}
StoreError::NoSuchUpload                                         // → 404 NoSuchUpload
// mucket-s3 checksum.rs — generalizes `requested` beyond PutObjectInput
pub struct HeaderChecksums<'a> { pub crc32: Option<&'a str>, pub crc32c: Option<&'a str>,
    pub crc64nvme: Option<&'a str>, pub sha1: Option<&'a str>, pub sha256: Option<&'a str>,
    pub unsupported: [bool; 5] /* md5, sha512, xxhash64, xxhash3, xxhash128 — UNSUPPORTED order */ }
impl<'a> From<&'a PutObjectInput> for HeaderChecksums<'a>;
impl<'a> From<&'a UploadPartInput> for HeaderChecksums<'a>;
pub fn requested(claims: &HeaderChecksums<'_>, headers: &HeaderMap) -> S3Result<Option<(Algo, Option<String>)>>;
// conformance lib.rs
pub const MIB: usize = 1 << 20;
pub fn filled(len: usize, byte: u8) -> Vec<u8>;
```

Upload ids: `format!("{seq:016x}{random:032x}")` with `seq` from `counters.seq` (bumped in the create transaction), so byte order of upload ids is initiation order (Task 8 relies on it). An upload is addressed by (bucket, key, upload id): a matching id under another key is `NoSuchUpload`. `upload_part` order: `install` the blob → transaction: upload exists for (bucket, key) else `NoSuchUpload`; `INSERT OR REPLACE` the part returning the old `blob_id` → commit → unlink old blob; on any error unlink the new blob. `abort_upload` deletes the upload (cascade), unlinks part blobs after commit. `delete_bucket` deletes the bucket's `parts`/`uploads` rows in its transaction before `DELETE FROM buckets` (the FK would refuse otherwise); in-progress uploads do not make a bucket non-empty. `referenced_blob_ids` adds `parts.blob_id`.

- [ ] **Step 1: Failing store tests** (`tests/multipart.rs`, fsync off, tiny parts — the store does not enforce part sizes):

```rust
#[tokio::test] async fn upload_survives_reopen() { /* create, upload part 1, drop, reopen → list_parts has part 1, same etag/size */ }
#[tokio::test] async fn reupload_replaces_and_unlinks_old_part() { /* part 2 twice → one row, second etag, one blob file */ }
#[tokio::test] async fn abort_unlinks_part_blobs() { /* 3 parts, abort → no files; list_parts → Err(NoSuchUpload) */ }
#[tokio::test] async fn upload_part_after_abort_leaves_no_blob() { /* abort, then upload_part → Err(NoSuchUpload); no files; tmp/ empty */ }
#[tokio::test] async fn wrong_key_is_no_such_upload() {}
#[tokio::test] async fn gc_keeps_part_blobs_past_grace() { /* gc_grace 0: part blob survives gc(); stray file removed */ }
#[tokio::test] async fn delete_bucket_discards_uploads() { /* only an upload → delete_bucket Ok; rows gone; blob dir gone */ }
#[tokio::test] async fn list_parts_pages() { /* parts 1..=5, after 2 max 2 → [3,4], truncated; after 4 → [5], not truncated */ }
```

- [ ] **Step 2: Failing conformance tests** (`multipart.rs`; tests that leave uploads open abort them before `destroy_bucket`):

```rust
#[tokio::test] async fn create_upload_part_abort() {      // ops CreateMultipartUpload, UploadPart, ListParts, AbortMultipartUpload, HeadObject
    // Create → UploadId non-empty, Bucket and Key echoed
    // UploadPart 1 (5 MiB of b'a') → ETag == "\"" + hex(md5(part)) + "\""
    // ListParts → [1] with Size 5242880, that ETag, LastModified; StorageClass "STANDARD"; Initiator.ID == Owner.ID;
    //   MaxParts 1000; IsTruncated false
    // HEAD key → 404; Abort → 204; ListParts → 404 "NoSuchUpload"; UploadPart → 404 "NoSuchUpload"; Abort again → 404 "NoSuchUpload"
}
#[tokio::test] async fn upload_part_number_bounds() { /* 0 and 10001 → 400 "InvalidArgument"; 1 and 10000 → 200 */ }
#[tokio::test] async fn upload_to_wrong_key_or_id() { /* other key with real id, or random id → 404 "NoSuchUpload" */ }
#[tokio::test] async fn upload_part_digests() {          // ops UploadPart
    // wrong Content-MD5 → 400 "BadDigest"; x-amz-checksum-crc32 "AAAAAA==" → 400 "BadDigest"; ListParts shows no such part
}
#[tokio::test] async fn sdk_default_upload_part_checksum() {
    // Create without checksum algorithm; SDK upload_part (default CRC32 trailer) → 200 with ChecksumCRC32 == CRC32 of the part
}
#[tokio::test] async fn list_parts_pagination() {
    // parts 1..=3 (1 byte each); max-parts 2 → [1,2], IsTruncated, NextPartNumberMarker 2;
    // part-number-marker 2 → [3]; max-parts 5000 → MaxParts 1000
}
#[tokio::test] async fn truncated_upload_part_keeps_previous_part() {   // raw TCP, as objects.rs truncated_put
    // part 1 uploaded; signed UploadPart for part 1 declaring Content-Length 1048576, send 1000 bytes, close → ListParts: old ETag
}
#[tokio::test] async fn delete_bucket_with_upload_in_progress() { /* open upload, no objects → DeleteBucket 204 */ }
#[tokio::test] async fn multipart_unsupported_inputs_are_501() {   // Mucket only; ops CreateMultipartUpload, UploadPart
    // Create with x-amz-checksum-algorithm SHA256, x-amz-checksum-type FULL_OBJECT, x-amz-server-side-encryption aws:kms,
    //   x-amz-object-lock-mode, x-amz-website-redirect-location, x-amz-acl public-read, x-amz-request-payer → 501
    // UploadPart with SSE-C headers or x-amz-request-payer → 501
}
```

Deviation: `multipart-unsupported-inputs: Mucket answers 501 NotImplemented on CreateMultipartUpload for x-amz-checksum-algorithm and x-amz-checksum-type, SSE other than AES256 and SSE-C, object-lock, non-private ACL and grant, x-amz-website-redirect-location and x-amz-request-payer headers, and on UploadPart, CompleteMultipartUpload and ListParts for SSE-C and x-amz-request-payer; AWS applies them`.

- [ ] **Step 3: Run** `cargo test -p mucket-store --test multipart && cargo test -p conformance --test multipart` → FAIL.
- [ ] **Step 4: Implement.** Flip `CreateMultipartUpload`, `UploadPart`, `AbortMultipartUpload`, `ListParts`. Create builds `ObjectMeta` like `object_meta` in `object_ops.rs` (extract a macro shared by `PutObjectInput` and `CreateMultipartUploadInput`) plus tags and storage class; rejects any checksum algorithm/type with 501 for now. `UploadPart`: guard → part number 1..=10000 else `InvalidArgument` "Part number must be an integer between 1 and 10000, inclusive" → `requested(&HeaderChecksums::from(&input), &req.headers)` → stream the body into a `BlobWriter` feeding a `Hasher` for the claimed algorithm (if any) and a CRC64NVME `Hasher` → content-length / Content-MD5 / `claimed` + `verify` as in `put_object` → `upload_part(.., NewPart { checksum: None, crc64nvme, .. })` (the upload has no algorithm yet). Response: `e_tag`, the claimed checksum header when one was sent, `server_side_encryption`. `ListParts`: `max-parts` default and cap 1000, negative → `InvalidArgument`; `Initiator`/`Owner` from `OWNER_ID`/`OWNER_DISPLAY_NAME`.
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs** (deviation, Status). **Commit** `feat: multipart create, upload part, abort, list parts`.

---

### Task 7: CompleteMultipartUpload and reading multipart objects

**Files:**
- Create: `crates/mucket-store/src/reader.rs`, `crates/mucket-store/tests/reader.rs`
- Modify: `crates/mucket-store/src/{schema.rs,object.rs,multipart.rs,blob.rs,open.rs,lib.rs,error.rs}`, `crates/mucket-store/Cargo.toml`, `crates/mucket-s3/src/{lib.rs,op_table.rs,checksum.rs,multipart_ops.rs,object_ops.rs,object_headers.rs,unsupported.rs,error.rs}`, `crates/mucket-s3/Cargo.toml`, `conformance/{Cargo.toml,src/lib.rs,tests/multipart.rs,cases.toml}`, `README.md`
- Test: `crates/mucket-store/tests/reader.rs`, `crates/mucket-store/tests/multipart.rs`, `conformance/tests/multipart.rs`

**Interfaces:**
- Consumes: Task 6 store API, `WriteCondition`/`write_condition` (Task 2), `StoredChecksum` (Task 1).
- Produces:

```sql
-- versions gains: parts_count INTEGER (NULL = single blob), upload_id TEXT (upload that produced the row)
CREATE TABLE version_parts (
  seq INTEGER NOT NULL,              -- versions.seq, globally unique
  part_number INTEGER NOT NULL, offset INTEGER NOT NULL, size INTEGER NOT NULL,
  etag TEXT NOT NULL, blob_id TEXT NOT NULL, checksum_value TEXT,
  PRIMARY KEY (seq, part_number)
) WITHOUT ROWID;
CREATE INDEX version_parts_blob ON version_parts (blob_id);
```

```rust
// mucket-store
pub struct ObjectVersion { /* … */ pub parts_count: Option<u32> }
pub struct Completion { pub parts: Vec<(u32, String)>, pub etag: String, pub checksum: Option<StoredChecksum>,
                        pub cond: WriteCondition }
impl Store {
    pub async fn complete_upload(&self, bucket: &Bucket, key: &str, upload_id: &str, c: Completion)
        -> Result<ObjectVersion, StoreError>;   // NoSuchUpload, InvalidPart, PreconditionFailed, NoSuchKey
    pub async fn completed_version(&self, bucket: &Bucket, key: &str, upload_id: &str)
        -> Result<Option<ObjectVersion>, StoreError>;   // latest version of key iff its upload_id matches
    pub async fn get_object(&self, bucket: &Bucket, key: &str)
        -> Result<(ObjectVersion, ObjectReader), StoreError>;    // signature change: File → ObjectReader
}
pub struct ObjectReader { /* Single(tokio::fs::File, size) | Parts { manifest, pin, paths } */ }
impl ObjectReader {
    pub fn part_range(&self, part_number: u32) -> Option<std::ops::Range<u64>>;   // Single: 1 → 0..size
    pub fn into_stream(self, range: std::ops::Range<u64>, chunk: usize)
        -> futures_util::stream::BoxStream<'static, std::io::Result<bytes::Bytes>>;
}
StoreError::InvalidPart                                   // → 400 InvalidPart
pub(crate) struct Removed { pub seq: i64, pub blob_ids: Vec<String> }
pub(crate) fn remove_latest(tx: &rusqlite::Transaction<'_>, bucket_id: i64, key: &[u8])
    -> Result<Option<Removed>, StoreError>;               // deletes the versions row and its version_parts rows
impl Store { pub(crate) async fn release(&self, bucket_uuid: &str, removed: Removed); } // unlink now, or defer to the pin
pub(crate) struct ReadPins;                               // Mutex<HashMap<i64 /*seq*/, (usize, Vec<(String, String)>)>>
// mucket-s3 checksum.rs
pub fn combine(algo: Algo, parts: &[(&str, u64)]) -> S3Result<String>;   // CRC32/CRC32C/CRC64NVME only; base64 in, base64 out
```

`put_object_if`, `delete_object`, `delete_objects` and `complete_upload` all remove the previous version through `remove_latest` and free blobs through `release`. `referenced_blob_ids` adds `version_parts.blob_id`.

Complete algorithm (S3 layer, `multipart_ops::complete_multipart_upload`):

```
guard → body parts list empty → MalformedXML
part numbers not strictly ascending → InvalidPartOrder
if the upload is gone: completed_version(..) Some(v) → 200 with v's ETag (idempotent retry); None → NoSuchUpload
(upload, stored, _) = list_parts(.., after 0, max 10_000)
for each listed part: stored part with that number and ETag (quotes stripped) else InvalidPart
every listed part but the last: size ≥ 5,242,880 else EntityTooSmall
total size > 5 TiB → EntityTooLarge; x-amz-mp-object-size present and ≠ total → InvalidRequest
etag = hex(md5(concat(raw md5 of each listed part))) + "-" + count
checksum = StoredChecksum { CRC64NVME, combine(Crc64Nvme, listed parts' crc64nvme with sizes), FullObject }
cond = write_condition(If-Match, If-None-Match)
complete_upload(..)  (re-checks ETags inside the transaction; last_modified = upload initiation time)
response: Location "http://<Host header>/<bucket>/<url-encoded key>" (path-style; "http://<Host>/<key>" when the
          Host starts with "<bucket>."), Bucket, Key, ETag, checksum + ChecksumType, server_side_encryption
```

Reader algorithm: in one read snapshot load the latest row and, for `parts_count IS NOT NULL`, all `version_parts` rows ordered by `part_number`; take a pin on `seq`; in a fresh snapshot check the `(bucket_id, key, seq)` row still exists, else drop the pin and retry (up to `GET_ATTEMPTS`). `into_stream` skips parts wholly before `range.start`, opens each needed part file lazily, seeks within the first, and limits the last. `release` locks `ReadPins`: seq pinned → append blobs to its deferred list; else unlink. The last pin's `Drop` unlinks the deferred blobs (via `spawn_blocking` when a runtime is present, inline otherwise). Missing part file mid-stream → `io::Error` → the connection is aborted.

- [ ] **Step 1: Failing store tests** (`tests/reader.rs`, tiny parts):

```rust
#[tokio::test] async fn ranges_across_parts_are_exact() {
    // parts of sizes [3,1,4,1,5] with distinct bytes; complete; for every start in 0..14, end in start+1..=14:
    // collect(reader.into_stream(start..end, 2)) == whole[start..end]  (fresh get_object per range; chunk 2 forces splits)
}
#[tokio::test] async fn multipart_reader_survives_overwrite_and_delete() {
    // 3 parts × 1 MiB (0x01, 0x02, 0x03); get_object → hold reader; put_object same key; delete_object;
    // stream reader → original 3 MiB; drop it → no files left under the bucket dir
}
#[tokio::test] async fn gc_keeps_manifest_blobs() { /* gc_grace 0 after complete → all part files remain; read back OK */ }
#[tokio::test] async fn complete_unlinks_unlisted_parts() { /* parts 1..=3, complete [1,3] → 2 files; body = p1+p3 */ }
#[tokio::test] async fn complete_rechecks_etags_in_transaction() { /* Completion with a wrong etag → Err(InvalidPart); upload intact */ }
#[tokio::test] async fn completed_version_finds_the_upload() { /* after complete → Some(v); after put_object over it → None */ }
#[tokio::test] async fn complete_respects_write_condition() { /* IfAbsent on existing key → PreconditionFailed; upload intact */ }
#[tokio::test] async fn ten_thousand_parts() { /* 10,000 one-byte parts; complete; read back 10,000 bytes; parts_count Some(10000) */ }
#[tokio::test] async fn delete_unlinks_every_part_blob() {}
```

- [ ] **Step 2: Failing conformance tests** (`multipart.rs`; add `md-5` to conformance dev-dependencies and `pub async fn multipart_put(t: &Target, bucket: &str, key: &str, parts: &[Vec<u8>]) -> String` to `conformance/src/lib.rs`, returning the quoted ETag):

```rust
#[tokio::test] async fn complete_and_read_back() {        // ops CreateMultipartUpload, UploadPart, CompleteMultipartUpload, GetObject, HeadObject, ListObjectsV2, ListParts
    // parts 5 MiB b'a', 5 MiB b'b', 1 byte b'c' → Complete 200: ETag "\"<hex md5(md5a‖md5b‖md5c)>-3\"", Location non-empty, Bucket, Key
    // GET body == concatenation, ETag same, Content-Length 10485761; HEAD same; ListObjectsV2 Size and ETag same
    // ListParts on the completed upload → 404 "NoSuchUpload"
}
#[tokio::test] async fn create_metadata_applies_to_object() {
    // Create with Content-Type text/plain, Cache-Control, x-amz-meta-color, x-amz-storage-class STANDARD_IA, x-amz-tagging a=1
    // → after Complete: HEAD shows all; x-amz-storage-class STANDARD_IA; GetObjectTagging {a:1}
}
#[tokio::test] async fn complete_validation() {
    // first part 1 MiB, second 1 byte: Complete → 400 "EntityTooSmall", ListParts still 200
    // [2,1] → 400 "InvalidPartOrder"; [1,1] → 400 "InvalidPartOrder"; wrong ETag → 400 "InvalidPart";
    // part 7 never uploaded → 400 "InvalidPart"; empty <CompleteMultipartUpload/> → 400 "MalformedXML"
}
#[tokio::test] async fn single_small_part_completes() { /* one part of 1 byte → 200, ETag ends "-1" */ }
#[tokio::test] async fn complete_subset_of_parts() { /* upload 1,2,3 (5 MiB, 5 MiB, 1 B); complete [1,3] → body p1+p3, ETag ends "-2" */ }
#[tokio::test] async fn complete_is_idempotent_for_retries() {
    // complete twice with the same body → both 200, same ETag; GET unchanged
    // plain PUT over the key, then the same Complete → 404 "NoSuchUpload"
}
#[tokio::test] async fn complete_conditional_writes() {
    // key exists: If-None-Match: * → 412 "PreconditionFailed", ListParts still 200; If-Match: "\"0\"" → 412;
    // If-Match: <current ETag> → 200; new key with If-None-Match: * → 200
}
#[tokio::test] async fn mp_object_size_header() { /* x-amz-mp-object-size wrong → 400 "InvalidRequest"; right → 200 */ }
#[tokio::test] async fn ranged_get_across_parts() {
    // parts 5 MiB b'a', 5 MiB b'b', 5 MiB b'c':
    // "bytes=5242879-5242880" → b"ab"; "bytes=5242879-10485760" → b'a' + 5 MiB b'b' + b'c'; "bytes=-5242881" → b'b' + 5 MiB b'c'
}
#[tokio::test] async fn last_modified_is_initiation_time() {
    // Create, sleep 2 s, upload, Complete → HEAD Last-Modified ≤ time of Create rounded down + 1 s
}
#[tokio::test] async fn default_checksum_of_multipart_object() {
    // no algorithm at Create; HEAD with x-amz-checksum-mode ENABLED → x-amz-checksum-crc64nvme == CRC64NVME of the whole body
    // (aws_smithy_checksums), x-amz-checksum-type FULL_OBJECT
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-store && cargo test -p conformance --test multipart` → FAIL.
- [ ] **Step 4: Implement.** Flip `CompleteMultipartUpload`. Add `crc-fast = "=1.10.0"` to mucket-s3 (`combine` folds `crc_fast::checksum_combine(algorithm, acc, part, part_len)`, `crc-fast-1.10.0/src/lib.rs:1054`; CRC32 → `Crc32IsoHdlc`, CRC32C → `Crc32Iscsi`, CRC64NVME → `Crc64Nvme`). `get_object` handler: `reader.into_stream(start..start + len, READ_CHUNK)` wrapped in `StreamingBlob`. `check_complete_multipart_upload`: SSE-C, `x-amz-request-payer`, any `CompletedPart` or header checksum (until Task 9) → 501. `to_s3_error`: `NoSuchUpload`, `InvalidPart`, `PreconditionFailed` map to the same-named codes. Store deps: `bytes`, `futures-util`, `tokio-util` (`ReaderStream`).
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** Extend the `multipart-unsupported-inputs` sentence: `on UploadPart, CompleteMultipartUpload and ListParts for SSE-C and x-amz-request-payer` → `on UploadPart, CompleteMultipartUpload and ListParts for SSE-C and x-amz-request-payer, and on CompleteMultipartUpload for part and object checksums` (cases.toml + README); Status. **Commit** `feat: CompleteMultipartUpload; multipart objects read through a part manifest`.

---

### Task 8: ListMultipartUploads

**Files:**
- Modify: `crates/mucket-store/src/multipart.rs`, `crates/mucket-s3/src/{lib.rs,op_table.rs,multipart_ops.rs,unsupported.rs}`, `conformance/src/lib.rs` (`destroy_bucket`), `conformance/tests/multipart.rs`, `conformance/cases.toml`, `README.md`
- Test: `crates/mucket-store/tests/multipart.rs`, `conformance/tests/multipart.rs`

**Interfaces:**
- Consumes: `Upload`, `uploads_by_key` index, `successor`-style seek from `list.rs`, `url_encode`.
- Produces:

```rust
#[derive(Clone, Debug, Default)]
pub struct UploadListQuery { pub prefix: String, pub delimiter: Option<String>, pub key_marker: Option<String>,
                             pub upload_id_marker: Option<String>, pub max_uploads: u32 }
#[derive(Debug)]
pub struct UploadListPage { pub uploads: Vec<Upload>, pub common_prefixes: Vec<String>, pub is_truncated: bool,
                            pub next_key_marker: Option<String>, pub next_upload_id_marker: Option<String> }
impl Store { pub async fn list_uploads(&self, bucket: &Bucket, q: UploadListQuery) -> Result<UploadListPage, StoreError>; }
```

Order is `(key, upload_id)` (= initiation order within a key, Task 6). Lower bound: `key_marker` with `upload_id_marker` → rows after `(key_marker, upload_id_marker)`; `key_marker` alone → keys after `key_marker`; `upload_id_marker` without `key_marker` is ignored (S3). Delimiter grouping and seek past a common prefix as in `list.rs`; entries (uploads + prefixes) count toward `max_uploads`. When truncated, `next_key_marker`/`next_upload_id_marker` = last upload's key/id (or the common prefix and no id).

- [ ] **Step 1: Failing store test** `list_uploads_orders_and_pages`: uploads for `b`, `a`, `a`, `x/1`, `x/2` → order `a`(1st), `a`(2nd), `b`, `x/1`, `x/2`; `max_uploads` 2 pages visit each once; delimiter `/` → prefixes `["x/"]`.

- [ ] **Step 2: Failing conformance tests** (ops `ListMultipartUploads`):

```rust
#[tokio::test] async fn list_uploads_order_and_shape() {
    // uploads for b, a, a → Uploads [a(first), a(second), b]; each Key, UploadId, Initiated, StorageClass "STANDARD",
    // Owner.ID, Initiator.ID; Bucket; MaxUploads 1000; IsTruncated false
}
#[tokio::test] async fn list_uploads_pagination() {
    // max-uploads 1: follow NextKeyMarker + NextUploadIdMarker → all three once; max-uploads 5000 → MaxUploads 1000
}
#[tokio::test] async fn list_uploads_prefix_and_delimiter() { /* x/1, x/2, y; delimiter "/" → CommonPrefixes ["x/"], Uploads [y]; prefix "x/" → x/1, x/2 */ }
#[tokio::test] async fn key_marker_alone_skips_that_key() {}
#[tokio::test] async fn list_uploads_encoding_type_url() { /* key "sp ace/ü+" → Key, Prefix, Delimiter, markers encoded */ }
#[tokio::test] async fn finished_uploads_are_not_listed() { /* completed and aborted uploads absent */ }
```

- [ ] **Step 3: Run** `cargo test -p conformance --test multipart list_uploads` → FAIL.
- [ ] **Step 4: Implement.** Flip `ListMultipartUploads`; `check_list_multipart_uploads` (expected owner, request payer → 501, adding `ListMultipartUploads` to the `multipart-unsupported-inputs` sentence's request-payer list). `Target::destroy_bucket` first lists and aborts every upload in the bucket (works on both targets).
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs** (sentence, Status). **Commit** `feat: ListMultipartUploads`.

---

### Task 9: Multipart checksums — composite and full-object

**Files:**
- Create: `conformance/tests/multipart_checksums.rs`
- Modify: `crates/mucket-s3/src/{checksum.rs,multipart_ops.rs,object_headers.rs,list_ops.rs,unsupported.rs}`, `conformance/tests/multipart.rs` (`multipart_unsupported_inputs_are_501`), `conformance/cases.toml`, `README.md`
- Test: unit tests in `checksum.rs`, `conformance/tests/multipart_checksums.rs`

**Interfaces:**
- Consumes: `Upload.checksum`, `PartInfo.checksum`, `combine`, `create_upload(.., checksum)`, `NewPart.checksum`.
- Produces: `pub fn composite(algo: Algo, part_values: &[&str]) -> S3Result<String>` — `base64(algo(concat(base64-decoded part digests))) + "-" + count`.

Rules (S3 layer):
- Create: `x-amz-checksum-algorithm` ∈ {CRC32, CRC32C, CRC64NVME, SHA1, SHA256}; type default COMPOSITE except CRC64NVME → FULL_OBJECT; FULL_OBJECT with SHA1/SHA256 or COMPOSITE with CRC64NVME → `400 InvalidRequest`; a type without an algorithm → `400 InvalidRequest`. Response carries `ChecksumAlgorithm` and `ChecksumType`.
- UploadPart in an upload with algorithm X: a claimed checksum of another algorithm → `400 InvalidRequest` "Checksum Type mismatch occurred, expected checksum Type: <x>, actual checksum Type: <y>" (lowercase names); no claim → computed server-side; `NewPart.checksum = Some(value of X)`. Upload without an algorithm: unchanged from Task 6.
- ListParts: `ChecksumAlgorithm`, `ChecksumType`, and each part's checksum when the upload has an algorithm.
- Complete: a `CompletedPart` checksum must equal the stored one (`InvalidPart`); a `CompletedPart` checksum in an upload without algorithm → `400 InvalidRequest` "Checksum Type mismatch occurred, expected checksum Type: null, actual checksum Type: <y>"; `x-amz-checksum-type` header ≠ upload's → `InvalidRequest`. Object checksum: COMPOSITE → `composite(X, parts)`; FULL_OBJECT → `combine(X, parts)`; an `x-amz-checksum-<x>` header on Complete for FULL_OBJECT must equal it (`BadDigest`). `version_parts.checksum_value` keeps each part's value.
- Get/Head with `x-amz-checksum-mode: ENABLED` (whole object): stored value and `x-amz-checksum-type` from `StoredChecksum.kind`. ListObjects(V2) `ChecksumType` likewise.

- [ ] **Step 1: Failing unit tests** in `checksum.rs`: `combine_matches_whole` (CRC32, CRC32C, CRC64NVME over a 1,000-byte buffer split at 10 random points: `combine(parts) == digest(whole)`); `composite_known_value` (two parts `"hello"`, `" world"`, CRC32: base64(crc32(crc32("hello") ‖ crc32(" world"))) + "-2", value written out literally in the test after computing it once with `Hasher`).

- [ ] **Step 2: Failing conformance tests** (ops `CreateMultipartUpload`, `UploadPart`, `ListParts`, `CompleteMultipartUpload`, `HeadObject`, `GetObject`):

```rust
#[tokio::test] async fn composite_crc32() {
    // Create algo CRC32 → ChecksumAlgorithm CRC32, ChecksumType COMPOSITE; 2 parts (5 MiB, 1 B) with SDK CRC32
    // ListParts → each part's ChecksumCRC32; Complete with part checksums → ChecksumCRC32 == composite value ending "-2",
    // ChecksumType COMPOSITE; HEAD and GET with checksum mode → same header + x-amz-checksum-type COMPOSITE
}
#[tokio::test] async fn composite_sha256() { /* as above with SHA256 */ }
#[tokio::test] async fn full_object_crc32c() { /* type FULL_OBJECT → checksum == CRC32C of the whole body (aws_smithy_checksums) */ }
#[tokio::test] async fn crc64nvme_defaults_to_full_object() {}
#[tokio::test] async fn invalid_algorithm_and_type_combinations() {
    // SHA256 + FULL_OBJECT, CRC64NVME + COMPOSITE, FULL_OBJECT without algorithm → 400 "InvalidRequest"
}
#[tokio::test] async fn part_checksum_algorithm_mismatch() { /* upload SHA256, part with x-amz-checksum-crc32 → 400 "InvalidRequest" */ }
#[tokio::test] async fn complete_checks_checksums() {
    // CompletedPart checksum wrong → 400 "InvalidPart"; FULL_OBJECT CRC32C header wrong on Complete → 400 "BadDigest";
    // CompletedPart ChecksumCRC32 in an upload created without algorithm → 400 "InvalidRequest"
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib checksum && cargo test -p conformance --test multipart_checksums` → FAIL.
- [ ] **Step 4: Implement** per the rules; remove the checksum 501s from `check_create_multipart_upload` and `check_complete_multipart_upload` (MD5/SHA512/XXHASH stay 501 through `UNSUPPORTED`); drop the checksum inputs from `multipart_unsupported_inputs_are_501`.
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** `multipart-unsupported-inputs`: delete `x-amz-checksum-algorithm and x-amz-checksum-type, ` and `, and on CompleteMultipartUpload for part and object checksums` (cases.toml + README). **Commit** `feat: composite and full-object multipart checksums`.

---

### Task 10: partNumber on GetObject/HeadObject; GetObjectAttributes

**Files:**
- Create: `crates/mucket-s3/src/attributes.rs`, `conformance/tests/attributes.rs`
- Modify: `crates/mucket-store/src/multipart.rs`, `crates/mucket-s3/src/{lib.rs,op_table.rs,object_ops.rs,object_headers.rs,unsupported.rs}`, `conformance/tests/multipart.rs`, `conformance/cases.toml`, `README.md`
- Test: `crates/mucket-store/tests/multipart.rs`, `conformance/tests/multipart.rs`, `conformance/tests/attributes.rs`

**Interfaces:**
- Consumes: `ObjectReader::part_range`, `ObjectVersion.parts_count`, `version_parts`.
- Produces:

```rust
#[derive(Clone, Debug)]
pub struct ObjectPartInfo { pub part_number: u32, pub size: u64, pub checksum: Option<String> }
impl Store {
    pub async fn head_part(&self, bucket: &Bucket, key: &str, part_number: u32)
        -> Result<(ObjectVersion, Option<std::ops::Range<u64>>), StoreError>;    // None = no such part
    pub async fn object_parts(&self, bucket: &Bucket, key: &str, after: u32, max: u32)
        -> Result<(ObjectVersion, Vec<ObjectPartInfo>, bool), StoreError>;       // empty for single-blob objects
}
```

Rules: `partNumber` outside 1..=10000 → `400 InvalidArgument`; with `Range` → `400 InvalidRequest` "Cannot specify both Range header and partNumber query parameter"; beyond the object's parts (single-blob objects have one) → `416 InvalidPartNumber` "The requested partnumber is not satisfiable" (`S3ErrorCode::Custom` + `set_status_code(416)`). Success → 206 with `Content-Range` of the part, object ETag, `x-amz-mp-parts-count` only for multipart objects, and with checksum mode the part's checksum for COMPOSITE uploads (none for FULL_OBJECT). HEAD is turned into 206 by `mark_partial_head` in `server.rs`. GetObjectAttributes: `ETag`, `Checksum` (stored value and `ChecksumType`), `ObjectParts` (multipart objects only: `TotalPartsCount` always, `Parts` only when the upload had a checksum algorithm, paged by `max-parts` ≤ 1000 and `part-number-marker`), `StorageClass` (always, `STANDARD` included), `ObjectSize`; `Last-Modified` header; an unknown attribute name → `400 InvalidArgument`.

- [ ] **Step 1: Failing tests.** Store: `head_part_ranges` (parts [3,1,4] → part 2 = 3..4; part 4 → None; single-blob part 1 = 0..size). Conformance (`multipart.rs`, ops `GetObject`, `HeadObject`):

```rust
#[tokio::test] async fn get_and_head_part_number() {
    // 5 MiB, 5 MiB, 1 B object: GET ?partNumber=2 → 206, body == part 2, Content-Range "bytes 5242880-10485759/10485761",
    // x-amz-mp-parts-count "3", ETag == object ETag; HEAD ?partNumber=3 → 206, Content-Length 1
    // ?partNumber=4 → 416 "InvalidPartNumber"; ?partNumber=0 → 400 "InvalidArgument"; partNumber=1 + Range → 400 "InvalidRequest"
}
#[tokio::test] async fn part_number_on_single_part_object() {
    // "hello world": ?partNumber=1 → 206, Content-Range "bytes 0-10/11", no x-amz-mp-parts-count; ?partNumber=2 → 416 "InvalidPartNumber"
}
```

`attributes.rs` (ops `GetObjectAttributes`):

```rust
#[tokio::test] async fn attributes_of_single_part_object() {
    // attrs ObjectSize, StorageClass, Checksum → ObjectSize 11, StorageClass "STANDARD",
    // Checksum.ChecksumCRC64NVME == default, ChecksumType FULL_OBJECT; no ObjectParts; Last-Modified header present
}
#[tokio::test] async fn attributes_object_parts() {
    // composite CRC32, 3 parts: ObjectParts.TotalPartsCount 3, Parts with sizes and ChecksumCRC32;
    // max-parts 2 → IsTruncated, NextPartNumberMarker 2; part-number-marker 2 → [3]
    // multipart without algorithm: TotalPartsCount 3, no Parts
}
#[tokio::test] async fn attributes_etag_is_unquoted() {        // AWS only
    // raw GET ?attributes with x-amz-object-attributes: ETag → <ETag> text has no quotes
}
#[tokio::test] async fn attributes_etag_current_behavior() {   // Mucket only: <ETag> text is quoted
}
#[tokio::test] async fn attributes_errors() { /* missing key → 404 "NoSuchKey"; x-amz-object-attributes: Foo → 400 "InvalidArgument" */ }
#[tokio::test] async fn attributes_unsupported_inputs_are_501() { /* Mucket only: versionId, SSE-C, x-amz-request-payer → 501 */ }
```

Deviations: `object-attributes-etag-quoted: s3s serializes every XML ETag with quotes, so GetObjectAttributes returns a quoted ETag; S3 returns it unquoted there (S3 behavior unverified)` on the ETag pair; `object-attributes-unsupported-inputs: Mucket answers 501 NotImplemented for versionId, SSE-C and x-amz-request-payer on GetObjectAttributes; AWS applies them` on the last.

- [ ] **Step 2: Run** `cargo test -p mucket-store --test multipart && cargo test -p conformance --test multipart --test attributes` → FAIL.
- [ ] **Step 3: Implement.** Flip `GetObjectAttributes`. Remove `partNumber` from `check_read_input!`. Head uses `head_part`, Get uses `ObjectReader::part_range`.
- [ ] **Step 4: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 5: Docs.** `unsupported-object-headers`: `for versionId, partNumber and SSE-C on GetObject` → `for versionId and SSE-C on GetObject` (cases.toml + README); new deviation lines; Status. **Commit** `feat: partNumber reads and GetObjectAttributes`.

---

### Task 11: CopyObject

**Files:**
- Create: `crates/mucket-s3/src/copy_ops.rs`, `conformance/tests/copy.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,unsupported.rs,object_ops.rs}`, `conformance/tests/storage_class.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `copy_ops.rs`, `conformance/tests/copy.rs`

**Interfaces:**
- Consumes: `get_object` + `ObjectReader::into_stream`, `begin_blob`, `put_object_if`, `Conditionals::evaluate`, `parse_tagging_header`, `stored_storage_class`, `Hasher`, the shared metadata macro (Task 6).
- Produces:

```rust
pub(crate) const MAX_COPY_SOURCE_SIZE: u64 = 5 * 1024 * 1024 * 1024;
pub(crate) struct CopySourceConditions<'a> { pub if_match: Option<&'a ETagCondition>, pub if_none_match: Option<&'a ETagCondition>,
    pub if_modified_since: Option<&'a Timestamp>, pub if_unmodified_since: Option<&'a Timestamp> }
pub(crate) struct CopySourceObject { pub bucket: Bucket, pub version: ObjectVersion, pub reader: ObjectReader }
pub(crate) async fn open_copy_source(s3: &MucketS3, source: &CopySource, conds: CopySourceConditions<'_>)
    -> S3Result<CopySourceObject>;     // NoSuchBucket / NoSuchKey; any failed condition → 412 PreconditionFailed
pub(crate) fn check_copy_source_size(size: u64) -> S3Result<()>;
// > MAX_COPY_SOURCE_SIZE → 400 InvalidRequest "The specified copy source is larger than the maximum allowable size for a copy source: 5368709120"
```

Rules: `CopySource::AccessPoint`/`Outpost` or a `version_id` → 501. Metadata directive `COPY` (default) copies content type, system headers and user metadata, ignoring the request's; `REPLACE` takes them from the request; another value → `400 InvalidArgument` "Unknown metadata directive.". Tagging directive `COPY` (default) copies source tags (an `x-amz-tagging` header is ignored, as S3 does); `REPLACE` uses `x-amz-tagging` (absent → no tags); other → `InvalidArgument`. Storage class is the request's or STANDARD — never copied. Checksum: request `x-amz-checksum-algorithm`, else the source's algorithm, else CRC64NVME; recomputed while copying, always FULL_OBJECT; ETag is the MD5 of the copied bytes (no `-N`). Copy to the same bucket and key with directive `COPY` and no storage-class, `x-amz-server-side-encryption` or `x-amz-checksum-algorithm` header → `400 InvalidRequest` "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes.". Bytes stream from the source reader into a `BlobWriter` (no `copy_file_range`, see Decisions); the source stays pinned/open, so copying onto itself is safe.

- [ ] **Step 1: Failing unit test** `copy_source_size_limit`: 5368709120 ok, 5368709121 → `InvalidRequest`.

- [ ] **Step 2: Failing conformance tests** (`copy.rs`, ops `CopyObject` + those read back):

```rust
#[tokio::test] async fn copy_copies_bytes_metadata_and_tags() {
    // source: Content-Type text/plain, Cache-Control, x-amz-meta-color, tag a=1, storage class STANDARD_IA
    // copy to another bucket → CopyObjectResult ETag == source ETag, LastModified; GET body/headers equal;
    // GetObjectTagging {a:1}; no x-amz-storage-class on HEAD (STANDARD)
}
#[tokio::test] async fn metadata_directive_replace() { /* new Content-Type and x-amz-meta-x only; "FOO" → 400 "InvalidArgument" */ }
#[tokio::test] async fn tagging_directive() { /* REPLACE + x-amz-tagging b=2 → {b:2}; COPY + x-amz-tagging b=2 → {a:1} */ }
#[tokio::test] async fn copy_to_self() {
    // COPY, no changes → 400 "InvalidRequest"; REPLACE with new metadata → 200, HEAD shows it;
    // storage class GLACIER_IR → 200; x-amz-server-side-encryption AES256 → 200
}
#[tokio::test] async fn copy_multipart_source() { /* 5 MiB + 1 B source → dest ETag == "\"<md5(body)>\"" (no -N), body equal */ }
#[tokio::test] async fn copy_source_conditionals() {
    // if-match wrong → 412; if-none-match == ETag → 412; if-unmodified-since 1 h ago → 412; if-modified-since 1 h ahead → 412;
    // if-match right + if-unmodified-since 1 h ago → 200; if-none-match == ETag + if-modified-since 1 h ago → 412
}
#[tokio::test] async fn copy_missing_source() { /* missing key → 404 "NoSuchKey"; missing bucket → 404 "NoSuchBucket"; header "nobucket" → 400 "InvalidArgument" */ }
#[tokio::test] async fn copy_awkward_source_key() { /* "sp ace/pl+us/ünï" percent-encoded in x-amz-copy-source → copied */ }
#[tokio::test] async fn copy_checksum_algorithm() {
    // source put with SDK default CRC32: plain copy → CopyObjectResult.ChecksumCRC32 == source's;
    // x-amz-checksum-algorithm SHA256 → ChecksumSHA256 == sha256(body)
}
#[tokio::test] async fn copy_unsupported_inputs_are_501() {   // Mucket only
    // x-amz-copy-source with ?versionId=null; access-point ARN source; SSE aws:kms; SSE-C; copy-source SSE-C;
    // object-lock mode; x-amz-acl public-read; x-amz-website-redirect-location; If-Match; If-None-Match;
    // x-amz-source-expected-bucket-owner; x-amz-request-payer → 501; destination absent
}
```

`storage_class.rs` gains `copy_from_archive_class_is_invalid_object_state` (AWS only: copy of a GLACIER source → 403 `InvalidObjectState`) and `copy_from_archive_class_current_behavior` (Mucket: 200), both with the `storage-class-archive-readable` deviation and ops `CopyObject`.

Deviation: `copy-unsupported-inputs: Mucket answers 501 NotImplemented on CopyObject for a versionId or an access point or Outposts ARN in x-amz-copy-source, SSE other than AES256, SSE-C and copy-source SSE-C, object-lock, non-private ACL and grant, x-amz-website-redirect-location, If-Match and If-None-Match, x-amz-source-expected-bucket-owner and x-amz-request-payer; AWS applies them`.

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib copy && cargo test -p conformance --test copy --test storage_class` → FAIL.
- [ ] **Step 4: Implement** per the rules; flip `CopyObject`.
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs** (deviation, Status). **Commit** `feat: CopyObject`.

---

### Task 12: UploadPartCopy

**Files:**
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,copy_ops.rs,multipart_ops.rs,unsupported.rs}`, `conformance/tests/copy.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `copy_ops.rs`, `conformance/tests/copy.rs`

**Interfaces:**
- Consumes: `open_copy_source`, `check_copy_source_size`, `Store::upload_part`, `NewPart`, upload checksum rules (Task 9).
- Produces: `pub(crate) fn parse_copy_source_range(value: &str, size: u64) -> S3Result<std::ops::Range<u64>>` — only `bytes=<first>-<last>` with `first ≤ last < size`; any other form → `400 InvalidArgument` "The x-amz-copy-source-range value must be of the form bytes=first-last where first and last are the zero-based offsets of the first and last bytes to copy"; out of bounds → `400 InvalidArgument` "Range specified is not valid for source object of size: <size>". Without a range the whole source is copied (subject to `check_copy_source_size`); a range longer than 5 GiB → `InvalidArgument`.

- [ ] **Step 1: Failing unit test** `copy_source_ranges`: `"bytes=0-4"`/11 → 0..5; `"bytes=10-10"` → 10..11; `"bytes=5-"`, `"0-4"`, `"bytes=4-3"` → form error; `"bytes=0-11"`/11 → size error.

- [ ] **Step 2: Failing conformance tests** (ops `UploadPartCopy`, `CompleteMultipartUpload`):

```rust
#[tokio::test] async fn upload_part_copy_whole_and_ranges() {
    // source 6 MiB; part 1 = range bytes=0-5242879, part 2 = range bytes=5242880-6291455, part 3 = whole source
    // CopyPartResult ETag == md5 of each copied range, LastModified; Complete → body == src[..5 MiB] + src[5 MiB..] + src
}
#[tokio::test] async fn upload_part_copy_bad_ranges() { /* "bytes=5-", "0-4", past the end → 400 "InvalidArgument" */ }
#[tokio::test] async fn upload_part_copy_conditionals() { /* x-amz-copy-source-if-match wrong → 412 "PreconditionFailed" */ }
#[tokio::test] async fn upload_part_copy_from_multipart_source() { /* range spanning the source's part boundary → exact bytes */ }
#[tokio::test] async fn upload_part_copy_errors() { /* unknown upload → 404 "NoSuchUpload"; missing source key → 404 "NoSuchKey" */ }
#[tokio::test] async fn upload_part_copy_unsupported_inputs_are_501() { /* Mucket only: versionId in source, SSE-C, copy-source SSE-C, request payer → 501 */ }
```

- [ ] **Step 3: Run** `cargo test -p conformance --test copy upload_part_copy` → FAIL.
- [ ] **Step 4: Implement.** Flip `UploadPartCopy`; stream the source range into a `BlobWriter` with the same hashers as `UploadPart` (upload algorithm + CRC64NVME); `upload_part` stores it.
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** `copy-unsupported-inputs`: `on CopyObject for` → `on CopyObject and UploadPartCopy for` (cases.toml + README); Status. **Commit** `feat: UploadPartCopy`.

---

### Task 13: Benchmark hook — multipart path used by `mucket-bench`

**Files:**
- Modify: `conformance/tests/multipart.rs`, `conformance/cases.toml`, `scripts/bench.sh` (header comment only), `docs/benchmarks.md` (only if it exists)
- Test: `conformance/tests/multipart.rs`

**Interfaces:**
- Consumes: Tasks 6–8. Mirrors `bench/src/main.rs` `put_multipart`/`upload_parts` (lines 160–262): `create_multipart_upload` with no checksum options, `upload_part().content_length(len).body(stream)`, `complete_multipart_upload` with `CompletedPart { e_tag, part_number }` only, `abort_multipart_upload` on failure.
- Produces: nothing new in code.

- [ ] **Step 1: Write the test** `three_part_8_mib_upload_round_trips` (ops `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `GetObject`, `HeadObject`): parts of 8 MiB, 8 MiB, 4 MiB of a non-repeating pattern (byte `i % 251`), uploaded concurrently (2 in flight, like `--part-concurrency 2`) through the SDK calls above; Complete → ETag ends `-3"`; HEAD Content-Length 20971520; GET body identical.
- [ ] **Step 2: Run** `cargo test -p conformance --test multipart three_part_8_mib_upload_round_trips` → PASS (it is a regression pin for an already-built path; if it fails, the failure is a defect in Tasks 6–7 to fix there).
- [ ] **Step 3: Docs.** `scripts/bench.sh` line 17: drop ` (expected to fail until supported)`. If `docs/benchmarks.md` exists and has an entry marked pending on multipart support, replace that marker with the command that runs it (`PHASES=MP scripts/bench.sh`) and a pointer to this test; if it does not exist, change nothing else. Do not run the benchmark.
- [ ] **Step 4: Run** `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `test(conformance): multipart path used by mucket-bench`.

---

## Decisions made while planning

1. **Part blobs are referenced, never concatenated** (spec §7 "stores a manifest of part blobs — no concatenation"). Complete is metadata-only. Cost if wrong: none expected; a concatenating design would need a keep-alive Complete for large uploads.
2. **Multipart reads pin the version instead of holding one fd per part.** Spec §7 requires in-flight GETs to survive deletes; a 10,000-part object would need 10,000 fds. Pins defer unlinks in memory; a crash leaves orphans for GC. Cost if wrong: a bug in the pin/recheck protocol truncates a concurrent GET — covered by `multipart_reader_survives_overwrite_and_delete`, but the re-check race is reviewed, not tested.
3. **The full manifest (≤ 10,000 rows, ~0.8 MB worst case) is loaded per multipart GET.** Memory scales with part count, not object size. Cost: many concurrent GETs of 10,000-part objects use tens of MB.
4. **`FORMAT_VERSION` stays 1; a schema-id in `PRAGMA application_id` refuses data dirs from older builds** (`StaleSchema`). Without it a pre-Plan-2 dir would open and fail at the first query with 500s. Existing dev data dirs must be emptied. Cost: one new error variant.
5. **Upload ids embed the global `seq`** (`{seq:016x}{random:032x}`), so id order equals initiation order and `ListMultipartUploads`' two documented orderings agree.
6. **Abandoned uploads are kept forever; `DeleteBucket` succeeds with uploads in progress and discards them.** S3 has no expiry without lifecycle (a non-goal); S3's DeleteBucket behavior with open uploads is believed, not verified. Cost if wrong: `delete_bucket_with_upload_in_progress` flips to 409 `BucketNotEmpty` after the AWS pass.
7. **Uploads without a checksum algorithm get a CRC64NVME FULL_OBJECT checksum** (combined from per-part CRC64NVME), consistent with single PUT (`default_checksum_is_crc64nvme`). Part checksums of any supported algorithm are verified; `CompletedPart` checksums on such uploads are rejected with S3's "expected checksum Type: null" message. Unverified.
8. **Completed multipart objects take Last-Modified from the upload's initiation** (believed S3 behavior). Cost if wrong: one test and one column choice.
9. **Retried Complete returns 200 with the existing ETag** while the key's latest version still came from that upload (`versions.upload_id`); otherwise `NoSuchUpload`. Unverified.
10. **Start-after/marker equal to a common prefix skips that prefix** (needed for v1 `NextMarker` pagination to terminate); a start-after inside a prefix still re-emits it (Plan 1 test kept). Unverified; the AWS pass decides both.
11. **XML-body digest gate in `server.rs`** for `PUT ?tagging` and `POST ?delete`, because s3s neither checks `Content-MD5` on XML bodies nor keeps the bytes; results reach handlers via request extensions (`s3s-0.17.0/src/ops/mod.rs:102`). The body is read before authentication — the same exposure as s3s's own XML buffering.
12. **CopyObject/UploadPartCopy stream through `BlobWriter`** rather than `copy_file_range` (spec §7 mentions the latter): the copy must compute the new MD5 ETag and checksum anyway, and multipart sources span files. No keep-alive body (s3s has one only for Complete), so a 5 GiB copy at ~125 MiB/s (~40 s) stays under boto3's 60 s read timeout but not much more.
13. **Storage classes accepted:** the eight general-purpose-bucket classes in `STORAGE_CLASSES`; `OUTPOSTS`, `EXPRESS_ONEZONE`, `SNOW`, `FSX_*`, `AWS_BACKUP_*` and wrong case → `InvalidStorageClass`. GLACIER_IR is readable on S3 too, so only GLACIER/DEEP_ARCHIVE reads are a deviation.
14. **Error codes believed but unverified:** `BadRequest` for > 10 object / > 50 bucket tags; `PutBucketTagging` 204; `416 InvalidPartNumber`; `InvalidArgument` for bad copy-source ranges; `501` for `If-None-Match: <etag>` and for both `If-Match` and `If-None-Match` on one PUT; `x-amz-tagging` ignored under tagging directive `COPY`; GetObjectAttributes `Parts` only for uploads with a checksum algorithm and an unquoted ETag on S3.
15. **Spec vs code:** none contradict for this scope. Spec §5 lists `versionId` on Copy-source/tagging/attributes under Versioning — left `501` for Plan 3. Conditional `If-Match`/`If-None-Match` on CopyObject (newer S3 feature, not in spec §5) stays `501`.
