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
- **Restart-safety invariant (multipart).** After any stop — clean shutdown (SIGTERM), SIGKILL, or a crash at any point of a part write, Complete or Abort — a server restarted on the same data dir presents a consistent state: (a) every part acknowledged (200 to `UploadPart`/`UploadPartCopy`) before the stop is listed by `ListParts` with the same ETag, size and checksum and is usable in `CompleteMultipartUpload`; (b) the upload can be continued with new or replacement parts and completed mixing pre- and post-restart parts; (c) an acknowledged Complete is durable; (d) an unacknowledged Complete leaves either the complete object or the still-open upload, never a half state, and retrying the same Complete after restart answers 200 with the object's ETag; (e) an acknowledged Abort stays aborted (`NoSuchUpload`); (f) GC never deletes a blob referenced by `parts` or `version_parts`, whatever its age — references, not the 1-hour grace, protect them — and does delete an orphan blob (written, never committed) once it is past grace; (g) no acknowledged data depends on in-memory state: the read-pin table and deferred unlinks only ever delay a delete of data that is already unreferenced in SQLite; a crash drops them and the blobs they held become orphans that GC removes after grace (`collect_garbage` in `crates/mucket/src/main.rs` runs once at startup — the first `tokio::time::interval` tick is immediate — and then hourly). Pinned by Task 8 and the restart tests in Tasks 6–7.
- **Durability levels.** Every handler answers only after its store call returned, and every store write returns only after `tx.commit()`. `open.rs` sets `journal_mode=WAL` and `synchronous=FULL` when `fsync = true`: in WAL mode FULL syncs the WAL on every commit, and blobs are fsynced (file, then directory after the rename) before the transaction, so an acknowledged write survives power loss. `fsync = false` sets `synchronous=OFF` and skips blob fsyncs: acknowledged writes survive a process crash (SIGKILL — the data is in the OS page cache), but an OS crash or power loss can lose them or corrupt the database; it is a test/benchmark setting. The process-level restart tests run with the default `fsync = true`.
- **AWS sources in `cases.toml`.** Conformance cases stay `verified = false` until the Plan 7 run against AWS — documentation is not a run. A case whose expected behavior is documented by AWS (or observed by a source in "AWS behaviour research") carries a TOML comment `# source: <url>` on the line directly above its `[case]` header. TOML comments need no harness change (`CaseInfo` is `deny_unknown_fields`, so a field would; none is added).

## Review Focus

1. **SDK/CLI default multipart flow** — `CreateMultipartUpload` without a checksum algorithm, each `UploadPart` with the SDK's default CRC32 trailer, `CompletedPart`s carrying only ETag and number: must complete and read back byte-exact. → Task 6 `sdk_default_upload_part_checksum`, Task 14 `three_part_8_mib_upload_round_trips`.
2. **Retried Complete** — the client loses the 200 and retries the same `CompleteMultipartUpload`: S3 answers 200 with the same ETag, the object is unchanged. → Task 7 `complete_is_idempotent_for_retries`.
3. **Read of a multipart object during overwrite or delete** — a GET already streaming must finish with the old bytes; the part blobs are freed afterwards. → Task 7 store test `multipart_reader_survives_overwrite_and_delete`.
4. **Part upload that dies mid-body, or a retried part number** — the previously uploaded part with that number stays listable and intact; no tmp file remains; a complete re-upload replaces it and its old blob is unlinked. → Task 6 `truncated_upload_part_keeps_previous_part`, store `reupload_replaces_and_unlinks_old_part`.
5. **Ranges across part boundaries** — a range starting on the last byte of one part and ending on the first byte of the next, suffix ranges spanning parts, whole-object reads: byte-exact. → Task 7 store `ranges_across_parts_are_exact`, conformance `ranged_get_across_parts`.
6. **Restart in the middle of a multipart upload** — parts uploaded, then the server is stopped (SIGTERM or SIGKILL) or crashes mid-part, mid-Complete or mid-Abort, then restarted on the same data dir: the restart-safety invariant in Global Constraints holds. → Task 8 (`crates/mucket/tests/multipart_restart.rs`, store `reopen_between_every_step_preserves_state`), Task 6 `gc_keeps_aged_blobs_of_open_upload`, `crash_after_part_install_leaves_unlisted_orphan`, Task 7 `gc_skips_blobs_pinned_by_reader`, `deferred_unlink_lost_in_crash_is_collected`.

---

## Multipart storage design

- **Parts:** each `UploadPart`/`UploadPartCopy` body is its own immutable blob, written with the Plan 1 order (tmp → fsync → rename into `blobs/<bucket-uuid>/<hh>/<blob-id>` → dir fsync → transaction replacing the `parts` row; a replaced part's blob is unlinked after commit). The replacement is `DELETE FROM parts WHERE upload_id = ? AND part_number = ? RETURNING blob_id` followed by `INSERT` in the same transaction — not `INSERT OR REPLACE … RETURNING`, whose `RETURNING` yields the new row, so the old blob id would be lost (leaked until GC). A crash between rename and commit leaves an orphan blob that no row names (GC removes it after grace); a crash between commit and the old blob's unlink leaves the old blob as an orphan likewise.
- **Complete:** one write transaction checks the listed parts' ETags against `parts`, applies the write condition, removes the previous latest version, inserts the `versions` row (`parts_count = N`, `blob_id = NULL`) and one `version_parts` row per listed part (`offset` = cumulative start), deletes the `uploads` row (cascading `parts`). No bytes move; unlisted parts' blobs and the old version's blobs are unlinked after commit. Complete of a 125-part upload is ~125 row inserts — milliseconds, so no keep-alive body is needed.
- **Reads:** `get_object` reads the version row and its full manifest in one snapshot, registers a pin on the version's `seq` (with the manifest's blob ids) in an in-memory `ReadPins` table, re-checks the row still exists (else retries, like the existing single-blob retry loop), and streams parts by opening each part file lazily. Deletes/overwrites, after commit, unlink a version's blobs only if no pin holds its `seq`; otherwise the unlink is deferred to the last pin's drop. Crash while deferred → orphan → GC after grace. Single-blob objects keep the Plan 1 open-fd behavior.
- **GC and pins (design change for restart safety):** because part files are opened lazily, a blob whose row was deleted while a GET is still streaming is unreferenced in SQLite but still needed. GC therefore removes a candidate only if `referenced_blob_ids` does not return it **and** `ReadPins::pinned_blob_ids()` — read *after* the reference query — does not contain it. Ordering argument: a reader pins before its re-check snapshot; if GC's reference query already saw the row deleted, the reader's re-check sees it deleted too and retries, so it never streams a blob GC is about to remove; if the reader pinned first, GC sees the pin.
- **Abandoned uploads:** kept until `AbortMultipartUpload` or `DeleteBucket` (S3's default without a lifecycle rule; lifecycle is a non-goal). They survive restarts (rows + blobs in the data dir). GC never touches blobs referenced by `parts`, whatever their mtime. `AbortMultipartUpload` unlinks the part blobs immediately after its commit; a crash between commit and unlink leaves orphans for GC.

---

## File Structure

```
crates/mucket-store/src/
  schema.rs        + storage_class, tags, checksum_type, parts_count, upload_id on versions; tags on buckets;
                     uploads, parts, version_parts tables; schema_id()
  open.rs          schema-id guard (PRAGMA application_id)
  object.rs        StoredChecksum/ChecksumKind, WriteCondition, put_object_if, tags, delete_objects, remove_latest
  multipart.rs     (new) create/upload_part/abort/list_parts/complete/completed_version/list_uploads/object_parts
  reader.rs        (new) ObjectReader, ReadPins (pinned blob ids)
  blob.rs          referenced_blob_ids over three tables; gc skips pinned blobs
  bucket.rs        bucket tags; delete_bucket discards uploads
  list.rs          a common prefix ≤ start-after/marker is never emitted (its subtree is skipped)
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
crates/mucket/tests/  multipart_restart.rs (new, real binary), common/mod.rs (begin_upload_part)
conformance/tests/  storage_class.rs, conditional_writes.rs, tagging.rs, delete_objects.rs, list_v1.rs,
                    multipart.rs, multipart_checksums.rs, attributes.rs, copy.rs (+ list_v2.rs additions)
conformance/examples/smoke.rs, scripts/docker-smoke.sh   multipart upload spanning a container restart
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

- [ ] **Step 6: Docs.** In `cases.toml` and `README.md` remove `non-STANDARD storage-class, ` from the `unsupported-object-headers` sentence; add the `storage-class-archive-readable` line to README. README "Running": one sentence that a data directory created before this change is refused with the stale-schema message and must be emptied. `# source:` comments (research items 10): `invalid_storage_class` and `archive_class_read_is_invalid_object_state` → `https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html`.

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
#[tokio::test] async fn put_if_none_match_etag_is_501() {          // research item 7: unverified, sources conflict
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
- [ ] **Step 6: Docs.** `unsupported-object-headers` (cases.toml + README): replace `x-amz-write-offset-bytes headers and If-Match or If-None-Match on PutObject` with `x-amz-write-offset-bytes headers on PutObject`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html` on `put_if_none_match_star`, `put_if_match`, `concurrent_if_none_match_has_one_winner`.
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TagSource { ObjectBody, ObjectHeader, BucketBody }   // selects the limit and the too-many error
pub(crate) fn parse_tagging_header(value: &str) -> S3Result<BTreeMap<String, String>>;   // x-amz-tagging, URL-query encoded
pub(crate) fn validate_tags(pairs: Vec<(String, String)>, source: TagSource) -> S3Result<BTreeMap<String, String>>;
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

Validation rules (`validate_tags`): more than the limit → `ObjectBody` (PutObjectTagging): `400 InvalidTag` (Ceph s3-tests `test_put_excess_tags`, research item 5); `ObjectHeader` (`x-amz-tagging` on PutObject/CreateMultipartUpload/CopyObject): `400 BadRequest` "Object tags cannot be greater than 10" (unverified); `BucketBody`: `400 BadRequest` "Bucket tag count cannot be greater than 50" (unverified). Key empty or longer than 128, value longer than 256 — lengths counted in UTF-16 code units, as S3 stores tags in UTF-16 (documented) —, a character outside Unicode letters, digits, whitespace and `_ . : / = + - @`, a key starting with `aws:`, or a duplicate key → `400 InvalidTag`. `parse_tagging_header`: `k=v` pairs split on `&`, percent-decoded with `+` as space, `k` without `=` has value `""`, undecodable or duplicate → `400 InvalidArgument` "The header 'x-amz-tagging' shall be encoded as UTF-8 then URLEncoded URL query parameters without tag name duplicates.".

Digest gate: s3s does not check `Content-MD5` on XML bodies and drops the raw bytes after parsing, but it forwards HTTP request extensions into `S3Request::extensions` (`s3s-0.17.0/src/ops/mod.rs:102`). So `HttpService::call` reads the body of a `needs_body_digest` request (more than `XML_BODY_LIMIT` → hand-built `400 MaxMessageLengthExceeded`, like `post_object_not_implemented`), inserts `digest_body(..)` into the request extensions and passes `Body::from(bytes)` on. Handlers call `verify_body_digest`: `Content-MD5` present → must match (malformed → `InvalidDigest`, mismatch → `BadDigest`); an `x-amz-checksum-*` header present → must match (`BadDigest`); `required` and neither present → `400 InvalidRequest` "Missing required header for this request: Content-MD5". `required` is true for `PutBucketTagging` and `DeleteObjects`.

- [ ] **Step 1: Failing unit tests** in `tagging.rs`: `parses_header` (`"a=1&b=x%20y&c"` → `{a:1, b:"x y", c:""}`), `rejects_duplicate_header_keys`, `limits` (10 ok; 11 → `ObjectBody` InvalidTag, `ObjectHeader` BadRequest; 51 `BucketBody` BadRequest; 128-char key and 256-char value ok, 129/257 InvalidTag; key of 64 × `"𝄞"` (128 UTF-16 units) ok, 65 × `"𝄞"` InvalidTag; `"ключ"` ok; `"a*b"` InvalidTag; `"aws:x"` InvalidTag; duplicate InvalidTag). Store: `set_object_tags_keeps_etag_and_last_modified`, `tags_round_trip_and_survive_reopen`, `bucket_tags_round_trip`.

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
    // 11 tags, key of 129 chars, value of 257, key "aws:x", duplicate keys, key "a*b" → 400 "InvalidTag"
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
- [ ] **Step 4: Implement.** Flip `GetObjectTagging`, `PutObjectTagging`, `DeleteObjectTagging`, `GetBucketTagging`, `PutBucketTagging`, `DeleteBucketTagging`; add them to `plan_two_surface`. `PutBucketTagging` responds `S3Response { status: Some(StatusCode::NO_CONTENT), .. }` (s3s serializes 200 by default, `s3s-0.17.0/src/ops/generated/put_bucket_tagging.rs`). `put_object` parses `x-amz-tagging` into `meta.tags` (`parse_tagging_header`, then `validate_tags(.., TagSource::ObjectHeader)`; every later `x-amz-tagging` consumer does the same); remove its `reject`. Get output sets `tag_count` when non-zero; Head never. Add `check_*_tagging` guards to `unsupported.rs`. Remove `("x-amz-tagging", "a=b")` from `unsupported_headers_are_501`.
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** Remove `tagging, ` from the `unsupported-object-headers` sentence (cases.toml + README); add the `tagging-unsupported-inputs` line; Status list. `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-tagging.html` on `object_tag_limits` and `put_get_delete_object_tagging`.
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
- [ ] **Step 6: Docs** (deviation line, Status; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html` on `delete_objects_reports_each_key`, `quiet_mode_reports_only_errors`, `delete_objects_requires_content_md5`). **Commit** `feat: DeleteObjects`.

---

### Task 5: ListObjects (v1) and listing edge cases

**Files:**
- Create: `conformance/tests/list_v1.rs`
- Modify: `crates/mucket-store/src/list.rs`, `crates/mucket-s3/src/{lib.rs,op_table.rs,list_ops.rs,unsupported.rs}`, `conformance/tests/list_v2.rs`, `conformance/cases.toml`, `README.md`
- Test: `crates/mucket-store/tests/list.rs`, `conformance/tests/list_v1.rs`, `conformance/tests/list_v2.rs`

**Interfaces:**
- Consumes: `Store::list_objects`, `ListQuery`, `ListPage`, `url_encode`, `list_object`.
- Produces: `list_ops::list_objects` (v1); store rule (documented: "`CommonPrefixes` is filtered out from results if it is not lexicographically greater than the `StartAfter` value" — ListObjectsV2, and the same for v1 `marker`): when `start_after` (or v1 marker) lies at or inside a common prefix `cp` under the query's prefix and delimiter (i.e. `start_after` starts with `cp`), `cp` is not emitted and its whole subtree is skipped (cursor = successor of the `cp` subtree). This changes Plan 1's `start_after_inside_common_prefix` expectation (`"a/b"` no longer re-emits `"a/"`). Already covered by Plan 1 and not re-planned: `max-keys` 0 / > 1000 / negative, `encoding-type=url` on v2, bad continuation token, `fetch-owner`.

- [ ] **Step 1: Failing store tests.** `start_after_equal_to_common_prefix_skips_it`: fixture keys, delimiter `/`, `start_after = "a/"` → prefixes `["c/"]`, objects `["b","~","é"]`. Change the existing `start_after_inside_common_prefix` (`crates/mucket-store/tests/list.rs:151`) to assert prefixes `["c/"]` (was `["a/", "c/"]`), objects unchanged `["b","~","é"]`.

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
#[tokio::test] async fn start_after_inside_common_prefix_filters_it() {
    // delimiter "/", start-after "a/b" → CommonPrefixes ["c/"], keys ["b","~","é"]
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
- [ ] **Step 6: Docs.** `list-unsupported-inputs` sentence: `on ListObjectsV2` → `on ListObjects and ListObjectsV2` (cases.toml + README); Status. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html` on both start-after-prefix cases; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjects.html` on `list_v1_marker_pagination_without_delimiter` and `list_v1_next_marker_with_delimiter`. **Commit** `feat: ListObjects v1; a common prefix at or before start-after is skipped`.

---

### Task 6: Multipart — create, upload part, abort, list parts

**Files:**
- Create: `crates/mucket-store/src/multipart.rs`, `crates/mucket-s3/src/multipart_ops.rs`, `crates/mucket-store/tests/multipart.rs`, `conformance/tests/multipart.rs`
- Modify: `crates/mucket-store/src/{schema.rs,blob.rs,bucket.rs,error.rs,lib.rs}`, `crates/mucket-s3/src/{lib.rs,op_table.rs,checksum.rs,object_ops.rs,unsupported.rs,error.rs}`, `conformance/src/lib.rs`, `conformance/cases.toml`, `README.md`
- Test: as above

**Interfaces:**
- Consumes: `ObjectMeta`, `ChecksumKind` (Task 1), `parse_tagging_header` + `validate_tags(.., TagSource::ObjectHeader)` (Task 3), `stored_storage_class` (Task 1), `Hasher`, `claimed`, `verify`, `body_error`, `parse_content_md5`.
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

Upload ids: `format!("{seq:016x}{random:032x}")` with `seq` from `counters.seq` (bumped in the create transaction), so byte order of upload ids is initiation order (Task 9 relies on it). An upload is addressed by (bucket, key, upload id): a matching id under another key is `NoSuchUpload`. `upload_part` order: `install` the blob → transaction: upload exists for (bucket, key) else `NoSuchUpload`; `DELETE FROM parts … RETURNING blob_id` for that part number, then `INSERT` the new row → commit → unlink the old blob; on any error unlink the new blob. `abort_upload` deletes the upload (cascade) and unlinks the part blobs immediately after commit (a crash in between leaves orphans for GC). `delete_bucket` deletes the bucket's `parts`/`uploads` rows in its transaction before `DELETE FROM buckets` (the FK would refuse otherwise); in-progress uploads do not make a bucket non-empty. `referenced_blob_ids` adds `parts.blob_id`.

- [ ] **Step 1: Failing store tests** (`tests/multipart.rs`, fsync off, tiny parts — the store does not enforce part sizes):

```rust
#[tokio::test] async fn upload_survives_reopen() { /* create, upload part 1, drop, reopen → list_parts has part 1, same etag/size/crc64nvme/last_modified */ }
#[tokio::test] async fn reupload_replaces_and_unlinks_old_part() { /* part 2 twice → one row, second etag, one blob file (the second) */ }
#[tokio::test] async fn abort_unlinks_part_blobs() { /* 3 parts, abort → no files immediately; list_parts → Err(NoSuchUpload); reopen → still NoSuchUpload */ }
#[tokio::test] async fn upload_part_after_abort_leaves_no_blob() { /* abort, then upload_part → Err(NoSuchUpload); no files; tmp/ empty */ }
#[tokio::test] async fn wrong_key_is_no_such_upload() {}
#[tokio::test] async fn gc_keeps_aged_blobs_of_open_upload() {
    // gc_grace 3600 s (open_with_grace); upload parts 1, 2; set every file under the bucket dir to mtime now − 2 h
    // (fs::File::set_modified, as pending_blob_held_past_grace_survives_gc in tests/object.rs);
    // gc() → blobs_removed 0; both files exist; drop, reopen, gc() again → blobs_removed 0; list_parts → [1, 2], same etags
}
#[tokio::test] async fn crash_after_part_install_leaves_unlisted_orphan() {
    // gc_grace 3600 s; create upload, upload part 1 normally
    // simulate a crash between rename and commit: begin_blob, write b"orphan", finish → id = file name of tmp_path();
    //   create_dir_all(bucket_dir/id[..2]); fs::rename(tmp_path, bucket_dir/id[..2]/id); drop the PendingBlob; drop the store
    // reopen: list_parts → [1] only; gc() → blobs_removed 0 (orphan is fresh)
    // age only the orphan to now − 2 h → gc() → blobs_removed 1, orphan gone, part 1's file kept;
    // age part 1's file too → gc() → blobs_removed 0; list_parts → [1]
}
#[tokio::test] async fn abort_leftover_blobs_are_collected() {
    // simulate a crash between Abort's commit and its unlinks: upload parts 1, 2; copy each part file's bytes aside;
    // abort; write the bytes back at the same paths (state after the crash); reopen with gc_grace 3600 s
    // fresh → gc() removes 0; age both → gc() → blobs_removed 2; list_parts → Err(NoSuchUpload)
}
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
- [ ] **Step 6: Docs** (deviation, Status; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html` on `create_upload_part_abort`). **Commit** `feat: multipart create, upload part, abort, list parts`.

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
impl Store { pub(crate) async fn release(&self, bucket_uuid: &str, removed: Removed); } // unlink now, or mark the pin for release
pub(crate) struct ReadPins;      // Mutex<HashMap<i64 /*seq*/, Pin>>; Pin { readers: usize, bucket_uuid: String,
                                 //   blob_ids: Vec<String>, release_on_last_drop: bool }
impl ReadPins { pub(crate) fn pinned_blob_ids(&self) -> std::collections::HashSet<String>; }
// Inner gains `pins: Arc<ReadPins>`; a reader's pin guard holds only that Arc (not the Store), so the
// LOCK file is released when the Store is dropped even while a guard is leaked.
// mucket-s3 checksum.rs
pub fn combine(algo: Algo, parts: &[(&str, u64)]) -> S3Result<String>;   // CRC32/CRC32C/CRC64NVME only; base64 in, base64 out
```

`put_object_if`, `delete_object`, `delete_objects` and `complete_upload` all remove the previous version through `remove_latest` and free blobs through `release`. `referenced_blob_ids` adds `version_parts.blob_id`. `gc_prefix_dir` removes a candidate only if it is neither in `referenced_blob_ids` nor in `pins.pinned_blob_ids()`, read after the reference query (see "GC and pins").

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

Reader algorithm: in one read snapshot load the latest row and, for `parts_count IS NOT NULL`, all `version_parts` rows ordered by `part_number`; take a pin on `seq` carrying the manifest's blob ids; in a fresh snapshot check the `(bucket_id, key, seq)` row still exists, else drop the pin and retry (up to `GET_ATTEMPTS`). `into_stream` skips parts wholly before `range.start`, opens each needed part file lazily, seeks within the first, and limits the last. `release` locks `ReadPins`: seq pinned → set `release_on_last_drop`; else unlink. The last pin's `Drop` unlinks the pin's blobs if `release_on_last_drop` (via `spawn_blocking` when a runtime is present, inline otherwise). Missing part file mid-stream → `io::Error` → the connection is aborted.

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
#[tokio::test] async fn gc_keeps_aged_manifest_blobs() {
    // gc_grace 3600 s; complete parts [1, 2, 3]; age every file under the bucket dir to now − 2 h;
    // gc() → blobs_removed 0; drop, reopen, gc() → 0; read back == p1+p2+p3
}
#[tokio::test] async fn gc_skips_blobs_pinned_by_reader() {
    // gc_grace 3600 s; complete 3 parts × 64 KiB; age all files 2 h; get_object → hold reader; delete_object;
    // gc() → blobs_removed 0; stream the reader → original bytes; drop it → no files under the bucket dir
}
#[tokio::test] async fn deferred_unlink_lost_in_crash_is_collected() {
    // gc_grace 3600 s; complete 2 parts; get_object → reader; delete_object (unlink deferred to the pin);
    // std::mem::forget(reader) (the pin never drops, as in a crash); drop the store; reopen (LOCK is free)
    // → head_object Err(NoSuchKey); both part files still exist; gc() → 0 (fresh); age them → gc() → blobs_removed 2
}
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
    // If-Match: <current ETag> → 200; new key with If-None-Match: * → 200; If-Match on a key that does not exist → 404 "NoSuchKey"
}
#[tokio::test] async fn complete_if_none_match_after_delete_is_conflict() {   // AWS only
    // put key; Create; UploadPart 1; DeleteObject key; Complete with If-None-Match: * → 409 "ConditionalRequestConflict"
}
#[tokio::test] async fn complete_if_none_match_after_delete_current_behavior() {   // Mucket only
    // same sequence → 200; GET returns the uploaded part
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
- [ ] **Step 4: Implement.** Flip `CompleteMultipartUpload`. Add `crc-fast = "=1.10.0"` to mucket-s3 (`combine` folds `crc_fast::checksum_combine(algorithm, acc, part, part_len)`, `crc-fast-1.10.0/src/lib.rs:1054`; CRC32 → `Crc32IsoHdlc`, CRC32C → `Crc32Iscsi`, CRC64NVME → `Crc64Nvme`). `get_object` handler: `reader.into_stream(start..start + len, READ_CHUNK)` wrapped in `StreamingBlob`. `check_complete_multipart_upload`: SSE-C, `x-amz-request-payer`, any `CompletedPart` or header checksum (until Task 10) → 501. `to_s3_error`: `NoSuchUpload`, `InvalidPart`, `PreconditionFailed` map to the same-named codes. Store deps: `bytes`, `futures-util`, `tokio-util` (`ReaderStream`).
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** Extend the `multipart-unsupported-inputs` sentence: `on UploadPart, CompleteMultipartUpload and ListParts for SSE-C and x-amz-request-payer` → `on UploadPart, CompleteMultipartUpload and ListParts for SSE-C and x-amz-request-payer, and on CompleteMultipartUpload for part and object checksums` (cases.toml + README); new deviation on the `complete_if_none_match_after_delete` pair: `complete-if-none-match-after-delete: Mucket completes a multipart upload with If-None-Match: * when the key was deleted while the upload was in progress; S3 answers 409 ConditionalRequestConflict and the upload must be restarted`; Status. `# source:` comments — `https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html` on `complete_validation`, `mp_object_size_header`, `complete_conditional_writes`; `https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html` on the after-delete pair; `https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html` on `last_modified_is_initiation_time`; `https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html` on `default_checksum_of_multipart_object`. **Commit** `feat: CompleteMultipartUpload; multipart objects read through a part manifest`.

---

### Task 8: Restart and crash safety for multipart

Pins the restart-safety invariant (Global Constraints) end to end. No production code is expected beyond what Tasks 6–7 planned (the GC/pin rule, the part-replacement SQL); a failure here is a defect in Task 6 or 7 to fix in this task's commit.

**Files:**
- Create: `crates/mucket/tests/multipart_restart.rs`
- Modify: `crates/mucket/tests/common/mod.rs` (`begin_upload_part`), `crates/mucket/Cargo.toml` (dev-dependency `md-5.workspace = true`), `crates/mucket-store/tests/multipart.rs`
- Test: `crates/mucket/tests/multipart_restart.rs`, `crates/mucket-store/tests/multipart.rs`

**Interfaces:**
- Consumes: Task 6/7 store API (`create_upload`, `upload_part`, `list_parts`, `complete_upload`, `completed_version`, `abort_upload`, `get_object`), `Mucket`, `Settings` pattern and `has_tmp_data` from `crates/mucket/tests/{restart.rs,common/mod.rs}`.
- Produces (test helpers only):

```rust
// crates/mucket/tests/common/mod.rs — begin_upload's head-writing moves into a private
// `send_presigned_head(addr, &PresignedRequest, len) -> TcpStream` shared by both
pub async fn begin_upload_part(client: &Client, addr: SocketAddr, bucket: &str, key: &str, upload_id: &str,
    part_number: i32, len: usize) -> TcpStream;
// crates/mucket/tests/multipart_restart.rs
fn pattern(len: usize, seed: u8) -> Vec<u8>;                       // byte i = (i as u8).wrapping_mul(31).wrapping_add(seed)
fn multipart_etag(parts: &[&[u8]]) -> String;                      // "\"" + hex(md5(md5(p1)‖…‖md5(pn))) + "-n\""
async fn upload_part(client: &Client, bucket: &str, key: &str, upload_id: &str, n: i32, body: &[u8]) -> String; // ETag
async fn restart(settings: &Settings, old: Mucket, stop: Signal, logs: &Path, name: &str) -> Mucket;
// sends `stop`; SIGKILL → exit by signal 9; SIGTERM → exit code 0; then starts `name` and waits healthy
```

`Settings` here is a copy of the one in `restart.rs` (test binaries do not share modules other than `common`); `fsync` stays at its default `true`. Parts: `P1 = pattern(5 MiB, 1)`, `P2 = pattern(5 MiB, 2)`, `P3 = pattern(1 MiB, 3)`, `P2B = pattern(5 MiB, 4)`.

- [ ] **Step 1: Failing process-level tests** (`multipart_restart.rs`, real binary, same data dir across restarts):

```rust
async fn parts_survive_restart(stop: Signal) {
    // create bucket "mp"; Create key "big"; upload P1, P2 → e1, e2
    // restart(stop) → ListParts: [1, 2] with ETags [e1, e2], sizes [5242880, 5242880], LastModified equal to before
    // upload P3 → e3; Complete [(1,e1),(2,e2),(3,e3)] → ETag == multipart_etag(&[P1,P2,P3]) (ends "-3\"")
    // GET: Content-Length 11534336, md5(body) == md5(P1‖P2‖P3), ETag same
}
#[tokio::test] async fn parts_survive_sigkill() { parts_survive_restart(Signal::SIGKILL).await }
#[tokio::test] async fn parts_survive_sigterm() { parts_survive_restart(Signal::SIGTERM).await }
#[tokio::test] async fn replaced_part_after_restart_wins() {
    // upload P1, P2 → e1, e2; SIGKILL; restart; upload P2B as part 2 → e2b (≠ e2)
    // ListParts → [(1,e1),(2,e2b)]; Complete with (2,e2) → 400 "InvalidPart", ListParts still 200
    // Complete [(1,e1),(2,e2b)] → ETag == multipart_etag(&[P1,P2B]); md5(GET body) == md5(P1‖P2B)
    // files under data/blobs: exactly 2 regular files (P2's blob was unlinked when replaced)
}
#[tokio::test] async fn completed_upload_survives_sigkill() {
    // upload P1, P2, P3; Complete → etag; SIGKILL immediately after the response; restart
    // GET → md5 equal, ETag == etag; GET Range "bytes=5242879-5242880" → [P1[5242879], P2[0]] (206)
    // ListParts → 404 "NoSuchUpload"; the same Complete again → 200, ETag == etag (retry after restart)
}
#[tokio::test] async fn aborted_upload_stays_aborted_after_sigkill() {
    // upload P1; Abort → 204; SIGKILL; restart → ListParts 404 "NoSuchUpload"; UploadPart 404 "NoSuchUpload";
    // Abort again → 404 "NoSuchUpload"; no regular files under data/blobs; HEAD key → 404
}
#[tokio::test] async fn upload_part_killed_mid_body_leaves_previous_state() {
    // upload P1 → e1; begin_upload_part(part 1, len 16 MiB) and begin_upload_part(part 2, len 16 MiB);
    // write 256 KiB chunks to both until sent ≥ 4 MiB each and has_tmp_data(data dir); SIGKILL; restart
    // tmp/ empty (as data_survives_sigkill_during_upload); ListParts → [(1, e1)] only
    // upload P2 → 200; Complete [(1,e1),(2,e2)] → 200; md5(GET body) == md5(P1‖P2)
}
```

- [ ] **Step 2: Failing store test** (`tests/multipart.rs`):

```rust
#[tokio::test] async fn reopen_between_every_step_preserves_state() {
    // fsync on (StoreOptions::default() with gc_grace 3600 s); after each step drop the Store and Store::open the same dir:
    // create_upload → reopen → list_parts: upload present, no parts
    // upload_part 1 → reopen → [1] with the same etag, size, crc64nvme
    // upload_part 2 → reopen → [1, 2]; upload_part 2 again (replacement) → reopen → [1, 2'] and one blob file per part
    // complete_upload [1, 2'] → reopen → get_object bytes == p1+p2', completed_version Some(v) with v.etag == the
    //   complete's etag, list_parts Err(NoSuchUpload); gc() after ageing every file 2 h → blobs_removed 0
    // second upload on the same key: create, upload_part 1, abort_upload → reopen → list_parts Err(NoSuchUpload),
    //   the completed object unchanged, gc() after ageing → blobs_removed 0
}
```

- [ ] **Step 3: Run** `cargo test -p mucket --test multipart_restart && cargo test -p mucket-store --test multipart reopen_between` → FAIL only if Tasks 6–7 deviate from the invariant (the store test passes once Tasks 6–7 are right; the process tests fail to compile until the helpers exist).
- [ ] **Step 4: Implement** `begin_upload_part` (presigned `upload_part()` with `upload_id`/`part_number`, same raw-TCP head as `begin_upload`) and the test helpers; fix any invariant violation the tests expose in the Task 6/7 code.
- [ ] **Step 5: Run** the Step 3 commands → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `test: multipart restart and crash safety`.

---

### Task 9: ListMultipartUploads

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

Order is `(key, upload_id)` (= initiation order within a key, Task 6; documented: sorted by key, then by initiation time). Lower bound: `key_marker` with `upload_id_marker` → rows after `(key_marker, upload_id_marker)`; `key_marker` alone → keys after `key_marker`; `upload_id_marker` without `key_marker` is ignored (documented). Delimiter grouping and seek past a common prefix as in `list.rs` — a common prefix not greater than `key_marker` is not emitted (documented, same rule as Task 5); entries (uploads + prefixes) count toward `max_uploads`. When truncated, `next_key_marker`/`next_upload_id_marker` = last upload's key/id (or the common prefix and no id). `encoding-type=url` encodes `Delimiter`, `KeyMarker`, `Prefix`, `NextKeyMarker` and `Key` (documented), never upload ids.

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
#[tokio::test] async fn list_uploads_encoding_type_url() { /* key "sp ace/ü+" → Key, Prefix, Delimiter, KeyMarker, NextKeyMarker encoded; UploadId as is */ }
#[tokio::test] async fn finished_uploads_are_not_listed() { /* completed and aborted uploads absent */ }
```

- [ ] **Step 3: Run** `cargo test -p conformance --test multipart list_uploads` → FAIL.
- [ ] **Step 4: Implement.** Flip `ListMultipartUploads`; `check_list_multipart_uploads` (expected owner, request payer → 501, adding `ListMultipartUploads` to the `multipart-unsupported-inputs` sentence's request-payer list). `Target::destroy_bucket` first lists and aborts every upload in the bucket (works on both targets).
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs** (sentence, Status; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html` on every case of this task except `finished_uploads_are_not_listed`). **Commit** `feat: ListMultipartUploads`.

---

### Task 10: Multipart checksums — composite and full-object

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
- Complete: a `CompletedPart` checksum must equal the stored one (`InvalidPart`); in a COMPOSITE upload every `CompletedPart` must carry its checksum (documented as required) — missing → `400 InvalidRequest` (code unverified); a COMPOSITE upload whose listed part numbers are not exactly 1..=N → completes normally in Mucket (S3 answers HTTP 500, documented; deviation below); a `CompletedPart` checksum in an upload without algorithm → `400 InvalidRequest` "Checksum Type mismatch occurred, expected checksum Type: null, actual checksum Type: <y>" (unverified); `x-amz-checksum-type` header ≠ upload's → `400 BadDigest` (documented). Object checksum: COMPOSITE → `composite(X, parts)`; FULL_OBJECT → `combine(X, parts)`; an `x-amz-checksum-<x>` header on Complete must equal the object checksum — for FULL_OBJECT the combined value (`BadDigest`, documented), for COMPOSITE the `…-N` value (`BadDigest`, observed in s3-tests `test_multipart_checksum_sha256`). Upload without algorithm: an `x-amz-checksum-{crc32,crc32c,sha1,sha256}` header on Complete is accepted, not validated and not stored (documented S3 behavior, so not an accept-and-ignore of an unimplemented input); `x-amz-checksum-crc64nvme` there must equal the default CRC64NVME (`BadDigest`, unverified). `version_parts.checksum_value` keeps each part's value.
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
    // COMPOSITE SHA256 header "bad" on Complete → 400 "BadDigest"; the right "<b64>-1" value → 200 and echoed;
    // x-amz-checksum-type FULL_OBJECT on Complete of a COMPOSITE upload → 400 "BadDigest";
    // COMPOSITE CRC32 upload, Complete with one CompletedPart lacking ChecksumCRC32 → 400 "InvalidRequest";
    // CompletedPart ChecksumCRC32 in an upload created without algorithm → 400 "InvalidRequest"
}
#[tokio::test] async fn complete_header_checksum_without_algorithm_is_ignored() {
    // Create without algorithm; 1 part; Complete with x-amz-checksum-sha256 "AAAA…=" (wrong) → 200;
    // HEAD with checksum mode → x-amz-checksum-crc64nvme of the body, FULL_OBJECT; no x-amz-checksum-sha256
}
#[tokio::test] async fn composite_nonconsecutive_parts_is_500() {          // AWS only
    // Create CRC32 (COMPOSITE); upload parts 1 and 3 with checksums; Complete [1, 3] with checksums → 500
}
#[tokio::test] async fn composite_nonconsecutive_parts_current_behavior() { // Mucket only
    // same → 200; ChecksumCRC32 == composite(CRC32, [c1, c3]) ending "-2"; body == p1+p3
}
```

Deviation on the last pair: `composite-checksum-nonconsecutive-parts: Mucket completes a composite-checksum multipart upload whose part numbers are not consecutive from 1; S3 fails it with HTTP 500`.

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib checksum && cargo test -p conformance --test multipart_checksums` → FAIL.
- [ ] **Step 4: Implement** per the rules; remove the checksum 501s from `check_create_multipart_upload` and `check_complete_multipart_upload` (MD5/SHA512/XXHASH stay 501 through `UNSUPPORTED`); drop the checksum inputs from `multipart_unsupported_inputs_are_501`.
- [ ] **Step 5: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** `multipart-unsupported-inputs`: delete `x-amz-checksum-algorithm and x-amz-checksum-type, ` and `, and on CompleteMultipartUpload for part and object checksums` (cases.toml + README); add the `composite-checksum-nonconsecutive-parts` line. `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html` on `invalid_algorithm_and_type_combinations`, `crc64nvme_defaults_to_full_object`, `full_object_crc32c`, `complete_header_checksum_without_algorithm_is_ignored` and the nonconsecutive pair; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html` on `complete_checks_checksums`. **Commit** `feat: composite and full-object multipart checksums`.

---

### Task 11: partNumber on GetObject/HeadObject; GetObjectAttributes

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

Deviations: `object-attributes-etag-quoted: s3s serializes every XML ETag with quotes, so GetObjectAttributes returns a quoted ETag; S3 returns it unquoted there` on the ETag pair (evidence: Ceph s3-tests `test_get_object_attributes`, research item 3); `object-attributes-unsupported-inputs: Mucket answers 501 NotImplemented for versionId, SSE-C and x-amz-request-payer on GetObjectAttributes; AWS applies them` on the last. Not pinned: S3's `416 InvalidPartNumber` body also carries `<ActualPartCount>` (observed); s3s error bodies cannot carry extra elements, so Mucket's omits it and no test asserts it.

- [ ] **Step 2: Run** `cargo test -p mucket-store --test multipart && cargo test -p conformance --test multipart --test attributes` → FAIL.
- [ ] **Step 3: Implement.** Flip `GetObjectAttributes`. Remove `partNumber` from `check_read_input!`. Head uses `head_part`, Get uses `ObjectReader::part_range`.
- [ ] **Step 4: Run** → PASS; workspace → PASS. fmt + clippy.
- [ ] **Step 5: Docs.** `unsupported-object-headers`: `for versionId, partNumber and SSE-C on GetObject` → `for versionId and SSE-C on GetObject` (cases.toml + README); new deviation lines; Status. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectAttributesParts.html` on `attributes_object_parts`; `# source: https://bugs.launchpad.net/swift/+bug/1735284` on `part_number_on_single_part_object`; `# source: https://github.com/ceph/s3-tests/blob/master/s3tests/functional/test_s3.py` on the ETag pair. **Commit** `feat: partNumber reads and GetObjectAttributes`.

---

### Task 12: CopyObject

**Files:**
- Create: `crates/mucket-s3/src/copy_ops.rs`, `conformance/tests/copy.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,unsupported.rs,object_ops.rs}`, `conformance/tests/storage_class.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `copy_ops.rs`, `conformance/tests/copy.rs`

**Interfaces:**
- Consumes: `get_object` + `ObjectReader::into_stream`, `begin_blob`, `put_object_if`, `Conditionals::evaluate`, `parse_tagging_header` + `validate_tags(.., TagSource::ObjectHeader)`, `stored_storage_class`, `Hasher`, the shared metadata macro (Task 6).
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

Rules: `CopySource::AccessPoint`/`Outpost` or a `version_id` → 501. Metadata directive `COPY` (default) copies content type, system headers and user metadata, ignoring the request's; `REPLACE` takes them from the request; another value → `400 InvalidArgument` "Unknown metadata directive.". Tagging directive `COPY` (default) copies source tags (an `x-amz-tagging` header is ignored — unverified); `REPLACE` uses `x-amz-tagging` (absent → no tags); other → `InvalidArgument`. Storage class is the request's or STANDARD — never copied (documented). Checksum: request `x-amz-checksum-algorithm`, else the source's algorithm, else CRC64NVME; recomputed while copying, always FULL_OBJECT; ETag is the MD5 of the copied bytes (no `-N`). Copy to the same bucket and key with directive `COPY` and no storage-class, `x-amz-server-side-encryption` or `x-amz-checksum-algorithm` header → `400 InvalidRequest` "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes.". Bytes stream from the source reader into a `BlobWriter` (no `copy_file_range`, see Decisions); the source stays pinned/open, so copying onto itself is safe.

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
- [ ] **Step 6: Docs** (deviation, Status; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html` on `copy_copies_bytes_metadata_and_tags`, `metadata_directive_replace`, `copy_source_conditionals`, `copy_checksum_algorithm`, `copy_from_archive_class_is_invalid_object_state`). **Commit** `feat: CopyObject`.

---

### Task 13: UploadPartCopy

**Files:**
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,copy_ops.rs,multipart_ops.rs,unsupported.rs}`, `conformance/tests/copy.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `copy_ops.rs`, `conformance/tests/copy.rs`

**Interfaces:**
- Consumes: `open_copy_source`, `check_copy_source_size`, `Store::upload_part`, `NewPart`, upload checksum rules (Task 10).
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

### Task 14: Benchmark hook and Docker smoke — multipart paths used outside the test suite

**Files:**
- Modify: `conformance/tests/multipart.rs`, `conformance/cases.toml`, `scripts/bench.sh` (header comment only), `docs/benchmarks.md` (only if it exists), `conformance/examples/smoke.rs`, `scripts/docker-smoke.sh`
- Test: `conformance/tests/multipart.rs`

**Interfaces:**
- Consumes: Tasks 6, 7 and 9. Mirrors `bench/src/main.rs` `put_multipart`/`upload_parts` (lines 160–262): `create_multipart_upload` with no checksum options, `upload_part().content_length(len).body(stream)`, `complete_multipart_upload` with `CompletedPart { e_tag, part_number }` only, `abort_multipart_upload` on failure.
- Produces: smoke client subcommands `mp-begin BUCKET KEY` (create bucket if absent, CreateMultipartUpload, UploadPart 1 = 5 MiB of `body()`'s pattern; last stdout line `upload-id <id>`) and `mp-finish BUCKET KEY UPLOAD_ID` (ListParts must list exactly part 1; UploadPart 2 = 1 MiB; Complete; GET must equal part 1 ‖ part 2, else `Err`). The smoke client is a small `aws-sdk-s3` example, so this is cheap.

- [ ] **Step 1: Write the test** `three_part_8_mib_upload_round_trips` (ops `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `GetObject`, `HeadObject`): parts of 8 MiB, 8 MiB, 4 MiB of a non-repeating pattern (byte `i % 251`), uploaded concurrently (2 in flight, like `--part-concurrency 2`) through the SDK calls above; Complete → ETag ends `-3"`; HEAD Content-Length 20971520; GET body identical.
- [ ] **Step 2: Run** `cargo test -p conformance --test multipart three_part_8_mib_upload_round_trips` → PASS (it is a regression pin for an already-built path; if it fails, the failure is a defect in Tasks 6–7 to fix there).
- [ ] **Step 3: Docs.** `scripts/bench.sh` line 17: drop ` (expected to fail until supported)`. If `docs/benchmarks.md` exists and has an entry marked pending on multipart support, replace that marker with the command that runs it (`PHASES=MP scripts/bench.sh`) and a pointer to this test; if it does not exist, change nothing else. Do not run the benchmark.
- [ ] **Step 4: Docker smoke spans a restart with an open multipart upload.** Add `mp-begin`/`mp-finish` to `conformance/examples/smoke.rs` (usage string updated). In `scripts/docker-smoke.sh`, section `== restart keeps data`: before `stop a`, `upload_id="$(smoke a smokekey smokesecret mp-begin keep mp.bin | sed -n 's/^upload-id //p')"` and `[[ -n "${upload_id}" ]] || fail "mp-begin printed no upload id"`; after the restarted container is healthy, `smoke a smokekey smokesecret mp-finish keep mp.bin "${upload_id}"`. Verify with `bash -n scripts/docker-smoke.sh` and `cargo build -p conformance --example smoke`; do not run Docker (Global Constraints) — the owner runs `scripts/docker-smoke.sh`.
- [ ] **Step 5: Run** `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `test: multipart path used by mucket-bench and the Docker smoke restart`.

---

## Decisions made while planning

1. **Part blobs are referenced, never concatenated** (spec §7 "stores a manifest of part blobs — no concatenation"). Complete is metadata-only. Cost if wrong: none expected; a concatenating design would need a keep-alive Complete for large uploads.
2. **Multipart reads pin the version instead of holding one fd per part.** Spec §7 requires in-flight GETs to survive deletes; a 10,000-part object would need 10,000 fds. Pins defer unlinks in memory and also shield their blobs from GC (`pinned_blob_ids`); a crash drops them and leaves orphans for GC. Cost if wrong: a bug in the pin/recheck protocol truncates a concurrent GET — covered by `multipart_reader_survives_overwrite_and_delete` and `gc_skips_blobs_pinned_by_reader`, but the re-check race is reviewed, not tested.
3. **The full manifest (≤ 10,000 rows, ~0.8 MB worst case) is loaded per multipart GET.** Memory scales with part count, not object size. Cost: many concurrent GETs of 10,000-part objects use tens of MB.
4. **`FORMAT_VERSION` stays 1; a schema-id in `PRAGMA application_id` refuses data dirs from older builds** (`StaleSchema`). Without it a pre-Plan-2 dir would open and fail at the first query with 500s. Existing dev data dirs must be emptied. Cost: one new error variant.
5. **Upload ids embed the global `seq`** (`{seq:016x}{random:032x}`), so id order equals initiation order and `ListMultipartUploads`' two documented orderings (key then initiation time; `upload-id-marker` compared lexicographically) agree.
6. **Abandoned uploads are kept forever; `DeleteBucket` succeeds with uploads in progress and discards them.** S3 has no expiry without lifecycle (a non-goal). Research item 1: the AWS DeleteBucket page requires only objects, versions and delete markers to be gone and states the in-progress-upload restriction for directory buckets only — inferred, still unverified. Cost if wrong: `delete_bucket_with_upload_in_progress` flips to 409 `BucketNotEmpty` after the AWS pass.
7. **Uploads without a checksum algorithm get a CRC64NVME FULL_OBJECT checksum** (combined from per-part CRC64NVME), consistent with single PUT. **Resolved** (documented, research item 4). Still unverified: the "expected checksum Type: null" rejection of `CompletedPart` checksums on such uploads; new from research: checksum headers on Complete of such uploads are accepted and ignored (documented) — Task 10.
8. **Completed multipart objects take Last-Modified from the upload's initiation.** **Resolved** (documented, `UsingMetadata.html`: "For multipart uploads, the object creation date is the date of initiation of the multipart upload").
9. **Retried Complete returns 200 with the existing ETag** while the key's latest version still came from that upload (`versions.upload_id`); otherwise `NoSuchUpload`. 200-on-retry observed (Ceph s3-tests `test_multipart_upload_small`); how long S3 keeps answering 200 is unknown — unverified.
10. **A common prefix at or before start-after/marker/key-marker is not emitted and its subtree is skipped.** **Resolved** (documented in ListObjects, ListObjectsV2 and ListMultipartUploads: "`CommonPrefixes` is filtered out from results if it is not lexicographically greater than the …"; v1 `NextMarker` = last common prefix observed in s3-tests `test_bucket_list_delimiter_prefix`). **Contradicts the previous plan and Plan 1:** a start-after inside a prefix no longer re-emits it — Task 5 changes `start_after_inside_common_prefix`.
11. **XML-body digest gate in `server.rs`** for `PUT ?tagging` and `POST ?delete`, because s3s neither checks `Content-MD5` on XML bodies nor keeps the bytes; results reach handlers via request extensions (`s3s-0.17.0/src/ops/mod.rs:102`). The body is read before authentication — the same exposure as s3s's own XML buffering.
12. **CopyObject/UploadPartCopy stream through `BlobWriter`** rather than `copy_file_range` (spec §7 mentions the latter): the copy must compute the new MD5 ETag and checksum anyway, and multipart sources span files. No keep-alive body (s3s has one only for Complete), so a 5 GiB copy at ~125 MiB/s (~40 s) stays under boto3's 60 s read timeout but not much more.
13. **Storage classes accepted:** the eight general-purpose-bucket classes in `STORAGE_CLASSES`; `OUTPOSTS`, `EXPRESS_ONEZONE`, `SNOW`, `FSX_*`, `AWS_BACKUP_*` and wrong case → `InvalidStorageClass`. GLACIER_IR is readable on S3 too, so only GLACIER/DEEP_ARCHIVE reads are a deviation. The rejection of `OUTPOSTS`, `EXPRESS_ONEZONE`, `SNOW`, `FSX_*`, `AWS_BACKUP_*` on a general purpose bucket is unverified (they are valid enum values in the API; nothing documents what a general purpose bucket answers).
14. **Error codes after research** (details and URLs in "AWS behaviour research"): resolved — `InvalidStorageClass` 400, `InvalidObjectState` 403 on archived GET, `EntityTooSmall`/`InvalidPart`/`InvalidPartOrder` 400 on Complete, `NoSuchUpload` 404 on Abort of an unknown/finished id, `412 PreconditionFailed` and `404` on conditional writes, `BadDigest` for an `x-amz-checksum-type` mismatch on Complete (was `InvalidRequest` — changed), GetObjectAttributes `Parts` only with a checksum algorithm, `InvalidTag` for > 10 tags in PutObjectTagging (was `BadRequest` — changed), `416 InvalidPartNumber` (observed), `MalformedXML` on an empty Complete (observed), unquoted GetObjectAttributes ETag (observed). Still unverified: `BadRequest` for > 10 tags in `x-amz-tagging` and > 50 bucket tags; `PutBucketTagging` 204; `MalformedXML` (not just 400) for > 1000 DeleteObjects keys; `501` for `If-None-Match: <etag>` (AWS documents only `*`; Ceph s3-tests expect ETag semantics) and for both conditional headers on one PUT; `x-amz-tagging` ignored under tagging directive `COPY`; `InvalidArgument` (vs s3-tests' `InvalidRange`) for an out-of-bounds copy-source range; `InvalidRequest` for a COMPOSITE Complete missing a part checksum.
15. **Spec vs code:** none contradict for this scope. Spec §5 lists `versionId` on Copy-source/tagging/attributes under Versioning — left `501` for Plan 3. Conditional `If-Match`/`If-None-Match` on CopyObject (supported by S3 — documented in `conditional-writes.html` — but not in spec §5) stays `501` under `copy-unsupported-inputs`.
16. **Restart safety: what changed in the design.** Checked each clause of the invariant against the write/commit order. Held as planned: acknowledgement after a durable commit (`synchronous=FULL` + WAL + blob/dir fsync with `fsync = true`), part/abort/complete atomicity, durable upload ids and `versions.upload_id` for retried Completes, tmp files swept at open, `referenced_blob_ids` covering `parts` and `version_parts`. Did not hold, fixed: (a) GC consulted only SQLite, so the hourly GC could delete a part blob of a deleted/overwritten multipart object that an in-flight GET (opening parts lazily) still needed, once the blob was older than grace — GC now also skips `ReadPins::pinned_blob_ids()`; (b) `INSERT OR REPLACE … RETURNING` returns the new row, so a replaced part's old blob id was lost and the blob leaked until GC — now `DELETE … RETURNING` + `INSERT`; (c) the pin guard must not hold the `Store` (else a leaked guard keeps the LOCK) — it holds only `Arc<ReadPins>`. Tests only (no design change): every other clause, pinned in Tasks 6–8.

---

## AWS behaviour research

Desk research of 2026-11-27 (no AWS account). Confidence: **doc** = documented by AWS; **obs** = observed and quoted by third parties (Ceph s3-tests, bug reports with captured S3 responses); **inf** = inferred; **unverified** = nothing found or sources conflict — the plan's choice is kept. Every case stays `verified = false`; the Plan 7 AWS run is the authority. URLs used: [DB] `https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucket.html`, [LO1] `…/API/API_ListObjects.html`, [LO2] `…/API/API_ListObjectsV2.html`, [GOA] `…/API/API_GetObjectAttributes.html`, [GOAP] `…/API/API_GetObjectAttributesParts.html`, [CMU] `…/API/API_CompleteMultipartUpload.html`, [AMU] `…/API/API_AbortMultipartUpload.html`, [LMU] `…/API/API_ListMultipartUploads.html`, [GO] `…/API/API_GetObject.html`, [CO] `…/API/API_CopyObject.html`, [DO] `…/API/API_DeleteObjects.html`, [POT] `…/API/API_PutObjectTagging.html`, [ERR] `…/API/API_Error.html`, [CIU] `https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html`, [MPU] `…/userguide/mpuoverview.html`, [CW] `…/userguide/conditional-writes.html`, [TAG] `…/userguide/object-tagging.html`, [META] `…/userguide/UsingMetadata.html`, [S3T] `https://github.com/ceph/s3-tests/blob/master/s3tests/functional/test_s3.py`, [SWIFT] `https://bugs.launchpad.net/swift/+bug/1735284`, [RCLONE] `https://forum.rclone.org/t/s3-larger-than-the-maximum-allowable-size-for-a-copy-source/11684`, [DELL] `https://www.dell.com/support/kbdoc/en-uk/000299507/awscli-fails-with-missing-content-md5`, [CM] `https://dev.classmethod.jp/articles/tsnote-s3-last-modified-multipart-uploads-001`.

| # | Question | Answer (→ plan effect) | Source | Confidence |
|---|---|---|---|---|
| 1 | DeleteBucket with only in-progress uploads | Succeeds; only objects/versions/markers must be gone; the upload restriction is stated for directory buckets only (→ kept, Task 6) | DB, AMU, LMU | inf |
| 2a | Common prefix equal to start-after / marker | Not emitted ("filtered out … if it is not lexicographically greater than the StartAfter value"), subtree skipped (→ Task 5) | LO2, LO1, S3T `test_bucket_list_delimiter_prefix` | doc |
| 2b | Start-after inside a common prefix (`a/b` vs `a/`) | `a/` not emitted (same rule) (→ **changed**: Plan 1 test expectation) | LO2 | doc |
| 2c | v1 `NextMarker` | Only with a delimiter; equals the last element, common prefix included; without delimiter use the last Key (→ kept) | LO1, S3T | doc / obs |
| 3a | GetObjectAttributes ETag quoting | Unquoted (→ deviation kept, "unverified" removed) | S3T `test_get_object_attributes` | obs |
| 3b | GetObjectAttributes `StorageClass` for STANDARD | s3-tests assert `STANDARD` present; GOA text says omitted for STANDARD (copied header wording) (→ kept: present) | S3T, GOA | unverified (conflict) |
| 3c | GetObjectAttributes `Parts` | Returned only when the object has an additional checksum; `TotalPartsCount` always (→ kept) | GOAP | doc |
| 4a | Multipart without algorithm | Object gets CRC64NVME FULL_OBJECT (→ kept) | CIU, MPU | doc |
| 4b | Checksum headers on Complete of an upload without algorithm | CRC32/CRC32C/SHA1/SHA256 accepted, not validated, not stored; MD5/SHA512/XXHASH → InvalidRequest (→ **added**, Task 10) | CIU | doc |
| 4c | Algorithm × type | FULL_OBJECT: CRC64NVME, CRC32, CRC32C; COMPOSITE: all but CRC64NVME (→ kept; MD5/SHA512/XXHASH stay 501) | CIU | doc |
| 4d | `x-amz-checksum-type` ≠ upload's on Complete | `BadDigest` (→ **changed** from InvalidRequest) | CMU | doc |
| 4e | COMPOSITE Complete | Every part checksum required (code unverified → InvalidRequest); non-consecutive part numbers → HTTP 500 (→ **added** deviation) | MPU, CIU | doc |
| 4f | CompletedPart checksum in upload without algorithm | "Checksum Type mismatch … expected checksum Type: null" seen only from S3-compatible stores (→ kept) | — | unverified |
| 4g | Composite format; composite header on Complete | `base64(H(concat part digests))-N`; a wrong composite header → `BadDigest` (→ **added** to Task 10) | S3T `test_multipart_checksum_sha256` | obs |
| 5a | > 10 tags, PutObjectTagging | `400 InvalidTag` (→ **changed** from BadRequest) | S3T `test_put_excess_tags` | obs |
| 5b | Key > 128 / value > 256 | `400 InvalidTag`; lengths in UTF-16 units (→ **changed**: count UTF-16 units) | S3T, TAG, POT | obs / doc |
| 5c | Invalid chars, `aws:`, duplicate keys (body) | `InvalidTag` = "did not pass input validation" (→ kept) | POT, TAG | doc |
| 5d | > 10 tags in `x-amz-tagging`; > 50 bucket tags; header duplicates | Nothing found (→ kept: BadRequest / BadRequest / InvalidArgument) | — | unverified |
| 6a | Part too small | `EntityTooSmall` 400, reported by Complete (→ kept) | CMU, S3T | doc |
| 6b | `InvalidPart`, `InvalidPartOrder` | 400 on Complete (→ kept) | CMU, ERR | doc |
| 6c | `NoSuchUpload`; Abort of aborted/completed id | 404 on Complete/Abort/UploadPart/ListParts; Abort of unknown id → 404 (204-if-missing is directory-bucket only) (→ kept) | CMU, AMU, S3T `test_abort_multipart_upload_not_found` | doc |
| 6d | Part number outside 1..=10000 | `400 InvalidArgument`; wording "Part number must be an integer between 1 and 10000, inclusive" only paraphrased by third parties (→ kept) | `https://kb.databricks.com/cloud/s3-part-number-limit.html`, MPU | obs (code) / unverified (message) |
| 6e | Retried Complete after success | 200 again (→ kept); duration unknown | S3T `test_multipart_upload_small` | obs |
| 6f | Complete with no parts | `400 MalformedXML` (→ kept) | S3T `test_multipart_upload_empty` | obs |
| 6g | Last-Modified of a completed upload | Initiation time (→ kept, resolved) | META, CM | doc |
| 6h | `partNumber` on a single-part object | 1 → 206 whole object; 2 → `416 InvalidPartNumber` "The requested partnumber is not satisfiable" + `<ActualPartCount>` (s3-tests/RGW: 400 InvalidPart) (→ kept) | SWIFT (captured S3), S3T | obs |
| 6i | `x-amz-mp-parts-count` | Only with `partNumber` on a multipart object (→ kept) | GO | doc |
| 7a | `If-None-Match: *` / `If-Match` failures | 412 `PreconditionFailed`; If-Match on a missing key → 404 `NoSuchKey` (→ added to Task 7) | CW, CMU, S3T | doc |
| 7b | `409 ConditionalRequestConflict` | Concurrent conflicting write/delete; Complete with If-None-Match after the key was deleted during the upload → 409 (→ **added** deviation pair) | CW, CMU | doc |
| 7c | `If-None-Match: <etag>` | AWS: "expects the * value"; s3-tests expect ETag semantics (412/200) (→ kept 501) | CW, S3T `test_put_object_if_match` | unverified (conflict) |
| 7d | Conditional CopyObject | Supported by S3 (→ stays 501 deviation) | CW, CO | doc |
| 8a | Copy to self without changes | `400 InvalidRequest` "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes." (→ kept) | S3T `test_object_copy_to_itself`, Trend Micro KB | obs |
| 8b | Copy source > 5 GiB | `InvalidRequest` "The specified copy source is larger than the maximum allowable size for a copy source: 5368709120" (→ kept) | RCLONE, CO | obs |
| 8c | Copy-source conditions | Failures 412; if-match true + if-unmodified-since false → 200; if-none-match false + if-modified-since true → 412 (→ kept) | CO | doc |
| 8d | Errors inside a 200 body | Possible for Copy and Complete; Mucket never streams before deciding, so no change | CO, CMU | doc |
| 8e | Directives, storage class, checksum | Metadata `COPY` default, website redirect never copied; tagging `COPY` default; storage class defaults to STANDARD; checksum algorithm inherited else CRC64NVME, recomputed full-object (→ kept); `x-amz-tagging` under `COPY` ignored — unverified | CO, CIU | doc |
| 9a | DeleteObjects without Content-MD5/checksum | `400 InvalidRequest` "Missing required header for this request: Content-MD5"; an `x-amz-checksum-*` header is accepted instead (SDK default since 2025) (→ kept) | DO, DELL | doc / obs |
| 9b | > 1000 keys | 400 (s3-tests check status only; `MalformedXML` unverified) | DO, S3T `test_multi_object_delete_key_limit` | obs (status) |
| 9c | Quiet mode; missing keys | Quiet returns only errors; a missing key is reported Deleted (→ kept) | DO | doc |
| 10 | Storage classes | `InvalidStorageClass` 400 "The storage class you specified is not valid."; no `x-amz-storage-class` for STANDARD on GET/HEAD; GET of GLACIER/DEEP_ARCHIVE → 403 `InvalidObjectState` "The action is not valid for the object's storage class"; Copy from them needs a restore (→ kept); which enum values a general purpose bucket rejects — unverified | ERR, GO, CO | doc |
| 11 | ListMultipartUploads / ListParts | Uploads sorted by key then initiation time; key-marker alone → keys after it; upload-id-marker ignored without key-marker; prefixes ≤ key-marker filtered; `encoding-type` encodes Delimiter, KeyMarker, Prefix, NextKeyMarker, Key (→ Task 9 refined); ListParts ascending part number (→ kept) | LMU | doc (ListParts order: inf) |
| 12 | UploadPartCopy range past the end | Plan: `InvalidArgument` "Range specified is not valid for source object of size: N" (seen from S3-compatible stores); s3-tests/RGW: `InvalidRange` 400/416 (→ kept) | S3T `test_multipart_copy_invalid_range` | unverified (conflict) |

