# Mucket Plan 3 — Versioning

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build step 3 of spec §13: bucket versioning states, version ids, delete markers and the suspended-state `null` version, `ListObjectVersions`, and `versionId` on every object operation that takes one — every behaviour pinned by a conformance case, every former `501` for a version input removed.

**Architecture:** `mucket-store` already has a versioning-aware `versions` table; this plan makes it hold more than one row per key. Rows of a key are ordered newest first by the primary key `(bucket_id, key, seq DESC)`; the newest row is the latest version and carries `is_latest = 1`, flipped in the same transaction as every insert or delete. Listings of current objects read a partial index that contains only latest, non-marker rows, so noncurrent versions and delete-marked keys are never visited. Version ids are 32 URL-safe characters that carry 128 random bits and the row's masked `seq`, so a `ListObjectVersions` marker naming a version that was deleted between pages still resolves to an exact position. `mucket-s3` adds three operations, a `versions.rs` module (version selector, response-header rule) and removes the `versionId` rejections one operation group at a time.

**Tech Stack:** as Plan 2 (Rust ≥ 1.96, `s3s` 0.17.0, `rusqlite`, `tokio`, `aws-sdk-s3` in tests) plus `rand.workspace = true` as a direct dependency of `mucket-store` (already in the workspace manifest and the lock file).

**Spec:** `docs/superpowers/specs/2026-11-27-mucket-design.md` — read §5 "Versioning", §7, §8 (action mapping), §12 first. This plan implements §13 step 3. Plan 2 (`docs/superpowers/plans/2026-11-27-mucket-02-multipart-copy.md`) shows the conventions; the code on `main` is the truth where they differ.

**Later plans (not in scope):** 4 IAM/STS/policy/BPA — the version-aware action mapping (`s3:GetObjectVersion`, `s3:DeleteObjectVersion`, `s3:GetObjectVersionTagging`, `s3:PutObjectVersionTagging`, `s3:DeleteObjectVersionTagging`, `s3:GetObjectVersionAttributes`, `s3:ListBucketVersions`) hooks on `crate::versions::selector` and `VersionSelector::is_explicit()` (Task 5): a request is "versioned" exactly when `is_explicit()` is true · 5 CORS/POST/website · 6 Docker/bootstrap/`DEVIATIONS.md` · 7 AWS verification. Never in scope: MFA delete (non-goal, stays `501`), lifecycle / noncurrent-version expiration, object lock, conditional deletes (`If-Match` on DeleteObject, `ETag`/`LastModifiedTime`/`Size` in DeleteObjects stay `501`).

## Global Constraints

- Real AWS S3 behavior is ground truth; never copy MinIO behavior.
- Never accept-and-ignore: an input that is not implemented answers `501 NotImplemented` through `crate::unsupported` (`reject(present, header)`) or the `OP_TABLE` gate in `access.rs`. Implementing a feature removes its `501`, edits its `*-unsupported*` deviation sentence in `conformance/cases.toml` (**every** occurrence — a sentence is repeated on each case that carries it) **and** the identical line in `README.md` in the same commit (`readme_lists_every_deviation` in `conformance/tests/coverage.rs` compares `- \`id\`: sentence\n` byte for byte).
- Every behavior is pinned by a case in `conformance/cases.toml` (`ops = [...]`, `verified = false`) with a test in `conformance/tests/` that runs against in-process Mucket and, unchanged, against AWS (`CONFORMANCE_TARGET=aws`). A known difference from S3: an AWS-only case (`if !t.is_aws { return; }`) asserting S3's behavior + a `<name>_current_behavior` case (`if t.is_aws { return; }`) asserting Mucket's, both carrying the same `deviation = "id: sentence"`. A Mucket-only `501` case carries a deviation too.
- Every op flipped to `Support::Implemented` in `crates/mucket-s3/src/op_table.rs` appears in some case's `ops` (`every_implemented_operation_has_a_case`) and is added to the README "Status" list (alphabetical) in the commit that flips it; Task 11 adds the `plan_three_surface` unit test naming all three.
- Schema: `FORMAT_VERSION` stays `1` (pre-release; spec §7 "Format stability"). Edit `SCHEMA` in `crates/mucket-store/src/schema.rs` in place; the schema-id guard (`PRAGMA application_id`) makes a data dir created by an older build refuse to start with `StoreError::StaleSchema` instead of failing at the first query.
- Blob write order: tmp file → verify → fsync → rename → fsync dir → SQLite transaction. Delete/overwrite order: transaction → unlink. A crash leaves an orphan blob, never a row pointing at nothing.
- `referenced_blob_ids` in `crates/mucket-store/src/blob.rs` is the single GC reference query; every table that owns blob ids (`versions.blob_id`, `parts.blob_id`, `version_parts.blob_id`) is consulted there, each through an index on its `blob_id`. It is not filtered by `is_latest`: a noncurrent version's blobs are referenced exactly like the latest's.
- **Version invariant.** For every `(bucket_id, key)` that has rows in `versions`: exactly one row has `is_latest = 1`, and it is the row with the highest `seq`; at most one row has `version_id = 'null'`; a row with `is_delete_marker = 1` has `blob_id IS NULL` and `parts_count IS NULL`; every other row has exactly one of them non-NULL; every `version_parts.seq` names an existing `versions.seq`. `is_latest` changes only inside `push_version` and `remove_version` (`crates/mucket-store/src/object.rs`), always in the transaction that inserts or deletes the row. `Store::version_invariant_violations()` counts violations; store and restart tests assert `0`.
- Memory: no code path buffers a whole object or a whole part; bodies stream through `BlobWriter` and 64 KiB read chunks (`READ_CHUNK` in `object_ops.rs`). XML request bodies are bounded by `S3Config::xml_max_body_size` (20 MiB). A listing page holds at most 1000 entries. Container target 256 MiB (`docs/sizing.md`).
- S3 limits (verbatim): key ≤ 1024 bytes; single PUT and each part ≤ 5 GiB (enforced by s3s `put_object_max_size`, `s3s-0.17.0/src/ops/mod.rs:323-334` → `EntityTooLarge`); part numbers 1–10,000; every part except the last ≥ 5 MiB (5,242,880 bytes); object ≤ 5 TiB; copy source ≤ 5 GiB (5,368,709,120 bytes); `max-keys`, `max-parts`, `max-uploads` capped at 1000; `DeleteObjects` ≤ 1000 keys; object tags ≤ 10, bucket tags ≤ 50, tag key ≤ 128 Unicode chars, tag value ≤ 256; version id ≤ 1024 bytes (Mucket's are 32 or the literal `null`).
- Test buckets come from `Target::fresh_bucket()` (`mucket-` + 20 hex chars) and are removed with `destroy_bucket` at the end of the test, before assertions. From Task 5 on `destroy_bucket` deletes every version and delete marker.
- After every task: `cargo +nightly fmt --all`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` clean. Do not run `scripts/bench.sh`, `scripts/spec-probe.sh` or Docker.
- Imports at top of file; no comments restating code; `tracing` with structured fields; `thiserror` in libraries.
- Commit messages follow `git log`: `feat(store): …`, `feat(s3): …`, `test(conformance): …`, `docs: …`.
- TDD per task: the failing conformance (or store) test is written and run red first.
- **Restart-safety invariant (versioning).** After any stop — clean shutdown (SIGTERM), SIGKILL, or a crash at any point of a PUT, DELETE, Complete or `PutBucketVersioning` — a server restarted on the same data dir presents a consistent state that is safe to keep using: (a) the bucket's versioning state is the last acknowledged one; (b) every version and delete marker acknowledged before the stop is listed by `ListObjectVersions` with the same version id, ETag, size, `IsLatest` and order, and every listed non-marker version reads back byte-exact by `versionId`; (c) an unacknowledged write left either no trace or the complete new version — never a row without its blob, never two latest rows, never two `null` versions of a key (the version invariant holds); (d) an acknowledged permanent delete stays deleted and the version it promoted is the latest; (e) in a Suspended bucket a `null` version replaced before the stop stays replaced: one `null` row, its old blob unreferenced; (f) GC never deletes a blob referenced by any version row, current or noncurrent, whatever its age — references, not the 1-hour grace, protect them — and does delete an orphan blob (written and never committed, or unreferenced by a committed delete whose unlink was lost) once it is past grace; (g) no acknowledged data depends on in-memory state: the read-pin table and deferred unlinks only ever delay a delete of data that is already unreferenced in SQLite. The Plan 2 multipart invariant stays in force unchanged. Pinned by Task 10 and the store tests in Tasks 1–2.
- **Durability levels.** Every handler answers only after its store call returned, and every store write returns only after `tx.commit()`. `open.rs` sets `journal_mode=WAL` and `synchronous=FULL` when `fsync = true`: in WAL mode FULL syncs the WAL on every commit, and blobs are fsynced (file, then directory after the rename) before the transaction, so an acknowledged write survives power loss. `fsync = false` sets `synchronous=OFF` and skips blob fsyncs: acknowledged writes survive a process crash (SIGKILL — the data is in the OS page cache), but an OS crash or power loss can lose them or corrupt the database; it is a test/benchmark setting. The process-level restart tests run with the default `fsync = true`.
- **AWS sources in `cases.toml`.** Conformance cases stay `verified = false` until the Plan 7 run against AWS — documentation is not a run. A case whose expected behavior is documented by AWS (or observed by a source in "AWS behaviour research") carries a TOML comment `# source: <url>` on the line directly above its `[case]` header; a case whose expectation is this plan's choice carries `# unverified: <what was chosen>` there instead. TOML comments need no harness change (`CaseInfo` is `deny_unknown_fields`, so a field would; none is added).

## Review Focus

1. **Delete-everything loop** — a client lists a page of versions, deletes each by `versionId`, then asks for the next page with markers that name versions it has just deleted (every "empty a versioned bucket" script, and `destroy_bucket`): the loop must visit every version exactly once and leave a bucket that `DeleteBucket` accepts. → Task 3 `marker_naming_a_deleted_version_resumes_exactly`, Task 5 `delete_everything_page_by_page`.
2. **`null` version that is not the latest** — object written before versioning, then versioned writes, then Suspended, then PUT or DELETE: only the old `null` row is replaced, wherever it sits; every other version stays; exactly one row is latest; the old blob is unlinked. → Task 1 `suspended_put_replaces_noncurrent_null_version`, `suspended_delete_replaces_null_with_null_marker`, Task 6 `suspended_put_replaces_only_null_version`.
3. **Permanent delete of the latest version or marker** — the previous version becomes latest in the same transaction (the object "reappears"); deleting a noncurrent version changes nothing else; deleting the last row leaves no key. → Task 1 `removing_latest_promotes_previous`, Task 5 `delete_marker_by_version_id_restores_object`.
4. **GET streaming a version while that version is permanently deleted and newer ones are written** — the stream finishes with the old bytes, its blobs are freed afterwards, GC in between removes nothing it needs. → Task 2 `reader_of_deleted_version_finishes`.
5. **Listing current objects in a bucket full of noncurrent versions and delete-marked keys** — cost stays proportional to the page, not to the history. → Task 1 `list_objects_cost_ignores_noncurrent_versions_and_markers`.
6. **`versionId` edge values** — `null` in each bucket state, an id of a delete marker (404 vs 405 vs copy's 400), a well-formed id that does not exist (`NoSuchVersion`), a malformed id (`InvalidArgument`), the empty string. → Task 5 `delete_version_id_errors`, Task 6 `version_id_errors`, `get_and_head_delete_marker_by_version_id`, Task 9 `copy_source_delete_marker`.
7. **Restart at any point** — versions, markers and the Suspended `null` replacement survive SIGTERM/SIGKILL; a kill during version churn leaves no dangling row; GC after restart keeps every noncurrent blob. → Task 10.

---

## Versioning storage design

- **Rows.** One `versions` row per object version or delete marker. Primary key `(bucket_id, key, seq DESC)`: a key's rows are stored newest first, so "the latest version of `k`" is the first row of `k`'s range (`ORDER BY seq DESC LIMIT 1`, one PK seek — verified with `EXPLAIN QUERY PLAN` on SQLite 3.45: no temp b-tree) and `ListObjectVersions` order (key ascending, newest first) is the primary-key order.
- **`is_latest`.** Kept as a stored flag, a denormalisation of "highest `seq` of the key", because a partial index can only test a row's own columns. `CREATE UNIQUE INDEX versions_current ON versions (bucket_id, key) WHERE is_latest = 1 AND is_delete_marker = 0` replaces `versions_latest`. `ListObjects`/`ListObjectsV2` scan `versions_current` only. Point reads of the latest version do **not** use the flag: they take the first primary-key row and look at `is_delete_marker`.
- **Write.** In the write transaction, after the blob is installed: read the bucket's versioning state; apply the write condition against the first row of the key (a delete marker counts as absent); `seq = next_seq`; `push_version` — clear `is_latest` on the key's first row, and in the Unversioned and Suspended states delete the key's `null` row (returned as `Removed`, its blobs freed after commit); insert the new row with `is_latest = 1` and version id `new_version_id(seq)` (Enabled) or `null`. A delete marker is the same with `is_delete_marker = 1`, no blob, size 0, ETag `''`.
- **Permanent delete.** `remove_version(seq)` deletes the row and its `version_parts`; if the row was the latest, sets `is_latest = 1` on the key's new first row; blobs are released after commit through the existing `Store::release` (immediate unlink, or deferred to the last read pin on that `seq`).
- **Version ids.** `new_version_id(seq)`: 16 random bytes `r` from `rand::rng()` followed by `seq.to_be_bytes() XOR r[..8]`, base64url without padding, `-` replaced by `.` → 32 characters of `[A-Za-z0-9._]`. `version_seq(id)` inverts it. A request's `versionId` is *well-formed* when it is `null` or decodes; anything else is `InvalidArgument`. A well-formed id is looked up by primary key `(bucket_id, key, seq)` and must equal the stored `version_id`, else `NoSuchVersion`.
- **`null` lookup.** `versionId=null`, and the `null` replacement of a Suspended write, find the row with `WHERE bucket_id = ? AND key = ? AND version_id = 'null'` — a scan of that key's rows through the primary key. No index is kept for it (see "Cost").
- **Reads and pins.** Unchanged in mechanism: a single-blob version is read through an open fd; a multipart version through its manifest and a `ReadPins` pin on its `seq`. `seq` is per version, so two versions of a key pin independently; deleting version X while a GET streams X defers X's unlinks to the pin, and never touches version Y.
- **GC.** Unchanged: `referenced_blob_ids` (all version rows, any `is_latest`) then `ReadPins`. Delete markers own no blob.
- **Crash windows.** (1) After blob install, before commit: orphan blob, no row — GC after grace. (2) After commit of an overwrite/delete, before unlink: the removed version's blobs are orphans — GC after grace. (3) Inside the transaction: SQLite atomicity — flag flip, `null` removal, insert and `version_parts` changes commit together or not at all. There is no window in which a row names a missing blob or a key has zero or two latest rows.

### Cost (honest numbers)

- `ListObjects`/`ListObjectsV2`: one `versions_current` index entry plus one primary-key lookup per returned key; noncurrent versions and delete-marked keys are not in the index, so a bucket with 10 live keys and 10 million noncurrent versions lists as fast as one with 10 keys. Unchanged batch sizes (`FIRST_BATCH` 2, doubling to 256).
- `ListObjectVersions`: primary-key range scan, one row per returned entry; with a delimiter the scan seeks past a common prefix. A key with N versions and no delimiter is N entries — inherent.
- PUT in an Unversioned bucket: same index maintenance as today (primary key, one partial "current" index, `versions_blob`). PUT in an Enabled bucket: one `UPDATE` of the previous latest row (leaves `versions_current`) and one `INSERT`.
- `versionId=<id>` reads and deletes: one primary-key lookup. `versionId=null`, and every write or simple DELETE in a Suspended bucket: a scan of that key's rows (N versions of the key → N rows read, ~1 µs each; 10,000 versions ≈ 10 ms). Accepted to keep the unversioned write path at three b-tree inserts; a partial index `(bucket_id, key) WHERE version_id = 'null'` is the fix if a workload needs it.
- Retried Complete: `versions_upload` partial unique index on `upload_id`, one lookup.
- `version_invariant_violations`: full scan, tests only.

---

## File Structure

```
crates/mucket-store/src/
  schema.rs         PK (bucket_id, key, seq DESC); versions_current replaces versions_latest; versions_upload;
                    CHECK on buckets.versioning
  version_id.rs     (new) NULL_VERSION_ID, new_version_id, version_seq
  bucket.rs         Versioning, Bucket.versioning, bucket_state, set_bucket_versioning
  object.rs         VersionSelector, Deletion, push_version, remove_version, find_version, resolve_object;
                    versioned put/delete/head/get/tags; version_invariant_violations
  multipart.rs      complete_upload per state; completed() by upload_id; head_part/object_parts by selector;
                    list_uploads checks the bucket before the max_uploads == 0 return
  list.rs           scans versions_current; bucket check before the max_keys == 0 return
  list_versions.rs  (new) VersionListQuery, VersionListPage, list_versions
  error.rs          InvalidVersionId, NoSuchVersion, DeleteMarker
crates/mucket-s3/src/
  versions.rs       (new) selector, version_header
  bucket_ops.rs     PutBucketVersioning, GetBucketVersioning
  list_ops.rs       ListObjectVersions
  object_ops.rs     versionId on Get/Head/Delete/DeleteObjects/tagging; version ids on PutObject
  object_headers.rs ObjectHeaders::with_version_id
  attributes.rs, copy_ops.rs, multipart_ops.rs   versionId / version id headers
  error.rs          InvalidVersionId, NoSuchVersion, DeleteMarker → 400 / 404 / 404-or-405 with headers
  unsupported.rs    versionId rejections removed; check_*_bucket_versioning, check_list_object_versions
  op_table.rs       3 ops Implemented; plan_three_surface
crates/mucket/src/server.rs   needs_body_digest also gates PUT ?versioning
crates/mucket/tests/versioning_restart.rs   (new, real binary)
crates/mucket-store/tests/    versions.rs, list_versions.rs (new) + reader.rs, multipart.rs, list.rs additions
conformance/src/lib.rs        set_versioning, versioned_bucket, put_version, all_versions; destroy_bucket deletes versions
conformance/tests/            versioning.rs, list_versions.rs (new) + buckets.rs, conditional_writes.rs, delete_objects.rs,
                              tagging.rs, attributes.rs, copy.rs, multipart.rs changes
```

---

## AWS behaviour research

Desk research of 2026-11-27 (no AWS account). Confidence: **doc** = documented by AWS on the page cited; **obs** = observed and quoted by third parties; **inf** = inferred from documented text; **unverified** = nothing found or sources conflict — the plan's choice is stated and kept. Every case stays `verified = false`; the Plan 7 AWS run is the authority. URLs: [VER] `https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html`, [VW] `…/userguide/versioning-workflows.html`, [DM] `…/userguide/DeleteMarker.html`, [SP] `…/userguide/AddingObjectstoVersionSuspendedBuckets.html`, [SD] `…/userguide/DeletingObjectsfromVersioningSuspendedBuckets.html`, [CW] `…/userguide/conditional-writes.html`, [PBV] `https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html`, [LOV] `…/API/API_ListObjectVersions.html`, [DO] `…/API/API_DeleteObject.html`, [DOS] `…/API/API_DeleteObjects.html`, [GO] `…/API/API_GetObject.html`, [CO] `…/API/API_CopyObject.html`, [RC] `…/API/RESTObjectCOPY.html`, [DB] `…/API/API_DeleteBucket.html`, [SG] `https://docs.netapp.com/us-en/storagegrid/s3/operations-on-objects.html`, [RH] `https://bugzilla.redhat.com/show_bug.cgi?id=2265562`.

| # | Behaviour | Answer (→ plan effect) | Source | Confidence |
|---|---|---|---|---|
| 1 | Bucket states | Unversioned (default), Enabled, Suspended; "After you version-enable a bucket, it can never return to an unversioned state"; state applies to all objects (→ Task 1, 4) | VER | doc |
| 2 | GetBucketVersioning, never versioned | "does not return a versioning state value": empty `<VersioningConfiguration/>`; `MfaDelete` only if ever configured (→ Task 4) | PBV, VW | doc |
| 3 | `Status` values; PUT response | `Enabled` \| `Suspended`; 200 with empty body (→ Task 4) | PBV | doc |
| 4 | `Suspended` on a never-versioned bucket | Not stated; plan: accepted, state becomes Suspended | PBV | unverified |
| 5 | Body without `Status`; unknown `Status` | Not stated; plan: `400 IllegalVersioningConfigurationException` "The Versioning element must be specified" / `400 MalformedXML` | — | unverified |
| 6 | `Content-MD5` on PutBucketVersioning | Listed as a header, SDKs send it or an `x-amz-checksum-*`; not stated as required; plan: verified when present, not required | PBV | unverified |
| 7 | MFA delete | `MfaDelete` element + `x-amz-mfa` header; `x-amz-mfa` required to delete a version in such a bucket (→ `501`, deviation; non-goal) | PBV, DO, DOS | doc |
| 8 | Version id shape | "Unicode, UTF-8 encoded, URL-ready, opaque strings that are no more than 1,024 bytes long"; only S3 generates them; samples are 32 chars of letters, digits, `.`, `_`, `-` (→ Decisions 1) | VW, DOS | doc |
| 9 | PUT, Enabled | New unique id; previous versions stay as noncurrent (→ Task 1) | VW | doc |
| 10 | PUT, Suspended | Id `null`; overwrites an existing `null` version; versions with ids are not overwritten; the PUT becomes current (→ Task 1) | SP | doc |
| 11 | Objects from before versioning | Keep version id `null`, unchanged by enabling (→ Task 6) | VER, VW | doc |
| 12 | `x-amz-version-id` on write responses | Enabled: the new id. Suspended/unversioned destination: CopyObject page says the header "is always null". Plan: header on PutObject/Copy/Complete when the bucket is Enabled or Suspended (`null` in Suspended), **no** header in a never-versioned bucket | CO | doc (Enabled) / unverified (Suspended, Unversioned) |
| 13 | Simple DELETE, Enabled | Inserts a delete marker that becomes current; response `x-amz-delete-marker: true` and `x-amz-version-id` = the marker's id; also for a key that never existed (inf) (→ Task 1, 5) | DO, VW | doc |
| 14 | Simple DELETE, Suspended | Removes the `null` version if any and inserts a `null` delete marker; with no `null` version removes nothing and only inserts the marker (→ Task 1, 5) | SD, DO | doc |
| 15 | DELETE with `versionId` | Permanently deletes that version, no marker inserted; `x-amz-delete-marker: true` when the deleted version was a marker; deleting a marker makes the object reappear; response echoes `x-amz-version-id` (sample) (→ Task 1, 5) | DO, DOS, VW | doc |
| 16 | DELETE with a `versionId` that does not exist | Not stated; plan: `204`, `x-amz-version-id` echoed, nothing changes | — | unverified |
| 17 | Malformed vs unknown `versionId` | Malformed → `400 InvalidArgument` "Invalid version id specified" (botocore trace); unknown → `404 NoSuchVersion` "The specified version does not exist." Which ids S3 treats as malformed is internal; Mucket: not `null` and not decodable. Empty `versionId=` → plan: `400 InvalidArgument` "Version id cannot be the empty string" | RH | obs / unverified (empty) |
| 18 | GET/HEAD, latest is a marker | `404` + `x-amz-delete-marker: true`; "never returns `false`" (→ never emit `false`). Code `NoSuchKey` (inf). `x-amz-version-id` of the marker on that 404 — plan: sent | DM, GO | doc / unverified (version id header) |
| 19 | GET/HEAD with `versionId` of a marker | `405 Method Not Allowed` + `x-amz-delete-marker: true` + `Last-Modified` (the marker's creation time). Code `MethodNotAllowed` (inf). `Allow: DELETE` — plan: sent | DM, GO | doc / unverified (`Allow`) |
| 20 | ListObjectVersions order | Keys ascending; within a key "the most recently stored object first"; `Version` and `DeleteMarker` elements interleaved in that order in every sample (→ Task 3; s3s groups them → deviation, Task 5) | LOV | doc |
| 21 | `NextKeyMarker` / `NextVersionIdMarker` | Text: "the first key not returned"; sample 10 shows `NextKeyMarker` = key of the last returned entry. Plan: last returned entry; the next page starts strictly after it | LOV | unverified (conflict) |
| 22 | Delimiter, `max-keys` | A common prefix counts as one result; keys under it are not returned elsewhere; "`CommonPrefixes` is filtered out … if it is not lexicographically greater than the key-marker"; default 1000 (cap 1000 inf) (→ Task 3) | LOV | doc |
| 23 | `encoding-type=url` | Encodes `KeyMarker`, `NextKeyMarker`, `Prefix`, `Key`, `Delimiter` (not version ids) (→ Task 5) | LOV | doc |
| 24 | `version-id-marker` without `key-marker`; malformed marker | Not stated; plan: `400 InvalidArgument` "A version-id marker cannot be specified without a key marker." / "Invalid version id specified" | — | unverified |
| 25 | Unversioned bucket in ListObjectVersions | Every object has version id `null` (→ listed with `VersionId` `null`, `IsLatest` true) | VW | inf |
| 26 | DeleteObjects `Deleted` fields | Simple delete in a versioned bucket: `Key`, `DeleteMarker` true, `DeleteMarkerVersionId`; versioned delete: `Key`, `VersionId`; versioned delete of a marker: `Key`, `VersionId`, `DeleteMarker` true, `DeleteMarkerVersionId` (= that id); missing key reported deleted (→ Task 7) | DOS | doc |
| 27 | DeleteObjects entry with a malformed `VersionId` | Not stated; plan: per-entry `<Error>` code `NoSuchVersion`, with `Key` and `VersionId`; other entries proceed | — | unverified |
| 28 | Copy source version | `?versionId=<id>` appended to `x-amz-copy-source`; response `x-amz-copy-source-version-id`; destination `x-amz-version-id` (→ Task 9) | CO | doc |
| 29 | Copy source is a marker | Current version a marker, no `versionId`: "behaves as if the object was deleted" (404). `versionId` of a marker: HTTP 400 (legacy page, read through a search summary, not re-fetched); code/message — plan: `InvalidRequest` "The source of a copy request may not specifically refer to a delete marker by version id." | CO, RC | doc (404) / unverified (400 code and text) |
| 30 | `x-amz-copy-source-version-id` without a `versionId` in the source | Not stated; plan: sent when the source bucket is Enabled or Suspended or a `versionId` was given | CO | unverified |
| 31 | Tagging and versions | Tag changes create no new version; `versionId` selects the version. On a marker: S3-compatible StorageGRID answers `MethodNotAllowed` + `x-amz-delete-marker: true`; AWS not found. Plan: no `versionId` and latest is a marker → 404 `NoSuchKey`; `versionId` of a marker → 405 `MethodNotAllowed` (same mapping as GET) | VW, SG | doc / unverified (markers) |
| 32 | GetObjectAttributes and markers | Same text as GetObject: current is a marker → as if deleted + `x-amz-delete-marker: true`; specified version is a marker → 405 + `Last-Modified` (→ Task 8) | GO | doc (text read on GO; GetObjectAttributes page not re-fetched) |
| 33 | Conditional writes vs versions | `If-None-Match` "only applies to the current version"; "if the current object version is a delete marker, the write operation succeeds"; `If-Match` with no current version or a marker → `404 Not Found` (→ Task 1, 6) | CW | doc |
| 34 | Complete in a versioned bucket; retried Complete | A PUT-like write, so a new version per state (inf). A retried Complete after a newer version exists — plan: 200 with the original ETag and version id, no new version | VW | inf / unverified |
| 35 | DeleteBucket | All objects "including all object versions and delete markers" must be deleted first; else `409 BucketNotEmpty` (→ Task 6) | DB | doc |
| 36 | Permissions for versioned requests | `versionId` on GET needs `s3:GetObjectVersion`; versioned delete `s3:DeleteObjectVersion`; ListObjectVersions `s3:ListBucketVersions` (→ Plan 4 hook) | GO, DO, LOV | doc |
| 37 | Propagation after first enabling | "wait for 15 minutes after enabling versioning before issuing write operations"; tests write at once — a possible flake source for the Plan 7 AWS run only | PBV | doc |
| 38 | ETag, Last-Modified, checksums, metadata, tags | Per version: "Each version of an object is the entire object" (→ Task 6 `metadata_is_per_version`) | VER | doc |

---

## Decisions made while planning

1. **Version id format: 32 characters of `[A-Za-z0-9._]`, 128 random bits plus the row's `seq` masked with the first 8 random bytes.** Unguessable (128 bits from `rand::rng()`, a CSPRNG), URL-safe without encoding, never `null` (length 32), never starts with `-` (safe as a CLI argument), same length and alphabet as AWS's current ids. **Not purely random**, which the spec's "opaque random strings" suggests: the id reveals nothing to a client that does not know the scheme, but someone who reads this plan can recover `seq` (the global write counter at the time of the write). Reason: a list marker naming a deleted version must still resolve (Review Focus 1), and a random id with no row left carries no position. Alternatives rejected: tombstone rows for deleted versions (unbounded growth, GC needed); restarting the key on an unknown marker (duplicates, and with concurrent deleters never terminates). Cost if the owner disagrees: switch to purely random ids plus an index on `(bucket_id, key, version_id)` and accept "marker version gone → resume at the key's newest version" — Tasks 1 and 3 only.
2. **`is_latest` stays as a column but is not schema-enforced unique; the unique partial index is `versions_current` (latest and not a marker).** Point reads derive the latest from `seq` order; the flag serves the listing index and `IsLatest`. A `UNIQUE … WHERE is_latest = 1` index beside it would enforce "at most one latest" in the schema at the price of a second index entry and b-tree update for every object in every bucket, unversioned ones included (the primary use). The invariant is instead confined to two functions and asserted by `version_invariant_violations` in store and restart tests. Cost if wrong: a bug in `push_version`/`remove_version` cannot duplicate a key in listings (`versions_current` is unique) but can leave a key missing from listings while GET still reads it.
3. **No index for the `null` version** (see "Cost"): `versionId=null` and Suspended writes scan the key's rows.
4. **`x-amz-version-id` presence rule (research 12, 18, 30 — unverified):** `version_header(bucket, id, explicit)` returns the id when `id != "null"`, or the bucket is Enabled or Suspended, or the request named a `versionId`; otherwise nothing. So a never-versioned bucket never shows version ids unless asked with `versionId=null`. `x-amz-delete-marker` is only ever `true` or absent.
5. **`ListObjectVersions` XML order is a deviation** (`list-versions-xml-order`): s3s serializes every `DeleteMarker` before every `Version` (`s3s-0.17.0/src/xml/generated.rs:3332-3375`); AWS SDKs deserialize into two lists and cannot observe the difference. Fixing it means a hand-written serializer or an s3s patch — not in this plan.
6. **MFA delete → `501`** for an `MfaDelete` element (either value) or `x-amz-mfa` on PutBucketVersioning (`versioning-unsupported-inputs`); `x-amz-mfa` on DeleteObject and DeleteObjects stays in their existing sentences.
7. **Markers on read are one store error**, `StoreError::DeleteMarker { version_id, last_modified, explicit }`, mapped once in `to_s3_error` to 404 `NoSuchKey` (`explicit = false`) or 405 `MethodNotAllowed` (`explicit = true`) with headers. Copy maps it itself (404 without marker headers / 400).
8. **A key or version that does not exist, addressed with a `versionId`, is `NoSuchVersion`** (also when the key has no versions at all); without a `versionId` it is `NoSuchKey`. Unverified for the no-such-key case.
9. **`DeleteObject` with a `versionId` that does not exist is 204**; in DeleteObjects it is reported `Deleted` (research 16).
10. **Retried Complete finds its version by `upload_id` wherever it sits** (`versions_upload` index), so in an Enabled bucket a later PUT does not turn the retry into `NoSuchUpload`; in Unversioned/Suspended buckets a later PUT replaced the row and the retry is `NoSuchUpload` as in Plan 2.
11. **Copy onto the same key with a source `versionId` is allowed** (it is how a version is restored); the Plan 2 "copy to itself" rejection applies only when no `versionId` is given.
12. **`destroy_bucket` empties buckets through `ListObjectVersions` + versioned deletes on both targets** and panics on a truncated page without next markers.
13. **`scripts/docker-smoke.sh` is unchanged.** Versioning adds no container-level risk the multipart restart step does not already cover; Task 10 runs the real binary across kills. `scripts/bench.sh` untouched; no benchmark in this plan.
14. **Spec vs code:** spec §7 "Version ids are opaque random strings" — amended by Task 11 per Decision 1. Spec §5 lists `versionId` on "Copy-source"; `UploadPartCopy`'s source is included. `If-Match` on DeleteObject (now supported by S3 on general purpose buckets, DO) is not in spec §5 and stays `501`.
15. **Restart safety: what the review of the write paths found.** Held as planned: one transaction per write covering flag flip, `null` removal, insert and manifest; blob durable before the transaction; unlink after commit; GC by reference. Changed by this plan because it would not hold with several versions per key: (a) `remove_latest` deleted "the row with `is_latest = 1`" — with markers and noncurrent rows it must delete by `seq` and promote; (b) `check_condition` treated any latest row, marker included, as an existing object; (c) `get_object` chose the multipart path whenever `blob_id IS NULL`, which a delete marker also satisfies; (d) the retried-Complete lookup required `is_latest = 1`; (e) `list_uploads`/`list_objects` returned before checking the bucket when the limit was 0. Each is fixed in Task 1–3 with a named test.

---

### Task 1: Store — versioning state, version ids, versioned writes and deletes

**Files:**
- Create: `crates/mucket-store/src/version_id.rs`, `crates/mucket-store/tests/versions.rs`
- Modify: `crates/mucket-store/src/{schema.rs,bucket.rs,object.rs,multipart.rs,list.rs,error.rs,lib.rs}`, `crates/mucket-store/Cargo.toml` (`rand.workspace = true`), `crates/mucket-s3/src/{error.rs,object_ops.rs,multipart_ops.rs}` (call sites only), `README.md` (one sentence)
- Test: unit tests in `version_id.rs`, `crates/mucket-store/tests/{versions.rs,multipart.rs,object.rs,bucket.rs}`

**Interfaces:**
- Consumes: `remove_latest`, `insert_version`/`VersionRow`, `check_condition`, `next_seq`, `Removed`, `Store::release`, `ensure_bucket`, `latest`, `COLUMNS`/`from_row` (`object.rs`); `complete_upload`, `completed` (`multipart.rs`); `Scan::refill` (`list.rs`).
- Produces:

```sql
-- schema.rs, edited in place
versions:  PRIMARY KEY (bucket_id, key, seq DESC)
DROP:      versions_latest
CREATE UNIQUE INDEX versions_current ON versions (bucket_id, key) WHERE is_latest = 1 AND is_delete_marker = 0;
CREATE UNIQUE INDEX versions_upload ON versions (upload_id) WHERE upload_id IS NOT NULL;
buckets.versioning TEXT NOT NULL DEFAULT 'unversioned' CHECK (versioning IN ('unversioned', 'enabled', 'suspended'))
```

```rust
// version_id.rs
pub const NULL_VERSION_ID: &str = "null";
pub(crate) fn new_version_id(seq: i64) -> String;       // 32 chars of [A-Za-z0-9._]; see "Version ids"
pub(crate) fn version_seq(id: &str) -> Option<i64>;     // None unless 32 chars of the alphabet decoding to seq >= 1
// bucket.rs
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Versioning { Unversioned, Enabled, Suspended }
impl Versioning { pub fn as_str(self) -> &'static str; /* "unversioned" | "enabled" | "suspended" */ }
pub struct Bucket { /* existing fields */ pub versioning: Versioning }   // as of the read that produced the handle
pub(crate) fn bucket_state(conn: &Connection, bucket_id: i64, uuid: &str) -> Result<Versioning, StoreError>; // NoSuchBucket
impl Store { pub async fn set_bucket_versioning(&self, bucket: &Bucket, enabled: bool) -> Result<(), StoreError>; } // true → Enabled, false → Suspended
// object.rs
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersionSelector { Latest, Null, Id { seq: i64, id: String } }
impl VersionSelector {
    pub fn parse(version_id: Option<&str>) -> Result<Self, StoreError>; // None → Latest; "null" → Null; version_seq Some → Id; else InvalidVersionId
    pub fn is_explicit(&self) -> bool;                                   // false only for Latest
}
pub struct ObjectVersion { /* existing fields */ pub is_latest: bool, pub is_delete_marker: bool }
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Deletion {
    Plain { existed: bool },                                             // simple delete, Unversioned bucket
    MarkerCreated { version_id: String },                                // simple delete, Enabled ("<id>") or Suspended ("null")
    VersionRemoved { version_id: String, found: bool, was_marker: bool }, // delete with a selector other than Latest
}
impl Store {
    pub async fn delete_object(&self, bucket: &Bucket, key: &str, sel: &VersionSelector) -> Result<Deletion, StoreError>;
    pub async fn delete_objects(&self, bucket: &Bucket, targets: Vec<(String, VersionSelector)>)
        -> Result<Vec<Deletion>, StoreError>;                            // one transaction, result i for target i
    #[doc(hidden)] pub async fn version_invariant_violations(&self) -> Result<u64, StoreError>;
}
StoreError::InvalidVersionId   // #[error("invalid version id")]
StoreError::NoSuchVersion      // #[error("no such version")]
pub(crate) struct Pushed { pub version_id: String, pub removed: Option<Removed> }
pub(crate) fn push_version(tx: &Transaction<'_>, bucket_id: i64, key: &[u8], seq: i64, state: Versioning)
    -> Result<Pushed, StoreError>;   // clears is_latest on the key's first row; Unversioned/Suspended: deletes the null row
pub(crate) fn remove_version(tx: &Transaction<'_>, bucket_id: i64, key: &[u8], seq: i64)
    -> Result<Option<(Removed, bool)>, StoreError>;   // bool = was a marker; promotes the new first row if it removed the latest
pub(crate) fn find_version(conn: &Connection, bucket_id: i64, key: &str, sel: &VersionSelector)
    -> rusqlite::Result<Option<(ObjectVersion, Stored)>>;   // any row, markers included; Id: PK lookup + version_id equality
pub(crate) struct VersionRow<'a> { /* existing */ pub version_id: &'a str, pub is_delete_marker: bool }
```

`remove_latest` is deleted. `put_object_if` and `complete_upload` keep their signatures; the returned `ObjectVersion.version_id` is the real id. `completed()` looks its row up by `upload_id` (plus `bucket_id` and `key`), without `is_latest`. `check_condition` reads the key's first row: none or a delete marker → absent (`IfAbsent` passes, `IfMatch` → `NoSuchKey`). In this task reads (`head_object`, `get_object`, `set_object_tags`, `head_part`, `object_parts`) still address the latest only and answer `NoSuchKey` when it is a marker (`latest()` = `find_version(Latest)` filtered to non-markers). `list.rs` scans `INDEXED BY versions_current`. `mucket-s3` call sites pass `&VersionSelector::Latest` / `(key, VersionSelector::Latest)` and map `Deletion` to the old booleans (`Plain { existed }`); no S3-visible change.

- [ ] **Step 1: Failing unit tests** in `version_id.rs`: `round_trips` (for seq in `[1, 2, 255, 1 << 40, i64::MAX]`: `version_seq(&new_version_id(seq)) == Some(seq)`, length 32, every char in `[A-Za-z0-9._]`); `ids_are_distinct_and_never_null` (1,000 ids for the same seq are pairwise different, none equals `"null"`); `rejects_malformed` (`"null"`, `""`, `"abc"`, 31 and 33 valid chars, 32 chars containing `-` or `/`, and an id whose decoded seq is 0 or negative → `None`).

- [ ] **Step 2: Failing store tests** (`tests/versions.rs`; fsync off; helper `rows(root, key) -> Vec<(String, bool, bool)>` reading `version_id, is_latest, is_delete_marker ORDER BY seq DESC` with rusqlite, and the `files_under`/`bucket_dir` helpers copied from `tests/object.rs`; every test ends with `assert_eq!(store.version_invariant_violations().await.unwrap(), 0)`):

```rust
#[tokio::test] async fn versioning_state_machine() {
    // create_bucket → versioning Unversioned; set(true) → get_bucket Enabled; set(false) → Suspended; set(true) → Enabled;
    // drop, reopen → Enabled; set on a deleted bucket → Err(NoSuchBucket)
}
#[tokio::test] async fn enabled_put_keeps_old_versions() {
    // Enabled; put a, b, c on "k" → 3 rows, ids distinct and != "null", flags [true, false, false]; 3 blob files; head_object → c
}
#[tokio::test] async fn suspended_put_replaces_noncurrent_null_version() {
    // Unversioned: put N0 ("null"). Enabled: put V1. Suspended: put N1 → rows [("null", true, false), (V1, false, false)];
    // 2 blob files (N0's unlinked); put N2 → still 2 rows, 2 files; get_object → N2's bytes
}
#[tokio::test] async fn enabled_delete_inserts_marker() {
    // Enabled; put V1; delete_object(Latest) → MarkerCreated { version_id: m1 } with m1 != "null";
    // rows [(m1, true, true), (V1, false, false)]; 1 blob file; head_object → Err(NoSuchKey);
    // delete again → second marker, 3 rows; delete of a key never written → MarkerCreated, 1 row
}
#[tokio::test] async fn suspended_delete_replaces_null_with_null_marker() {
    // Enabled: put V1. Suspended: put N; delete_object(Latest) → MarkerCreated { "null" };
    // rows [("null", true, true), (V1, false, false)]; 1 blob file; delete again → same 2 rows
}
#[tokio::test] async fn unversioned_delete_is_plain() { /* Plain { existed: true }, then Plain { existed: false }; no rows, no files */ }
#[tokio::test] async fn removing_latest_promotes_previous() {
    // Enabled; V1, V2, marker M. delete(Id M) → VersionRemoved { found: true, was_marker: true }; rows [(V2, true, false), (V1, false, false)]
    // delete(Id V2) → was_marker false; rows [(V1, true, false)]; 1 file. delete(Id V1) → no rows, no files.
    // delete(Id V1) again → VersionRemoved { found: false, was_marker: false }
}
#[tokio::test] async fn removing_noncurrent_version_keeps_latest() { /* V1, V2, V3; delete(Id V2) → rows [(V3, true, _), (V1, false, _)]; 2 files */ }
#[tokio::test] async fn delete_null_version_by_selector() {
    // Unversioned: put; delete(Null) → VersionRemoved { version_id: "null", found: true, was_marker: false }; no rows.
    // An Id selector of another key's version → found: false
}
#[tokio::test] async fn delete_objects_mixed_targets_one_transaction() {
    // Enabled; a: V1; b: V1, V2. targets [(a, Latest), (b, Id V1), (b, Id V1), (c, Latest)] →
    // [MarkerCreated, VersionRemoved { found: true }, VersionRemoved { found: false }, MarkerCreated]; b's rows [(V2, true, false)]
}
#[tokio::test] async fn conditions_treat_latest_marker_as_absent() {
    // Enabled; put V1 (etag e1); delete → marker. put_object_if(IfAbsent) → Ok (new latest).
    // delete → marker again: put_object_if(IfMatch(e1)) → Err(NoSuchKey), blob unlinked.
    // With an object latest: IfAbsent → Err(PreconditionFailed); IfMatch(its etag) → Ok, a new version, the old one kept
}
#[tokio::test] async fn list_objects_cost_ignores_noncurrent_versions_and_markers() {
    // Enabled; keys k000..k199 with 5 versions each; keys d000..d199 with 1 version then a delete marker.
    // list_objects(max_keys 10) → k000..k009, truncated; last_list_rows_fetched() <= 14.
    // list_objects(prefix "d", max_keys 10) → empty, not truncated; last_list_rows_fetched() == 0
}
```

`tests/multipart.rs` additions:

```rust
#[tokio::test] async fn complete_upload_per_state() {
    // Enabled: put V1; complete U1 → version_id != "null", rows 2, V1 kept. Suspended: complete U2 → "null"; complete U3 → "null",
    // U2's part blobs unlinked; rows [("null", true, _), (U1's id, false, _), (V1, false, _)]
}
#[tokio::test] async fn retried_completion_finds_noncurrent_version() {
    // Enabled; complete U → v; put_object over the key; retried_completion(U, same parts) → Some(r) with r.version.version_id == v.version_id.
    // Unversioned bucket: complete U; put_object over it; retried_completion → None
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-store --lib version_id && cargo test -p mucket-store --test versions --test multipart` → FAIL (does not compile).
- [ ] **Step 4: Implement** the Interfaces block in `mucket-store` exactly as the "Versioning storage design" describes: every write path is `bucket_state` → condition → `next_seq` → `push_version` → `insert_version` in one `Immediate` transaction; `delete_object`/`delete_objects` follow the `Deletion` table (Latest + Unversioned → remove the `null` row; Latest + Enabled/Suspended → `push_version` + marker row with `last_modified_ms = now_ms()`; Null/Id → `find_version` + `remove_version`). `version_invariant_violations` counts keys violating each clause of the Global Constraints version invariant plus orphan `version_parts` rows. `COLUMNS`/`from_row` gain `is_latest`, `is_delete_marker`. `to_s3_error`: `InvalidVersionId` → `s3_error!(InvalidArgument, "Invalid version id specified")`; `NoSuchVersion` → `s3_error!(NoSuchVersion, "The specified version does not exist.")`. Adapt the `mucket-s3` call sites as stated above.
- [ ] **Step 5: Run** the Step 3 commands → PASS; `cargo test --workspace` → PASS (existing store tests that read `versions_latest` or call `delete_object(.., key)` are updated to the new signatures with unchanged assertions). fmt + clippy.
- [ ] **Step 6: Docs.** README "Running": extend the stale-schema sentence so it says a data directory created before this change is refused and must be emptied (same wording pattern as the Plan 2 sentence).
- [ ] **Step 7: Commit** `feat(store): versioning state, version ids, delete markers and versioned writes`.

---

### Task 2: Store — reads by version, delete markers on read, pins and GC with several versions

**Files:**
- Modify: `crates/mucket-store/src/{object.rs,multipart.rs,error.rs}`, `crates/mucket-s3/src/{error.rs,object_ops.rs,attributes.rs,copy_ops.rs}` (call sites only)
- Test: `crates/mucket-store/tests/{versions.rs,reader.rs}`

**Interfaces:**
- Consumes (Task 1): `VersionSelector`, `find_version`, `Deletion`, `Store::delete_object(bucket, key, &VersionSelector)`, `set_bucket_versioning`, `version_invariant_violations`, `ObjectVersion { is_latest, is_delete_marker, .. }`; existing `ObjectReader`, `ReadPins`, `Store::gc`, `open_with_grace` pattern in `tests/object.rs`.
- Produces:

```rust
StoreError::DeleteMarker { version_id: String, last_modified: SystemTime, explicit: bool }
// #[error("the addressed version is a delete marker")]; explicit = the selector was not Latest
pub(crate) fn resolve_object(conn: &Connection, bucket_id: i64, key: &str, sel: &VersionSelector)
    -> Result<(ObjectVersion, Stored), StoreError>;
// no row: Latest → NoSuchKey, Null/Id → NoSuchVersion; marker row → DeleteMarker { explicit: sel.is_explicit() }
impl Store {
    pub async fn head_object(&self, bucket: &Bucket, key: &str, sel: &VersionSelector) -> Result<ObjectVersion, StoreError>;
    pub async fn get_object(&self, bucket: &Bucket, key: &str, sel: &VersionSelector)
        -> Result<(ObjectVersion, ObjectReader), StoreError>;
    pub async fn set_object_tags(&self, bucket: &Bucket, key: &str, sel: &VersionSelector,
        tags: BTreeMap<String, String>) -> Result<ObjectVersion, StoreError>;   // the version tagged, tags updated
    pub async fn head_part(&self, bucket: &Bucket, key: &str, sel: &VersionSelector, part_number: u32)
        -> Result<(ObjectVersion, Option<PartLocation>), StoreError>;
    pub async fn object_parts(&self, bucket: &Bucket, key: &str, sel: &VersionSelector, after: u32, max: u32)
        -> Result<(ObjectVersion, Vec<ObjectPartInfo>, bool), StoreError>;
}
```

`latest()` is deleted; all five go through `resolve_object` in their existing snapshot/transaction. `get_object` keeps its retry loop: each attempt calls `resolve_object` afresh; the multipart branch is taken on `parts_count.is_some()`, never on `blob_id IS NULL`; when the row vanished between attempts the error is the one `resolve_object` gives (`NoSuchVersion` for an explicit selector). `set_object_tags` updates the row by `(bucket_id, key, seq)`. `to_s3_error` maps `DeleteMarker` provisionally to `NoSuchKey` (Task 6 gives it its headers and the 405). `mucket-s3` call sites pass `&VersionSelector::Latest`; `versionId` stays `501`.

- [ ] **Step 1: Failing store tests** (`tests/versions.rs`):

```rust
#[tokio::test] async fn reads_address_versions() {
    // Enabled; V1 (b"one"), V2 (b"second"). head(Latest) → V2, is_latest true. head(Id V1) → size 3, V1's etag, is_latest false.
    // get(Id V1) bytes == b"one". head(Null) → Err(NoSuchVersion). head(Id of another key's version) → Err(NoSuchVersion).
    // head(Latest) on a missing key → Err(NoSuchKey); head(Null) on a missing key → Err(NoSuchVersion)
}
#[tokio::test] async fn null_version_addressable_in_every_state() {
    // Unversioned: put → get(Null) Ok. Enabled: put V1 → get(Null) still the first body, get(Latest) → V1. Suspended: same.
}
#[tokio::test] async fn delete_marker_reads() {
    // Enabled; put V1; delete → marker M. head(Latest), get(Latest), set_object_tags(Latest), head_part(Latest, 1), object_parts(Latest)
    //   → Err(DeleteMarker { version_id == M, explicit: false, .. }); the same five with Id M → explicit: true;
    // last_modified within 5 s of now. head(Id V1) → Ok
}
#[tokio::test] async fn tags_are_per_version() {
    // V1, V2; set_object_tags(Id V1, {a:1}) → returned version_id == V1, tags {a:1}; head(Latest).meta.tags empty;
    // V1's etag and last_modified unchanged; rows still 2
}
#[tokio::test] async fn gc_keeps_aged_noncurrent_versions() {
    // gc_grace 3600 s; Enabled; V1, V2, V3 then a marker; age every file under the bucket dir to now − 2 h;
    // gc() → blobs_removed 0; drop, reopen, gc() → 0; get(Id V1 | V2 | V3) each byte-exact
}
#[tokio::test] async fn crash_between_delete_commit_and_unlink_leaves_orphan_only() {
    // gc_grace 3600 s; Enabled; V1, V2; read V1's blob file bytes and path; delete(Id V1); write the bytes back at the path
    // (state after a crash before the unlink); drop, reopen: head(Id V1) → Err(NoSuchVersion); violations 0;
    // gc() → 0 (fresh); age that file 2 h → gc() → blobs_removed 1; get(Id V2) byte-exact
}
#[tokio::test] async fn crash_between_install_and_commit_adds_no_version() {
    // gc_grace 3600 s; Enabled; put V1. Simulate rename-without-commit as in tests/multipart.rs
    // crash_after_part_install_leaves_unlisted_orphan (begin_blob, write, finish, rename tmp_path into the bucket dir by hand).
    // reopen: rows == [(V1, true, false)]; gc() fresh → 0; aged → blobs_removed 1; get(Latest) == V1
}
```

`tests/reader.rs`:

```rust
#[tokio::test] async fn reader_of_deleted_version_finishes() {
    // gc_grace 3600 s; Enabled. Multipart M1 (3 parts × 64 KiB, bytes 1, 2, 3) then single-blob V2 on the same key.
    // r1 = get(Id M1) reader, r2 = get(Id V2) reader; delete(Id M1); delete(Id V2); put V3; age all files 2 h; gc() → blobs_removed 0 for
    // M1's parts (pinned). Stream r1 → M1's bytes; stream r2 → V2's bytes. Drop both → files under the bucket dir == V3's blob only
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-store --test versions --test reader` → FAIL.
- [ ] **Step 3: Implement** the Interfaces block.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(store): read, tag and pin object versions; delete markers on read`.

---

### Task 3: Store — list_versions; bucket check before zero-limit returns

**Files:**
- Create: `crates/mucket-store/src/list_versions.rs`, `crates/mucket-store/tests/list_versions.rs`
- Modify: `crates/mucket-store/src/{lib.rs,list.rs,multipart.rs}`
- Test: `crates/mucket-store/tests/{list_versions.rs,list.rs,multipart.rs}`, unit test in `list_versions.rs`

**Interfaces:**
- Consumes: `successor`, `find`, `start_after_cursor`, `Cursor` (`list.rs`); `COLUMNS`, `from_row`, `version_seq`, `NULL_VERSION_ID`, `ensure_bucket` (Tasks 1–2).
- Produces:

```rust
#[derive(Clone, Debug, Default)]
pub struct VersionListQuery { pub prefix: String, pub delimiter: Option<String>, pub key_marker: Option<String>,
                              pub version_id_marker: Option<String>, pub max_keys: u32 }
#[derive(Debug)]
pub struct VersionListPage { pub versions: Vec<ObjectVersion>,          // listing order; markers have is_delete_marker
                             pub common_prefixes: Vec<String>, pub is_truncated: bool,
                             pub next_key_marker: Option<String>, pub next_version_id_marker: Option<String> }
impl Store { pub async fn list_versions(&self, bucket: &Bucket, q: VersionListQuery) -> Result<VersionListPage, StoreError>; }
pub(crate) const VERSION_SCAN_SQL: &str;   // the page query, shared with the query-plan unit test
```

Rules. Order: `key` ascending, then `seq` descending (primary-key order; the query has no other `ORDER BY` cost). Lower bound: no `key_marker` → from the prefix; `key_marker` alone → keys strictly after it (through `start_after_cursor`, so a common prefix that the marker lies at or inside is skipped); `key_marker` + `version_id_marker` → the rows of `key_marker` with `seq < S`, then keys after it, where `S` = `version_seq(marker)` for an id marker (whether or not that row still exists), and for `null` the `seq` of the key's `null` row, or — when the key has no `null` row — no bound (all of the key's rows); a marker that is neither `null` nor decodable → `Err(InvalidVersionId)`; `version_id_marker` when `key_marker` lies inside a common prefix is ignored (the prefix is skipped). Entries (versions, markers, common prefixes) count toward `max_keys`; `is_truncated` when one more entry exists. When truncated: `next_key_marker` = the last returned entry's key (or the common prefix), `next_version_id_marker` = that entry's version id (`None` after a common prefix). `max_keys == 0` → empty page, not truncated, **after** `ensure_bucket`. The same reordering is applied to `list_objects` (`max_keys == 0`) and `list_uploads` (`max_uploads == 0`): both run `ensure_bucket` in a read snapshot before returning the empty page.

- [ ] **Step 1: Failing unit test** in `list_versions.rs`: `version_listing_uses_no_sort` — on an in-memory connection with `SCHEMA` applied, `EXPLAIN QUERY PLAN` of `VERSION_SCAN_SQL` names `PRIMARY KEY` and no row contains `TEMP B-TREE`.

- [ ] **Step 2: Failing store tests** (`tests/list_versions.rs`; fixture in an Enabled bucket unless stated: `a`: V1, V2 · `b`: V1, then a delete marker M · `c/1`: V1 · `c/2`: V1, V2 · `d`: a `null` version written while Unversioned, then V1; expected full order `E = [a:V2, a:V1, b:M, b:V1, c/1:V1, c/2:V2, c/2:V1, d:V1, d:null]`):

```rust
#[tokio::test] async fn orders_by_key_then_newest_first() {
    // max_keys 1000 → versions == E as (key, version_id); is_latest true exactly for a:V2, b:M, c/1:V1, c/2:V2, d:V1;
    // is_delete_marker true only for b:M; not truncated; no next markers
}
#[tokio::test] async fn pages_on_key_and_version_markers() {
    // max_keys 2, following next markers → concatenation == E; on every truncated page the next markers equal the last entry's
    // (key, version_id); the last page is not truncated
}
#[tokio::test] async fn marker_naming_a_deleted_version_resumes_exactly() {
    // page 1 = max_keys 3 → [a:V2, a:V1, b:M]; delete all three by Id; page 2 with (key_marker "b", version_id_marker M) → starts at b:V1.
    // Then the full loop on a fresh fixture: repeat { page (max_keys 4) from the previous next markers; delete every entry by Id/Null }
    // until not truncated → every element of E deleted exactly once (each delete reports found: true); no rows left
}
#[tokio::test] async fn key_marker_alone_skips_the_whole_key() { /* key_marker "a" → first entry b:M */ }
#[tokio::test] async fn null_version_id_marker() {
    // (d, V1) → [d:null]; (d, "null") → []; after delete(d, Null): (d, "null") → [d:V1] (no null row: the key is listed from its newest)
}
#[tokio::test] async fn delimiter_groups_and_counts_once() {
    // delimiter "/" → versions a.., b.., d.. and common_prefixes ["c/"]; with max_keys 5 → [a:V2, a:V1, b:M, b:V1] + ["c/"], truncated,
    // next_key_marker "c/", next_version_id_marker None; next page (key_marker "c/") → [d:V1, d:null], no prefix again
}
#[tokio::test] async fn prefix_filter() { /* prefix "c/" → [c/1:V1, c/2:V2, c/2:V1]; prefix "c/", delimiter "/" → same, no prefixes */ }
#[tokio::test] async fn malformed_version_marker_is_invalid() { /* (key_marker "a", version_id_marker "abc") → Err(InvalidVersionId) */ }
#[tokio::test] async fn unversioned_bucket_lists_null_versions() { /* 3 keys, never versioned → each ("null", is_latest true) */ }
#[tokio::test] async fn zero_limits_still_check_the_bucket() {
    // handle b; list_versions(max_keys 0), list_objects(max_keys 0), list_uploads(max_uploads 0) → Ok, empty, not truncated;
    // delete_bucket; the same three calls with the stale handle → Err(NoSuchBucket)
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-store --lib list_versions && cargo test -p mucket-store --test list_versions` → FAIL.
- [ ] **Step 4: Implement** per the rules, reading rows in the batches `list.rs` uses (`FIRST_BATCH` doubling to `MAX_BATCH`) and seeking past a common prefix with `successor`.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `feat(store): list object versions; zero-limit listings check the bucket`.

---

### Task 4: PutBucketVersioning and GetBucketVersioning

**Files:**
- Create: `conformance/tests/versioning.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,bucket_ops.rs,unsupported.rs}`, `crates/mucket/src/server.rs` (`needs_body_digest` and its unit test), `conformance/src/lib.rs`, `conformance/cases.toml`, `README.md`
- Test: `conformance/tests/versioning.rs`, unit test in `server.rs`

**Interfaces:**
- Consumes: `Store::set_bucket_versioning(&self, bucket: &Bucket, enabled: bool)`, `Bucket.versioning: Versioning` (Task 1); `verify_body_digest(headers, digest, required)`, `body_digest(&extensions)`, `reject`, `reject_expected_owner`.
- Produces:

```rust
// bucket_ops.rs
pub(crate) async fn put_bucket_versioning(s3: &MucketS3, req: S3Request<PutBucketVersioningInput>)
    -> S3Result<S3Response<PutBucketVersioningOutput>>;
pub(crate) async fn get_bucket_versioning(s3: &MucketS3, req: S3Request<GetBucketVersioningInput>)
    -> S3Result<S3Response<GetBucketVersioningOutput>>;
// unsupported.rs
pub fn check_put_bucket_versioning(input: &PutBucketVersioningInput) -> S3Result<()>;  // expected owner, x-amz-mfa, MfaDelete element → 501
pub fn check_get_bucket_versioning(input: &GetBucketVersioningInput) -> S3Result<()>;  // expected owner → 501
// server.rs: needs_body_digest → PUT with query key `tagging` or `versioning`, POST with query key `delete`
// conformance/src/lib.rs
pub async fn set_versioning(t: &Target, bucket: &str, status: BucketVersioningStatus);   // panics on error
pub async fn versioned_bucket(t: &Target) -> String;                                     // fresh_bucket + Enabled
```

Handler order (`put_bucket_versioning`): `check_put_bucket_versioning` → `get_bucket` (`NoSuchBucket`) → `verify_body_digest(.., false)` → `Status` absent → `400` `S3ErrorCode::IllegalVersioningConfigurationException` "The Versioning element must be specified"; `Status` neither `Enabled` nor `Suspended` → `400 MalformedXML` → `set_bucket_versioning`. `get_bucket_versioning`: `status` = `None` (Unversioned) / `Enabled` / `Suspended`; `mfa_delete` always `None`.

- [ ] **Step 1: Failing unit test** in `server.rs`: extend `body_digest_applies_to_xml_bodies_only` with `PUT /b?versioning` → true, `GET /b?versioning` → false, `PUT /b/k?versionId=1` → false.

- [ ] **Step 2: Failing conformance tests** (`versioning.rs`, each added to `cases.toml`):

```rust
#[tokio::test] async fn versioning_state_machine() {            // ops PutBucketVersioning, GetBucketVersioning
    // fresh bucket: GetBucketVersioning → status None, mfa_delete None; raw GET /<b>?versioning → 200, body has a
    //   VersioningConfiguration root and no "<Status>"
    // Put Enabled → 200, empty body; Get → Enabled. Put Suspended → Get → Suspended. Put Enabled → Get → Enabled.
    // Put Enabled twice → 200 both
}
#[tokio::test] async fn suspend_never_versioned_bucket() {      // unverified (research 4)
    // fresh bucket: Put Suspended → 200; Get → Suspended
}
#[tokio::test] async fn versioning_invalid_configurations() {   // ops PutBucketVersioning, GetBucketVersioning
    // raw PUT ?versioning with Content-MD5: body <VersioningConfiguration/> → 400 "IllegalVersioningConfigurationException";
    // <Status>Disabled</Status> → 400 "MalformedXML"; body "not xml" → 400 "MalformedXML";
    // valid body with a wrong Content-MD5 → 400 "BadDigest"; afterwards Get → status None
}
#[tokio::test] async fn versioning_missing_bucket() { /* Put and Get on a random name → 404 "NoSuchBucket" */ }
#[tokio::test] async fn versioning_unsupported_inputs_are_501() {   // Mucket only
    // raw PUT ?versioning: <MfaDelete>Enabled</MfaDelete> with Status Enabled → 501; <MfaDelete>Disabled</MfaDelete> → 501;
    // header x-amz-mfa "123456 654321" → 501; x-amz-expected-bucket-owner on PUT and on GET → 501; afterwards Get → status None
}
```

Deviation on the last: `versioning-unsupported-inputs: Mucket answers 501 NotImplemented for an MfaDelete element or an x-amz-mfa header on PutBucketVersioning (MFA delete is not implemented) and for x-amz-expected-bucket-owner on PutBucketVersioning and GetBucketVersioning; AWS applies them`.

- [ ] **Step 3: Run** `cargo test -p mucket --lib body_digest_applies_to_xml_bodies_only && cargo test -p conformance --test versioning` → FAIL.
- [ ] **Step 4: Implement.** Flip `GetBucketVersioning` and `PutBucketVersioning` in `OP_TABLE`; add the two trait methods in `lib.rs`; handlers and guards as above.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README: the `versioning-unsupported-inputs` line; Status list gains `GetBucketVersioning`, `PutBucketVersioning`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html` on `versioning_state_machine`; `# unverified:` comments on `suspend_never_versioned_bucket` ("Suspended is accepted on a never-versioned bucket") and `versioning_invalid_configurations` ("IllegalVersioningConfigurationException for a missing Status, MalformedXML for an unknown one").
- [ ] **Step 7: Commit** `feat(s3): PutBucketVersioning and GetBucketVersioning`.

---

### Task 5: ListObjectVersions, DeleteObject by version, harness cleanup

**Files:**
- Create: `crates/mucket-s3/src/versions.rs`, `conformance/tests/list_versions.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,list_ops.rs,object_ops.rs,unsupported.rs}`, `conformance/src/lib.rs`, `conformance/tests/versioning.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `versions.rs`, `conformance/tests/{list_versions.rs,versioning.rs}`

**Interfaces:**
- Consumes: `Store::list_versions(&self, bucket: &Bucket, q: VersionListQuery) -> Result<VersionListPage, StoreError>` with `VersionListQuery { prefix: String, delimiter: Option<String>, key_marker: Option<String>, version_id_marker: Option<String>, max_keys: u32 }` and `VersionListPage { versions: Vec<ObjectVersion> /* listing order; is_latest, is_delete_marker set */, common_prefixes: Vec<String>, is_truncated: bool, next_key_marker: Option<String>, next_version_id_marker: Option<String> }` (Task 3); `Store::delete_object(&self, bucket: &Bucket, key: &str, sel: &VersionSelector) -> Result<Deletion, StoreError>`, `VersionSelector::parse(Option<&str>) -> Result<Self, StoreError>`, `Deletion`, `Versioning`, `Bucket.versioning` (Task 1); `set_versioning`, `versioned_bucket` (Task 4); `url_encode`, `parse_encoding`, `parse_max_keys`, `bucket_owner`, `listed_storage_class`, `last_modified` (`list_ops.rs`, `object_headers.rs`).
- Produces:

```rust
// versions.rs
pub(crate) fn selector(version_id: Option<&str>) -> S3Result<VersionSelector>;
// Some("") → 400 InvalidArgument "Version id cannot be the empty string"; else VersionSelector::parse through to_s3_error.
// Plan 4 hook: a request is version-addressed iff selector(..)?.is_explicit().
pub(crate) fn version_header(bucket: &Bucket, version_id: &str, explicit: bool) -> Option<String>;
// Some(id) when id != "null", or bucket.versioning != Unversioned, or explicit; else None
// list_ops.rs
pub(crate) async fn list_object_versions(s3: &MucketS3, req: S3Request<ListObjectVersionsInput>)
    -> S3Result<S3Response<ListObjectVersionsOutput>>;
// unsupported.rs
pub fn check_list_object_versions(input: &ListObjectVersionsInput) -> S3Result<()>;  // expected owner, request payer, optional-object-attributes
// conformance/src/lib.rs
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed { pub key: String, pub version_id: String, pub is_latest: bool, pub is_delete_marker: bool,
                    pub etag: Option<String> }
pub async fn all_versions(t: &Target, bucket: &str) -> Vec<Listed>;
// every page (key-marker + version-id-marker); per page the Versions then the DeleteMarkers, each in response order
```

`list_object_versions`: `max-keys` default and cap 1000, negative → `InvalidArgument` (`parse_max_keys`); `version-id-marker` non-empty without `key-marker` → `400 InvalidArgument` "A version-id marker cannot be specified without a key marker."; an empty `version-id-marker` or `key-marker` is treated as absent; `InvalidVersionId` from the store → `InvalidArgument` (via `to_s3_error`). Output: `Name`, `Prefix`, `KeyMarker` and `VersionIdMarker` always (empty string when absent), `MaxKeys`, `IsTruncated`, `Delimiter` and `EncodingType` when given, `NextKeyMarker`/`NextVersionIdMarker` when truncated, `CommonPrefixes`; each non-marker entry → `Versions` (`Key`, `VersionId`, `IsLatest`, `LastModified`, `ETag`, `Size`, `StorageClass` via `listed_storage_class`, `Owner`, `ChecksumAlgorithm` and `ChecksumType` from the stored checksum); each marker → `DeleteMarkers` (`Key`, `VersionId`, `IsLatest`, `LastModified`, `Owner`). `encoding-type=url` encodes `Key`, `Prefix`, `Delimiter`, `KeyMarker`, `NextKeyMarker`; never version ids.

`delete_object` handler: `check_delete_object` (without the `versionId` reject) → `selector(version_id)` → `get_bucket` → `store.delete_object` → output: `Plain` → no version fields; `MarkerCreated { version_id }` → `delete_marker: Some(true)`, `version_id: Some(version_id)`; `VersionRemoved { version_id, was_marker, .. }` → `version_id: Some(version_id)`, `delete_marker: was_marker.then_some(true)`. Status 204 in every case, also for `found: false`.

`Target::destroy_bucket`: after aborting uploads, loop `list_object_versions` with `key_marker`/`version_id_marker`; delete every version and delete marker with `delete_object().version_id(..)`; continue while `is_truncated == Some(true)`, panicking with "ListObjectVersions of {name} is truncated without next markers" when both next markers are `None`; then `delete_bucket`. The `list_objects_v2` loop is removed.

- [ ] **Step 1: Failing unit tests** in `versions.rs`: `selector_maps_inputs` (`None` → `Latest`; `Some("null")` → `Null`; `Some("")` and `Some("abc")` → 400 `InvalidArgument`); `version_header_rule` (Unversioned bucket: `("null", false)` → `None`, `("null", true)` → `Some("null")`; Enabled: `("null", false)` → `Some("null")`; any bucket with a non-null id → `Some(id)`).

- [ ] **Step 2: Failing conformance tests.** `list_versions.rs` (ops `ListObjectVersions` plus `PutBucketVersioning`, `PutObject`, `DeleteObject` where used; bodies distinguish versions — ids are read from the listing, not from PutObject, until Task 6):

```rust
#[tokio::test] async fn list_versions_shape_and_order() {
    // Enabled; put a (b"1"), a (b"22"), b (b"3"); delete b.
    // Name; Prefix ""; MaxKeys 1000; IsTruncated false; no NextKeyMarker / NextVersionIdMarker; raw body has KeyMarker and VersionIdMarker elements, both empty
    // Versions (in order): [a size 2 IsLatest true, a size 1 IsLatest false, b size 1 IsLatest false]; ids non-empty, distinct, != "null";
    //   each has ETag == quoted md5 of its body, StorageClass STANDARD, Owner.ID, LastModified
    // DeleteMarkers: [b IsLatest true] with VersionId, Owner.ID, LastModified
}
#[tokio::test] async fn list_versions_pagination() {
    // same fixture; max-keys 2, following NextKeyMarker + NextVersionIdMarker: every page has <= 2 entries (versions + markers + prefixes),
    // each (key, version id) appears exactly once, 4 in total; the last page has IsTruncated false and no next markers
}
#[tokio::test] async fn list_versions_key_marker_alone() { /* key-marker "a" → only b's version and marker */ }
#[tokio::test] async fn list_versions_prefix_and_delimiter() {
    // x/1 (2 versions), x/2, y: delimiter "/" → CommonPrefixes ["x/"], Versions [y]; prefix "x/" → 3 versions;
    // delimiter "/" with max-keys 1 → page 1: CommonPrefixes ["x/"], no versions, IsTruncated, NextKeyMarker "x/"; key-marker "x/" → [y]
}
#[tokio::test] async fn list_versions_encoding_type_url() {
    // key "sp ace/ü+" ×2 versions, max-keys 1, prefix "sp ace/", delimiter "+", then key-marker = that key:
    // Key, Prefix, Delimiter, KeyMarker, NextKeyMarker percent-encoded; EncodingType "url"; VersionId and NextVersionIdMarker verbatim
}
#[tokio::test] async fn list_versions_max_keys() { /* 0 → empty, IsTruncated false; 5000 → MaxKeys 1000; -1 → 400 "InvalidArgument" */ }
#[tokio::test] async fn list_versions_marker_errors() {    // unverified (research 24)
    // version-id-marker=<a real id> without key-marker → 400 "InvalidArgument"; key-marker=a&version-id-marker=abc → 400 "InvalidArgument"
}
#[tokio::test] async fn list_versions_unversioned_bucket() { /* never versioned, 2 keys → VersionId "null", IsLatest true, no markers */ }
#[tokio::test] async fn list_versions_missing_bucket() { /* 404 "NoSuchBucket" */ }
#[tokio::test] async fn list_versions_interleaves_markers_and_versions() {     // AWS only
    // fixture of list_versions_shape_and_order, raw XML: byte offsets satisfy last <Version> of a < the <DeleteMarker> of b < the <Version> of b
}
#[tokio::test] async fn list_versions_xml_order_current_behavior() {           // Mucket only
    // same fixture: the <DeleteMarker> element precedes every <Version> element
}
#[tokio::test] async fn list_versions_unsupported_inputs_are_501() {           // Mucket only
    // x-amz-expected-bucket-owner, x-amz-request-payer, x-amz-optional-object-attributes: RestoreStatus → 501
}
#[tokio::test] async fn delete_everything_page_by_page() {                     // ops ListObjectVersions, DeleteObject, DeleteBucket
    // Enabled; keys k0..k4 with 3 versions each; delete k1 and k3 (markers) → 17 entries.
    // loop { page with max-keys 4 and the previous page's next markers; DELETE each Version and DeleteMarker by versionId (204) }
    // until IsTruncated is false; total deleted == 17; a full listing is empty; DeleteBucket → 204
}
```

Deviations: `list-versions-xml-order: s3s serializes every DeleteMarker element before every Version element in ListObjectVersions; S3 interleaves them in key order, newest first (SDK clients parse them into separate lists and see no difference)` on the interleave pair; `list_versions_unsupported_inputs_are_501` carries `list-unsupported-inputs` with its sentence changed as in Step 6.

`versioning.rs` (ops `DeleteObject`, `ListObjectVersions`, `PutBucketVersioning`, `PutObject`):

```rust
#[tokio::test] async fn simple_delete_in_each_state() {
    // never versioned: put; raw DELETE → 204, no x-amz-version-id, no x-amz-delete-marker; all_versions empty.
    // Enabled: put; DELETE → 204, x-amz-delete-marker "true", x-amz-version-id == id of the listed latest marker; the version is still listed;
    //   DELETE again → a second marker with another id (3 entries). DELETE of a key never written → 204, x-amz-delete-marker "true", 1 marker.
    // Suspended (after Enabled, key with one id-version V and one later null version): DELETE → 204, x-amz-delete-marker "true",
    //   x-amz-version-id "null"; entries == {null marker (latest), V}; DELETE again → the same two entries
}
#[tokio::test] async fn delete_marker_by_version_id_restores_object() {
    // Enabled; put (b"v1"); DELETE → marker M. DELETE ?versionId=M → 204, x-amz-delete-marker "true", x-amz-version-id M.
    // all_versions == [the v1 version, is_latest true]; ListObjectsV2 lists the key again
}
#[tokio::test] async fn delete_latest_version_promotes_previous() {
    // Enabled; put b"1", b"22" → ids V1, V2 (from the listing). DELETE ?versionId=V2 → 204, x-amz-version-id V2, no x-amz-delete-marker.
    // all_versions == [V1 is_latest true]. DELETE ?versionId=V1 → 204; all_versions empty; ListObjectsV2 empty
}
#[tokio::test] async fn delete_version_id_errors() {
    // DELETE ?versionId=abc → 400 "InvalidArgument"; DELETE ?versionId= → 400 "InvalidArgument" (unverified);
    // DELETE key k ?versionId=<id of another key's version> → 204 (unverified, research 16), x-amz-version-id echoed; all_versions unchanged
}
#[tokio::test] async fn delete_null_version_in_unversioned_bucket() {
    // never versioned: put; DELETE ?versionId=null → 204, x-amz-version-id "null"; all_versions empty
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib versions && cargo test -p conformance --test list_versions --test versioning` → FAIL.
- [ ] **Step 4: Implement.** Flip `ListObjectVersions`; add the trait method; `mod versions;` in `lib.rs`; remove `reject(input.version_id.is_some(), "versionId")` from `check_delete_object`; `destroy_bucket` and `all_versions` as specified.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS (every conformance test now cleans up through the new `destroy_bucket`). fmt + clippy.
- [ ] **Step 6: Docs** (cases.toml, every occurrence, + README). `unsupported-object-headers`: `for versionId, x-amz-mfa, x-amz-bypass-governance-retention, If-Match and x-amz-if-match-* on DeleteObject` → `for x-amz-mfa, x-amz-bypass-governance-retention, If-Match and x-amz-if-match-* on DeleteObject`. `list-unsupported-inputs`: `on ListObjects and ListObjectsV2` → `on ListObjects, ListObjectsV2 and ListObjectVersions`. New README line for `list-versions-xml-order`; Status gains `ListObjectVersions`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html` on `list_versions_shape_and_order`, `list_versions_prefix_and_delimiter`, `list_versions_encoding_type_url`, `list_versions_interleaves_markers_and_versions`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html` on `simple_delete_in_each_state`, `delete_marker_by_version_id_restores_object`, `delete_latest_version_promotes_previous`; `# unverified:` on `list_versions_pagination` ("next markers name the last returned entry"), `list_versions_marker_errors`, `delete_version_id_errors`.
- [ ] **Step 7: Commit** `feat(s3): ListObjectVersions and DeleteObject by version id`.

---

### Task 6: PutObject, GetObject and HeadObject with versions and delete markers

**Files:**
- Modify: `crates/mucket-s3/src/{error.rs,object_ops.rs,object_headers.rs,unsupported.rs}`, `conformance/src/lib.rs`, `conformance/tests/{versioning.rs,conditional_writes.rs,buckets.rs,multipart.rs}`, `conformance/cases.toml`, `README.md`
- Test: unit test in `error.rs`, `conformance/tests/{versioning.rs,conditional_writes.rs,buckets.rs}`

**Interfaces:**
- Consumes: `Store::head_object(&self, bucket, key, sel: &VersionSelector)`, `Store::get_object(&self, bucket, key, sel: &VersionSelector)`, `Store::head_part(&self, bucket, key, sel: &VersionSelector, part_number: u32)`, `StoreError::DeleteMarker { version_id: String, last_modified: SystemTime, explicit: bool }` (Task 2); `selector(Option<&str>) -> S3Result<VersionSelector>`, `version_header(&Bucket, &str, bool) -> Option<String>`, `all_versions`, `Listed` (Task 5); `set_versioning`, `versioned_bucket` (Task 4); `ObjectHeaders`, `whole_seconds`, `http_date` (`object_headers.rs`; `http_date` becomes `pub(crate)`).
- Produces:

```rust
// object_headers.rs
impl ObjectHeaders { pub(crate) fn with_version_id(self, version_id: Option<String>) -> Self; }  // → version_id on Get/Head output
// error.rs — to_s3_error arm for StoreError::DeleteMarker
// explicit == false → 404 NoSuchKey; headers x-amz-delete-marker: true, x-amz-version-id: <id>
// explicit == true  → 405 MethodNotAllowed "The specified method is not allowed against this resource.";
//                     headers x-amz-delete-marker: true, x-amz-version-id: <id>, last-modified: <HTTP date, whole seconds>, allow: DELETE
// conformance/src/lib.rs
pub async fn put_version(t: &Target, bucket: &str, key: &str, body: &'static [u8]) -> String;
// SDK PutObject; returns output.version_id(), panicking when it is absent
```

`put_object`: `output.version_id = version_header(&bucket, &version.version_id, false)`. `get_object`/`head_object`: `selector(input.version_id.as_deref())?` before `get_bucket`; the store calls take the selector; preconditions, ranges and `partNumber` apply to the selected version; `.with_version_id(version_header(&bucket, &version.version_id, sel.is_explicit()))`. `check_read_input!` loses its `versionId` reject; `check_get_object_attributes` keeps one explicitly (`reject(input.version_id.is_some(), "versionId")`) until Task 8.

- [ ] **Step 1: Failing unit test** in `error.rs`: `delete_marker_errors_carry_headers` — `explicit: false` → status 404, code `NoSuchKey`, headers `x-amz-delete-marker` = `true` and `x-amz-version-id` = the id, no `allow`; `explicit: true` with `last_modified` = `UNIX_EPOCH + 1.9 s` → status 405, code `MethodNotAllowed`, `last-modified` = `Thu, 01 Jan 1970 00:00:01 GMT`, `allow` = `DELETE`.

- [ ] **Step 2: Failing conformance tests** (`versioning.rs`; ops `PutObject`, `GetObject`, `HeadObject` plus those used):

```rust
#[tokio::test] async fn put_returns_version_ids_per_state() {
    // never versioned: raw PUT → no x-amz-version-id; raw GET and HEAD → no x-amz-version-id (unverified).
    // Enabled: two raw PUTs (b"one", b"second") → x-amz-version-id V1 != V2, neither "null"; GET → b"second", x-amz-version-id V2;
    //   GET ?versionId=V1 → b"one", ETag md5("one"), x-amz-version-id V1; HEAD ?versionId=V1 → Content-Length 3, x-amz-version-id V1;
    //   all_versions ids == [V2, V1].
    // Suspended: raw PUT → x-amz-version-id "null" (unverified); GET ?versionId=null → that body, x-amz-version-id "null"
}
#[tokio::test] async fn preexisting_object_becomes_null_version() {
    // never versioned: put b"old". Enable. GET → b"old", x-amz-version-id "null"; GET ?versionId=null → b"old".
    // put_version(b"new") → V; GET → b"new"; GET ?versionId=null → b"old"; all_versions == [V latest, null]
}
#[tokio::test] async fn suspended_put_replaces_only_null_version() {
    // Enabled: put_version(b"A") → VA. Suspended: put b"B"; put b"C". all_versions == [null latest, VA];
    // GET → b"C"; GET ?versionId=null → b"C"; GET ?versionId=VA → b"A". Enable again: put_version(b"D") → VD; 3 entries; null still b"C"
}
#[tokio::test] async fn get_and_head_latest_delete_marker() {
    // Enabled; put; DELETE → marker M. GET → 404 "NoSuchKey", x-amz-delete-marker "true", x-amz-version-id M (version id unverified);
    // HEAD → 404, x-amz-delete-marker "true", empty body
}
#[tokio::test] async fn get_and_head_delete_marker_by_version_id() {
    // GET ?versionId=M → 405 "MethodNotAllowed", x-amz-delete-marker "true", Last-Modified parses as an HTTP date within 5 min of now,
    //   Allow "DELETE" (unverified); HEAD ?versionId=M → 405 with the same three headers, empty body
}
#[tokio::test] async fn version_id_errors() {
    // GET and HEAD ?versionId=abc → 400 ("InvalidArgument" on GET); ?versionId= → 400 (unverified);
    // ?versionId=<id of another key's version> → 404 ("NoSuchVersion" on GET); ?versionId=null on a key with no null version → 404 "NoSuchVersion";
    // missing key with ?versionId=null → 404 "NoSuchVersion" (unverified); missing key without versionId → 404 "NoSuchKey"
}
#[tokio::test] async fn metadata_is_per_version() {
    // Enabled; V1: b"one", Content-Type text/plain, x-amz-meta-n 1, SDK CRC32; V2: b"second", application/json, x-amz-meta-n 2.
    // HEAD ?versionId=V1 with checksum mode → V1's ETag, Content-Type, x-amz-meta-n, x-amz-checksum-crc32; HEAD (latest) → V2's.
    // Range "bytes=1-1" on ?versionId=V1 → b"n"; If-None-Match: <V1 ETag> on ?versionId=V1 → 304; on latest → 200
}
#[tokio::test] async fn list_objects_hide_delete_marked_keys() {     // ops ListObjects, ListObjectsV2
    // Enabled; a (2 versions), b (1 version + marker), c. ListObjectsV2 and ListObjects → keys [a, c]; a's Size is its latest's;
    // KeyCount 2; with max-keys 1 pagination visits [a], [c]. After DELETE ?versionId=<b's marker> → [a, b, c]
}
```

`buckets.rs`:

```rust
#[tokio::test] async fn delete_bucket_with_versions_or_markers_is_not_empty() {   // ops DeleteBucket, DeleteObject, ListObjectsV2
    // Enabled; put k; DELETE k (marker): ListObjectsV2 empty, DeleteBucket → 409 "BucketNotEmpty".
    // DELETE the marker by id → DeleteBucket → 409 (one version). DELETE the version by id → DeleteBucket → 204
}
```

`conditional_writes.rs` (ops `PutObject`):

```rust
#[tokio::test] async fn conditional_put_in_versioned_bucket() {
    // Enabled; put_version → V1 (etag e1). PUT If-None-Match: * → 412 "PreconditionFailed", versions unchanged.
    // PUT If-Match: "e1" → 200 with a new x-amz-version-id; V1 still listed. PUT If-Match: "e1" again → 412 (latest changed)
}
#[tokio::test] async fn conditional_put_with_delete_marker_latest() {
    // Enabled; put_version (etag e1); DELETE → marker. PUT If-Match: "e1" → 404 "NoSuchKey"; PUT If-None-Match: * → 200;
    // all_versions == [new latest, marker, V1]
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib error && cargo test -p conformance --test versioning --test buckets --test conditional_writes` → FAIL.
- [ ] **Step 4: Implement** per the Interfaces block. In `conformance/tests/multipart.rs` `get_and_head_unsupported_inputs_are_501`, remove the `("versionId", "versionId=null", None)` row.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** `unsupported-object-headers` (every occurrence + README): `for versionId and SSE-C on GetObject and HeadObject` → `for SSE-C on GetObject and HeadObject`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeleteMarker.html` on the two delete-marker cases; `…/userguide/AddingObjectstoVersionSuspendedBuckets.html` on `suspended_put_replaces_only_null_version`; `…/userguide/Versioning.html` on `preexisting_object_becomes_null_version`, `metadata_is_per_version`; `…/userguide/conditional-writes.html` on both conditional cases; `…/API/API_DeleteBucket.html` on the bucket case; `# unverified:` on `put_returns_version_ids_per_state` ("no x-amz-version-id in a never-versioned bucket; x-amz-version-id: null on a Suspended PUT") and `version_id_errors`.
- [ ] **Step 7: Commit** `feat(s3): version ids on PutObject; versionId and delete markers on GetObject and HeadObject`.

---

### Task 7: DeleteObjects with per-entry VersionId

**Files:**
- Modify: `crates/mucket-s3/src/{object_ops.rs,unsupported.rs}`, `conformance/tests/delete_objects.rs`, `conformance/cases.toml`, `README.md`
- Test: `conformance/tests/delete_objects.rs`

**Interfaces:**
- Consumes: `Store::delete_objects(&self, bucket: &Bucket, targets: Vec<(String, VersionSelector)>) -> Result<Vec<Deletion>, StoreError>`, `Deletion` (Task 1); `selector` (Task 5); `put_version`, `all_versions`, `versioned_bucket`, `set_versioning` (Tasks 4–6).
- Produces: `delete_objects` handler output per entry, in request order:

| Entry outcome | `<Deleted>` / `<Error>` |
|---|---|
| `Plain { .. }` | `Key` |
| `MarkerCreated { version_id }` | `Key`, `DeleteMarker` true, `DeleteMarkerVersionId` = `version_id` |
| `VersionRemoved { version_id, was_marker: false, .. }` | `Key`, `VersionId` |
| `VersionRemoved { version_id, was_marker: true, .. }` | `Key`, `VersionId`, `DeleteMarker` true, `DeleteMarkerVersionId` = `version_id` |
| `VersionId` empty or malformed (`selector` fails) | `<Error>`: `Code` `NoSuchVersion`, `Message` "The specified version does not exist.", `Key`, `VersionId` as sent |
| key longer than 1024 bytes | `<Error>` `KeyTooLongError` (unchanged) |

Entries that fail validation are not sent to the store; the rest go in one `delete_objects` call (one transaction). `quiet` omits `Deleted`, keeps `Error`.

- [ ] **Step 1: Failing conformance tests** (ops `DeleteObjects` plus those used):

```rust
#[tokio::test] async fn delete_objects_creates_markers_in_versioned_bucket() {
    // Enabled; put a, b. Delete [a, b, missing] → 3 Deleted, each DeleteMarker true and DeleteMarkerVersionId == the key's latest marker id
    // from all_versions, no VersionId; a's and b's versions still listed; ListObjectsV2 empty
}
#[tokio::test] async fn delete_objects_by_version_id() {
    // Enabled; k: V1, V2. Delete [(k, V1)] → Deleted { Key k, VersionId V1 }, no DeleteMarker, no DeleteMarkerVersionId; all_versions == [V2 latest]
}
#[tokio::test] async fn delete_objects_removing_a_marker() {
    // Enabled; put k; DELETE k → M. Delete [(k, M)] → Deleted { Key k, VersionId M, DeleteMarker true, DeleteMarkerVersionId M }; GET k → 200
}
#[tokio::test] async fn delete_objects_mixed_entries_in_order() {
    // Enabled; a: V1; b: V1, V2. Delete [(b, V1), a, (b, V1), (a, <id of b's V2>)] → 4 Deleted in request order:
    // {b, VersionId V1}, {a, DeleteMarker true, DeleteMarkerVersionId}, {b, VersionId V1}, {a, VersionId <that id>}; all_versions == b:V2, a:marker, a:V1
}
#[tokio::test] async fn delete_objects_suspended_and_unversioned() {
    // never versioned: Delete [k] → Deleted { Key k } with no version fields.
    // Suspended (after Enabled): Delete [k] → DeleteMarker true, DeleteMarkerVersionId "null"
}
#[tokio::test] async fn delete_objects_bad_version_id() {      // unverified (research 27)
    // Enabled; a, b. Delete [(a, "abc"), b] → Errors [{ Key a, VersionId "abc", Code "NoSuchVersion" }], Deleted [b …]; a's version untouched
}
```

- [ ] **Step 2: Run** `cargo test -p conformance --test delete_objects` → FAIL.
- [ ] **Step 3: Implement.** Remove `reject(object.version_id.is_some(), "VersionId")` from `check_delete_objects`; in `delete_objects_unsupported_inputs_are_501` remove the `("VersionId", "<VersionId>null</VersionId>")` row.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Docs.** `delete-objects-unsupported-inputs` (cases.toml + README): `entries with VersionId, ETag, LastModifiedTime or Size` → `entries with ETag, LastModifiedTime or Size`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html` on the first four cases and `delete_objects_suspended_and_unversioned`; `# unverified:` on `delete_objects_bad_version_id` ("per-entry NoSuchVersion error").
- [ ] **Step 6: Commit** `feat(s3): DeleteObjects by version id`.

---

### Task 8: Object tagging and GetObjectAttributes on versions

**Files:**
- Modify: `crates/mucket-s3/src/{object_ops.rs,attributes.rs,unsupported.rs}`, `conformance/tests/{tagging.rs,attributes.rs}`, `conformance/cases.toml`, `README.md`
- Test: `conformance/tests/{tagging.rs,attributes.rs}`

**Interfaces:**
- Consumes: `Store::head_object(.., sel)`, `Store::set_object_tags(&self, bucket, key, sel: &VersionSelector, tags) -> Result<ObjectVersion, StoreError>`, `Store::object_parts(&self, bucket, key, sel, after, max)` (Task 2); `selector`, `version_header` (Task 5); the `DeleteMarker` mapping of `to_s3_error` (Task 6); `put_version`, `versioned_bucket` (Tasks 4, 6).
- Produces: no new signatures. `get_object_tagging`, `put_object_tagging`, `delete_object_tagging`: `selector(input.version_id.as_deref())?`, store call with it, output `version_id: version_header(&bucket, &version.version_id, sel.is_explicit())`. `get_object_attributes`: the same, on `head_object`/`object_parts`; output `version_id` likewise; `delete_marker` never set on success. Marker and version errors come from `to_s3_error` unchanged (404 `NoSuchKey` + `x-amz-delete-marker`, 405 `MethodNotAllowed`, 404 `NoSuchVersion`, 400 `InvalidArgument`).

- [ ] **Step 1: Failing conformance tests.** `tagging.rs` (ops `GetObjectTagging`, `PutObjectTagging`, `DeleteObjectTagging`):

```rust
#[tokio::test] async fn tagging_addresses_a_version() {
    // Enabled; V1, V2. PutObjectTagging versionId V1 {a:1} → 200, VersionId V1. GetObjectTagging versionId V1 → {a:1}, VersionId V1;
    // GetObjectTagging (latest) → empty TagSet, VersionId V2. raw GET ?versionId=V1 → x-amz-tagging-count "1"; raw GET → none.
    // DeleteObjectTagging versionId V1 → 204, x-amz-version-id V1; GetObjectTagging V1 → empty. all_versions still [V2, V1], same ETags
}
#[tokio::test] async fn tagging_on_delete_marker() {              // unverified (research 31)
    // Enabled; put; DELETE → M. raw GET, PUT, DELETE ?tagging → 404 "NoSuchKey" with x-amz-delete-marker "true";
    // the same three with &versionId=M → 405 "MethodNotAllowed" with x-amz-delete-marker "true"
}
#[tokio::test] async fn tagging_version_id_errors() {
    // ?tagging&versionId=abc → 400 "InvalidArgument"; &versionId=<id of another key's version> → 404 "NoSuchVersion" (GET, PUT, DELETE)
}
#[tokio::test] async fn tagging_in_unversioned_bucket_with_null() {
    // never versioned: PutObjectTagging without versionId → no x-amz-version-id; with versionId=null → 200, x-amz-version-id "null", tags applied
}
```

`attributes.rs` (ops `GetObjectAttributes`):

```rust
#[tokio::test] async fn attributes_of_a_version() {
    // Enabled; V1 b"one", V2 b"second". versionId V1, attrs ObjectSize, ETag → ObjectSize 3, x-amz-version-id V1; latest → 6, x-amz-version-id V2.
    // a multipart version (5 MiB, 5 MiB, 1 B) under a later plain PUT: versionId=<its id>, attr ObjectParts → TotalPartsCount 3;
    // the same request without versionId → no ObjectParts (the latest is a single-part object)
}
#[tokio::test] async fn attributes_on_delete_marker() {
    // latest is a marker → 404 "NoSuchKey", x-amz-delete-marker "true"; versionId=M → 405 "MethodNotAllowed", Last-Modified present,
    // x-amz-delete-marker "true"
}
#[tokio::test] async fn attributes_version_id_errors() { /* abc → 400 "InvalidArgument"; unknown well-formed → 404 "NoSuchVersion" */ }
```

- [ ] **Step 2: Run** `cargo test -p conformance --test tagging --test attributes` → FAIL.
- [ ] **Step 3: Implement.** Remove the `versionId` rejects from `check_object_tagging_input` and `check_get_object_attributes`; drop the `versionId` rows from `tagging_unsupported_inputs_are_501` (`tagging.rs:326-332`) and `attributes_unsupported_inputs_are_501` (`attributes.rs:373`).
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Docs** (cases.toml + README). `tagging-unsupported-inputs`: `for versionId and x-amz-request-payer on object tagging operations` → `for x-amz-request-payer on object tagging operations`. `object-attributes-unsupported-inputs`: `for versionId, SSE-C, x-amz-request-payer` → `for SSE-C, x-amz-request-payer`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html` on `attributes_on_delete_marker`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/versioning-workflows.html` on `tagging_addresses_a_version`; `# unverified:` on `tagging_on_delete_marker` ("404 NoSuchKey without versionId, 405 MethodNotAllowed with a marker's versionId").
- [ ] **Step 6: Commit** `feat(s3): versionId on object tagging and GetObjectAttributes`.

---

### Task 9: Copy sources and multipart completion with versions

**Files:**
- Modify: `crates/mucket-s3/src/{copy_ops.rs,multipart_ops.rs,unsupported.rs}`, `conformance/tests/{copy.rs,multipart.rs,conditional_writes.rs}`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `copy_ops.rs`, `conformance/tests/{copy.rs,multipart.rs}`

**Interfaces:**
- Consumes: `Store::get_object(&self, bucket, key, sel: &VersionSelector)`, `StoreError::{DeleteMarker, NoSuchVersion, InvalidVersionId}` (Tasks 1–2); `Store::complete_upload` and `retried_completion` returning real version ids (Task 1); `selector`, `version_header` (Task 5); `put_version`, `all_versions`, `versioned_bucket`, `set_versioning`, `multipart_put` (harness).
- Produces:

```rust
// copy_ops.rs
pub(crate) struct CopySourceObject { pub bucket: Bucket, pub version: ObjectVersion, pub reader: ObjectReader,
                                     pub version_id: Option<String>,   // x-amz-copy-source-version-id, by version_header on the source bucket
                                     pub explicit: bool }              // the source named a versionId
pub(crate) fn copy_source_location(source: &CopySource) -> S3Result<(&str, &str, Option<&str>)>;   // bucket, key, versionId
// unsupported.rs: check_copy_source rejects only AccessPoint and Outpost sources
```

`open_copy_source`: `selector(version_id)?` (malformed → 400 `InvalidArgument`); `get_object(.., &sel)`; `StoreError::DeleteMarker { explicit: false, .. }` → 404 `NoSuchKey` with no marker headers; `explicit: true` → `400 InvalidRequest` "The source of a copy request may not specifically refer to a delete marker by version id."; `NoSuchVersion` → 404. `copy_object`: `copy_source_version_id = source.version_id`; `version_id = version_header(&dest_bucket, &version.version_id, false)`; the copy-to-itself rejection is skipped when `source.explicit`. `upload_part_copy`: `copy_source_version_id = source.version_id`. `complete_multipart_upload` (both the first and the retried path): `version_id = version_header(&bucket, &version.version_id, false)`.

- [ ] **Step 1: Failing unit test** in `copy_ops.rs`: change `copy_source_parsing` so `"bkt/k?versionId=abc"` → `("bkt", "k", Some("abc"))`, `"bkt/k?versionId=null"` → `Some("null")`, `"bkt/k%3FversionId%3Dabc"` → key `"k?versionId=abc"`, `None`.

- [ ] **Step 2: Failing conformance tests.** `copy.rs` (ops `CopyObject`, `UploadPartCopy` plus those used):

```rust
#[tokio::test] async fn copy_specific_source_version() {
    // source bucket Enabled: V1 b"one", V2 b"second"; destination bucket never versioned.
    // raw PUT with x-amz-copy-source "<src>/k?versionId=V1" → 200, x-amz-copy-source-version-id V1, no x-amz-version-id; dest body b"one".
    // without versionId → dest b"second", x-amz-copy-source-version-id V2 (unverified, research 30)
}
#[tokio::test] async fn copy_into_versioned_bucket() {
    // destination Enabled: two copies onto the same key → x-amz-version-id D1 != D2; all_versions(dest) == [D2 latest, D1].
    // destination Suspended: copy → x-amz-version-id "null". source never versioned, no versionId → no x-amz-copy-source-version-id
}
#[tokio::test] async fn copy_restores_old_version_onto_same_key() {
    // Enabled; V1 b"one", V2 b"second". Copy "<b>/k?versionId=V1" onto <b>/k, no directives → 200 (not the copy-to-itself error);
    // GET → b"one"; all_versions has 3 entries, the new one latest
}
#[tokio::test] async fn copy_source_delete_marker() {
    // Enabled; put; DELETE → M. Copy without versionId → 404 "NoSuchKey". Copy ?versionId=M → 400 "InvalidRequest" (code unverified).
    // ?versionId=<id of another key's version> → 404 "NoSuchVersion"; ?versionId=abc → 400 "InvalidArgument"; destination absent after each
}
#[tokio::test] async fn copy_source_null_version() {
    // put while never versioned (null), enable, put_version. Copy ?versionId=null → the old body, x-amz-copy-source-version-id "null"
}
#[tokio::test] async fn upload_part_copy_from_version() {
    // source Enabled: V1 = 6 MiB of b'a', V2 = 6 MiB of b'b'. UploadPartCopy part 1 from "?versionId=V1" range bytes=0-5242879 →
    // x-amz-copy-source-version-id V1; part 2 from the latest, range bytes=0-0; Complete → body == 5 MiB b'a' + b"b".
    // UploadPartCopy from a marker's versionId → 400; from an unknown id → 404 "NoSuchVersion"
}
```

`multipart.rs` (ops `CompleteMultipartUpload`, `GetObject`, `HeadObject`):

```rust
#[tokio::test] async fn complete_creates_a_version_per_state() {
    // never versioned: raw Complete → no x-amz-version-id. Enabled: put_version → V1; Complete (one 1-byte part) → x-amz-version-id M1,
    //   not "null", != V1; all_versions == [M1 latest, V1]; a second upload completed → M2; 3 entries.
    // Suspended: Complete → x-amz-version-id "null"; again → still one null entry
}
#[tokio::test] async fn retried_complete_in_versioned_bucket() {      // unverified (research 34)
    // Enabled; Complete → ETag e, version M; put_version over the key → V2; the same Complete again → 200, ETag e, x-amz-version-id M;
    // all_versions == [V2 latest, M] (no third entry)
}
#[tokio::test] async fn part_number_read_of_a_version() {
    // Enabled; multipart_put (5 MiB b'a', 5 MiB b'b', 1 B) → its id M from all_versions; put_version(b"plain") on top.
    // GET ?partNumber=2&versionId=M → 206, 5 MiB of b'b', x-amz-mp-parts-count "3", x-amz-version-id M;
    // GET ?partNumber=2 (latest, single part) → 416 "InvalidPartNumber"
}
```

`conditional_writes.rs`: `complete_if_none_match_with_delete_marker_latest` (ops `CompleteMultipartUpload`) — Enabled; put; DELETE (marker); Complete with `If-None-Match: *` → 200; Complete of a second upload with `If-Match: "<etag of the first version>"` after another DELETE → 404 `NoSuchKey`.

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib copy && cargo test -p conformance --test copy --test multipart --test conditional_writes` → FAIL.
- [ ] **Step 4: Implement** per the Interfaces block; remove the `("source versionId", …)` rows from `copy_unsupported_inputs_are_501` (`copy.rs:708-710`) and `upload_part_copy_unsupported_inputs_are_501` (`copy.rs:1328-1330`).
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** `copy-unsupported-inputs` (every occurrence + README): `for a versionId or an access point or Outposts ARN in x-amz-copy-source` → `for an access point or Outposts ARN in x-amz-copy-source`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html` on `copy_specific_source_version`, `copy_into_versioned_bucket`, `copy_source_null_version`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectCOPY.html` on `copy_source_delete_marker`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html` on the conditional Complete case; `# unverified:` on `retried_complete_in_versioned_bucket` and `copy_restores_old_version_onto_same_key` ("a source versionId exempts the copy from the copy-to-itself rejection").
- [ ] **Step 7: Commit** `feat(s3): copy from a source version; version ids on CompleteMultipartUpload`.

---

### Task 10: Restart and crash safety for versioning

Pins the restart-safety invariant (Global Constraints) end to end with the real binary. No production code is expected beyond Tasks 1–9; a failure here is a defect in an earlier task, fixed in this task's commit.

**Files:**
- Create: `crates/mucket/tests/versioning_restart.rs`
- Modify: `crates/mucket-store/tests/versions.rs`
- Test: both

**Interfaces:**
- Consumes: the S3 surface of Tasks 4–9 through `aws-sdk-s3`; `Store::open(&Path, StoreOptions)`, `Store::version_invariant_violations()`, `Store::gc()` (opened on the data dir after the server process has exited — the LOCK is free then); `Mucket`, `begin_upload`, `has_tmp_data`, `client` from `crates/mucket/tests/common/mod.rs`; the `Settings`, `restart`, `pattern`, `md5_hex`, `blob_files` helpers of `crates/mucket/tests/multipart_restart.rs`, copied into the new file (test binaries share only `common`).
- Produces (test helpers only):

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry { key: String, version_id: String, is_latest: bool, is_delete_marker: bool, etag: Option<String>, size: Option<i64> }
async fn entries(client: &Client, bucket: &str) -> Vec<Entry>;          // all pages of ListObjectVersions, sorted by (key, version_id)
async fn enable(client: &Client, bucket: &str);  async fn suspend(client: &Client, bucket: &str);
async fn put(client: &Client, bucket: &str, key: &str, body: &[u8]) -> String;   // version id, "null" when the response has none
async fn body_md5(client: &Client, bucket: &str, key: &str, version_id: &str) -> String;   // hex md5 of GET ?versionId
async fn violations(data_dir: &Path) -> u64;     // Store::open + version_invariant_violations, then drop the Store
fn age_blobs(data_dir: &Path, by: Duration);     // File::set_modified(now − by) on every file under data/blobs
```

`fsync` stays at its default `true`. Bodies: `pattern(64 KiB, n)` unless a size is given.

- [ ] **Step 1: Failing process-level tests** (`versioning_restart.rs`):

```rust
async fn versions_survive_restart(stop: Signal) {
    // bucket "ver": enable; put k → V1, V2; delete k → marker; put k2 → W1; put "n" before enabling in a second bucket "pre", then enable it and put → P1
    // before = entries of both buckets; restart(stop)
    // GetBucketVersioning → Enabled on both; entries == before (ids, IsLatest, ETag, size, markers);
    // body_md5 of every non-marker entry == md5 of what was put; GET k → 404; GET pre/n?versionId=null → the pre-versioning body
    // DELETE the marker by id → GET k == V2's body; put k → a new id not in `before`
    // stop the server (SIGTERM, exit 0): violations(data dir) == 0
}
#[tokio::test] async fn versions_survive_sigkill() { versions_survive_restart(Signal::SIGKILL).await }
#[tokio::test] async fn versions_survive_sigterm() { versions_survive_restart(Signal::SIGTERM).await }
#[tokio::test] async fn suspended_null_replacement_survives_sigkill() {
    // enable; put k → VA (body A); suspend; put k (body B, "null"); SIGKILL; restart
    // GetBucketVersioning → Suspended; entries == [null latest, VA]; put k (body C) → entries still 2: [null latest, VA];
    // body_md5(null) == md5(C); body_md5(VA) == md5(A); exactly 2 regular files under data/blobs
    // delete k (simple) → entries == [null marker latest, VA]; exactly 1 blob file; SIGKILL; restart → the same entries; GET k → 404
}
#[tokio::test] async fn permanent_delete_survives_sigkill() {
    // enable; put k → V1, V2, V3; DELETE ?versionId=V3; DELETE ?versionId=V1; SIGKILL immediately; restart
    // entries == [V2 latest]; GET k == V2's body; GET ?versionId=V1 and V3 → 404 "NoSuchVersion"; blob files: 1
}
#[tokio::test] async fn sigkill_during_version_churn_leaves_no_dangling_row() {
    // enable bucket "e", suspended bucket "s" (enable, put one versioned object per key, suspend). Spawn 8 tasks for 2 s:
    // on "e": put / simple delete / delete-by-id of a random listed version over 4 keys; on "s": put / simple delete over 4 keys
    // (each a null replacement that unlinks a blob after its commit). SIGKILL after 1 s while they run; restart.
    // For both buckets: every non-marker entry GETs by versionId with Content-Length == its listed size and md5 == its listed ETag
    // (no row without its blob); exactly one entry per key has IsLatest; at most one "null" entry per key.
    // Stop (SIGTERM): violations == 0. Blob files >= non-marker entries (orphans allowed, dangling rows not).
}
#[tokio::test] async fn put_killed_mid_body_adds_no_version() {
    // enable; put k → V1; begin_upload(k, 16 MiB), write 256 KiB chunks until 4 MiB sent and has_tmp_data; SIGKILL; restart
    // tmp/ empty; entries == [V1 latest]; GET k == V1's body; put k → V2; entries == [V2 latest, V1]
}
#[tokio::test] async fn startup_gc_keeps_noncurrent_version_blobs() {
    // enable; put k → V1..V5 (distinct bodies); delete k (marker); a completed 2-part multipart version on k2 then a plain put over it.
    // SIGKILL. Write an orphan file "0123…" (32 hex chars) into a prefix dir of the bucket; age_blobs(2 h) (grace is 1 h).
    // restart (startup GC runs on the first interval tick): wait until the orphan file is gone (poll ≤ 10 s);
    // every non-marker entry still GETs byte-exact (md5); blob files == 5 + 2 + 1
}
#[tokio::test] async fn completed_version_and_retry_survive_sigkill() {
    // enable; put k → V1; multipart on k (5 MiB + 1 B) Complete → version M, ETag e; SIGKILL; restart
    // entries == [M latest, V1]; the same Complete again → 200, ETag e, x-amz-version-id M; entries unchanged
}
```

- [ ] **Step 2: Failing store test** (`tests/versions.rs`):

```rust
#[tokio::test] async fn reopen_between_every_versioned_step_preserves_state() {
    // fsync on (StoreOptions::default() with gc_grace 3600 s); after each step drop the Store, reopen, assert rows(..) and violations == 0:
    // put (Unversioned) → [("null", true, false)] · set_bucket_versioning(true) → get_bucket Enabled, rows unchanged
    // put → [(V1, true, _), ("null", false, _)] · delete(Latest) → marker on top · delete(Id marker) → V1 latest again
    // set_bucket_versioning(false) → Suspended · put → [("null", true, _), (V1, false, _)], the first null blob gone
    // delete(Latest) → [("null", true, true), (V1, false, false)] · delete(Id V1) → [("null", true, true)] · delete(Null) → no rows, no files
    // after the last step: age every file 2 h, gc() → blobs_removed 0
}
```

- [ ] **Step 3: Run** `cargo test -p mucket --test versioning_restart && cargo test -p mucket-store --test versions reopen_between` → the process tests fail to compile until the helpers exist; afterwards any failure is an invariant violation in Tasks 1–9.
- [ ] **Step 4: Implement** the helpers; fix what the tests expose.
- [ ] **Step 5: Run** the Step 3 commands → PASS (run the process tests 3 times: `sigkill_during_version_churn_leaves_no_dangling_row` is randomized); `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `test: versioning restart and crash safety`.

---

### Task 11: Operation table, README, spec

**Files:**
- Modify: `crates/mucket-s3/src/op_table.rs`, `README.md`, `docs/superpowers/specs/2026-11-27-mucket-design.md`, `conformance/cases.toml` (only if the sweep finds a stale sentence)
- Test: `crates/mucket-s3/src/op_table.rs`, `conformance/tests/coverage.rs`

**Interfaces:**
- Consumes: `OP_TABLE`, `support`, `Support` (`op_table.rs`); everything Tasks 1–10 shipped.
- Produces: `plan_three_surface` unit test.

- [ ] **Step 1: Failing test** in `op_table.rs`, next to `plan_two_surface`:

```rust
#[test]
fn plan_three_surface() {
    for op in ["GetBucketVersioning", "ListObjectVersions", "PutBucketVersioning"] {
        assert_eq!(support(op), Some(Support::Implemented), "{op}");
    }
    for op in ["PutObjectLockConfiguration", "PutObjectRetention", "PutObjectLegalHold", "PutBucketLifecycleConfiguration"] {
        assert_eq!(support(op), Some(Support::NotImplemented), "{op}");
    }
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-s3 --lib op_table` → PASS already if Tasks 4–5 flipped the three (the test is a pin; a failure means a flip was missed — fix it here).
- [ ] **Step 3: Sweep.** `grep -rn -i "versionId\|version_id\|VersionId" crates/mucket-s3/src/unsupported.rs conformance/cases.toml README.md`: `unsupported.rs` must contain no `reject` for a version input; no deviation sentence in `cases.toml` or README may still claim a `501` for `versionId`/`VersionId` (the six sentences edited by Tasks 5–9). The only version-related deviations left are `versioning-unsupported-inputs`, `list-versions-xml-order` and the `x-amz-mfa` mentions in `unsupported-object-headers` and `delete-objects-unsupported-inputs`.
- [ ] **Step 4: README.** Status list: confirm `GetBucketVersioning`, `ListObjectVersions`, `PutBucketVersioning` are present and the list is alphabetical. Add a "Versioning" paragraph under the feature description (4–6 sentences): the three states and that Enabled never returns to Unversioned; version ids are 32 URL-safe characters, `null` for unversioned and Suspended writes; delete markers and how to remove one; `ListObjectVersions`; MFA delete, lifecycle expiration of noncurrent versions and object lock are not implemented, so noncurrent versions are kept until deleted by `versionId`; emptying a versioned bucket needs every version and marker deleted.
- [ ] **Step 5: Spec touch-ups** (`docs/superpowers/specs/2026-11-27-mucket-design.md`): §7, replace "Version ids are opaque random strings; order comes from the sequence column." with "Version ids are opaque 32-character URL-safe strings carrying 128 random bits and the version's masked sequence number, so a list marker naming a deleted version still resolves; order comes from the sequence column." §7 Metadata, `versions` bullet: after "is-latest" add "(a stored copy of 'highest sequence of the key', kept for the current-objects listing index)". §12 "Known deviations", item 4: no change. §13 step 3: no change.
- [ ] **Step 6: Run** `cargo test --workspace` → PASS (`readme_lists_every_deviation`, `every_implemented_operation_has_a_case`, `no_case_is_marked_verified_yet`). fmt + clippy. `scripts/docker-smoke.sh` and `scripts/bench.sh` are not changed (Decision 13).
- [ ] **Step 7: Commit** `docs: versioning status, deviations and spec notes; plan_three_surface`.
