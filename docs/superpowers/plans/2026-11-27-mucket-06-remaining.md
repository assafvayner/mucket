# Mucket Plan 6 — default encryption, stubs, bootstrap, generated DEVIATIONS.md, image, third-party suites, AWS runbook

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ] `) syntax for tracking.

**Goal:** Build step 6 of spec §13 and close every gap the audit below found between the spec and Plans 1–5, so that the only thing left is the AWS verification pass: the bucket default-encryption operations (label only), the ten "stubbed with S3's default answer" operations, the `MUCKET_BOOTSTRAP` file (create-if-absent, crash-safe), a `DEVIATIONS.md` generated from the operation table and the case annotations with CI failing when it is stale, a pinned image build, smoke runs with `boto3` and `rclone`, Ceph `s3-tests` against a tracked expected-failures list, two hardening items that protect a 256 MiB container (request-body idle timeout, connection budget from the memory limit), a test that every S3 operation answers what the operation table says, and the runbook the owner follows the moment AWS credentials exist.

**Architecture:** Nothing new at the top level. `mucket-s3` gains `encryption.rs` / `encryption_ops.rs` and `stub_ops.rs` (handlers that return constants or one stored flag). `mucket-store` gains one `buckets` column and `seed.rs`: three methods that create a user, a role or a bucket *with everything declared for it* in one transaction, or do nothing when it exists. `mucket` gains `bootstrap.rs` (TOML → validated seeds → store), `idle_body.rs` (an `http_body::Body` wrapper) and `budget.rs` (pure arithmetic over the cgroup memory limit). `conformance` gains `deviations.rs` (the generator), `op_requests.rs` (one request per operation) and `sweep.rs`. Everything that needs Docker or a third-party client is a script under `scripts/`, time-boxed, with a tracked expectation file checked by `cargo test`.

**Tech Stack:** as Plan 5. No new crate and no changed lock entry: `toml = "0.8"` and `serde` are already dependencies of `mucket` and `conformance`; `mucket-s3` moves from `[dev-dependencies]` to `[dependencies]` of `conformance`. Scripts use these images by exact tag: `python:3.12-slim-bookworm`, `rclone/rclone:1.76.0`; Python packages `boto3==1.44.13` (client smoke) and the unpinned `requirements.txt` of s3-tests (its `pip freeze` is saved with every run). Rust `1.100.0` (Task 9).

**Spec:** `docs/superpowers/specs/2026-11-27-mucket-design.md` — read §5 ("Default encryption", "Stubbed with S3's default answer", "Everything else"), §7 ("Restart and volume attach"), §11 and §12 in full. This plan implements §13 step 6. Plan 5 (`docs/superpowers/plans/2026-11-27-mucket-05-cors-post-website.md`) shows the conventions; this plan assumes Plans 3, 4 and 5 are complete and takes what their tasks "Produce" as given: `mucket_iam::{Policy, PolicyKind, PrincipalRef, ACCOUNT_PLACEHOLDER, MAX_BUCKET_POLICY_BYTES, MAX_IAM_POLICY_BYTES, is_public, credentials, Identities}`, `Store::{create_bucket_with, set_bucket_policy, set_public_access_block, create_user, create_access_key, put_policy, create_role, get_user, get_role, bucket_cors, set_bucket_cors, bucket_website, set_bucket_website}`, `PublicAccessBlock`, `NewRole`, `Entity`, `ACTIONS` / `ActionRule` / `rule`, `Access::decide`, `Authz`, `authz(&req)`, `body_cap`, `verify_body_digest`, `needs_body_digest`, `S3Settings`, `mucket_s3::cors::CorsConfig`, `mucket_s3::website::WebsiteConfig`, `Config.{account_id, default_public_access_block, website_addr, website_domain}`, `Server::website_local_addr`, `Target::{fresh_user, put_user_policy, s3_as, raw_as, eventually, destroy_user, destroy_role, website, account_id}`, `Creds`, `tests/common/mod.rs::{Mucket, client, free_addr, begin_upload, begin_upload_part, read_response, has_tmp_data}`. The code is the truth where they differ.

**Later plans (not in scope):** 7 AWS verification — runs `docs/aws-verification.md` (Task 12), flips `verified`, fixes what the run shows. See "Not done before Plan 7" for everything this plan deliberately leaves.

## Global Constraints

- Real AWS S3 behavior is ground truth; never copy MinIO behavior.
- Never accept-and-ignore: an input that is not implemented answers `501 NotImplemented` through `crate::unsupported` (`reject(present, header)`) or the `OP_TABLE` gate in `access.rs`. Implementing a feature removes its `501` and edits its deviation sentence in `conformance/cases.toml` (**every** occurrence — a sentence is repeated on each case that carries it).
- **`DEVIATIONS.md` is generated (from Task 1 on).** Any commit that changes `OP_TABLE`, a `deviation`, a `verified` flag, a `# source:` / `# unverified:` comment, `conformance/design-deviations.toml`, `docker/mucket.toml` or `conformance/s3-tests-expected-failures.txt` also runs `cargo run -p conformance --example deviations` and commits the result (`deviations_md_is_current` fails otherwise). `README.md` carries no list of deviations and no list of operations; never add one.
- Every behavior is pinned by a case in `conformance/cases.toml` (`ops = [...]`, `verified = false`) with a test in `conformance/tests/` that runs against in-process Mucket and, unchanged, against AWS (`CONFORMANCE_TARGET=aws`). A known difference from S3: an AWS-only case (`if !t.is_aws { return; }`) asserting S3's behavior + a `<name>_current_behavior` case (`if t.is_aws { return; }`) asserting Mucket's, both carrying the same `deviation = "id: sentence"`. A Mucket-only `501` case carries a deviation too.
- Every op that is `Support::Implemented` or `Support::Stubbed` in `crates/mucket-s3/src/op_table.rs` appears in some case's `ops` (`every_supported_operation_has_a_case`, Task 3) and has a row in `ACTIONS` (`every_supported_op_has_an_action`); Task 13 adds `plan_six_surface`. An assertion of an earlier `plan_*_surface` test that an operation is `NotImplemented` (`plan_four_surface` names `GetBucketAcl`) is removed in the commit that flips that operation.
- Schema: `FORMAT_VERSION` stays `1` (pre-release; spec §7 "Format stability"). Edit `SCHEMA` in `crates/mucket-store/src/schema.rs` in place; the schema-id guard makes a data dir created by an older build refuse to start with `StoreError::StaleSchema`.
- **Shared sections.** Tasks cite "Encryption and stub design", "Bootstrap design", "DEVIATIONS.md design", "Hardening design" and "Third-party suites design" of this plan by name; an implementer is handed the section their task cites together with the task and these constraints. Where a task and a section disagree, the section wins.
- **Default deny.** Authorization fails closed (Plan 4). The new handlers are reached only through `Access::decide`; a stored document that does not parse or a store error is `InternalError`, never access. Bootstrap writes a policy only as `Policy::to_json(ACCOUNT_PLACEHOLDER)` of a `Policy` that `Policy::parse` accepted.
- **Secrets.** A bootstrap file holds secret keys. No secret key appears in a log line, an error message, a `Debug` output or a test's panic message; types that hold one implement `Debug` by hand with `<redacted>`. The path of the bootstrap file is logged, its content never. Root credentials are never written to the data dir. Generated ids come from `mucket_iam::credentials` (`OsRng`).
- Memory: no code path buffers a whole object or a whole part. XML request bodies are bounded by `body_cap` (PutBucketEncryption 4,096). A bootstrap file is read whole and limited to 1 MiB (1,048,576 bytes). Container target 256 MiB / 1 CPU (`docs/sizing.md`).
- Test buckets come from `Target::fresh_bucket()` and are removed with `destroy_bucket` at the end of the test, before assertions; test users from `Target::fresh_user()`. A call that depends on a policy or configuration change made in the same test goes through `Target::eventually`.
- After every task: `cargo +nightly fmt --all`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` clean.
- **Long runs.** Never run `scripts/bench.sh` or `scripts/spec-probe.sh`. Docker is used only by Tasks 9, 10, 11 and 13, only through `scripts/docker-build.sh`, `scripts/docker-smoke.sh`, `scripts/client-smoke.sh` and `scripts/s3-tests.sh`, one run at a time. Every script run is time-boxed to 30 minutes of wall time by the script itself (`MAX_MINUTES`, default 30); a run that hits the box is reported as incomplete, never retried with a larger box.
- **No AWS, no `aws` CLI.** No task calls an AWS endpoint. No task step runs the `aws` CLI: `scripts/aws-cli-smoke.sh` and `scripts/aws-verify.sh` are written and syntax-checked (`bash -n`) here and run by the owner. Web queries contain only generic AWS/S3/Ceph terms.
- Imports at top of file; no comments restating code; `tracing` with structured fields; `thiserror` in libraries.
- Commit messages follow `git log`: `feat(store): …`, `feat(s3): …`, `feat(server): …`, `feat(scripts): …`, `test(conformance): …`, `docs: …`.
- TDD per task: the failing unit, store, process or conformance test is written and run red first.
- **Restart-safety invariant (bootstrap and encryption).** After any stop — SIGTERM, SIGKILL, or a crash at any point of startup or of a Put/DeleteBucketEncryption call — a server restarted on the same data dir with the same bootstrap file presents: (a) every declared user, role and bucket, each with everything declared for it; (b) no duplicate of anything; (c) every entity that existed before a start exactly as it was — bootstrap never updates, extends or deletes an existing user, role or bucket, whatever the file says; (d) at no point, also not between a kill and the next start, a declared user without all of its declared keys and policies, a role without its policies, or a bucket without its declared policy, public-access-block, versioning, CORS and website settings (one transaction per entity); (e) no request is served before bootstrap has finished; a bootstrap that fails leaves the process exited, never serving; (f) nothing about the bootstrap file is stored — a volume attached with another file, or with none, keeps working; (g) every acknowledged bucket encryption configuration, and every acknowledged delete of one. The Plan 2–5 invariants stay in force. Pinned by Tasks 4, 6 and 2.
- **Durability levels.** Every handler answers only after its store call returned, and every store write returns only after `tx.commit()` (`journal_mode=WAL`, `synchronous=FULL` with `fsync = true`). Bootstrap returns only after its last transaction committed; the listeners start serving after that.
- **AWS sources in `cases.toml`.** Cases stay `verified = false` until the Plan 7 run. A case whose expected behavior is documented by AWS or observed by a source in "AWS behaviour research" carries `# source: <url>` on the line directly above its `[case]` header; a case whose expectation is this plan's choice carries `# unverified: <what was chosen>` there instead.

## Review Focus

1. **One source of truth for deviations** — `DEVIATIONS.md` equals the generator's output, the README lists nothing, a deviation id has one sentence, every "known deviation" of the spec maps to an id. → Task 1 `deviations_md_is_current`, `readme_points_to_deviations_md`, `deviation_sentences_are_consistent`, `every_spec_deviation_is_listed`, `shipped_config_relaxations_are_listed`.
2. **Encryption is a label and says so** — only the SSE-S3 rule is accepted, everything else is `501` or S3's `400`, never stored and ignored. → Task 2 `from_dto_table`, `put_bucket_encryption_validation`, `put_bucket_encryption_kms_current_behavior`.
3. **Stubs answer like a fresh AWS bucket, and only reads are stubbed** — codes, messages and shapes from the research table; every write of those features is still `501`. → Task 3 `fresh_bucket_*` cases, `stub_writes_are_501`.
4. **Stubs are authorized like any operation** — each has its own IAM action; anonymous and unprivileged callers get `403`. → Task 3 `stubs_need_permission`, `every_supported_op_has_an_action`.
5. **Bootstrap never overwrites** — an existing user, role or bucket is left exactly as it is, including a key deleted or a policy changed at runtime. → Task 4 `seed_user_leaves_an_existing_user_untouched`, `seed_bucket_leaves_an_existing_bucket_untouched`, Task 5 `runtime_changes_are_never_overwritten`, Task 6 `runtime_changes_survive_restart_with_the_same_file`.
6. **Bootstrap is atomic per entity and converges after a kill** — no user without its keys, no bucket without its policy. → Task 4 `seed_user_with_a_taken_key_writes_nothing`, Task 6 `sigkill_during_bootstrap_converges`, `bootstrap_is_idempotent_across_restarts`.
7. **A bad bootstrap file stops the server before any write** — unknown keys, invalid policies, missing principals: exit 2 naming the file and the entry, nothing created. → Task 5 `unknown_keys_are_rejected`, `invalid_entries_name_the_entry`, `missing_principal_writes_nothing`, Task 6 `invalid_bootstrap_file_exits_2_naming_the_entry`.
8. **Nothing unsupported is stored through bootstrap** — policies go through `Policy::parse`, CORS and website through the validators PutBucketCors and PutBucketWebsite use. → Task 5 `policies_are_stored_canonical_and_account_free`, `invalid_entries_name_the_entry`.
9. **Secrets stay out of logs** — neither the bootstrap path's content nor a declared secret key reaches stdout, stderr, `Debug` or an error. → Task 5 `secrets_are_not_in_debug_or_errors`, Task 6 `bootstrap_creates_declared_state_before_serving`, `bootstrap_file_permissions_warning`.
10. **A stalled body cannot hold a connection** — an authenticated upload that stops sending is answered `400 RequestTimeout` and leaves nothing; a slow but moving upload and a busy disk are not timeouts. → Task 7 `stalled_put_body_times_out`, `slow_but_moving_body_is_served`, `busy_consumer_is_not_a_timeout`.
11. **Socket memory is bounded in total** — connections × applied receive buffer ≤ half the container's memory limit. → Task 8 `auto_connections_table`, `listening_line_reports_the_budget`.
12. **The image is reproducible and the scripts clean up** — one Rust version in `rust-toolchain.toml`, Dockerfile and CI; every container, network and volume a script creates is removed on exit. → Task 9 `dockerfile_and_toolchain_file_pin_the_same_rust`, `ci_installs_the_pinned_toolchain`; `scripts/docker-smoke.sh`.
13. **Third-party results are tracked, not eyeballed** — s3-tests failures equal the committed list exactly; every listed failure has a reason tag. → Task 11 `s3_tests_expected_failures_file_is_well_formed`, `scripts/s3-tests/compare.py --self-test`.
14. **The operation table is true** — every operation of s3s is probed over HTTP and answers `501` exactly when the table says `NotImplemented`. → Task 13 `every_operation_answers_what_the_table_says`, `stubbed_operations_are_exactly_the_spec_list`.
15. **Restart** — bootstrap, encryption configuration, JSON logs with request ids. → Task 2 `bucket_encryption_survives_sigkill`, Task 6 (all), Task 13 `json_logs_are_json_and_carry_request_ids`.

---

## Encryption and stub design

**Owner in ACL answers.** `Owner { id: owner id, display_name: None }`; the grant is `Grant { grantee: Grantee { type_: CanonicalUser, id: owner id, display_name: None, .. }, permission: FULL_CONTROL }` (research 1: AWS stopped returning `DisplayName` there).

**Stubbed operations** (`Support::Stubbed`; the bucket check, expected-owner check and policy decision are `Access::decide`'s, unchanged):

| Operation | `ACTIONS` row (scope; plain; versioned) | Answer |
|---|---|---|
| `GetBucketAcl` | Bucket; `s3:GetBucketAcl` | `200`, owner + the one grant above |
| `GetObjectAcl` | Object; `s3:GetObjectAcl`; `s3:GetObjectVersionAcl` | the object is looked up exactly as HeadObject does (`versionId`, delete markers, `hide_missing_key`, same errors), then `200`, owner + the one grant; `x-amz-request-payer` → `501` through `reject` |
| `GetBucketOwnershipControls` | Bucket; `s3:GetBucketOwnershipControls` | `200`, one `Rule` with `ObjectOwnership` `BucketOwnerEnforced` |
| `GetBucketLifecycleConfiguration` | Bucket; `s3:GetLifecycleConfiguration` | `404 NoSuchLifecycleConfiguration` `The lifecycle configuration does not exist` |
| `GetBucketReplication` | Bucket; `s3:GetReplicationConfiguration` | `404 ReplicationConfigurationNotFoundError` `The replication configuration was not found` |
| `GetObjectLockConfiguration` | Bucket; `s3:GetBucketObjectLockConfiguration` | `404 ObjectLockConfigurationNotFoundError` `Object Lock configuration does not exist for this bucket` |
| `GetBucketNotificationConfiguration` | Bucket; `s3:GetBucketNotification` | `200`, every member `None` (an empty `NotificationConfiguration` element) |
| `GetBucketLogging` | Bucket; `s3:GetBucketLogging` | `200`, `logging_enabled: None` |
| `GetBucketAccelerateConfiguration` | Bucket; `s3:GetAccelerateConfiguration` | `200`, `status: None` |
| `GetBucketRequestPayment` | Bucket; `s3:GetBucketRequestPayment` | `200`, `Payer` `BucketOwner` |

Messages are set explicitly (`s3_error!(Code, "message")`): s3s's built-in texts differ from the wire texts above. The three `404` bodies carry no `BucketName` (s3s cannot add elements): deviation `config-error-bucket-name`, sentence extended in Task 3. Every *write* of these features (`PutBucketAcl`, `PutObjectAcl`, `Put`/`DeleteBucketOwnershipControls`, `PutBucketLifecycleConfiguration`, `DeleteBucketLifecycle`, `Put`/`DeleteBucketReplication`, `PutObjectLockConfiguration`, `PutBucketNotificationConfiguration`, `PutBucketLogging`, `PutBucketAccelerateConfiguration`, `PutBucketRequestPayment`) stays `NotImplemented`.

**Default encryption** (`Support::Implemented`). Stored form: `buckets.encryption` holds `EncryptionConfig::to_json()` — `{"bucket_key_enabled":true|false}`; `NULL` = never put or deleted = `EncryptionConfig::default()` (false).

- `GetBucketEncryption` (`s3:GetEncryptionConfiguration`) → `200`, one `Rule`: `ApplyServerSideEncryptionByDefault { SSEAlgorithm: AES256 }` (no `KMSMasterKeyID`), `BucketKeyEnabled` = the stored flag, `BlockedEncryptionTypes { EncryptionType: [SSE-C] }` (research 11: true of this server, which answers `501` to SSE-C; `# unverified` case).
- `DeleteBucketEncryption` (`s3:PutEncryptionConfiguration`) → stores `NULL`, `204`, also when nothing was stored.
- `PutBucketEncryption` (`s3:PutEncryptionConfiguration`; `body_cap` 4,096; `needs_body_digest` gains `encryption`; `verify_body_digest(.., false)` — an integrity header is checked when present, not required) → `EncryptionConfig::from_dto`, first failure wins:

| Input | Answer |
|---|---|
| number of `Rule` elements ≠ 1 | `400 MalformedXML` `The XML you provided was not well-formed or did not validate against our published schema` |
| `KMSMasterKeyID` present and `SSEAlgorithm` is `AES256` | `400 InvalidArgument` `a KMSMasterKeyID is not applicable if the default sse algorithm is not aws:kms or aws:kms:dsse` |
| `SSEAlgorithm` other than `AES256` (`aws:kms`, `aws:kms:dsse`, `aws:fsx`, `aws:backup`, anything else) | `501 NotImplemented` `SSEAlgorithm <value> is not supported` |
| `BlockedEncryptionTypes` with an `EncryptionType` other than `SSE-C` (`NONE` = unblock SSE-C, or unknown) | `501 NotImplemented` `EncryptionType <value> is not supported` |
| otherwise (`ApplyServerSideEncryptionByDefault` absent or `AES256`; `BucketKeyEnabled` absent = false) | store `{ bucket_key_enabled }`, `200` empty body |

Deviation `bucket-encryption-sse-s3-only: Mucket answers 501 NotImplemented for PutBucketEncryption with an SSEAlgorithm other than AES256 or an EncryptionType other than SSE-C; AWS applies them`. `sse-s3-label` (Plan 1) is unchanged.

## Bootstrap design

**File.** TOML, UTF-8, ≤ 1,048,576 bytes, named by `MUCKET_BOOTSTRAP` / `bootstrap`; unset = no bootstrap. Every table rejects unknown keys (`#[serde(deny_unknown_fields)]`). Policies are JSON documents inside TOML strings (a `'''` literal string takes a pasted document verbatim).

```toml
[[user]]
name = "app"                                         # 1–64 of [A-Za-z0-9_+=,.@-]
access_keys = [{ access_key = "EXAMPLEAPPKEY0000001", secret_key = "change-me-app-secret" }]   # 0–2; no AWS key shape is required
[user.policies]                                      # policy name (1–128 of the same set) → identity policy JSON
read-write = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}'''

[[role]]
name = "uploader"
trust_policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/app"},"Action":"sts:AssumeRole"}]}'''
description = "uploads only"                          # optional, ≤ 1,000 characters
max_session_duration = 3600                           # optional, 3,600–43,200, default 3,600
[role.policies]
put = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::media/*"}]}'''

[[bucket]]
name = "media"
versioning = "enabled"                                # "enabled" | "suspended"; absent = unversioned
public_access_block = "off"                           # "on" | "off"; absent = MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK
policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*"}]}'''
[[bucket.cors]]                                       # one table per rule, in order
allowed_origins = ["https://app.example"]
allowed_methods = ["GET", "PUT"]
allowed_headers = ["*"]                               # optional
expose_headers = ["ETag"]                             # optional
max_age_seconds = 600                                 # optional
id = "app"                                            # optional
[bucket.website]
index_document = "index.html"                         # or redirect_all_requests_to = { host_name = "example.com", protocol = "https" }
error_document = "404.html"                           # optional
```

**Entries** (the names used in errors and logs): `user "<name>"`, `user "<name>" access key "<access_key>"`, `user "<name>" policy "<policy>"`, `role "<name>"`, `role "<name>" trust policy`, `role "<name>" policy "<policy>"`, `bucket "<name>"`, `bucket "<name>" policy`, `bucket "<name>" cors`, `bucket "<name>" website`.

**Validation (`seeds`), no store access, first failure in file order (users, roles, buckets) wins → `BootstrapError::Invalid { entry, message }`:**

| Check | Message |
|---|---|
| user, role or policy name outside its length or character set | `invalid name` |
| a user or role name twice (ASCII case-insensitive), a bucket name twice | `declared twice` |
| more than 2 access keys | `a user has at most 2 access keys` |
| `access_key` not 3–128 characters of `[A-Za-z0-9]` | `access_key must be 3 to 128 letters and digits` |
| `access_key` equal to the root access key | `access_key is the root access key` |
| an `access_key` twice in the file | `declared twice` |
| `secret_key` not 8–128 bytes of visible ASCII (`0x21`–`0x7E`) | `secret_key must be 8 to 128 visible ASCII characters` |
| policy document over `MAX_IAM_POLICY_BYTES` (identity, trust) or `MAX_BUCKET_POLICY_BYTES` (bucket) | `policy is larger than <n> bytes` |
| `Policy::parse(text, PolicyKind::Identity \| Trust \| Bucket { bucket }, account_id)` fails | the `PolicyError` text |
| `description` over 1,000 characters; `max_session_duration` outside 3,600–43,200 | `invalid description` / `max_session_duration must be between 3600 and 43200` |
| `!s3s::path::check_bucket_name(name)` | `invalid bucket name` |
| the bucket's policy `is_public` and its effective public-access-block is on | `a public policy needs public_access_block = "off"` |
| CORS rules: build `s3s::dto::CORSConfiguration` from the tables, `CorsConfig::from_dto` fails | the S3 error's message |
| website: build `s3s::dto::WebsiteConfiguration` (`index_document` → `IndexDocument.Suffix`, `error_document` → `ErrorDocument.Key`, `redirect_all_requests_to` → the element of that name), `WebsiteConfig::from_dto` fails | the S3 error's message |

Results: policies as `Policy::to_json(ACCOUNT_PLACEHOLDER)`; CORS and website as the validated models' `to_json()`; `public_access_block` `on` → `Some(PublicAccessBlock::ALL)`, `off` → `None`, absent → `default_public_access_block.then_some(ALL)`; `versioning` `enabled` → `Some(true)`, `suspended` → `Some(false)`; user ids from `credentials::user_id()`, role ids from `credentials::role_id()`; every `PrincipalRef` named by a bucket policy or a trust policy is recorded with its entry.

**Apply (`apply`), in this order:**

1. Principals: each recorded `PrincipalRef::User(n)` must be a declared user or `Store::get_user(n)` must succeed; `Role(n)` and `Session { role: n, .. }` likewise with roles; else `Invalid { entry, message: "principal <n> is not declared and does not exist" }`. Nothing has been written yet.
2. `Store::seed_user` for each user in file order, then `seed_role`, then `seed_bucket`. `Seeded::Created` → `tracing::info!(entry, "bootstrap created")`; `Seeded::Exists` → `tracing::debug!(entry, "bootstrap skipped, exists")`. A `StoreError` → `BootstrapError::Store { entry, source }`; entities seeded before it stay (each is complete; the next start continues).
3. `tracing::info!(file, created, existing, "bootstrap applied")`.

**Seeding (store).** Each `seed_*` is one `Immediate` transaction. Existence is by name (users and roles: the tables' `NOCASE` uniqueness; buckets: exact). Exists → nothing is read further or written. Absent → the entity and all its children are inserted and committed together; a declared access key id that already exists in `access_keys` or `sts_sessions` → `StoreError::EntityAlreadyExists`, rollback. `seed_bucket` follows `create_bucket_with` (blob directories, directory fsyncs, removal of the directory when the commit fails) with the extra columns in the same `INSERT`.

**Startup.** `main.rs`: `Server::bind` (opens the store — the lock is held, startup GC done — and binds the listeners without serving) → `bootstrap::run` → `server.serve`. Exit codes: unreadable, oversized, unparseable or invalid file → `2`, stderr `mucket: bootstrap file <path>: <entry>: <message>` (or the read/parse form); a store failure → `1`. When the file declares at least one access key and its mode has any of `0o077` set: `tracing::warn!(file, mode, "bootstrap file contains secret keys and is readable by group or others")` — a warning, not an error (bind mounts and orchestrator secrets are often `0644` and must be readable by uid 10001). `mucket healthcheck` never reads the bootstrap file.

**What create-if-absent means, stated for the README.** Deleting a declared user, role or bucket at runtime and restarting with the same file creates it again, as declared. Changing or deleting a *part* of one (a key, a policy, the bucket policy, versioning) is permanent: bootstrap does not look inside an entity that exists. To rotate a declared key: delete it through IAM and remove it from the file.

## DEVIATIONS.md design

Inputs: `OP_TABLE`; `conformance/cases.toml` (parsed cases plus the raw text for the provenance comments); `conformance/design-deviations.toml`; from Task 11 `conformance/s3-tests-expected-failures.txt`. Output, byte for byte (`{…}` computed, lists sorted by id / name, one trailing newline, no trailing spaces):

```
# Deviations from AWS S3

<!-- Generated by `cargo run -p conformance --example deviations` from crates/mucket-s3/src/op_table.rs, conformance/cases.toml and conformance/design-deviations.toml. Do not edit. -->

## Verification status

- Conformance cases: {total}
- Verified against AWS S3: {verified}
- Not yet verified: {total - verified}
- Expectation from a cited source (`# source:`): {n}
- Expectation chosen while planning (`# unverified:`): {n}
- No annotation: {n}

## Behaviour that differs from AWS S3

- `{id}`: {sentence} ({k} cases)

## By design

- `{id}`: {sentence}

## Container image relaxations

- `{key} = "{shipped}"` (binary default `{binary_default}`): {sentence}

## Operations

### Implemented ({n})

{names joined by ", "}

### Stubbed with a fresh bucket's answer ({n})

{names joined by ", "}

### Not implemented, `501 NotImplemented` ({n})

{names joined by ", "}
```

`({k} cases)` is `(1 case)` for one. An empty list renders the line `None.`. `conformance/design-deviations.toml` (deny unknown keys):

```toml
[design]
single-account-region = "Mucket has one account and one region; there is no cross-account or cross-region behaviour"
no-throttling = "Mucket is strongly consistent and never answers SlowDown or applies request-rate limits; AWS throttles"

[relaxation.default-public-access-block]
key = "default_public_access_block"
shipped = "off"
binary_default = "on"
sentence = "the image creates buckets without Block Public Access, so a public bucket policy works without DeletePublicAccessBlock first"

[spec_items]          # number of the item under "Known deviations at design time" in the spec → ids that cover it
1 = ["storage-class-archive-readable"]
2 = ["single-account-region"]
3 = ["policy-reduced-language", "iam-sts-subset"]
4 = ["unsupported-operations"]
5 = ["no-throttling"]
6 = ["sse-s3-label"]
7 = ["default-public-access-block"]
8 = ["iam-sts-subset"]
9 = ["post-unsupported-fields"]
10 = ["website-bare-endpoint", "config-error-bucket-name"]
```

(An id of Plans 4–5 that is spelled differently in `cases.toml` is corrected here, not there; a number the spec's list does not have is dropped here.) Task 8 adds `connection-budget` to `[design]`.

## Hardening design

**Request-body idle timeout.** `IdleTimeoutBody` wraps every request body the API listener hands to s3s, to `PostService` or to the IAM/STS route. Its clock runs only while the consumer is waiting for the client: it is armed at the first `Poll::Pending` of the inner body after a delivered frame (or after creation) and disarmed by every delivered frame; when it fires the body yields an error once, sets its `IdleFlag`, and `HttpService` replaces whatever response the handler produced by `400 RequestTimeout` `Your socket connection to the server was not read from or written to within the timeout period.` with `Connection: close`. Default `BODY_IDLE_TIMEOUT` = 30 s (the header timeout's value). Time the handler spends not polling the body (a slow disk) never counts. Cost: one `tokio::time::Sleep` per request with a body, reset per frame.

**Connection budget.** `max_connections` = `MUCKET_MAX_CONNECTIONS` when it is an integer; when `auto` (default): `1024` if the container has no memory limit or `socket_buffer = 0` (autotuning: no bound is possible — one `warn` line when a limit exists), else `clamp((memory_limit / 2) / applied_rcvbuf, 32, 1024)` where `applied_rcvbuf` is the `SO_RCVBUF` the kernel reports for the listening socket (`SocketBuffers.recv`, already doubled). Memory limit: cgroup v2 `/sys/fs/cgroup/memory.max` (`max` = none), else cgroup v1 `/sys/fs/cgroup/memory/memory.limit_in_bytes` (a value ≥ 2^60 = none), else none. Exact values the tests pin: 256 MiB with the default 256 KiB buffer (applied 524,288) → 256; 128 MiB → 128; 1 GiB → 1024; 16 MiB → 32; 256 MiB with a 1 MiB buffer (applied 2,097,152) → 64. Both listeners share the budget (Plan 5). Connections over the budget wait in the kernel's accept queue, as today.

## Third-party suites design

**Common script rules** (`scripts/client-smoke.sh`, `scripts/s3-tests.sh`; helpers from `scripts/lib/container.sh` where they exist): `set -euo pipefail`; every container, network and volume is named `<script>-<8 random hex>-…` and removed in an `EXIT` trap; the server runs from the image tag given as `$1` (default `mucket:dev`) on a user-defined Docker network under the alias `mucket`, root credentials `smokeroot` / `smokerootsecret`, `MUCKET_REGION=us-east-1`, `--memory 256m --cpus 1 --stop-timeout 35`; clients run in containers on that network and reach `http://mucket:9000` path-style; a deadline `START + MAX_MINUTES × 60` (default 30) is enforced with `timeout` on every client container; output goes to `dist/<script>/<UTC yyyymmddThhmmssZ>/`; the last line is `PASS: …`, `FAIL: …` or `INCOMPLETE: …`, exit `0`, `1` or `2`.

**s3-tests.** Source: `https://github.com/ceph/s3-tests` at `S3TESTS_REF`, default `5b3987116eca0b4b8fa57d6b10f3db57bab196b6` (the final commit of that repository; the tests have since moved into `ceph/ceph` under `src/test/rgw/s3-tests/`). Fetched on the host with `git init` + `git fetch --depth 1 <url> <ref>` + `git checkout FETCH_HEAD` into the run's output directory and mounted read-only. Server: bootstrap file declaring users `s3tests-alt` (key `S3TESTSALT0000000001` / `s3tests-alt-secret-0001`) and `s3tests-tenant` (key `S3TESTSTENANT0000001` / `s3tests-tenant-secret-01`), each with one policy `all` allowing `s3:*` on `*`; `MUCKET_FSYNC=off` (a fidelity run, not a durability run). Runner: `python:3.12-slim-bookworm`, `pip install -r requirements.txt` into a venv inside the container, `pip freeze` saved. Config written by the script (`OWNER` = `printf %s 000000000000 | sha256sum | cut -d' ' -f1`):

```ini
[DEFAULT]
host = mucket
port = 9000
is_secure = False
ssl_verify = False
[fixtures]
bucket prefix = s3t-{random}-
[s3 main]
display_name = mucket
user_id = <OWNER>
email = main@example.com
api_name = us-east-1
access_key = smokeroot
secret_key = smokerootsecret
[s3 alt]
display_name = mucket
user_id = <OWNER>
email = alt@example.com
access_key = S3TESTSALT0000000001
secret_key = s3tests-alt-secret-0001
[s3 tenant]
display_name = mucket
user_id = <OWNER>
email = tenant@example.com
access_key = S3TESTSTENANT0000001
secret_key = s3tests-tenant-secret-01
tenant = testx
[iam]
display_name = mucket
user_id = <OWNER>
email = iam@example.com
access_key = smokeroot
secret_key = smokerootsecret
[iam root]
access_key = smokeroot
secret_key = smokerootsecret
user_id = <OWNER>
email = iamroot@example.com
[iam alt root]
access_key = smokeroot
secret_key = smokerootsecret
user_id = <OWNER>
email = iamaltroot@example.com
```

Selection: `python -m pytest s3tests/functional/test_s3.py s3tests/functional/test_headers.py -m "$MARKERS" -p no:cacheprovider -o junit_family=xunit2 --junitxml=/out/junit.xml -rA`, with `MARKERS` =
`not fails_on_aws and not fails_on_s3 and not auth_aws2 and not appendobject and not bucket_logging and not bucket_logging_cleanup and not fails_without_logging_rollover and not cloud_transition and not cloud_restore and not target_by_bucket and not lifecycle and not lifecycle_expiration and not lifecycle_transition and not encryption and not s3select and not sns and not s3control and not storage_class and not iam_tenant and not iam_account and not iam_cross_account and not webidentity_test and not abac_test and not group and not group_policy`.
`test_iam.py`, `test_sts.py` and `test_s3select.py` are not run (see "Not done before Plan 7"). The run is `timeout --signal=INT` at the deadline minus 60 s; pytest writes the JUnit file on interrupt (research 22: unverified — when the file is missing the result is `INCOMPLETE`).

**Expected failures** — `conformance/s3-tests-expected-failures.txt`: line 1 `# s3-tests <40-hex ref>`, line 2 `# markers: <MARKERS>`, then one line per test that fails or errors, sorted, `<nodeid>  # <tag>` (two spaces before `#`), `<nodeid>` = `s3tests/functional/<file>.py::<test>`. Tags: `acl` (needs ACL writes or grants), `multi-account` (expects the alt or tenant user to be another account), `sigv2`, `rgw-specific` (RGW extension or RGW's answer), `not-implemented:<feature>` (`lifecycle`, `object-lock`, `replication`, `notification`, `logging`, `sse-kms`, `sse-c`, `ownership-controls`, `restore`, `other`), `deviation:<id>` (an id of `DEVIATIONS.md`), `bug:<anchor>` (a suspected Mucket defect with an entry `## s3-tests: <anchor>` in `docs/notes.md`). `scripts/s3-tests/compare.py <junit.xml> <expected file> [--update]` (stdlib only, run with `python -I` in the runner container): prints counts and the lists *unexpected failures*, *unexpected passes* (listed but passed), *not run* (listed, absent from the JUnit file); exit `0` when all three are empty, `2` when only *not run* is non-empty and the run was interrupted, else `1`; `--update` rewrites the file keeping the tags of lines that stay and writing `# TODO` for new ones (which `s3_tests_expected_failures_file_is_well_formed` rejects until tagged).

**Client smokes.** `boto3` (`scripts/smoke/boto3_smoke.py`, `boto3==1.44.13`, `Config(signature_version="s3v4", s3={"addressing_style": "path"})`, default integrity settings — CRC32 trailers on uploads) and `rclone` (`rclone/rclone:1.76.0`, env configuration `RCLONE_CONFIG_M_TYPE=s3`, `_PROVIDER=Other`, `_ENDPOINT=http://mucket:9000`, `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_REGION=us-east-1`, `_FORCE_PATH_STYLE=true`, run once with `_LIST_VERSION=2` and once with `_LIST_VERSION=1`). Steps in Task 10.

---

## File Structure

```
DEVIATIONS.md                       (new, generated)
rust-toolchain.toml, Dockerfile     pinned Rust 1.100.0; image digest
docker/mucket.toml                  comments only (bootstrap, max_connections under "Other keys")
.github/workflows/ci.yml            pinned toolchain; deviations --check; client smoke; opt-in s3-tests job
crates/mucket-store/src/
  schema.rs           buckets.encryption
  bucket.rs           bucket_encryption, set_bucket_encryption
  seed.rs             (new) Seeded, SeedKey, SeedUser, SeedRole, SeedBucket, Store::seed_{user,role,bucket}
crates/mucket-s3/src/
  encryption.rs       (new) EncryptionConfig
  encryption_ops.rs   (new) Put/Get/DeleteBucketEncryption
  stub_ops.rs         (new) the ten stubs
  actions.rs, access.rs, op_table.rs, lib.rs
crates/mucket/src/
  bootstrap.rs        (new) file model, seeds, apply, run
  idle_body.rs        (new) IdleTimeoutBody, IdleFlag
  budget.rs           (new) memory limit, connection budget
  config.rs           bootstrap, max_connections
  server.rs, main.rs, lib.rs
crates/mucket/tests/  bootstrap.rs, bootstrap_restart.rs, packaging.rs, logs.rs (new); hardening.rs, web_restart.rs, common/mod.rs, config_file.rs
conformance/
  design-deviations.toml, s3-tests-expected-failures.txt   (new)
  src/deviations.rs, src/op_requests.rs, src/sweep.rs      (new)
  examples/deviations.rs, examples/aws_sweep.rs            (new); examples/smoke.rs
  tests/encryption.rs, stubs.rs, op_table.rs               (new); coverage.rs, auth.rs
scripts/              client-smoke.sh, s3-tests.sh, aws-cli-smoke.sh, aws-verify.sh, smoke/boto3_smoke.py, s3-tests/compare.py (new); docker-smoke.sh
docs/                 aws-verification.md, client-smoke.md (new); notes.md, sizing.md, benchmarks.md, the spec
```

---

## Spec coverage audit

Checked on 2026-11-27 against the code of this worktree (Plans 1–2 merged, Plan 3 through its Task 5) by grep, and against the task lists of Plans 3–5. "code" = present with the named test; **P6 Tn** = delivered here; **gap** marks what no earlier plan delivers.

| Spec | Item | Delivered by |
|---|---|---|
| §5 | Bucket: Create/Delete/Head/List, GetBucketLocation | code (`bucket_ops.rs`; cases `create_head_delete`, …) |
| §5 | Object: Put/Get (range, conditionals, `partNumber`, `response-*`)/Head/Delete/DeleteObjects/Copy/ListV2/ListV1/Attributes | code (cases `ranges`, `response_header_overrides`, `get_and_head_part_number`, …; Plan 2 T4, T5, T11, T12) |
| §5 | Multipart (seven operations) | code (Plan 2 T6–T13) |
| §5 | Versioning; `versionId` everywhere; delete markers; `null` version | Plan 3 T1–T10 |
| §5 | Object tagging, bucket tagging | code (Plan 2 T3) |
| §5 | Bucket policy operations | Plan 4 T7 |
| §5 | Block Public Access, enforcement, default on, `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK` | Plan 4 T3, T4, T8 |
| §5 | Encryption: object responses carry `AES256`; request header `AES256` accepted; KMS and SSE-C `501` | code (`ObjectHeaders::sse_s3`, `unsupported.rs`; case `sse_s3_is_reported`) |
| §5 | Encryption: `GetBucketEncryption` reports SSE-S3; `PutBucketEncryption` accepts only `AES256` | **gap** (all three operations are `NotImplemented` in `OP_TABLE`) → **P6 T2** (with `DeleteBucketEncryption`) |
| §5 | CORS; Website operations; POST Object | Plan 5 T1–T5; T9–T12; T7–T8 |
| §5 | Integrity: Content-MD5, five checksums as header or trailer, composite/full-object, ETag format | code (Plan 1 T8, Plan 2 T10) |
| §5 | Conditional writes; copy-source conditionals | code (Plan 2 T2, T7, T12) |
| §5 | Auth: SigV4 header, presigned, streaming chunked signed/unsigned with trailers, `UNSIGNED-PAYLOAD` | code (cases `presigned_get_and_put`, `streaming_chunked_upload`, `trailer_checksum_mismatch`); anonymous: Plan 4 T9 |
| §5 | Path-style and virtual-host addressing | code (`tests/virtual_host.rs`) |
| §5 | Storage classes (faked) | code (Plan 2 T1; deviation `storage-class-archive-readable`) |
| §5 | Stubbed: `GetBucketAcl`, `GetObjectAcl`, `GetBucketOwnershipControls`, and the seven configuration reads | **gap** (ten operations `NotImplemented`; `Support::Stubbed` exists and is unused) → **P6 T3** |
| §5 | Everything else `501`; unsupported headers rejected; `x-amz-acl: private` / `bucket-owner-full-control` are no-ops | code (`unsupported.rs`, `bucket_ops.rs::reject_unsupported`, `access.rs`) |
| §7 | All state under the data dir | code (`volume_moves_between_configurations`); Plan 3 T10, Plan 4 T16, Plan 5 T13; bootstrap: **P6 T6** |
| §7 | Nothing depends on the container; region, account id, domains from the environment | code (`restart.rs`); Plan 4 T16; Plan 5 T13 |
| §7 | Root credentials not stored | Plan 4 T16 |
| §7 | "Bootstrap is create-if-absent and never overwrites existing state" | **gap** → **P6 T4–T6** |
| §7 | Lock file | code (`open.rs` `LOCK`; `second_open_is_locked`, `second_process_on_same_dir_fails_fast`) |
| §7 | Unclean stop: WAL recovery, GC; kill-during-write tested | code (`data_survives_sigkill_during_upload`, `multipart_restart.rs`) |
| §7 | Writable check with a clear message | code (`StoreError::NotWritable`; `read_only_data_dir_fails_with_clear_message`) |
| §7 | Format version; refuses unknown; forward migrations from the first release | code (`newer_format_is_refused_and_untouched`, `stale_schema_is_refused_and_untouched`); migrations: not before a tagged release (see "Not done") |
| §8 | Identities, IAM subset, STS subset, request authentication, policy evaluation, action mapping, 404 vs 403 | Plan 4 T1–T15 |
| §9 | CORS wrapper; POST Object | Plan 5 T2–T5; T7–T8 |
| §10 | Website endpoint | Plan 5 T9–T12 |
| §11 | `MUCKET_ROOT_*`, `DATA_DIR`, `REGION`, `DOMAIN`, `API_ADDR`, `FSYNC`, `LOG_FORMAT`, `SOCKET_BUFFER`, `CONFIG` | code (`config.rs` unit tests) |
| §11 | `MUCKET_WEBSITE_DOMAIN`, `MUCKET_WEBSITE_ADDR` | Plan 5 T12 |
| §11 | `MUCKET_ACCOUNT_ID`, `MUCKET_TRUST_FORWARDED_PROTO`, `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK` | Plan 4 T4 |
| §11 | `MUCKET_BOOTSTRAP` | **gap** → **P6 T5–T6** |
| §11 | Config file: keys, precedence, unknown key / wrong type exit 2, source log without credential values | code (`unknown_key_is_an_error_naming_the_file_and_key`, `bad_file_value_is_an_error_even_when_env_overrides_it`, `secret_never_appears_in_debug_or_the_source_report`; smoke greps `configuration loaded`) |
| §11 | Container relaxation is an explicit setting, listed here and in `DEVIATIONS.md` | setting: Plan 4 T4; listing: **gap** → **P6 T1** (`shipped_config_relaxations_are_listed`) |
| §11 | No default credentials | code (`missing_root_credentials_fail_with_clear_message`; smoke "no credentials") |
| §11 | Image: static musl on `scratch`, uid 10001, `/data`, `VOLUME`, `HEALTHCHECK`, shipped config, three scripts | code (`Dockerfile`, `scripts/docker-*.sh`, CI job `docker`); `EXPOSE 9001`: Plan 5 T12 |
| §11 | Image build pins its toolchain (Plan 1: "revisit in Plan 6") | **gap** (`rust-toolchain.toml` says `stable`, Dockerfile `rust:1.100-bookworm` without digest) → **P6 T9** |
| §11 | Stop timeout documented | code (README "Docker"; smoke uses `--stop-timeout 35`) |
| §11 | Logs text or JSON | code (`main.rs::init_tracing`); no test that the process emits JSON → **P6 T13** `json_logs_are_json_and_carry_request_ids` |
| §11 | `x-amz-request-id` / `x-amz-id-2` on every response; id in error bodies | code (case `request_ids_are_present_and_consistent`; `request_id.rs` tests); website: Plan 5 T12 |
| §11 | Request id in logs | code (span `request` in `server.rs`); **no test** → **P6 T13** |
| §11 | Graceful shutdown: stop accepting, drain, checkpoint WAL | code (`shutdown.rs`; `data_survives_sigterm_restart` asserts an empty WAL) |
| §11 | Disk or metadata error → `500 InternalError` logged with the request id | code (`error.rs`); **no test** → **P6 T13** `missing_blob_is_internal_error_with_a_logged_request_id` |
| §11 | A failed write never leaves a visible partial object | code (`restart.rs`, `multipart_restart.rs`); Plan 5 T13 |
| §12 | Conformance crate, two targets, `unverified` marks | code (`conformance/`, `no_case_is_marked_verified_yet`) |
| §12 | `DEVIATIONS.md` states how many cases are unverified | **gap** → **P6 T1** |
| §12 | Credentials needed for full verification | **gap** (README has one command) → **P6 T12** |
| §12 | Raw-HTTP tests | code (`RawClient`) |
| §12 | Operation table, three states, a test that it matches the server for every operation | table and `table_covers_exactly_the_s3s_operations`: code; implemented ops have a case: code; **no test probes every operation** → **P6 T13**; `stubbed` unused → **P6 T3** |
| §12 | Deviation annotations; generated `DEVIATIONS.md`; CI fails when stale | annotations: code; file and check: **gap** (the README list is maintained by hand next to `readme_lists_every_deviation`) → **P6 T1** |
| §12 | Known deviations 1–8 (and 9–10 added by Plan 5) each written down | 2 and 5 have no case and no id → **P6 T1** (`[design]`, `every_spec_deviation_is_listed`) |
| §12 | Ceph `s3-tests` with a tracked expected-failures list | **gap** → **P6 T11** |
| §12 | Smoke runs with `aws` CLI, `boto3`, `rclone` | **gap** (only the Rust smoke client) → **P6 T10** (`boto3`, `rclone` run; `aws` CLI owner-run) |
| §12 | Unit tests for policy evaluator, listing, version state machine, crash recovery | Plan 4 T2; code (`tests/list.rs`); Plan 3 T1–T3; code (`tests/open.rs`, `reader.rs`) |
| notes | Read timeout on request bodies after authentication (Plans 4 and 5 "Later plans") | **P6 T7** |
| notes | No total bound on socket-buffer memory (`docs/notes.md`) | **P6 T8** |
| notes | Dirty-page cap, group commit, 5 MB mixed latency, large transfers starving small ones, parsed-policy cache | "Not done before Plan 7" |

### Not done before Plan 7

| Item | Why it stays |
|---|---|
| Dirty-page cap for large uploads (`docs/notes.md`) | Bites at ≤ 64 MiB only; the floor is 256 MiB. A fix changes the write path and needs a before/after on EBS that cannot be judged inside one 30-minute run. Revisit triggers in `docs/notes.md` stand. |
| Group commit for small PUTs | A throughput feature (235 req/s is the EBS fsync ceiling) that rewrites the commit path — the path restart safety rests on. Not before AWS verification. |
| 5 MB mixed-workload latency collapse at c128 | No errors, no kill; cause not established (dirty throttling suspected). Needs measurement, not a plan step. Task 8 does not change it (the budget at 256 MiB is 256). |
| Large transfers starving small ones | A property of one disk without I/O priorities; documented in `docs/benchmarks.md`. |
| Parsed-policy cache (Plan 4) | Performance only; a cache is new state to get wrong. |
| ACL writes answering `400 AccessControlListNotSupported` instead of `501` | Research 12 says this is what a fresh AWS bucket answers. The spec chose `501` for ACL writes and non-owner ACL headers; changing a spec **[call]** on desk research alone is Plan 7's decision after the AWS run. Listed under `unsupported-operations`. |
| `DisplayName` in `Owner` of listings | Research 1: AWS no longer returns it in ACL answers; listings still carry Mucket's `mucket`. Plan 7 observes and decides. |
| `BucketName` in configuration-error bodies | s3s cannot add elements to a typed error; deviation `config-error-bucket-name`. |
| s3-tests `test_iam.py`, `test_sts.py`, `test_s3select.py` | They test RGW's account model, Keycloak web identity and S3 Select; the spec sets a lower IAM/STS bar and S3 Select is a non-goal. |
| Fixing defects s3-tests finds | Task 11 records each as `bug:<anchor>` with a `docs/notes.md` entry and reports them; what to fix is the owner's call. |
| Bootstrap: routing rules, bucket tags, YAML/JSON input, updating existing entities | Not asked by §11; PutBucketWebsite and PutBucketTagging do the first two. |
| Virtual-host addressing in the client smokes | Needs wildcard DNS inside the Docker network; `tests/virtual_host.rs` covers the server side. |
| Publishing the image, multi-arch builds | Not in the spec; `docker-build.sh` documents the one added `docker push`. |
| Forward migrations | Begin with the first tagged release (spec §7). |
| The `aws` CLI smoke as a gate | Agents cannot run the `aws` CLI here; `scripts/aws-cli-smoke.sh` is owner-run with its expected output in `docs/client-smoke.md`. |

---

## AWS behaviour research

Desk research of 2026-11-27 (no AWS account). Confidence as in Plan 5: **doc**, **obs**, **mem**, **inf**, **unverified**. URLs: [GBE] `https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketEncryption.html`, [PBE] `…/API/API_PutBucketEncryption.html`, [DBE] `…/API/API_DeleteBucketEncryption.html`, [SSED] `…/API/API_ServerSideEncryptionByDefault.html`, [BET] `…/API/API_BlockedEncryptionTypes.html`, [ENCFAQ] `https://docs.aws.amazon.com/AmazonS3/latest/userguide/default-encryption-faq.html`, [SSEC] `…/userguide/default-s3-c-encryption-setting-faq.html`, [GBA] `…/API/API_GetBucketAcl.html`, [GOA] `…/API/API_GetObjectAcl.html`, [GBOC] `…/API/API_GetBucketOwnershipControls.html`, [GBL] `…/API/API_GetBucketLifecycleConfiguration.html`, [GBR] `…/API/API_GetBucketReplication.html`, [GBN] `…/API/API_GetBucketNotificationConfiguration.html`, [GBLOG] `…/API/API_GetBucketLogging.html`, [GBAC] `…/API/API_GetBucketAccelerateConfiguration.html`, [GBRP] `…/API/API_GetBucketRequestPayment.html`, [OOE] `…/userguide/object-ownership-error-responses.html`, [OO] `…/userguide/about-object-ownership.html`, [IAMREF] `https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html`, [LSS] `https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json`, [LSA] `…/s3/test_s3_api.snapshot.json` (snapshots of tests marked `aws.validated`, recorded 2026-02-21 through boto3: parsed responses, so namespaces and element order are not visible), [ST] `https://github.com/ceph/s3-tests` (files read at `raw.githubusercontent.com/ceph/s3-tests/master/`: `README.rst`, `s3tests.conf.SAMPLE`, `tox.ini`, `pytest.ini`, `requirements.txt`, `s3tests/functional/__init__.py`), [STC] `https://api.github.com/repos/ceph/s3-tests/commits/master`, [RC] `https://rclone.org/s3/`, [RCO] `https://raw.githubusercontent.com/rclone/rclone/master/backend/s3/provider/Other.yaml`, [RCR] `https://api.github.com/repos/rclone/rclone/releases/latest`, [B3] `https://pypi.org/pypi/boto3/json`, [B3C] `https://boto3.amazonaws.com/v1/documentation/api/latest/guide/configuration.html`, [DI] `https://docs.aws.amazon.com/sdkref/latest/guide/feature-dataintegrity.html`, [EP] `https://docs.aws.amazon.com/sdkref/latest/guide/feature-ss-endpoints.html`, [CLI] `https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-endpoints.html`, [GST] `https://docs.aws.amazon.com/STS/latest/APIReference/API_GetSessionToken.html`.

| # | Behaviour | Answer (→ plan effect) | Source | Confidence |
|---|---|---|---|---|
| 1 | GetBucketAcl / GetObjectAcl, ACLs disabled | `200`; `Owner` with `ID` only; one grant, `Grantee` `xsi:type="CanonicalUser"` with `ID` only, `FULL_CONTROL`. `DisplayName` absent from owner and grantee in every 2026 recording (a 2023 recording still had it; no AWS page states the removal). Namespace of the root element not visible | LSS, GBA, GOA | obs, doc / unverified (namespace) |
| 2 | GetBucketOwnershipControls, new bucket | `200`, one rule `BucketOwnerEnforced`; "By default, Amazon S3 sets `OwnershipControls` for all newly created buckets"; after a delete: `404 OwnershipControlsNotFoundError` (not reachable here — the delete is `501`) | LSA, GBOC | obs, doc |
| 3 | GetBucketLifecycleConfiguration, none | `404 NoSuchLifecycleConfiguration` `The lifecycle configuration does not exist` + `BucketName` | LSS, GBL | obs, doc |
| 4 | GetBucketReplication, none | `404 ReplicationConfigurationNotFoundError` `The replication configuration was not found` + `BucketName` | LSS | obs |
| 5 | GetObjectLockConfiguration, none | `404 ObjectLockConfigurationNotFoundError` `Object Lock configuration does not exist for this bucket` + `BucketName` | LSA | obs |
| 6 | GetBucketNotificationConfiguration, none | `200`, "returns an empty `NotificationConfiguration` element" | GBN | doc |
| 7 | GetBucketLogging, none | `200`, no `LoggingEnabled`. The doc sample's root namespace is `http://doc.s3.amazonaws.com/2006-03-01`; s3s writes the usual S3 namespace (SDKs ignore it) | LSS, GBLOG | obs, doc / unverified (namespace) |
| 8 | GetBucketAccelerateConfiguration, none | `200`, no `Status`. A bucket name with dots: only the PUT is recorded (`400 InvalidRequest`); plan: the GET answers the same empty document | LSA, GBAC | obs / unverified (dots) |
| 9 | GetBucketRequestPayment, default | shape `RequestPaymentConfiguration` / `Payer`; the default `BucketOwner` is neither recorded nor stated on the page | GBRP | doc (shape) / mem (value) |
| 10 | GetBucketEncryption, new bucket | "By default, all buckets have a default encryption configuration that uses … SSE-S3"; recorded: one rule, `SSEAlgorithm` `AES256`, `BucketKeyEnabled` `false`, no key id | GBE, LSA, ENCFAQ | doc, obs |
| 11 | `BlockedEncryptionTypes` on a new bucket | "In April 2026 … all new general purpose buckets have SSE-C encryption disabled"; values `NONE` \| `SSE-C`; all recordings predate it. Plan: the answer includes `SSE-C` | SSEC, BET, GBE | doc (rule) / unverified (exact body) |
| 12 | ACL writes with ACLs disabled | `400 AccessControlListNotSupported` `The bucket does not allow ACLs`; accepted: no ACL or `bucket-owner-full-control` and its XML equivalent; `private` not stated (→ "Not done before Plan 7") | OOE, OO | doc / unverified (`private`) |
| 13 | PutBucketEncryption, rules ≠ 1 | zero rules and two rules: `400 MalformedXML` | LSA | obs |
| 14 | PutBucketEncryption, `KMSMasterKeyID` with `AES256` | `400 InvalidArgument` `a KMSMasterKeyID is not applicable if the default sse algorithm is not aws:kms or aws:kms:dsse` (+ `ArgumentName`, which s3s cannot add) | LSA | obs |
| 15 | PutBucketEncryption success; `BucketKeyEnabled` with `AES256` | `200`, empty body; `AES256` with `BucketKeyEnabled` `true` is accepted and returned | LSA, PBE | obs, doc |
| 16 | PutBucketEncryption, unknown `SSEAlgorithm` | not found; valid values `AES256`, `aws:fsx`, `aws:backup`, `aws:kms`, `aws:kms:dsse`. Plan: every value but `AES256` is `501` | SSED | unverified |
| 17 | PutBucketEncryption without `Content-MD5` | the header is listed, not marked required. Plan: not required | PBE | unverified |
| 18 | DeleteBucketEncryption | `204`, also on a bucket never configured; "resets the default encryption for the bucket as … SSE-S3". The answer of a following Get is not recorded; plan: the default rule | DBE, LSA | doc, obs / inf |
| 19 | IAM actions | `s3:GetBucketAcl`, `s3:GetObjectAcl`, `s3:GetObjectVersionAcl`, `s3:GetBucketOwnershipControls`, `s3:GetLifecycleConfiguration`, `s3:GetReplicationConfiguration`, `s3:GetBucketObjectLockConfiguration`, `s3:GetBucketNotification`, `s3:GetBucketLogging`, `s3:GetAccelerateConfiguration`, `s3:GetBucketRequestPayment`, `s3:GetEncryptionConfiguration`, `s3:PutEncryptionConfiguration` (Put and Delete) | IAMREF, GBE, PBE, DBE | doc |
| 20 | Idle request body | `400 RequestTimeout` "Your socket connection to the server was not read from or written to within the timeout period." exists as an S3 error; the idle period is not documented. Plan: 30 s | Plan 5 research 25 | doc (error) / unverified (period) |
| 21 | s3-tests layout and configuration | default branch `master`, final commit `5b3987116eca0b4b8fa57d6b10f3db57bab196b6` (2026-10-12): "These tests have moved into the https://github.com/ceph/ceph repository and will no longer be maintained here."; run `S3TEST_CONF=your.conf tox -- s3tests/functional/test_s3.py`, AWS filter `-m 'not fails_on_aws'`; `tox` only runs `pytest {posargs}` with `requirements.txt` (all unpinned, no xdist, no timeout plugin); sections `DEFAULT`, `s3 main`, `s3 alt`, `s3 tenant` are required and `iam`, `iam root`, `iam alt root` are read unconditionally; an autouse fixture lists and deletes every bucket containing the prefix with the main, alt and tenant clients before and after each test (→ alt and tenant must be able to list and delete: both get `s3:*`); clients sign with SigV4 except `auth_aws2` tests; 58 markers, none of them strict; `test_s3.py` has 760 tests (200 `fails_on_aws`, 118 `bucket_logging`, 67 `encryption`, 48 `lifecycle`), about 70 touch ACLs and 67 use the alt or tenant client | ST, STC | read |
| 22 | pytest writes `--junitxml` when interrupted by SIGINT | believed (session finish runs on `KeyboardInterrupt`); not checked. Plan: a missing file is `INCOMPLETE` | — | mem |
| 23 | Duration of the selected s3-tests subset | not documented; 81 `time.sleep` calls in `test_s3.py`, most in deselected lifecycle tests. Plan: 30-minute box, `INCOMPLETE` if hit | ST | unverified |
| 24 | rclone against a custom endpoint | `type = s3`, `provider = Other`, `endpoint = http://host:port`, `force_path_style` default true; provider `Other` defaults to `list_version: 1`, `use_multipart_etag: false`; `chunk_size` 5Mi, `upload_cutoff` 200Mi (→ `--s3-upload-cutoff 5Mi` to exercise multipart); env form `RCLONE_CONFIG_<NAME>_<KEY>`; release `v1.76.0` (2026-11-06), image `rclone/rclone:1.76.0`; `rclone test info` is not a smoke command | RC, RCO, RCR | doc |
| 25 | boto3 against a custom endpoint | `endpoint_url=`; `AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_S3`; `addressing_style` `auto` \| `path` \| `virtual`; current release `1.44.13` (Python ≥ 3.10); since 1.36.0 uploads carry a CRC32 checksum by default (`request_checksum_calculation` `when_supported`), sent as an `aws-chunked` trailer. The `Config(s3={"addressing_style": "path"})` spelling was not on the fetched page | B3, B3C, DI, EP | doc / mem (spelling) |
| 26 | AWS CLI v2 against a custom endpoint | `--endpoint-url` (also for `iam` and `sts`), `AWS_ENDPOINT_URL`; `aws configure set default.s3.addressing_style path`; default request checksum CRC64NVME | CLI, DI | doc |
| 27 | GetSessionToken needs long-term credentials | "You cannot call any STS API except AssumeRole or GetCallerIdentity with temporary credentials from GetSessionToken" and the operation must be called with IAM user credentials (→ runbook: an IAM user's access key, not an SSO or role session) | GST | mem (page not fetched today) |

---

## Decisions made while planning

1. **Bootstrap format: TOML, not the spec's "YAML or JSON".** TOML is the configuration language the binary already speaks and parses (no new dependency), has comments, and its `'''` literal strings take a policy document pasted from AWS documentation unchanged. JSON would embed policies natively but has no comments and is a second syntax for operators; YAML needs a new parser. Task 13 rewords spec §14. Cost if the owner prefers JSON: `parse` gains a branch on the file extension; nothing else changes.
2. **Create-if-absent is decided per entity, not per attribute.** A user, role or bucket that exists is not looked into. The alternative — add what is missing inside an existing entity — would resurrect an access key that was deleted at runtime (a revoked credential coming back on restart) and re-attach a deleted bucket policy; "never overwrites existing state" (spec §7) rules that out. The price: a declared entity must be created complete in one transaction, hence `Store::seed_*` instead of the existing one-row methods.
3. **One transaction per entity, not one for the file.** Bucket creation makes 257 directories and fsyncs inside its transaction; a single transaction over a large file would hold the writer for seconds and gains nothing — convergence needs only that each entity is complete or absent. A store error after some entities leaves those created; validation of the whole file (including principals) happens before the first write, so that is an I/O failure, not a file error.
4. **Bootstrap runs between binding and serving.** The store lock is held, a second process fails before reading the file, and no request sees a half-applied file; the listeners accept into the kernel queue meanwhile, so `/-/health` simply answers late (the image's health check has a 30 s start period).
5. **Exit 2 for a bad file, 1 for a store failure**, matching "exit code 2 means invalid configuration" in the README. Readable-by-others is a warning: failing on mode `0644` would break the commonest container mounts.
6. **Bootstrap keys are caller-chosen**, 3–128 letters and digits, not forced into AWS's `AKIA…` shape: the point of the file is fixed credentials for test set-ups; the root key has no shape rule either.
7. **`DEVIATIONS.md` comes from a library function, an example binary writes it, a test compares it.** `cargo test` already runs in CI, so staleness fails there with no new tool; the example (`--check`) gives a readable message as a named CI step. No `xtask` crate. The README's hand-kept deviation and operation lists are deleted and `readme_lists_every_deviation` becomes `readme_points_to_deviations_md`, which fails if such a list reappears — one source of truth.
8. **Design-level deviations get a data file.** "Single account, single region" and "no throttling" cannot be a test case. `conformance/design-deviations.toml` holds those sentences, the image relaxation, and the map from the spec's numbered deviations to ids; three tests tie it to the spec, to `docker/mucket.toml` and to `cases.toml`. It is an input of the generator, so the document is still generated.
9. **Bucket encryption stores one flag.** `BucketKeyEnabled` is accepted with `AES256` on AWS and returned (research 15), so it is stored and returned rather than ignored; everything else in the document is constant. `BlockedEncryptionTypes` reports `SSE-C` because that is true of this server; unblocking is `501`.
10. **`GetObjectAcl` reads the object.** It is the one stub with a `404` of its own; it reuses HeadObject's lookup so version and delete-marker semantics and the 403-vs-404 rule are the same code.
11. **The `501` probe case moves.** `unsupported_operation_is_501` and `unsigned_unsupported_operation_is_denied` use `GET /{bucket}?lifecycle`, which becomes a stub; they move to `GET /{bucket}?inventory` (`ListBucketInventoryConfigurations`), as does the unit test of `access.rs` that names the operation.
12. **s3-tests scope: `test_s3.py` and `test_headers.py`, AWS-compatible markers, the frozen standalone repository.** The pinned commit is the repository's last; the copy inside `ceph/ceph` would be a multi-gigabyte clone for the same files. The alt and tenant users are IAM users of the one account with `s3:*`, because the suite's cleanup fixture needs them to list and delete; the ~67 cross-account expectations then fail and are listed as `multi-account`. The run is not in default CI (network clone, unpinned Python dependencies, up to 30 minutes): a `workflow_dispatch` job runs it on request, and `cargo test` checks the list's form on every push.
13. **Client smokes run in default CI; s3-tests does not.** `boto3` and `rclone` take about two minutes with pinned versions and catch what the Rust SDK hides (trailer checksums from botocore, rclone's ListObjects V1 path, multipart ETag handling).
14. **Idle timeout, not total timeout.** A total time limit would cut legitimate multi-gigabyte uploads; the attack is a body that stops. The clock runs only while the server is waiting for the client, so a slow EBS write is never mistaken for a slow client.
15. **Connection budget: half the memory limit over the applied receive buffer.** A connection mostly fills one direction at a time, the measured kill was receive-side, and half the limit leaves room for page cache and the process. At 256 MiB that is 256 connections — twice the highest concurrency ever measured as passing (128). An explicit `MUCKET_MAX_CONNECTIONS` overrides it. The owner may prefer a quarter, or to count both directions (128): one constant in `budget.rs`.
16. **Toolchain pinned by version in three places and by digest in the Dockerfile**, held together by a test instead of copying `rust-toolchain.toml` into the build (rustup would then download the listed components inside the image build). Nightly stays unpinned: it is used for `rustfmt` only.
17. **Every operation is probed over HTTP.** `conformance/src/op_requests.rs` holds one request per operation, derived from s3s's router; the test fails when an operation has no row. This is what makes "the table matches the server" a fact rather than a reading of `lib.rs`.
18. **The AWS runbook does not flip marks automatically.** A test that passes on AWS may have returned early (`if t.is_aws { return; }`, `expire_session`); telling those apart needs the harness change Plan 7 will make with real results in hand. This plan delivers the permissions, the command, the time box, the cost, the cleanup tool and the rule; `scripts/aws-verify.sh` lists the cases whose test source mentions `is_aws` for manual review.
19. **Spec vs this plan.** §5 encryption: `DeleteBucketEncryption` is added; "accepts only the `AES256` rule" also accepts `BucketKeyEnabled` and the SSE-C block. §11: `MUCKET_BOOTSTRAP` is TOML; `MUCKET_MAX_CONNECTIONS` is new; the body idle timeout is not configurable. §12: design-level deviations come from a data file; the `aws` CLI smoke is owner-run. §14: bootstrap format. Task 13 writes these into the spec.
20. **Restart safety: what the review of the design found.** Held: one transaction per entity; existence checked inside it; no bootstrap state stored; listeners serve after the last commit. Decided because it would not hold otherwise: (a) the existing `create_user` + `create_access_key` + `put_policy` sequence is three transactions — a kill between them leaves a user that create-if-absent would never complete, hence `seed_user`; the same for buckets and their policy; (b) a kill after a bucket's directories exist and before its commit leaves an orphan directory tree, as CreateBucket already can — the next start creates the bucket under a new uuid, and the test asserts the bucket, not the absence of the orphan; (c) process-level tests need a file per test with mode `0600`, or every run logs the permission warning; (d) `MUCKET_BOOTSTRAP` naming a missing file is an error even when the data dir already holds everything.

---

### Task 1: Generated `DEVIATIONS.md`; the README stops listing

**Files:**
- Create: `DEVIATIONS.md`, `conformance/design-deviations.toml`, `conformance/src/deviations.rs`, `conformance/examples/deviations.rs`
- Modify: `conformance/src/lib.rs` (`pub mod deviations;`; `pub const CASES_TOML` if it is private), `conformance/Cargo.toml` (`mucket-s3` moves to `[dependencies]`), `conformance/tests/coverage.rs`, `README.md`, `.github/workflows/ci.yml`
- Test: unit tests in `deviations.rs`; `conformance/tests/coverage.rs`

**Interfaces:**
- Consumes: `OP_TABLE`, `Support`; `cases()`, `CaseInfo`, the embedded `cases.toml` text; "DEVIATIONS.md design".
- Produces:

```rust
// conformance/src/deviations.rs
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Provenance { Source, Chosen, None }
pub fn provenance(cases_toml: &str) -> BTreeMap<String, Provenance>;
// per "[name]" header line: Source when the line directly above starts with "# source:", Chosen for "# unverified:", else None
#[derive(Clone, Debug, serde::Deserialize)] #[serde(deny_unknown_fields)]
pub struct Relaxation { pub key: String, pub shipped: String, pub binary_default: String, pub sentence: String }
#[derive(Clone, Debug, serde::Deserialize)] #[serde(deny_unknown_fields)]
pub struct DesignDeviations { pub design: BTreeMap<String, String>, pub relaxation: BTreeMap<String, Relaxation>, pub spec_items: BTreeMap<String, Vec<String>> }
pub fn design_deviations() -> DesignDeviations;                      // include_str!("../design-deviations.toml"); panics when malformed
pub struct Deviation { pub sentence: String, pub cases: Vec<String> }
pub fn deviation_index(cases: &BTreeMap<String, CaseInfo>) -> Result<BTreeMap<String, Deviation>, String>;
// Err names the case for a value without ": ", and the id for two different sentences
pub fn render(ops: &[(&str, Support)], cases: &BTreeMap<String, CaseInfo>, provenance: &BTreeMap<String, Provenance>, design: &DesignDeviations) -> String;
pub fn current() -> String;                                          // render over OP_TABLE, cases(), provenance(CASES_TOML), design_deviations()
pub fn path() -> PathBuf;                                            // <workspace root>/DEVIATIONS.md, from env!("CARGO_MANIFEST_DIR")
```

`examples/deviations.rs`: no argument → writes `current()` to `path()` and prints `wrote DEVIATIONS.md`; `--check` → exit 0 when the file equals `current()`, else prints `DEVIATIONS.md is stale: run cargo run -p conformance --example deviations` and exits 1; anything else → usage, exit 2.

- [ ] **Step 1: Failing unit tests** in `deviations.rs`:

```rust
#[test] fn provenance_reads_the_comment_above_the_header() {
    // "# source: https://x\n[a]\nops = []\n…\n\n# unverified: chose 400\n[b]\n…\n[c]\n…\n# source: y\n\n[d]" → a Source, b Chosen, c None, d None (blank line between)
}
#[test] fn conflicting_sentences_are_an_error() {
    // two cases "x: one" and "x: two" → Err containing "x"; a deviation "no separator" → Err naming its case; equal sentences → Ok, cases sorted
}
#[test] fn render_matches_the_layout() {
    // ops [("A", Implemented), ("B", Stubbed), ("C", NotImplemented), ("D", NotImplemented)]; three cases, one verified, two sharing "x: s", provenance
    // Source / Chosen / None; design { "d": "t" }; one relaxation → the exact string of "DEVIATIONS.md design" with counts 3 / 1 / 2 / 1 / 1 / 1,
    // "- `x`: s (2 cases)", "### Stubbed with a fresh bucket's answer (1)\n\nB\n", "C, D"; no deviations at all → "None."; ends with exactly one "\n"
}
```

- [ ] **Step 2: Failing coverage tests** (`coverage.rs`; `readme_lists_every_deviation` is deleted):

```rust
#[test] fn deviations_md_is_current() { /* include_str!("../../DEVIATIONS.md") == deviations::current(); message names the regenerate command */ }
#[test] fn deviation_sentences_are_consistent() { /* deviation_index(&cases()).is_ok() */ }
#[test] fn every_spec_deviation_is_listed() {
    // spec text (include_str!): the lines matching ^\d+\. after "Known deviations at design time:" up to the next "## " heading; for each number n:
    // spec_items[n] exists, is non-empty, and every id is a key of deviation_index, design or relaxation; spec_items has no number beyond the list
}
#[test] fn shipped_config_relaxations_are_listed() {
    // docker/mucket.toml parsed as a TOML table: for every relaxation, table[key] rendered as a string == shipped; every key of the table outside
    // {data_dir, api_addr, website_addr, region, fsync, log_format} is the key of some relaxation
}
#[test] fn readme_points_to_deviations_md() {
    // README contains "[DEVIATIONS.md](DEVIATIONS.md)"; no README line starts with "- `<id>`:" for an id of deviation_index;
    // no README line equals "- <op>" for an op of OP_TABLE
}
```

- [ ] **Step 3: Run** `cargo test -p conformance --lib deviations && cargo test -p conformance --test coverage` → FAIL.
- [ ] **Step 4: Implement**; write `conformance/design-deviations.toml` as in the design section, correcting ids to the spelling `cases.toml` uses; run the example to create `DEVIATIONS.md`.
- [ ] **Step 5: README.** Replace the whole "Status" list of operations, the "Known deviations so far" list and the "No conformance case has been verified" paragraph by: "Which operations are implemented, stubbed or answered `501`, every known difference from AWS S3, and how many conformance cases have been verified against real S3 are in [DEVIATIONS.md](DEVIATIONS.md). That file is generated from the operation table and the conformance cases (`cargo run -p conformance --example deviations`); CI fails when it is stale." In "Testing", the sentence about `cases.toml` gains "; `conformance/design-deviations.toml` holds the differences that no test can show."
- [ ] **Step 6: CI.** In job `test`, after the test step: `- name: DEVIATIONS.md is current` / `run: cargo run -p conformance --example deviations --locked -- --check`.
- [ ] **Step 7: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 8: Commit** `feat(conformance): generated DEVIATIONS.md, checked by tests and CI`.

---

### Task 2: Default bucket encryption — `GetBucketEncryption`, `PutBucketEncryption`, `DeleteBucketEncryption`

**Files:**
- Create: `crates/mucket-s3/src/{encryption.rs,encryption_ops.rs}`, `conformance/tests/encryption.rs`
- Modify: `crates/mucket-store/src/{schema.rs,bucket.rs}`, `crates/mucket-s3/src/{lib.rs,op_table.rs,actions.rs,access.rs}`, `crates/mucket/src/server.rs` (`needs_body_digest` + its unit test), `crates/mucket/tests/web_restart.rs`, `conformance/cases.toml`, `DEVIATIONS.md`
- Test: `crates/mucket-store/tests/bucket.rs`; unit tests in `encryption.rs`, `server.rs`, `access.rs`; `conformance/tests/encryption.rs`; `crates/mucket/tests/web_restart.rs`

**Interfaces:**
- Consumes: `Store`, `Bucket`, the `bucket_website` / `set_bucket_website` pattern (Plan 5 T1); `verify_body_digest`, `body_digest`; `ACTIONS`, `body_cap`; "Encryption and stub design".
- Produces:

```sql
buckets: + encryption TEXT        -- NULL = default
```

```rust
// bucket.rs
impl Store {
    pub async fn bucket_encryption(&self, bucket: &Bucket) -> Result<Option<String>, StoreError>;                          // NoSuchBucket; id and uuid
    pub async fn set_bucket_encryption(&self, bucket: &Bucket, encryption: Option<String>) -> Result<(), StoreError>;     // NoSuchBucket; one Immediate tx
}
// encryption.rs
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EncryptionConfig { pub bucket_key_enabled: bool }
impl EncryptionConfig {
    pub fn from_dto(dto: &ServerSideEncryptionConfiguration) -> S3Result<EncryptionConfig>;     // the Put table, top to bottom
    pub fn to_dto(self) -> ServerSideEncryptionConfiguration;                                   // the Get answer
    pub fn to_json(self) -> String;
    pub fn from_json(text: &str) -> Result<EncryptionConfig, serde_json::Error>;
}
// encryption_ops.rs
pub(crate) async fn put_bucket_encryption(s3: &MucketS3, req: S3Request<PutBucketEncryptionInput>) -> S3Result<S3Response<PutBucketEncryptionOutput>>;
pub(crate) async fn get_bucket_encryption(s3: &MucketS3, req: S3Request<GetBucketEncryptionInput>) -> S3Result<S3Response<GetBucketEncryptionOutput>>;
pub(crate) async fn delete_bucket_encryption(s3: &MucketS3, req: S3Request<DeleteBucketEncryptionInput>) -> S3Result<S3Response<DeleteBucketEncryptionOutput>>;
// actions.rs rows (Bucket): DeleteBucketEncryption → ["s3:PutEncryptionConfiguration"]; GetBucketEncryption → ["s3:GetEncryptionConfiguration"];
//                           PutBucketEncryption → ["s3:PutEncryptionConfiguration"]
// access.rs: body_cap("PutBucketEncryption") == Some(4_096);  server.rs: needs_body_digest → PUT keys gain `encryption`
```

A stored document that does not parse → `InternalError`, logged with the bucket name. Delete answers `204` through `StatusOverride`, as the other configuration deletes do.

- [ ] **Step 1: Failing store test** (`tests/bucket.rs`) — `encryption_document_round_trips_and_survives_reopen`: fresh bucket → `None`; set `Some("{\"bucket_key_enabled\":true}")` → that; reopen the store → that; set `None` → `None`; a handle of a deleted and recreated bucket → `NoSuchBucket` for both methods.
- [ ] **Step 2: Failing unit tests.** `encryption.rs` — `from_dto_table`: each row of the Put table (zero rules; two rules; `AES256` + key id; `aws:kms`; `aws:kms:dsse`; `aws:fsx`; `bogus`; blocked `NONE`; blocked `SSE-C` + `NONE`; a rule with only `BlockedEncryptionTypes [SSE-C]` → `Ok(false)`; `AES256` → `Ok(false)`; `AES256` + `BucketKeyEnabled true` → `Ok(true)`) with the exact code and message; `to_dto_is_the_default_rule` (one rule, `AES256`, no key id, `bucket_key_enabled Some(flag)`, blocked `[SSE-C]`); `json_round_trip`. `server.rs`: `needs_body_digest` is true for `PUT /b?encryption`, false for `GET` and `DELETE`. `access.rs`: `body_cap("PutBucketEncryption")`.
- [ ] **Step 3: Failing conformance tests** (`encryption.rs`):

```rust
#[tokio::test] async fn fresh_bucket_reports_sse_s3() {              // ops GetBucketEncryption
    // one rule; apply_server_side_encryption_by_default.sse_algorithm == AES256; kms_master_key_id None; bucket_key_enabled == Some(false)
}
#[tokio::test] async fn fresh_bucket_blocks_sse_c() {                // ops GetBucketEncryption — unverified
    // raw GET /{b}?encryption → 200, body contains "<EncryptionType>SSE-C</EncryptionType>"
}
#[tokio::test] async fn bucket_encryption_round_trip() {             // ops PutBucketEncryption, GetBucketEncryption, DeleteBucketEncryption
    // put AES256 + BucketKeyEnabled true → Ok; get → Some(true), AES256; put a rule with only AES256 → get Some(false);
    // put true again; delete → raw status 204; get → Some(false); delete again → 204
}
#[tokio::test] async fn put_bucket_encryption_validation() {         // ops PutBucketEncryption
    // raw PUT with zero <Rule> and with two → 400 MalformedXML; AES256 + <KMSMasterKeyID>k</KMSMasterKeyID> → 400 InvalidArgument,
    // message "a KMSMasterKeyID is not applicable if the default sse algorithm is not aws:kms or aws:kms:dsse"; afterwards get is still the default
}
#[tokio::test] async fn put_bucket_encryption_applies_kms() {        // AWS only; ops PutBucketEncryption; deviation bucket-encryption-sse-s3-only
    // put aws:kms without a key id → Ok; get → aws:kms
}
#[tokio::test] async fn put_bucket_encryption_kms_current_behavior() { // Mucket only; same deviation
    // aws:kms, aws:kms:dsse, and BlockedEncryptionTypes NONE → 501 NotImplemented; get is still the default
}
#[tokio::test] async fn bucket_encryption_needs_permission() {       // ops GetBucketEncryption, PutBucketEncryption, DeleteBucketEncryption
    // fresh_user without a policy: all three → 403 AccessDenied; with Allow s3:GetEncryptionConfiguration on the bucket: get Ok, put and delete 403;
    // an unsigned GET → 403
}
#[tokio::test] async fn objects_report_sse_s3_whatever_the_bucket_says() { // ops PutBucketEncryption, PutObject, HeadObject
    // put BucketKeyEnabled true; PutObject and HeadObject → server_side_encryption AES256, bucket_key_enabled None
}
```

- [ ] **Step 4: Failing process test** (`web_restart.rs`) — `bucket_encryption_survives_sigkill`: PutBucketEncryption (`BucketKeyEnabled true`) on bucket `a`; Put then DeleteBucketEncryption on bucket `b`; SIGKILL at once; restart on the same data dir → `a` reports `true`, `b` reports `false`.
- [ ] **Step 5: Run** `cargo test -p mucket-store --test bucket encryption && cargo test -p mucket-s3 --lib encryption && cargo test -p conformance --test encryption && cargo test -p mucket --test web_restart bucket_encryption` → FAIL.
- [ ] **Step 6: Implement.** Flip the three ops to `Implemented`; `# source:` LSA on `bucket_encryption_round_trip` and `put_bucket_encryption_validation`, GBE on `fresh_bucket_reports_sse_s3`, PBE on `put_bucket_encryption_applies_kms`; `# unverified: a new bucket reports SSE-C as blocked (announced for April 2026; no recording)` on `fresh_bucket_blocks_sse_c`; `# unverified: BucketKeyEnabled does not change object responses for SSE-S3` on the last case. Regenerate `DEVIATIONS.md`.
- [ ] **Step 7: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 8: Commit** `feat(s3): bucket default encryption as an SSE-S3 label`.

---

### Task 3: Stubbed operations — what a fresh AWS bucket answers

**Files:**
- Create: `crates/mucket-s3/src/stub_ops.rs`, `conformance/tests/stubs.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,actions.rs,access.rs}` (the `access.rs` unit test that names `GetBucketLifecycleConfiguration` uses `ListBucketInventoryConfigurations`), `conformance/tests/{auth.rs,coverage.rs}`, `conformance/cases.toml`, `DEVIATIONS.md`
- Test: unit tests in `stub_ops.rs`, `actions.rs`, `op_table.rs`; `conformance/tests/{stubs.rs,auth.rs,coverage.rs}`

**Interfaces:**
- Consumes: `MucketS3` (`owner_id`), `authz`, HeadObject's lookup in `object_ops.rs` (extract it as `pub(crate) async fn lookup_for_head(s3: &MucketS3, authz: &Authz, bucket: &str, key: &str, version_id: Option<&str>) -> S3Result<ObjectVersion>` if it is inline), `reject`; "Encryption and stub design".
- Produces:

```rust
// stub_ops.rs — one function per row of the stub table, all `pub(crate) async fn <snake_case op>(s3: &MucketS3, req: S3Request<…Input>) -> S3Result<S3Response<…Output>>`
pub(crate) fn owner_grant(owner_id: &str) -> (Owner, Grants);
// op_table.rs: the ten operations become Support::Stubbed
// actions.rs: ten rows as in the stub table (GetObjectAcl: scope Object, versioned ["s3:GetObjectVersionAcl"])
// coverage.rs: every_implemented_operation_has_a_case is renamed every_supported_operation_has_a_case and also requires a case for Stubbed ops
```

- [ ] **Step 1: Failing unit tests.** `stub_ops.rs` — `owner_grant_shape` (owner id set, display name `None`; one grant, `CanonicalUser`, same id, `FULL_CONTROL`). `op_table.rs` — `stubbed_operations_are_exactly_the_spec_list`: the set of `Stubbed` ops equals the ten names. `actions.rs` — the ten rows resolve; `request_actions(rule("GetObjectAcl"), true, false) == ["s3:GetObjectVersionAcl"]`.
- [ ] **Step 2: Failing conformance tests** (`stubs.rs`; each case lists the operation it calls):

```rust
#[tokio::test] async fn fresh_bucket_acl_is_owner_full_control() {
    // GetBucketAcl: owner.id == ListBuckets owner id; owner.display_name None; grants.len() == 1; grantee type CanonicalUser, id == owner id, no display
    // name; permission FULL_CONTROL
}
#[tokio::test] async fn object_acl_is_owner_full_control() {
    // PutObject k; GetObjectAcl k → the same shape; GetObjectAcl "missing" → 404 NoSuchKey; in a versioned bucket GetObjectAcl with the first
    // version's id → 200, with a made-up id of the right shape → 404 NoSuchVersion
}
#[tokio::test] async fn fresh_bucket_ownership_controls_are_bucket_owner_enforced() { /* one rule, BucketOwnerEnforced */ }
#[tokio::test] async fn fresh_bucket_has_no_lifecycle() { /* raw: 404, NoSuchLifecycleConfiguration, "The lifecycle configuration does not exist" */ }
#[tokio::test] async fn fresh_bucket_has_no_replication() { /* 404, ReplicationConfigurationNotFoundError, "The replication configuration was not found" */ }
#[tokio::test] async fn fresh_bucket_has_no_object_lock() { /* 404, ObjectLockConfigurationNotFoundError, "Object Lock configuration does not exist for this bucket" */ }
#[tokio::test] async fn fresh_bucket_notification_is_empty() { /* SDK: all four configuration lists empty or None; raw: 200 and no "Configuration>" child element */ }
#[tokio::test] async fn fresh_bucket_logging_is_disabled() { /* logging_enabled None */ }
#[tokio::test] async fn fresh_bucket_accelerate_is_unset() { /* status None */ }
#[tokio::test] async fn fresh_bucket_request_payment_is_bucket_owner() { /* payer BucketOwner — unverified */ }
#[tokio::test] async fn stub_config_errors_name_the_bucket() {          // AWS only; deviation config-error-bucket-name
    // the three 404s: error_field("BucketName") == bucket
}
#[tokio::test] async fn stub_config_errors_current_behavior() {         // Mucket only; same deviation
    // error_field("BucketName") == None for the three
}
#[tokio::test] async fn stubs_need_permission() {
    // fresh_user without a policy: each of the ten → 403 AccessDenied; an unsigned GET of ?acl → 403; with Allow of the row's action on the bucket
    // (and bucket/*): the answers above; Allow s3:GetObjectAcl only → GetObjectAcl with versionId → 403
}
#[tokio::test] async fn stub_writes_are_501() {                         // Mucket only; deviation unsupported-operations
    // raw, signed: PUT ?acl; PUT /k?acl; PUT and DELETE ?ownershipControls; PUT and DELETE ?lifecycle; PUT and DELETE ?replication; PUT ?object-lock;
    // PUT ?notification; PUT ?logging; PUT ?accelerate; PUT ?requestPayment → each 501 NotImplemented; the ten reads still answer as above afterwards
}
```

`auth.rs`: `unsupported_operation_is_501` and `unsigned_unsupported_operation_is_denied` request `/{bucket}?inventory`; their `ops` become `["ListBucketInventoryConfigurations"]`.

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib stub && cargo test -p mucket-s3 --lib op_table && cargo test -p conformance --test stubs && cargo test -p conformance --test auth unsupported` → FAIL.
- [ ] **Step 4: Implement.** Deviation sentence, every occurrence: `config-error-bucket-name: Mucket's NoSuchCORSConfiguration, NoSuchWebsiteConfiguration, NoSuchLifecycleConfiguration, ReplicationConfigurationNotFoundError and ObjectLockConfigurationNotFoundError error bodies carry no BucketName element; AWS includes the bucket name`. Comments: `# source:` LSS on the ACL, lifecycle, replication and logging cases; LSA on ownership, object lock, accelerate; GBN on notification; `# unverified: Payer defaults to BucketOwner` on request payment; `# unverified: each stub read needs the IAM action the service authorization reference names` on `stubs_need_permission`. Regenerate `DEVIATIONS.md`.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS (`every_supported_operation_has_a_case`, `every_supported_op_has_an_action`). fmt + clippy.
- [ ] **Step 6: Commit** `feat(s3): stubbed configuration reads answer like a fresh AWS bucket`.

---

### Task 4: Store — seed a user, a role or a bucket atomically

**Files:**
- Create: `crates/mucket-store/src/seed.rs`, `crates/mucket-store/tests/seed.rs`
- Modify: `crates/mucket-store/src/{lib.rs,iam.rs,bucket.rs}` (row inserts become transaction-level helpers shared with the existing methods)
- Test: `crates/mucket-store/tests/seed.rs`

**Interfaces:**
- Consumes: `Store`, `db.write`, the bodies of `create_user`, `create_access_key`, `put_policy`, `create_role`, `create_bucket_with`; `NewRole`, `PublicAccessBlock`; "Bootstrap design" (Seeding).
- Produces:

```rust
// seed.rs
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Seeded { Created, Exists }
#[derive(Clone, PartialEq, Eq)] pub struct SeedKey { pub access_key_id: String, pub secret_key: String }      // Debug by hand: secret_key "<redacted>"
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedUser { pub name: String, pub unique_id: String, pub keys: Vec<SeedKey>, pub policies: Vec<(String, String)> }   // (policy name, document)
#[derive(Clone, Debug)] pub struct SeedRole { pub role: NewRole, pub policies: Vec<(String, String)> }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedBucket { pub name: String, pub versioning: Option<bool>, pub public_access_block: Option<PublicAccessBlock>,
                        pub policy: Option<String>, pub cors: Option<String>, pub website: Option<String> }
impl Store {
    pub async fn seed_user(&self, user: SeedUser) -> Result<Seeded, StoreError>;       // EntityAlreadyExists for a taken access key id
    pub async fn seed_role(&self, role: SeedRole) -> Result<Seeded, StoreError>;
    pub async fn seed_bucket(&self, bucket: SeedBucket) -> Result<Seeded, StoreError>;
}
```

`versioning`: `None` → `unversioned`, `Some(true)` → `enabled`, `Some(false)` → `suspended`.

- [ ] **Step 1: Failing store tests** (`tests/seed.rs`):

```rust
#[tokio::test] async fn seed_user_creates_everything_in_one_step() {
    // seed alice with keys K1, K2 and policies a, b → Created; get_user, list_access_keys (2), get_policy a and b, secret_key(K1) as given
}
#[tokio::test] async fn seed_user_leaves_an_existing_user_untouched() {
    // create_user bob + key K1 + policy p = "A" by the plain methods; seed bob (also "BOB") with key K2 and policies p = "B", q → Exists;
    // keys == [K1]; p == "A"; q NoSuchEntity; unique_id and created unchanged
}
#[tokio::test] async fn seed_user_with_a_taken_key_writes_nothing() {
    // K1 belongs to bob; seed carol with keys [K9, K1] and a policy → Err EntityAlreadyExists; get_user carol NoSuchEntity; secret_key(K9) None;
    // a key id equal to an sts session's id → the same
}
#[tokio::test] async fn seed_role_creates_or_leaves() {
    // seed role r with two policies → Created, get_role fields as given; seed r again with another trust policy and policy → Exists, nothing changed
}
#[tokio::test] async fn seed_bucket_sets_its_configuration_atomically() {
    // seed b { versioning Some(true), pab Some(ALL), policy, cors, website } → Created; get_bucket: versioning Enabled, policy, pab; bucket_cors,
    // bucket_website as given; the blob directory with its 256 prefixes exists; a put into it works
}
#[tokio::test] async fn seed_bucket_leaves_an_existing_bucket_untouched() {
    // create_bucket c; set_bucket_policy P1; seed c with policy P2, versioning Some(true), cors → Exists; policy P1, Unversioned, no cors; same uuid
}
#[tokio::test] async fn seeds_survive_reopen() { /* seed one of each, drop, Store::open → all present; seeding again → Exists ×3 */ }
#[tokio::test] async fn concurrent_seeds_of_one_name_create_once() { /* 8 tasks seed the same user and the same bucket → exactly one Created each */ }
```

- [ ] **Step 2: Run** `cargo test -p mucket-store --test seed` → FAIL.
- [ ] **Step 3: Implement** the Interfaces block.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS (the IAM and bucket store tests still pass over the shared helpers). fmt + clippy.
- [ ] **Step 5: Commit** `feat(store): atomic create-if-absent seeding of users, roles and buckets`.

---

### Task 5: Bootstrap file — model, validation, apply

**Files:**
- Create: `crates/mucket/src/bootstrap.rs`, `crates/mucket/tests/bootstrap.rs`
- Modify: `crates/mucket/src/lib.rs` (`pub mod bootstrap;`), `crates/mucket/Cargo.toml` (only if `mucket-iam` is not yet a dependency)
- Test: unit tests in `bootstrap.rs`; `crates/mucket/tests/bootstrap.rs`

**Interfaces:**
- Consumes: `Store::seed_*`, `Seed*`, `Seeded` (Task 4); `Policy::{parse, to_json, named_principals}`, `PolicyKind`, `PrincipalRef`, `ACCOUNT_PLACEHOLDER`, `MAX_*_POLICY_BYTES`, `is_public`, `credentials::{user_id, role_id}`; `CorsConfig::{from_dto, to_json}`, `WebsiteConfig::{from_dto, to_json}`; `s3s::path::check_bucket_name`; `Store::{get_user, get_role}`; "Bootstrap design".
- Produces:

```rust
pub const MAX_BOOTSTRAP_BYTES: u64 = 1024 * 1024;
#[derive(Debug, PartialEq, serde::Deserialize)] #[serde(deny_unknown_fields)]
pub struct BootstrapFile { #[serde(default, rename = "user")] pub users: Vec<UserDecl>, #[serde(default, rename = "role")] pub roles: Vec<RoleDecl>,
                           #[serde(default, rename = "bucket")] pub buckets: Vec<BucketDecl> }
// UserDecl { name, access_keys: Vec<KeyDecl> (default), policies: BTreeMap<String, String> (default) }; KeyDecl { access_key, secret_key } (Debug redacts);
// RoleDecl { name, trust_policy, description: Option<String>, max_session_duration: Option<u32>, policies (default) };
// BucketDecl { name, versioning: Option<VersioningDecl>, public_access_block: Option<Switch>, policy: Option<String>, cors: Vec<CorsRuleDecl> (default),
//              website: Option<WebsiteDecl> }; VersioningDecl { Enabled, Suspended } and Switch { On, Off } with #[serde(rename_all = "lowercase")];
// CorsRuleDecl { id: Option<String>, allowed_origins, allowed_methods, allowed_headers (default), expose_headers (default), max_age_seconds: Option<i32> };
// WebsiteDecl { index_document: Option<String>, error_document: Option<String>, redirect_all_requests_to: Option<RedirectDecl> };
// RedirectDecl { host_name: String, protocol: Option<String> } — all with deny_unknown_fields
#[derive(Debug, thiserror::Error)]
pub enum BootstrapError {
    #[error("reading bootstrap file {}: {source}", path.display())] Read { path: PathBuf, source: io::Error },
    #[error("bootstrap file {} is larger than {MAX_BOOTSTRAP_BYTES} bytes", path.display())] TooLarge { path: PathBuf },
    #[error("bootstrap file {}: {message}", path.display())] Parse { path: PathBuf, message: String },
    #[error("bootstrap file {}: {entry}: {message}", path.display())] Invalid { path: PathBuf, entry: String, message: String },
    #[error("applying bootstrap file {}: {entry}: {source}", path.display())] Store { path: PathBuf, entry: String, source: StoreError },
    #[error("generating an id for bootstrap: {0}")] Credentials(#[from] CredentialError),
}
impl BootstrapError { pub fn is_invalid_file(&self) -> bool; }                        // Read | TooLarge | Parse | Invalid
#[derive(Clone, Copy, Debug)] pub struct Settings<'a> { pub account_id: &'a str, pub root_access_key: &'a str, pub default_public_access_block: bool }
#[derive(Debug)] pub struct Seeds { pub users: Vec<SeedUser>, pub roles: Vec<SeedRole>, pub buckets: Vec<SeedBucket>,
                                    pub principals: Vec<(String, PrincipalRef)>, pub has_secrets: bool }   // principals: (entry, principal)
#[derive(Debug, Default, PartialEq, Eq)] pub struct Report { pub created: Vec<String>, pub existing: Vec<String> }   // entries, in apply order
pub fn parse(path: &Path, text: &str) -> Result<BootstrapFile, BootstrapError>;      // toml::from_str; the toml message (it names the key and the line)
pub fn seeds(path: &Path, file: BootstrapFile, settings: &Settings<'_>) -> Result<Seeds, BootstrapError>;
pub async fn apply(store: &Store, path: &Path, seeds: Seeds) -> Result<Report, BootstrapError>;
pub async fn run(store: &Store, path: &Path, settings: &Settings<'_>) -> Result<Report, BootstrapError>;
// metadata (len > MAX → TooLarge) → read_to_string → parse → seeds → permission warning → apply
pub(crate) fn readable_by_others(mode: u32) -> bool;                                  // mode & 0o077 != 0
```

`EXAMPLE` = the TOML of "Bootstrap design", kept as `const EXAMPLE: &str` in the unit-test module and, byte for byte, in the README (Task 6).

- [ ] **Step 1: Failing unit tests** in `bootstrap.rs` (`settings()` = account `000000000000` — the account the example's ARN names — root key `rootkey`, default PAB on):

```rust
#[test] fn parses_the_documented_example() { /* 1 user (1 key, 1 policy), 1 role (1 policy, max 3600), 1 bucket (Enabled, Off, policy, 1 cors rule, website) */ }
#[test] fn an_empty_file_is_valid() { /* "" → no users, roles, buckets; seeds → all empty, has_secrets false */ }
#[test] fn unknown_keys_are_rejected() {
    // "[[bukket]]\nname='x'", "[[user]]\nnam='x'", "[[bucket]]\nname='b'\n[[bucket.cors]]\nalowed_origins=['*']\nallowed_methods=['GET']",
    // "[[bucket]]\nname='b'\nencryption='AES256'" → Parse; each message contains the offending key; a TOML syntax error → Parse
}
#[test] fn invalid_entries_name_the_entry() {
    // one file per row of the validation table → Invalid { entry, message } with the entry of "Entries" and the row's message; among them: user "a b";
    // users "Ann" and "ann"; three keys; access_key "ab", "has-dash", "rootkey", one key under two users; secret "short", one with a space;
    // an identity policy with Principal; a bucket policy using aws:MultiFactorAuthAge; a trust policy without Principal; a 10,241-byte identity policy;
    // max_session_duration 3599; bucket "Bad_Name"; a public policy without public_access_block = "off"; cors method "PATCH"; website without index
    // or redirect; website suffix "a/b"
}
#[test] fn the_first_failure_in_file_order_wins() { /* an invalid bucket and an invalid user → the user's entry */ }
#[test] fn policies_are_stored_canonical_and_account_free() {
    // a policy naming arn:aws:iam::000000000000:user/app → the seed's document contains "{account}" and not "000000000000", and equals
    // Policy::parse(..).to_json(ACCOUNT_PLACEHOLDER); principals == [(`bucket "media" policy`, User("app"))]
}
#[test] fn default_public_access_block_follows_the_setting() {
    // absent + default on → Some(ALL); absent + default off → None; "on" → Some(ALL) either way; "off" → None either way
}
#[test] fn secrets_are_not_in_debug_or_errors() {
    // format!("{:?}") of the parsed example, of its Seeds, and Display + Debug of every error of invalid_entries_name_the_entry and of a Store error
    // built for user "app": none contains "change-me-app-secret" or any declared secret
}
#[test] fn readable_by_others_rules() { /* 0o600 false, 0o400 false, 0o640 true, 0o604 true, 0o644 true */ }
```

- [ ] **Step 2: Failing integration tests** (`tests/bootstrap.rs`; a temp `Store`; `boot(text)` = `parse` + `seeds` + `apply`):

```rust
#[tokio::test] async fn apply_creates_everything() {
    // the example → Report.created == [user "app", role "uploader", bucket "media"], existing empty; the store holds: user with its key and policy,
    // role with trust policy and policy, bucket Enabled with policy, no PAB, cors and website documents equal to the validated models' JSON
}
#[tokio::test] async fn apply_twice_is_a_no_op() {
    // second Report: created empty, existing the three; list_users, list_access_keys, list_roles, list_buckets and every document identical to
    // before; the user's unique_id and created unchanged
}
#[tokio::test] async fn runtime_changes_are_never_overwritten() {
    // after the first apply: delete_access_key of the declared key; put_policy read-write with another document; create_access_key of a new key;
    // set_bucket_policy(None); set_bucket_versioning(false); set_bucket_cors of another document; delete_policy of the role's policy.
    // apply again → every one of those states is as the runtime left it
}
#[tokio::test] async fn deleted_entities_are_created_again() { /* delete bucket "media"; apply → created == [bucket "media"], with everything declared */ }
#[tokio::test] async fn missing_principal_writes_nothing() {
    // a bucket policy naming user "ghost", neither declared nor stored → Invalid { entry: bucket "media" policy, message contains "ghost" };
    // list_users and list_buckets are empty. The same file after create_user("ghost") in the store → Ok
}
#[tokio::test] async fn a_declared_principal_counts_before_it_is_stored() { /* the example on an empty store (the role trusts user "app") → Ok */ }
#[tokio::test] async fn a_taken_access_key_fails_naming_the_user() {
    // the store has user bob with key K; a file declaring users alice (no keys) and carol (key K) → Err Store { entry: user "carol", source
    // EntityAlreadyExists }; alice exists, carol does not
}
#[tokio::test] async fn oversized_and_missing_files() {
    // run() on a missing path → Read; on a 1,048,577-byte file → TooLarge; both is_invalid_file()
}
```

- [ ] **Step 3: Run** `cargo test -p mucket --lib bootstrap && cargo test -p mucket --test bootstrap` → FAIL.
- [ ] **Step 4: Implement** the Interfaces block and "Bootstrap design" (Validation, Apply).
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `feat(server): bootstrap file model, validation and create-if-absent apply`.

---

### Task 6: Bootstrap at startup; restart and crash safety

**Files:**
- Create: `crates/mucket/tests/bootstrap_restart.rs`
- Modify: `crates/mucket/src/{config.rs,main.rs}`, `crates/mucket/tests/{common/mod.rs,config_file.rs,shutdown.rs}` (the `Config` literals gain `bootstrap: None`), `conformance/src/lib.rs` (the in-process `Config`), `docker/mucket.toml` (`bootstrap` under "Other keys"), `README.md`
- Test: unit tests in `config.rs`, `main.rs`; `crates/mucket/tests/bootstrap_restart.rs`

**Interfaces:**
- Consumes: `bootstrap::{run, Settings, BootstrapError}` (Task 5); `Server::{bind, store, serve}`; `Config::load`'s `Setting` / `Resolver` pattern; `Mucket`, `client`, `free_addr` (`tests/common/mod.rs`); the `Settings` / `restart` helpers of `tests/multipart_restart.rs`, copied; `aws_sdk_iam` (dev-dependency since Plan 4 T16).
- Produces:

```rust
// config.rs — Config and Sources gain (with Debug and Sources::log entries)
pub bootstrap: Option<PathBuf>,        // MUCKET_BOOTSTRAP / bootstrap; unset or empty = None; the file is not opened by Config::load
// main.rs
fn exit_code(error: &anyhow::Error) -> u8;   // 2 when the root cause downcasts to a BootstrapError with is_invalid_file(), else 1
```

`main.rs::serve`: after `Server::bind(config)` and before the `mucket started` line, when `bootstrap` is set: `bootstrap::run(&server.store(), path, &Settings { .. }).await?` (the error is returned as is, so `exit_code` sees it); `serve_main` exits with `exit_code(&error)`.

Test helpers: `struct Boot { dir: TempDir, file: PathBuf }` with `fn write(&self, toml: &str)` (mode `0600`) and `fn start(&self, name: &str) -> Mucket` (default `fsync`, the default account id, `MUCKET_BOOTSTRAP=<file>`); `fn applied(m: &mut Mucket) -> (usize, usize)` = `created` and `existing` of the `bootstrap applied` log line; `async fn state(m: &Mucket) -> String` = a sorted dump through the S3 and IAM APIs with root credentials: users with creation dates, their access key ids and policy documents, roles with trust and policy documents, buckets with versioning, policy, public-access-block, CORS and website answers.

- [ ] **Step 1: Failing unit tests.** `config.rs` — `bootstrap_setting`: default `None`, source `Default`; env `/etc/mucket/bootstrap.toml` → that, `Env`; file key `bootstrap`; an empty variable falls through to the file. `main.rs` — `exit_codes`: an `anyhow::Error` from each `BootstrapError` variant → 2, 2, 2, 2, 1, 1; from a `ServerError` → 1.
- [ ] **Step 2: Failing process tests** (`bootstrap_restart.rs`; `EXAMPLE` = the documented file, byte for byte):

```rust
#[tokio::test] async fn bootstrap_creates_declared_state_before_serving() {
    // start with EXAMPLE; wait_healthy. With the declared key: PutObject and GetObject in "media" work. As root: GetBucketVersioning Enabled;
    // GetBucketPolicy is the declared policy with the account id; GetPublicAccessBlock → NoSuchPublicAccessBlockConfiguration; an unsigned GET of
    // the object → 200; ListUsers == ["app"]; AssumeRole "uploader" with the declared key works. applied() == (3, 0). stdout + stderr contain
    // neither "change-me-app-secret" nor the root secret; the "bootstrap applied" line precedes the first "request" line
}
async fn bootstrap_is_idempotent_across_restarts(stop: Signal) {
    // before = state(); stop; start; applied() == (0, 3); state() == before; once more → the same
}
#[tokio::test] async fn bootstrap_is_idempotent_after_sigterm() { bootstrap_is_idempotent_across_restarts(Signal::SIGTERM).await }
#[tokio::test] async fn bootstrap_is_idempotent_after_sigkill() { bootstrap_is_idempotent_across_restarts(Signal::SIGKILL).await }
#[tokio::test] async fn runtime_changes_survive_restart_with_the_same_file() {
    // through the APIs: DeleteAccessKey of the declared key; CreateAccessKey (new); PutUserPolicy read-write with another document; DeleteBucketPolicy;
    // PutBucketVersioning Suspended; PutBucketCors of another rule. SIGKILL; start with the same file. The declared key → 403 InvalidAccessKeyId;
    // the new key works; the policy is the runtime one; GetBucketPolicy → NoSuchBucketPolicy; Suspended; the runtime CORS rule; applied() == (0, 3)
}
#[tokio::test] async fn sigkill_during_bootstrap_converges() {
    // BIG = 40 users × 2 keys × 2 policies, 10 roles × 1 policy, 20 buckets each with a policy and versioning "enabled" (70 entities).
    // T = time from spawn to "bootstrap applied" on a fresh data dir. For f in 0.1, 0.2, … 0.9: fresh data dir; spawn; SIGKILL after f × T;
    // start again and wait_healthy: 40 users each with exactly its 2 keys and 2 policies, 10 roles each with its policy, 20 buckets each Enabled
    // and with its policy; no other user, role or bucket; created + existing == 70. At least one f must report existing > 0 and created > 0
    // (otherwise the test fails: no kill landed inside bootstrap)
}
#[tokio::test] async fn invalid_bootstrap_file_exits_2_naming_the_entry() {
    // (a) MUCKET_BOOTSTRAP names a missing file; (b) a file with an unknown key; (c) EXAMPLE with the bucket policy's Action replaced by a condition
    // on aws:MultiFactorAuthAge; (d) a bucket policy naming user "ghost". Each: exit status 2; stderr contains the file path, and for (c) and (d)
    // `bucket "media" policy`; no "listening"-then-"request" traffic is possible (the port refuses or never answers /-/health); afterwards a start
    // without MUCKET_BOOTSTRAP on the same data dir lists no users and no buckets
}
#[tokio::test] async fn bootstrap_file_permissions_warning() {
    // EXAMPLE with mode 0644 → a WARN line "readable by group or others" naming the file; mode 0600 → none; a file without access keys, 0644 → none
}
#[tokio::test] async fn a_volume_meets_another_bootstrap_file() {
    // start with file A (user a; bucket x with policy P1); SIGTERM. Start with file B (user b; bucket x with policy P2 and versioning; bucket y):
    // a still exists; b exists; x has P1 and is unversioned; y exists; applied() == (2, 1). Start without MUCKET_BOOTSTRAP: everything still there
}
#[tokio::test] async fn a_locked_volume_is_not_bootstrapped_twice() {
    // server one runs with EXAMPLE; a second process on the same data dir with a file declaring user "intruder" exits 1 with the in-use message;
    // ListUsers on server one == ["app"]
}
```

- [ ] **Step 3: Run** `cargo test -p mucket --lib bootstrap_setting && cargo test -p mucket --bin mucket exit_codes && cargo test -p mucket --test bootstrap_restart` → FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** → PASS (`bootstrap_restart` 3 times: two tests race a kill); `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README settings table: `MUCKET_BOOTSTRAP` | `bootstrap` | unset | "TOML file declaring users, access keys, roles, policies and buckets to create at startup if they do not exist". A section "Bootstrap file" after "Identities and policies": the example, byte for byte; the three paragraphs of "What create-if-absent means"; the rules in one list (unknown keys, exit 2 naming the entry, nothing written when the file is invalid, the 1 MiB limit, policies go through the same parser as PutBucketPolicy and PutUserPolicy, CORS and website through the validators of their Put operations, no routing rules); the **security note**: the file holds secret keys — mode `0600` owned by the server's user where possible, the server warns otherwise; secrets are stored in `meta.sqlite` as IAM-created keys are. "Docker": `-v "$PWD/bootstrap.toml:/etc/mucket/bootstrap.toml:ro" -e MUCKET_BOOTSTRAP=/etc/mucket/bootstrap.toml`, readable by uid 10001.
- [ ] **Step 7: Commit** `feat(server): MUCKET_BOOTSTRAP applied before serving; restart and crash safety`.

---

### Task 7: Request-body idle timeout

**Files:**
- Create: `crates/mucket/src/idle_body.rs`
- Modify: `crates/mucket/src/{server.rs,lib.rs}`, `crates/mucket/tests/hardening.rs`, `README.md`, `docs/sizing.md`
- Test: unit tests in `idle_body.rs`; `crates/mucket/tests/hardening.rs`

**Interfaces:**
- Consumes: `HttpService::call` and every place it turns `Incoming` into a body for s3s, `PostService` or the IAM/STS route (`Body::from`, `DigestBody::new`); `error_response` (`mucket_s3::http_error`, Plan 5); `begin_upload`, `begin_upload_part`, `read_response`, `has_tmp_data`; "Hardening design".
- Produces:

```rust
// idle_body.rs
pub(crate) const BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
#[derive(Clone, Debug, Default)] pub(crate) struct IdleFlag(Arc<AtomicBool>);
impl IdleFlag { pub(crate) fn timed_out(&self) -> bool; }
pub(crate) struct IdleTimeoutBody<B> { /* inner: B, timeout: Duration, sleep: Option<Pin<Box<tokio::time::Sleep>>>, flag: IdleFlag, done: bool */ }
impl<B> IdleTimeoutBody<B> { pub(crate) fn new(inner: B, timeout: Duration, flag: IdleFlag) -> Self; }
impl<B> http_body::Body for IdleTimeoutBody<B>
where B: http_body::Body<Data = Bytes> + Unpin, B::Error: Into<Box<dyn std::error::Error + Send + Sync>>
{ type Data = Bytes; type Error = Box<dyn std::error::Error + Send + Sync>; /* is_end_stream and size_hint delegate */ }
// server.rs
fn request_timeout() -> HttpResponse;       // 400 RequestTimeout, the message of "Hardening design", Connection: close
impl Server { #[doc(hidden)] pub fn set_body_idle_timeout(&mut self, timeout: Duration); }     // HttpService gains body_idle_timeout
```

`HttpService::call`: every request that is not answered before its body is touched gets `IdleTimeoutBody::new(incoming, self.body_idle_timeout, flag.clone())` as its innermost body; after the handler's response is ready and before the ids are stamped: `if flag.timed_out() { resp = request_timeout(); }`.

- [ ] **Step 1: Failing unit tests** in `idle_body.rs` (`#[tokio::test(start_paused = true)]`; `Scripted` = a test body whose frames become ready at given instants):

```rust
async fn frames_pass_through_unchanged() { /* three frames then end → the same three, then None; flag false; size_hint and is_end_stream as the inner */ }
async fn pending_longer_than_the_timeout_errors_once_and_sets_the_flag() {
    // one frame, then pending forever; timeout 1 s → frame, then after 1 s Some(Err) whose text contains "idle"; flag true; the next poll → None
}
async fn a_frame_before_the_deadline_rearms_the_clock() { /* frames at 0.9 s intervals, timeout 1 s, ten frames → all delivered, flag false */ }
async fn busy_consumer_is_not_a_timeout() {
    // frames always ready; the consumer sleeps 5 s between polls, timeout 1 s → all frames delivered, flag false
}
async fn the_first_frame_is_under_the_clock_too() { /* no frame at all → Err after the timeout */ }
```

- [ ] **Step 2: Failing process tests** (`hardening.rs`; in-process `Server` with `set_body_idle_timeout(300 ms)`; a bucket `b` exists):

```rust
async fn stalled_put_body_times_out() {
    // begin_upload(b, "k", 1 MiB); write 64 KiB; send nothing more → within 3 s a response "HTTP/1.1 400", <Code>RequestTimeout</Code>, the message,
    // "connection: close", x-amz-request-id; the server closes the socket; within 2 s has_tmp_data == false; HeadObject k → 404
}
async fn slow_but_moving_body_is_served() { /* 64 KiB in 16 writes 100 ms apart → 200; GetObject returns the 64 KiB */ }
async fn stalled_part_upload_times_out() { /* begin_upload_part, 64 KiB of 5 MiB, stall → 400 RequestTimeout; ListParts shows no part */ }
async fn stalled_xml_body_times_out() { /* a signed PUT /b?tagging declaring 500 bytes, 100 sent → 400 RequestTimeout; GetBucketTagging unchanged */ }
async fn a_complete_request_on_a_kept_alive_connection_is_not_timed() {
    // PutObject with its whole body, then 600 ms idle on the same connection, then a second PutObject → both 200 (the header timeout governs idle
    // connections, not this one)
}
```

- [ ] **Step 3: Run** `cargo test -p mucket --lib idle_body && cargo test -p mucket --test hardening stalled` → FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS (`shutdown.rs` and `web_restart.rs` slow readers are unaffected: they stall responses, not request bodies). fmt + clippy.
- [ ] **Step 6: Docs.** README, after the header-timeout sentence: "A request whose body stops arriving for 30 seconds is answered `400 RequestTimeout` and its connection is closed; an upload that keeps sending, however slowly, is not limited." `docs/sizing.md`: "A stalled upload holds its connection slot and up to 2 × `socket_buffer` for at most 30 s."
- [ ] **Step 7: Commit** `fix(server): time out request bodies that stop arriving`.

---

### Task 8: Connection budget from the container's memory limit

**Files:**
- Create: `crates/mucket/src/budget.rs`
- Modify: `crates/mucket/src/{config.rs,server.rs,lib.rs}`, `crates/mucket/tests/{common/mod.rs,config_file.rs,shutdown.rs,hardening.rs}`, `conformance/src/lib.rs`, `conformance/design-deviations.toml`, `DEVIATIONS.md`, `docker/mucket.toml`, `README.md`, `docs/{notes.md,sizing.md,benchmarks.md}`
- Test: unit tests in `budget.rs`, `config.rs`; `crates/mucket/tests/hardening.rs`

**Interfaces:**
- Consumes: `SocketBuffers { requested, recv, send }`, `MAX_CONNECTIONS`, `Server::set_max_connections`, the `listening` log line (`server.rs`); `Setting` / `Resolver`; "Hardening design".
- Produces:

```rust
// config.rs
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum MaxConnections { Auto, Fixed(u32) }
pub max_connections: MaxConnections,   // MUCKET_MAX_CONNECTIONS / max_connections; "auto" (default) or 1–65536 (the file also accepts a TOML integer);
                                       // expected text "auto or a whole number from 1 to 65536"
// budget.rs
pub(crate) const DEFAULT_MAX_CONNECTIONS: usize = 1024;
pub(crate) const MIN_AUTO_CONNECTIONS: usize = 32;
pub(crate) fn parse_memory_max(text: &str) -> Option<u64>;                  // trimmed: "max" → None; digits → Some unless ≥ 1 << 60; else None
pub(crate) fn container_memory_limit(read: impl Fn(&Path) -> io::Result<String>) -> Option<u64>;   // the two paths of "Hardening design", in order
pub(crate) fn auto_connections(memory_limit: Option<u64>, applied_rcvbuf: u32, autotuning: bool) -> usize;
pub(crate) fn connection_budget(setting: MaxConnections, memory_limit: Option<u64>, applied_rcvbuf: u32, autotuning: bool) -> (usize, &'static str);
// (budget, "setting" | "auto")
```

`Server::bind` computes the budget once (`container_memory_limit(|p| fs::read_to_string(p))`, `socket_buffers.recv`, `socket_buffers.requested == 0`); the `listening` line gains `max_connections_source` and `memory_limit` (bytes, absent when none); with `Auto`, a memory limit and autotuning: `tracing::warn!(memory_limit, "socket_buffer = 0 leaves kernel autotuning on: connection memory is not bounded by the memory limit")`.

- [ ] **Step 1: Failing unit tests.** `budget.rs`:

```rust
#[test] fn parse_memory_max_table() { /* "max\n" None; "268435456\n" Some; "9223372036854771712" None; "" None; "12x" None */ }
#[test] fn container_memory_limit_prefers_cgroup_v2() { /* v2 readable → its value; v2 missing, v1 "134217728" → that; both missing → None; v2 "max" → None without reading v1 */ }
#[test] fn auto_connections_table() {
    // (Some(256 MiB), 524_288, false) → 256; (Some(128 MiB), 524_288, false) → 128; (Some(1 GiB), 524_288, false) → 1024;
    // (Some(16 MiB), 524_288, false) → 32; (Some(256 MiB), 2_097_152, false) → 64; (None, 524_288, false) → 1024; (Some(256 MiB), 0, true) → 1024
}
#[test] fn a_fixed_setting_wins() { /* Fixed(7) → (7, "setting") whatever the rest; Auto → (auto_connections(..), "auto") */ }
```

`config.rs` — `max_connections_setting`: default `Auto`; `auto`; `7`; file integer `300`; `0`, `65537`, `many` → invalid, naming the variable or key.

- [ ] **Step 2: Failing process test** (`hardening.rs`) — `listening_line_reports_the_budget`: the binary with `MUCKET_MAX_CONNECTIONS=7` logs `max_connections=7` and `max_connections_source="setting"`; without it `max_connections_source="auto"` and a `max_connections` between 32 and 1024. The existing `connections_beyond_the_cap_wait_for_a_free_slot` stays green.
- [ ] **Step 3: Run** `cargo test -p mucket --lib budget && cargo test -p mucket --lib max_connections_setting && cargo test -p mucket --test hardening listening_line` → FAIL.
- [ ] **Step 4: Implement.** `conformance/design-deviations.toml` `[design]` gains `connection-budget = "Mucket serves at most max_connections connections at once, by default derived from the container's memory limit; further connections wait in the accept queue; AWS has no such limit per endpoint"`; regenerate `DEVIATIONS.md`.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README settings table: `MUCKET_MAX_CONNECTIONS` | `max_connections` | `auto` | "Connections served at once on both listeners. `auto`: 1024, or less in a container with a memory limit — half the limit divided by the applied receive buffer (256 at 256 MiB with the default `socket_buffer`), never below 32"; the "Socket buffers" paragraph and "Sizing" replace "at most 1024 connections" by the rule. `docs/notes.md`, entry "Socket receive buffers…": **Status** becomes "bounded in total by the connection budget (Plan 6): connections × applied receive buffer ≤ half the memory limit; send buffers are not counted"; the "Idea (open)" paragraph is removed. `docs/sizing.md` finding 6: one sentence with the rule. `docs/benchmarks.md` "Not measured (after Plan 2)": add "5 MB PUT above 128 in flight with the connection budget — owner check: `PHASES=custom SPECS=256:1 SIZES=5000000 CONCURRENCIES=512 OPS=put MAX_MINUTES=10 scripts/bench.sh`; expected: no OOM kill, 0 errors, `sock` peak ≤ 134 MiB".
- [ ] **Step 7: Commit** `fix(server): derive the connection budget from the container memory limit`.

---

### Task 9: Image — pinned toolchain, smoke with bootstrap and website, CI

**Files:**
- Create: `crates/mucket/tests/packaging.rs`
- Modify: `rust-toolchain.toml`, `Dockerfile`, `.github/workflows/ci.yml`, `scripts/docker-smoke.sh`, `conformance/examples/smoke.rs`, `docker/mucket.toml`, `README.md`
- Test: `crates/mucket/tests/packaging.rs`; `scripts/docker-smoke.sh`

**Interfaces:**
- Consumes: the image (`Dockerfile`), `scripts/docker-build.sh`, the smoke client's `Smoke` struct and subcommand `match`; Tasks 2, 3 and 6.
- Produces:
  - `rust-toolchain.toml`: `channel = "1.100.0"` (components unchanged).
  - `Dockerfile`: `FROM rust:1.100.0-bookworm@sha256:<digest> AS build`, the digest printed by `docker buildx imagetools inspect rust:1.100.0-bookworm --format '{{.Manifest.Digest}}'` (the multi-platform index, so amd64 and arm64 hosts both build).
  - `ci.yml`: every `rustup toolchain install stable …` becomes `rustup toolchain install "$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)" …` with the same flags; the nightly `rustfmt` step is unchanged.
  - Smoke client subcommands: `bootstrap-check BUCKET` (HeadBucket; GetBucketVersioning `Enabled`; GetBucketEncryption `AES256`; GetBucketAcl one `FULL_CONTROL` grant; GetBucketLifecycleConfiguration fails with code `NoSuchLifecycleConfiguration`; put and get of key `bootstrap-probe`; prints `ok bootstrap-check`), `website URL HOST` (one `GET URL` with header `Host: HOST`, expects `200` and the body `smoke-index`; prints `ok website`), `no-pab BUCKET` (CreateBucket; GetPublicAccessBlock fails with code `NoSuchPublicAccessBlockConfiguration`; prints `ok no-pab`), `put-text BUCKET KEY TEXT` (PutObject of the UTF-8 text with `Content-Type: text/html`; prints `ok put-text`). The usage string lists the four.

`scripts/docker-smoke.sh` additions, in this order after the existing "restart keeps data" block and before "credentials from a mounted config file":

1. `== image relaxation`: `smoke a smokekey smokesecret no-pab relaxed`.
2. `== bootstrap`: write `${TMP}/bootstrap.toml` (mode `0644`) — user `smoke-app` with key `SMOKEAPPKEY000000001` / `smoke-app-secret-0001` and policy `all` (`s3:*` on `*`); bucket `smoke-site` with `versioning = "enabled"`, `public_access_block = "off"`, a policy allowing `s3:GetObject` on `arn:aws:s3:::smoke-site/*` to `*`, and `[bucket.website]` `index_document = "index.html"`. `start c --publish 127.0.0.1::9001 --env MUCKET_ROOT_ACCESS_KEY=smokekey --env MUCKET_ROOT_SECRET_KEY=smokesecret --env MUCKET_BOOTSTRAP=/etc/mucket/bootstrap.toml --volume "${TMP}/bootstrap.toml:/etc/mucket/bootstrap.toml:ro"`; `wait_healthy c`; `smoke c SMOKEAPPKEY000000001 smoke-app-secret-0001 bootstrap-check smoke-site`; put `index.html` with body `smoke-index` (`smoke c … put-text smoke-site index.html smoke-index`); `smoke c … website "http://$(docker port "${PREFIX}-c" 9001/tcp | head -n 1)/" smoke-site.s3-website.localhost`.
3. `docker logs` of `c` must contain `bootstrap applied` with `created=2` and the permission warning, and must not contain `smoke-app-secret-0001`.
4. `stop c`; `docker start`; `wait_healthy c`; the newest `bootstrap applied` line has `created=0` and `existing=2`; `bootstrap-check` again; `stop c`.

- [ ] **Step 1: Failing tests** (`packaging.rs`; plain file reads relative to `env!("CARGO_MANIFEST_DIR")`):

```rust
#[test] fn dockerfile_and_toolchain_file_pin_the_same_rust() {
    // rust-toolchain.toml channel matches ^\d+\.\d+\.\d+$; the Dockerfile's first FROM is "rust:<channel>-bookworm@sha256:" + 64 hex + " AS build"
}
#[test] fn ci_installs_the_pinned_toolchain() { /* ci.yml has no "toolchain install stable"; every job that runs cargo (except fmt) reads rust-toolchain.toml */ }
#[test] fn dockerfile_shape() { /* FROM scratch; USER 10001:10001; VOLUME /data; EXPOSE 9000 9001; HEALTHCHECK with "healthcheck"; no ENV MUCKET_ROOT */ }
#[test] fn shipped_config_has_no_credentials_and_no_bootstrap() {
    // docker/mucket.toml parses; none of root_access_key, root_secret_key, bootstrap, max_connections is set; default_public_access_block == "off"
}
```

- [ ] **Step 2: Run** `cargo test -p mucket --test packaging` → FAIL.
- [ ] **Step 3: Implement** the pins, the smoke client subcommands and the script additions; `docker/mucket.toml`'s "Other keys" comment lists `bootstrap` and `max_connections`.
- [ ] **Step 4: Run** `cargo test -p mucket --test packaging` → PASS; `scripts/docker-build.sh && scripts/docker-smoke.sh` → last line `PASS: smoke tests for mucket:dev`; `docker ps -a --filter name=mucket-smoke- --format '{{.Names}}'` and `docker volume ls --filter name=mucket-smoke- --format '{{.Name}}'` print nothing. `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: README.** "Docker": the image is built with the Rust version of `rust-toolchain.toml`, pinned by digest; publish 9001 for websites; the smoke script's list gains "a bootstrap file with a user and a public website bucket, applied once and skipped on restart". "Testing": CI's description gains the pinned toolchain.
- [ ] **Step 6: Commit** `feat(docker): pin the toolchain; smoke the bootstrap file, the website port and the stubs`.

---

### Task 10: Client smokes — `boto3`, `rclone`; owner-run `aws` CLI script

**Files:**
- Create: `scripts/client-smoke.sh`, `scripts/smoke/boto3_smoke.py`, `scripts/aws-cli-smoke.sh`, `docs/client-smoke.md`
- Modify: `.github/workflows/ci.yml`, `README.md`
- Test: `scripts/client-smoke.sh`

**Interfaces:**
- Consumes: the image; `scripts/lib/container.sh`; "Third-party suites design" (Common script rules, Client smokes).
- Produces:
  - `scripts/client-smoke.sh [TAG]` — env `MAX_MINUTES` (default 30), `CLIENTS` (default `"boto3 rclone"`). Last line `PASS: client smoke (boto3 1.44.13, rclone 1.76.0) for <TAG>`.
  - `scripts/smoke/boto3_smoke.py` — reads `SMOKE_ENDPOINT`, `SMOKE_ACCESS_KEY`, `SMOKE_SECRET_KEY`, `SMOKE_REGION`; prints `ok <step>` per step and `PASS boto3 <boto3.__version__>`; any exception → traceback and exit 1. Steps, in order, on a bucket `b3-<8 hex>` it creates and deletes: `create_bucket`; `put_object` 5 KiB and `get_object` (bytes equal; `ChecksumCRC32` present in the put response); `upload_file` of a 12 MiB file with `TransferConfig(multipart_threshold=5 MiB, multipart_chunksize=5 MiB)` then `head_object` (ETag ends `-3`, size) and `download_file` (bytes equal); `list_objects_v2` paginator with `PageSize=2` over 5 keys (sorted, complete) and `list_objects` (v1) the same; `copy_object`; `generate_presigned_url("get_object")` fetched with `urllib.request` (200, bytes); `put_bucket_versioning` Enabled, two puts of one key, `delete_object` → `list_object_versions` shows 2 versions and 1 delete marker; `delete_objects` of everything listed; `get_bucket_encryption` (`AES256`), `get_bucket_acl` (one `FULL_CONTROL` grant), `get_bucket_lifecycle_configuration` raising `ClientError` with code `NoSuchLifecycleConfiguration`, `get_bucket_logging` without `LoggingEnabled`; `iam.create_user`, `create_access_key`, `put_user_policy` (`s3:*`), then an S3 client with that key lists the bucket; `sts.get_caller_identity` with that key (`Arn` ends `:user/<name>`); cleanup of the user, its key and policy, and the bucket.
  - rclone steps (each a `docker run --rm` of the rclone image with the env configuration; `/data` = a generated directory with 20 files of 1–64 KiB whose names include `a b.txt`, `dir/sub/c.txt`, `ünï.txt`, and one 12 MiB file): `mkdir m:rc-<8 hex>`; `copy /data m:<b> --s3-upload-cutoff 5Mi --s3-chunk-size 5Mi`; `check /data m:<b>` (exit 0); `lsf -R --files-only m:<b> | sort` equals the sorted local listing; remove one local file, `sync /data m:<b>`, `lsf` has one line less; `cat m:<b>/a\ b.txt` equals the local bytes (`cmp`); `purge m:<b>`; `lsd m:` does not list `<b>`. The whole sequence runs for `LIST_VERSION=2`, then for `1`. Prints `PASS rclone 1.76.0`.
  - `scripts/aws-cli-smoke.sh ENDPOINT` — owner-run; needs `aws` (v2) on `PATH` and `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` of the root user; sets `AWS_ENDPOINT_URL`, `AWS_DEFAULT_REGION=us-east-1`, `AWS_EC2_METADATA_DISABLED=true` and a temporary `AWS_CONFIG_FILE` with `s3.addressing_style = path`; runs `aws s3 mb`, `cp` (5 KiB and 12 MiB), `ls`, `sync`, `presign` + `curl`, `rm --recursive`, `rb`; `aws s3api put-bucket-versioning`, `get-bucket-encryption`, `get-bucket-acl`, `get-bucket-ownership-controls`; `aws iam create-user`, `create-access-key`, `put-user-policy`, `list-users`, cleanup; `aws sts get-caller-identity`; prints `ok <step>` and `PASS aws-cli <version>`.
  - `docs/client-smoke.md` — what each script does, the pinned versions, how to run them, and for `aws-cli-smoke.sh` the expected output line by line.

- [ ] **Step 1: Write** the two scripts and the Python file as specified; `bash -n scripts/client-smoke.sh scripts/aws-cli-smoke.sh` → no output; `shellcheck` on both if it is on `PATH`.
- [ ] **Step 2: Run red** — `CLIENTS=boto3 scripts/client-smoke.sh no-such-image:tag` → `FAIL:` naming the image, exit 1, and nothing left behind (`docker ps -a --filter name=client-smoke-`, `docker network ls --filter name=client-smoke-` print nothing).
- [ ] **Step 3: Run** `scripts/client-smoke.sh` against the image of Task 9 → last line `PASS: client smoke (boto3 1.44.13, rclone 1.76.0) for mucket:dev`, exit 0, within the time box; nothing left behind. A step that fails because Mucket answers differently from what the client expects is a finding: stop, record the client's error text and the server's `request` log line in `docs/notes.md` under `## Client smoke: <client> <step>`, and fix it in this task only when the fix is in a file this plan already touches and a conformance case can pin it; otherwise remove nothing from the script, leave the task red and report.
- [ ] **Step 4: CI.** Job `docker`, after `scripts/docker-smoke.sh`: `- run: scripts/client-smoke.sh`.
- [ ] **Step 5: README** "Testing": two sentences naming `scripts/client-smoke.sh` (in CI) and `scripts/aws-cli-smoke.sh` (run by hand; expected output in `docs/client-smoke.md`). `cargo test --workspace` → PASS.
- [ ] **Step 6: Commit** `feat(scripts): boto3 and rclone smoke runs; aws CLI smoke script`.

---

### Task 11: Ceph `s3-tests` against a tracked expected-failures list

**Files:**
- Create: `scripts/s3-tests.sh`, `scripts/s3-tests/compare.py`, `conformance/s3-tests-expected-failures.txt`
- Modify: `conformance/src/deviations.rs`, `conformance/tests/coverage.rs`, `DEVIATIONS.md`, `.github/workflows/ci.yml`, `docs/notes.md`, `docs/client-smoke.md`, `README.md`
- Test: `conformance/tests/coverage.rs`; unit test in `deviations.rs`; `compare.py --self-test`; `scripts/s3-tests.sh`

**Interfaces:**
- Consumes: the image; the bootstrap file (Tasks 5–6); "Third-party suites design" (all of it).
- Produces:
  - `scripts/s3-tests.sh [TAG]` — env `S3TESTS_REF`, `MAX_MINUTES` (default 30), `UPDATE=1` (rewrite the list with `compare.py --update`), `S3TESTS_KEEP=1` (leave the server container for inspection; printed name). Output directory `dist/s3-tests/<UTC>/` with `junit.xml`, `pytest.log`, `pip-freeze.txt`, `server.log`, `s3tests.conf` (secrets are the fixed test values above), `summary.txt`. Last line `PASS: s3-tests <ref7>: <p> passed, <f> failed as expected, <s> skipped`, or `FAIL: <n> unexpected failures, <m> unexpected passes`, or `INCOMPLETE: time box of <N> minutes reached after <k> tests`.
  - `scripts/s3-tests/compare.py` as in the design section, plus `--self-test` (embedded JUnit and list fixtures: all-expected → 0; one new failure → 1 and its id printed; one listed test passing → 1; listed test absent with `--interrupted` → 2; an `<error>` element counts as a failure; a `<skipped>` test is neither).
  - `deviations.rs`: `pub fn s3_tests_section(expected_failures: &str) -> String;` — `"\n## Secondary signal: Ceph s3-tests\n\n- Suite: ceph/s3-tests at `{first 7 hex of the ref}`, `test_s3.py` and `test_headers.py`, AWS-compatible markers\n- Expected failures: {n}\n- By reason: {tag family} {count}, …\n"` (families `acl`, `bug`, `deviation`, `multi-account`, `not-implemented`, `rgw-specific`, `sigv2`, sorted, zero counts omitted); `current()` appends it.
  - `ci.yml`: `on:` gains `workflow_dispatch:`; a job `s3-tests` with `if: github.event_name == 'workflow_dispatch'`, `timeout-minutes: 45`: checkout, pinned toolchain, `scripts/docker-build.sh`, `scripts/s3-tests.sh`, upload `dist/s3-tests` (`if: always()`).

- [ ] **Step 1: Failing tests.** `deviations.rs` — `s3_tests_section_counts_by_reason` (a five-line fixture → the exact section). `coverage.rs`:

```rust
#[test] fn s3_tests_expected_failures_file_is_well_formed() {
    // line 1 == "# s3-tests <40 hex>" and that ref is the default of S3TESTS_REF in scripts/s3-tests.sh (include_str! and a line match);
    // line 2 starts "# markers: " and equals the MARKERS assignment of the script; every other line matches
    // ^s3tests/functional/test_(s3|headers)\.py::[A-Za-z0-9_]+(\[.+\])?  # (acl|multi-account|sigv2|rgw-specific|not-implemented:[a-z-]+|deviation:[a-z0-9-]+|bug:[a-z0-9-]+)$;
    // lines are sorted and unique; every deviation:<id> is in deviation_index or the design ids; every bug:<anchor> has a line
    // "## s3-tests: <anchor>" in docs/notes.md
}
```

- [ ] **Step 2: Run** `cargo test -p conformance --test coverage s3_tests && cargo test -p conformance --lib s3_tests_section` → FAIL (no file).
- [ ] **Step 3: Write** the script and `compare.py`; `bash -n`; `python3 -I scripts/s3-tests/compare.py --self-test` if `python3` is on `PATH` (the script also runs the self-test inside the runner container before the suite).
- [ ] **Step 4: First run** — `UPDATE=1 scripts/s3-tests.sh`. If it ends `INCOMPLETE`, do not raise the box: append to `MARKERS` the deselection that removes the slowest group shown by `pytest.log` (`--durations` is not needed: the log has per-test times with `-rA`), note it in the list's header comment (a third `#` line `# deselected for time: <expr>`), and run again. At most three full runs in this task.
- [ ] **Step 5: Triage.** Replace every `# TODO` by a tag, reading the failure in `junit.xml`: a test that calls `put_bucket_acl`, `put_object_acl` or passes `ACL=` / grant arguments → `acl`; one that expects the alt or tenant client to be refused or to own something → `multi-account`; one that uses `get_v2_client` → `sigv2`; one that fails on a `501` → `not-implemented:<feature>`; one whose failure is a listed deviation → `deviation:<id>`; one that asserts RGW's own answer where AWS documents another → `rgw-specific`; anything else is a suspected defect → `bug:<anchor>` with a `docs/notes.md` entry `## s3-tests: <anchor>` holding the test id, the request, what Mucket answered, what the test expected and what AWS documents. **No production code changes in this task.**
- [ ] **Step 6: Confirm** — `scripts/s3-tests.sh` → `PASS: …`, exit 0, nothing left behind (`docker ps -a --filter name=s3-tests-`, networks, volumes). Regenerate `DEVIATIONS.md`. `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 7: Docs.** `docs/client-smoke.md` gains a section "Ceph s3-tests": the pinned commit and why (the standalone repository is frozen), the selection, the tags, how to re-run, how to update the list (`UPDATE=1`, then tag), that the alt and tenant users are IAM users of the one account. README "Testing": one sentence. The task's report to the owner lists every `bug:` entry.
- [ ] **Step 8: Commit** `test(s3-tests): run Ceph s3-tests against a tracked expected-failures list`.

---

### Task 12: AWS verification runbook and cleanup tool

**Files:**
- Create: `docs/aws-verification.md`, `scripts/aws-verify.sh`, `conformance/src/sweep.rs`, `conformance/examples/aws_sweep.rs`
- Modify: `conformance/src/lib.rs` (`pub mod sweep;`), `conformance/tests/coverage.rs`, `README.md`
- Test: unit tests in `sweep.rs`; `conformance/tests/coverage.rs`

**Interfaces:**
- Consumes: `Target::{aws, destroy_bucket, destroy_user, destroy_role}`, `random_bucket_name` (`mucket-` + 20 hex), the user and role name shapes of Plan 4 (`mucket-u-` / `mucket-r-` + 12 hex); every `CONFORMANCE_*` variable the harness reads.
- Produces:

```rust
// conformance/src/sweep.rs
pub fn is_test_bucket(name: &str) -> bool;      // exactly "mucket-" + 20 chars of [0-9a-f]
pub fn is_test_user(name: &str) -> bool;        // exactly "mucket-u-" + 12 chars of [0-9a-f]
pub fn is_test_role(name: &str) -> bool;        // exactly "mucket-r-" + 12 chars of [0-9a-f]
pub fn old_enough(created: SystemTime, now: SystemTime, min_age: Duration) -> bool;
```

`examples/aws_sweep.rs`: refuses to start unless `CONFORMANCE_TARGET=aws`; lists buckets, IAM users and roles; prints every one that matches a predicate and is older than `--min-age` (default `1h`, so a running suite is never swept); with `--delete` removes them through `Target::destroy_*`; without it prints `dry run: <n> resources would be deleted`. `scripts/aws-verify.sh` (owner-run): refuses unless `CONFORMANCE_TARGET=aws`, `AWS_REGION` is set and its first argument is `--i-accept-the-cost`; prints the caller identity line the harness would use (account id only); runs `timeout $((MAX_MINUTES * 60)) cargo test -p conformance --no-fail-fast -- --test-threads 4` with the test binaries in the order `objects get_semantics list_v2 list_v1 multipart multipart_checksums copy checksums conditional_writes tagging versioning list_versions delete_objects attributes storage_class buckets auth` and then every other file under `conformance/tests/` alphabetically (one `--test` per binary, so the box cuts the least valuable last), `tee` into `dist/aws-verify/<UTC>.log`; then prints three lists from the log — passed, failed, not run — and the names of the cases whose test function mentions `is_aws` (for manual review); then runs `aws_sweep` as a dry run.

`docs/aws-verification.md`, sections in this order:

1. **What this is** — spec §12; no case is trusted before it has passed here; this plan made no AWS call.
2. **Account** — a sandbox account. Two hard requirements with the cases that stay unverified without them: (a) long-term access keys of an IAM *user* — `GetSessionToken` cannot be called with a role or SSO session (research 27), which leaves `sts.rs` session cases unverified; (b) account-level Block Public Access with `BlockPublicPolicy` and `RestrictPublicBuckets` **off** (or absent) — otherwise `anonymous.rs`, `website.rs` and the public-policy cases of `bucket_policy.rs` and `post_object.rs` cannot pass. An organization SCP that denies `s3:PutBucketPublicAccessBlock` or `s3:PutBucketPolicy` has the same effect.
3. **Permissions** — one fenced `json` block, the complete identity policy: statement 1 `s3:*` on `arn:aws:s3:::mucket-*` and `arn:aws:s3:::mucket-*/*`; statement 2 `s3:ListAllMyBuckets` on `*`; statement 3 the nineteen IAM actions of spec §8 on `arn:aws:iam::*:user/mucket-u-*` and `arn:aws:iam::*:role/mucket-r-*`; statement 4 `iam:ListUsers`, `iam:ListRoles`, `sts:GetCallerIdentity`, `sts:GetSessionToken` on `*`; statement 5 `sts:AssumeRole` on `arn:aws:iam::*:role/mucket-r-*`. Below it: what S3-only credentials leave unverified (spec §12).
4. **Environment** — a table of every variable: `CONFORMANCE_TARGET=aws`; `AWS_REGION` (recommended `us-east-1`: the suite's location and website-host expectations were written for it; any region works); `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` or `AWS_PROFILE`; `CONFORMANCE_SLOW=1` (adds the expiry cases: one 15-minute sleep — run it as a second invocation so the 30-minute box holds); `CONFORMANCE_WEBSITE_SUFFIX`; `MAX_MINUTES`.
5. **Run** — `CONFORMANCE_TARGET=aws AWS_REGION=us-east-1 scripts/aws-verify.sh --i-accept-the-cost`; the 30-minute box and the order; a second run continues with `-- --skip` of what passed (the script prints the command).
6. **Cost** — an estimate with its arithmetic: number of cases (from `DEVIATIONS.md`) × about 30 requests ≈ 10⁴ requests (≈ 0.05 USD at 0.005 USD per 1,000 PUT-class requests); storage: the largest case writes tens of MiB for minutes (< 0.01 USD); transfer out < 1 GiB (< 0.10 USD); IAM and STS are free. Expected total: under 1 USD per full run. The only open-ended cost is leaked buckets.
7. **Cleanup** — every test destroys its bucket, users and roles before asserting; a panic before that leaks; `cargo run -p conformance --example aws_sweep` (dry run) and `-- --delete`; it touches only names of the three exact shapes, older than one hour.
8. **After the run (Plan 7)** — a case flips to `verified = true` only when it ran its assertions on AWS and passed: not a Mucket-only case, not a case that returned early on AWS (the script lists the candidates to check); a failing case is a wrong expectation or a wrong server — fix both, in that order; `DEVIATIONS.md` is regenerated and its counts move; `no_case_is_marked_verified_yet` is replaced by a test tied to a committed record of the run.

- [ ] **Step 1: Failing unit tests** in `sweep.rs` — `name_shapes`: `mucket-` + 20 hex true; 19 or 21 chars, an uppercase hex digit, `mucket-prod`, `my-mucket-0123…` false; the same for users and roles (12 hex); `mucket-u-…` is not a bucket and not a role. `age_gate`: created 59 minutes ago with one hour → false; 61 minutes → true; a creation time in the future → false.
- [ ] **Step 2: Failing coverage tests** (`coverage.rs`):

```rust
#[test] fn runbook_documents_every_conformance_variable() {
    // every distinct CONFORMANCE_[A-Z_]+ in conformance/src/*.rs and conformance/tests/*.rs (read with std::fs from CARGO_MANIFEST_DIR) appears in
    // docs/aws-verification.md
}
#[test] fn runbook_policy_is_json_and_scoped() {
    // the first ```json block parses with serde_json; every statement is Allow; a statement with Resource "*" has only actions from
    // {s3:ListAllMyBuckets, iam:ListUsers, iam:ListRoles, sts:GetCallerIdentity, sts:GetSessionToken}; every other Resource starts with
    // "arn:aws:s3:::mucket-", "arn:aws:iam::*:user/mucket-u-" or "arn:aws:iam::*:role/mucket-r-"; the nineteen IAM actions of spec §8 are all present
}
```

- [ ] **Step 3: Run** `cargo test -p conformance --lib sweep && cargo test -p conformance --test coverage runbook` → FAIL.
- [ ] **Step 4: Implement**; write the runbook and the script; `bash -n scripts/aws-verify.sh`. Neither the script nor the example is run.
- [ ] **Step 5: Run** → PASS; `cargo build -p conformance --examples` → builds; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: README** "Testing": the AWS paragraph points to `docs/aws-verification.md` instead of giving a bare command.
- [ ] **Step 7: Commit** `docs: AWS verification runbook; test-resource sweeper`.

---

### Task 13: Operation table, logs, README, spec

**Files:**
- Create: `conformance/src/op_requests.rs`, `conformance/tests/op_table.rs`, `crates/mucket/tests/logs.rs`
- Modify: `crates/mucket-s3/src/op_table.rs`, `conformance/src/lib.rs` (`pub mod op_requests;`), `conformance/cases.toml`, `DEVIATIONS.md`, `README.md`, `docs/{notes.md,sizing.md}`, `docs/superpowers/specs/2026-11-27-mucket-design.md`
- Test: `crates/mucket-s3/src/op_table.rs`, `conformance/tests/{op_table.rs,coverage.rs}`, `crates/mucket/tests/logs.rs`

**Interfaces:**
- Consumes: `OP_TABLE`, `support`, `Support`; `RawClient`; `Mucket` (`tests/common/mod.rs`); everything Tasks 1–12 shipped; s3s's router `~/.cargo/registry/src/*/s3s-0.17.0/src/ops/generated/router.rs`.
- Produces:

```rust
// conformance/src/op_requests.rs
pub struct OpRequest { pub op: &'static str, pub method: &'static str, pub target: &'static str, pub headers: &'static [(&'static str, &'static str)] }
pub const OP_REQUESTS: &[OpRequest];     // sorted by op; target uses {b} (an existing bucket) and {k} (an existing key), e.g. "/{b}?lifecycle", "/{b}/{k}?acl"
pub const UNROUTABLE: &[(&str, &str)];   // (op, reason): operations s3s's router cannot reach from an HTTP request Mucket's listener accepts
```

Each `OP_REQUESTS` row is the smallest request s3s's router resolves to that operation: the method and path kind of its `resolve_*` function, the query key the router tests for it (with a dummy value `x` where the router requires one, e.g. `?analytics&id=x`, `?uploadId=x`, `?partNumber=1&uploadId=x`), and the headers it tests (`x-amz-copy-source: /{b}/{k}` for the two copy operations). No body. An operation the router can only reach with a body it parses first, or cannot reach at all (`PostObject` is answered by `PostService`; `WriteGetObjectResponse`; `ListDirectoryBuckets` if the router never yields it), goes to `UNROUTABLE` with the reason in one sentence.

- [ ] **Step 1: Failing unit test** in `op_table.rs`, next to `plan_five_surface`:

```rust
#[test]
fn plan_six_surface() {
    for op in ["DeleteBucketEncryption", "GetBucketEncryption", "PutBucketEncryption"] {
        assert_eq!(support(op), Some(Support::Implemented), "{op}");
    }
    for op in ["GetBucketAccelerateConfiguration", "GetBucketAcl", "GetBucketLifecycleConfiguration", "GetBucketLogging",
               "GetBucketNotificationConfiguration", "GetBucketOwnershipControls", "GetBucketReplication", "GetBucketRequestPayment",
               "GetObjectAcl", "GetObjectLockConfiguration"] {
        assert_eq!(support(op), Some(Support::Stubbed), "{op}");
    }
    for op in ["PutBucketAcl", "PutObjectAcl", "PutBucketOwnershipControls", "DeleteBucketOwnershipControls", "PutBucketLifecycleConfiguration",
               "DeleteBucketLifecycle", "PutBucketReplication", "PutObjectLockConfiguration", "PutBucketNotificationConfiguration", "PutBucketLogging",
               "PutBucketAccelerateConfiguration", "PutBucketRequestPayment", "RestoreObject", "SelectObjectContent", "ListBucketInventoryConfigurations"] {
        assert_eq!(support(op), Some(Support::NotImplemented), "{op}");
    }
}
```

- [ ] **Step 2: Failing conformance tests** (`op_table.rs`):

```rust
#[test] fn every_operation_has_a_request() {
    // the op names of OP_REQUESTS ∪ UNROUTABLE == the op names of OP_TABLE, with no op in both; OP_REQUESTS is sorted; every UNROUTABLE op is
    // NotImplemented or PostObject
}
#[tokio::test] async fn every_operation_answers_what_the_table_says() {   // case operation_table_matches_the_server, ops [], Mucket only,
    // deviation unsupported-operations. A fresh bucket with one object; for each OP_REQUESTS row a signed raw request with the row's headers:
    // NotImplemented → status 501 and error code "NotImplemented"; Implemented or Stubbed → status != 501 and error code != "NotImplemented".
    // The bucket and object are recreated when a row deleted them (DeleteBucket, DeleteObject rows run last). Failures are collected and reported
    // together, one line per operation
}
#[tokio::test] async fn unsigned_requests_never_reveal_the_table() {       // same case
    // every row unsigned → 403 AccessDenied (or the operation's anonymous answer when a public policy is absent: always 403 here), never 501
}
```

- [ ] **Step 3: Failing process tests** (`logs.rs`; the binary with `MUCKET_LOG_FORMAT=json`, stdout captured):

```rust
#[tokio::test] async fn json_logs_are_json_and_carry_request_ids() {
    // a GET of a missing bucket → 404 with x-amz-request-id R and <RequestId>R</RequestId>. Every non-empty stdout line parses as a JSON object
    // with "timestamp", "level" and "fields"; exactly one line has fields.message == "request" and fields.request_id == R, with status 404 and
    // a path without a query string; the "configuration loaded" line is JSON too and contains no credential value
}
#[tokio::test] async fn text_logs_carry_request_ids() { /* MUCKET_LOG_FORMAT=text: the "request" line contains request_id=R */ }
#[tokio::test] async fn missing_blob_is_internal_error_with_a_logged_request_id() {
    // PutObject k; remove every regular file under <data dir>/blobs; GetObject k → 500 InternalError with request id R; a log line with level
    // ERROR mentions the missing blob inside the request span of R (its span's request_id == R); HeadBucket afterwards → 200 (the server lives)
}
```

- [ ] **Step 4: Run** `cargo test -p mucket-s3 --lib op_table && cargo test -p conformance --test op_table && cargo test -p mucket --test logs` → `plan_six_surface` passes if Tasks 2–3 flipped everything (a failure is a missed flip, fixed here); the others FAIL until the table and helpers exist. A failure of `every_operation_answers_what_the_table_says` after that is a defect of the table or of an earlier task, fixed in this task's commit.
- [ ] **Step 5: Implement** `op_requests.rs`; add the case; regenerate `DEVIATIONS.md`.
- [ ] **Step 6: Sweep.** `grep -rn "readme_lists_every_deviation\|every_implemented_operation_has_a_case" crates/ conformance/ docs/superpowers/plans/2026-11-27-mucket-06-remaining.md` → only this plan's text. `grep -n "^- \`" README.md` → no deviation line. `grep -rn "toolchain install stable" .github/` → nothing. `grep -rn -i "secret" crates/mucket/src/bootstrap.rs | grep -i "tracing::\|info!\|warn!\|error!\|debug!"` → nothing. `grep -rn "MAX_CONNECTIONS" crates/mucket/src` → only `budget.rs` and its uses. `grep -rn "?lifecycle" conformance/tests/auth.rs` → nothing. Every script under `scripts/` that starts a container has an `EXIT` trap.
- [ ] **Step 7: README.** Settings table has `MUCKET_BOOTSTRAP` and `MUCKET_MAX_CONNECTIONS` and every variable of spec §11; the sections of Tasks 6–12 read in this order: Running → Identities and policies → Bootstrap file → Browser-facing features → Docker → Sizing → Performance → Testing (unit and conformance; `DEVIATIONS.md`; client smokes; s3-tests; AWS verification) → Design. `docs/notes.md`: a top paragraph "Parked before the AWS verification" naming the five items of "Not done before Plan 7" that are performance work, each with its reason in one sentence and its revisit trigger.
- [ ] **Step 8: Spec touch-ups** (`docs/superpowers/specs/2026-11-27-mucket-design.md`). §5 "Default encryption": after "`PutBucketEncryption` accepts only the `AES256` rule" add "(with `BucketKeyEnabled`, which is stored and returned, and the SSE-C block, which is always on); `DeleteBucketEncryption` resets it". §5 "Stubbed": replace the last sentence of the third bullet by "The answers are in `DEVIATIONS.md`'s source, plan 6: three are `404` with the error code S3 uses (`NoSuchLifecycleConfiguration`, `ReplicationConfigurationNotFoundError`, `ObjectLockConfigurationNotFoundError`), four are an empty document or the default value. Each stub is authorized by its own IAM action." §7, the bootstrap sentence: append "It is decided per user, role and bucket: one that exists is never looked into, one that is missing is created with everything declared for it in one transaction, before the listeners serve." §11 table: `MUCKET_BOOTSTRAP` meaning becomes "Path of a TOML file declaring users, access keys, roles, policies and buckets (with versioning, policy, public access block, CORS, website) created at startup if absent; an invalid file is a startup error (exit 2) and nothing is written"; add the row `MUCKET_MAX_CONNECTIONS` | `auto` | "Connections served at once; `auto` = 1024, or half the container memory limit divided by the applied receive buffer (minimum 32)". §11 after "Failures": "A request body that stops arriving for 30 s is answered `400 RequestTimeout`." §11 image bullet: "built with the Rust version pinned in `rust-toolchain.toml`, base image by digest". §12 "Operation table": append "(`conformance/tests/op_table.rs` sends one request per operation)". §12 "Deviations": append "Differences no test can show (single account, no throttling) and the image's relaxations come from `conformance/design-deviations.toml`." §12 "Secondary signals": replace by "Ceph `s3-tests` (pinned commit, AWS-compatible markers) against `conformance/s3-tests-expected-failures.txt`, run on request; `boto3` and `rclone` smoke runs in CI; an `aws` CLI smoke script run by hand." §12 known deviations: add "11. PutBucketEncryption accepts only SSE-S3." and "12. Connections beyond a memory-derived budget wait." and map them in `conformance/design-deviations.toml` (`11 = ["bucket-encryption-sse-s3-only"]`, `12 = ["connection-budget"]`). §13 item 6: "Docker image, bootstrap file, generated `DEVIATIONS.md`, Ceph `s3-tests`, default encryption and stubs, client smokes, AWS runbook." §14: the bootstrap line becomes "Bootstrap file format: TOML (decided in plan 6)."
- [ ] **Step 9: Run** `cargo test --workspace` → PASS (`deviations_md_is_current`, `every_spec_deviation_is_listed` with items 11 and 12, `every_supported_operation_has_a_case`, `every_supported_op_has_an_action`, `no_case_is_marked_verified_yet`, `readme_points_to_deviations_md`, `runbook_documents_every_conformance_variable`, `s3_tests_expected_failures_file_is_well_formed`). fmt + clippy. `scripts/docker-smoke.sh` and `scripts/client-smoke.sh` once more against a fresh `scripts/docker-build.sh` → both `PASS`.
- [ ] **Step 10: Commit** `docs: plan 6 surface; every operation probed; log format pinned`.
