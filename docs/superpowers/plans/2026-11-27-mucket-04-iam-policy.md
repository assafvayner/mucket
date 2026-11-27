# Mucket Plan 4 — IAM, STS, policy engine, bucket policy, Block Public Access

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build step 4 of spec §13: identities (root, users, roles, STS sessions) stored in SQLite, the IAM and STS query-protocol subsets, a policy engine that decides every S3 request (identity policy, session policy, bucket policy, anonymous), the bucket policy and Block Public Access operations, session-token validation including presigned URLs signed with temporary credentials, and the real `x-amz-expected-bucket-owner` check — every authorization outcome pinned by a conformance case, every policy feature either fully evaluated or rejected when written.

**Architecture:** A new crate `mucket-iam` holds everything that is not S3-shaped: the policy model with a strict parser (unsupported → error), the evaluator, the "is this policy public" rule, credential generation, `Identities` (the `S3Auth` implementation and the session-token check that turns a verified signature into a `Caller`), and the IAM/STS handlers behind one `S3Route`. `mucket-store` gains six identity tables and two `buckets` columns. `mucket-s3`'s `Access` is rewritten: authenticate → `501` for unimplemented operations → bucket lookup → expected-owner check → body cap → policy decision, leaving an `Authz` handle in the request extensions for the checks that need the parsed input (DeleteObjects per key, copy source, 404-vs-403). IAM and STS requests are recognised by the service name in the SigV4 credential scope; `mucket`'s HTTP layer hashes their small form body so s3s can verify the signature, and rewrites s3s's S3-style errors into the query-protocol envelope.

**Tech Stack:** as Plan 3, plus in `mucket-iam`: `s3s`, `mucket-store`, `serde_json` (workspace), `quick-xml = "0.42"` and `serde_urlencoded = "0.7"` (versions `mucket` already uses), `subtle = "2"` (lock: 2.6.1), `ipnet = "2"` (lock: 2.12.2), `rand`, `base64`, `http`, `async-trait`, `thiserror`, `tracing` (workspace). Dependencies of `conformance` (its library is the harness) and dev-dependencies of `mucket`: `aws-sdk-iam = { version = "1", features = ["behavior-version-latest"] }` pinned with `cargo update -p aws-sdk-iam --precise 1.136.0` (in the local registry cache; its minimums — `aws-smithy-runtime` 1.16.3, `aws-smithy-runtime-api` 1.21.0, `aws-runtime` 1.10.4, `aws-smithy-query` 0.64.0 — are all satisfied by `Cargo.lock`, which has `aws-sdk-s3` 1.161.0) and `aws-sdk-sts = { version = "1", features = ["behavior-version-latest"] }` (already locked at 1.128.0 through `aws-config`). No other lock entry may change.

**Spec:** `docs/superpowers/specs/2026-11-27-mucket-design.md` — read §5 (Policy, Block Public Access), §6, §7 (identity tables; restart and volume attach), **§8 in full**, §11, §12 first. This plan implements §13 step 4. Plan 3 (`docs/superpowers/plans/2026-11-27-mucket-03-versioning.md`) shows the conventions; this plan assumes Plan 3 is complete and takes what its tasks "Produce" as given (`crate::versions::selector`, `VersionSelector::is_explicit`, `Bucket.versioning`, `Store::delete_objects(&Bucket, Vec<(String, VersionSelector)>)`, `CopySourceObject { bucket, version, reader, version_id, explicit }`, `copy_source_location(&CopySource) -> S3Result<(&str, &str, Option<&str>)>`). The code is the truth where they differ.

**Later plans (not in scope):** 5 CORS/POST/website — POST Object is authorized as `s3:PutObject` through `Authz::require` (Task 9), the website listener evaluates as `Caller::Anonymous` through `mucket_iam::authorize` (Task 2) · 6 Docker/bootstrap/`DEVIATIONS.md`/Ceph — the bootstrap file creates users, keys, roles and policies through the `Store` methods of Task 3 and `mucket_iam::credentials`; an `aws` CLI smoke of `aws iam` / `aws sts` belongs to its smoke script · 7 AWS verification. Hardening left for later: a read timeout on streamed object bodies after authentication (slow-body DoS; it needs the benchmark harness, which this plan may not run), a parsed-policy cache (see "Cost"). Never in scope: groups, managed policies, permission boundaries, MFA, federation and web-identity flows, cross-account access, ACL writes, `UpdateAccessKey`/`UpdateAssumeRolePolicy`/tags on IAM entities.

## Global Constraints

- Real AWS S3 behavior is ground truth; never copy MinIO behavior.
- Never accept-and-ignore: an input that is not implemented answers `501 NotImplemented` through `crate::unsupported` (`reject(present, header)`) or the `OP_TABLE` gate in `access.rs`. Implementing a feature removes its `501`, edits its `*-unsupported*` deviation sentence in `conformance/cases.toml` (**every** occurrence — a sentence is repeated on each case that carries it) **and** the identical line in `README.md` in the same commit (`readme_lists_every_deviation` in `conformance/tests/coverage.rs` compares `- \`id\`: sentence\n` byte for byte).
- Every behavior is pinned by a case in `conformance/cases.toml` (`ops = [...]`, `verified = false`) with a test in `conformance/tests/` that runs against in-process Mucket and, unchanged, against AWS (`CONFORMANCE_TARGET=aws`). A known difference from S3: an AWS-only case (`if !t.is_aws { return; }`) asserting S3's behavior + a `<name>_current_behavior` case (`if t.is_aws { return; }`) asserting Mucket's, both carrying the same `deviation = "id: sentence"`. A Mucket-only `501` case carries a deviation too. IAM and STS actions are not S3 operations: their cases list in `ops` only the S3 operations they call (possibly `ops = []`).
- Every op flipped to `Support::Implemented` in `crates/mucket-s3/src/op_table.rs` appears in some case's `ops` (`every_implemented_operation_has_a_case`), has a row in `ACTIONS` (`crates/mucket-s3/src/actions.rs`, test `every_supported_op_has_an_action`, from Task 6 on) and is added to the README "Status" list (alphabetical) in the commit that flips it; Task 17 adds the `plan_four_surface` unit test naming all seven.
- Schema: `FORMAT_VERSION` stays `1` (pre-release; spec §7 "Format stability"). Edit `SCHEMA` in `crates/mucket-store/src/schema.rs` in place; the schema-id guard (`PRAGMA application_id`) makes a data dir created by an older build refuse to start with `StoreError::StaleSchema` instead of failing at the first query.
- **Shared sections.** Tasks cite "Authorization design" (request flow, decision table, conditions, supported policy language, public rule, IAM/STS wire) and the "Operation → action" table of this plan by name; an implementer is handed those two sections together with the task and these constraints. Where a task and a section disagree, the section wins.
- **Default deny.** Authorization fails closed: an operation without an `ACTIONS` row, a missing `Authz` extension, a stored policy that does not parse, a store error while loading an identity or a bucket, an unknown `Caller` state → the request is refused (`AccessDenied` or `InternalError`), never served. `Decision::Allow` is produced in exactly one function (`mucket_iam::authorize`, plus `may_assume` for AssumeRole).
- **Nothing unsupported is stored.** A policy document reaches SQLite only as the output of `Policy::to_json` on a `Policy` that `Policy::parse` accepted; `parse` rejects every element, operator, key, variable and principal form outside "Policy language (supported subset)". Stored documents carry `{account}` where the account id stood (Decision 3), never an account id.
- **Secrets.** Secret keys and session tokens come from `rand::rngs::OsRng` (`mucket_iam::credentials`), never from `rand::rng()`. Secret keys are stored in plaintext in `meta.sqlite` (SigV4 needs them); session tokens are stored only as SHA-256. Root credentials are never written to the data dir. No secret key, session token, `Authorization` header or query string is logged or put in an error message; types that hold one implement `Debug` by hand with `<redacted>`. Session tokens are compared with `subtle::ConstantTimeEq`.
- Memory: no code path buffers a whole object or a whole part; bodies stream through `BlobWriter` and 64 KiB read chunks. XML and JSON request bodies are bounded by `S3Config::xml_max_body_size` (20 MiB) and, per operation, by `body_cap` (Task 9); IAM/STS form bodies by `QUERY_BODY_LIMIT` (40 KiB, read before authentication with a 10 s timeout — Task 11). A listing page holds at most 1000 entries. Container target 256 MiB (`docs/sizing.md`).
- S3 and IAM limits (verbatim): bucket policy ≤ 20 KB (20,480 bytes); user, role and policy names 1–64 / 1–64 / 1–128 characters of `[A-Za-z0-9_+=,.@-]`; `RoleSessionName` 2–64 of the same set; AssumeRole `DurationSeconds` 900–43,200 and ≤ the role's `MaxSessionDuration` (3,600–43,200, default 3,600), default 3,600; GetSessionToken `DurationSeconds` 900–129,600, default 43,200; session policy ≤ 2,048 characters; ≤ 2 access keys per user; presigned `X-Amz-Expires` ≤ 604,800 s (s3s `presigned_url_max_expires_secs`); the Plan 3 limits (key ≤ 1024 bytes, 1000 keys per DeleteObjects, …) are unchanged.
- Test buckets come from `Target::fresh_bucket()` and are removed with `destroy_bucket` at the end of the test, before assertions; test users and roles come from `Target::fresh_user()` / `fresh_role()` (names `mucket-u-` / `mucket-r-` + 12 hex chars) and are removed with `destroy_user` / `destroy_role` the same way. A call that depends on an IAM or policy change made in the same test goes through `Target::eventually` (one attempt on Mucket, retries on AWS).
- After every task: `cargo +nightly fmt --all`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` clean. Do not run `scripts/bench.sh`, `scripts/spec-probe.sh` or Docker.
- Imports at top of file; no comments restating code; `tracing` with structured fields; `thiserror` in libraries.
- Commit messages follow `git log`: `feat(iam): …`, `feat(store): …`, `feat(s3): …`, `feat(server): …`, `test(conformance): …`, `docs: …`.
- TDD per task: the failing unit, store or conformance test is written and run red first.
- **Restart-safety invariant (identities).** After any stop — SIGTERM, SIGKILL, or a crash at any point of an IAM, STS, PutBucketPolicy or PublicAccessBlock call — a server restarted on the same data dir presents: (a) every user, access key, inline policy, role, role policy, bucket policy and public-access-block configuration acknowledged before the stop, with the same names, ids, documents and creation dates; (b) every acknowledged delete still deleted; (c) every unexpired STS session acknowledged before the stop still valid with the same token, expiry, role/session name and session policy, and every expired one answering `ExpiredToken`; (d) an unacknowledged call left either nothing or its complete effect — never an access key without its user, a session without its user or role, or a policy row without its owner (foreign keys, one transaction per call); (e) nothing depends on memory: there is no identity or session cache; (f) the root credentials, the account id and the region are read from the configuration of the current start — a data dir started with other values keeps every stored entity, rendered under the new account id (Decision 3). The Plan 2 multipart and Plan 3 versioning invariants stay in force unchanged. Pinned by Task 16 and the store tests of Task 3.
- **Durability levels.** Every handler answers only after its store call returned, and every store write returns only after `tx.commit()`. `open.rs` sets `journal_mode=WAL` and `synchronous=FULL` when `fsync = true`: an acknowledged write survives power loss. `fsync = false` sets `synchronous=OFF`: acknowledged writes survive a process crash but not an OS crash; it is a test/benchmark setting. The process-level restart tests run with the default `fsync = true`.
- **AWS sources in `cases.toml`.** Conformance cases stay `verified = false` until the Plan 7 run against AWS — documentation is not a run. A case whose expected behavior is documented by AWS (or observed by a source in "AWS behaviour research") carries a TOML comment `# source: <url>` on the line directly above its `[case]` header; a case whose expectation is this plan's choice carries `# unverified: <what was chosen>` there instead. TOML comments need no harness change.

## Review Focus

1. **Fails closed** — an unmapped operation, a missing `Authz`, an unparseable stored policy or a store error never yields access. → Task 2 `no_policy_no_access`, Task 6 `every_supported_op_has_an_action`, Task 9 `unparseable_stored_policy_denies`, `missing_authz_is_internal_error`.
2. **Explicit deny wins, for root too** — a bucket-policy `Deny` beats every allow and binds root, except that root can always Get/Put/DeleteBucketPolicy. → Task 2 `explicit_deny_beats_every_allow`, `root_ignores_deny_only_for_bucket_policy_actions`, Task 9 `bucket_policy_deny_binds_root`.
3. **Session policy only narrows; who the bucket policy names matters** — a grant to the role ARN or the account is cut by the session policy, a grant to the session ARN, the user ARN or `*` is not. → Task 2 `session_policy_narrows_identity_and_role_grants`, `direct_grants_bypass_session_policy`, Task 14 `session_policy_narrows_role`.
4. **Anonymous** — an unsigned request reaches data only through an `Allow` whose principal is `*`, never under `RestrictPublicBuckets`, and is answered `403 AccessDenied` (not `501`, not `404` for a hidden key). → Task 9 `anonymous_read_through_public_policy`, `anonymous_is_denied_without_policy`, `restrict_public_buckets_blocks_anonymous`.
5. **Rejected at write** — every policy feature outside the supported subset fails `PutBucketPolicy` / `PutUserPolicy` / `PutRolePolicy` / `CreateRole` / `AssumeRole(Policy)`; what is stored is what is evaluated. → Task 1 `rejects_everything_unsupported`, `canonical_round_trip`, Task 7 `put_bucket_policy_rejects_unsupported`.
6. **Temporary credentials** — the key alone is worthless: a missing or wrong `X-Amz-Security-Token` is `InvalidToken`, an expired session is `ExpiredToken` for header-signed and presigned requests alike, comparison is constant-time. → Task 5 `temp_key_requires_matching_token`, `expired_session_is_refused`, Task 14 `presigned_url_dies_with_session`.
7. **IAM/STS requests are really authenticated** — the signature covers the form body; a tampered body, a wrong secret, a non-root caller of IAM are refused in the query error envelope. → Task 11 `iam_request_with_tampered_body_is_rejected`, Task 12 `iam_is_root_only`.
8. **Per-key and per-source decisions** — DeleteObjects reports `AccessDenied` per key and deletes the rest; a copy needs read on the source under the *source* bucket's policy. → Task 15 `delete_objects_denies_per_key`, `copy_requires_read_on_source`.
9. **404 only for callers who may list** — a missing key is `403` unless the caller holds `s3:ListBucket`. → Task 9 `missing_key_is_403_without_list_bucket`.
10. **No secret leaks** — root credentials never reach the data dir; `Debug` and logs carry no secret. → Task 5 `debug_output_redacts_secrets`, Task 16 `root_credentials_are_not_stored`.
11. **Restart** — identities, policies and sessions survive SIGKILL; an account-id change re-renders every ARN and keeps every grant. → Task 3 `reopen_preserves_identities`, Task 16.

---

## Authorization design

**Request flow (S3).** s3s verifies the signature with the secret `Identities::get_secret_key` returns (root from memory, `AKIA…` from `access_keys`, `ASIA…` from `sts_sessions`), then calls `Access::check`:

1. `support(op)`; unknown → `InternalError`.
2. `Identities::caller(credentials, headers, uri, now)` → `Caller` (`Anonymous` when unsigned). Token rules: temporary key without the matching `X-Amz-Security-Token` (header, else query parameter; both present and different counts as mismatch) → `400 InvalidToken`; matching but `now ≥ expires` → `400 ExpiredToken`; long-term or root key *with* a token → `400 InvalidToken`; key deleted since the signature check → `403 InvalidAccessKeyId`.
3. `Support::NotImplemented` → `Anonymous`: `403 AccessDenied`; otherwise `501 NotImplemented`.
4. `ACTIONS` row for the op (missing → `InternalError`). Scope `Service` (ListBuckets, CreateBucket): decide with no bucket policy.
5. Scope `Bucket`/`Object`: `Store::get_bucket` → `404 NoSuchBucket` for every caller (Decision 9).
6. Expected owner: `x-amz-expected-bucket-owner` ≠ account id → `403 AccessDenied` (Task 10; the source header is checked in the copy handlers).
7. `body_cap(op)` against the declared length → `400 MaxMessageLengthExceeded`.
8. For each action the request needs (`request_actions`): `authorize(caller, bucket policy, restrict_public, action, resource, context)`; any non-`Allow` → `403 AccessDenied`. Operations marked `deferred` (DeleteObjects) skip this step.
9. Insert `Authz` (caller, source IP, secure-transport flag, account id) into the extensions.

Handlers then use `authz(&req)?` for: DeleteObjects per key; CopyObject / UploadPartCopy source; `hide_missing_key` (a `NoSuchKey` becomes `AccessDenied` unless the caller is allowed `s3:ListBucket` on the bucket); omitting `x-amz-tagging-count` when the caller may not read tags.

**Decision (`mucket_iam::authorize`).** `P` = how the bucket policy's matching `Allow` statements name the caller: *direct* (`*`, the user ARN, the assumed-role session ARN) or *delegated* (the account, the role ARN).

| Caller | Allowed when (and no matching `Deny` in any policy in play) |
|---|---|
| `Anonymous` | bucket policy has a matching `Allow` whose principal is `*`, and not `restrict_public` |
| `Root` | always; a matching bucket-policy `Deny` denies, except for `s3:GetBucketPolicy`, `s3:PutBucketPolicy`, `s3:DeleteBucketPolicy` |
| `User` | bucket policy `Allow` (direct or delegated) **or** any of the user's policies allows |
| `Role` session | bucket policy `Allow` direct; **or** (bucket policy `Allow` delegated **or** a role policy allows) **and** (no session policy **or** the session policy allows) |

Policies in play for `Deny`: the bucket policy (statements whose principal matches the caller, by `Principal` or `NotPrincipal`), the user's or role's identity policies, the session policy. A GetSessionToken session is evaluated as its user. Statement match = principal ∧ action (ASCII case-insensitive, `*`/`?`) ∧ resource (case-sensitive, `*`/`?`, `${aws:username}` substituted under `Version` `2012-10-17`) ∧ every condition.

**Conditions.** Operators are ANDed, keys inside an operator are ANDed, values of a key are ORed (for the negated operators `StringNotEquals`, `StringNotLike`, `NotIpAddress`, `NumericNotEquals`: no value may match). A key absent from the request context makes a positive operator false, a negated operator true, any `…IfExists` operator true; `Null: "true"` is true exactly when the key is absent. Context keys: `aws:SourceIp` (peer address, IPv4-mapped IPv6 canonicalised; always present), `aws:SecureTransport` (`true` only when `trust_forwarded_proto` is on and the first `X-Forwarded-Proto` token is `https`; always present), `aws:username` (IAM users only, also through GetSessionToken), `aws:PrincipalArn` (user ARN; role ARN for a session; `…:root` for root; absent for anonymous), `s3:prefix` / `s3:delimiter` / `s3:max-keys` (query parameters of ListObjects, ListObjectsV2, ListObjectVersions, when present), `s3:x-amz-storage-class` (request header, when present), `s3:VersionId` (`versionId` query parameter, when present). Key names are ASCII case-insensitive (the AWS reference spells `s3:versionid`).

**Policy language (supported subset).** `Version` absent, `2008-10-17` or `2012-10-17` · `Id`, `Sid` strings · `Effect` `Allow`/`Deny` · `Principal` / `NotPrincipal` (bucket and trust policies only, required there; `NotPrincipal` only with `Deny`): `"*"`, `{"AWS": v}` with `v` a string or array of `*`, a 12-digit account id, `arn:aws:iam::<acct>:root`, `…:user/<name>`, `…:role/<name>`, `arn:aws:sts::<acct>:assumed-role/<role>/<session>`, where `<acct>` must be this server's account id and a named user or role must exist · `Action` / `NotAction`: `*` or `<service>:<pattern>` of `[A-Za-z0-9*?]` (bucket policy: service must be `s3`; trust policy: exactly `sts:AssumeRole`, `Allow` only) · `Resource` / `NotResource` (required except in trust policies, forbidden there): `*` or `arn:…`; bucket policy: `arn:aws:s3:::<this bucket>` or `arn:aws:s3:::<this bucket>/<anything>` · `Condition` with the operators `StringEquals`, `StringNotEquals`, `StringLike`, `StringNotLike` (any key), `Bool` (`aws:SecureTransport`), `IpAddress`, `NotIpAddress` (`aws:SourceIp`; values an IP or CIDR), `NumericEquals`, `NumericNotEquals`, `NumericLessThan`, `NumericLessThanEquals`, `NumericGreaterThan`, `NumericGreaterThanEquals` (`s3:max-keys`; integer values), each also as `…IfExists`, and `Null` (any key; `true`/`false`) · the nine condition keys above · the variable `${aws:username}` in `Resource`, `NotResource` and String-operator values. Everything else is an error at write: unknown members, `Principal.Service` / `Federated` / `CanonicalUser`, other accounts, `ForAllValues:` / `ForAnyValue:`, `Arn*`, `Date*`, `Binary*`, `*IgnoreCase` operators, other keys, any other `${…}`, an operator used with a key outside its list.

**"Public" (`is_public`).** A bucket policy is public when some `Allow` statement has principal `*` and its conditions do not include at least one of: `IpAddress` on `aws:SourceIp` whose values are all at most as broad as `/8` (IPv4) or `/32` (IPv6); `StringEquals` on `aws:PrincipalArn` whose values contain no `*`, `?` or `${`. `Deny` statements and statements naming specific principals never make a policy public.

**IAM/STS wire.** Matched when the `Authorization` header's credential scope names service `iam` or `sts` (any method, any path). The HTTP layer reads the body (≤ 40 KiB, 10 s), inserts `x-amz-content-sha256` = its SHA-256 when the header is absent (stock clients do not send it for these services; s3s refuses header auth without it for any service but `sts`, and reads at most 8 KiB for `sts`), so s3s verifies the SigV4 signature over the real body. Parameters are the union of query string and form body. Success: `200`, `text/xml`, `<{Action}Response xmlns="{ns}"><{Action}Result>…</{Action}Result><ResponseMetadata><RequestId>{id}</RequestId></ResponseMetadata></{Action}Response>` (no `Result` element for actions that return nothing). Error: `<ErrorResponse xmlns="{ns}"><Error><Type>Sender</Type><Code>…</Code><Message>…</Message></Error><RequestId>{id}</RequestId></ErrorResponse>` (`Type` `Receiver` for 5xx). `ns`: IAM `https://iam.amazonaws.com/doc/2010-05-08/`, STS `https://sts.amazonaws.com/doc/2011-06-15/`. Both responses carry `x-amzn-requestid`.

### Cost (honest numbers)

- Root request to a bucket without a policy: one extra SQLite point read (`get_bucket` in `Access::check`; the handler reads the bucket again) — tens of microseconds; no JSON parsing.
- Any request to a bucket with a policy: the stored policy (≤ 20 KB) is parsed once per request (`serde_json` + validation; order of 100 µs at the size limit, unmeasured). No cache in this plan: a cache is one more thing to invalidate; add one keyed by bucket uuid + policy text if a benchmark shows it.
- Non-root request: two more point reads — `secret_key` (signature) and `credential` (owner, inline policies, session) — and a parse of each inline policy.
- IAM/STS request: one buffered body ≤ 40 KiB before authentication; worst case 1,024 connections × 40 KiB = 40 MiB, inside the 256 MiB target.
- `sts_sessions` grows by one row per AssumeRole / GetSessionToken and is purged 7 days after expiry (hourly task); nothing bounds the creation rate of an authorized caller.

---

## File Structure

```
crates/mucket-iam/            (new crate)
  src/lib.rs          re-exports
  src/pattern.rs      wildcard_match
  src/policy.rs       Policy model, PolicyKind, Policy::parse (strict), Policy::to_json (canonical, {account})
  src/eval.rs         Caller, Context, Decision, authorize, may_assume
  src/public.rs       is_public
  src/credentials.rs  key ids, secrets, session tokens, unique ids (OsRng)
  src/identity.rs     Identities (S3Auth + caller()), ARN rendering, owner_id
  src/query.rs        QueryService, query_service, Params, XML envelopes, QueryError, rewrap_s3_error
  src/iam_api.rs      the 19 IAM actions
  src/sts_api.rs      GetCallerIdentity, GetSessionToken, AssumeRole
  src/route.rs        QueryRoute (S3Route)
crates/mucket-store/src/
  schema.rs           users, access_keys, user_policies, roles, role_policies, sts_sessions; buckets.policy, buckets.public_access_block
  iam.rs              (new) plain structs + CRUD + credential lookup + session purge
  bucket.rs           Bucket.policy, Bucket.public_access_block, create_bucket_with, set_bucket_policy, set_public_access_block
  error.rs            NoSuchEntity, EntityAlreadyExists, DeleteConflict, LimitExceeded
crates/mucket-s3/src/
  lib.rs              S3Settings, MucketS3::new(store, settings); 7 new trait methods; OWNER_ID removed
  actions.rs          (new) ACTIONS, request_actions, resource ARNs, condition context
  access.rs           rewritten: Access, Authz, authz(), body_cap
  policy_ops.rs       (new) Put/Get/DeleteBucketPolicy, GetBucketPolicyStatus, Put/Get/DeletePublicAccessBlock
  object_ops.rs, copy_ops.rs, attributes.rs   per-key / per-source decisions, hide_missing_key, tagging-count
  unsupported.rs      reject_expected_owner removed; check_put_bucket_policy
  auth.rs             deleted (RootAuth replaced by mucket_iam::Identities)
  op_table.rs         7 ops Implemented; plan_four_surface
crates/mucket/src/
  config.rs           account_id, trust_forwarded_proto, default_public_access_block
  server.rs           PeerInfo extension, query-protocol body shim and error rewrap, QueryRoute wiring, needs_body_digest for policy / publicAccessBlock
  main.rs             hourly purge of expired sessions
crates/mucket/tests/iam_restart.rs    (new, real binary)
docker/mucket.toml    default_public_access_block = "off"
conformance/src/lib.rs        iam/sts clients, Creds, s3_as/raw_as, eventually, fresh_user/role, expire_session, RawRequest::service
conformance/tests/            bucket_policy.rs, public_access_block.rs, anonymous.rs, expected_owner.rs, iam.rs, sts.rs, authz.rs (new)
                              + auth.rs, buckets.rs, delete_objects.rs, copy.rs and the *_unsupported_inputs_are_501 tests
```

---

## AWS behaviour research

Desk research of 2026-11-27 (no AWS account). Confidence: **doc** = documented by AWS on the page cited and fetched today; **mem** = the cited AWS page says so as far as the planner remembers, not re-fetched — treat as unverified; **obs** = observed and quoted by third parties; **inf** = inferred from documented text; **unverified** = nothing found or sources conflict — the plan's choice is stated and kept. Every case stays `verified = false`; the Plan 7 AWS run is the authority. URLs: [EVAL] `https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html`, [DENY] `…/UserGuide/reference_policies_evaluation-logic_policy-eval-denyallow.html`, [IDS] `…/UserGuide/reference_identifiers.html`, [COND] `…/UserGuide/reference_policies_elements_condition_operators.html`, [KEYS] `…/UserGuide/reference_policies_condition-keys.html`, [VARS] `…/UserGuide/reference_policies_variables.html`, [PRIN] `…/UserGuide/reference_policies_elements_principal.html`, [QUOTA] `…/UserGuide/reference_iam-quotas.html`, [SAR] `https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html`, [PERM] `https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html`, [BPA] `…/userguide/access-control-block-public-access.html`, [BOC] `…/userguide/bucket-owner-condition.html`, [BP] `…/userguide/bucket-policies.html`, [PRE] `…/userguide/using-presigned-url.html`, [PBP] `https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketPolicy.html`, [GPS] `…/API/API_GetBucketPolicyStatus.html`, [GPAB] `…/API/API_GetPublicAccessBlock.html`, [GO] `…/API/API_GetObject.html`, [GOA] `…/API/API_GetObjectAttributes.html`, [ERR] `…/API/ErrorResponses.html`, [CU] `https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreateUser.html` (and the sibling `API_<Action>.html` pages), [AR] `https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html`, [GST] `…/APIReference/API_GetSessionToken.html`, [GCI] `…/APIReference/API_GetCallerIdentity.html`, [S3SP] `https://docs.rs/s3s-policy/0.17.0/s3s_policy/`.

| # | Behaviour | Answer (→ plan effect) | Source | Confidence |
|---|---|---|---|---|
| 1 | Same-account identity vs resource policy | "If an action is allowed by an identity-based policy, a resource-based policy, or both, then AWS allows the action. An explicit deny in either of these policies overrides the allow." (→ Task 2) | EVAL | doc |
| 2 | Default | "all requests are implicitly denied with the exception of the AWS account root user, which has full access" (→ Task 2) | DENY | doc |
| 3 | Bucket policy naming a user ARN / session ARN | "not limited by an implicit deny in an identity-based policy, a permissions boundary, or session policy" (→ *direct*) | DENY | doc |
| 4 | Bucket policy naming a role ARN | "limited by an implicit deny in a permissions boundary or session policy"; `Principal: "*"` is not so limited (→ *delegated* for role ARN, *direct* for `*`) | DENY | doc |
| 5 | Bucket policy naming the account (`<acct>` / `…:root`) in the same account | Grants to every principal of the account without an identity policy; for a role session limited by the session policy like a role-ARN grant (→ *delegated*) | DENY, PRIN | inf |
| 6 | Session policy | No session policy → allowed by the role's policies alone; present and not allowing → implicit deny (→ Task 2) | DENY | doc |
| 7 | Root and bucket-policy `Deny` | "the root principal in a bucket owner's AWS account can perform the GetBucketPolicy, PutBucketPolicy, and DeleteBucketPolicy API actions, even if their bucket policy explicitly denies the root principal's access" — so a `Deny` binds root for every other action (→ Task 2, 9) | PBP | doc (exception) / inf (the rule) |
| 8 | Operation → action | Table "Operation → action" below, from PERM row by row; `HeadBucket` → `s3:ListBucket`; `DeleteBucketTagging` → `s3:PutBucketTagging`; `DeletePublicAccessBlock` → `s3:PutBucketPublicAccessBlock`; `PutObject`/`CopyObject` with tagging also need `s3:PutObjectTagging` (→ Task 6) | PERM, BPA | doc |
| 9 | GetObjectAttributes | PERM: `s3:GetObject` or `s3:GetObjectVersion`. The API page also names `s3:GetObjectAttributes` / `s3:GetObjectVersionAttributes`. Plan: both are required | PERM, GOA | doc (PERM) / mem (GOA) — conflict |
| 10 | Condition keys per action | `s3:prefix`, `s3:delimiter`, `s3:max-keys` on `ListBucket` and `ListBucketVersions`; `s3:versionid` (String) on the `*Version*` object actions; `s3:x-amz-storage-class` (String) on `PutObject`; `s3:max-keys` Numeric (→ "Conditions") | SAR | doc |
| 11 | Missing key | "If you have the s3:ListBucket permission on the bucket, Amazon S3 returns an HTTP status code 404 Not Found error. If you don't … 403 Access Denied" (→ Task 9). Applied also to HeadObject, GetObjectAttributes, GetObjectTagging and copy sources | GO | doc (GetObject) / inf (others) |
| 12 | Anonymous denial | `403 AccessDenied` "Access Denied"; a missing bucket is `404 NoSuchBucket` for any caller (→ Decision 9) | ERR | mem |
| 13 | "Public" | A policy is assumed public unless it grants "only to fixed values (values that don't contain a wildcard or [a] Policy Variable)" of a principal, `aws:SourceIp` CIDRs (broader than `/8` IPv4 or `/32` IPv6 is public), `aws:SourceArn`, `aws:SourceVpc`, … (→ `is_public`; of those keys only `aws:SourceIp` is supported; `aws:PrincipalArn` counted as "an AWS principal" — inf) | BPA | doc |
| 14 | BlockPublicPolicy | "causes Amazon S3 to reject calls to PutBucketPolicy if the specified bucket policy allows public access"; existing policies unaffected. Error `403 AccessDenied` | BPA | doc (rejection) / mem (code) |
| 15 | RestrictPublicBuckets | "restricts access to … a bucket with a public policy to only AWS service principals and authorized users within the bucket owner's account" (→ anonymous denied; in-account callers unaffected) | BPA | doc |
| 16 | PublicAccessBlock permissions; no configuration | Get → `s3:GetBucketPublicAccessBlock`; Put and Delete → `s3:PutBucketPublicAccessBlock`. No configuration → `404 NoSuchPublicAccessBlockConfiguration` "The public access block configuration was not found" | BPA, GPAB | doc (permissions) / mem (404) |
| 17 | New buckets | All four Block Public Access flags on by default (since April 2023) | BPA | mem |
| 18 | PutBucketPolicy | `204` in the sample (the syntax block says 200; plan: `204`); body is the JSON document; `x-amz-confirm-remove-self-bucket-access` exists (→ `501`) | PBP | doc |
| 19 | Policy size | "Bucket policies are limited to 20 KB in size". Error for a larger one not found in AWS documentation (third-party pages quoting `PolicyTooLarge` describe other servers). Plan: `400 MaxMessageLengthExceeded` through `body_cap` | BP | mem (limit) / unverified (error) |
| 20 | Bucket policy validation errors | `400 MalformedPolicy` with messages such as "Policy has invalid resource", "Policy has invalid action", "Invalid principal in policy", "Missing required field Principal", "Policies must be valid JSON and the first byte must be '{'" (→ Task 1 messages) | — | obs (planner's memory of client error output) |
| 21 | GetBucketPolicy / GetBucketPolicyStatus without a policy | `404 NoSuchBucketPolicy` "The bucket policy does not exist"; PolicyStatus without a policy — plan: the same 404 | ERR, GPS | mem / unverified (PolicyStatus) |
| 22 | Returned policy text | S3 and IAM return the stored document; whether byte-identical is not stated. Plan: canonical re-serialisation (Decision 3); tests compare parsed JSON | PBP | unverified |
| 23 | Expected bucket owner | Mismatch → "403 Forbidden (access denied)"; value must be a 12-digit account id; ignored on CreateBucket and ListBuckets; copy has `x-amz-source-expected-bucket-owner` (→ Task 10). A malformed value — plan: `403 AccessDenied` too | BOC, PBP | doc / unverified (malformed) |
| 24 | Token errors on S3 | `ExpiredToken` 400 "The provided token has expired."; `InvalidToken` 400 "The provided token is malformed or otherwise invalid."; `InvalidAccessKeyId` 403 (statuses as in s3s's generated table). Order between a wrong token and an expired session; a token sent with a long-term key — plan: see "Request flow" 2 | ERR | obs (search summary; the page did not render) / unverified (order) |
| 25 | Presigned URL with temporary credentials | "If you created a presigned URL using a temporary credential, the URL expires when the credential expires" (→ Task 14); error `ExpiredToken` | PRE | mem / obs |
| 26 | AssumeRole | `DurationSeconds` 900–43,200, default 3,600, above the role's maximum fails; role chaining ≤ 1 h; `RoleSessionName` 2–64 `[\w+=,.@-]*`; `Policy` ≤ 2,048 characters; same-account: trusted through the account + identity policy, or named directly in the trust policy; response `AssumeRoleResult` with `AssumedRoleUser { Arn, AssumedRoleId }`, `Credentials { AccessKeyId, SecretAccessKey, SessionToken, Expiration }`, `PackedPolicySize` (→ Task 14) | AR | doc |
| 27 | Root and AssumeRole | Root cannot assume a role: `403 AccessDenied` "Roles may not be assumed by root accounts." | AR | mem |
| 28 | GetSessionToken | Users: 900–129,600, default 43,200; root: ≤ 3,600; "No permissions are required"; "The temporary credentials have the same permissions as the IAM user"; cannot be called with temporary credentials; the session cannot call IAM (→ Task 14; root → Decision 7) | GST | doc |
| 29 | GetCallerIdentity | No permission needed; `UserId` = account id (root), `AIDA…` (user), `AROA…:<session>` (role session); `Arn` = `…:root`, `…:user/<name>`, `arn:aws:sts::<acct>:assumed-role/<role>/<session>` | GCI, IDS | mem |
| 30 | Identifier shapes | Prefixes `AKIA` access key, `ASIA` temporary key, `AIDA` user, `AROA` role; sample unique id `AIDAJQABLZS4A3QDU576Q` (21 characters); ARNs as in §8; path defaults to `/` (→ Task 5) | IDS, CU | doc |
| 31 | IAM query protocol | Request `Action=…&Version=2010-05-08` (sample shows the query form; CLI and SDKs POST it `application/x-www-form-urlencoded`); response `<CreateUserResponse xmlns="https://iam.amazonaws.com/doc/2010-05-08/"><CreateUserResult><User><Path/><UserName/><UserId/><Arn/>…<ResponseMetadata><RequestId>`; errors `EntityAlreadyExists` 409, `NoSuchEntity` 404, `LimitExceeded` 409, `InvalidInput` 400; `DeleteConflict` 409, `MalformedPolicyDocument` 400 (→ Task 11–13) | CU, AR | doc (shapes, CreateUser errors) / mem (error envelope, DeleteConflict) |
| 32 | IAM/STS authentication errors | `403 InvalidClientTokenId` "The security token included in the request is invalid."; `403 SignatureDoesNotMatch`; `403 ExpiredToken`; unsigned `403 MissingAuthenticationToken` (→ `rewrap_s3_error`) | — | obs (planner's memory) |
| 33 | IAM names and quotas | `UserName` 1–64 `[\w+=,.@-]+`; names unique ignoring case; 2 access keys per user; inline policy quotas 2,048 (user) / 10,240 (role) characters aggregate; trust policy 2,048. Plan: one per-document cap of 10,240 bytes | CU, QUOTA | doc (UserName) / mem (quotas) |
| 34 | `Get*Policy` document encoding | "Policies returned by this operation are URL-encoded compliant with RFC 3986" (→ percent-encoded `PolicyDocument` / `AssumeRolePolicyDocument`) | CU siblings | mem |
| 35 | Condition semantics | Missing key: positive operators false, negated true, `IfExists` true, `Null`; multiple values ORed, keys ANDed; `aws:username` only for IAM users; `aws:PrincipalArn` is the role ARN for an assumed-role session; variables need `Version` `2012-10-17` (→ "Conditions") | COND, KEYS, VARS | mem |
| 36 | `s3:prefix` when the request has no `prefix` | Not found. Plan: the key is absent | — | unverified |
| 37 | Clients and `x-amz-content-sha256` | botocore's and the Rust SDK's SigV4 signers add the header only for S3; with a custom endpoint they sign IAM requests for the client's configured region | — | obs (planner's reading of the clients; exercised by Task 11 through `aws-sdk-iam`) |
| 38 | `s3s-policy` 0.17.0 | Modules `model` (`Policy`, `Statement`, `Effect`, `Principal`, `ActionRule`, `ResourceRule`, `ConditionRule`, `OneOrMore`, `WildcardOneOrMore`) and `pattern`; no evaluation function; 5.66 % documented; not in the local registry (→ Decision 2) | S3SP | doc |

### Operation → action

`V` = the request carries a `versionId` query parameter. Resource: **svc** `*` · **bkt** `arn:aws:s3:::<bucket>` · **obj** `arn:aws:s3:::<bucket>/<key>`. All listed actions must be allowed.

| Operation | Resource | Action(s) | Action(s) when `V` | Extra |
|---|---|---|---|---|
| AbortMultipartUpload | obj | `s3:AbortMultipartUpload` | — | |
| CompleteMultipartUpload | obj | `s3:PutObject` | — | |
| CopyObject | obj | `s3:PutObject` | — | + `s3:PutObjectTagging` with `x-amz-tagging`; source: handler (Task 15) |
| CreateBucket | bkt | `s3:CreateBucket` | — | no bucket lookup |
| CreateMultipartUpload | obj | `s3:PutObject` | — | + `s3:PutObjectTagging` with `x-amz-tagging` |
| DeleteBucket | bkt | `s3:DeleteBucket` | — | |
| DeleteBucketPolicy | bkt | `s3:DeleteBucketPolicy` | — | |
| DeleteBucketTagging | bkt | `s3:PutBucketTagging` | — | |
| DeleteObject | obj | `s3:DeleteObject` | `s3:DeleteObjectVersion` | |
| DeleteObjectTagging | obj | `s3:DeleteObjectTagging` | `s3:DeleteObjectVersionTagging` | |
| DeleteObjects | — | deferred: per entry `s3:DeleteObject`, or `s3:DeleteObjectVersion` when the entry has a `VersionId` | | Task 15 |
| DeletePublicAccessBlock | bkt | `s3:PutBucketPublicAccessBlock` | — | |
| GetBucketLocation | bkt | `s3:GetBucketLocation` | — | |
| GetBucketPolicy | bkt | `s3:GetBucketPolicy` | — | |
| GetBucketPolicyStatus | bkt | `s3:GetBucketPolicyStatus` | — | |
| GetBucketTagging | bkt | `s3:GetBucketTagging` | — | |
| GetBucketVersioning | bkt | `s3:GetBucketVersioning` | — | |
| GetObject | obj | `s3:GetObject` | `s3:GetObjectVersion` | |
| GetObjectAttributes | obj | `s3:GetObject`, `s3:GetObjectAttributes` | `s3:GetObjectVersion`, `s3:GetObjectVersionAttributes` | |
| GetObjectTagging | obj | `s3:GetObjectTagging` | `s3:GetObjectVersionTagging` | |
| GetPublicAccessBlock | bkt | `s3:GetBucketPublicAccessBlock` | — | |
| HeadBucket | bkt | `s3:ListBucket` | — | |
| HeadObject | obj | `s3:GetObject` | `s3:GetObjectVersion` | |
| ListBuckets | svc | `s3:ListAllMyBuckets` | — | no bucket lookup |
| ListMultipartUploads | bkt | `s3:ListBucketMultipartUploads` | — | |
| ListObjectVersions | bkt | `s3:ListBucketVersions` | — | `s3:prefix`, `s3:delimiter`, `s3:max-keys` |
| ListObjects | bkt | `s3:ListBucket` | — | `s3:prefix`, `s3:delimiter`, `s3:max-keys` |
| ListObjectsV2 | bkt | `s3:ListBucket` | — | `s3:prefix`, `s3:delimiter`, `s3:max-keys` |
| ListParts | obj | `s3:ListMultipartUploadParts` | — | |
| PutBucketPolicy | bkt | `s3:PutBucketPolicy` | — | |
| PutBucketTagging | bkt | `s3:PutBucketTagging` | — | |
| PutBucketVersioning | bkt | `s3:PutBucketVersioning` | — | |
| PutObject | obj | `s3:PutObject` | — | + `s3:PutObjectTagging` with `x-amz-tagging`; `s3:x-amz-storage-class` |
| PutObjectTagging | obj | `s3:PutObjectTagging` | `s3:PutObjectVersionTagging` | |
| PutPublicAccessBlock | bkt | `s3:PutBucketPublicAccessBlock` | — | |
| UploadPart | obj | `s3:PutObject` | — | |
| UploadPartCopy | obj | `s3:PutObject` | — | source: handler (Task 15) |

Copy source (CopyObject, UploadPartCopy): `s3:GetObject`, or `s3:GetObjectVersion` when the source names a `versionId`, on `arn:aws:s3:::<source bucket>/<source key>` under the **source** bucket's policy.

---

## Decisions made while planning

1. **What s3s gives, and what it does not.** (a) `S3Access::check` runs for unsigned requests too (credentials `None`) and before the body is read, with the op name, `S3Path`, method, URI, headers and mutable extensions — enough for every decision except DeleteObjects entries and nothing else needs the body. (b) s3s verifies SigV4 for a custom route like for S3, but only for services in `S3Config::sig_v4_allowed_services` (default `["s3", "sts"]`; this plan sets `["s3", "sts", "iam"]`), and header auth without `x-amz-content-sha256` is refused for every service except `sts` (`s3s-0.17.0/src/ops/signature.rs:762-808`), where s3s hashes at most 8 KiB of body itself. Stock IAM clients do not send the header, so `mucket`'s HTTP layer computes and inserts it for both services (Task 11); the signature then binds the body through s3s's normal `SingleChunk` path. (c) s3s enforces `X-Amz-Expires`, the 7-day maximum and signed headers, and rejects unsigned `x-amz-*` headers (so `x-amz-security-token` must be signed); session tokens and expiry are ours. (d) s3s serialises its own errors (bad signature, unknown key) in S3 shape even on the route; the HTTP layer rewraps them for IAM/STS-scoped requests. (e) `S3AccessContext` cannot be built outside s3s, so `Access::check` delegates to `Access::decide`, which takes plain arguments and is unit-tested.
2. **Hand-rolled policy model, not `s3s-policy`.** The spec's rule "rejected when written" needs a parser that refuses everything outside a small set and a model that *cannot represent* what the engine does not evaluate (typed operators and keys, account-free principals); `s3s-policy` is a permissive serde model without evaluation, would still need a full validation pass over it, and its wildcard matcher is ~30 lines to write. Parsing goes through `serde_json::Value` so that every unknown member is seen.
3. **Policies are stored canonical and account-free.** Every stored document (bucket policy, user and role policies, trust policy, session policy) is `Policy::to_json(ACCOUNT_PLACEHOLDER)`: compact JSON, fixed member order, single-element arrays as strings, and `{account}` in place of the account id inside principal ARNs and `aws:PrincipalArn` values. Reads and evaluation render with the account id of the current start. Consequences: a volume started under another `MUCKET_ACCOUNT_ID` keeps every grant (spec §7), and `GetBucketPolicy` / `Get*Policy` return an equivalent document, not the bytes that were put (deviation `policy-canonical-form`). A policy naming another account's principal is rejected at write (single account; spec deviation 2). Alternative rejected: verbatim text plus the account id at write — every read would need a rarely-exercised rewrite path. Cost if the owner wants verbatim round-trips: add a `source` column returned while the account id is unchanged; Tasks 3 and 7 only.
4. **Principals are matched by name.** AWS resolves a principal ARN to its unique id when the policy is saved, so a user deleted and recreated under the same name loses the grant; Mucket checks that a named user or role exists at write and matches by name at request time, so the recreated user matches again. Part of deviation `policy-reduced-language`.
5. **Action names are checked for syntax, not against the S3 action list.** `s3:GetObjekt` is accepted and never matches (AWS answers `MalformedPolicy`); AWS's "Action does not apply to any resource(s) in statement" check is not made either. Identity policies may name other services' actions (they never match a request). Listed in `policy-reduced-language`. Cost if wrong: embed the action list from the Service Authorization Reference — Task 1 only.
6. **Expired sessions stay 7 days, then go.** A session row is kept until 7 days after its expiry (the longest presigned URL) so that late requests are answered `ExpiredToken` as on AWS; after the purge the key is unknown: `InvalidAccessKeyId` (deviation `expired-session-retention`). Expiry is checked on every request against `SystemTime::now()`; the purge is hygiene only.
7. **Root cannot call GetSessionToken** (`403 AccessDenied`; AWS issues a one-hour root session — deviation `sts-root-session`). A stored root-equivalent session would outlive a rotation of the root credentials, which exist only in the environment. GetSessionToken with temporary credentials and AssumeRole as root are refused as on AWS.
8. **Unimplemented and unknown IAM/STS actions answer `501`** with `<Code>NotImplemented</Code>` in the query envelope (AWS answers `400 InvalidAction` for names it does not know); an unsigned IAM/STS request cannot be told from an S3 request and is answered as one. Both in deviation `iam-sts-subset`. `Path` other than `/`, `PermissionsBoundary`, `Tags`, `PolicyArns`, `ExternalId`, `SerialNumber`, `TokenCode`, `SourceIdentity`, `TransitiveTagKeys`, `ProvidedContexts` → the same `501`. `Description` and `MaxSessionDuration` on CreateRole are stored. `MaxItems`/`Marker` paginate for real (default 100, maximum 1,000).
9. **Order of answers.** Authentication errors → `501` for an unimplemented operation (anonymous: `403`) → `404 NoSuchBucket` → expected-owner `403` → body cap `400` → policy `403`. A missing bucket is reported to every caller, as on AWS where bucket names are public knowledge. Unverified beyond research row 12.
10. **`aws:SourceIp` is the TCP peer.** `X-Forwarded-For` is never trusted (the spec defines a trust switch only for the protocol); behind a reverse proxy every request has the proxy's address. README says so.
11. **Owner id.** `OWNER_ID` becomes `owner_id(account_id)` = lower-hex SHA-256 of the account id (64 characters, the shape of a canonical user id), used wherever an `Owner` or `Initiator` is returned; it changes with the account id like every other rendered identifier.
12. **Body caps by operation, not a second mechanism.** `body_cap` (Task 9) answers `400 MaxMessageLengthExceeded` in `Access::decide`, after authentication and before s3s reads the body: PutBucketPolicy 20,480 · PutPublicAccessBlock, PutBucketVersioning, CreateBucket 4,096 · PutObjectTagging 16,384 · PutBucketTagging 65,536. DeleteObjects and CompleteMultipartUpload keep the 20 MiB cap (their real maxima are megabytes and not documented). The read timeout on streamed bodies is left to a later plan (see "Later plans").
13. **Tag sub-permissions.** `x-amz-tagging` on PutObject, CreateMultipartUpload and CopyObject also needs `s3:PutObjectTagging` (PERM). GetObject and HeadObject omit `x-amz-tagging-count` when the caller may not `s3:GetObjectTagging` (`s3:GetObjectVersionTagging` with `versionId`) — unverified, chosen from the "Conditionally required" wording.
14. **Conformance against AWS.** "Root" in a test is the target's own credentials: the real root on Mucket, an administrator on AWS. Cases that need root-only behavior (the bucket-policy exemption, IAM being root-only) return early on AWS with a comment; they are not deviations. Sessions cannot be shorter than 900 s through the API, so expiry cases use `Target::expire_session`: on Mucket it rewrites the stored expiry, on AWS it sleeps until the credentials expire only when `CONFORMANCE_SLOW=1` and otherwise the case returns early.
15. **Spec vs this plan.** §8 "Root: always allowed, except where a bucket policy explicitly denies" — refined by the three bucket-policy actions (research 7). §8 lists `s3:VersionId`; the AWS reference spells `s3:versionid` — both accepted. §8 "`S3Access` then requires the token" — the check lives in `Identities::caller`, called by `Access` and by the IAM/STS route. §8 GetSessionToken "for the calling user" — root excluded (Decision 7). §11: three settings are added to the table's implementation; the shipped `docker/mucket.toml` gains `default_public_access_block = "off"`. Task 17 writes these into the spec.
16. **Restart safety: what the review of the design found.** Held: one transaction per IAM/STS call; foreign keys with `ON DELETE CASCADE` only for sessions; no caches; `synchronous=FULL`. Decided because it would not hold otherwise: (a) `sqlite`'s `foreign_keys` pragma is per connection — Task 3 asserts it is on for the writer; (b) a session must not survive its user or role — cascade plus `DeleteConflict` for keys and policies; (c) account id in stored documents — Decision 3; (d) root credentials — never stored, Task 16 greps the data dir; (e) the conformance server and the restart tests use account id `123456789012`, not the default, so a hard-coded `000000000000` shows.

---

### Task 1: `mucket-iam` — policy model, strict parser, canonical form

**Files:**
- Create: `crates/mucket-iam/Cargo.toml`, `crates/mucket-iam/src/{lib.rs,pattern.rs,policy.rs}`
- Modify: `Cargo.toml` (workspace member `crates/mucket-iam`)
- Test: unit tests in `pattern.rs`, `policy.rs`

**Interfaces:**
- Consumes: nothing from other crates (`serde_json`, `ipnet`, `thiserror`).
- Produces:

```rust
// pattern.rs
pub fn wildcard_match(pattern: &str, text: &str) -> bool;
// '*' = any run of characters (also empty), '?' = exactly one character, everything else literal; case-sensitive;
// iterative two-pointer matcher, O(pattern × text) worst case, no recursion
pub fn wildcard_match_ignore_ascii_case(pattern: &str, text: &str) -> bool;
// policy.rs
pub const ACCOUNT_PLACEHOLDER: &str = "{account}";
pub const MAX_BUCKET_POLICY_BYTES: usize = 20 * 1024;
pub const MAX_IAM_POLICY_BYTES: usize = 10_240;
pub const MAX_SESSION_POLICY_CHARS: usize = 2_048;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyKind<'a> { Bucket { bucket: &'a str }, Identity, Trust, Session }
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Version { V2008, V2012 }
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Effect { Allow, Deny }
#[derive(Clone, Debug, PartialEq, Eq)] pub enum Selector { Is(Vec<String>), IsNot(Vec<String>) }
#[derive(Clone, Debug, PartialEq, Eq)] pub enum PrincipalRef { Anyone, Account, User(String), Role(String), Session { role: String, session: String } }
#[derive(Clone, Debug, PartialEq, Eq)] pub enum Principals { Is(Vec<PrincipalRef>), IsNot(Vec<PrincipalRef>) }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operator { StringEquals, StringNotEquals, StringLike, StringNotLike, Bool, IpAddress, NotIpAddress, NumericEquals,
                    NumericNotEquals, NumericLessThan, NumericLessThanEquals, NumericGreaterThan, NumericGreaterThanEquals, Null }
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ConditionKey { S3Prefix, S3Delimiter, S3MaxKeys, S3StorageClass, S3VersionId, SourceIp, SecureTransport, Username, PrincipalArn }
impl ConditionKey {
    pub fn name(self) -> &'static str;   // "s3:prefix", "s3:delimiter", "s3:max-keys", "s3:x-amz-storage-class", "s3:VersionId",
                                         // "aws:SourceIp", "aws:SecureTransport", "aws:username", "aws:PrincipalArn"
    pub fn parse(name: &str) -> Option<Self>;   // ASCII case-insensitive
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Condition { pub op: Operator, pub if_exists: bool, pub key: ConditionKey, pub values: Vec<String> }
// values of aws:PrincipalArn hold ACCOUNT_PLACEHOLDER in the account field; Bool/Null values are "true" | "false"
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statement { pub sid: Option<String>, pub effect: Effect, pub principals: Option<Principals>, pub actions: Selector,
                       pub resources: Option<Selector>, pub conditions: Vec<Condition> }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy { pub version: Option<Version>, pub id: Option<String>, pub statements: Vec<Statement> }
#[derive(Debug, thiserror::Error)] #[error("{0}")] pub struct PolicyError(pub String);
impl Policy {
    pub fn parse(json: &str, kind: PolicyKind<'_>, account_id: &str) -> Result<Policy, PolicyError>;
    // account_id: the id principal ARNs and aws:PrincipalArn values must carry — the configured id for a document
    // from a client, ACCOUNT_PLACEHOLDER for a stored one
    pub fn to_json(&self, account_id: &str) -> String;
    pub fn named_principals(&self) -> impl Iterator<Item = &PrincipalRef>;   // every PrincipalRef of every statement
}
```

`parse` works on `serde_json::Value` and applies "Policy language (supported subset)" exactly. Messages (`PolicyError.0`), first failure wins:

| Failure | Message |
|---|---|
| not JSON, or not an object | `Policies must be valid JSON and the first byte must be '{'` |
| unknown top-level or statement member `X` | `Unknown field X` |
| `Version` not one of the two | `The policy must contain a valid version string` |
| `Statement` missing, not an object/array, or empty | `Could not parse the policy: Statement is empty!` |
| `Effect` missing or other | `Invalid effect: <value>` |
| `Principal`/`NotPrincipal` missing (`Bucket`, `Trust`) | `Missing required field Principal` |
| principal present (`Identity`, `Session`) | `Policy document should not specify a principal.` |
| principal of an unsupported form, type or account | `Invalid principal in policy` |
| `NotPrincipal` with `Allow` | `Allow with NotPrincipal is not supported` |
| both or neither of `Action`/`NotAction`; empty list | `Missing required field Action` |
| action not `*` / `<service>:<pattern>`; service not allowed for the kind; `Trust` with anything but `Allow` + `sts:AssumeRole` | `Policy has invalid action` |
| `Resource`/`NotResource` both, or missing where required | `Missing required field Resource` |
| `Resource` in a `Trust` policy | `Has prohibited field Resource` |
| resource not `*`/`arn:…`; `Bucket`: not this bucket's ARN or under it | `Policy has invalid resource` |
| operator outside the list (after stripping `IfExists`) | `Invalid Condition type : <operator>` |
| key outside the nine | `Policy has an invalid condition key: <key>` |
| operator not allowed with the key | `Condition operator <operator> is not supported with key <key>` |
| value not a string/bool/number, or not valid for the operator (CIDR, integer, `true`/`false`) | `Invalid condition value for <operator>: <value>` |
| `${…}` other than `${aws:username}` in a resource or String-operator value | `Unsupported policy variable: <text>` |

A document from a client is first checked against the kind's size limit by the caller (Tasks 7, 12–14), not here. `Principal` `{"AWS": "*"}` and `"*"` both parse to `[Anyone]`. Scalars and one-element arrays are equivalent everywhere a list is allowed. JSON numbers and booleans in condition values are converted to their string form. A `Bucket` resource `*` is rejected (`Policy has invalid resource`).

`to_json` writes members in the order `Version`, `Id`, `Statement` (always an array) → `Sid`, `Effect`, `Principal`|`NotPrincipal`, `Action`|`NotAction`, `Resource`|`NotResource`, `Condition`; `Principal` as `"*"` when it is exactly `[Anyone]`, else `{"AWS": …}` with `Anyone` → `*`, `Account` → `arn:aws:iam::<account_id>:root`, `User(n)` → `arn:aws:iam::<account_id>:user/<n>`, `Role(n)` → `…:role/<n>`, `Session` → `arn:aws:sts::<account_id>:assumed-role/<role>/<session>`; a list of one as a string; `Condition` as `{"<Operator>[IfExists]": {"<key name>": value-or-array}}` in statement order, entries with the same operator merged; no insignificant whitespace.

- [ ] **Step 1: Failing unit tests** in `pattern.rs`: `wildcards` (`("*", "")`, `("*", "a/b")`, `("a*c", "abc")`, `("a*c", "ac")`, `("a?c", "abc")`, `("s3:Get*", "s3:GetObject")`, `("arn:aws:s3:::b/*", "arn:aws:s3:::b/x/y")`, `("*a*b*", "xxaxxbxx")` → true; `("a?c", "ac")`, `("a*c", "abd")`, `("abc", "ABC")`, `("", "a")`, `("arn:aws:s3:::b/*", "arn:aws:s3:::b")` → false; `wildcard_match_ignore_ascii_case("S3:getobject", "s3:GetObject")` → true); `pathological_pattern_is_fast` (`"a*".repeat(30) + "b"` against 3,000 `a`s returns false in under 1 s).

- [ ] **Step 2: Failing unit tests** in `policy.rs` (const `ACCT: &str = "123456789012"`; helper `bucket(json) = Policy::parse(json, PolicyKind::Bucket { bucket: "b" }, ACCT)`):

```rust
#[test] fn parses_a_typical_bucket_policy() {
    // {"Version":"2012-10-17","Id":"i","Statement":[{"Sid":"s","Effect":"Allow","Principal":{"AWS":["arn:aws:iam::123456789012:user/alice",
    //   "123456789012"]},"Action":["s3:GetObject","s3:List*"],"Resource":["arn:aws:s3:::b","arn:aws:s3:::b/*"],
    //   "Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"},"StringLikeIfExists":{"s3:prefix":["a/*","b/*"]}}}]}
    // → version Some(V2012); 1 statement; principals Is([User("alice"), Account]); actions Is(2); resources Is(2);
    //   conditions [IpAddress/SourceIp/["10.0.0.0/8"], StringLike if_exists true/S3Prefix/["a/*","b/*"]]
}
#[test] fn scalar_and_array_forms_are_equal() { /* "Statement": {…} == [ {…} ]; "Action": "s3:*" == ["s3:*"]; "Principal": "*" == {"AWS":"*"} == {"AWS":["*"]} */ }
#[test] fn condition_keys_are_case_insensitive() { /* "s3:versionid", "S3:VersionId", "AWS:sourceip" parse to S3VersionId / SourceIp */ }
#[test] fn rejects_everything_unsupported() {
    // each row is a bucket policy that must be Err; the message is asserted where given
    // "[]", "not json"                                                   → "Policies must be valid JSON and the first byte must be '{'"
    // top-level "Foo": 1; statement member "Foo": 1                      → "Unknown field Foo"
    // "Version": "2020-01-01"; no Statement; "Statement": []; "Effect": "Permit"
    // no Principal                                                       → "Missing required field Principal"
    // Principal {"Service":"s3.amazonaws.com"}, {"Federated":"x"}, {"CanonicalUser":"abc"}, {"AWS":"arn:aws:iam::999999999999:root"},
    //   {"AWS":"999999999999"}, {"AWS":"arn:aws:iam::123456789012:group/g"}, {"AWS":"AIDAEXAMPLE"}, "alice"  → "Invalid principal in policy"
    // "NotPrincipal" with "Effect":"Allow"
    // Action missing; both Action and NotAction; "Action":"GetObject"; "Action":"ec2:RunInstances"; "Action":"s3:Get Object"  → last three "Policy has invalid action"
    // Resource missing; "Resource":"*"; "arn:aws:s3:::other/*"; "arn:aws:s3:::b2"; "arn:aws:s3:::*"; "b/*"   → last five "Policy has invalid resource"
    // Condition operators: "ForAllValues:StringEquals", "ForAnyValue:StringLike", "ArnLike", "ArnEquals", "DateLessThan", "BinaryEquals",
    //   "StringEqualsIgnoreCase", "StringNotEqualsIgnoreCase", "Foo"      → "Invalid Condition type : <op>"
    // Condition keys: "aws:Referer", "aws:userid", "s3:x-amz-acl", "aws:CurrentTime", "s3:ExistingObjectTag/k", "aws:PrincipalTag/x"
    // operator/key: Bool on s3:prefix; IpAddress on aws:username; NumericLessThan on s3:prefix
    // values: IpAddress "10.0.0.0/33", "nope"; NumericEquals "ten", "1.5"; Bool "yes"; Null "maybe"; a JSON object as a value
    // variables: Resource "arn:aws:s3:::b/${aws:userid}/*"; StringLike s3:prefix "${s3:prefix}"; "${*}"; "${aws:PrincipalTag/team}"
    // aws:PrincipalArn value "arn:aws:iam::999999999999:user/x"
}
#[test] fn kinds_differ() {
    // Identity: a statement with Principal → Err("Policy document should not specify a principal."); "Action":"ec2:RunInstances" → Ok;
    //   "Resource":"*" → Ok; "Resource":"arn:aws:s3:::any/*" → Ok
    // Session: same rules as Identity
    // Trust: {"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"sts:AssumeRole"} → Ok;
    //   with "Resource":"*" → Err("Has prohibited field Resource"); "Action":"sts:*" → Err; "Effect":"Deny" → Err; no Principal → Err
}
#[test] fn variable_is_allowed_only_as_aws_username() {
    // "Resource":"arn:aws:s3:::b/home/${aws:username}/*" with Version 2012-10-17 → Ok; the same with Version 2008-10-17 → Ok (literal text)
}
#[test] fn canonical_round_trip() {
    // for each of 6 accepted documents (pretty-printed, members in odd order, {"AWS":"*"}, account-id principal, IfExists, Null):
    // let p = parse(doc, kind, ACCT); let stored = p.to_json(ACCOUNT_PLACEHOLDER);
    // stored contains "{account}" where a principal ARN or aws:PrincipalArn value is present and never "123456789012";
    // Policy::parse(&stored, kind, ACCOUNT_PLACEHOLDER) == p; p.to_json("210987654321") parses under "210987654321" to p;
    // to_json output has no whitespace outside strings; a second to_json of the reparsed value is byte-identical
}
#[test] fn canonical_text_is_exact() {
    // {"Statement":{"Resource":["arn:aws:s3:::b/*"],"Principal":{"AWS":["*"]},"Action":"s3:GetObject","Effect":"Allow"},"Version":"2012-10-17"}
    // → to_json(ACCT) == r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}"#
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-iam` → FAIL (does not compile).
- [ ] **Step 4: Implement** the Interfaces block. `Cargo.toml`: package `mucket-iam`, workspace version/edition/license/lints; dependencies `ipnet = "2"`, `serde_json.workspace = true`, `thiserror.workspace = true`. `lib.rs`: `pub mod pattern; pub mod policy;` plus re-exports of every public item.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `feat(iam): policy model with strict parser and canonical form`.

---

### Task 2: `mucket-iam` — evaluator and the meaning of "public"

**Files:**
- Create: `crates/mucket-iam/src/{eval.rs,public.rs}`
- Modify: `crates/mucket-iam/src/lib.rs`
- Test: unit tests in `eval.rs`, `public.rs`

**Interfaces:**
- Consumes (Task 1): `Policy`, `Statement`, `Effect`, `Selector`, `Principals`, `PrincipalRef`, `Condition`, `Operator`, `ConditionKey`, `Version`, `wildcard_match`, `wildcard_match_ignore_ascii_case`, `ACCOUNT_PLACEHOLDER`.
- Produces:

```rust
// eval.rs
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Caller {
    Anonymous,
    Root,
    User { name: String, unique_id: String, policies: Vec<Policy>, temporary: bool },   // temporary = a GetSessionToken session
    Role { role: String, role_unique_id: String, session: String, policies: Vec<Policy>, session_policy: Option<Policy> },
}
impl Caller {
    pub fn arn(&self, account_id: &str) -> Option<String>;            // None for Anonymous; root/user ARN; assumed-role session ARN
    pub fn principal_arn(&self, account_id: &str) -> Option<String>;  // aws:PrincipalArn: as arn(), but the role ARN for a session
    pub fn username(&self) -> Option<&str>;                           // User only
}
#[derive(Clone, Debug)]
pub struct Context { pub source_ip: IpAddr, pub secure_transport: bool, pub extra: Vec<(ConditionKey, String)> }
// extra: only S3Prefix, S3Delimiter, S3MaxKeys, S3StorageClass, S3VersionId; the other four keys are derived from the caller and the two fields
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Decision { Allow, ExplicitDeny, ImplicitDeny }
pub struct Access<'a> { pub action: &'a str, pub resource: &'a str, pub context: &'a Context, pub account_id: &'a str }
pub fn authorize(caller: &Caller, resource_policy: Option<&Policy>, restrict_public: bool, access: &Access<'_>) -> Decision;
pub fn may_assume(caller: &Caller, trust: &Policy, role_arn: &str, context: &Context, account_id: &str) -> Decision;
pub const ROOT_EXEMPT_ACTIONS: [&str; 3] = ["s3:GetBucketPolicy", "s3:PutBucketPolicy", "s3:DeleteBucketPolicy"];
// public.rs
pub fn is_public(policy: &Policy) -> bool;
```

`authorize` implements the "Decision" table and "Conditions" of the design section; `restrict_public` is "the bucket has `RestrictPublicBuckets` and its policy `is_public`" (computed by the caller). Principal matching against the caller: `Anyone` matches every caller including `Anonymous` (direct); `Account` matches `Root`, `User`, `Role` (delegated; for `Root` and `User` the distinction has no effect); `User(n)` matches `User { name == n }` (direct); `Role(r)` matches `Role { role == r }` (delegated); `Session { role, session }` matches the same `Role` session (direct). `Principals::IsNot(list)` matches when no entry matches; it only occurs in `Deny` statements. A resource or String value containing `${aws:username}` in a `V2012` policy is substituted with `caller.username()`; when there is none the statement does not match. `may_assume`: action `sts:AssumeRole`, resource `role_arn`; `Root` and `Anonymous` → `ImplicitDeny`; an explicit `Deny` in the caller's own policies → `ExplicitDeny`; `Allow` when the trust policy names the caller directly, or names it delegated (`Account`, or `Role(r)` for a session of `r`) **and** the caller's identity policies allow `sts:AssumeRole` on `role_arn` (and, for a session with a session policy, that policy too); else `ImplicitDeny`.

- [ ] **Step 1: Failing unit tests** in `eval.rs` (helpers: `ACCT`; `bp(json)` = bucket policy for bucket `b`; `idp(json)` = identity policy; `user(name, &[idp])`; `role(role, session, &[idp], Option<session policy>)`; `ctx()` = `10.1.2.3`, not secure, no extra; `ask(caller, Option<&Policy>, action, resource)` = `authorize(.., false, ..)` with `ctx()`; `OBJ = "arn:aws:s3:::b/k"`, `BKT = "arn:aws:s3:::b"`):

```rust
#[test] fn no_policy_no_access() {
    // Anonymous, user(no policies), role(no policies): ask(.., None, "s3:GetObject", OBJ) == ImplicitDeny; Root == Allow
}
#[test] fn identity_policy_allows_user() {
    // user with Allow s3:GetObject on arn:aws:s3:::b/* → Allow for OBJ; ImplicitDeny for "s3:PutObject"; ImplicitDeny for "arn:aws:s3:::c/k";
    // action match is case-insensitive ("s3:getobject" in the policy); resource match is case-sensitive ("arn:aws:s3:::b/K" ≠ k)
}
#[test] fn bucket_policy_alone_allows_user() {
    // user without policies; bucket policy Allow Principal user/alice s3:GetObject b/* → alice Allow, bob ImplicitDeny;
    // Principal "123456789012" → alice and bob Allow; Principal "*" → Allow
}
#[test] fn explicit_deny_beats_every_allow() {
    // user with Allow s3:* on *; bucket policy [Allow * s3:*, Deny user/alice s3:DeleteObject b/*] → alice DeleteObject ExplicitDeny, GetObject Allow;
    // Deny in the identity policy with Allow in the bucket policy → ExplicitDeny; Deny in the session policy → ExplicitDeny;
    // Deny with NotPrincipal user/alice → bob ExplicitDeny, alice Allow, Anonymous ExplicitDeny
}
#[test] fn root_ignores_deny_only_for_bucket_policy_actions() {
    // bucket policy Deny Principal * Action s3:* Resource [b, b/*]: Root GetObject → ExplicitDeny; for each of ROOT_EXEMPT_ACTIONS on BKT → Allow;
    // a user with Allow s3:* for the same three actions → ExplicitDeny
}
#[test] fn anonymous_only_through_star_principal() {
    // Allow Principal "*" s3:GetObject b/pub/* → Anonymous "arn:aws:s3:::b/pub/x" Allow, "arn:aws:s3:::b/priv/x" ImplicitDeny;
    // Allow Principal account or user/alice → Anonymous ImplicitDeny; with restrict_public = true → the "*" grant is ImplicitDeny for
    // Anonymous and still Allow for user alice
}
#[test] fn session_policy_narrows_identity_and_role_grants() {
    // role policy Allow s3:* on *; session policy Allow s3:GetObject b/*: GetObject Allow, PutObject ImplicitDeny;
    // no session policy: PutObject Allow; session policy allows PutObject but the role policy does not → ImplicitDeny;
    // bucket policy Allow Principal role/r s3:PutObject with a session policy that lacks it → ImplicitDeny; with no session policy → Allow;
    // bucket policy Allow Principal account s3:PutObject, session policy lacks it → ImplicitDeny
}
#[test] fn direct_grants_bypass_session_policy() {
    // role without policies, session policy Allow s3:GetObject only; bucket policy Allow Principal assumed-role/r/s s3:PutObject → Allow;
    // Principal "*" s3:PutObject → Allow; a different session name in the principal → ImplicitDeny
}
#[test] fn not_action_and_not_resource() {
    // Allow NotAction s3:Delete* Resource * → GetObject Allow, DeleteObject ImplicitDeny;
    // Allow Action s3:* NotResource arn:aws:s3:::b/secret/* → b/k Allow, b/secret/k ImplicitDeny
}
#[test] fn username_variable() {
    // identity policy (2012) Allow s3:* on arn:aws:s3:::b/home/${aws:username}/*: alice → b/home/alice/x Allow, b/home/bob/x ImplicitDeny;
    // the same policy on a role → ImplicitDeny everywhere; with Version 2008-10-17 the text is literal: only "b/home/${aws:username}/x" matches;
    // StringLike s3:prefix "home/${aws:username}/*" with extra S3Prefix "home/alice/" → Allow for alice
}
#[test] fn condition_operators() {
    // one bucket policy Allow * s3:ListBucket on b per row, Anonymous caller, context varied:
    // StringEquals s3:prefix "a/" : extra prefix "a/" Allow; "b/" Deny; absent Deny.  StringNotEquals: "b/" Allow; "a/" Deny; absent Allow
    // StringLike s3:prefix ["a/*","b/?"]: "a/x/y" Allow; "b/1" Allow; "c" Deny.  StringNotLike "a/*": "b" Allow; "a/1" Deny
    // StringEqualsIfExists s3:prefix "a/": absent Allow; "b/" Deny
    // Null s3:prefix "true": absent Allow; present Deny.  Null "false": present Allow; absent Deny
    // Bool aws:SecureTransport "true": secure Allow; not secure Deny.  "false": the reverse
    // IpAddress aws:SourceIp ["10.0.0.0/8","192.168.1.7"]: 10.1.2.3 Allow; 192.168.1.7 Allow; 11.0.0.1 Deny; 2001:db8::1 Deny.
    // IpAddress "2001:db8::/32": 2001:db8::1 Allow.  NotIpAddress "10.0.0.0/8": 11.0.0.1 Allow; 10.1.2.3 Deny
    // NumericLessThanEquals s3:max-keys "10": extra "10" Allow; "11" Deny; "abc" Deny; absent Deny.  LessThan/GreaterThan/GreaterThanEquals/
    // Equals/NotEquals on 9, 10, 11 as their names say
    // StringEquals aws:username "alice": user alice Allow; role session Deny.  StringLike aws:PrincipalArn "arn:aws:iam::123456789012:role/r":
    //   session of r Allow; user Deny; Anonymous Deny
    // StringEquals s3:x-amz-storage-class / s3:VersionId against extra values
    // two operators, two keys in one block: all must hold
    // ("Deny" above means ImplicitDeny)
}
#[test] fn stored_policy_matches_under_any_account_id() {
    // p = Policy::parse(to_json(ACCOUNT_PLACEHOLDER) of a policy naming user/alice and aws:PrincipalArn …:user/alice, .., ACCOUNT_PLACEHOLDER);
    // authorize with account_id "123456789012" and with "210987654321" → Allow for alice both times
}
#[test] fn may_assume_rules() {
    // trust Principal user/alice: alice (no policies) Allow; bob ImplicitDeny
    // trust Principal account: alice without policy ImplicitDeny; alice with Allow sts:AssumeRole on arn:aws:iam::123456789012:role/r Allow;
    //   on role/other ImplicitDeny; alice with Deny sts:AssumeRole → ExplicitDeny even when named directly
    // Root, Anonymous → ImplicitDeny.  trust Principal role/r1: a session of r1 whose role policy allows sts:AssumeRole → Allow
    // trust with Condition IpAddress aws:SourceIp 10.0.0.0/8: from 11.0.0.1 ImplicitDeny
}
```

`public.rs`:

```rust
#[test] fn public_rules() {
    // public: Allow "*" no condition; Allow "*" with StringLike aws:PrincipalArn "arn:aws:iam::123456789012:user/*"; Allow "*" with IpAddress
    //   aws:SourceIp "0.0.0.0/1", "10.0.0.0/7", "2001:db8::/31"; Allow "*" with only s3:prefix or aws:SecureTransport conditions;
    //   Allow "*" with NotIpAddress; a policy whose second statement is public
    // not public: Allow user/alice; Allow account; Allow "*" with IpAddress aws:SourceIp "203.0.113.0/24", "10.0.0.0/8", ["1.2.3.4","5.6.7.0/24"],
    //   "2001:db8::/32"; Allow "*" with StringEquals aws:PrincipalArn "arn:aws:iam::123456789012:user/alice"; Deny "*" alone
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-iam` → FAIL.
- [ ] **Step 3: Implement** the Interfaces block. `Allow` is returned from `authorize` and `may_assume` only.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(iam): policy evaluator and public-policy rule`.

---

### Task 3: Store — identity tables, sessions, bucket policy and public-access-block columns

**Files:**
- Create: `crates/mucket-store/src/iam.rs`, `crates/mucket-store/tests/iam.rs`
- Modify: `crates/mucket-store/src/{schema.rs,bucket.rs,error.rs,lib.rs}`, `crates/mucket-s3/src/error.rs` (new `StoreError` arms → `InternalError`), `README.md` (stale-schema sentence)
- Test: `crates/mucket-store/tests/{iam.rs,bucket.rs}`

**Interfaces:**
- Consumes: `Store`, `db.read`/`db.write`, `now_ms`, `Bucket`, `COLUMNS`/`from_row` (`bucket.rs`).
- Produces:

```sql
-- schema.rs, edited in place
buckets: + policy TEXT, + public_access_block INTEGER   -- NULL = no configuration; else bits 1 BlockPublicAcls, 2 IgnorePublicAcls, 4 BlockPublicPolicy, 8 RestrictPublicBuckets
CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL COLLATE NOCASE UNIQUE, unique_id TEXT NOT NULL UNIQUE, created_ms INTEGER NOT NULL);
CREATE TABLE access_keys (access_key_id TEXT PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id), secret_key TEXT NOT NULL, created_ms INTEGER NOT NULL) WITHOUT ROWID;
CREATE INDEX access_keys_user ON access_keys (user_id);
CREATE TABLE user_policies (user_id INTEGER NOT NULL REFERENCES users(id), name TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY (user_id, name)) WITHOUT ROWID;
CREATE TABLE roles (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL COLLATE NOCASE UNIQUE, unique_id TEXT NOT NULL UNIQUE, trust_policy TEXT NOT NULL,
                    description TEXT, max_session_secs INTEGER NOT NULL, created_ms INTEGER NOT NULL);
CREATE TABLE role_policies (role_id INTEGER NOT NULL REFERENCES roles(id), name TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY (role_id, name)) WITHOUT ROWID;
CREATE TABLE sts_sessions (access_key_id TEXT PRIMARY KEY, secret_key TEXT NOT NULL, token_sha256 BLOB NOT NULL, expires_ms INTEGER NOT NULL, created_ms INTEGER NOT NULL,
                           user_id INTEGER REFERENCES users(id) ON DELETE CASCADE, role_id INTEGER REFERENCES roles(id) ON DELETE CASCADE,
                           session_name TEXT, session_policy TEXT,
                           CHECK ((user_id IS NULL) <> (role_id IS NULL)), CHECK ((role_id IS NULL) = (session_name IS NULL))) WITHOUT ROWID;
CREATE INDEX sts_sessions_expiry ON sts_sessions (expires_ms);
CREATE INDEX sts_sessions_user ON sts_sessions (user_id) WHERE user_id IS NOT NULL;
CREATE INDEX sts_sessions_role ON sts_sessions (role_id) WHERE role_id IS NOT NULL;
```

```rust
// bucket.rs
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublicAccessBlock { pub block_public_acls: bool, pub ignore_public_acls: bool, pub block_public_policy: bool, pub restrict_public_buckets: bool }
impl PublicAccessBlock { pub const ALL: Self; /* four true */ }
pub struct Bucket { /* existing fields */ pub policy: Option<Arc<str>>, pub public_access_block: Option<PublicAccessBlock> }   // as of the read
impl Store {
    pub async fn create_bucket_with(&self, name: &str, public_access_block: Option<PublicAccessBlock>) -> Result<Bucket, StoreError>;
    // create_bucket(name) = create_bucket_with(name, None)
    pub async fn set_bucket_policy(&self, bucket: &Bucket, policy: Option<String>) -> Result<(), StoreError>;                       // NoSuchBucket
    pub async fn set_public_access_block(&self, bucket: &Bucket, config: Option<PublicAccessBlock>) -> Result<(), StoreError>;       // NoSuchBucket
}
// iam.rs — plain data; documents are opaque strings to the store
#[derive(Clone, Debug, PartialEq, Eq)] pub struct IamUser { pub name: String, pub unique_id: String, pub created: SystemTime }
#[derive(Clone, Debug, PartialEq, Eq)] pub struct AccessKeyInfo { pub access_key_id: String, pub user_name: String, pub created: SystemTime }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IamRole { pub name: String, pub unique_id: String, pub trust_policy: String, pub description: Option<String>, pub max_session_secs: u32, pub created: SystemTime }
pub struct NewRole { pub name: String, pub unique_id: String, pub trust_policy: String, pub description: Option<String>, pub max_session_secs: u32 }
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Entity<'a> { User(&'a str), Role(&'a str) }     // owner of inline policies
#[derive(Clone, PartialEq, Eq)] pub enum SessionOwner { User { name: String }, Role { name: String, session_name: String } }
pub struct NewSession { pub access_key_id: String, pub secret_key: String, pub token_sha256: [u8; 32], pub expires: SystemTime,
                        pub owner: SessionOwner, pub session_policy: Option<String> }                // Debug by hand: secret_key "<redacted>"
#[derive(Clone, PartialEq, Eq)] pub struct SessionInfo { pub token_sha256: [u8; 32], pub expires: SystemTime }
#[derive(Clone, PartialEq, Eq)]
pub enum CredentialOwner {
    User { user: IamUser, policies: Vec<String> },                                                   // documents, by policy name
    Role { role: IamRole, session_name: String, policies: Vec<String>, session_policy: Option<String> },
}
#[derive(Clone, PartialEq, Eq)] pub struct Credential { pub session: Option<SessionInfo>, pub owner: CredentialOwner }
pub struct Page<T> { pub items: Vec<T>, pub next: Option<String> }                                   // next = name/id to pass as `after`
impl Store {
    pub async fn create_user(&self, name: &str, unique_id: &str) -> Result<IamUser, StoreError>;     // EntityAlreadyExists
    pub async fn get_user(&self, name: &str) -> Result<IamUser, StoreError>;                         // NoSuchEntity; exact-case match
    pub async fn delete_user(&self, name: &str) -> Result<(), StoreError>;                           // NoSuchEntity; DeleteConflict("access keys" | "policies")
    pub async fn list_users(&self, after: Option<&str>, limit: u32) -> Result<Page<IamUser>, StoreError>;          // by name, byte order
    pub async fn create_access_key(&self, user: &str, access_key_id: &str, secret_key: &str) -> Result<AccessKeyInfo, StoreError>; // NoSuchEntity; LimitExceeded at 2
    pub async fn delete_access_key(&self, user: &str, access_key_id: &str) -> Result<(), StoreError>;              // NoSuchEntity (user, or key not of this user)
    pub async fn list_access_keys(&self, user: &str, after: Option<&str>, limit: u32) -> Result<Page<AccessKeyInfo>, StoreError>;
    pub async fn create_role(&self, role: NewRole) -> Result<IamRole, StoreError>;                   // EntityAlreadyExists
    pub async fn get_role(&self, name: &str) -> Result<IamRole, StoreError>;
    pub async fn delete_role(&self, name: &str) -> Result<(), StoreError>;                           // NoSuchEntity; DeleteConflict("policies")
    pub async fn list_roles(&self, after: Option<&str>, limit: u32) -> Result<Page<IamRole>, StoreError>;
    pub async fn put_policy(&self, owner: Entity<'_>, name: &str, document: &str) -> Result<(), StoreError>;       // NoSuchEntity; replaces
    pub async fn get_policy(&self, owner: Entity<'_>, name: &str) -> Result<String, StoreError>;                   // NoSuchEntity (owner or policy)
    pub async fn delete_policy(&self, owner: Entity<'_>, name: &str) -> Result<(), StoreError>;                    // NoSuchEntity
    pub async fn list_policies(&self, owner: Entity<'_>, after: Option<&str>, limit: u32) -> Result<Page<String>, StoreError>;
    pub async fn create_session(&self, session: NewSession) -> Result<(), StoreError>;               // NoSuchEntity when the owner is gone
    pub async fn secret_key(&self, access_key_id: &str) -> Result<Option<String>, StoreError>;       // access_keys, then sts_sessions
    pub async fn credential(&self, access_key_id: &str) -> Result<Option<Credential>, StoreError>;   // one read snapshot: owner, its policies, session
    pub async fn purge_expired_sessions(&self, expired_before: SystemTime) -> Result<u64, StoreError>;
    #[doc(hidden)] pub async fn set_session_expiry(&self, access_key_id: &str, expires: SystemTime) -> Result<(), StoreError>;  // tests; NoSuchEntity
    #[doc(hidden)] pub async fn foreign_keys_enabled(&self) -> Result<bool, StoreError>;             // PRAGMA foreign_keys on the writer
}
StoreError::NoSuchEntity            // #[error("no such entity")]
StoreError::EntityAlreadyExists     // #[error("entity already exists")]
StoreError::DeleteConflict(&'static str)   // #[error("entity still has {0}")]
StoreError::LimitExceeded           // #[error("limit exceeded")]
```

Every write is one `Immediate` transaction. `delete_user` checks keys, then policies, in that order. Expired sessions are returned by `credential`/`secret_key` like live ones (expiry is the caller's check). `delete_bucket` needs no change (columns go with the row).

- [ ] **Step 1: Failing store tests** (`tests/iam.rs`; fsync off; `t(ms)` = `UNIX_EPOCH + ms`):

```rust
#[tokio::test] async fn user_lifecycle() {
    // create "alice" → name, unique_id as given, created within 5 s of now; get == created; create "alice" again and "ALICE" → Err(EntityAlreadyExists);
    // get "ALICE" → Err(NoSuchEntity); delete → Ok; get → Err(NoSuchEntity); delete again → Err(NoSuchEntity)
}
#[tokio::test] async fn delete_user_conflicts() {
    // user with a key → Err(DeleteConflict("access keys")); remove the key, add a policy → Err(DeleteConflict("policies")); remove it → Ok
}
#[tokio::test] async fn access_keys() {
    // two keys → Ok; third → Err(LimitExceeded); list == both, ordered by id, user_name set; secret_key(id) == Some(secret);
    // delete_access_key("bob", alice's id) → Err(NoSuchEntity); delete → secret_key(id) == None; key for a missing user → Err(NoSuchEntity)
}
#[tokio::test] async fn inline_policies_for_users_and_roles() {
    // for Entity::User and Entity::Role: put p1, p2; put p1 again (replaced, still 2); get; list == ["p1","p2"]; delete p1; get p1 → Err(NoSuchEntity);
    // put on a missing owner → Err(NoSuchEntity); a user and a role with the same name keep separate policies
}
#[tokio::test] async fn role_lifecycle() { /* create with description Some / None, max_session_secs 7200; get; duplicate → EntityAlreadyExists; delete with a policy → DeleteConflict("policies") */ }
#[tokio::test] async fn pagination() {
    // 5 users u1..u5: list(None, 2) → [u1,u2], next Some("u2"); list(Some("u2"), 2) → [u3,u4], next Some("u4"); list(Some("u4"), 2) → [u5], next None;
    // the same shape for roles, access keys (limit 1) and policies
}
#[tokio::test] async fn credential_lookup() {
    // long-term key: credential → session None, owner User { user alice, policies [doc1, doc2] }
    // user session: session Some { token_sha256, expires }, owner User { alice, .. }
    // role session with session policy: owner Role { role, session_name "s1", policies [..], session_policy Some(doc) }
    // unknown id → None; secret_key of each == what was stored
}
#[tokio::test] async fn sessions_die_with_their_owner() {
    // session of role r; delete_role(r) → credential(id) == None, secret_key(id) == None; the same for a user session and delete_user;
    // create_session for a missing role → Err(NoSuchEntity); foreign_keys_enabled() == true
}
#[tokio::test] async fn purge_removes_only_old_sessions() {
    // sessions expiring at t(1_000), t(2_000), t(3_000): purge_expired_sessions(t(2_000)) == 1 (strictly before); the other two remain;
    // set_session_expiry(id, t(5)) then credential(id).session.expires == t(5)
}
#[tokio::test] async fn reopen_preserves_identities() {
    // fsync on. users, 2 keys, user policy, role with description, role policy, user session, role session with policy; drop the Store, reopen:
    // every get/list/credential/secret_key result equals the one before the reopen (PartialEq on the structs)
}
```

`tests/bucket.rs`:

```rust
#[tokio::test] async fn bucket_policy_and_public_access_block_columns() {
    // create_bucket → policy None, public_access_block None; create_bucket_with(.., Some(ALL)) → Some(ALL);
    // set_bucket_policy(Some(doc)) → get_bucket().policy.as_deref() == Some(doc); set None → None;
    // set_public_access_block(Some { block_public_policy: true, .. }) → read back equal; None → None; each of the 16 flag combinations round-trips;
    // both setters on a deleted bucket's handle → Err(NoSuchBucket); values survive drop + reopen
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-store --test iam --test bucket` → FAIL.
- [ ] **Step 3: Implement** the Interfaces block. `to_s3_error` (mucket-s3): the four new variants join the `InternalError` arm (they never reach S3 handlers).
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Docs.** README "Running": extend the stale-schema sentence so it covers data directories created before this change (same wording pattern as Plans 2 and 3).
- [ ] **Step 6: Commit** `feat(store): identity, session, bucket policy and public-access-block storage`.

---

### Task 4: Settings and request plumbing — account id, forwarded proto, default public access block, peer address

**Files:**
- Modify: `crates/mucket/src/{config.rs,server.rs}`, `crates/mucket/tests/{common/mod.rs,config_file.rs,shutdown.rs}`, `crates/mucket-s3/src/{lib.rs,bucket_ops.rs,list_ops.rs,multipart_ops.rs}`, `crates/mucket-iam/src/{lib.rs,identity.rs}` (new file; `Cargo.toml`: `http.workspace = true`, `s3s.workspace = true`), `crates/mucket-s3/Cargo.toml` (`mucket-iam = { path = "../mucket-iam" }`), `conformance/src/lib.rs`, `docker/mucket.toml`, `README.md`
- Test: unit tests in `config.rs`, `server.rs`, `identity.rs`; `conformance/tests/buckets.rs`

**Interfaces:**
- Consumes: `Config::load` and its `Setting`/`Resolver` pattern; `Store::create_bucket_with`, `PublicAccessBlock` (Task 3).
- Produces:

```rust
// config.rs — Config and Sources gain (with Debug and Sources::log entries)
pub account_id: String,                      // MUCKET_ACCOUNT_ID / account_id; default "000000000000"; exactly 12 ASCII digits,
                                             // expected text "a 12-digit account id"; the file also accepts no other type
pub trust_forwarded_proto: bool,             // MUCKET_TRUST_FORWARDED_PROTO / trust_forwarded_proto; "0" | "1" (file also bool, integer 0 | 1); default false
pub default_public_access_block: bool,       // MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK / default_public_access_block; "on" | "off" (file also bool); default true
// mucket-iam identity.rs
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub struct PeerInfo { pub addr: IpAddr, pub secure: bool }   // request extension set by the HTTP layer
pub fn root_arn(account_id: &str) -> String;                                  // arn:aws:iam::<a>:root
pub fn user_arn(account_id: &str, name: &str) -> String;                      // arn:aws:iam::<a>:user/<name>
pub fn role_arn(account_id: &str, name: &str) -> String;                      // arn:aws:iam::<a>:role/<name>
pub fn session_arn(account_id: &str, role: &str, session: &str) -> String;    // arn:aws:sts::<a>:assumed-role/<role>/<session>
pub fn owner_id(account_id: &str) -> String;                                  // 64 lower-hex chars: SHA-256 of the account id (s3s::crypto::Sha256)
// mucket-s3 lib.rs
#[derive(Clone, Debug)] pub struct S3Settings { pub region: String, pub account_id: String, pub default_public_access_block: bool }
impl MucketS3 { pub fn new(store: Store, settings: S3Settings) -> Self; }     // fields: store, region, account_id, owner_id, default_public_access_block
// OWNER_ID is removed; OWNER_DISPLAY_NAME stays. bucket_owner() becomes bucket_owner(s3: &MucketS3) -> Owner
// server.rs
fn peer_info(peer: IpAddr, headers: &HeaderMap, trust_forwarded_proto: bool) -> PeerInfo;
// addr = peer.to_canonical(); secure = trust && the first comma-separated token of the first X-Forwarded-Proto header, trimmed, equals "https" ignoring ASCII case
```

`HttpService` gains `peer: IpAddr` and `trust_forwarded_proto: bool`; the accept loop keeps the peer address (`Ok((socket, peer))`) and serves the connection with a clone carrying `peer.ip()`; `call` inserts `peer_info(..)` into the request extensions before `s3.call` on every path. `create_bucket` calls `create_bucket_with(&name, s3.default_public_access_block.then_some(PublicAccessBlock::ALL))`. The conformance server, `tests/common/mod.rs::config` and the `Config` literal in `tests/shutdown.rs` set `account_id: "123456789012"`, `trust_forwarded_proto: false`, `default_public_access_block: true`; `Target` gains `pub account_id: String` (Mucket: that value; AWS: `"".to_owned()` until Task 10 fills it from STS).

- [ ] **Step 1: Failing unit tests.** `config.rs`: `account_id_setting` (default `000000000000`, source `Default`; env `123456789012` → that, source `Env`; file `account_id = "111122223333"`; `12345`, `12345678901a`, 13 digits → `ConfigError::Invalid` / `InvalidKey` naming `MUCKET_ACCOUNT_ID` / `account_id`); `trust_forwarded_proto_setting` (default false; `1` → true; `0` → false; `yes` → invalid; file `true`, `1`); `default_public_access_block_setting` (default true; `off` → false; file `false`; `maybe` → invalid). `server.rs`: `peer_info_rules` (`::ffff:10.0.0.1` → `10.0.0.1`; trust off + `X-Forwarded-Proto: https` → secure false; trust on: `https` → true, `HTTPS, http` → true, `http` → false, `http, https` → false, absent → false). `identity.rs`: `arns_and_owner_id` (the four ARNs for account `123456789012`; `owner_id` is 64 hex chars, equal for equal ids, different for `000000000000`).
- [ ] **Step 2: Failing conformance test** (`buckets.rs`, case `owner_id_is_stable_and_canonical`, ops `ListBuckets`, `ListObjects`, `ListMultipartUploads`, `PutObject`): `ListBuckets` `Owner.ID` is 64 lowercase hex characters; a `ListObjects` entry's `Owner.ID` and `ListMultipartUploads` `Initiator`/`Owner` ids equal it.
- [ ] **Step 3: Run** `cargo test -p mucket --lib config && cargo test -p mucket --lib peer_info && cargo test -p mucket-iam identity && cargo test -p conformance --test buckets owner_id` → FAIL.
- [ ] **Step 4: Implement.** `docker/mucket.toml`: add `default_public_access_block = "off"` with a two-line comment ("New buckets are created without Block Public Access, so a public bucket policy works at once. The binary's default is on, as on AWS.") and list `account_id` and `trust_forwarded_proto` under "Other keys".
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS (`config_file.rs` expectations extended by the three settings). fmt + clippy.
- [ ] **Step 6: Docs.** README settings table: three rows (`MUCKET_ACCOUNT_ID` "Account id in ARNs and owner ids; a data directory keeps working under another value", `MUCKET_TRUST_FORWARDED_PROTO` "`1` makes `aws:SecureTransport` follow `X-Forwarded-Proto`; set it only behind a proxy that overwrites the header", `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK` "Block Public Access flags given to new buckets"); "Docker": the shipped file also sets `default_public_access_block = "off"`, the image's one relaxation of S3's defaults. `# unverified: canonical-id shape; AWS's value is not derived from the account id` on the new case.
- [ ] **Step 7: Commit** `feat(server): account id, forwarded-proto and default public-access-block settings; peer address in requests`.

---

### Task 5: Credentials and authentication — users' keys, temporary keys, session tokens

**Files:**
- Create: `crates/mucket-iam/src/credentials.rs`, `crates/mucket-iam/tests/identities.rs`
- Modify: `crates/mucket-iam/src/{lib.rs,identity.rs}`, `crates/mucket-iam/Cargo.toml` (`mucket-store`, `async-trait`, `base64`, `rand`, `serde_urlencoded = "0.7"`, `subtle = "2"`, `tracing`; dev `tempfile`, `tokio`), `crates/mucket-s3/src/{lib.rs,auth.rs}` (delete `auth.rs` and `RootAuth`), `crates/mucket/src/server.rs`
- Test: unit tests in `credentials.rs`; `crates/mucket-iam/tests/identities.rs`

**Interfaces:**
- Consumes: `Store::{secret_key, credential, create_user, create_access_key, create_role, put_policy, create_session, set_session_expiry}`, `Credential`, `CredentialOwner`, `SessionInfo`, `NewSession`, `SessionOwner`, `Entity` (Task 3); `Policy::parse(.., ACCOUNT_PLACEHOLDER)`, `PolicyKind` (Task 1); `Caller` (Task 2); `s3s::auth::{S3Auth, SecretKey, Credentials}`.
- Produces:

```rust
// credentials.rs — every byte from rand::rngs::OsRng (TryRngCore::try_fill_bytes)
#[derive(Debug, thiserror::Error)] #[error("the operating system random source failed")] pub struct CredentialError;
pub fn access_key_id() -> Result<String, CredentialError>;        // "AKIA" + 16 chars of A-Z2-7 (20 total)
pub fn temp_access_key_id() -> Result<String, CredentialError>;   // "ASIA" + 16 chars of A-Z2-7
pub fn secret_key() -> Result<String, CredentialError>;           // 40 chars: base64 (standard alphabet) of 30 random bytes
pub fn user_id() -> Result<String, CredentialError>;              // "AIDA" + 17 chars of A-Z2-7 (21 total)
pub fn role_id() -> Result<String, CredentialError>;              // "AROA" + 17 chars of A-Z2-7
pub struct SessionToken { pub token: String, pub sha256: [u8; 32] }   // token: base64 (standard, 128 chars) of 96 random bytes; Debug redacts
pub fn session_token() -> Result<SessionToken, CredentialError>;
pub fn token_sha256(token: &str) -> [u8; 32];
// identity.rs
pub struct Identities { /* store, root_access_key: String, root_secret_key: SecretKey, account_id: String */ }   // Debug by hand, no secret
impl Identities {
    pub fn new(store: Store, root_access_key: String, root_secret_key: String, account_id: String) -> Self;
    pub fn account_id(&self) -> &str;
    pub fn store(&self) -> &Store;
    pub async fn caller(&self, credentials: Option<&Credentials>, headers: &HeaderMap, uri: &Uri, now: SystemTime) -> S3Result<Caller>;
}
#[derive(Clone)] pub struct Auth(pub Arc<Identities>);
#[async_trait::async_trait] impl S3Auth for Auth { async fn get_secret_key(&self, access_key: &str) -> S3Result<SecretKey>; }
```

`get_secret_key`: the root access key → the root secret; otherwise `Store::secret_key` → `Some` → it; `None` → `InvalidAccessKeyId`; store error → `InternalError` (logged without the key's secret). `caller`: `None` → `Anonymous`; root key → `Root` unless a security token is present (`InvalidToken`); otherwise `Store::credential` (`None` → `InvalidAccessKeyId`; error → `InternalError`) and the token rules of "Request flow" step 2, the SHA-256 of the presented token compared to the stored one with `subtle::ConstantTimeEq`; the token is read from header `x-amz-security-token`, else from the query parameter `X-Amz-Security-Token` (decoded with `serde_urlencoded`); stored documents are parsed with `Policy::parse(doc, kind, ACCOUNT_PLACEHOLDER)` (`Identity` for user and role policies, `Session` for the session policy) — a parse failure is logged (`error!`, owner name only) and returns `InternalError`. `server.rs`: `builder.set_auth(Auth(identities.clone()))`, one `Arc<Identities>` built in `Server::bind` from the config. `Access` is untouched in this task (still "any verified signature passes"): no API creates a non-root key before Task 12, and Task 9 replaces `Access` first.

- [ ] **Step 1: Failing unit tests** in `credentials.rs`: `shapes` (each generator's prefix, length and alphabet as in the Interfaces block; `secret_key` is 40 chars of `[A-Za-z0-9+/]`; `session_token().token` is 128 chars and `token_sha256(&token) == sha256`); `values_are_distinct` (1,000 of each are pairwise different); `debug_output_redacts_secrets` (`format!("{:?}", session_token()?)` and `format!("{:?}", identities)` — built with root secret `"topsecretvalue"` — and `format!("{:?}", NewSession { secret_key: "sk-visible".into(), .. })` contain neither the token, `topsecretvalue` nor `sk-visible`, and contain `<redacted>`).
- [ ] **Step 2: Failing tests** (`tests/identities.rs`; a temp `Store`, `Identities::new(store, "rootkey", "rootsecret", "123456789012")`; `creds(key, secret)` builds `s3s::auth::Credentials`; `hdr(token)` = headers with `x-amz-security-token`; `uri(q)`):

```rust
#[tokio::test] async fn secrets_by_key_kind() {
    // Auth.get_secret_key("rootkey") exposes "rootsecret"; an AKIA key of user alice → its secret; an ASIA session key → its secret;
    // "nope" → Err code InvalidAccessKeyId
}
#[tokio::test] async fn callers() {
    // None → Anonymous; root creds → Root; alice's key (2 stored policies) → User { name "alice", unique_id, policies.len() == 2, temporary: false };
    // a GetSessionToken-style session of alice with its token in the header → User { temporary: true };
    // a role session (role policy, session policy) → Role { role, role_unique_id, session "s1", policies.len() == 1, session_policy Some }
}
#[tokio::test] async fn temp_key_requires_matching_token() {
    // session key without token → Err InvalidToken (status 400); with another session's token → InvalidToken; with the token in the query
    // (?X-Amz-Security-Token=<percent-encoded>) → Ok; header and query both present and different → InvalidToken;
    // root creds with any token → InvalidToken; alice's long-term key with a token → InvalidToken
}
#[tokio::test] async fn expired_session_is_refused() {
    // session expiring at T: caller(.., now = T - 1 s) Ok; now = T → Err ExpiredToken (400); now = T + 1 h → ExpiredToken;
    // expired and wrong token → InvalidToken (token first)
}
#[tokio::test] async fn deleted_key_is_unknown() { /* key deleted after creds were built → caller Err InvalidAccessKeyId */ }
#[tokio::test] async fn unparseable_stored_policy_is_an_error_not_access() {
    // put_policy(Entity::User("alice"), "p", "{broken") directly in the store → caller(alice's key) → Err InternalError
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-iam` → FAIL.
- [ ] **Step 4: Implement** the Interfaces block; remove `mucket_s3::RootAuth`.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS (`conformance/tests/auth.rs` unchanged: `unknown_access_key` still `403 InvalidAccessKeyId`). fmt + clippy.
- [ ] **Step 6: Commit** `feat(iam): credential generation and authentication of user and temporary keys`.

---

### Task 6: Operation → action mapping and request context

**Files:**
- Create: `crates/mucket-s3/src/actions.rs`
- Modify: `crates/mucket-s3/src/lib.rs` (`mod actions;`), `crates/mucket-s3/Cargo.toml` (`serde_urlencoded = "0.7"`)
- Test: unit tests in `actions.rs`

**Interfaces:**
- Consumes: `OP_TABLE`, `Support`; `mucket_iam::{ConditionKey, Context, PeerInfo}`.
- Produces:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub(crate) enum Scope { Service, Bucket, Object }
pub(crate) struct ActionRule {
    pub op: &'static str,
    pub scope: Scope,
    pub plain: &'static [&'static str],       // actions without versionId
    pub versioned: &'static [&'static str],   // actions with versionId; empty = same as plain
    pub tagging: Option<&'static str>,        // extra action when the request has an x-amz-tagging header
    pub needs_bucket: bool,                   // false for ListBuckets and CreateBucket
    pub deferred: bool,                       // true for DeleteObjects only
}
pub(crate) const ACTIONS: &[ActionRule];      // sorted by op; one row per row of "Operation → action"
pub(crate) fn rule(op: &str) -> Option<&'static ActionRule>;
pub(crate) fn request_actions(rule: &ActionRule, has_version_id: bool, has_tagging: bool) -> Vec<&'static str>;
pub(crate) fn bucket_arn(bucket: &str) -> String;                 // arn:aws:s3:::<bucket>
pub(crate) fn object_arn(bucket: &str, key: &str) -> String;      // arn:aws:s3:::<bucket>/<key>, key verbatim
pub(crate) fn has_version_id(uri: &Uri) -> bool;                  // a query pair named exactly "versionId", any value
pub(crate) fn condition_extras(op: &str, uri: &Uri, headers: &HeaderMap) -> Vec<(ConditionKey, String)>;
// S3Prefix / S3Delimiter / S3MaxKeys from query pairs "prefix" / "delimiter" / "max-keys" for ListObjects, ListObjectsV2, ListObjectVersions;
// S3StorageClass from header x-amz-storage-class for PutObject, CopyObject, CreateMultipartUpload; S3VersionId from "versionId" for any op.
// Query pairs are decoded with serde_urlencoded, as s3s decodes them; an absent pair adds nothing
```

- [ ] **Step 1: Failing unit tests:**

```rust
#[test] fn every_supported_op_has_an_action() {
    // for (op, support) in OP_TABLE: Implemented or Stubbed → rule(op).is_some() and (deferred || !plain.is_empty()); NotImplemented → rule(op).is_none()
}
#[test] fn table_is_sorted_and_unique() { /* windows(2): a.op < b.op */ }
#[test] fn rows_match_the_plan_table() {
    // spot rows: HeadObject → Object, ["s3:GetObject"], versioned ["s3:GetObjectVersion"]; HeadBucket → Bucket ["s3:ListBucket"];
    // ListObjectVersions → ["s3:ListBucketVersions"]; DeleteBucketTagging → ["s3:PutBucketTagging"]; UploadPart, CompleteMultipartUpload,
    // CreateMultipartUpload → ["s3:PutObject"]; ListParts → Object ["s3:ListMultipartUploadParts"]; ListMultipartUploads → Bucket
    // ["s3:ListBucketMultipartUploads"]; GetObjectAttributes → plain ["s3:GetObject","s3:GetObjectAttributes"], versioned
    // ["s3:GetObjectVersion","s3:GetObjectVersionAttributes"]; ListBuckets → Service, needs_bucket false; CreateBucket → Bucket, needs_bucket false;
    // DeleteObjects → deferred; DeletePublicAccessBlock → ["s3:PutBucketPublicAccessBlock"]; tagging == Some("s3:PutObjectTagging") exactly for
    // PutObject, CopyObject, CreateMultipartUpload
}
#[test] fn request_actions_pick_version_and_tagging() {
    // GetObject: (false,false) → ["s3:GetObject"]; (true,false) → ["s3:GetObjectVersion"]; PutObject (false,true) → ["s3:PutObject","s3:PutObjectTagging"];
    // PutBucketTagging (true,true) → ["s3:PutBucketTagging"]
}
#[test] fn context_from_request() {
    // has_version_id: "/b/k?versionId=abc", "/b/k?versionId=", "/b/k?%76ersionId=x" → true; "/b/k", "/b/k?versionid=x", "/b?versions" → false
    // condition_extras("ListObjectsV2", "/b?list-type=2&prefix=a%2Fb&delimiter=%2F&max-keys=5") == [(S3Prefix,"a/b"),(S3Delimiter,"/"),(S3MaxKeys,"5")];
    // no prefix pair → no S3Prefix; "GetObject" with prefix=… → none; ("PutObject", header x-amz-storage-class: GLACIER) → [(S3StorageClass,"GLACIER")];
    // ("GetObject", "?versionId=v1") → [(S3VersionId,"v1")]
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-s3 --lib actions` → FAIL.
- [ ] **Step 3: Implement.** Rows for the seven operations this plan implements later (bucket policy ×4, public access block ×3) are **not** added here — `every_supported_op_has_an_action` forces each flip (Tasks 7, 8) to add its row.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(s3): operation to policy-action table and request condition context`.

---

### Task 7: PutBucketPolicy, GetBucketPolicy, DeleteBucketPolicy, GetBucketPolicyStatus

**Files:**
- Create: `crates/mucket-s3/src/policy_ops.rs`, `conformance/tests/bucket_policy.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,actions.rs,unsupported.rs}`, `crates/mucket/src/server.rs` (`needs_body_digest` + its test), `conformance/cases.toml`, `README.md`
- Test: `conformance/tests/bucket_policy.rs`, unit test in `server.rs`

**Interfaces:**
- Consumes: `Policy::parse`, `Policy::to_json`, `PolicyKind::Bucket`, `PrincipalRef`, `ACCOUNT_PLACEHOLDER`, `MAX_BUCKET_POLICY_BYTES`, `is_public` (Tasks 1–2); `Store::{set_bucket_policy, get_user, get_role}`, `Bucket.policy`, `Bucket.public_access_block` (Task 3); `MucketS3.account_id` (Task 4); `verify_body_digest`, `body_digest`, `reject`.
- Produces:

```rust
// policy_ops.rs
pub(crate) async fn put_bucket_policy(s3: &MucketS3, req: S3Request<PutBucketPolicyInput>) -> S3Result<S3Response<PutBucketPolicyOutput>>;
pub(crate) async fn get_bucket_policy(s3: &MucketS3, req: S3Request<GetBucketPolicyInput>) -> S3Result<S3Response<GetBucketPolicyOutput>>;
pub(crate) async fn delete_bucket_policy(s3: &MucketS3, req: S3Request<DeleteBucketPolicyInput>) -> S3Result<S3Response<DeleteBucketPolicyOutput>>;
pub(crate) async fn get_bucket_policy_status(s3: &MucketS3, req: S3Request<GetBucketPolicyStatusInput>) -> S3Result<S3Response<GetBucketPolicyStatusOutput>>;
pub(crate) fn stored_bucket_policy(bucket: &Bucket) -> S3Result<Option<Policy>>;
// Policy::parse(text, PolicyKind::Bucket { bucket: &bucket.name }, ACCOUNT_PLACEHOLDER); a parse failure is logged and returns InternalError
pub(crate) async fn check_principals_exist(store: &Store, policy: &Policy) -> S3Result<()>;
// User(n) → get_user, Role(n) / Session { role, .. } → get_role; NoSuchEntity → 400 MalformedPolicy "Invalid principal in policy"
// unsupported.rs
pub fn check_put_bucket_policy(input: &PutBucketPolicyInput) -> S3Result<()>;   // x-amz-confirm-remove-self-bucket-access present → 501
// server.rs: needs_body_digest → PUT with query key `tagging`, `versioning` or `policy`
```

`put_bucket_policy` order: `check_put_bucket_policy` → `reject_expected_owner` (until Task 10) → `get_bucket` → `policy.len() > MAX_BUCKET_POLICY_BYTES` → `400 MaxMessageLengthExceeded` "Your request was too big." → `verify_body_digest(.., false)` → `Policy::parse(&policy, Bucket { bucket }, &s3.account_id)` (`PolicyError(m)` → `400 MalformedPolicy` with message `m`) → `check_principals_exist` → `bucket.public_access_block` has `block_public_policy` and `is_public(&policy)` → `403 AccessDenied` (live at once: the in-process server creates buckets with the four flags on) → `set_bucket_policy(Some(policy.to_json(ACCOUNT_PLACEHOLDER)))` → `204`. `get_bucket_policy`: `stored_bucket_policy` → `None` → `404 NoSuchBucketPolicy` "The bucket policy does not exist"; else `policy: Some(p.to_json(&s3.account_id))`. `delete_bucket_policy`: `set_bucket_policy(None)`, `204` also when there was none. `get_bucket_policy_status`: no policy → `404 NoSuchBucketPolicy`; else `IsPublic` = `is_public`. `ACTIONS` gains the four rows.

- [ ] **Step 1: Failing unit test** in `server.rs`: extend `body_digest_applies_to_xml_bodies_only` with `PUT /b?policy` → true, `GET /b?policy` → false, `DELETE /b?policy` → false, `PUT /b?policyStatus` → false.
- [ ] **Step 2: Failing conformance tests** (`bucket_policy.rs`; helper `policy(statements_json)` builds `{"Version":"2012-10-17","Statement":[…]}`; `acct = &t.account_id`; every policy here is non-public — it names `arn:aws:iam::{acct}:root` or carries a narrow `aws:SourceIp` — because new buckets block public policies; public ones come in Task 8):

```rust
#[tokio::test] async fn put_get_delete_bucket_policy() {        // ops PutBucketPolicy, GetBucketPolicy, DeleteBucketPolicy
    // fresh bucket: GetBucketPolicy → 404 "NoSuchBucketPolicy"; DeleteBucketPolicy → 204.
    // Put (Allow Principal {"AWS":"arn:aws:iam::<acct>:root"} Action s3:GetObject Resource arn:aws:s3:::<b>/*, pretty-printed) → 204, empty body.
    // Get → 200; body parses as JSON and, as serde_json::Value, has Version "2012-10-17", one statement with Effect "Allow", Action "s3:GetObject"
    //   (string or one-element array), Resource the object ARN, Principal.AWS naming the account (root ARN or bare id).
    // Put a second policy → Get shows the second. Delete → 204; Get → 404 "NoSuchBucketPolicy"
}
#[tokio::test] async fn put_bucket_policy_rejects_malformed() { // ops PutBucketPolicy, GetBucketPolicy
    // each → 400 "MalformedPolicy": body "not json"; "[]"; Statement with Resource arn:aws:s3:::<another bucket>/*; no Principal;
    // Action "ec2:RunInstances"; Effect "Permit"; Principal {"AWS":"arn:aws:iam::<acct>:user/mucket-u-doesnotexist"}.
    // afterwards Get → 404 "NoSuchBucketPolicy"
}
#[tokio::test] async fn put_bucket_policy_rejects_unsupported() {   // Mucket only; deviation policy-reduced-language
    // each → 400 "MalformedPolicy": Condition {"StringEquals":{"aws:Referer":"x"}}; {"ForAnyValue:StringLike":{"aws:username":"a*"}};
    // {"DateLessThan":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}; {"ArnLike":{"aws:PrincipalArn":"arn:aws:iam::<acct>:user/*"}};
    // Principal {"Service":"cloudtrail.amazonaws.com"}; Principal {"AWS":"arn:aws:iam::999999999999:root"};
    // Resource "arn:aws:s3:::<b>/${aws:userid}/*"; NotPrincipal with Allow. Get → 404
}
#[tokio::test] async fn bucket_policy_size_limit() {             // ops PutBucketPolicy
    // a valid policy padded with Sid-carrying Deny statements to 20,400 bytes → 204; padded to 20,600 bytes → 400 (code "MaxMessageLengthExceeded", unverified)
}
#[tokio::test] async fn bucket_policy_content_md5() {            // ops PutBucketPolicy
    // raw PUT ?policy with a wrong Content-MD5 → 400 "BadDigest"; with the right one → 204; without one → 204
}
#[tokio::test] async fn bucket_policy_status() {                 // ops GetBucketPolicyStatus, PutBucketPolicy
    // no policy → 404 "NoSuchBucketPolicy" (unverified); the account-principal policy → IsPublic false;
    // Allow "*" with IpAddress aws:SourceIp 203.0.113.0/24 → IsPublic false
}
#[tokio::test] async fn bucket_policy_missing_bucket() { /* Put, Get, Delete, GetBucketPolicyStatus on a random name → 404 "NoSuchBucket" */ }
#[tokio::test] async fn bucket_policy_unsupported_inputs_are_501() {   // Mucket only; deviation bucket-policy-unsupported-inputs
    // raw PUT ?policy with x-amz-confirm-remove-self-bucket-access: true → 501; Get → 404
}
#[tokio::test] async fn bucket_policy_is_canonical_current_behavior() {  // Mucket only; deviation policy-canonical-form
    // Put a pretty-printed policy with "Action":["s3:GetObject"] → Get body == the compact text with members in the order Version, Statement
    //   [Effect, Principal, Action, Resource], "Action":"s3:GetObject", Principal {"AWS":"arn:aws:iam::<acct>:root"}
}
```

Deviations: `policy-reduced-language: Mucket rejects at write, with 400 MalformedPolicy (bucket policies) or MalformedPolicyDocument (IAM and STS), any policy that uses a condition operator outside StringEquals, StringNotEquals, StringLike, StringNotLike, Bool, IpAddress, NotIpAddress, the Numeric operators, their IfExists forms and Null, a condition key outside s3:prefix, s3:delimiter, s3:max-keys, s3:x-amz-storage-class, s3:VersionId, aws:SourceIp, aws:SecureTransport, aws:username and aws:PrincipalArn, a policy variable other than ${aws:username}, a principal that is not * or a root, user, role or assumed-role session of its own account, or NotPrincipal with Allow; it matches principals by name and does not check action names against the S3 action list; AWS accepts and evaluates all of these` · `bucket-policy-unsupported-inputs: Mucket answers 501 NotImplemented for x-amz-confirm-remove-self-bucket-access on PutBucketPolicy; AWS applies it` · `policy-canonical-form: Mucket returns bucket, user, role and trust policies re-serialized in a canonical compact form with principals as ARNs, not the bytes that were put; AWS's exact normalization is unverified`.

- [ ] **Step 3: Run** `cargo test -p mucket --lib body_digest && cargo test -p conformance --test bucket_policy` → FAIL.
- [ ] **Step 4: Implement.** Flip the four ops; trait methods in `lib.rs`; `mod policy_ops;`.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README: the three deviation lines; Status gains the four ops. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketPolicy.html` on `put_get_delete_bucket_policy`; `# source: …/userguide/access-control-block-public-access.html` on `bucket_policy_status`; `# unverified:` on `put_bucket_policy_rejects_malformed` ("MalformedPolicy for each listed document"), `bucket_policy_size_limit` ("MaxMessageLengthExceeded above 20,480 bytes"), `bucket_policy_content_md5`.
- [ ] **Step 7: Commit** `feat(s3): bucket policy operations and policy status`.

---

### Task 8: PutPublicAccessBlock, GetPublicAccessBlock, DeletePublicAccessBlock; BlockPublicPolicy

**Files:**
- Create: `conformance/tests/public_access_block.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,actions.rs,policy_ops.rs}`, `crates/mucket/src/server.rs` (`needs_body_digest` + its test), `conformance/src/lib.rs`, `conformance/cases.toml`, `README.md`
- Test: `conformance/tests/public_access_block.rs`, unit test in `server.rs`

**Interfaces:**
- Consumes: `Store::set_public_access_block`, `PublicAccessBlock`, `Bucket.public_access_block` (Task 3); `put_bucket_policy`'s BlockPublicPolicy branch, `is_public` (Tasks 2, 7); `S3Settings.default_public_access_block` (Task 4); `verify_body_digest`, `body_digest`.
- Produces:

```rust
// policy_ops.rs
pub(crate) async fn put_public_access_block(s3: &MucketS3, req: S3Request<PutPublicAccessBlockInput>) -> S3Result<S3Response<PutPublicAccessBlockOutput>>;
pub(crate) async fn get_public_access_block(s3: &MucketS3, req: S3Request<GetPublicAccessBlockInput>) -> S3Result<S3Response<GetPublicAccessBlockOutput>>;
pub(crate) async fn delete_public_access_block(s3: &MucketS3, req: S3Request<DeletePublicAccessBlockInput>) -> S3Result<S3Response<DeletePublicAccessBlockOutput>>;
// server.rs: needs_body_digest → PUT with query key `tagging`, `versioning`, `policy` or `publicAccessBlock`
// conformance/src/lib.rs
impl Target { pub async fn allow_public_policies(&self, bucket: &str); }   // DeletePublicAccessBlock, panicking on error
```

`put`: `reject_expected_owner` (until Task 10) → `get_bucket` → `verify_body_digest(.., false)` → each absent element is `false` → `set_public_access_block(Some(..))` → `200`. `get`: `None` → `404` with `S3ErrorCode::Custom("NoSuchPublicAccessBlockConfiguration")`, message "The public access block configuration was not found", status set with `set_status_code(NOT_FOUND)`; else the four booleans, all present. `delete`: `set_public_access_block(None)` → `204`, also when there was none. `BlockPublicAcls` and `IgnorePublicAcls` are stored and returned only. `ACTIONS` gains the three rows.

- [ ] **Step 1: Failing unit test** in `server.rs`: extend `body_digest_applies_to_xml_bodies_only` with `PUT /b?publicAccessBlock` → true, `GET /b?publicAccessBlock` → false.
- [ ] **Step 2: Failing conformance tests** (`public_access_block.rs`):

```rust
#[tokio::test] async fn new_bucket_blocks_public_access() {      // ops GetPublicAccessBlock, CreateBucket
    // fresh bucket → all four flags true
}
#[tokio::test] async fn put_get_delete_public_access_block() {   // ops PutPublicAccessBlock, GetPublicAccessBlock, DeletePublicAccessBlock
    // Put { BlockPublicAcls true, IgnorePublicAcls false, BlockPublicPolicy true, RestrictPublicBuckets false } → 200; Get → the same four.
    // raw PUT with only <BlockPublicPolicy>true</BlockPublicPolicy> → Get: that one true, three false.
    // Delete → 204; Get → 404 "NoSuchPublicAccessBlockConfiguration"; Delete again → 204
}
#[tokio::test] async fn block_public_policy_rejects_public_policy() {   // ops PutBucketPolicy, PutPublicAccessBlock, GetBucketPolicy
    // fresh bucket (flags on): Put policy Allow "*" s3:GetObject → 403 "AccessDenied"; Get → 404 "NoSuchBucketPolicy".
    // a non-public policy (account principal) → 204. Allow "*" with IpAddress aws:SourceIp "0.0.0.0/1" → 403 (broader than /8 is public).
    // Put { BlockPublicPolicy false, others true } → the public policy → 204 (t.eventually on AWS).
    // Put { all four true } afterwards → 200; GetBucketPolicy → still the public one (existing policies are not removed)
}
#[tokio::test] async fn public_policy_status() {                 // ops GetBucketPolicyStatus, PutBucketPolicy, DeletePublicAccessBlock
    // allow_public_policies; Allow "*" s3:GetObject → IsPublic true; + Condition IpAddress aws:SourceIp 203.0.113.0/24 → false;
    // Allow account principal plus a second statement Allow "*" s3:ListBucket → true; an account Allow plus a Deny "*" statement → false
}
#[tokio::test] async fn public_access_block_errors() {
    // Put, Get, Delete on a random bucket name → 404 "NoSuchBucket"; raw PUT ?publicAccessBlock with body "not xml" → 400 "MalformedXML";
    // with a wrong Content-MD5 → 400 "BadDigest"
}
```

- [ ] **Step 3: Run** `cargo test -p mucket --lib body_digest && cargo test -p conformance --test public_access_block` → FAIL.
- [ ] **Step 4: Implement.** Flip the three ops; trait methods; `allow_public_policies`.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README: Status gains the three ops; a "Block Public Access" sentence in the feature description (new buckets get all four flags unless `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK=off`; `BlockPublicPolicy` is enforced now and `RestrictPublicBuckets` from the next change on; the two ACL flags are stored only, because ACLs cannot be written). `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-control-block-public-access.html` on `block_public_policy_rejects_public_policy`, `public_policy_status`, `new_bucket_blocks_public_access`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetPublicAccessBlock.html` on `put_get_delete_public_access_block`; `# unverified:` on `public_access_block_errors` and on the 404 code of `put_get_delete_public_access_block`.
- [ ] **Step 7: Commit** `feat(s3): public access block operations and BlockPublicPolicy`.

---

### Task 9: `Access` rewrite — policy decision for every request, anonymous access, 404 vs 403, body caps

**Files:**
- Create: `conformance/tests/anonymous.rs`
- Modify: `crates/mucket-s3/src/{access.rs,lib.rs,object_ops.rs,attributes.rs}`, `crates/mucket/src/server.rs`, `conformance/tests/auth.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `access.rs`, `conformance/tests/{anonymous.rs,auth.rs}`

**Interfaces:**
- Consumes: `Identities::caller`, `Identities::account_id` (Task 5); `Target::allow_public_policies` (Task 8); `authorize`, `Access as PolicyAccess` (the `mucket_iam::eval::Access` struct — import it under that name), `Caller`, `Context`, `Decision`, `is_public`, `PeerInfo` (Tasks 2, 4); `rule`, `request_actions`, `bucket_arn`, `object_arn`, `has_version_id`, `condition_extras`, `Scope` (Task 6); `stored_bucket_policy` (Task 7); `Bucket.policy`, `Bucket.public_access_block` (Task 3); `support`, `Support`.
- Produces:

```rust
// access.rs
pub struct Access { /* identities: Arc<Identities>, store: Store */ }
impl Access {
    pub fn new(identities: Arc<Identities>, store: Store) -> Self;
    pub(crate) async fn decide(&self, op: &str, path: &S3Path, credentials: Option<&Credentials>, uri: &Uri, headers: &HeaderMap,
                               extensions: &mut Extensions) -> S3Result<()>;          // "Request flow" steps 1–9; check() delegates
}
#[derive(Clone, Debug)]
pub(crate) struct Authz { /* caller: Arc<Caller>, source_ip: IpAddr, secure_transport: bool, account_id: Arc<str> */ }
impl Authz {
    pub(crate) fn decide(&self, bucket: &Bucket, action: &str, key: Option<&str>, extra: &[(ConditionKey, String)]) -> Decision;
    // resource = object_arn / bucket_arn; bucket policy = stored_bucket_policy(bucket) — Err → ImplicitDeny;
    // restrict_public = bucket has restrict_public_buckets && is_public(policy)
    pub(crate) fn require(&self, bucket: &Bucket, action: &str, key: Option<&str>, extra: &[(ConditionKey, String)]) -> S3Result<()>; // 403 AccessDenied
    pub(crate) fn hide_missing_key(&self, bucket: &Bucket, err: S3Error) -> S3Error;
    // code NoSuchKey and decide(bucket, "s3:ListBucket", None, &[]) != Allow → s3_error!(AccessDenied) (headers dropped); else err unchanged
    pub(crate) fn caller(&self) -> &Caller;
}
pub(crate) fn authz<T>(req: &S3Request<T>) -> S3Result<&Authz>;     // absent → InternalError, logged
#[cfg(test)] impl Authz { pub(crate) fn root_for_tests() -> Authz; } // Caller::Root, 127.0.0.1, account "123456789012"; for handler unit tests
pub(crate) fn body_cap(op: &str) -> Option<u64>;                    // Decision 12 values; None otherwise
```

`decide` details. Step 6 is empty until Task 10 (the handlers still answer `501` through `reject_expected_owner`). Unit tests that call handlers directly (`copy_ops.rs`) insert `Authz::root_for_tests()` into the request extensions. Step 4: `Scope::Service` and rules with `needs_bucket == false` call `authorize` with no bucket policy and `restrict_public = false` (resource `*` for ListBuckets, the bucket ARN for CreateBucket). Step 7: declared length = `x-amz-decoded-content-length` if present, else `content-length`; unparseable → ignore (s3s rejects it). Step 8 passes `condition_extras(op, uri, headers)`; a missing `PeerInfo` extension is `InternalError`. `AccessDenied` is `s3_error!(AccessDenied)` ("Access Denied") for every caller. `server.rs`: `builder.set_access(Access::new(identities.clone(), store.clone()))`. Handlers changed in this task: `get_object`, `head_object`, `get_object_attributes`, `get_object_tagging` map the store error through `authz(&req)?.hide_missing_key(&bucket, to_s3_error(e))`; `get_object` and `head_object` set `tag_count` only when `authz.decide(&bucket, "s3:GetObjectTagging" | "s3:GetObjectVersionTagging", Some(key), ..) == Allow`.

- [ ] **Step 1: Failing unit tests** in `access.rs` (a temp `Store` with bucket `b`; `Identities` with root `rootkey`; `access.decide(op, &S3Path::…, creds, &uri, &headers, &mut ext)` with `ext` holding `PeerInfo { 10.0.0.9, secure: false }`; `set_policy(json)` stores `Policy::parse(..).to_json(ACCOUNT_PLACEHOLDER)`; a user `alice` with key and policies created through the store):

```rust
#[tokio::test] async fn order_of_answers() {
    // op "NoSuchOp" → InternalError. Anonymous + "GetBucketLifecycleConfiguration" → AccessDenied; root + same → NotImplemented.
    // root + GetObject on a missing bucket → NoSuchBucket; Anonymous + the same → NoSuchBucket. Anonymous + ListBuckets → AccessDenied.
    // Anonymous + CreateBucket → AccessDenied; root + CreateBucket (bucket absent) → Ok
}
#[tokio::test] async fn root_passes_and_leaves_authz() { /* root GetObject → Ok; ext has an Authz whose caller() == &Caller::Root */ }
#[tokio::test] async fn anonymous_is_denied_without_policy() { /* GetObject, PutObject, ListObjectsV2, HeadBucket on b → AccessDenied (403) */ }
#[tokio::test] async fn anonymous_follows_bucket_policy() {
    // Allow "*" s3:GetObject b/pub/*: GET b/pub/x Ok; b/priv/x AccessDenied; PutObject b/pub/x AccessDenied; GET b/pub/x?versionId=v AccessDenied
    //   (needs s3:GetObjectVersion). HeadObject b/pub/x Ok
}
#[tokio::test] async fn user_follows_identity_and_bucket_policy() {
    // alice with Allow s3:ListBucket on arn:aws:s3:::b with StringLike s3:prefix "home/alice/*": ListObjectsV2 ?prefix=home/alice/ Ok;
    //   ?prefix=home/bob/ AccessDenied; no prefix AccessDenied. alice + PutObject with x-amz-tagging needs both s3:PutObject and s3:PutObjectTagging
}
#[tokio::test] async fn bucket_policy_deny_binds_root() {
    // Deny "*" s3:* on [b, b/*]: root GetObject → AccessDenied; root GetBucketPolicy, PutBucketPolicy, DeleteBucketPolicy → Ok
}
#[tokio::test] async fn source_ip_and_secure_transport_reach_conditions() {
    // Allow "*" s3:GetObject with IpAddress aws:SourceIp 10.0.0.0/8 → Ok from 10.0.0.9, AccessDenied with PeerInfo 192.0.2.1;
    // Deny "*" with Bool aws:SecureTransport false → root AccessDenied when secure false, Ok when PeerInfo.secure true
}
#[tokio::test] async fn unparseable_stored_policy_denies() {
    // set_bucket_policy(Some("{broken")) directly: Anonymous GetObject → AccessDenied; alice with Allow s3:* → AccessDenied;
    // root GetObject → AccessDenied; root DeleteBucketPolicy → Ok (the way out)
}
#[tokio::test] async fn missing_peer_info_is_internal_error() { /* empty extensions → InternalError */ }
#[tokio::test] async fn restrict_public_buckets_in_decide() {
    // bucket with public_access_block { restrict_public_buckets: true } and Allow "*" s3:GetObject: Anonymous → AccessDenied; alice (no policies) → Ok;
    // the same policy with IpAddress aws:SourceIp 10.0.0.0/8 (not public) → Anonymous from 10.0.0.9 Ok
}
#[tokio::test] async fn missing_authz_is_internal_error() { /* authz(&S3Request with empty extensions) → Err InternalError */ }
#[tokio::test] async fn deferred_ops_skip_the_decision() { /* Anonymous DeleteObjects on b → Ok with an Authz (the handler decides per key) */ }
#[tokio::test] async fn body_caps() {
    // body_cap("PutBucketPolicy") == Some(20_480); "PutBucketTagging" Some(65_536); "PutObject", "DeleteObjects" None;
    // root PutBucketPolicy with content-length 20481 → MaxMessageLengthExceeded; 20480 → Ok; x-amz-decoded-content-length wins over content-length
}
```

- [ ] **Step 2: Failing conformance tests** (`anonymous.rs`; every test that puts a public policy first calls `t.allow_public_policies(&bucket)` (Task 8)):

```rust
#[tokio::test] async fn anonymous_is_denied_without_policy() {    // ops GetObject, PutObject, ListObjectsV2, HeadBucket, DeleteObject
    // root puts k. Unsigned GET, HEAD, PUT, DELETE /<b>/k, GET /<b>?list-type=2, HEAD /<b> → 403 (code "AccessDenied" where there is a body);
    // root GET k still returns the bytes
}
#[tokio::test] async fn anonymous_read_through_public_policy() {  // ops PutBucketPolicy, GetObject, HeadObject, PutObject, ListObjectsV2
    // policy Allow "*" s3:GetObject arn:aws:s3:::<b>/pub/*. root puts pub/a and priv/a.
    // unsigned GET /<b>/pub/a → 200 with the bytes; HEAD → 200; GET /<b>/priv/a → 403; PUT /<b>/pub/b → 403; GET /<b>?list-type=2 → 403
}
#[tokio::test] async fn missing_key_is_403_without_list_bucket() {    // ops GetObject, HeadObject, PutBucketPolicy
    // policy Allow "*" s3:GetObject on <b>/*: unsigned GET /<b>/nope → 403 "AccessDenied"; HEAD → 403.
    // add Allow "*" s3:ListBucket on <b>: unsigned GET /<b>/nope → 404 "NoSuchKey"; HEAD → 404. root GET nope → 404 "NoSuchKey" throughout
}
#[tokio::test] async fn anonymous_write_through_policy() {        // ops PutObject, DeleteObject, PutBucketPolicy
    // Allow "*" [s3:PutObject, s3:DeleteObject] on <b>/drop/*: unsigned PUT /<b>/drop/x (UNSIGNED-PAYLOAD) → 200; root reads it back;
    // unsigned DELETE → 204; unsigned PUT /<b>/other → 403
}
#[tokio::test] async fn bucket_policy_deny_applies_to_owner() {   // ops PutBucketPolicy, GetObject, DeleteBucketPolicy
    // policy Deny "*" s3:GetObject on <b>/locked/*: root (the target's credentials) GET locked/a → 403 "AccessDenied"; GET open/a → 200;
    // DeleteBucketPolicy → 204 (root exemption on Mucket; on AWS the administrator is not denied s3:DeleteBucketPolicy by this statement either)
}
#[tokio::test] async fn restrict_public_buckets_blocks_anonymous() {   // ops PutPublicAccessBlock, PutBucketPolicy, GetObject, GetBucketPolicyStatus
    // public policy Allow "*" s3:GetObject on <b>/*; unsigned GET k → 200. PutPublicAccessBlock { RestrictPublicBuckets true, others false }:
    // GetBucketPolicyStatus → IsPublic true; unsigned GET k → 403 "AccessDenied" (t.eventually on AWS); root GET k → 200.
    // Mucket only (the AWS run returns here): replace the policy by Allow "*" with IpAddress aws:SourceIp 127.0.0.0/8 (not public)
    //   → unsigned GET k → 200 again with the flag still on
}
#[tokio::test] async fn anonymous_condition_on_prefix() {         // ops ListObjectsV2, ListObjects, PutBucketPolicy
    // Allow "*" s3:ListBucket on <b> with StringLike s3:prefix "pub/*": unsigned list ?prefix=pub/ → 200; ?prefix=priv/ → 403;
    // no prefix → 403 (unverified, research 36)
}
```

`auth.rs`: `unsigned_request_is_denied` and `unsigned_unsupported_operation_is_denied` keep their assertions (403 `AccessDenied`); add `unsigned_request_for_missing_bucket` (ops `GetObject`): unsigned GET of a random bucket name → 404 `NoSuchBucket`.

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib access && cargo test -p conformance --test anonymous --test auth` → FAIL.
- [ ] **Step 4: Implement** the Interfaces block.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS (every existing conformance test runs as root through the new path). fmt + clippy.
- [ ] **Step 6: Docs.** README: an "Access control" paragraph (4–6 sentences): root from the environment; every request decided by identity, session and bucket policies with explicit deny first; anonymous access only through a bucket policy naming `*`; `aws:SourceIp` is the TCP peer and `X-Forwarded-For` is not trusted; `aws:SecureTransport` needs `MUCKET_TRUST_FORWARDED_PROTO=1`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html` on `missing_key_is_403_without_list_bucket`; `# source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html` on `anonymous_read_through_public_policy`, `bucket_policy_deny_applies_to_owner`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-control-block-public-access.html` on `restrict_public_buckets_blocks_anonymous`; `# unverified:` on `unsigned_request_for_missing_bucket` ("404 NoSuchBucket for an unsigned request"), `anonymous_condition_on_prefix`.
- [ ] **Step 7: Commit** `feat(s3): policy-based access control with anonymous access`.

---

### Task 10: `x-amz-expected-bucket-owner` and `x-amz-source-expected-bucket-owner`

**Files:**
- Create: `conformance/tests/expected_owner.rs`
- Modify: `crates/mucket-s3/src/{access.rs,unsupported.rs,copy_ops.rs,bucket_ops.rs,policy_ops.rs}` and every handler file that calls `reject_expected_owner`, `conformance/Cargo.toml` (`aws-sdk-sts = { version = "1", features = ["behavior-version-latest"] }` under `[dependencies]`), `conformance/src/lib.rs`, `conformance/tests/{buckets.rs,tagging.rs,copy.rs,multipart.rs,delete_objects.rs,list_v2.rs,attributes.rs,versioning.rs,list_versions.rs}`, `conformance/cases.toml`, `README.md`
- Test: unit test in `access.rs`, `conformance/tests/expected_owner.rs`

**Interfaces:**
- Consumes: `Access::decide` step 6 placeholder, `Authz` (Task 9); `MucketS3.account_id` (Task 4); `open_copy_source` (Plan 3).
- Produces:

```rust
// access.rs
pub(crate) fn check_expected_owner(header: Option<&HeaderValue>, account_id: &str) -> S3Result<()>;
// None → Ok; Some(v) with v == account_id (bytes) → Ok; anything else → 403 AccessDenied
// copy_ops.rs: open_copy_source checks input.expected_source_bucket_owner with the same function after the source bucket was found
// conformance/src/lib.rs: Target::aws() sets account_id from aws_sdk_sts GetCallerIdentity
```

`decide` calls `check_expected_owner(headers.get("x-amz-expected-bucket-owner"), ..)` for every rule with `needs_bucket` (so not for CreateBucket and ListBuckets, where S3 ignores the header), after the bucket was found. `reject_expected_owner` and all its call sites are deleted, and with them the rejections of `expected_source_bucket_owner` in `check_copy_object` and `check_upload_part_copy`.

- [ ] **Step 1: Failing unit test** in `access.rs`: `expected_owner_in_decide` — root GetObject on `b` with header `123456789012` → Ok; `999999999999` → AccessDenied; `abc` → AccessDenied; on a missing bucket with a wrong header → NoSuchBucket; CreateBucket and ListBuckets with a wrong header → Ok.
- [ ] **Step 2: Failing conformance tests** (`expected_owner.rs`):

```rust
#[tokio::test] async fn expected_bucket_owner_matches() {
    // ops GetBucketLocation, PutObject, GetObject, HeadObject, ListObjectsV2, DeleteObject, PutObjectTagging, GetBucketVersioning, CreateMultipartUpload, AbortMultipartUpload
    // each call through the SDK with expected_bucket_owner(&t.account_id) succeeds as without it
}
#[tokio::test] async fn expected_bucket_owner_mismatch_is_403() {   // same ops plus DeleteObjects, ListObjectVersions, GetBucketPolicy
    // raw requests with x-amz-expected-bucket-owner: 999999999999 → 403 ("AccessDenied" where there is a body) for each;
    // the PUT created no object, the DELETE removed none
}
#[tokio::test] async fn expected_bucket_owner_edge_values() {       // ops GetBucketLocation; unverified
    // value "abc" → 403 "AccessDenied"; a wrong value on a missing bucket → 404 "NoSuchBucket"
}
#[tokio::test] async fn expected_bucket_owner_ignored_where_s3_ignores_it() {   // ops CreateBucket, ListBuckets
    // CreateBucket and ListBuckets with x-amz-expected-bucket-owner: 999999999999 → 200
}
#[tokio::test] async fn source_expected_bucket_owner() {            // ops CopyObject, UploadPartCopy
    // copy with x-amz-source-expected-bucket-owner = account id → 200; = 999999999999 → 403 "AccessDenied", destination absent;
    // x-amz-expected-bucket-owner (destination) wrong → 403; UploadPartCopy: the same three
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib access && cargo test -p conformance --test expected_owner` → FAIL.
- [ ] **Step 4: Implement.** Delete the case and test `expected_bucket_owner_is_not_supported` (`buckets.rs`) and every `x-amz-expected-bucket-owner` / `x-amz-source-expected-bucket-owner` row of the `*_unsupported_inputs_are_501` tests in the files listed above (`grep -rn "expected-bucket-owner" conformance/tests` must afterwards match only `expected_owner.rs`).
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs** (cases.toml, every occurrence, + README; `grep -n "expected-bucket-owner" conformance/cases.toml README.md` must afterwards match nothing). Delete `expected-bucket-owner`. `copy-unsupported-inputs`: `SSE-C and copy-source SSE-C, x-amz-expected-bucket-owner, x-amz-source-expected-bucket-owner and x-amz-request-payer` → `SSE-C, copy-source SSE-C and x-amz-request-payer`. `delete-objects-unsupported-inputs`: `x-amz-bypass-governance-retention, x-amz-request-payer and x-amz-expected-bucket-owner` → `x-amz-bypass-governance-retention and x-amz-request-payer`. `list-unsupported-inputs`: `for x-amz-expected-bucket-owner, x-amz-request-payer and` → `for x-amz-request-payer and`. `multipart-unsupported-inputs`: `on ListMultipartUploads for x-amz-request-payer and x-amz-expected-bucket-owner` → `on ListMultipartUploads for x-amz-request-payer`. `object-attributes-unsupported-inputs`: `SSE-C, x-amz-request-payer and x-amz-expected-bucket-owner` → `SSE-C and x-amz-request-payer`. `tagging-unsupported-inputs`: `on object tagging operations and x-amz-expected-bucket-owner on all tagging operations; AWS applies them` → `on object tagging operations; AWS applies it`. `versioning-unsupported-inputs`: drop ` and for x-amz-expected-bucket-owner on PutBucketVersioning and GetBucketVersioning`. `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-owner-condition.html` on the four documented cases; `# unverified:` on `expected_bucket_owner_edge_values`.
- [ ] **Step 7: Commit** `feat(s3): check x-amz-expected-bucket-owner against the account id`.

---

### Task 11: IAM/STS query protocol — signature over the form body, route, envelopes; user operations

**Files:**
- Create: `crates/mucket-iam/src/{query.rs,route.rs,iam_api.rs}`, `conformance/tests/iam.rs`
- Modify: `crates/mucket-iam/src/lib.rs`, `crates/mucket-iam/Cargo.toml` (`quick-xml = "0.42"`), `crates/mucket/src/server.rs`, `crates/mucket/tests/hardening.rs`, `conformance/Cargo.toml` (`aws-sdk-iam`, then `cargo update -p aws-sdk-iam --precise 1.136.0`), `conformance/src/lib.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `query.rs`; `crates/mucket/tests/hardening.rs`; `conformance/tests/iam.rs`

**Interfaces:**
- Consumes: `Identities`, `Caller`, `Context`, `PeerInfo`, `user_arn`, `credentials::user_id` (Tasks 2, 4, 5); `Store::{create_user, get_user, delete_user, list_users}`, `Page`, `StoreError::{NoSuchEntity, EntityAlreadyExists, DeleteConflict}` (Task 3); `s3s::route::S3Route`, `S3Request<Body>`, `Body::store_all_limited`; `new_request_id`, `stamp_error_body` (`server.rs`).
- Produces:

```rust
// query.rs
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum QueryService { Iam, Sts }
impl QueryService { pub fn namespace(self) -> &'static str; pub fn version(self) -> &'static str; }   // "2010-05-08" | "2011-06-15"
pub fn query_service(headers: &HeaderMap) -> Option<QueryService>;
// the unique Authorization header, scheme AWS4-HMAC-SHA256: the text after "Credential=" up to ',' or a space, split from the right on '/':
// [.., date, region, service, "aws4_request"]; service "iam" → Iam, "sts" → Sts, anything else → None
pub const QUERY_BODY_LIMIT: usize = 40 * 1024;
#[derive(Clone, Debug)] pub struct RequestId(pub String);                    // request extension set by the HTTP layer
#[derive(Clone, Debug, PartialEq, Eq)] pub struct QueryError { pub status: StatusCode, pub code: &'static str, pub message: String }
impl QueryError { pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self;
                  pub fn validation(message: impl Into<String>) -> Self;     // 400 ValidationError
                  pub fn not_implemented(what: &str) -> Self; }              // 501 NotImplemented "<what> is not implemented"
impl From<StoreError> for QueryError;   // NoSuchEntity → 404 NoSuchEntity; EntityAlreadyExists → 409; DeleteConflict(w) → 409 DeleteConflict
                                        // "Cannot delete entity, must delete <w> first."; LimitExceeded → 409; others → 500 ServiceFailure, logged
pub struct Params { /* BTreeMap<String, String> */ }
impl Params {
    pub fn parse(query: Option<&str>, body: &[u8]) -> Result<Params, QueryError>;     // serde_urlencoded; body wins on a duplicate name
    pub fn get(&self, name: &str) -> Option<&str>;
    pub fn require(&self, name: &str) -> Result<&str, QueryError>;                    // 400 ValidationError "<name> is required"
    pub fn only(&self, allowed: &[&str]) -> Result<(), QueryError>;                   // any other name (besides Action, Version) → not_implemented(name)
}
pub fn elem(name: &str, text: &str) -> String;                                        // <name>escaped text</name>
pub fn iso8601(time: SystemTime) -> String;                                           // 2026-11-27T12:00:00Z, whole seconds
pub fn success(service: QueryService, action: &str, result: Option<&str>, request_id: &str) -> Vec<u8>;
pub fn failure(service: QueryService, error: &QueryError, request_id: &str) -> Vec<u8>;
pub fn rewrap_s3_error(service: QueryService, status: StatusCode, body: &[u8], request_id: &str) -> Option<(StatusCode, Vec<u8>)>;
// body with root <Error> → failure(..) with its Code and Message; InvalidAccessKeyId and InvalidToken → 403 InvalidClientTokenId
// "The security token included in the request is invalid."; ExpiredToken → 403 ExpiredToken "The security token included in the request is expired";
// other codes and the status unchanged; any other document → None
// route.rs
pub struct QueryRoute { /* identities: Arc<Identities> */ }
impl QueryRoute { pub fn new(identities: Arc<Identities>) -> Self; }
#[async_trait::async_trait] impl S3Route for QueryRoute { /* is_match = query_service(headers).is_some(); check_access: default */ }
pub(crate) struct Call<'a> { pub identities: &'a Identities, pub caller: Caller, pub params: Params, pub context: Context, pub now: SystemTime }
// iam_api.rs
pub(crate) async fn dispatch(call: &Call<'_>, action: &str) -> Result<Option<String>, QueryError>;   // Some(inner XML of <{Action}Result>)
// server.rs
async fn buffer_query_body(req: Request<Incoming>, timeout: Duration) -> Result<Request<Body>, HttpResponse>;
impl Server { #[doc(hidden)] pub fn set_query_body_timeout(&mut self, timeout: Duration); }   // default QUERY_BODY_TIMEOUT = 10 s
```

`success` = `<?xml version="1.0" encoding="UTF-8"?>` + the envelope of "IAM/STS wire", exactly, no whitespace between elements. `QueryRoute::call`: service from the headers; `RequestId` and `PeerInfo` from the extensions (missing → `InternalError`); `Params::parse(uri.query(), body ≤ QUERY_BODY_LIMIT)`; `Version` present and ≠ `service.version()` → 400 `InvalidAction`; `Action` missing → 400 `MissingAction`; `identities.caller(..)` (an `S3Error` is turned into the envelope through the code map of `rewrap_s3_error`); for `Iam`: caller ≠ `Root` → 403 `AccessDenied` "User: <caller ARN> is not authorized to perform: iam:<Action>"; `iam_api::dispatch` (STS dispatch arrives in Task 14; until then every STS action → `not_implemented`); unknown action → `not_implemented("IAM action <name>")`. The route always returns `Ok`: status, `content-type: text/xml`, `x-amzn-requestid`, body from `success`/`failure`. Secrets never enter a `QueryError` message or a log field; the route logs `action`, `status` and entity names only.

HTTP layer (`server.rs`): `s3_config` sets `sig_v4_allowed_services = ["s3", "sts", "iam"]` and `custom_route_max_body_size = Some(QUERY_BODY_LIMIT as u64)`; `builder.set_route(QueryRoute::new(identities.clone()))`. In `HttpService::call`, when `query_service(req.headers())` is `Some(service)`: insert `RequestId(request_id)`; `buffer_query_body` — declared `Content-Length` above the limit, or more bytes than the limit → 400 envelope `ValidationError` "Request body is too large", `Connection: close`; not complete within the timeout → 408 `RequestTimeout`, `Connection: close`; otherwise, when `x-amz-content-sha256` is absent, insert the lower-hex SHA-256 of the bytes (`s3s::crypto::Sha256`) and pass the bytes on as the body; after `s3.call`, a response with status ≥ 400 whose body `rewrap_s3_error` accepts is replaced (`content-type: text/xml`, new `content-length`) and `stamp_error_body` is skipped; `x-amzn-requestid` is added next to `x-amz-request-id`.

User actions (`Path` and `PathPrefix` accepted only as `/`, else `not_implemented`; names validated against the limits in Global Constraints → 400 `ValidationError`):

| Action | Parameters | Result | Errors |
|---|---|---|---|
| CreateUser | `UserName`, [`Path`] | `<User><Path>/</Path><UserName/><UserId/><Arn/><CreateDate/></User>` | 409 `EntityAlreadyExists` "User with name <n> already exists." |
| GetUser | `UserName` (required here) | the same `User` | 404 `NoSuchEntity` "The user with name <n> cannot be found." |
| DeleteUser | `UserName` | none | 404 `NoSuchEntity`; 409 `DeleteConflict` |
| ListUsers | [`PathPrefix`], [`MaxItems` 1–1000, default 100], [`Marker`] | `<Users><member>…User…</member>…</Users><IsTruncated>true\|false</IsTruncated>[<Marker>…</Marker>]` | 400 `ValidationError` for `MaxItems` out of range |

`Marker` is `Page::next` verbatim.

Harness (`conformance/src/lib.rs`): `Target` gains `pub iam: aws_sdk_iam::Client`, `pub sts: aws_sdk_sts::Client` (Mucket: the API endpoint, region `us-east-1`, root credentials; AWS: from the shared config), and:

```rust
#[derive(Clone, Debug)] pub struct Creds { pub access_key: String, pub secret_key: String, pub session_token: Option<String> }
impl Target {
    pub fn s3_as(&self, creds: &Creds) -> aws_sdk_s3::Client;   pub fn iam_as(&self, creds: &Creds) -> aws_sdk_iam::Client;
    pub fn sts_as(&self, creds: &Creds) -> aws_sdk_sts::Client; pub fn raw_as(&self, creds: &Creds) -> RawClient;
    pub fn raw_iam(&self) -> RawClient;  pub fn raw_sts(&self) -> RawClient;   // endpoint and signing name of the service; AWS: https://iam.amazonaws.com
                                                                               // (region us-east-1) and https://sts.<region>.amazonaws.com
    pub async fn eventually<T, E: std::fmt::Debug, F: Future<Output = Result<T, E>>>(&self, what: &str, attempt: impl FnMut() -> F) -> T;
    // Mucket: one attempt, panic on Err. AWS: every 2 s for up to 60 s
    pub async fn create_user(&self) -> String;                  // "mucket-u-" + 12 hex chars
    pub async fn destroy_user(&self, name: &str);               // inline policies, access keys (from Task 12 on), then the user; NoSuchEntity ignored
}
impl RawRequest { pub fn form(self, pairs: &[(&str, &str)]) -> Self; }   // urlencoded body, content-type application/x-www-form-urlencoded; charset=utf-8
impl RawResponse { pub fn query_error(&self) -> Option<(String, String)>; }   // (Code, Message) of ErrorResponse/Error
// a RawClient whose signing name is not "s3" signs with PayloadChecksumKind::NoHeader and sends no x-amz-content-sha256, like botocore
```

- [ ] **Step 1: Failing unit tests** in `query.rs`: `service_from_authorization` (`AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261127/us-east-1/iam/aws4_request, SignedHeaders=host;x-amz-date, Signature=ab` → `Iam`; `…/sts/aws4_request` → `Sts`; `…/s3/aws4_request` → `None`; an access key containing `/` → still `Iam`; no header, two headers, `AWS AKID:sig` → `None`); `params_merge` (query `Action=A&X=1`, body `X=2&Y=%7B%22a%22%3A1%7D` → `X` = `2`, `Y` = `{"a":1}`; `require("Z")` → 400 `ValidationError`; `only(&["X"])` → 501 naming `Y`); `envelopes_are_exact` (`success(Iam, "DeleteUser", None, "R1")` == `<?xml version="1.0" encoding="UTF-8"?><DeleteUserResponse xmlns="https://iam.amazonaws.com/doc/2010-05-08/"><ResponseMetadata><RequestId>R1</RequestId></ResponseMetadata></DeleteUserResponse>`; with `Some("<A>1</A>")` the `<DeleteUserResult><A>1</A></DeleteUserResult>` precedes `ResponseMetadata`; `failure(Sts, &QueryError::new(FORBIDDEN, "AccessDenied", "no <b>"), "R2")` == `…<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>no &lt;b&gt;</Message></Error><RequestId>R2</RequestId></ErrorResponse>`; a 500 has `<Type>Receiver</Type>`); `rewrap_maps_codes` (S3 `InvalidAccessKeyId` 403 → 403 `InvalidClientTokenId`; `SignatureDoesNotMatch` kept; `ExpiredToken` 400 → 403; a `ListAllMyBucketsResult` document → `None`); `iso8601_format` (`UNIX_EPOCH + 1.9 s` → `1970-01-01T00:00:01Z`).
- [ ] **Step 2: Failing server tests** (`hardening.rs`, raw TCP with the helpers of `common`): `oversized_iam_body_is_refused` (signed-looking `Authorization` with scope `…/iam/aws4_request`, `Content-Length: 50000` → `400` with `<Code>ValidationError</Code>` in an `ErrorResponse`, connection closed, before 50,000 bytes are sent); `slow_iam_body_times_out` (`set_query_body_timeout(200 ms)`; headers plus half the declared body, then silence → `408` within 2 s).
- [ ] **Step 3: Failing conformance tests** (`iam.rs`; every case `ops = []`):

```rust
#[tokio::test] async fn user_lifecycle() {
    // create_user (SDK) → user_name, path "/", arn == "arn:aws:iam::<acct>:user/<name>", user_id starts with "AIDA", create_date within 5 min of now;
    // get_user equals it; list_users (all pages) contains the name once; create again → EntityAlreadyExists (409);
    // delete → Ok; get → NoSuchEntity (404); delete again → NoSuchEntity
}
#[tokio::test] async fn iam_wire_format() {
    // raw_iam POST / form [Action=CreateUser, Version=2010-05-08, UserName=<n>] (no x-amz-content-sha256) → 200, content-type text/xml,
    //   root CreateUserResponse in namespace https://iam.amazonaws.com/doc/2010-05-08/, CreateUserResult/User/UserName == n,
    //   ResponseMetadata/RequestId non-empty.  The same action as GET /?Action=GetUser&Version=2010-05-08&UserName=<n> → 200.
    // GetUser of an unknown name → 404, root ErrorResponse, Error/Type "Sender", Error/Code "NoSuchEntity", Error/Message non-empty, RequestId non-empty
}
#[tokio::test] async fn iam_request_with_tampered_body_is_rejected() {
    // raw_iam CreateUser signed over body A (payload_hash = sha256 hex of A, sent without the header) but sent with body B naming another user → 403,
    //   query_error code "SignatureDoesNotMatch"; signed with a wrong secret → 403 "SignatureDoesNotMatch";
    //   signed with an unknown access key → 403 "InvalidClientTokenId"; get_user of both names → NoSuchEntity
}
#[tokio::test] async fn iam_validation() {
    // UserName of 65 chars, "a b", "" → 400 "ValidationError"; ListUsers MaxItems=0 and 1001 → 400 "ValidationError"
}
#[tokio::test] async fn list_users_pagination() {
    // 3 users; raw ListUsers MaxItems=1 following Marker until IsTruncated is false → each of the 3 names seen exactly once, every page ≤ 1 member
}
#[tokio::test] async fn iam_subset_current_behavior() {            // Mucket only; deviation iam-sts-subset
    // Action=CreateGroup → 501, code "NotImplemented"; CreateUser with Path=/dept/ → 501; with Tags.member.1.Key=k → 501; GetUser without UserName → 400;
    // an unsigned POST / with the CreateUser form → status 4xx in S3 error shape, and the user does not exist
}
```

Deviation: `iam-sts-subset: Mucket implements only the IAM actions for users, access keys, roles and their inline policies and the STS actions GetCallerIdentity, GetSessionToken and AssumeRole, callable for IAM by the root credentials only, with paths other than /, tags, permission boundaries, managed policies and MFA parameters refused; every other action or parameter answers 501 NotImplemented in the query error envelope (AWS answers 400 InvalidAction for unknown actions), and an unsigned IAM or STS request is answered as an S3 request`.

- [ ] **Step 4: Run** `cargo test -p mucket-iam query && cargo test -p mucket --test hardening iam && cargo test -p conformance --test iam` → FAIL.
- [ ] **Step 5: Implement** the Interfaces block and the table.
- [ ] **Step 6: Run** → PASS; `cargo test --workspace` → PASS; `git diff Cargo.lock` shows only `aws-sdk-iam` added (and `aws-sdk-sts`'s dependents list). fmt + clippy.
- [ ] **Step 7: Docs.** README: the `iam-sts-subset` line. `# source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreateUser.html` on `user_lifecycle`, `iam_wire_format`; `# unverified:` on `iam_request_with_tampered_body_is_rejected` ("SignatureDoesNotMatch and InvalidClientTokenId, 403"), `iam_validation`, `list_users_pagination` ("Marker protocol").
- [ ] **Step 8: Commit** `feat(iam): IAM query protocol with verified signatures; user operations`.

---

### Task 12: Access keys and inline user policies; S3 authorization for users

**Files:**
- Create: `conformance/tests/authz.rs`
- Modify: `crates/mucket-iam/src/iam_api.rs`, `conformance/src/lib.rs`, `conformance/tests/iam.rs`, `conformance/cases.toml`
- Test: `conformance/tests/{iam.rs,authz.rs}`

**Interfaces:**
- Consumes: `dispatch`, `Call`, `Params`, `QueryError`, `elem`, `iso8601` (Task 11); `Store::{create_access_key, delete_access_key, list_access_keys, put_policy, get_policy, delete_policy, list_policies}`, `Entity::User` (Task 3); `credentials::{access_key_id, secret_key}` (Task 5); `Policy::parse(.., PolicyKind::Identity, account)`, `to_json`, `ACCOUNT_PLACEHOLDER`, `MAX_IAM_POLICY_BYTES` (Task 1); `Access`/`Authz` (Task 9).
- Produces: seven more arms of `dispatch`, and in `iam_api.rs`

```rust
pub(crate) fn parse_document(text: &str, kind: PolicyKind<'_>, account_id: &str) -> Result<Policy, QueryError>;
// longer than MAX_IAM_POLICY_BYTES → 409 LimitExceeded "Maximum policy size of 10240 bytes exceeded"; PolicyError(m) → 400 MalformedPolicyDocument m
pub(crate) fn encode_document(policy: &Policy, account_id: &str) -> String;   // to_json(account_id), percent-encoded per RFC 3986 (unreserved kept)
// conformance/src/lib.rs
pub struct TestUser { pub name: String, pub creds: Creds }
impl Target { pub async fn fresh_user(&self) -> TestUser;                                  // create_user + CreateAccessKey
              pub async fn put_user_policy(&self, user: &str, statements_json: &str); }   // policy "p", Version 2012-10-17
```

| Action | Parameters | Result | Errors |
|---|---|---|---|
| CreateAccessKey | `UserName` (required here) | `<AccessKey><UserName/><AccessKeyId/><Status>Active</Status><SecretAccessKey/><CreateDate/></AccessKey>` | 404 `NoSuchEntity`; 409 `LimitExceeded` "Cannot exceed quota for AccessKeysPerUser: 2" |
| DeleteAccessKey | `UserName` (required here), `AccessKeyId` | none | 404 `NoSuchEntity` "The Access Key with id <id> cannot be found." |
| ListAccessKeys | `UserName` (required here), [`MaxItems`], [`Marker`] | `<UserName/><AccessKeyMetadata><member><UserName/><AccessKeyId/><Status>Active</Status><CreateDate/></member>…</AccessKeyMetadata><IsTruncated/>[<Marker/>]` | 404 `NoSuchEntity` |
| PutUserPolicy | `UserName`, `PolicyName`, `PolicyDocument` | none | 404; 400 `MalformedPolicyDocument`; 409 `LimitExceeded` |
| GetUserPolicy | `UserName`, `PolicyName` | `<UserName/><PolicyName/><PolicyDocument>encode_document</PolicyDocument>` | 404 `NoSuchEntity` "The user policy with name <p> cannot be found." |
| DeleteUserPolicy | `UserName`, `PolicyName` | none | 404 |
| ListUserPolicies | `UserName`, [`MaxItems`], [`Marker`] | `<PolicyNames><member>name</member>…</PolicyNames><IsTruncated/>[<Marker/>]` | 404 |

The secret key appears in the `CreateAccessKey` response and nowhere else. `PutUserPolicy` stores `parse_document(..)?.to_json(ACCOUNT_PLACEHOLDER)`.

- [ ] **Step 1: Failing conformance tests.** `iam.rs` (`ops = []`):

```rust
#[tokio::test] async fn access_key_lifecycle() {
    // create_access_key → id starts "AKIA", 20 chars; secret 40 chars; status Active; list_access_keys → that id, no secret in the raw body;
    // a second key → Ok; a third → LimitExceeded (409); delete one → list has one; delete an unknown id → NoSuchEntity; for an unknown user → NoSuchEntity
}
#[tokio::test] async fn user_policy_lifecycle() {
    // put_user_policy p1 (Allow s3:GetObject on arn:aws:s3:::x/*); get → policy_name p1 and a document that, percent-decoded and parsed as JSON,
    // has that Action and Resource; list_user_policies → ["p1"]; put p1 again with another Action → get shows it, list still one;
    // delete → get NoSuchEntity; delete again → NoSuchEntity; put for an unknown user → NoSuchEntity
}
#[tokio::test] async fn put_user_policy_rejects_malformed() {
    // each → 400 "MalformedPolicyDocument": "not json"; a statement with a Principal; no Statement; Effect "Permit"
}
#[tokio::test] async fn put_user_policy_rejects_unsupported() {     // Mucket only; deviation policy-reduced-language
    // Condition {"ForAllValues:StringEquals":{"aws:TagKeys":["a"]}}; {"StringEquals":{"aws:RequestedRegion":"us-east-1"}}; Resource with ${aws:userid} → 400 "MalformedPolicyDocument"
}
#[tokio::test] async fn delete_user_with_keys_or_policies_conflicts() {
    // user with a key → delete_user → DeleteConflict (409); delete the key, add a policy → DeleteConflict; delete the policy → Ok
}
#[tokio::test] async fn iam_is_root_only() {
    // u = fresh_user (no policies): iam_as(u).list_users, create_user, create_access_key for itself → AccessDenied (403) each (t.eventually for the key to work);
    // no user was created
}
```

`authz.rs` (bucket + objects created by root; `u = fresh_user()`; `s3 = t.s3_as(&u.creds)`; each expectation after a policy change through `t.eventually`):

```rust
#[tokio::test] async fn user_without_policy_is_denied() {         // ops GetObject, PutObject, ListObjectsV2, ListBuckets, HeadBucket
    // every call → 403 "AccessDenied"
}
#[tokio::test] async fn user_identity_policy_grants() {           // ops GetObject, PutObject, DeleteObject, ListObjectsV2, HeadObject
    // Allow s3:GetObject on <b>/read/*, Allow s3:PutObject on <b>/write/*: GET read/a 200; HEAD read/a 200; GET write/a 403; PUT write/b 200;
    // PUT read/b 403; DELETE read/a 403; list 403
}
#[tokio::test] async fn user_list_with_prefix_condition() {       // ops ListObjectsV2, ListObjects, ListObjectVersions
    // Allow s3:ListBucket on <b> with StringLike s3:prefix "home/${aws:username}/*": list prefix home/<name>/ → 200; prefix home/other/ → 403; no prefix → 403;
    // ListObjectVersions → 403 (needs s3:ListBucketVersions); add it with the same condition → 200 for the same prefix
}
#[tokio::test] async fn user_bucket_policy_grant_needs_no_identity_policy() {   // ops PutBucketPolicy, GetObject
    // bucket policy Allow Principal <user ARN> s3:GetObject → GET 200; DeleteBucketPolicy → GET 403
}
#[tokio::test] async fn explicit_deny_overrides_for_user() {      // ops PutBucketPolicy, GetObject
    // identity Allow s3:* on *; bucket policy Deny Principal <user ARN> s3:GetObject on <b>/secret/* → GET secret/a 403, GET open/a 200;
    // the reverse (bucket Allow "account", identity Deny s3:GetObject) → 403
}
#[tokio::test] async fn user_missing_key_404_needs_list_bucket() {    // ops GetObject, HeadObject, GetObjectTagging, GetObjectAttributes
    // Allow s3:GetObject, s3:GetObjectTagging, s3:GetObjectAttributes on <b>/*: GET, HEAD, tagging, attributes of "nope" → 403;
    // add Allow s3:ListBucket on <b> → 404 ("NoSuchKey" where there is a body)
}
#[tokio::test] async fn version_actions_are_separate() {          // ops GetObject, DeleteObject, GetObjectTagging, PutObjectTagging
    // versioned bucket, key with versions V1, V2; Allow s3:GetObject, s3:DeleteObject, s3:GetObjectTagging on <b>/*:
    // GET k 200; GET k?versionId=V1 403; DELETE k?versionId=V1 403 (V1 still listed); tagging ?versionId=V1 403;
    // add s3:GetObjectVersion with StringEquals s3:VersionId V1 → GET ?versionId=V1 200, ?versionId=V2 403
}
#[tokio::test] async fn write_sub_permissions() {                 // ops PutObject, CreateMultipartUpload, GetObject
    // Allow s3:PutObject, s3:GetObject on <b>/*: PUT with x-amz-tagging a=1 → 403; plain PUT 200; add s3:PutObjectTagging → the tagged PUT 200;
    // GET of the tagged object has no x-amz-tagging-count until s3:GetObjectTagging is added (unverified).
    // Allow s3:PutObject with StringEquals s3:x-amz-storage-class STANDARD_IA: PUT with that class 200; with GLACIER 403; without the header 403
}
#[tokio::test] async fn bucket_level_actions_for_user() {
    // ops ListBuckets, GetBucketLocation, GetBucketVersioning, PutBucketVersioning, GetBucketTagging, PutBucketTagging, DeleteBucketTagging,
    //     ListMultipartUploads, ListParts, AbortMultipartUpload, UploadPart, CompleteMultipartUpload, GetBucketPolicy, GetPublicAccessBlock
    // one user, one statement added at a time; before it the call is 403, after it it succeeds: s3:ListAllMyBuckets on * → ListBuckets;
    // s3:GetBucketLocation; s3:GetBucketVersioning; s3:PutBucketVersioning; s3:GetBucketTagging; s3:PutBucketTagging (also DeleteBucketTagging);
    // s3:ListBucketMultipartUploads; s3:PutObject (CreateMultipartUpload, UploadPart, CompleteMultipartUpload); s3:ListMultipartUploadParts;
    // s3:AbortMultipartUpload; s3:GetBucketPolicy (404 NoSuchBucketPolicy instead of 403); s3:GetBucketPublicAccessBlock
}
#[tokio::test] async fn deleted_access_key_stops_working() {      // ops ListBuckets
    // delete the user's key → its S3 calls → 403 "InvalidAccessKeyId" (t.eventually)
}
```

- [ ] **Step 2: Run** `cargo test -p conformance --test iam --test authz` → FAIL.
- [ ] **Step 3: Implement** the table; `destroy_user` now removes policies and keys first.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Docs.** `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html` on `user_identity_policy_grants`, `version_actions_are_separate`, `bucket_level_actions_for_user`, `write_sub_permissions`; `# source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html` on `user_bucket_policy_grant_needs_no_identity_policy`, `explicit_deny_overrides_for_user`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html` on `user_missing_key_404_needs_list_bucket`; `# unverified:` on `user_list_with_prefix_condition` ("no prefix parameter → the key is absent → denied"), `deleted_access_key_stops_working`, `iam_is_root_only` ("AccessDenied 403 for a user without IAM permissions").
- [ ] **Step 6: Commit** `feat(iam): access keys and inline user policies`.

---

### Task 13: Roles and inline role policies

**Files:**
- Modify: `crates/mucket-iam/src/{iam_api.rs,identity.rs}`, `crates/mucket-s3/src/policy_ops.rs` (`check_principals_exist` delegates), `conformance/src/lib.rs`, `conformance/tests/iam.rs`, `conformance/cases.toml`
- Test: `conformance/tests/iam.rs`

**Interfaces:**
- Consumes: `dispatch`, `parse_document`, `encode_document` (Tasks 11–12); `Store::{create_role, get_role, delete_role, list_roles, put_policy, get_policy, delete_policy, list_policies, get_user}`, `NewRole`, `Entity::Role` (Task 3); `credentials::role_id`, `role_arn` (Tasks 4–5); `PolicyKind::Trust`, `Policy::named_principals`, `PrincipalRef` (Task 1).
- Produces: eight more arms of `dispatch`, and

```rust
// identity.rs
pub async fn missing_principal(store: &Store, policy: &Policy) -> Result<Option<String>, StoreError>;
// the first User(n) without a user or Role(n) / Session { role: n, .. } without a role, as its name; None when all exist
// conformance/src/lib.rs
impl Target { pub async fn fresh_role(&self, trust_statements_json: &str) -> String;     // "mucket-r-" + 12 hex chars; returns the role name
              pub async fn put_role_policy(&self, role: &str, statements_json: &str);
              pub async fn destroy_role(&self, name: &str);                               // inline policies, then the role; NoSuchEntity ignored
              pub fn role_arn(&self, name: &str) -> String; pub fn user_arn(&self, name: &str) -> String; }
```

| Action | Parameters | Result | Errors |
|---|---|---|---|
| CreateRole | `RoleName`, `AssumeRolePolicyDocument`, [`Description` ≤ 1000 chars], [`MaxSessionDuration` 3600–43200, default 3600], [`Path`] | `<Role><Path>/</Path><RoleName/><RoleId/><Arn/><CreateDate/><AssumeRolePolicyDocument>encode_document</AssumeRolePolicyDocument>[<Description/>]<MaxSessionDuration/></Role>` | 409 `EntityAlreadyExists` "Role with name <n> already exists."; 400 `MalformedPolicyDocument` (also "Invalid principal in policy" when `missing_principal` is `Some`); 400 `ValidationError` |
| GetRole | `RoleName` | the same `Role` | 404 `NoSuchEntity` "The role with name <n> cannot be found." |
| DeleteRole | `RoleName` | none | 404; 409 `DeleteConflict` "Cannot delete entity, must delete policies first." |
| ListRoles | [`PathPrefix`], [`MaxItems`], [`Marker`] | `<Roles><member>…Role…</member>…</Roles><IsTruncated/>[<Marker/>]` | |
| PutRolePolicy / GetRolePolicy / DeleteRolePolicy / ListRolePolicies | as the user-policy actions with `RoleName` | as there, with `<RoleName/>` | as there; "The role policy with name <p> cannot be found." |

`RoleId` starts with `AROA`. The trust policy is stored as `to_json(ACCOUNT_PLACEHOLDER)`. `check_principals_exist` (mucket-s3) becomes a wrapper over `missing_principal`.

- [ ] **Step 1: Failing conformance tests** (`iam.rs`, `ops = []`; `trust_root` = `Allow` `Principal {"AWS":"arn:aws:iam::<acct>:root"}` `sts:AssumeRole`):

```rust
#[tokio::test] async fn role_lifecycle() {
    // create_role(trust_root, description "d", max_session_duration 7200) → role_name, path "/", arn == arn:aws:iam::<acct>:role/<name>, role_id starts "AROA",
    //   max_session_duration 7200, description "d", assume_role_policy_document percent-decodes to JSON whose statement has Action "sts:AssumeRole";
    // get_role equal; list_roles (all pages) contains it; create again → EntityAlreadyExists; delete → Ok; get → NoSuchEntity
}
#[tokio::test] async fn role_policy_lifecycle() { /* put/get/list/delete as user_policy_lifecycle; delete_role with a policy → DeleteConflict (409) */ }
#[tokio::test] async fn create_role_rejects_bad_trust_policy() {
    // each → 400 "MalformedPolicyDocument": "not json"; a statement without Principal; with a Resource; Action "s3:GetObject";
    // Principal {"AWS":"arn:aws:iam::<acct>:user/mucket-u-doesnotexist"}.  No role was created
}
#[tokio::test] async fn create_role_limits() {
    // MaxSessionDuration 3599 and 43201 → 400 "ValidationError"; RoleName of 65 chars → 400 "ValidationError"; default MaxSessionDuration is 3600
}
#[tokio::test] async fn create_role_rejects_unsupported_trust() {   // Mucket only; deviation policy-reduced-language
    // Principal {"Service":"ec2.amazonaws.com"}; {"Federated":"cognito-identity.amazonaws.com"}; Action "sts:AssumeRoleWithWebIdentity";
    // Condition {"StringEquals":{"sts:ExternalId":"x"}} → 400 "MalformedPolicyDocument"
}
```

- [ ] **Step 2: Run** `cargo test -p conformance --test iam role` → FAIL.
- [ ] **Step 3: Implement** the table and helpers.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Docs.** `# source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreateRole.html` on `role_lifecycle`, `create_role_limits`; `# unverified:` on `create_role_rejects_bad_trust_policy`.
- [ ] **Step 6: Commit** `feat(iam): roles and inline role policies`.

---

### Task 14: STS — GetCallerIdentity, GetSessionToken, AssumeRole; temporary credentials on S3 and in presigned URLs

**Files:**
- Create: `crates/mucket-iam/src/sts_api.rs`, `conformance/tests/sts.rs`
- Modify: `crates/mucket-iam/src/{lib.rs,route.rs}`, `crates/mucket/src/main.rs`, `conformance/src/lib.rs`, `conformance/tests/authz.rs`, `conformance/cases.toml`, `README.md`
- Test: unit test in `main.rs`; `conformance/tests/{sts.rs,authz.rs}`

**Interfaces:**
- Consumes: `Call`, `Params`, `QueryError`, `elem`, `iso8601`, `parse_document` (Tasks 11–12); `may_assume`, `Caller`, `Context`, `Decision` (Task 2); `Store::{get_role, create_session, purge_expired_sessions, set_session_expiry}`, `NewSession`, `SessionOwner` (Task 3); `credentials::{temp_access_key_id, secret_key, session_token}`, `role_arn`, `session_arn`, `root_arn`, `user_arn` (Tasks 4–5); `PolicyKind::{Trust, Session}`, `MAX_SESSION_POLICY_CHARS`, `ACCOUNT_PLACEHOLDER`.
- Produces:

```rust
// sts_api.rs
pub(crate) async fn dispatch(call: &Call<'_>, action: &str) -> Result<Option<String>, QueryError>;
// main.rs
const SESSION_RETENTION: Duration = Duration::from_secs(7 * 24 * 3600);
fn session_purge_cutoff(now: SystemTime) -> SystemTime;      // now - SESSION_RETENTION; collect_garbage calls purge_expired_sessions with it on every tick
// conformance/src/lib.rs
impl Target {
    pub async fn assume_role(&self, as_creds: &Creds, role: &str, session: &str, policy: Option<&str>) -> Result<Creds, aws_sdk_sts::Error>;
    pub async fn session_token(&self, as_creds: &Creds) -> Creds;                 // GetSessionToken, 900 s
    pub async fn expire_session(&self, creds: &Creds) -> bool;                    // Decision 14; false = the case must return early
    pub async fn purge_sessions(&self);                                           // Mucket: Store::purge_expired_sessions(now); AWS: no-op
    pub async fn presign_get(&self, creds: &Creds, bucket: &str, key: &str, expires: Duration) -> String;   // SDK presigning, path-style
}
// the in-process server keeps its Store: InProcess { addr, store, _data_dir }
```

| Action | Rules | Result |
|---|---|---|
| GetCallerIdentity | any authenticated caller; no parameters | `<Arn/><UserId/><Account/>`: root → root ARN, account id; user (also through GetSessionToken) → user ARN, its `AIDA…` id; role session → session ARN, `<AROA… id>:<session>` |
| GetSessionToken | caller must be `User { temporary: false }`: `Root` → 403 `AccessDenied` "GetSessionToken with the root credentials is not supported"; a session → 403 `AccessDenied` "Cannot call GetSessionToken with session credentials". `DurationSeconds` 900–129,600 (default 43,200) else 400 `ValidationError` | `<Credentials><AccessKeyId/><SecretAccessKey/><SessionToken/><Expiration/></Credentials>` |
| AssumeRole | `RoleArn`, `RoleSessionName` (2–64 chars of the name set, else 400 `ValidationError`); `RoleArn` not `arn:aws:iam::<this account>:role/<name>` or role unknown → 403 `AccessDenied`; `DurationSeconds` 900–43,200 (default 3,600) else 400 `ValidationError`; above the role's `max_session_secs` → 400 `ValidationError` "The requested DurationSeconds exceeds the MaxSessionDuration set for this role."; caller is a role session and duration > 3,600 → 400 `ValidationError`; `Policy` longer than 2,048 chars → 400 `PackedPolicyTooLarge`, else `parse_document(.., Session, ..)`; `may_assume(caller, trust, role ARN, ..) != Allow` → 403 `AccessDenied` "User: <caller ARN> is not authorized to perform: sts:AssumeRole on resource: <role ARN>" | `<AssumedRoleUser><AssumedRoleId>AROA…:<session></AssumedRoleId><Arn>session ARN</Arn></AssumedRoleUser><Credentials>…</Credentials><PackedPolicySize>0</PackedPolicySize>` |

`Expiration` = `iso8601(now + duration)`; the stored session has the same instant. The access key is `ASIA…`, the token `SessionToken.token`; only its SHA-256 and the plaintext secret are stored. Every other STS action or parameter → `not_implemented`. Token validation on S3 was built in Tasks 5 and 9; this task pins it end to end.

- [ ] **Step 1: Failing unit test** in `main.rs`: `session_purge_cutoff_is_seven_days` (`session_purge_cutoff(UNIX_EPOCH + 8 days) == UNIX_EPOCH + 1 day`).
- [ ] **Step 2: Failing conformance tests** (`sts.rs`; `ops` = the S3 operations each test calls; `u = fresh_user()`):

```rust
#[tokio::test] async fn caller_identity_for_each_principal() {     // ops []
    // target credentials → account == t.account_id, arn non-empty (Mucket: exactly arn:aws:iam::<acct>:root, user_id == account id);
    // u → arn == user ARN, user_id starts "AIDA"; session_token(u) → the same arn and user_id;
    // assume_role(u, r, "sess1") → arn == arn:aws:sts::<acct>:assumed-role/<r>/sess1, user_id == "<role_id>:sess1"
}
#[tokio::test] async fn session_token_has_the_users_permissions() {    // ops GetObject, PutObject
    // u may s3:GetObject on <b>/*; c = session_token(u): access key starts "ASIA", token non-empty; s3_as(c) GET → 200, PUT → 403;
    // iam_as(c).list_users → AccessDenied; sts_as(c).get_session_token → AccessDenied (403)
}
#[tokio::test] async fn get_session_token_as_root_current_behavior() {  // Mucket only; deviation sts-root-session; ops []
    // t.sts.get_session_token → AccessDenied (403)
}
#[tokio::test] async fn assume_role_named_directly() {              // ops GetObject, PutObject
    // role r trusts <u ARN> (no identity policy on u), role policy Allow s3:GetObject on <b>/*: assume_role(u) → Ok, access key "ASIA…",
    // expiration within 3600 s ± 60 s of now; s3 GET 200, PUT 403; a second user → AccessDenied (403)
}
#[tokio::test] async fn assume_role_through_account_trust() {       // ops []
    // role r trusts the account: u without policy → AccessDenied; u with Allow sts:AssumeRole on <r ARN> → Ok; on another role's ARN → AccessDenied;
    // u with that Allow plus Deny sts:AssumeRole on * → AccessDenied
}
#[tokio::test] async fn assume_role_refusals_and_limits() {         // ops []
    // unknown role ARN → AccessDenied (403); RoleSessionName "a" and one with a space → ValidationError (400); DurationSeconds 899 and 43201 → 400;
    // 7200 on a role with MaxSessionDuration 3600 → 400; 7200 on a role with 7200 → Ok with that expiration;
    // Policy "not json" → MalformedPolicyDocument (400); a 2,100-char policy → PackedPolicyTooLarge (400)
}
#[tokio::test] async fn session_policy_narrows_role() {             // ops GetObject, PutObject, PutBucketPolicy
    // role policy Allow s3:* on <b>/*; session policy Allow s3:GetObject on <b>/a/*: GET a/x 200; GET b/x 403; PUT a/y 403.
    // bucket policy Allow Principal <role ARN> s3:PutObject → PUT a/y still 403; Principal <session ARN> → PUT a/y 200
}
#[tokio::test] async fn temporary_credentials_need_their_token() {  // ops GetObject
    // c = assume_role(..): raw GET signed with c's key and secret but no token → 400 "InvalidToken"; with another session's token → 400 "InvalidToken";
    // with the right token → 200; the user's long-term key with a session's token → 400 "InvalidToken" (unverified)
}
#[tokio::test] async fn expired_session_is_refused_everywhere() {   // ops GetObject
    // c = assume_role(..); if !expire_session(&c) { return }; S3 GET with c → 400 "ExpiredToken"; sts_as(c).get_caller_identity → ExpiredToken (403);
    // a session created afterwards works
}
#[tokio::test] async fn presigned_url_with_temporary_credentials() {    // ops GetObject
    // url = presign_get(c, b, k, 1 h): contains X-Amz-Security-Token; unsigned GET url → 200 with the bytes;
    // the url with the X-Amz-Security-Token pair removed → 403 or 400, not 200
}
#[tokio::test] async fn presigned_url_dies_with_session() {         // ops GetObject
    // url = presign_get(c, b, k, 1 h) → 200; if !expire_session(&c) { return }; GET url → 400 "ExpiredToken" although X-Amz-Expires has 59 min left
}
#[tokio::test] async fn session_ends_with_its_role_current_behavior() {     // Mucket only; ops GetObject; unverified
    // c = assume_role(u, r); delete r's policies and r → GET with c → 403 "InvalidAccessKeyId"
}
#[tokio::test] async fn long_expired_session_current_behavior() {   // Mucket only; deviation expired-session-retention; ops GetObject
    // c = assume_role(..); expire_session; purge_sessions → GET with c → 403 "InvalidAccessKeyId"
}
```

Deviations: `sts-root-session: Mucket answers 403 AccessDenied to GetSessionToken signed with the root credentials; AWS issues a session of up to one hour with root permissions` · `expired-session-retention: Mucket forgets a temporary credential 7 days after it expired and then answers 403 InvalidAccessKeyId; AWS keeps answering 400 ExpiredToken`.

- [ ] **Step 3: Run** `cargo test -p mucket --bin mucket session_purge && cargo test -p conformance --test sts` → FAIL.
- [ ] **Step 4: Implement.** `route.rs` dispatches `Sts` to `sts_api::dispatch` (no root-only gate).
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README: the two deviation lines. `# source: https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html` on the three `assume_role_*` cases and `session_policy_narrows_role`; `# source: https://docs.aws.amazon.com/STS/latest/APIReference/API_GetSessionToken.html` on `session_token_has_the_users_permissions`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html` on the two presigned cases; `# source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic_policy-eval-denyallow.html` on `session_policy_narrows_role`; `# unverified:` on `temporary_credentials_need_their_token` ("InvalidToken 400 for a missing or foreign token"), `expired_session_is_refused_everywhere` ("ExpiredToken: 400 on S3, 403 on STS").
- [ ] **Step 7: Commit** `feat(iam): STS GetCallerIdentity, GetSessionToken and AssumeRole`.

---

### Task 15: Per-key and per-source authorization — DeleteObjects and copy sources

**Files:**
- Modify: `crates/mucket-s3/src/{object_ops.rs,copy_ops.rs}`, `conformance/tests/authz.rs`, `conformance/cases.toml`
- Test: `conformance/tests/authz.rs`

**Interfaces:**
- Consumes: `authz`, `Authz::{decide, require, hide_missing_key}` (Task 9); `selector`, the DeleteObjects entry table, `open_copy_source`, `copy_source_location` (Plan 3); `ConditionKey::S3VersionId`.
- Produces: `open_copy_source(s3, authz: &Authz, source, conds)` — one more parameter; no other signature changes.

DeleteObjects: for each entry that passed Plan 3's validation, action = `s3:DeleteObjectVersion` when the entry has a `VersionId` (with `(S3VersionId, <id>)` in the context), else `s3:DeleteObject`; `authz.decide(&bucket, action, Some(key), ..) != Allow` → the entry is not sent to the store and yields `<Error>` with `Key`, `VersionId` as sent, `Code` `AccessDenied`, `Message` `Access Denied`; the others go to `Store::delete_objects` in one call; results keep request order; `Quiet` omits `Deleted` only. The response is `200` even when every entry was denied. Copy source (`open_copy_source`): after the source bucket was found and its expected-owner header checked, `authz.require(&source_bucket, "s3:GetObject" | "s3:GetObjectVersion", Some(key), ..)` (versioned when the source names a `versionId`), then the store read with `hide_missing_key(&source_bucket, ..)`.

- [ ] **Step 1: Failing conformance tests** (`authz.rs`):

```rust
#[tokio::test] async fn delete_objects_denies_per_key() {          // ops DeleteObjects
    // u: Allow s3:DeleteObject on <b>/a/*. Delete [a/1, b/1, a/2] → 200; Deleted keys == [a/1, a/2]; Errors == [{ Key b/1, Code "AccessDenied" }];
    // b/1 still readable by root, a/1 and a/2 gone.  Quiet: no Deleted, the same Errors
}
#[tokio::test] async fn delete_objects_all_denied_is_200() {       // ops DeleteObjects
    // u without s3:DeleteObject: Delete [x, y] → 200 with two AccessDenied errors, both objects still there
}
#[tokio::test] async fn delete_objects_version_entries_need_their_own_action() {   // ops DeleteObjects
    // versioned bucket, k with V1, V2; u: Allow s3:DeleteObject on <b>/*: Delete [(k, V1), k2] → Errors [{ Key k, VersionId V1, AccessDenied }], k2 deleted
    //   (a delete marker); add s3:DeleteObjectVersion → [(k, V1)] → Deleted { Key k, VersionId V1 }
}
#[tokio::test] async fn anonymous_delete_objects() {               // ops DeleteObjects, PutBucketPolicy; unverified
    // no policy: unsigned POST ?delete (Content-MD5 set) for [x] → 200 with one AccessDenied error; public policy Allow "*" s3:DeleteObject on <b>/x → Deleted [x]
}
#[tokio::test] async fn copy_requires_read_on_source() {           // ops CopyObject, PutBucketPolicy
    // u: Allow s3:PutObject on <dst>/*: copy <src>/k → <dst>/k → 403 "AccessDenied", destination absent; add Allow s3:GetObject on <src>/* → 200.
    // remove it; bucket policy on <src> Allow Principal <u ARN> s3:GetObject → 200; add Deny for <src>/k there → 403.
    // source "?versionId=V1" with only s3:GetObject → 403; with s3:GetObjectVersion → 200
}
#[tokio::test] async fn upload_part_copy_requires_read_on_source() {   // ops UploadPartCopy, CreateMultipartUpload
    // u: s3:PutObject on <dst>/*: UploadPartCopy from <src>/k → 403; with s3:GetObject on <src>/* → 200
}
#[tokio::test] async fn copy_of_missing_source_hides_absence() {   // ops CopyObject
    // u: s3:GetObject on <src>/*, s3:PutObject on <dst>/*: copy of <src>/nope → 403; with s3:ListBucket on <src> → 404 "NoSuchKey"
}
```

- [ ] **Step 2: Run** `cargo test -p conformance --test authz delete_objects && cargo test -p conformance --test authz copy` → FAIL.
- [ ] **Step 3: Implement** as described.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Docs.** `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html` on `copy_requires_read_on_source`, `upload_part_copy_requires_read_on_source`, `delete_objects_version_entries_need_their_own_action`; `# unverified:` on `delete_objects_denies_per_key` and `delete_objects_all_denied_is_200` ("200 with per-key AccessDenied errors"), `anonymous_delete_objects`, `copy_of_missing_source_hides_absence`.
- [ ] **Step 6: Commit** `feat(s3): per-key authorization in DeleteObjects and read authorization on copy sources`.

---

### Task 16: Restart and crash safety for identities, policies and sessions

Pins the restart-safety invariant (Global Constraints) with the real binary. No production code is expected beyond Tasks 1–15; a failure here is a defect in an earlier task, fixed in this task's commit.

**Files:**
- Create: `crates/mucket/tests/iam_restart.rs`
- Modify: `crates/mucket/Cargo.toml` (dev-dependencies `aws-sdk-iam`, `aws-sdk-sts`, both `{ version = "1", features = ["behavior-version-latest"] }`; the lock already has them)
- Test: `crates/mucket/tests/iam_restart.rs`

**Interfaces:**
- Consumes: the IAM, STS and S3 surface of Tasks 7–15 through the three SDK clients; `Store::open`, `Store::set_session_expiry` (on the data dir after the server process exited); `Mucket`, `client`, `free_addr` from `tests/common/mod.rs`; the `Settings` / `restart` helpers of `tests/multipart_restart.rs`, copied.
- Produces (test helpers only):

```rust
struct Clients { s3: aws_sdk_s3::Client, iam: aws_sdk_iam::Client, sts: aws_sdk_sts::Client }
fn clients(addr: SocketAddr, access_key: &str, secret_key: &str, token: Option<&str>) -> Clients;
async fn user_with_key(root: &Clients, name: &str, statements: &str) -> (String, String);       // access key, secret
async fn snapshot(root: &Clients, bucket: &str) -> Snapshot;   // PartialEq: users, their key ids and policy documents, roles with trust and policy
                                                               // documents, the bucket policy as serde_json::Value, the public access block
async fn code_of_get(s3: &aws_sdk_s3::Client, bucket: &str, key: &str) -> String;                // "200" or the error code
```

Every server runs with `MUCKET_ACCOUNT_ID=123456789012` unless a test says otherwise, and the default `fsync`.

- [ ] **Step 1: Failing process-level tests:**

```rust
async fn identities_survive_restart(stop: Signal) {
    // root: bucket b (objects pub/a, priv/a); DeletePublicAccessBlock then Put { RestrictPublicBuckets false, others true } after a public policy
    //   Allow "*" s3:GetObject on b/pub/* was stored; user alice (key K, policy Allow s3:GetObject on b/priv/*); user bob (key, no policy);
    //   role r trusting alice with policy Allow s3:PutObject on b/up/*; S = AssumeRole(alice, r, "s1", session policy Allow s3:PutObject on b/up/x);
    //   G = GetSessionToken(alice).  before = snapshot.  restart(stop)
    // snapshot == before; alice K: GET priv/a "200", PUT → "AccessDenied"; bob: GET priv/a "AccessDenied"; S: PUT up/x Ok, PUT up/y "AccessDenied",
    //   GetCallerIdentity arn ends ":assumed-role/r/s1"; G: GET priv/a "200"; unsigned GET pub/a 200, priv/a 403;
    //   root DeleteUser(alice) → DeleteConflict (state is intact, not just readable)
}
#[tokio::test] async fn identities_survive_sigkill() { identities_survive_restart(Signal::SIGKILL).await }
#[tokio::test] async fn identities_survive_sigterm() { identities_survive_restart(Signal::SIGTERM).await }
#[tokio::test] async fn expired_session_answers_expired_token_after_restart() {
    // S1, S2 = two AssumeRole sessions; SIGKILL; Store::open(data dir).set_session_expiry(S1's key, now - 1 s); drop the Store; restart:
    // S1 GET → "ExpiredToken"; S2 GET → "200"; a presigned GET made with S1 before the kill (expires 1 h) → 400
}
#[tokio::test] async fn deletes_survive_sigkill() {
    // user with key and policy, role with policy, bucket policy, a session; then: delete the key, the user policy, the bucket policy, the role
    // policy and the role; SIGKILL at once; restart: the key → "InvalidAccessKeyId"; GetUserPolicy, GetRole → NoSuchEntity;
    // GetBucketPolicy → NoSuchBucketPolicy; the role's session → "InvalidAccessKeyId"; DeleteUser → Ok
}
#[tokio::test] async fn account_id_change_rerenders_arns() {
    // account 111122223333: alice with key and a policy using ${aws:username}; role r trusting <alice ARN>; bucket policy Allow Principal <alice ARN>
    //   s3:GetObject on b/* with StringLike aws:PrincipalArn "arn:aws:iam::111122223333:user/ali*"; S = AssumeRole(alice, r).  SIGTERM.
    // restart with MUCKET_ACCOUNT_ID=444455556666: GetUser(alice).arn == arn:aws:iam::444455556666:user/alice; GetCallerIdentity(alice).account ==
    //   "444455556666"; GetRole(r) trust document names arn:aws:iam::444455556666:user/alice; GetBucketPolicy principal and condition value carry
    //   444455556666; alice GET b/k "200" (the grant still matches); AssumeRole(alice, arn:aws:iam::444455556666:role/r) Ok;
    //   AssumeRole with the old role ARN → AccessDenied; S still works and its GetCallerIdentity arn starts "arn:aws:sts::444455556666:";
    //   ListBuckets Owner.ID differs from the one before the restart
}
#[tokio::test] async fn root_credentials_are_not_stored() {
    // root secret "r00t-secret-0123456789abcdef"; create a user, a role, a session, a bucket policy; SIGTERM.
    // root_secret_is_not_on_disk: no file under the data dir contains the root secret or the root access key as bytes.
    // restart with other root credentials: the old root key → "InvalidAccessKeyId"; the user's key still works; the new root lists the same users
}
#[tokio::test] async fn sigkill_during_iam_churn_leaves_consistent_tables() {
    // 6 tasks for 2 s over 4 user names: create user / create key / put policy / delete policy / delete key / delete user (errors ignored), plus
    // AssumeRole in a loop; SIGKILL after 1 s; restart.  For every listed user: ListAccessKeys and ListUserPolicies succeed, every listed policy is
    // readable, every listed key authenticates (GetCallerIdentity names that user); every session whose AssumeRole was acknowledged authenticates.
    // Then delete everything through the API → ListUsers has none of the 4 names (no orphan row blocks a delete)
}
```

- [ ] **Step 2: Run** `cargo test -p mucket --test iam_restart` → fails to compile until the helpers exist; afterwards any failure is an invariant violation in Tasks 1–15.
- [ ] **Step 3: Implement** the helpers; fix what the tests expose.
- [ ] **Step 4: Run** → PASS (3 times: the churn test is randomized); `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `test: restart and crash safety of identities, policies and sessions`.

---

### Task 17: Operation table, README, spec

**Files:**
- Modify: `crates/mucket-s3/src/op_table.rs`, `README.md`, `docs/sizing.md`, `docs/superpowers/specs/2026-11-27-mucket-design.md`, `conformance/cases.toml` (only if the sweep finds a stale sentence)
- Test: `crates/mucket-s3/src/op_table.rs`, `conformance/tests/coverage.rs`

**Interfaces:**
- Consumes: `OP_TABLE`, `support`, `Support`; everything Tasks 1–16 shipped.
- Produces: `plan_four_surface` unit test.

- [ ] **Step 1: Failing test** in `op_table.rs`, next to `plan_three_surface`:

```rust
#[test]
fn plan_four_surface() {
    for op in ["DeleteBucketPolicy", "DeletePublicAccessBlock", "GetBucketPolicy", "GetBucketPolicyStatus", "GetPublicAccessBlock",
               "PutBucketPolicy", "PutPublicAccessBlock"] {
        assert_eq!(support(op), Some(Support::Implemented), "{op}");
    }
    for op in ["PutBucketAcl", "PutObjectAcl", "GetBucketAcl", "PutBucketOwnershipControls", "PostObject"] {
        assert_eq!(support(op), Some(Support::NotImplemented), "{op}");
    }
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-s3 --lib op_table` → PASS already if Tasks 7–8 flipped the seven (a failure means a flip was missed — fix it here).
- [ ] **Step 3: Sweep.** `grep -rn "reject_expected_owner\|RootAuth\|OWNER_ID" crates/` → nothing. `grep -rn -i "secret\|token" crates/*/src --include=*.rs | grep -i "tracing::\|info!\|warn!\|error!\|debug!"` → no log statement carries a secret key, session token or `Authorization` value. `grep -n "000000000000" crates/*/src` → only the default in `config.rs`. Every `Decision::Allow` in `crates/` outside tests is in `eval.rs` or a comparison.
- [ ] **Step 4: README.** Status list: the seven ops present, alphabetical. A section "Identities and policies" (8–12 sentences): root credentials from the environment, never stored; users, access keys, inline policies and roles through `aws iam --endpoint-url http://host:9000` (root credentials, region = `MUCKET_REGION`); temporary credentials through `aws sts get-session-token` / `assume-role`; the supported policy language in one sentence with a pointer to `policy-reduced-language`; bucket policies and Block Public Access; anonymous access; **security note**: access-key secrets are stored in plaintext in `meta.sqlite` because SigV4 needs them — protect the data directory like a credentials file; session tokens are stored hashed; expired sessions are purged after 7 days. `docs/sizing.md`: one line for the IAM/STS body buffer (≤ 40 KiB per connection before authentication, 40 MiB at 1,024 connections).
- [ ] **Step 5: Spec touch-ups** (`docs/superpowers/specs/2026-11-27-mucket-design.md`). §8 Identities, Root bullet: append "The root principal can always call Get/Put/DeleteBucketPolicy, as on AWS." §8 STS: after the GetSessionToken bullet add "Not available to the root credentials (they are never stored, so a root session could outlive their rotation)." §8 Request authentication, second bullet: replace "`S3Access` then requires" with "the authentication step shared by `S3Access` and the IAM/STS route then requires". §8 Policy evaluation: after the session-policy bullet add "A bucket-policy grant naming the role or the account is narrowed by the session policy; one naming the session, the user or `*` is not." and after the rejected-at-write bullet add "Policies are stored in a canonical form with the account id replaced by a placeholder, so a volume attached under another `MUCKET_ACCOUNT_ID` keeps its grants; reads return the canonical form." §11: the shipped-config sentence gains `default_public_access_block = "off"`. §12 known deviations, item 3: append "; principals matched by name; expired sessions forgotten after 7 days".
- [ ] **Step 6: Manual check, only if `aws` is on `PATH`** (skip silently otherwise; do not install it): against a locally started server run `aws iam create-user`, `create-access-key`, `put-user-policy`, `aws sts get-caller-identity`, `aws sts assume-role` with `--endpoint-url`, and note the CLI version and outcome in the commit message body. The Plan 6 smoke script automates this.
- [ ] **Step 7: Run** `cargo test --workspace` → PASS (`readme_lists_every_deviation`, `every_implemented_operation_has_a_case`, `no_case_is_marked_verified_yet`, `every_supported_op_has_an_action`). fmt + clippy. `scripts/docker-smoke.sh` and `scripts/bench.sh` are not changed.
- [ ] **Step 8: Commit** `docs: identities, policies and deviations; plan_four_surface`.
