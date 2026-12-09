# Mucket project review: local S3 mock

**Code reviewed:** `c41c295d6f777566dab270e5ff1cb01578aff31a` · **Review date:** 2026-12-08

**Scope:** Local development and testing with synthetic data, throwaway Mucket credentials, and trusted local clients. Review covers workspace code and tests, vendored protocol changes, packaging, CI, benchmark and conformance tooling. Production availability, hostile multi-tenancy, and long-term data retention are not acceptance criteria.

**Decision filter:** Preserve exact behavior specified in an existing design or explicitly accepted as a deviation. Keep bugs not explained by those decisions and prose that contradicts them. See [repair disposition](#repair-disposition) for current status; findings below describe the original code unless noted.

## Repair disposition

| Finding | Disposition |
|---|---|
| Local examples, website authorization prose, sizing, versioning, tags, framing, bootstrap, smoke isolation | Updated docs and generated deviations; runtime defaults unchanged. |
| Quoted-star ETags, selector-only browser POST, website `If-Range` | Behavior unchanged. [Sandbox probes](docs/aws-verification.md#8-after-the-run-plan-7) record AWS answers without declaring parity. |
| Unencoded list XML alters CR | Retracted: locked `quick-xml 0.42.0` already emits CR character references. Added ListObjects key and marker regression. |
| Bucket generation, `BlockPublicPolicy` | Bound handler refreshes and deletion to the authorized generation; check public-policy admission in the write transaction. |
| `/proc` health configuration, virtual-host health path | Treat empty flag as unset; resolve only relative paths; keep bucket object requests off the health shortcut. |
| IAM/STS basic-format `Date` | Use AWS’s [documented SigV4 timestamp format](https://docs.aws.amazon.com/general/latest/gr/sigv4-date-handling.html), scoped to IAM/STS. Repeat existing HTTP-date/missing-date controls; service-specific acceptance not yet replayed on AWS. |
| Store GC and lock lifetime, ambiguous bucket commit | Added pending write ownership and lock guards; preserve files on ambiguous commit. Reader pins unchanged. Narrowed fresh-path durability claims rather than claiming power-loss coverage. |
| Multipart identity and crash checker | Recheck the part blob IDs that supplied validation inputs. Require versioned ACK metadata and verify it on historical reads. Check foreign keys and orphan manifests. |
| GC/listing scale | GC handles one bucket’s prefixes at a time. ListBuckets projects name/date and applies cursor and page limit in SQLite; unpaginated responses still hold all matching results. |
| Conformance runners, spec probe, benchmark, ops generator | Track runner exits, validate Ceph inventory before promotion, distinguish skips from success, validate counts, record actual cache setup, and check vendored operation drift. |
| Dependencies | Bundled `libsqlite3-sys 0.39.1`, `pin-project-lite 0.2.19`, modern AWS SDK TLS only. Offline audit still reports two `serde_json` advisories (`raw_value` not enabled) and one `chrono` warning. |

No live AWS calls. Existing AWS observations remain unchanged.

## Is local-only intent clear?

Yes. [README introduction](README.md#L5) says local development and testing; [Security](README.md#security) calls Mucket a development tool and discloses plaintext credentials. Examples and wording send mixed signals: quick-start binds are not local-only, [README sizing](README.md#L122) says “Do not deploy below 256 MiB,” and [sizing notes](docs/sizing.md#L14) discuss “real deployments.” Keep benchmarks; label them as local container measurements, not production recommendations.

Suggested opening: **“Mucket is a local S3 mock for development and testing. Not for production workloads. Use synthetic data and throwaway Mucket credentials, never real AWS credentials.”**

## Fix first: local defaults and test fidelity

### Quick start exposes known demo credentials outside localhost

- [`README.md:30`](README.md#L30) publishes both Docker ports on all host interfaces with fixed root credentials. [`README.md:40`](README.md#L40) starts the bare binary with those credentials and [wildcard defaults](README.md#L76). [Docker examples](docs/docker.md#run) repeat the public host mappings.
- A copy-pasted local setup on a reachable host exposes its fixtures and root operations to other network clients. This matters even when credentials are throwaway.
- Bind Docker **host** port mappings to `127.0.0.1`; leave the container-side bind reachable from its port mapping. Set loopback API and website addresses in the source example. Publish the website port only in the website example. For Compose-based tests, use a private network without publishing ports when host access is unnecessary.

### Conditional writes confuse literal ETags with wildcards

- [`object_headers.rs:186`](crates/mucket-s3/src/object_headers.rs#L186) maps bare `*` and quoted `"*"` to the same value; [`object.rs:278`](crates/mucket-store/src/object.rs#L278) treats it as match-any. [`copy_ops.rs:47`](crates/mucket-s3/src/copy_ops.rs#L47) makes the same conversion for copy-source conditions.
- Application tests can miss failed preconditions: a conditional PUT or multipart completion can overwrite when a literal comparison fails. AWS behavior for quoted `"*"` was not verified in this review.
- Preserve wildcard and literal value separately. Keep existing weak-read-validator behavior, which has an explicit unit test. Pin AWS answers before asserting parity; cover quoted-wildcard writes and copies.

### Unencoded list XML: original finding retracted

- [`ser.rs`](vendor/s3s/src/xml/ser.rs) delegates to `BytesText::new`. Locked `quick-xml 0.42.0` escapes CR, so unencoded ListObjects preserves CR in keys and markers. Added parsed-value assertions for `Marker`, `Key`, and `NextMarker`; left serializer unchanged. Use `encoding-type=url` for XML-forbidden characters.

### S3 authorization uses a different bucket lookup from handlers

- [`access.rs:216`](crates/mucket-s3/src/access.rs#L216) loads the bucket for policy evaluation, then passes caller context without requiring a bucket-generation match. [`object_ops.rs:259`](crates/mucket-s3/src/object_ops.rs#L259) and [`bucket_ops.rs:140`](crates/mucket-s3/src/bucket_ops.rs#L140) resolve the name again. Storage guards only protect the handle the handler supplies.
- Parallel requests spanning bucket deletion and recreation can apply the old policy decision to the replacement. This is a mock correctness issue for concurrent fixture reuse, not a requirement to harden against untrusted tenants.
- Carry the authorized bucket ID/UUID through handlers and reject generation changes. Bind secondary decisions, such as copy-source access, to their own resource.

### Access-policy tests can get misleading results

| Finding | Impact and next step |
|---|---|
| [`BlockPublicPolicy` check is separate from the write](crates/mucket-s3/src/policy_ops.rs#L54) | Policy admission reads the flag before the [storage transaction](crates/mucket-store/src/bucket.rs#L354). Concurrent updates can commit a public policy after blocking was enabled. Enforce the check in the write transaction; cover concurrent policy setup. |
| [Website docs overstate what access policy gates](docs/s3-behavior.md#requests) | [Plan 5](docs/superpowers/plans/2026-11-27-mucket-05-cors-post-website.md#L151) specifies redirect resolution before object lookup; [regression test](crates/mucket-s3/src/website_serve.rs#L1428) pins redirects without a public grant. Preserve routing; clarify that object reads are policy-gated, not every configured redirect. |

### Conformance runners can report success after incomplete runs

| Check | Failure mode | Fix |
|---|---|---|
| [AWS verifier](scripts/aws-verify.sh#L170) | Only exit 124 is recorded as incomplete. [Final verdict](scripts/aws-verify.sh#L302) can miss runner failures and failures outside named cases. | Record every binary exit; distinguish failures, infrastructure errors, timeouts, and deliberate filters. |
| [Ceph s3-tests](scripts/s3-tests.sh#L238) | Non-timeout pytest infrastructure failures can look complete when JUnit exists. Update mode copies its baseline before checking final disposition. | Validate runner status and collection completeness before comparison or baseline replacement. |

These affect confidence in compatibility claims, not ordinary startup. Exercise failure paths with offline fixtures; no cloud access required.

## Next: local setup and narrower compatibility bugs

| Finding | Impact and next step |
|---|---|
| [Healthcheck misreads an empty server config flag](crates/mucket/src/server_args.rs#L36) | It resolves empty `--config=` as a directory. Absolute paths also unnecessarily depend on reading server cwd. Normalize first and resolve only relative paths; keep the documented fallback when a relative path needs an unreadable cwd. Port `0` needs the actual bound port. |
| [Health endpoint shadows a valid virtual-host key](crates/mucket/src/server.rs#L602) | Keep the early unauthenticated service probe. Its [path rationale](docs/superpowers/specs/2026-11-27-mucket-design.md#L125) only excludes path-style bucket names; it does not reserve `-/health` inside virtual-hosted buckets. Use the existing host classifier to leave bucket-scoped requests on the S3 path. |
| [IAM/STS `Date` fallback disagrees with verifier](crates/mucket/src/server.rs#L1084) | Precheck admits ISO-8601 basic `Date`, then the [HTTP-date parser](vendor/s3s/src/ops/signature.rs#L128) rejects it. Normal `x-amz-date` works. Verify AWS behavior or explicitly require `x-amz-date`; align verifier and error contract. |
| [Browser POST checksum selector disagrees with validation](crates/mucket-s3/src/post_ops.rs#L419) | Selector-only form reaches a [PUT-specific missing-claim error](crates/mucket-s3/src/checksum.rs#L519). AWS selector-only behavior is unverified. Keep refusal, return a form-specific error, and test it without changing verified checksum-value precedence. |
| [Website ranges ignore `If-Range`](crates/mucket-s3/src/website_serve.rs#L416) | Stale validator can make a client append newer bytes to an old partial download. Test full response on validator mismatch if supporting HTTP resume; AWS website parity not established. |

### Documentation corrections

| Reference | Correction |
|---|---|
| [Quick start](README.md#L35) | Show `mucket:dev` in the local-build run command. Unset inherited `AWS_SESSION_TOKEN` when switching to demo root credentials. |
| [Performance](README.md#L126) | Label historical baseline. Later [comparable warm GET runs](docs/benchmarks.md#readiness-check-2026-12-02) measured 1,083–1,104 MiB/s, versus the baseline's 1,262 MiB/s. |
| [S3 behavior](docs/s3-behavior.md) | Marker removal restores an object only if the promoted version contains data. Explicit-version tagged copies require `s3:GetObjectVersionTagging`. Distinguish bodyless HTTP/1.1 requests from unknown-length bodies. |
| [Bootstrap example](docs/bootstrap.md#L35) | Redirect-all replaces both index and error documents. Note that validation can reject stale principal references even when their declarations would otherwise be skipped. |
| [Client smoke](docs/testing.md#L17) | Isolation applies only without `ENDPOINT`. Endpoint mode creates resources on the named server under its root credentials; cleanup is best-effort. |

## Backlog: persistent fixtures, scale, and maintenance

### Storage guarantees

These remain source-level findings. Ordinary restart persistence matters for reusable fixtures. Rare filesystem faults and power loss do not block disposable local runs. [README](README.md#L21) and [configuration docs](docs/configuration.md#shutdown-durability-and-exit-codes) promise power-loss recovery; narrow that promise unless tested and supported.

| Finding | Scope and next step |
|---|---|
| [GC lacks ownership checks for pending writes](crates/mucket-store/src/blob.rs#L169) | GC can unlink aged active temp files. [Final-blob GC](crates/mucket-store/src/blob.rs#L394) can also race installs before metadata commit ([object](crates/mucket-store/src/object.rs#L635), [part](crates/mucket-store/src/multipart.rs#L400)). Install resets mtime; the one-hour default grace protects normal publication, not zero grace or an aged/stalled publication. Keep a lease through commit outcome and coordinate orphan-bucket cleanup with creation. |
| [Bucket creation cleans up after uncertain commit](crates/mucket-store/src/bucket.rs#L243) | WAL I/O failure can make commit outcome uncertain; unconditional cleanup can leave a recovered row without its directories. Preserve files after ambiguous commit, as [object PUT](crates/mucket-store/src/object.rs#L671) does. No filesystem fault injected. |
| [New data path ancestors are not synced](crates/mucket-store/src/open.rs#L101) | Power loss can make a newly created store unreachable on filesystems that do not persist those directory links through other syncs. Sync the parent chain or limit durability claims to durably provisioned paths. |
| [Store lock can be released while writes remain live](crates/mucket-store/src/open.rs#L44) | [Blocking work](crates/mucket-store/src/db.rs#L51) and live temp handles can outlast the last `Store`, letting a reopen overlap work or clear live temp files. Keep a shared lock guard for pending writes. Preserve the [intentional reader-pin lifetime](docs/superpowers/plans/2026-11-27-mucket-02-multipart-copy.md#L594); document that live readers must finish before reopen. |
| [Multipart completion rechecks ETags, not part identity](crates/mucket-store/src/multipart.rs#L824) | [Earlier validation](crates/mucket-s3/src/multipart_ops.rs#L795) can disagree with current parts if a replacement retains the same MD5 ETag but changes checked metadata or contents. Ordinary different-ETag replacements are rejected. Revalidate blob IDs or generations. |
| [Crash checker skips acknowledged versions without IDs](conformance/examples/crash_load.rs#L687) | A missing ID evades historical checks; [historical reads](conformance/examples/crash_load.rs#L1151) do not compare returned ID/ETag against journal. Require version IDs for applicable ACKs, compare metadata, and add `foreign_key_check` if maintaining crash guarantees. |

### Resource sizing and ancillary tools

- [`budget.rs:27`](crates/mucket/src/budget.rs#L27): document that auto sizing uses the process or controller limit, not every inherited ceiling. Clarify that the intentional 32-slot minimum can exceed the half-limit target; recommend explicit `max_connections` for nested caps.
- [`blob.rs:219`](crates/mucket-store/src/blob.rs#L219) and [`bucket_ops.rs:187`](crates/mucket-s3/src/bucket_ops.rs#L187): GC materializes all bucket prefix paths; listing collects full rows before pagination. Optimize when large fixture sets justify it.
- [`spec-probe.sh:293`](scripts/spec-probe.sh#L293): skipped workloads can count as passes and select untested memory limits. Separate pass/fail/skip. [`bench/src/main.rs:640`](bench/src/main.rs#L640) and [`bench/src/main.rs:690`](bench/src/main.rs#L690): zero keys can panic and zero delete workers can pass without work. Validate counts. [`bench.sh:423`](scripts/bench.sh#L423): label actual cache state, not requested state.
- [`gen-ops.sh:10`](scripts/gen-ops.sh#L10): generator reads registry source despite vendored dependency; current inventory matches. Generate from vendored trait and check drift in CI.

### Dependency maintenance

- Cached RustSec database `b5747e8b` (2026-12-07) flagged 10 advisories and two warnings. Keep bundled SQLite, which is a [design decision](docs/superpowers/specs/2026-11-27-mucket-design.md#metadata); update the affected version, not the storage design.
  - [`libsqlite3-sys 0.30.1`](Cargo.lock#L1817), [RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459): applies when opening state writable by a less-trusted local party. No remote S3 path established. Update to `>= 0.39.0` through `rusqlite`; check existing local volumes reopen.
  - Seven advisories affect legacy `h2`, `rustls`, and `rustls-webpki` in AWS SDK tooling, not the server's normal graph. Recheck the client graph after updating; lockfile presence alone does not establish reachability.
  - [`pin-project-lite 0.2.18`](Cargo.lock#L2169) is yanked. Refresh the pin. Two `serde_json` advisories require the absent `raw_value` feature, and `chrono` is flagged as unmaintained; neither is a verified defect in local mock behavior.

## Repair verification

- Workspace: `CONFORMANCE_TARGET=mucket cargo test --workspace --locked --offline --no-fail-fast` → 1,413 passed, 0 failed. Interim runs caught stale runbook/bootstrap fixtures and a health test that sent `Host: localhost` where virtual-host routing treated it as a bucket; final rerun passed with the live healthcheck’s socket-address host.
- Vendored suites: 970 unit and 31 integration tests passed; 5 ignored. Timestamp integration omitted because its fixture is not packaged. Workspace formatting, all-target Clippy, offline tooling fixtures, operation drift, and SQLite checks passed. Build still warns about vendored `parse_opt_query_joined` dead code.
- Reopened a disposable volume with the updated SQLite build after SIGKILL of the pre-upgrade server with a populated WAL. Old object bytes matched; new put/get/list/delete passed. No real filesystem fault injection or power-loss simulation.
- `cargo audit --no-fetch` still exits nonzero: `error: 2 vulnerabilities found!` and one warning. Both advisory matches require the disabled `serde_json/raw_value` feature.
- No live AWS, full Ceph suite, or fresh Docker image run. AWS parity for the observation-only probes remains open.

## Follow-up review repairs

| Finding | Repair |
|---|---|
| AWS verifier counted rejected logs, widened targeted reruns, and accepted incompatible output flags | Count results only from validated binaries; omit continuation for targeted or substring-filtered runs; reject incompatible output before AWS preflight. |
| Cancelled blob writes allowed retry or finish | Discard writer after cancellation; detached file worker retains temp lease through cleanup. |
| Ceph baseline promotion overwrote intervening edits | Compare starting snapshot under promotion lock; replace atomically only if unchanged. |
| Crash checker credited one version to multiple mutation ACKs or accepted wrong blob paths | Require distinct version IDs per versioned key and check canonical blob paths. |
| List XML test rejected harmless CRLF formatting | Assert parsed field values without constraining whitespace outside fields. |

Follow-up verification: 1,416 workspace tests passed on rerun after `default_public_access_block_applies_to_new_buckets` hit a loopback port collision. Crash journal, disk fixtures, offline AWS/Ceph runner fixtures, Clippy, and formatting passed. No live AWS, full Ceph, or Docker crash cycle run.

No changes to deferred S3 wire behavior. Live AWS parity remains unverified for the four follow-up cases in the [runbook](docs/aws-verification.md#8-after-the-run-plan-7).

## Original verification

The following ran before repairs, against the original code:

- Workspace tests: 1,390 passed, 0 failed; conformance against local Mucket. Nightly format check, workspace Clippy, all six isolated package checks, and locked offline release build passed. Build emitted one vendored dead-code warning (`parse_opt_query_joined`).
- Vendored tests: 970 unit and 31 integration tests passed; 5 ignored. Timestamp integration target omitted because its fixture is not packaged.
- Docker smoke against cached `mucket:dev-f387c94` passed. One `SIGKILL` cycle verified 204 acknowledged operations, SQLite integrity, and referenced blobs. One orphan remained within GC grace. No fresh image built; cached tag provenance not independently attested.
- Shell syntax, test-hook isolation, and Ceph comparator self-tests passed. `cargo audit --no-fetch` failed with `error: 10 vulnerabilities found!` and two warnings, scoped above.
- No AWS calls, CI dispatch, full Ceph suite, power-loss simulation, or vulnerability reproduction.
