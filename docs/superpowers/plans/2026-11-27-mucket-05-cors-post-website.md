# Mucket Plan 5 — CORS, POST Object, website endpoint

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build step 5 of spec §13: the bucket CORS configuration with preflight answered before authentication and CORS headers on every response to a matching cross-origin request; POST Object (browser form upload) with a verified SigV4 policy document, streamed through PutObject's write path; the bucket website configuration, the second listener that serves it anonymously through the policy engine, and the per-object `x-amz-website-redirect-location` — every status, header, error body and redirect pinned by a conformance case, and the last `501`s of this area removed.

**Architecture:** Three HTTP-level services live in `mucket-s3` and speak plain `http` types: `cors` (configuration model, validation, pure matcher, preflight and actual-request decisions), `PostService` (a streaming form reader built on the `s3s-multipart` crate, policy and signature verification, then the unchanged `object_ops::put_object` through a hand-built `S3Request<PutObjectInput>`), and `WebsiteService` (host → bucket, routing rules, index and error documents, HTML error pages, every read decided by `Authz::anonymous`). `mucket`'s `HttpService` dispatches `OPTIONS` to the preflight, every form-like `POST` to `PostService` (s3s never parses a form), stamps CORS headers on finished responses, and the same `serve` loop accepts on a second, equally hardened listener for the website. `mucket-store` gains two `buckets` columns; the redirect location is one more entry of the per-version `headers` map.

**Tech Stack:** as Plan 4, plus in `mucket-s3`: `s3s-multipart = "=0.17.0"` and `s3s-sigv4 = "=0.17.0"` (both already in `Cargo.lock` as dependencies of `s3s`), `serde = { version = "1", features = ["derive"] }`, `serde_json.workspace = true`, `subtle = "2"`, `bytes = "1"`, `http-body = "1"` (all locked). `conformance`: `base64.workspace = true` and `serde_json.workspace = true` move to `[dependencies]` (the harness builds POST policies). No lock entry may change version.

**Spec:** `docs/superpowers/specs/2026-11-27-mucket-design.md` — read §5 (CORS, Website, POST Object, storage classes), §6, **§9 and §10 in full**, §11, §12 first. This plan implements §13 step 5. Plan 4 (`docs/superpowers/plans/2026-11-27-mucket-04-iam-policy.md`) shows the conventions; this plan assumes Plans 3 and 4 are complete and takes what their tasks "Produce" as given: `mucket_iam::{Identities, Auth, Caller, Decision, PeerInfo, ConditionKey}`, `Access::new`, `Access::decide(op, &S3Path, Option<&Credentials>, &Uri, &HeaderMap, &mut Extensions)`, `Authz::{decide, require, hide_missing_key}`, `authz(&req)`, `body_cap`, `ACTIONS` / `rule` / `condition_extras`, `S3Settings`, `MucketS3::new(store, settings)`, `HttpService { peer, trust_forwarded_proto }` with `PeerInfo` in the request extensions, `Target::{allow_public_policies, eventually, fresh_user, s3_as, raw_as, account_id}`, `Creds`. The code is the truth where they differ.

**Later plans (not in scope):** 6 Docker/bootstrap/`DEVIATIONS.md`/Ceph — publishing port 9001 in the smoke script and a bootstrap syntax for CORS and website documents belong there · 7 AWS verification. Hardening left for later (as in Plan 4): a read timeout on streamed object bodies after authentication — it now also covers the file part of a POST form. Never in scope: SigV2 forms (`AWSAccessKeyId`, `signature`), ACL writes through `acl`, SSE-KMS and SSE-C fields, TLS on either listener, access logging of website requests.

## Global Constraints

- Real AWS S3 behavior is ground truth; never copy MinIO behavior.
- Never accept-and-ignore: an input that is not implemented answers `501 NotImplemented` through `crate::unsupported` (`reject(present, header)`) or the `OP_TABLE` gate in `access.rs`. Implementing a feature removes its `501`, edits its `*-unsupported*` deviation sentence in `conformance/cases.toml` (**every** occurrence — a sentence is repeated on each case that carries it) **and** the identical line in `README.md` in the same commit (`readme_lists_every_deviation` in `conformance/tests/coverage.rs` compares `- \`id\`: sentence\n` byte for byte).
- Every behavior is pinned by a case in `conformance/cases.toml` (`ops = [...]`, `verified = false`) with a test in `conformance/tests/` that runs against in-process Mucket and, unchanged, against AWS (`CONFORMANCE_TARGET=aws`). A known difference from S3: an AWS-only case (`if !t.is_aws { return; }`) asserting S3's behavior + a `<name>_current_behavior` case (`if t.is_aws { return; }`) asserting Mucket's, both carrying the same `deviation = "id: sentence"`. A Mucket-only `501` case carries a deviation too. Preflight and website requests are not S3 operations: their cases list in `ops` only the S3 operations they call.
- Every op flipped to `Support::Implemented` in `crates/mucket-s3/src/op_table.rs` appears in some case's `ops` (`every_implemented_operation_has_a_case`), has a row in `ACTIONS` (`crates/mucket-s3/src/actions.rs`, test `every_supported_op_has_an_action`) and is added to the README "Status" list (alphabetical) in the commit that flips it; Task 14 adds the `plan_five_surface` unit test naming all seven.
- Schema: `FORMAT_VERSION` stays `1` (pre-release; spec §7 "Format stability"). Edit `SCHEMA` in `crates/mucket-store/src/schema.rs` in place; the schema-id guard makes a data dir created by an older build refuse to start with `StoreError::StaleSchema`.
- **Shared sections.** Tasks cite "CORS design", "POST design" and "Website design" of this plan by name; an implementer is handed the section their task cites together with the task and these constraints. Where a task and a section disagree, the section wins.
- **Default deny.** Authorization fails closed (Plan 4). The website handler and the POST handler obtain `Decision::Allow` only from `Authz::decide` / `Access::decide`; a stored CORS, website or policy document that does not parse, or a store error, yields no CORS headers, `500` on the website, `InternalError` on POST — never access.
- **Unauthenticated work is bounded.** Before a caller is authenticated or a policy decision is made, a request may cost at most: preflight — one `Store::bucket_cors` read, no body read; POST form — 20,480 bytes of form fields plus one 8 KiB part-header block, read within 30 s; website — the request head only (a body is never read). Nothing reflected into an HTML page, an XML error or a `Location` header is unescaped: HTML through `html_escape`, XML through the existing writers, `Location` through `encode_key_path` or a validated stored value, and no value containing a control character is ever put in a header.
- Memory: no code path buffers a whole object or a whole part; bodies stream through `BlobWriter` and 64 KiB read chunks. The file part of a POST form is a stream from the socket to the blob writer; s3s's own form parser (which aggregates a file of unknown length in memory) is never reached — `s3_config` keeps `post_object_max_file_size`, `form_max_field_size`, `form_max_fields_size`, `form_max_parts` at `0`. XML request bodies are bounded by `body_cap` (PutBucketCors 65,536; PutBucketWebsite 131,072). Container target 256 MiB (`docs/sizing.md`).
- S3 limits (verbatim): ≤ 100 CORS rules; CORS rule `ID` ≤ 255 characters; one `*` per `AllowedOrigin` and per `AllowedHeader`; CORS document ≤ 64 KB; ≤ 50 routing rules; website document ≤ 128 KB; POST form fields before the file ≤ 20,480 bytes; POST object ≤ 5 GiB; `x-amz-website-redirect-location` ≤ 2,048 bytes; the Plan 3 and Plan 4 limits are unchanged.
- **Website listener = API listener hardening.** HTTP/1.1 only, `max_buf_size` and `max_header_size` 64 KiB, `header_read_timeout`, `MUCKET_SOCKET_BUFFER` on the listening socket, the same 1,024-connection budget (shared), graceful drain on SIGTERM. It serves `GET`, `HEAD` and CORS `OPTIONS` only; `/-/health` is an ordinary key there.
- Test buckets come from `Target::fresh_bucket()` and are removed with `destroy_bucket` at the end of the test, before assertions; test users from `Target::fresh_user()`. A call that depends on a policy, CORS or website change made in the same test goes through `Target::eventually` (one attempt on Mucket, retries on AWS).
- After every task: `cargo +nightly fmt --all`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` clean. Do not run `scripts/bench.sh`, `scripts/spec-probe.sh` or Docker.
- Imports at top of file; no comments restating code; `tracing` with structured fields; `thiserror` in libraries.
- Commit messages follow `git log`: `feat(store): …`, `feat(s3): …`, `feat(server): …`, `test(conformance): …`, `docs: …`.
- TDD per task: the failing unit, store or conformance test is written and run red first.
- **Restart-safety invariant (web configuration).** After any stop — SIGTERM, SIGKILL, or a crash at any point of a PutBucketCors, DeleteBucketCors, PutBucketWebsite, DeleteBucketWebsite or POST Object call — a server restarted on the same data dir presents: (a) every acknowledged CORS and website configuration byte-equivalent through Get, and the same preflight and website answers as before the stop; (b) every acknowledged delete still deleted; (c) an unacknowledged Put left either the previous document or the new one, never a mix (one transaction, one column); (d) every object's redirect location as acknowledged, per version; (e) a POST upload that was not acknowledged left no object version, and its tmp file is gone after the startup GC; (f) nothing is cached: both listeners read configuration from SQLite per request; (g) `MUCKET_WEBSITE_DOMAIN`, `MUCKET_WEBSITE_ADDR` and `MUCKET_DOMAIN` come from the current start — no host name is stored (routing-rule `HostName` values are user data). The Plan 2–4 invariants stay in force. Pinned by Task 13 and the store tests of Task 1.
- **Durability levels.** Every handler answers only after its store call returned, and every store write returns only after `tx.commit()` (`journal_mode=WAL`, `synchronous=FULL` with `fsync = true`). The POST write path is PutObject's: blob tmp → verify → fsync → rename → dir fsync → SQLite transaction.
- **AWS sources in `cases.toml`.** Cases stay `verified = false` until the Plan 7 run. A case whose expected behavior is documented by AWS or observed by a source in "AWS behaviour research" carries `# source: <url>` on the line directly above its `[case]` header; a case whose expectation is this plan's choice carries `# unverified: <what was chosen>` there instead.

## Review Focus

1. **Preflight is unauthenticated and cheap** — it never reaches s3s, reads no body, does one config read, and says about a missing bucket only what S3 says. → Task 4 `preflight_never_reads_the_body`, `preflight_failures`, `preflight_answers`.
2. **First matching rule; all or nothing** — the first rule whose origin, method and every requested header match decides; no match → no CORS header at all. → Task 2 `first_matching_rule_wins`, `every_requested_header_must_match`, Task 5 `no_cors_headers_without_a_match`.
3. **CORS headers on errors too** — a matching origin gets its headers on `403`, `404`, `304` and POST responses, not only on `200`. → Task 5 `cors_headers_on_errors_and_304`.
4. **A POST form cannot make the server buffer** — fields before the file are capped at 20,480 bytes and 30 s, the file part is pulled chunk by chunk, a body with no terminator stores nothing. → Task 7 `pre_file_fields_are_capped`, `file_part_is_streamed`, `truncated_file_is_an_error`, Task 8 `stalled_form_times_out`.
5. **POST is really authenticated** — the signature covers the exact policy bytes, the policy covers every field, an expired or tampered policy or an uncovered field stores nothing. → Task 7 `uncovered_field_is_refused`, `expired_policy_is_refused`, Task 8 `post_tampered_policy_is_rejected`, `post_policy_violations_store_nothing`.
6. **POST is PutObject** — same authorization (`s3:PutObject` for the signing principal, session token required for temporary keys, anonymous only through a public policy), same versioning, checksum and limit semantics. → Task 8 `post_is_authorized_as_put_object`, `post_with_temporary_credentials`, `anonymous_post_needs_public_policy`, `post_into_versioned_bucket`, `post_checksum_mismatch_is_bad_digest`.
7. **No form field is accepted and ignored** — except what S3 itself ignores (`x-ignore-*`, anything after `file`). → Task 8 `post_unsupported_fields_are_501`, `post_fields_after_file_are_ignored`.
8. **The website is anonymous, always** — credentials on a website request change nothing; every object read (page, index, error document) is an `s3:GetObject` decision for `Caller::Anonymous`, so `RestrictPublicBuckets` and a `Deny` close it. → Task 11 `website_reads_need_public_get_object`, `restrict_public_buckets_closes_the_website`, `error_document_needs_permission_too`, Task 12 `website_ignores_credentials`.
9. **403 vs 404** — a missing page is `404` only when the anonymous principal may `s3:ListBucket`. → Task 11 `missing_key_is_403_without_list_bucket`.
10. **Rule order** — `RedirectAllRequestsTo`, then prefix rules (before any lookup, beating the object and its own redirect), then the object, then error-code rules, then the error document. → Task 10 `prefix_rules_apply_before_lookup_only_without_error_code`, Task 11 `resolution_order`.
11. **Reflected input** — keys, bucket names and methods in HTML pages are escaped; redirect targets are validated when stored and encoded when built; `success_action_redirect` must be an absolute `http`/`https` URL. → Task 11 `error_page_escapes_html`, Task 10 `locations_are_encoded`, Task 6 `invalid_redirect_location`, Task 8 `post_success_action_redirect`.
12. **Redirect location is data on the REST API** — stored per version, returned as a header, never followed, never copied by CopyObject. → Task 6 `redirect_location_round_trip`, `redirect_location_is_per_version`, `copy_does_not_copy_redirect_location`.
13. **Second listener, same hardening** — no health endpoint, no S3 API, HTTP/1.1 only, 64 KiB head, shared connection budget, drain on SIGTERM. → Task 12 `website_listener_hardening`, `website_has_no_api_surface`, `website_connections_drain_on_shutdown`.
14. **Restart** — configurations, redirect objects and their answers survive SIGKILL; a POST killed mid-file leaves nothing. → Task 1 `reopen_preserves_bucket_configs`, Task 13.

---

## CORS design

**Addressing (`request_target`).** `host` = the `Host` header without a trailing `:<digits>`, ASCII-lowercased. With `MUCKET_DOMAIN = d` and `host` = `<label>.d` (non-empty label): virtual-host — bucket = label, key = percent-decoded path without its leading `/`. Otherwise path-style — bucket = decoded first path segment, key = decoded remainder after the next `/`. An empty key is "no key" (bucket URL). Undecodable percent-escapes or non-UTF-8 → no target.

**Stored form.** `buckets.cors` holds `CorsConfig::to_json()` (serde, compact); values are kept exactly as put (GetBucketCors returns the stored casing).

**Validation (PutBucketCors), first failure wins, all `400`:**

| Failure | Code | Message |
|---|---|---|
| 0 or > 100 rules; a rule without `AllowedOrigin` or without `AllowedMethod`; `ID` > 255 characters; `MaxAgeSeconds` < 0 | `MalformedXML` | `The XML you provided was not well-formed or did not validate against our published schema` |
| method outside `GET` `PUT` `POST` `DELETE` `HEAD` (exact case) | `InvalidRequest` | `Found unsupported HTTP method in CORS config. Unsupported method is <m>` |
| `AllowedOrigin` with more than one `*` | `InvalidRequest` | `AllowedOrigin "<o>" can not have more than one wildcard.` |
| `AllowedHeader` with more than one `*` | `InvalidRequest` | `AllowedHeader "<h>" can not have more than one wildcard.` |
| `ExposeHeader` containing `*` | `InvalidRequest` | `ExposeHeader "<h>" contains wildcard. We currently do not support wildcard for ExposeHeader.` |
| neither `Content-MD5` nor an `x-amz-checksum-*` header | `InvalidRequest` | `Missing required header for this request: Content-MD5` (`verify_body_digest(.., true)`) |

**Matching (`evaluate`).** Rules in document order; the first rule for which all three hold is used: (1) some `AllowedOrigin` matches the `Origin` value — byte-exact, except that one `*` matches any run of characters (also empty); (2) the method is one of `AllowedMethods`; (3) every requested header — `Access-Control-Request-Headers` split on `,`, trimmed, empties dropped — matches some `AllowedHeader`, ASCII-case-insensitive, one `*` as above (a rule without `AllowedHeaders` matches only when nothing is requested). The method is `Access-Control-Request-Method` when that header is present — on preflight and on actual requests alike — else the request method.

**Grant → headers.** `Access-Control-Allow-Origin`: `*` when the matching `AllowedOrigin` entry is exactly `*`, else the request's `Origin` · `Access-Control-Allow-Credentials: true` unless the former is `*` · `Access-Control-Allow-Methods`: all of the rule's methods joined `", "` · `Access-Control-Allow-Headers` (preflight only, only when headers were requested): the requested names lowercased, joined `", "` · `Access-Control-Expose-Headers`: the rule's list joined `", "` when non-empty · `Access-Control-Max-Age` when set · `Vary: Origin, Access-Control-Request-Headers, Access-Control-Request-Method` (appended). No grant → none of these, and no `Vary`.

**Preflight (`OPTIONS`, any path, both listeners).** Answered by the HTTP layer; the body is never read (`Connection: close` when the request declares one). In order:

| Condition | Answer |
|---|---|
| no `Origin` header | `400 BadRequest` `Insufficient information. Origin request header needed.` |
| no target bucket, or `Store::bucket_cors` → `NoSuchBucket` | `403 AccessForbidden` `CORSResponse: Bucket not found`, `<Method>OPTIONS</Method><ResourceType>BUCKET</ResourceType>` |
| store error | `500 InternalError` |
| no CORS configuration | `403 AccessForbidden` `CORSResponse: CORS is not enabled for this bucket.`, `<Method>` = `Access-Control-Request-Method` or `OPTIONS`, `<ResourceType>BUCKET</ResourceType>` |
| no `Access-Control-Request-Method`, or no rule matches | `403 AccessForbidden` `CORSResponse: This CORS request is not allowed. This is usually because the evalution of Origin, request method / Access-Control-Request-Method or Access-Control-Request-Headers are not whitelisted by the resource's CORS spec.` (S3's spelling), `<Method>` = the requested method or `OPTIONS`, `<ResourceType>` `OBJECT` for a key URL, `BUCKET` otherwise |
| a rule matches | `200`, `Content-Length: 0`, the grant headers |

Error bodies are `<?xml version="1.0" encoding="UTF-8"?><Error><Code>…</Code><Message>…</Message>[<Method>…</Method><ResourceType>…</ResourceType>]</Error>`, `Content-Type: application/xml`; `stamp_error_body` adds `RequestId` and `HostId`.

**Actual requests.** A request with `Origin` that names a bucket is remembered (`CorsProbe`); when its response is complete — whatever the status, from s3s, the POST handler or the website handler — `grant_for` reads the bucket's configuration once and the grant headers (without `Allow-Headers`) are added. A missing bucket, no configuration, an unparseable stored document (logged) or a store error (logged) → no headers; the response is never changed otherwise.

## POST design

**Dispatch.** `is_post_form(method, headers)` (the former `is_post_object`, same predicate: `POST` whose `Content-Type` contains `multipart` ignoring case, or has a byte outside visible ASCII/space/tab) → `PostService::call`. s3s never sees such a request.

**Steps, in order; the first failure answers.** Errors are S3 XML bodies (`error_response`), all with `Connection: close` unless the body was read to its end.

1. Target: `request_target`; no bucket, or a key in the URL → `405 MethodNotAllowed`.
2. `boundary(headers)`: exactly one `Content-Type`, media type `multipart/form-data` (ASCII-case-insensitive, parameters split on `;`), a `boundary` parameter of 1–70 bytes (optionally quoted) → else `412 RequestIsNotMultiPartContent` `A bucket POST request must be of the enclosure-type multipart/form-data.` — answered without reading the body.
3. `read_form` within `POST_FORM_TIMEOUT` (30 s): parts before the one named `file` (ASCII-case-insensitive) are fields; names are lowercased; a repeated name joins its values with `,` in order of appearance; reading stops at the first byte of the file part's data. Failures: timeout → `400 RequestTimeout` `Your socket connection to the server was not read from or written to within the timeout period.`; not well-formed, a part without a `name`, a non-UTF-8 name or value, a part-header block over 8 KiB → `400 MalformedPOSTRequest` `The body of your POST request is not well-formed multipart/form-data.`; Σ(name + value bytes) or the bytes consumed up to the file data > 20,480 → `400 MaxPostPreDataLengthExceededError` `Your POST request fields preceding the upload file were too large.`; the closing delimiter without a `file` part → `400 InvalidArgument` `POST requires exactly one file upload per request.`
4. Field vetting (table below): an unsupported name → `501 NotImplemented` `POST form field <name> is not supported`.
5. `${filename}` in every field value is replaced by the file part's `filename` after its last `/` or `\` (empty when absent). `key` missing or empty → `400 InvalidArgument` `Bucket POST must contain a field named 'key'.  If it is specified, please check the order of the fields.` A `bucket` field different from the URL bucket → `400 InvalidArgument` `Invalid value for POST form field bucket`.
6. Authentication. *Anonymous form*: none of `policy`, `x-amz-signature`, `x-amz-credential`, `x-amz-algorithm`, `x-amz-date`, `x-amz-security-token` is present → no credentials. *Signed form*: otherwise all of `policy`, `x-amz-algorithm`, `x-amz-credential`, `x-amz-date`, `x-amz-signature` must be present (a missing one → `400 InvalidArgument` `Bucket POST must contain a field named '<name>'.  If it is specified, please check the order of the fields.`); `x-amz-algorithm` ≠ `AWS4-HMAC-SHA256`, an `x-amz-credential` that is not `<key>/<yyyymmdd>/<region>/s3/aws4_request`, an `x-amz-date` that `AmzDate::parse` rejects → `400 InvalidArgument` `Invalid value for POST form field <name>`; region ≠ `MUCKET_REGION` → `400 AuthorizationHeaderMalformed` `The authorization header is malformed; the region '<r>' is wrong; expecting '<region>'`; credential date ≠ the date of `x-amz-date` → `403 SignatureDoesNotMatch`; `Auth::get_secret_key` (`403 InvalidAccessKeyId`); expected = `s3s_sigv4::calculate_signature(<policy field, verbatim>, secret, &amz_date, region, "s3")`, compared to the lowercased `x-amz-signature` with `subtle::ConstantTimeEq` → `403 SignatureDoesNotMatch`. No clock-skew check on `x-amz-date`: the policy's `expiration` bounds the form's life.
7. Policy (`check_policy`, signed forms): base64 → JSON through `s3s::post_policy::PostPolicy::from_base64` (failure → `400 InvalidPolicyDocument` `Invalid Policy: Invalid JSON.`); `now ≥ expiration` → `403 AccessDenied` `Invalid according to Policy: Policy expired.`; each condition against the fields (`bucket` reads the URL bucket; an absent field is the empty string; `starts-with` on `content-type` splits the value on `,` and every element must match) → `403 AccessDenied` `Invalid according to Policy: Policy Condition failed: ["eq", "$<field>", "<value>"]` / `["starts-with", "$<field>", "<prefix>"]`; every field except `x-amz-signature`, `file`, `policy` and names starting `x-ignore-` needs an `eq` or `starts-with` condition on its name → `403 AccessDenied` `Invalid according to Policy: Extra input fields: <name>`. Result: the `content-length-range`, if any (several: the intersection).
8. Authorization: `Access::decide("PostObject", &S3Path::Object { bucket, key }, credentials, &uri, &view, &mut extensions)` where `view` is the header view of the form (below). This gives Plan 4's order and answers unchanged: token rules for temporary keys (`x-amz-security-token` field), `404 NoSuchBucket`, expected owner, `403 AccessDenied`; the `ACTIONS` row is `PostObject` → object, `s3:PutObject`, plus `s3:PutObjectTagging` when `tagging` is present.
9. Write: `object_ops::put_object(&s3, S3Request { input, method: POST, uri, headers: view, extensions, credentials, region: None, service: None, trailing_headers: None })`, `input.body` = the file stream behind `SizeGuard { min, max }` with `max` = min(policy max, 5 GiB) and `min` = policy min or 0. The guard fails the stream when the count passes `max`, or when it ends below `min`, and records which; the handler then answers `400 EntityTooLarge` `Your proposed upload exceeds the maximum allowed object size.` / `400 EntityTooSmall` `Your proposed upload is smaller than the minimum allowed object size.` instead of put_object's error. Every other error is put_object's own.
10. Success. Response headers from the `PutObjectOutput`: `ETag`, `x-amz-version-id`, `x-amz-server-side-encryption`, `x-amz-checksum-<algo>`, `x-amz-checksum-type`; plus `Location` = `<scheme>://<Host as sent>/<bucket>/<encode_key_path(key)>` (virtual-host request: without `/<bucket>`; scheme `https` when `PeerInfo.secure`). `success_action_redirect` (else `redirect`), when it parses as an absolute `http`/`https` URI without control characters → `303` with `Location` = that URL + (`?` or `&`) + `bucket=<b>&key=<k>&etag=<"etag">`, values percent-encoded as query components, empty body; an uninterpretable value is treated as absent. Otherwise `success_action_status`: `200` → `200` empty; `201` → `201`, `Content-Type: application/xml`, `<?xml version="1.0" encoding="UTF-8"?><PostResponse><Location>…</Location><Bucket>…</Bucket><Key>…</Key><ETag>"…"</ETag></PostResponse>`; anything else or absent → `204`.

**Fields.**

| Field (lowercased) | Handling |
|---|---|
| `key`, `policy`, `x-amz-algorithm`, `x-amz-credential`, `x-amz-date`, `x-amz-signature`, `x-amz-security-token`, `bucket`, `success_action_status`, `success_action_redirect`, `redirect` | steps 5–10 |
| `content-type`, `cache-control`, `content-disposition`, `content-encoding`, `expires`, `content-md5` | the `PutObjectInput` member of the same name (no `content-type` field → the file part's own `Content-Type`, else none) |
| `x-amz-meta-<name>` | `input.metadata[<name>]` |
| `x-amz-storage-class`, `x-amz-website-redirect-location`, `x-amz-server-side-encryption` | the input member and the header view; validated by put_object (`AES256` only, else its `501`) |
| `acl` | `input.acl`; put_object's rule (`private`, `bucket-owner-full-control`; else `501`) |
| `tagging` | XML `<Tagging><TagSet><Tag><Key/><Value/></Tag>…` parsed with `s3s::xml` into `s3s::dto::Tagging` (failure → `400 MalformedXML`), re-encoded as `k=v&…` (form-urlencoded) into `input.tagging` and `x-amz-tagging` of the view |
| `x-amz-checksum-algorithm` | view header `x-amz-sdk-checksum-algorithm` and `input.checksum_algorithm` |
| `x-amz-checksum-crc32`, `-crc32c`, `-crc64nvme`, `-sha1`, `-sha256` | the input member; verified by `checksum::requested` / `ingest_body` as for PutObject |
| `x-ignore-<anything>` | ignored, as on S3 |
| everything else — `x-amz-server-side-encryption-*`, `x-amz-checksum-md5` and the other algorithms, `awsaccesskeyid`, `signature`, `x-amz-grant-*`, `x-amz-object-lock-*`, `if-match`, `if-none-match`, unknown names | `501` (step 4) |

**Header view.** A `HeaderMap` with `host` and `content-type` of the request plus, from the form: `x-amz-security-token`, `x-amz-storage-class`, `x-amz-tagging`, `x-amz-sdk-checksum-algorithm`. A field value that is not a valid header value → `400 InvalidArgument` `Invalid value for POST form field <name>`.

## Website design

**Bucket.** `host` as in "Addressing". `host` = `<label>.<MUCKET_WEBSITE_DOMAIN>` → bucket = label; any other host → bucket = the whole host (S3's CNAME rule; normally `NoSuchBucket`). The query string is ignored. Key = percent-decoded path without the leading `/` (undecodable → `400 InvalidURI` page).

**Stored form.** `buckets.website` holds `WebsiteConfig::to_json()`.

**Validation (PutBucketWebsite), first failure wins, all `400`; no integrity header required:**

| Failure | Code | Message |
|---|---|---|
| `RedirectAllRequestsTo` together with any other element | `InvalidArgument` | `RedirectAllRequestsTo cannot be provided in conjunction with other Routing Rules.` |
| neither `RedirectAllRequestsTo` nor `IndexDocument` | `InvalidArgument` | `A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty` |
| `Suffix` empty or containing `/` | `InvalidArgument` | `The IndexDocument Suffix is not well formed` |
| `ErrorDocument.Key` empty or > 1,024 bytes; `HostName` empty; `RoutingRules` present but empty; a `Redirect` with no child | `MalformedXML` | (standard message) |
| `Protocol` other than `http` / `https` | `InvalidRequest` | `Invalid protocol, protocol can be http or https. If not defined the protocol will be selected automatically.` |
| `ReplaceKeyPrefixWith` and `ReplaceKeyWith` together | `InvalidRequest` | `You can only define ReplaceKeyPrefix or ReplaceKey but not both.` |
| `Condition` with neither child | `InvalidRequest` | `Condition cannot be empty. To redirect all requests without a condition, the condition element shouldn't be present.` |
| `HttpRedirectCode` not one of 301, 302, 303, 304, 305, 307, 308 | `InvalidRequest` | `The provided HTTP redirect code (<v>) is not valid. Valid codes are 3XX except 300.` |
| `HttpErrorCodeReturnedEquals` not an integer 400–599 | `InvalidRequest` | `The provided HTTP error code (<v>) is not valid. Valid codes are 4XX or 5XX.` |
| more than 50 routing rules | `InvalidRequest` | `<n> routing rules provided, the number of routing rules in a website configuration is limited to 50.` |

**Resolution (`GET` / `HEAD`), in order:**

1. `OPTIONS` → the preflight of "CORS design". Any other method → `405 MethodNotAllowed` page (`Method`, `ResourceType: OBJECT`), before any store read.
2. `Store::get_bucket` → `404 NoSuchBucket` page (`BucketName`). `Store::bucket_website` → none: `404 NoSuchWebsiteConfiguration` page (`BucketName`).
3. `RedirectAllRequestsTo` → `301`, `Location` = `<protocol or request scheme>://<HostName><raw request path>`.
4. Pre-lookup rules: the first routing rule **without** `HttpErrorCodeReturnedEquals` whose `KeyPrefixEquals` (absent = any) is a prefix of the request key → its redirect.
5. Effective key: request key + `Suffix` when the request key is empty or ends with `/`; else the request key.
6. `Authz::anonymous(..).decide(&bucket, "s3:GetObject", Some(effective key), &[])` ≠ `Allow` → error `403 AccessDenied`.
7. `Store::get_object(.., Latest)`: found → step 8. `NoSuchKey` (also a delete marker): when the request key is non-empty and has no trailing `/`, and `<key>/<Suffix>` is allowed (`s3:GetObject`) and exists (`head_object`) → `302`, `Location: /<encode_key_path(key)>/`; otherwise error `404 NoSuchKey` (`Key` = effective key) when `decide(&bucket, "s3:ListBucket", None, &[])` is `Allow`, else `403 AccessDenied`.
8. Object: a stored redirect location → `301`, `Location` = the stored value, empty body. Else conditionals (`Conditionals::evaluate`: `304` without body; failed → error `412 PreconditionFailed`), `Range` (unsatisfiable → error `416 InvalidRange`), then `200` / `206` with the object's headers (`into_http_headers`) and, for `GET`, its bytes.
9. Errors of steps 6–7 (status `403` or `404`): the first routing rule **with** `HttpErrorCodeReturnedEquals` = the status whose `KeyPrefixEquals` (absent = any) is a prefix of the request key → its redirect. Else, with an `ErrorDocument`: authorize and read its key as in 6–7 — found with a redirect location → `301`; found → the original status with the document's headers and body; not readable → the error page with the "custom error document" section naming the second error (`NoSuchKey` or `AccessDenied` by the same rule). Else the plain error page. Errors of step 8 and the `400`/`405`/`500` pages never use the error document.

**Rule redirect.** Status = `HttpRedirectCode` or `301`. `Location` = `<Protocol or request scheme>://<HostName or Host header as sent>/<encode_key_path(new key)>`; new key = `ReplaceKeyWith`, or `ReplaceKeyPrefixWith` + the request key after `KeyPrefixEquals` (absent prefix = empty), or the request key. Request scheme = `https` when `PeerInfo.secure`, else `http`. `encode_key_path` percent-encodes every byte except unreserved characters and `/`.

**Error page** (`Content-Type: text/html; charset=utf-8`; `HEAD` → headers only), values HTML-escaped (`&` `<` `>` `"` `'`):

```
<html>\n<head><title>{status} {reason}</title></head>\n<body>\n<h1>{status} {reason}</h1>\n<ul>\n<li>Code: {code}</li>\n<li>Message: {message}</li>\n{details}<li>RequestId: {request id}</li>\n<li>HostId: {id 2}</li>\n</ul>\n{error document section}<hr/>\n</body>\n</html>\n
```

`{details}`: `<li>Key: {key}</li>\n` (NoSuchKey) · `<li>BucketName: {bucket}</li>\n` (NoSuchBucket, NoSuchWebsiteConfiguration) · `<li>Method: {method}</li>\n<li>ResourceType: OBJECT</li>\n` (MethodNotAllowed). `{error document section}`: `<h3>An Error Occurred While Attempting to Retrieve a Custom Error Document</h3>\n<ul>\n<li>Code: {code}</li>\n<li>Message: {message}</li>\n[<li>Key: {error key}</li>\n]</ul>\n`. Headers on every error (also when the error document is served): `x-amz-error-code`, `x-amz-error-message`, and `x-amz-error-detail-Key` for NoSuchKey (values with a byte outside visible ASCII/space are percent-encoded).

| Code | Status | Message |
|---|---|---|
| `NoSuchBucket` | 404 Not Found | `The specified bucket does not exist` |
| `NoSuchWebsiteConfiguration` | 404 Not Found | `The specified bucket does not have a website configuration` |
| `NoSuchKey` | 404 Not Found | `The specified key does not exist.` |
| `AccessDenied` | 403 Forbidden | `Access Denied` |
| `MethodNotAllowed` | 405 Method Not Allowed | `The specified method is not allowed against this resource.` |
| `PreconditionFailed` | 412 Precondition Failed | `At least one of the pre-conditions you specified did not hold` |
| `InvalidRange` | 416 Requested Range Not Satisfiable | `The requested range is not satisfiable` |
| `InvalidURI` | 400 Bad Request | `Couldn't parse the specified URI.` |
| `InternalError` | 500 Internal Server Error | `We encountered an internal error. Please try again.` |

Every website response carries `x-amz-request-id` and `x-amz-id-2`; when the request has `Origin` and the bucket exists, the CORS grant headers of "Actual requests".

### Cost (honest numbers)

- Request without `Origin`: nothing new on the API listener.
- Request with `Origin`, or a preflight: one extra SQLite point read by bucket name and one `serde_json` parse of the stored configuration (≤ 64 KB; tens of microseconds for typical documents, unmeasured). No cache.
- POST form: before authentication at most 20,480 bytes of fields plus one 8 KiB header block per connection — 1,024 connections × ~30 KiB ≈ 30 MiB worst case, held at most 30 s; the file part costs what a PutObject body costs (64 KiB buffer, one tmp file).
- Website request: `get_bucket`, the website document, one bucket-policy parse per decision (up to four: page, directory probe, list permission, error document), up to three object lookups, plus the CORS read with `Origin`. All unauthenticated by design — the listener exists to serve the public.
- The website listener shares the API listener's 1,024-connection semaphore: `docs/sizing.md`'s socket-buffer arithmetic is unchanged; a flood on one listener can starve the other (README says so).

---

## File Structure

```
crates/mucket-store/src/
  schema.rs           buckets.cors, buckets.website
  bucket.rs           bucket_cors, set_bucket_cors, bucket_website, set_bucket_website
crates/mucket-s3/src/
  addressing.rs       (new) request_target, website_bucket, strip_port, encode_key_path
  http_error.rs       (new) error_response, s3_error_response
  cors.rs             (new) CorsConfig, validation, evaluate, CorsGrant, preflight, CorsProbe, grant_for
  cors_ops.rs         (new) Put/Get/DeleteBucketCors
  post_form.rs        (new) boundary, read_form, PostForm, FormError
  post_policy.rs      (new) check_policy, SizeRange
  post_ops.rs         (new) PostService, SizeGuard, field mapping, success responses
  website.rs          (new) WebsiteConfig, validation, DTO conversion
  website_ops.rs      (new) Put/Get/DeleteBucketWebsite
  website_route.rs    (new) matching_rule, rule_redirect, redirect_all, directory_redirect, object_redirect, index_key
  website_serve.rs    (new) WebsiteService, error pages, html_escape
  object_headers.rs   WEBSITE_REDIRECT_LOCATION, website_redirect, ObjectHeaders.website_redirect_location, into_http_headers
  object_ops.rs, copy_ops.rs, multipart_ops.rs   redirect location stored and returned
  unsupported.rs      the x-amz-website-redirect-location reject removed
  access.rs           Authz::anonymous; body_cap rows
  actions.rs          7 rows; condition_extras for PostObject
  op_table.rs         7 ops Implemented; plan_five_surface
  lib.rs              6 new trait methods; pub mod cors, website, addressing, http_error; pub use PostService, WebsiteService, WebsiteRequest
crates/mucket/src/
  config.rs           website_addr, website_domain
  server.rs           OPTIONS and form dispatch, CORS stamping, second listener in serve, needs_body_digest for cors / website
  website_listener.rs (new) WebsiteHttpService (hyper service → WebsiteService)
crates/mucket/tests/  cors_preflight.rs, website_listener.rs, web_restart.rs (new); hardening.rs, common/mod.rs, config_file.rs, shutdown.rs
Dockerfile, docker/mucket.toml   EXPOSE 9001; website_addr
conformance/src/lib.rs    no-redirect raw client, WebsiteClient, PostFormBuilder, public_read, RawResponse::html_field
conformance/tests/        cors.rs, post_object.rs, redirect_location.rs, website_config.rs, website.rs (new)
                          + objects.rs, multipart.rs, copy.rs (the *_unsupported_inputs_are_501 tests, post_object_is_501 removed)
```

---

## AWS behaviour research

Desk research of 2026-11-27 (no AWS account). Confidence: **doc** = documented by AWS on the page cited and fetched today; **obs** = observed against real S3 and recorded by a third party (cited); **obs-weak** = a third party's expectation about AWS, not a recording; **mem** = the planner's memory, no source found — treat as unverified; **inf** = inferred from documented text; **unverified** = nothing found or sources conflict — the plan's choice is stated and kept. Every case stays `verified = false`; the Plan 7 AWS run is the authority. URLs: [CORS] `https://docs.aws.amazon.com/AmazonS3/latest/userguide/cors.html`, [CELEM] `…/userguide/ManageCorsUsing.html`, [CTEST] `…/userguide/testing-cors.html`, [CTRBL] `…/userguide/cors-troubleshooting.html`, [PBC] `https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketCors.html` (siblings `API_GetBucketCors.html`, `API_DeleteBucketCors.html`), [CRULE] `…/API/API_CORSRule.html`, [LSC] `https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json` (snapshots of tests marked `aws.validated`, with `test_s3_cors.py` beside it), [POST] `https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectPOST.html`, [PFORM] `…/API/sigv4-HTTPPOSTForms.html`, [PPOL] `…/API/sigv4-HTTPPOSTConstructPolicy.html`, [PSIG] `…/API/sigv4-UsingHTTPPOST.html` and `…/API/sigv4-authentication-HTTPPOST.html`, [PEX] `…/API/sigv4-post-example.html` (the five POST pages were read through their `web.archive.org/web/2026*/` snapshots; the live pages redirected), [PV2] `https://docs.aws.amazon.com/AmazonS3/latest/developerguide/HTTPPOSTForms.md`, [ERR] `…/API/ErrorResponses.html`, [POBS] `https://groups.google.com/g/ruby-shrine/c/xqEBgCXKeqc`, [POBS2] `https://community.pinterest.biz/t/help-400-bad-request-error-on-make-when-automating-video-posts-to-pinterest/25705.md`, [WEP] `https://docs.aws.amazon.com/AmazonS3/latest/userguide/WebsiteEndpoints.html`, [WIDX] `…/userguide/IndexDocumentSupport.html`, [WERR] `…/userguide/CustomErrorDocSupport.html`, [WRED] `…/userguide/how-to-page-redirect.html`, [WPERM] `…/userguide/WebsiteAccessPermissionsReqd.html`, [PBW] `…/API/API_PutBucketWebsite.html` (siblings `API_GetBucketWebsite.html`, `API_DeleteBucketWebsite.html`, `API_RoutingRule.html`, `API_Redirect.html`, `API_Condition.html`, `API_RedirectAllRequestsTo.html`, `API_IndexDocument.html`, `API_ErrorDocument.html`), [COPY] `…/API/API_CopyObject.html`, [REG] `https://docs.aws.amazon.com/general/latest/gr/s3.html`, [LSW] `https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json` and `test_s3.py` (`TestS3StaticWebsiteHosting`, `aws.validated`), [CEPH] `https://raw.githubusercontent.com/ceph/s3-tests/ceph-quincy/s3tests/functional/test_s3_website.py`, [CW] `https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html`.

| # | Behaviour | Answer (→ plan effect) | Source | Confidence |
|---|---|---|---|---|
| 1 | CORS limits | "You can add up to 100 rules to the configuration."; "The document is limited to 64 KB in size."; methods "`GET`, `PUT`, `HEAD`, `POST`, and `DELETE`"; `ID` "cannot be longer than 255 characters"; `AllowedMethods`, `AllowedOrigins` required. Errors for > 100 rules, the size, the ID — plan: `MalformedXML` / `MaxMessageLengthExceeded` | PBC, CRULE | doc (limits) / unverified (errors) |
| 2 | CORS wildcards | "The origin string can contain only one `*` wildcard character"; "Each AllowedHeaders string … can contain at most one \* wildcard character." Error texts in "Validation"; ExposeHeader wildcard not documented | CELEM | doc (rule) / mem (messages, ExposeHeader) |
| 3 | PutBucketCors errors seen | unsupported method → `400 InvalidRequest` "Found unsupported HTTP method in CORS config. Unsupported method is MYMETHOD"; empty rule list → `400 MalformedXML` | LSC | obs |
| 4 | Integrity header | Content-MD5 "must be used as a message integrity check"; `x-amz-sdk-checksum-algorithm` is the alternative. Error when both are missing — plan: the existing `InvalidRequest` | PBC | doc / unverified (error) |
| 5 | Statuses | Put `200` empty; Delete `204`, also without a configuration | PBC, LSC | doc, obs |
| 6 | GetBucketCors without configuration | `404 NoSuchCORSConfiguration` "The CORS configuration does not exist", body has `<BucketName>` (→ deviation `config-error-bucket-name`) | LSC | obs |
| 7 | Rule evaluation | "uses the first `CORSRule` rule that matches"; origin must match `AllowedOrigin`; method or `Access-Control-Request-Method` must be an `AllowedMethod`; "Every header specified in the `Access-Control-Request-Headers` … must match an `AllowedHeader`" | PBC, CORS | doc |
| 8 | Matching details | requested headers case-insensitive and accepted without spaces; origin scheme-exact, trailing slash significant; a rule without `AllowedHeaders` fails any requested header; stored casing returned by Get. Origin letter case — plan: exact | LSC | obs / unverified (case) |
| 9 | Preflight success | `200`, empty; ACAO echo or `*`; Allow-Methods = all rule methods; Allow-Headers = requested, lowercased, `", "`-joined, absent when none; Expose-Headers and Max-Age when configured; Allow-Credentials `true` unless `*`; `Vary: Origin, Access-Control-Request-Headers, Access-Control-Request-Method` | LSC, CTEST | obs, doc |
| 10 | Preflight failures | bodies and codes of the "Preflight" table: `400 BadRequest` without `Origin` (also for a missing bucket); `403 AccessForbidden` "CORSResponse: CORS is not enabled for this bucket." with `ResourceType` `BUCKET` even for a key URL; "CORSResponse: This CORS request is not allowed. …evalution…"; "CORSResponse: Bucket not found" for a missing bucket | LSC | obs |
| 11 | Preflight without `Access-Control-Request-Method` when a configuration exists | not found. Plan: the "not allowed" `403` with `<Method>OPTIONS</Method>` | — | unverified |
| 12 | Actual requests | on a match the preflight set minus Allow-Headers, with the full `Vary`; no match (origin, method) → served, no CORS header, no `Vary`; a `GET` carrying `Access-Control-Request-Method: PUT` not allowed by the rule gets no headers | LSC | obs |
| 13 | CORS headers on `403` / `404` / `304` and on POST responses | not found. Plan: yes, for every status | — | unverified |
| 14 | CORS on the website endpoint | AWS docs are silent ("Supports only GET and HEAD requests on objects"); no recording found. Plan: grant headers on website responses and `OPTIONS` answered as a preflight | WEP | unverified |
| 15 | POST fields | list of "Fields" table; `key` and `file` required; signing fields "Required for authenticated requests"; `tagging` is the XML `<Tagging>` document; "use the `Content-MD5` form field" | POST, PFORM | doc |
| 16 | `file` position | "The file or content must be the last field in the form." / "Any fields below it are ignored." (→ fields after `file` are not read) | PFORM, PV2 | doc |
| 17 | Field-name case; duplicates | "The post parameters are case insensitive."; repeated fields are matched as a comma-separated list (V2 page) | PEX, PV2 | doc |
| 18 | `${filename}` | recognised in all fields; the text after the last `/` or `\`; "All variables within the form are expanded prior to validating the POST policy." | PFORM, PPOL | doc |
| 19 | `success_action_status` | "Valid values are 200, 201, or 204 (default) … If the value is not set or is invalid, Amazon S3 returns an empty document with a 204 status code." 201 body elements `Location`, `Bucket`, `Key`, `ETag` under `PostResponse`; element order and `Location` format (a full object URL) not shown | PFORM, POST | doc / mem (order, Location, `Location` header) |
| 20 | `success_action_redirect` | `303`; "appends the bucket, key, and etag values as query string parameters"; "If Amazon S3 cannot interpret the URL, it acts as if the field is not present."; on failure no redirect. Encoding of the etag's quotes — plan: `%22` | PV2, POST | doc / unverified (encoding) |
| 21 | Policy | `expiration` + `conditions`; `{"f":"v"}`, `["eq","$f","v"]`, `["starts-with","$f","p"]` (empty prefix = any), `["content-length-range",min,max]`; "Each form field … (except x-amz-signature, file, policy, and field names that have an x-ignore- prefix) must appear in the list of conditions."; Content-Type `starts-with` treats commas as a list | PPOL | doc |
| 22 | Signature | "Convert the UTF-8-encoded policy bytes to base64. The result is the StringToSign."; `x-amz-algorithm` `AWS4-HMAC-SHA256`; credential `<key>/<date>/<region>/s3/aws4_request`; policy must include algorithm, credential and date. Test vector on [PEX] (secret `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY`, scope `20151229/us-east-1/s3`, signature `8afdbf40…699e`). The conformance harness signs forms with `aws-sigv4`, an implementation independent of the server's (Task 8) | PSIG, PEX | doc |
| 23 | Clock skew on `x-amz-date` of a form | not stated. Plan: none (forms are generated ahead of use) — s3s would apply 15 min | — | unverified |
| 24 | POST errors seen | missing `key`: `400 InvalidArgument` "Bucket POST must contain a field named 'key'.  If it is specified, please check the order of the fields."; failed condition: `AccessDenied` `Invalid according to Policy: Policy Condition failed: ["starts-with", "$utf8", ""]` | POBS, POBS2 | obs |
| 25 | POST errors documented | `EntityTooLarge` / `EntityTooSmall` 400 with the messages of step 9; `MalformedPOSTRequest` 400; `IncorrectNumberOfFilesInPostRequest` 400 "POST requires exactly one file upload per request."; `RequestIsNotMultiPartContent` 412; `InvalidPolicyDocument` 400; `MaxPostPreDataLengthExceededError` 400 | ERR | doc |
| 26 | Pre-file limit | doc: "cannot exceed 20KB", code `MaxPostPreDataLengthExceededError`; one recorded response: code `MaxPostPreDataLengthExceeded`, `MaxPostPreDataLengthBytes` 20480. Plan: the documented code, 20,480 bytes | ERR, POBS2 | doc / obs — conflict on the code |
| 27 | Other POST error texts | "Invalid according to Policy: Policy expired."; "…Extra input fields: <name>"; "Invalid Policy: Invalid JSON."; the missing-field message for fields other than `key`; missing `file` → plan `InvalidArgument` with the documented sentence; non-multipart on the wire (`PreconditionFailed` with a `Condition` element in the planner's memory vs the documented `RequestIsNotMultiPartContent` — plan: documented) | — | mem / unverified |
| 28 | Anonymous POST | "Requests without a security policy are considered anonymous and will succeed only on a publicly writable bucket." (→ bucket policy allowing `s3:PutObject` to `*`) | PFORM | doc / inf (policy) |
| 29 | POST permission, temporary credentials | "you must have WRITE access on the bucket" (→ `s3:PutObject` for the signer); a session needs the `x-amz-security-token` field, which the exempt list does not cover, so the policy must | POST, PFORM | doc / inf |
| 30 | POST checksums, conditionals, size | `x-amz-checksum-algorithm` + value field (CRC32, CRC32C, SHA1, SHA256 listed; plan also accepts CRC64NVME); conditional writes are documented for PutObject, CompleteMultipartUpload and CopyObject only (→ `if-none-match` field `501`); 5 GB not stated for POST (plan: PutObject's limit); path-style `POST /bucket` not documented (plan: accepted) | POST, CW | doc / unverified |
| 31 | Website endpoint vs REST | "Supports only publicly readable content", "Returns an HTML document", "Supports both object-level and bucket-level redirects", "Supports only GET and HEAD requests on objects", root returns the index document, no SSL | WEP | doc |
| 32 | Index document | Suffix "must not be empty and must not include a slash character"; for `photos` S3 "first looks for an object `photos` … If that document is found, Amazon S3 returns a `302 Found` message and points to the `photos/` key"; `Location: /directory/` (relative); missing `x/` reports `Key: x/index.html` | WIDX, LSW | doc, obs |
| 33 | Error document | "returns your custom error document for only the HTTP 4XX class of error codes"; served with the original status; not used for `405`; an error document with a redirect location is followed; rule for `404` beats the error document. Whether `412`/`416` use it — plan: no | WERR, LSW | doc, obs / unverified |
| 34 | Error pages | exact bodies of "Error page" for NoSuchKey, NoSuchBucket, NoSuchWebsiteConfiguration, MethodNotAllowed and the custom-error-document section; AccessDenied page, `Content-Type`, `x-amz-error-code` / `-message` / `-detail-Key` headers not recorded | LSW, CEPH | obs / mem (headers, 403 page) |
| 35 | 403 vs 404 | "If the object exists but you haven't granted read permission on it, the website endpoint returns HTTP response code `403`"; missing key without public list → `403 AccessDenied`, with it → `404 NoSuchKey` | WPERM, CEPH | doc / obs-weak |
| 36 | Routing rules | "limitation of 50 routing rules"; both conditions must hold; no condition = all requests; `Protocol` `http`\|`https` defaulting to the request's; `ReplaceKeyWith` "only if `ReplaceKeyPrefixWith` is not provided"; observed Locations `http://<request host>/<key>` and `http://<HostName>/<key>`, default `301`, `HttpRedirectCode` honoured; a prefix rule fires although the object exists and beats the object's own redirect; a prefix rule `index` does not fire for `/`. First-match order — plan: document order | WRED, PBW, LSW | doc, obs / unverified (order) |
| 37 | PutBucketWebsite validation | the messages of "Validation" down to the `Condition` row and the empty-`RoutingRules` `MalformedXML`; redirect-code message from a comment in [CEPH], which quotes it for code 314 — so not every 3XX is valid; plan: the assigned codes 301, 302, 303, 304, 305, 307, 308; error-code and > 50 rules messages | LSW, CEPH | obs / obs-weak / mem |
| 38 | RedirectAllRequestsTo | `HostName` required; "If you specify this property, you can't specify any other property."; `301`, empty body; Location `<proto>://<host><path>`; query string — plan: dropped | PBW, LSW, CEPH | doc, obs / unverified (query) |
| 39 | Redirect location | "interprets the object as a 301 redirect"; the REST endpoint returns the object and the header; supported on PutObject, CreateMultipartUpload, POST, CopyObject; CopyObject: "is not copied when using the `x-amz-metadata-directive` header. To copy the value, you must specify `x-amz-website-redirect-location`". Prefix rule (`/`, `http://`, `https://`), the 2 KB limit and `InvalidRedirectLocation` | WRED, COPY | doc / mem (validation) |
| 40 | Website configuration API | Get without one: `404 NoSuchWebsiteConfiguration` (+ `BucketName`); Delete `204` also without one (the API page says both 200 and 204); Put `200`; "The maximum request length is limited to 128 KB."; permissions `s3:PutBucketWebsite`, `s3:GetBucketWebsite`, `s3:DeleteBucketWebsite` | PBW, LSW | doc, obs |
| 41 | Conditionals, Range, ids, query overrides on the website | `304` "uses request headers `If-Modified-Since`, `If-Unmodified-Since`, `If-Match` and/or `If-None-Match`"; `If-None-Match` → `304` with `ETag` observed; `Range`, `x-amz-request-id`, `response-*`, `versionId` not found. Plan: Range served, ids sent, query ignored | WERR, LSW | doc, obs / unverified |
| 42 | Website host names | `<bucket>.s3-website-<region>.amazonaws.com` for us-east-1, us-west-1, us-west-2, ap-southeast-1, ap-southeast-2, ap-northeast-1, eu-west-1, sa-east-1; `<bucket>.s3-website.<region>.amazonaws.com` elsewhere (→ harness) | REG | doc |
| 43 | s3s 0.17.0 and POST | see Decision 1 | local source `~/.cargo/registry/src/*/s3s-0.17.0/src/{ops/mod.rs,ops/signature.rs,http/multipart.rs,post_policy.rs}` | read |

---

## Decisions made while planning

1. **POST Object does not go through s3s's dispatch; it uses s3s's parser crate and policy model.** Read in the 0.17.0 source: (a) s3s parses the whole form inside signature verification, before any access check; fields are buffered up to `form_max_*`, and the file part is a stream **only** when `Content-Length` is known — a chunked form is aggregated in memory up to `post_object_max_file_size` (`ops/mod.rs` `prepare_post_object_stream`); (b) its file stream validates the closing trailer, so a field after `file` (the submit button of AWS's own sample form) fails the upload, where S3 ignores it; (c) the handler receives a `PostObjectInput` built from a fixed field list — `acl`, `tagging`, `x-amz-security-token` and every unknown field are dropped silently, which this project forbids, and the session token never reaches `S3Access`; (d) it requires `eq` conditions for the three signing fields, checks a 15-minute skew on `x-amz-date`, answers `InvalidPolicyDocument` where S3 answers `AccessDenied "Invalid according to Policy: …"`, fails an uninterpretable `success_action_redirect` after the object was stored, and writes `Location` as `/<bucket>/<key>`. So: `mucket-s3` reads the form itself with `s3s_multipart::{Multipart, Part, PartDataStream}` (the stream ends at the delimiter after the file and interprets nothing behind it; end of body before the delimiter is `IncompleteStreamPart`), parses the policy with `s3s::post_policy::PostPolicy::from_base64` (public model, own verification), signs with `s3s_sigv4::calculate_signature`, and calls `object_ops::put_object` with an `S3Request` whose fields are all public. Spec §9 "uses `s3s`'s form parser and policy-document support" stays true at the crate level; Task 14 rewords it. Cost if the owner prefers s3s's path: Tasks 7–8 shrink to a `post_object` trait method, at the price of (a)–(d) as listed deviations and a hard `411` for chunked forms.
2. **OPTIONS never reaches s3s.** s3s has no CORS support and would run signature verification first. `HttpService` answers every `OPTIONS` itself on both listeners; an `OPTIONS` without `Origin` is S3's `400 BadRequest`.
3. **CORS and website documents are stored as Mucket's own JSON, read by separate accessors.** `Bucket` (read on every request) does not carry them; `Store::bucket_cors(name)` is the single read a preflight makes. JSON of a validated model, not the client's XML: what is stored is what is evaluated, and Get re-serialises through the s3s DTOs. Values keep their bytes; element order inside a rule follows the DTO.
4. **CORS headers are computed after the response.** The grant is looked up when the response is ready, so one code path covers s3s, POST and error responses; a request that deletes the bucket gets none, one that puts a configuration is judged by the new one (unverified either way).
5. **The redirect location is a `headers` entry, not a column.** `ObjectMeta.headers["x-amz-website-redirect-location"]`, stored per version and per upload by the existing JSON columns — no schema change, Plan 3's version semantics apply as they are. CopyObject never copies it (research 39).
6. **Unknown POST fields answer `501`.** S3 documents no behaviour for a field it does not know outside a policy (inside one, it must be covered). Mucket refuses every name outside the "Fields" table (deviation `post-unsupported-fields`), including `if-match` / `if-none-match`, SigV2 fields and SSE-KMS/SSE-C fields. `x-ignore-*` and everything after `file` are ignored because S3 documents exactly that.
7. **Size limits of a form are enforced on the stream.** The file length is not known up front (no dependence on `Content-Length`; chunked forms work). `SizeGuard` stops reading at `max + 1` bytes and fails a stream that ends below `min`; put_object then drops the pending blob. `EntityTooSmall` therefore costs one upload of at most `min − 1` bytes.
8. **POST signature errors.** Malformed signing fields → `400 InvalidArgument`; wrong region → the code header authentication gives (`AuthorizationHeaderMalformed`); everything else `403`. A form with `policy` but no signature fields is not anonymous: it is refused for the missing field. All unverified beyond research 22–27.
9. **`Location` of a POST response names this server.** `<scheme>://<Host header>/<bucket>/<key>` (or the virtual-host form); AWS returns its own object URL. Tests assert the suffix `/<key>` and the bucket, which holds on both targets.
10. **One accept loop, two listeners, one connection budget.** `serve` selects over both listeners after taking a slot; draining, the join set and the hyper builder are shared. A separate budget would double the worst-case socket memory `docs/sizing.md` is built on.
11. **Website host parsing follows S3's CNAME rule.** A `Host` outside `MUCKET_WEBSITE_DOMAIN` is taken as the bucket name itself, so a bucket named like a domain can be served through a proxy; the bare domain is simply a bucket that does not exist (AWS redirects it to its product page — not reproduced, listed in `website-bare-endpoint`).
12. **Which errors use the error document.** `403` and `404` from the object lookup only; `405` (observed), `400`, `412`, `416`, `500` get the plain page. AWS documents "4XX"; `412`/`416` are this plan's choice (research 33).
13. **Website responses ignore the query string and send no `x-amz-*` object headers beyond metadata.** `response-*` overrides and `versionId` are not honoured there; `Location` values drop the query. Unverified; the REST endpoint is the place for those.
14. **Preflight on the website listener.** Research 14 found nothing either way. A browser needs a preflight for any non-simple cross-origin `GET`, so the website listener answers `OPTIONS` with the same function; a `# unverified:` case pins it and Plan 7 decides.
15. **Error bodies lack `BucketName`.** s3s cannot add elements to a typed operation's error; `NoSuchCORSConfiguration` and `NoSuchWebsiteConfiguration` bodies carry code, message and ids only (deviation `config-error-bucket-name`, one pair of cases in Task 3). The website's HTML pages do carry it.
16. **Conformance against AWS.** Preflight and POST go path-style to the regional endpoint; the website goes to `http://<bucket>.<suffix>` with the suffix of research 42 (override: `CONFORMANCE_WEBSITE_SUFFIX`). On Mucket the same request goes to the in-process website listener with `Host: <bucket>.s3-website.localhost`. The raw client stops following redirects (`reqwest::redirect::Policy::none()`): no existing test relies on following one. Virtual-host preflight is tested at process level (`MUCKET_DOMAIN` is unset in the conformance server).
17. **Spec vs this plan.** §9 "uses `s3s`'s form parser and policy-document support" → Decision 1. §10 "`GET` and `HEAD` only" → plus CORS `OPTIONS` (Decision 14). §6 "CORS wrapper around the S3 service" → the pure logic is in `mucket-s3`, the wrapping in `mucket`'s `HttpService`. §7 "website redirect" among the system headers → Decision 5. Task 14 writes these into the spec.
18. **Restart safety: what the review of the design found.** Held: one column per document, one transaction per write, no cache, POST on PutObject's path. Decided because it would not hold otherwise: (a) process-level tests must set `MUCKET_WEBSITE_ADDR` or two servers collide on `:9001` — `tests/common/mod.rs::Mucket::spawn` adds `127.0.0.1:0` when the variable is absent; (b) no host or port is stored — Locations are built from the request's `Host` at request time; (c) a POST killed after the blob rename and before the SQLite commit leaves an orphan blob, removed by GC after the grace period like PutObject's (Task 13 asserts no object and no tmp file, not zero blobs).

---

### Task 1: Store — CORS and website documents

**Files:**
- Modify: `crates/mucket-store/src/{schema.rs,bucket.rs}`, `README.md` (only if it names the schema's columns)
- Test: `crates/mucket-store/tests/bucket.rs`

**Interfaces:**
- Consumes: `Store`, `db.read` / `db.write`, `ensure_bucket`, `Bucket` (`bucket.rs`); the pattern of `bucket_tags` / `set_bucket_tags`.
- Produces:

```sql
-- schema.rs, edited in place
buckets: + cors TEXT, + website TEXT        -- NULL = no configuration; opaque documents to the store
```

```rust
// bucket.rs — Bucket itself is unchanged (Decision 3)
impl Store {
    pub async fn bucket_cors(&self, name: &str) -> Result<Option<String>, StoreError>;                              // NoSuchBucket; one SELECT by name
    pub async fn set_bucket_cors(&self, bucket: &Bucket, cors: Option<String>) -> Result<(), StoreError>;           // NoSuchBucket
    pub async fn bucket_website(&self, bucket: &Bucket) -> Result<Option<String>, StoreError>;                      // NoSuchBucket
    pub async fn set_bucket_website(&self, bucket: &Bucket, website: Option<String>) -> Result<(), StoreError>;     // NoSuchBucket
}
```

The three methods taking `&Bucket` match on `id` **and** `uuid` (`ensure_bucket` inside the transaction for the setters; `WHERE id = ?1 AND uuid = ?2` for the read), so a handle of a deleted and recreated bucket is `NoSuchBucket`. Each setter is one `Immediate` transaction with one `UPDATE`.

- [ ] **Step 1: Failing store tests** in `tests/bucket.rs`:

```rust
#[tokio::test] async fn cors_and_website_documents_round_trip() {
    // fresh bucket: bucket_cors("b") == None, bucket_website(&b) == None; set_bucket_cors(&b, Some("{\"rules\":[]}")) → bucket_cors Some(that);
    // set_bucket_website(&b, Some("w")) → Some("w") and bucket_cors unchanged; set_*(None) → None; a 200,000-byte document round-trips
}
#[tokio::test] async fn config_accessors_check_the_bucket() {
    // bucket_cors("nope") → Err NoSuchBucket; delete b, create b again: set_bucket_cors(&old), set_bucket_website(&old), bucket_website(&old)
    // → Err NoSuchBucket; bucket_cors("b") == None (the new bucket has no document)
}
#[tokio::test] async fn reopen_preserves_bucket_configs() {
    // set both, drop the Store, Store::open on the same dir → both documents equal; set_bucket_cors(None), reopen → None, website still there
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-store --test bucket` → FAIL (methods missing).
- [ ] **Step 3: Implement** the Interfaces block.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(store): bucket cors and website documents`.

---

### Task 2: CORS model, validation and matcher (pure)

**Files:**
- Create: `crates/mucket-s3/src/cors.rs`
- Modify: `crates/mucket-s3/src/lib.rs` (`pub mod cors;`), `crates/mucket-s3/Cargo.toml` (`serde = { version = "1", features = ["derive"] }`, `serde_json.workspace = true`)
- Test: unit tests in `cors.rs`

**Interfaces:**
- Consumes: `s3s::dto::{CORSConfiguration, CORSRule}`; "CORS design" (Validation, Matching, Grant → headers).
- Produces:

```rust
pub const MAX_CORS_RULES: usize = 100;
pub const MAX_CORS_ID_LEN: usize = 255;
pub const CORS_METHODS: [&str; 5] = ["GET", "PUT", "POST", "DELETE", "HEAD"];
pub const CORS_VARY: &str = "Origin, Access-Control-Request-Headers, Access-Control-Request-Method";
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CorsRule { pub id: Option<String>, pub allowed_origins: Vec<String>, pub allowed_methods: Vec<String>, pub allowed_headers: Vec<String>,
                      pub expose_headers: Vec<String>, pub max_age_seconds: Option<u32> }
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CorsConfig { pub rules: Vec<CorsRule> }
impl CorsConfig {
    pub fn from_dto(dto: &CORSConfiguration) -> S3Result<CorsConfig>;      // "Validation" rows 1–5
    pub fn to_dto(&self) -> Vec<CORSRule>;                                 // empty lists → None members
    pub fn to_json(&self) -> String;
    pub fn from_json(text: &str) -> Result<CorsConfig, serde_json::Error>;
}
#[derive(Clone, Copy, Debug)]
pub struct CorsRequest<'a> { pub origin: &'a str, pub method: &'a str, pub request_headers: Option<&'a str> }   // request_headers: raw Access-Control-Request-Headers
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CorsGrant { pub allow_origin: String, pub allow_credentials: bool, pub allow_methods: String, pub allow_headers: Option<String>,
                       pub expose_headers: Option<String>, pub max_age: Option<u32> }
pub fn evaluate(config: &CorsConfig, request: &CorsRequest<'_>) -> Option<CorsGrant>;
impl CorsGrant { pub fn write(&self, headers: &mut HeaderMap, preflight: bool); }
// inserts the Access-Control-* headers (Allow-Headers only when preflight) and appends CORS_VARY to Vary; a value that is not a valid
// HeaderValue (cannot happen for a validated config and a parsed request) skips that header
```

- [ ] **Step 1: Failing unit tests** (helpers: `rule(origins, methods, headers)`; `cfg(rules)`; `ask(cfg, origin, method, headers)` = `evaluate`):

```rust
#[test] fn validation_rows() {
    // 0 rules, 101 rules, a rule with no origins, with no methods, ID of 256 chars, MaxAgeSeconds -1 → code MalformedXML;
    // 100 rules, ID of 255 chars, MaxAgeSeconds 0 → Ok.  method "PATCH" → InvalidRequest, message ends "Unsupported method is PATCH";
    // "get" → InvalidRequest (case-sensitive).  origin "http://*.a.*" → InvalidRequest `AllowedOrigin "http://*.a.*" can not have more than one wildcard.`;
    // header "x-*-*" → InvalidRequest; expose header "x-amz-*" → InvalidRequest; origins "*" and "https://a.example" together, origin "" → Ok
}
#[test] fn json_round_trip_keeps_bytes() {
    // from_json(to_json(c)) == c for a config with mixed-case headers "x-AMZ-Meta-A", origin "HTTP://A.example", id Some("r1"), max_age Some(3000);
    // to_dto: a rule without headers / expose headers / id has those members None
}
#[test] fn origin_matching() {
    // "*" matches anything; "https://a.example" matches only itself (not "http://a.example", not "https://a.example/", not "HTTPS://A.EXAMPLE");
    // "http://*.example.com" matches "http://x.example.com" and "http://.example.com", not "http://example.com", not "https://x.example.com";
    // "http://a*" matches "http://a" (empty run)
}
#[test] fn every_requested_header_must_match() {
    // rule headers ["content-type", "x-amz-*"]: Some("Content-Type") ✓; Some("x-AMZ-date,CONTENT-TYPE") ✓ (no spaces);
    // Some("x-amz-date, authorization") ✗; Some(" , ") ✓ (nothing requested); rule with no headers: None ✓, Some("x-a") ✗; rule ["*"]: anything ✓
}
#[test] fn first_matching_rule_wins() {
    // rules [ (https://a.example, [GET], max_age 10), (*, [GET, PUT], max_age 20) ]: (a.example, GET) → max_age 10, allow_origin echoed, credentials true;
    // (a.example, PUT) → second rule: allow_origin "*", credentials false, allow_methods "GET, PUT"; (b.example, DELETE) → None
}
#[test] fn grant_fields() {
    // allow_headers: request "X-B, x-a" → Some("x-b, x-a"); no request headers → None; expose ["ETag","x-amz-request-id"] → Some("ETag, x-amz-request-id"),
    // none → None; pattern origin "http://*.example.com" + Origin "http://x.example.com" → allow_origin "http://x.example.com", credentials true
}
#[test] fn write_headers() {
    // preflight true: access-control-allow-origin, -allow-methods, -allow-headers, -expose-headers, -max-age, -allow-credentials "true", vary == CORS_VARY;
    // preflight false: no -allow-headers; allow_origin "*": no -allow-credentials; an existing "Vary: Accept-Encoding" is kept (two values)
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-s3 --lib cors` → FAIL.
- [ ] **Step 3: Implement** the Interfaces block. The wildcard test is "prefix before `*` and suffix after it, lengths permitting" — no dependency on `mucket-iam`'s matcher (`?` is not a wildcard here).
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(s3): CORS configuration model, validation and rule matcher`.

---

### Task 3: PutBucketCors, GetBucketCors, DeleteBucketCors

**Files:**
- Create: `crates/mucket-s3/src/cors_ops.rs`, `conformance/tests/cors.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,actions.rs,access.rs}`, `crates/mucket/src/server.rs` (`needs_body_digest` + its test), `conformance/cases.toml`, `README.md`
- Test: `conformance/tests/cors.rs`, unit tests in `server.rs`, `access.rs`

**Interfaces:**
- Consumes: `CorsConfig` (Task 2); `Store::{bucket_cors, set_bucket_cors, get_bucket}` (Task 1); `verify_body_digest`, `body_digest`; `ACTIONS`, `body_cap` (Plan 4).
- Produces:

```rust
// cors_ops.rs
pub(crate) async fn put_bucket_cors(s3: &MucketS3, req: S3Request<PutBucketCorsInput>) -> S3Result<S3Response<PutBucketCorsOutput>>;
pub(crate) async fn get_bucket_cors(s3: &MucketS3, req: S3Request<GetBucketCorsInput>) -> S3Result<S3Response<GetBucketCorsOutput>>;
pub(crate) async fn delete_bucket_cors(s3: &MucketS3, req: S3Request<DeleteBucketCorsInput>) -> S3Result<S3Response<DeleteBucketCorsOutput>>;
// actions.rs rows: DeleteBucketCors → Bucket ["s3:PutBucketCORS"]; GetBucketCors → Bucket ["s3:GetBucketCORS"]; PutBucketCors → Bucket ["s3:PutBucketCORS"]
// access.rs: body_cap("PutBucketCors") == Some(65_536)
// server.rs: needs_body_digest → PUT keys gain `cors`
```

`put`: `get_bucket` → `verify_body_digest(&req.headers, body_digest(&req.extensions), true)` → `CorsConfig::from_dto` → `set_bucket_cors(Some(to_json()))` → `200`. `get`: `bucket_cors(name)` → `None` → `404 NoSuchCORSConfiguration` "The CORS configuration does not exist"; `from_json` failure → logged, `InternalError`; else `cors_rules: Some(to_dto())`. `delete`: `set_bucket_cors(None)` → `204` (`StatusOverride` as the other deletes do), also when there was none.

- [ ] **Step 1: Failing unit tests.** `server.rs` `body_digest_applies_to_xml_bodies_only`: `PUT /b?cors` → true, `GET /b?cors`, `DELETE /b?cors` → false. `access.rs` `body_caps`: `body_cap("PutBucketCors") == Some(65_536)`.
- [ ] **Step 2: Failing conformance tests** (`cors.rs`; helper `put_cors(t, bucket, rules: Vec<aws_sdk_s3::types::CorsRule>)` through the SDK inside `t.eventually`; `cors_rule(origins, methods, headers)` builds one):

```rust
#[tokio::test] async fn put_get_delete_bucket_cors() {      // ops PutBucketCors, GetBucketCors, DeleteBucketCors
    // fresh bucket: Get → 404 "NoSuchCORSConfiguration"; Delete → 204.  Put two rules (rule 1: ID "r1", origins ["https://a.example"], methods [GET, PUT],
    // headers ["x-AMZ-Meta-A"], expose ["ETag"], MaxAgeSeconds 3000; rule 2: origins ["*"], methods [GET]) → 200, empty body.
    // Get → the two rules in order, every list and value equal, rule 2 without AllowedHeaders, ExposeHeaders, ID, MaxAgeSeconds.
    // Put one other rule → Get shows only it.  Delete → 204; Get → 404
}
#[tokio::test] async fn put_bucket_cors_validation() {       // ops PutBucketCors, GetBucketCors
    // raw PUT ?cors (Content-MD5 set): method PATCH → 400 "InvalidRequest", message "Found unsupported HTTP method in CORS config. Unsupported method is PATCH";
    // <CORSConfiguration/> → 400 "MalformedXML"; origin "http://*.a.*" → 400 "InvalidRequest"; header "x-*-*" → 400 "InvalidRequest"; 101 rules → 400;
    // body "not xml" → 400 "MalformedXML".  Afterwards Get → 404 "NoSuchCORSConfiguration"
}
#[tokio::test] async fn put_bucket_cors_integrity_header() { // ops PutBucketCors
    // raw PUT without Content-MD5 and without x-amz-checksum-* → 400 "InvalidRequest"; wrong Content-MD5 → 400 "BadDigest"; right one → 200;
    // x-amz-checksum-crc32 of the body, no Content-MD5 → 200
}
#[tokio::test] async fn bucket_cors_errors() {               // ops PutBucketCors, GetBucketCors, DeleteBucketCors
    // the three ops on a random bucket name → 404 "NoSuchBucket"; a fresh user without policies → 403 "AccessDenied" on all three;
    // with Allow s3:GetBucketCORS only → Get 404 "NoSuchCORSConfiguration", Put 403
}
#[tokio::test] async fn cors_error_has_bucket_name() {                   // AWS only; deviation config-error-bucket-name
    // Get on a fresh bucket → error_field("BucketName") == Some(bucket)
}
#[tokio::test] async fn cors_error_has_bucket_name_current_behavior() {  // Mucket only; same deviation
    // error_field("BucketName") == None; Code and Message as above
}
```

Deviation: `config-error-bucket-name: Mucket's NoSuchCORSConfiguration error body carries no BucketName element; AWS includes the bucket name`.

- [ ] **Step 3: Run** `cargo test -p mucket --lib body_digest && cargo test -p mucket-s3 --lib body_caps && cargo test -p conformance --test cors` → FAIL.
- [ ] **Step 4: Implement.** Flip the three ops; trait methods in `lib.rs`; `mod cors_ops;`; the three `ACTIONS` rows.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README: Status gains the three ops; the deviation line. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketCors.html` on `put_get_delete_bucket_cors`; `# source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json` on `put_bucket_cors_validation`, `cors_error_has_bucket_name`; `# unverified:` on `put_bucket_cors_integrity_header` ("InvalidRequest when neither Content-MD5 nor a checksum header is sent"), `bucket_cors_errors`, and on the wildcard and 101-rule rows of `put_bucket_cors_validation` (a second comment line).
- [ ] **Step 7: Commit** `feat(s3): bucket CORS configuration operations`.

---

### Task 4: Preflight — `OPTIONS` answered before authentication

**Files:**
- Create: `crates/mucket-s3/src/{addressing.rs,http_error.rs}`, `crates/mucket/tests/cors_preflight.rs`
- Modify: `crates/mucket-s3/src/{cors.rs,lib.rs}` (`pub mod addressing; pub mod http_error;`), `crates/mucket-s3/Cargo.toml` (`bytes = "1"`), `crates/mucket/src/server.rs`, `conformance/tests/cors.rs`, `conformance/cases.toml`
- Test: unit tests in `addressing.rs`, `http_error.rs`, `cors.rs`; `crates/mucket/tests/cors_preflight.rs`; `conformance/tests/cors.rs`

**Interfaces:**
- Consumes: `CorsConfig`, `CorsRequest`, `CorsGrant`, `evaluate` (Task 2); `Store::bucket_cors` (Task 1); `stamp_error_body`, `new_request_id`, `new_id_2` (`server.rs`); "CORS design" (Addressing, Preflight).
- Produces:

```rust
// addressing.rs
#[derive(Clone, Debug, PartialEq, Eq)] pub struct RequestTarget { pub bucket: String, pub key: Option<String>, pub virtual_host: bool }
pub fn strip_port(host: &str) -> String;                                   // lowercased; "[::1]:9000" → "[::1]"
pub fn request_target(domain: Option<&str>, host: Option<&str>, path: &str) -> Option<RequestTarget>;
// http_error.rs
pub fn error_response(status: StatusCode, code: &str, message: &str, extra: &[(&str, &str)]) -> http::Response<s3s::Body>;
// body `<?xml version="1.0" encoding="UTF-8"?><Error><Code>…</Code><Message>…</Message>{<Name>value</Name> per extra}</Error>`, text XML-escaped,
// Content-Type application/xml, Content-Length set
// cors.rs
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum ResourceType { Bucket, Object }       // as_str: "BUCKET" / "OBJECT"
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Preflight {
    Allowed(CorsGrant),
    Denied { status: StatusCode, code: &'static str, message: &'static str, method: Option<String>, resource_type: Option<ResourceType> },
}
pub async fn preflight(store: &Store, target: Option<&RequestTarget>, headers: &HeaderMap) -> Preflight;       // the "Preflight" table, top to bottom
pub fn preflight_response(answer: &Preflight) -> http::Response<s3s::Body>;
// server.rs
struct HttpService { /* + store: Store, domain: Option<String> */ }
```

`HttpService::call`: after the health check and the request ids, `Method::OPTIONS` → `preflight(&store, request_target(domain, Host, path).as_ref(), headers)` → `preflight_response`; the request body is dropped unread and the response gets `Connection: close` when the request has `Transfer-Encoding` or a `Content-Length` other than `0`; then `stamp_error_body`, the two id headers and the access log line like every response. `OPTIONS` never reaches `s3.call`. Header values that are not visible ASCII (`Origin`, `Access-Control-Request-*`) count as absent.

- [ ] **Step 1: Failing unit tests.**

```rust
// addressing.rs
#[test] fn targets() {
    // (None, Some("127.0.0.1:9000"), "/b/k%20x/y") → bucket "b", key Some("k x/y"), virtual_host false; "/b" and "/b/" → key None; "/" → None;
    // (Some("s3.test"), Some("B.S3.Test:9000"), "/k") → bucket "b", key Some("k"), virtual_host true; same host, "/" → key None;
    // (Some("s3.test"), Some("s3.test"), "/b/k") → path-style; (Some("s3.test"), Some("other.example"), "/b") → path-style;
    // (None, None, "/b/k") → path-style; "/b/%ff" and "/%zz" → None;  strip_port("[::1]:9000") == "[::1]", strip_port("Host") == "host"
}
// http_error.rs
#[test] fn error_bodies() {
    // error_response(403, "AccessForbidden", "a <b> & 'c'", &[("Method","PUT"),("ResourceType","OBJECT")]): status 403, content-type application/xml,
    // body parses as XML with Code, Message == "a <b> & 'c'", Method, ResourceType in that order; content-length == body length
}
// cors.rs (temp Store; bucket "b" with config [ (https://a.example, [GET, PUT], ["x-amz-*"]) ]; bucket "plain" without one; hdr(&[(name, value)]))
#[tokio::test] async fn preflight_answers() {
    // b/k, Origin https://a.example, ACRM PUT, ACRH "X-Amz-Date" → Allowed(grant: allow_origin echoed, allow_methods "GET, PUT", allow_headers Some("x-amz-date"));
    // bucket URL "b" with the same headers → Allowed
}
#[tokio::test] async fn preflight_denials() {
    // no Origin (bucket b, bucket "nope", no target) → Denied 400 "BadRequest", method None, resource_type None;
    // target None + Origin → 403 "AccessForbidden" "CORSResponse: Bucket not found", method Some("OPTIONS"), Bucket; bucket "nope" → the same;
    // "plain"/k, ACRM PUT → 403 "CORSResponse: CORS is not enabled for this bucket.", Some("PUT"), Bucket; without ACRM → Some("OPTIONS");
    // b/k, Origin https://evil.example, ACRM GET → 403, message starts "CORSResponse: This CORS request is not allowed." and contains "evalution",
    // Some("GET"), Object; bucket URL → Bucket; ACRM DELETE → 403; ACRH "authorization" → 403; no ACRM → 403 with Some("OPTIONS");
    // a stored document "{broken" → Denied 500 "InternalError"
}
```

- [ ] **Step 2: Failing process-level tests** (`crates/mucket/tests/cors_preflight.rs`; in-process `Server` from `common::config` with `domain: Some("s3.test")`, a bucket and a CORS rule created with the SDK client; raw sockets as in `hardening.rs`):

```rust
#[tokio::test(flavor = "multi_thread")] async fn preflight_never_reads_the_body() {
    // "OPTIONS /b/k HTTP/1.1" with Origin, Access-Control-Request-Method: PUT, Content-Length: 1000000 and no body bytes → within 2 s:
    // "HTTP/1.1 200 OK", access-control-allow-origin present, "connection: close", x-amz-request-id and x-amz-id-2 present, empty body
}
#[tokio::test(flavor = "multi_thread")] async fn preflight_virtual_host() {
    // Host b.s3.test:<port>, "OPTIONS /k" → 200 with the grant; "OPTIONS /" → 200; Host nope.s3.test → 403, body has <Message>CORSResponse: Bucket not found</Message>
    // and <RequestId> equal to the x-amz-request-id header
}
#[tokio::test(flavor = "multi_thread")] async fn preflight_ignores_credentials() {
    // an OPTIONS with a syntactically broken Authorization header and with a valid-looking one for an unknown key → 200 both times
}
```

- [ ] **Step 3: Failing conformance tests** (`cors.rs`; `options(t, path)` = `t.raw().request(Method::OPTIONS, path).unsigned()`):

```rust
#[tokio::test] async fn preflight_allowed() {                // ops PutBucketCors
    // rule (origins [https://a.example, http://*.b.example], methods [GET, PUT], headers [content-type, x-amz-*], expose [ETag, x-amz-request-id], max age 600).
    // OPTIONS /<b>/k, Origin https://a.example, ACRM PUT, ACRH "Content-Type, X-AMZ-Date" → 200, empty body, access-control-allow-origin "https://a.example",
    // -allow-methods "GET, PUT", -allow-headers "content-type, x-amz-date", -expose-headers "ETag, x-amz-request-id", -max-age "600",
    // -allow-credentials "true", vary contains "Origin, Access-Control-Request-Headers, Access-Control-Request-Method".
    // Origin http://x.b.example → -allow-origin "http://x.b.example".  OPTIONS /<b> (bucket URL) → 200.  No ACRH → no -allow-headers header.
    // the key need not exist, and the request is unsigned
}
#[tokio::test] async fn preflight_wildcard_origin() {        // ops PutBucketCors
    // rule (["*"], [GET], no headers): Origin https://any.example, ACRM GET → 200, -allow-origin "*", no -allow-credentials, no -max-age, no -expose-headers;
    // ACRH "x-custom" → 403 "AccessForbidden"
}
#[tokio::test] async fn preflight_failures() {               // ops PutBucketCors
    // fresh bucket without CORS: OPTIONS /<b>/k + Origin + ACRM PUT → 403 "AccessForbidden", Message "CORSResponse: CORS is not enabled for this bucket.",
    // error_field("Method") "PUT", error_field("ResourceType") "BUCKET".  After a rule for https://a.example [GET]: Origin https://evil.example → 403, Message
    // starting "CORSResponse: This CORS request is not allowed.", Method "GET", ResourceType "OBJECT"; ACRM DELETE → 403; none of the 403s has an
    // access-control-* header.  No Origin → 400 "BadRequest" "Insufficient information. Origin request header needed.".
    // random bucket name + Origin → 403 "AccessForbidden" "CORSResponse: Bucket not found"
}
#[tokio::test] async fn preflight_without_request_method() { // ops PutBucketCors — unverified
    // rule present, Origin allowed, no Access-Control-Request-Method → 403 "AccessForbidden"
}
```

- [ ] **Step 4: Run** `cargo test -p mucket-s3 --lib addressing && cargo test -p mucket-s3 --lib preflight && cargo test -p mucket --test cors_preflight && cargo test -p conformance --test cors preflight` → FAIL.
- [ ] **Step 5: Implement** the Interfaces block.
- [ ] **Step 6: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 7: Docs.** `# source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_cors.snapshot.json` on `preflight_allowed`, `preflight_wildcard_origin`, `preflight_failures`; `# unverified: a preflight without Access-Control-Request-Method is the "not allowed" 403` on `preflight_without_request_method`.
- [ ] **Step 8: Commit** `feat(server): CORS preflight answered before authentication`.

---

### Task 5: CORS headers on actual responses

**Files:**
- Modify: `crates/mucket-s3/src/cors.rs`, `crates/mucket/src/server.rs`, `conformance/tests/cors.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `cors.rs`; `conformance/tests/cors.rs`

**Interfaces:**
- Consumes: `request_target` (Task 4); `evaluate`, `CorsGrant::write`, `CorsConfig::from_json` (Task 2); `Store::bucket_cors`.
- Produces:

```rust
// cors.rs
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CorsProbe { pub bucket: String, pub origin: String, pub method: String, pub request_headers: Option<String> }
pub fn probe(target: Option<&RequestTarget>, method: &Method, headers: &HeaderMap) -> Option<CorsProbe>;
// None without a target or without a visible-ASCII Origin; method = Access-Control-Request-Method when present, else the request method
pub async fn grant_for(store: &Store, probe: &CorsProbe) -> Option<CorsGrant>;
// bucket_cors → from_json → evaluate; NoSuchBucket, no document → None; parse or store error → tracing::error!, None
```

`HttpService::call` computes `probe(..)` before dispatch for every non-`OPTIONS` request except the health check; after the response is final (status override, `stamp_error_body`, `mark_partial_head`) and before the id headers: `if let Some(g) = grant_for(&store, &probe).await { g.write(resp.headers_mut(), false) }`. This covers s3s responses, IAM/STS responses (no bucket → no probe) and, from Task 8, form responses.

- [ ] **Step 1: Failing unit tests** in `cors.rs`: `probe_rules` (no Origin → None; no target → None; `GET` + Origin → method "GET"; `GET` + ACRM `PUT` → method "PUT"; ACRH carried over) and `grant_for_is_silent_on_errors` (bucket "nope", bucket without a document, a stored "{broken" → None; matching → Some).
- [ ] **Step 2: Failing conformance tests** (`cors.rs`; rule A = origins [https://a.example], methods [GET, HEAD, PUT], expose [ETag], max age 60):

```rust
#[tokio::test] async fn actual_request_gets_cors_headers() { // ops PutBucketCors, GetObject, HeadObject, PutObject
    // signed GET /<b>/k with Origin https://a.example → 200, access-control-allow-origin "https://a.example", -allow-methods "GET, HEAD, PUT",
    // -expose-headers "ETag", -max-age "60", -allow-credentials "true", vary contains "Origin", no -allow-headers; HEAD and PUT the same set
}
#[tokio::test] async fn no_cors_headers_without_a_match() {  // ops PutBucketCors, GetObject, DeleteObject
    // GET with Origin https://evil.example → 200 with the body, no access-control-* header, no vary; DELETE with Origin https://a.example (method not in the rule)
    // → 204, none; GET without Origin → none; GET on a bucket without CORS + Origin → none
}
#[tokio::test] async fn cors_headers_on_errors_and_304() {   // ops PutBucketCors, GetObject — unverified
    // Origin https://a.example on: signed GET of a missing key (404), unsigned GET (403), GET with If-None-Match: <etag> (304) → each carries
    // access-control-allow-origin "https://a.example"
}
#[tokio::test] async fn actual_request_with_request_method_header() { // ops PutBucketCors, GetObject
    // rule [GET] only: GET + Origin https://a.example + Access-Control-Request-Method: PUT → 200, no access-control-* header;
    // + Access-Control-Request-Headers: x-not-allowed (rule has no headers) → 200, none
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib cors && cargo test -p conformance --test cors` → FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README: a "CORS" paragraph (3–4 sentences): configure with `put-bucket-cors`; preflight is answered without authentication; headers are added to every response of a matching request; requests without `Origin` cost nothing. `# source:` (the snapshot URL of Task 4) on `actual_request_gets_cors_headers`, `no_cors_headers_without_a_match`, `actual_request_with_request_method_header`; `# unverified: CORS headers accompany 403, 404 and 304 responses` on `cors_headers_on_errors_and_304`.
- [ ] **Step 7: Commit** `feat(server): CORS headers on responses to matching cross-origin requests`.

---

### Task 6: `x-amz-website-redirect-location` on PutObject, CreateMultipartUpload and CopyObject

**Files:**
- Create: `conformance/tests/redirect_location.rs`
- Modify: `crates/mucket-s3/src/{object_headers.rs,object_ops.rs,copy_ops.rs,multipart_ops.rs,unsupported.rs}`, `conformance/tests/{objects.rs,multipart.rs,copy.rs}`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `object_headers.rs`; `conformance/tests/redirect_location.rs`

**Interfaces:**
- Consumes: `object_meta!`, `ObjectHeaders`, `check_object_write_input!`, the copy handlers' `Directive` handling; `ObjectMeta.headers`.
- Produces:

```rust
// object_headers.rs
pub(crate) const WEBSITE_REDIRECT_LOCATION: &str = "x-amz-website-redirect-location";
pub(crate) const MAX_REDIRECT_LOCATION_LEN: usize = 2048;
pub(crate) fn website_redirect(value: Option<&str>) -> S3Result<()>;
// Ok for None; else the value must start with "/", "http://" or "https://", be ≤ 2,048 bytes and contain no control character →
// 400 S3ErrorCode::Custom("InvalidRedirectLocation"): "The website redirect location must have a prefix of 'http://' or 'https://' or '/'." /
// "The length of website redirect location cannot exceed 2,048 characters."
pub(crate) fn stored_redirect(version: &ObjectVersion) -> Option<&str>;      // meta.headers[WEBSITE_REDIRECT_LOCATION]
// ObjectHeaders gains website_redirect_location: Option<String>, set by ObjectHeaders::new, copied into GetObjectOutput / HeadObjectOutput
```

`object_meta!` keeps `input.website_redirect_location.take()` under `WEBSITE_REDIRECT_LOCATION`. `put_object`, `create_multipart_upload` and `copy_object` call `website_redirect(input.website_redirect_location.as_deref())?` right after their `check_*` call; `check_object_write_input!` loses its `website_redirect_location` reject. CompleteMultipartUpload needs nothing: the upload's `headers` become the version's. `copy_object`, both directives: the destination's `headers` never contain the source's entry; they contain the request's value when one is sent.

- [ ] **Step 1: Failing unit test** in `object_headers.rs` — `website_redirect_validation`: `None`, `/a`, `/`, `http://x`, `https://x/y?z`, a 2,048-byte value starting `/` → Ok; `a`, `ftp://x`, `HTTP://x`, `` (empty), 2,049 bytes, `/a\r\nx: y` → Err code `InvalidRedirectLocation`, status 400.
- [ ] **Step 2: Failing conformance tests** (`redirect_location.rs`):

```rust
#[tokio::test] async fn redirect_location_round_trip() {     // ops PutObject, GetObject, HeadObject
    // Put k with website_redirect_location "/other.html" and body "x" → 200; Get → 200, body "x", website_redirect_location Some("/other.html");
    // Head → the same header; Put k2 with "https://example.com/a?b=c" → returned verbatim; an object put without it has no such header
}
#[tokio::test] async fn redirect_location_is_per_version() { // ops PutObject, GetObject, PutBucketVersioning
    // versioned bucket: v1 with "/one", v2 without, v3 with "/three" → Get versionId v1 "/one", v2 None, v3 "/three"; latest "/three"
}
#[tokio::test] async fn invalid_redirect_location() {        // ops PutObject, CreateMultipartUpload, CopyObject
    // raw PUT with x-amz-website-redirect-location: "other.html" → 400 "InvalidRedirectLocation"; "ftp://x" → 400; a 2,049-character "/aaa…" → 400;
    // CreateMultipartUpload and CopyObject with "other.html" → 400 "InvalidRedirectLocation"; HEAD k → 404 (nothing stored)
}
#[tokio::test] async fn multipart_redirect_location() {      // ops CreateMultipartUpload, UploadPart, CompleteMultipartUpload, HeadObject
    // create with "/mp", one part, complete → Head website_redirect_location Some("/mp")
}
#[tokio::test] async fn copy_does_not_copy_redirect_location() { // ops CopyObject, PutObject, HeadObject
    // src has "/src".  Copy (default COPY) → dst has none.  Copy with website_redirect_location "/dst" → "/dst".
    // Copy with MetadataDirective REPLACE and no header → none; REPLACE + "/r" → "/r".  src still "/src"
}
```

Also in this step: remove `("x-amz-website-redirect-location", …)` from the header lists of `put_object_unsupported_inputs_are_501` (`objects.rs`; the test's name there may differ — it is the one carrying `unsupported-object-headers`), `multipart_unsupported_inputs_are_501` (`multipart.rs`) and `copy_unsupported_inputs_are_501` (`copy.rs`).

Deviation sentences edited (every occurrence in `cases.toml` and the README line, as they stand after Plan 4): in `unsupported-object-headers` delete the words `x-amz-website-redirect-location and ` (leaving `… non-private ACL and grant, and x-amz-write-offset-bytes headers on PutObject, …`); in `multipart-unsupported-inputs` replace `non-private ACL and grant, x-amz-website-redirect-location and x-amz-request-payer headers` with `non-private ACL and grant and x-amz-request-payer headers`; in `copy-unsupported-inputs` delete `x-amz-website-redirect-location, `.

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib website_redirect && cargo test -p conformance --test redirect_location` → FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS (`readme_lists_every_deviation`). fmt + clippy.
- [ ] **Step 6: Docs.** `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/how-to-page-redirect.html` on `redirect_location_round_trip`, `multipart_redirect_location`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html` on `copy_does_not_copy_redirect_location`; `# unverified:` on `invalid_redirect_location` ("InvalidRedirectLocation, the prefix rule and the 2,048 limit"), `redirect_location_is_per_version`.
- [ ] **Step 7: Commit** `feat(s3): x-amz-website-redirect-location stored per version and returned on GET and HEAD`.

---

### Task 7: POST form — streaming reader and policy verification

Not wired to HTTP yet: the `501` gate stays until Task 8. Both modules are `pub(crate)` and carry `#[allow(dead_code)]` on the module declaration until then (removed in Task 8).

**Files:**
- Create: `crates/mucket-s3/src/{post_form.rs,post_policy.rs}`
- Modify: `crates/mucket-s3/src/lib.rs`, `crates/mucket-s3/Cargo.toml` (`s3s-multipart = "=0.17.0"`)
- Test: unit tests in both files

**Interfaces:**
- Consumes: `s3s_multipart::{Boundary, Multipart, Part, PartDataStream, parse_content_disposition, Error}`; `s3s::post_policy::{PostPolicy, PostPolicyCondition}`; "POST design" steps 2, 3, 5 (`${filename}`) and 7.
- Produces:

```rust
// post_form.rs
pub(crate) const MAX_PRE_FILE_BYTES: u64 = 20_480;
pub(crate) const PART_HEADER_LIMIT: usize = 8 * 1024;
pub(crate) type BodyError = Box<dyn std::error::Error + Send + Sync + 'static>;
pub(crate) type FileStream = Pin<Box<dyn Stream<Item = Result<Bytes, BodyError>> + Send + Sync + 'static>>;
pub(crate) struct PostForm {
    pub fields: Vec<(String, String)>,          // lowercased names, order of first appearance, repeated names joined with ","
    pub file_name: String,                      // the file part's filename after its last '/' or '\'; "" when absent
    pub file_content_type: Option<String>,      // the file part's own Content-Type
    pub file: FileStream,                       // ends at the delimiter after the file; what follows is never read
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub(crate) enum FormError { NotMultipart, Malformed, PreFileTooLarge, NoFile }
impl FormError { pub(crate) fn into_s3(self) -> S3Error; }     // codes, statuses and messages of "POST design" steps 2–3
pub(crate) fn boundary(headers: &HeaderMap) -> Result<Vec<u8>, FormError>;
pub(crate) async fn read_form<S>(body: S, boundary: &[u8]) -> Result<PostForm, FormError>
where S: Stream<Item = Result<Bytes, BodyError>> + Send + Sync + Unpin + 'static;
impl PostForm {
    pub(crate) fn get(&self, name: &str) -> Option<&str>;      // name already lowercase
    pub(crate) fn expand_filename(&mut self);                  // every "${filename}" in every value
}
// post_policy.rs
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub(crate) struct SizeRange { pub min: u64, pub max: u64 }
pub(crate) fn check_policy(policy_b64: &str, fields: &[(String, String)], bucket: &str, now: SystemTime) -> S3Result<Option<SizeRange>>;
```

`read_form`: `Multipart::new(body mapped with Error::stream_read_failed, &Boundary::new(boundary)?, PART_HEADER_LIMIT)`; for each part read its headers (`Content-Disposition` → `name`, `filename`; `Content-Type`), then either collect its data as a field value — failing with `PreFileTooLarge` as soon as Σ(name + value bytes) over all fields exceeds `MAX_PRE_FILE_BYTES` — or, for the part named `file`, `take_data_stream()`; `PartDataStream::multipart_consumed() > MAX_PRE_FILE_BYTES` → `PreFileTooLarge`; the stream, with errors boxed, is `PostForm::file` (**not** `into_final()`: the trailer is not validated and later parts are not read). `next_part()` returning `None` → `NoFile`. Every `s3s_multipart::Error` before the file → `Malformed`. `check_policy` follows step 7 exactly; `PostPolicy` already lowercases condition field names and strips `$`.

- [ ] **Step 1: Failing unit tests** in `post_form.rs` (helpers: `form(parts: &[(&str /*disposition params*/, Option<&str> /*content type*/, &[u8])])` builds a body with boundary `b0und4ry`; `chunks(bytes, n)` = a stream yielding `n`-byte chunks; `read(bytes)` = `read_form(chunks(bytes, 7), b"b0und4ry")`):

```rust
#[test] fn boundary_parsing() {
    // "multipart/form-data; boundary=abc" → b"abc"; "Multipart/Form-Data ; charset=utf-8; BOUNDARY=\"a b\"; x=y" → b"a b";
    // NotMultipart for: no Content-Type; two Content-Type headers; "multipart/mixed; boundary=a"; "multipart/form-data+x; boundary=a";
    // "multipart/form-data" (no boundary); boundary of 0 or 71 bytes; a value with a non-ASCII byte; "application/x-multipart-thing"
}
#[tokio::test] async fn fields_and_file() {
    // parts: name="Key" → "k", name="X-Amz-Meta-A" → "1", name="x-amz-meta-a" → "2", name="file"; filename="C:\\dir\\photo.jpg" (Content-Type image/jpeg) → "DATA".
    // fields == [("key","k"), ("x-amz-meta-a","1,2")]; file_name "photo.jpg"; file_content_type Some("image/jpeg"); the file stream concatenates to "DATA".
    // filename="a/b/c.txt" → "c.txt"; no filename → ""; a part named FILE is the file; a field part with its own filename is still a field
}
#[tokio::test] async fn fields_after_the_file_are_not_read() {
    // key, file "DATA", then a part name="submit" → value "Upload": fields == [("key","k")], file == "DATA";
    // the same body cut right after the delimiter that ends the file → identical result
}
#[tokio::test] async fn file_part_is_streamed() {
    // body = a preamble with key + the file part header, then 64 chunks of 1 MiB produced lazily by a stream that counts polls, then the trailer.
    // After read_form returns, the counter is ≤ 2 chunks; pulling 3 items from `file` raises it by ≤ 4; total after draining == 64 MiB
}
#[tokio::test] async fn truncated_file_is_an_error() {
    // body ending in the middle of the file data (no delimiter) → the file stream yields its data and then Err, never a clean end;
    // an Err chunk from the underlying stream → Err from the file stream
}
#[tokio::test] async fn pre_file_fields_are_capped() {
    // one field value of 20,400 bytes → Ok; of 21,000 bytes → PreFileTooLarge, having pulled no more than 21,000 + 8,192 bytes from the body;
    // 300 fields of 100 bytes → PreFileTooLarge; a part-header block of 9,000 bytes → Malformed
}
#[tokio::test] async fn malformed_forms() {
    // empty body, body without the first boundary, a part without Content-Disposition name, a non-UTF-8 field value, a non-UTF-8 field name → Malformed;
    // key field then the closing delimiter → NoFile
}
#[test] fn filename_expansion() {
    // file_name "p.jpg": key "user/${filename}" → "user/p.jpg"; "${filename}/${filename}" → "p.jpg/p.jpg"; another field "t=${filename}" → "t=p.jpg";
    // file_name "": key "a/${filename}" → "a/"
}
#[test] fn form_errors_as_s3() {
    // NotMultipart → 412 "RequestIsNotMultiPartContent"; Malformed → 400 "MalformedPOSTRequest"; PreFileTooLarge → 400 "MaxPostPreDataLengthExceededError";
    // NoFile → 400 "InvalidArgument" "POST requires exactly one file upload per request."
}
```

- [ ] **Step 2: Failing unit tests** in `post_policy.rs` (helpers: `policy(expiration, conditions_json)` → base64; `f(&[(name, value)])`; `T` = a fixed `SystemTime`; `ok(conds, fields)` / `err(conds, fields)` call `check_policy(.., "bkt", T)` with expiration `T + 1 h`):

```rust
#[test] fn conditions() {
    // [{"key":"a"}] vs key "a" → Ok(None); ["eq","$key","a"] vs "b" → AccessDenied, message
    //   `Invalid according to Policy: Policy Condition failed: ["eq", "$key", "a"]`;
    // ["starts-with","$key","user/"] vs "user/x" Ok, vs "other" → `…Policy Condition failed: ["starts-with", "$key", "user/"]`;
    // ["starts-with","$key",""] vs anything Ok; ["eq","$Key","a"] (capitalised) matches field "key";
    // {"bucket":"bkt"} Ok without any bucket field; {"bucket":"other"} → AccessDenied; ["eq","$x-amz-meta-a","1"] with the field absent → AccessDenied;
    // ["starts-with","$content-type","image/"] vs "image/png,image/jpeg" Ok, vs "image/png,text/plain" → AccessDenied
}
#[test] fn uncovered_field_is_refused() {
    // conditions [{"key":"a"}], fields key + x-amz-meta-a → AccessDenied `Invalid according to Policy: Extra input fields: x-amz-meta-a`;
    // exempt without conditions: x-amz-signature, policy, x-ignore-foo; NOT exempt: x-amz-algorithm, x-amz-credential, x-amz-date,
    // x-amz-security-token, success_action_status, content-type, bucket; a starts-with condition covers its field
}
#[test] fn expired_policy_is_refused() {
    // expiration == T → AccessDenied "Invalid according to Policy: Policy expired."; T - 1 s → the same; T + 1 s → Ok
}
#[test] fn size_ranges() {
    // ["content-length-range", 5, 10] → Ok(Some(SizeRange { min: 5, max: 10 })); with a second [8, 20] → { min: 8, max: 10 }; none → Ok(None)
}
#[test] fn invalid_documents() {
    // "!!!", base64 of "not json", of {"conditions":[]} (no expiration), of {"expiration":"yesterday","conditions":[]},
    // of a condition ["like","$key","a"], of ["content-length-range", 10, 5] → 400 "InvalidPolicyDocument", message "Invalid Policy: Invalid JSON."
}
```

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib post_` → FAIL.
- [ ] **Step 4: Implement** the Interfaces block.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Commit** `feat(s3): streaming POST form reader and POST policy verification`.

---

### Task 8: POST Object — signature, authorization, PutObject's write path, success actions

**Files:**
- Create: `crates/mucket-s3/src/post_ops.rs`, `conformance/tests/post_object.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,http_error.rs,actions.rs,op_table.rs}` (`PostObject` → `Implemented`; `plan_four_surface` loses `"PostObject"` from its `NotImplemented` list), `crates/mucket-s3/Cargo.toml` (`s3s-sigv4 = "=0.17.0"`, `subtle = "2"`), `crates/mucket/src/server.rs`, `crates/mucket/tests/hardening.rs`, `conformance/src/lib.rs`, `conformance/Cargo.toml`, `conformance/tests/objects.rs` (delete `post_object_is_501`), `conformance/cases.toml`, `README.md`
- Test: unit tests in `post_ops.rs`, `http_error.rs`, `server.rs`; `crates/mucket/tests/hardening.rs`; `conformance/tests/post_object.rs`

**Interfaces:**
- Consumes: `read_form`, `boundary`, `PostForm`, `FormError`, `check_policy`, `SizeRange`, `FileStream`, `BodyError` (Task 7); `request_target`, `error_response` (Task 4); `website_redirect` (Task 6, through put_object); `object_ops::put_object`; `Access::decide`, `Auth`, `Identities`, `PeerInfo` (Plan 4); `s3s_sigv4::calculate_signature`, `s3s::AmzDate`; `encode_key_path` is **not** available yet — this task adds it to `addressing.rs` (Task 10 consumes it). "POST design" in full.
- Produces:

```rust
// http_error.rs
pub fn s3_error_response(err: &S3Error) -> http::Response<s3s::Body>;
// status = err.status_code(), else the code's default status, else 500; message = err.message() or ""; through error_response
// addressing.rs
pub fn encode_key_path(key: &str) -> String;      // percent-encodes every byte except A-Z a-z 0-9 - . _ ~ and '/'
// post_ops.rs
pub(crate) const MAX_POST_OBJECT_SIZE: u64 = 5 * 1024 * 1024 * 1024;
pub const POST_FORM_TIMEOUT: Duration = Duration::from_secs(30);
pub struct PostService { /* s3: MucketS3, access: Access, identities: Arc<Identities>, domain: Option<String>, form_timeout: Duration */ }
impl PostService {
    pub fn new(s3: MucketS3, access: Access, identities: Arc<Identities>, domain: Option<String>) -> Self;
    #[doc(hidden)] pub fn set_form_timeout(&mut self, timeout: Duration);
    pub async fn call(&self, parts: http::request::Parts, body: s3s::Body) -> http::Response<s3s::Body>;   // steps 1–10; never Err
}
pub(crate) struct SizeGuard<S> { /* inner: S, range: SizeRange, seen: u64, verdict: Arc<AtomicU8> */ }
pub(crate) const SIZE_TOO_LARGE: u8 = 1;
pub(crate) const SIZE_TOO_SMALL: u8 = 2;
impl<S: Stream<Item = Result<Bytes, BodyError>> + Unpin> SizeGuard<S> { pub(crate) fn new(inner: S, range: SizeRange) -> (Self, Arc<AtomicU8>); }
// Stream: passes chunks on while seen ≤ max; the chunk that would pass max → stores SIZE_TOO_LARGE, yields Err, then ends;
// inner end with seen < min → stores SIZE_TOO_SMALL, yields Err, then ends
pub(crate) fn success_redirect(url: &str, bucket: &str, key: &str, etag: &str) -> Option<String>;     // step 10; None = treat as absent
pub(crate) fn post_response_xml(location: &str, bucket: &str, key: &str, etag: &str) -> String;      // step 10, XML-escaped
// actions.rs: row PostObject → Scope::Object, plain ["s3:PutObject"], tagging Some("s3:PutObjectTagging"); condition_extras: S3StorageClass also for "PostObject"
// server.rs
fn is_post_form(method: &Method, headers: &HeaderMap) -> bool;        // the former is_post_object, unchanged predicate
struct HttpService { /* + post: Arc<PostService> */ }
impl Server { #[doc(hidden)] pub fn set_post_form_timeout(&mut self, timeout: Duration); }
// conformance/src/lib.rs
pub struct PostFormBuilder { /* … */ }
impl Target { pub fn post_form(&self, bucket: &str) -> PostFormBuilder; }      // POST {endpoint}/{bucket}, multipart/form-data, unsigned HTTP request
impl PostFormBuilder {
    pub fn field(self, name: &str, value: &str) -> Self;                       // appended before the file, in call order
    pub fn set(self, name: &str, value: &str) -> Self;                         // replaces the value of an existing field (tampering)
    pub fn remove(self, name: &str) -> Self;
    pub fn signed(self, conditions: serde_json::Value, expiration: SystemTime) -> Self;                 // the target's credentials
    pub fn signed_as(self, creds: &Creds, conditions: serde_json::Value, expiration: SystemTime) -> Self;
    pub fn file(self, filename: &str, content_type: Option<&str>, bytes: impl Into<Bytes>) -> Self;
    pub fn after_file(self, name: &str, value: &str) -> Self;
    pub fn header(self, name: &str, value: &str) -> Self;
    pub fn chunked(self) -> Self;                                              // Transfer-Encoding: chunked instead of Content-Length
    pub async fn send(self) -> RawResponse;
}
```

`signed*`: appends to `conditions` (a JSON array) `{"x-amz-algorithm":"AWS4-HMAC-SHA256"}`, `{"x-amz-credential":"<key>/<yyyymmdd>/<region>/s3/aws4_request"}`, `{"x-amz-date":"<yyyymmddThhmmssZ>"}` and, for credentials with a session token, `{"x-amz-security-token":"<token>"}`; policy = base64 of `{"expiration":"<RFC 3339 UTC, seconds>","conditions":[…]}`; signature = `aws_sigv4::sign::v4::calculate_signature(generate_signing_key(secret, now, region, "s3"), policy.as_bytes())`; adds the fields `policy`, `x-amz-algorithm`, `x-amz-credential`, `x-amz-date`, `x-amz-signature` (and `x-amz-security-token`). The harness's signer is an independent implementation of the server's check. `Target::raw()` and the form client are built with `reqwest::redirect::Policy::none()`.

`HttpService::call`: `is_post_form(..)` → `post.call(parts, Body::from(incoming))` (peer info already in the extensions), then the common tail (stamp, CORS grant, ids, log). `POST_OBJECT_NOT_IMPLEMENTED`, `post_object_not_implemented` and the doc comment's "answered here without reading" are removed; the comment states the invariant that survives: s3s never receives a form. `Server::bind` builds `PostService::new(MucketS3::new(store.clone(), settings.clone()), Access::new(identities.clone(), store.clone()), identities.clone(), config.domain.clone())`.

- [ ] **Step 1: Failing unit tests** in `post_ops.rs`, `http_error.rs`, `addressing.rs`:

```rust
#[tokio::test] async fn size_guard() {
    // range 3..=5: chunks "ab","cd" → both pass, clean end, verdict 0; "abc","def" → "abc" passes, then Err, verdict SIZE_TOO_LARGE;
    // "ab" then end → "ab", then Err, verdict SIZE_TOO_SMALL; range 0..=0 with no chunks → clean end; an inner Err passes through, verdict 0
}
#[test] fn redirects() {
    // success_redirect("https://app.example/done", "b", "a b/c", "\"abc\"") == Some("https://app.example/done?bucket=b&key=a%20b%2Fc&etag=%22abc%22");
    // "https://app.example/done?x=1" → "…?x=1&bucket=b&…"; None for "not a url", "/relative", "javascript:alert(1)", "ftp://x/y", "https://a.example/\r\nX: y"
}
#[test] fn post_response_body() {
    // post_response_xml("http://h/b/k%20x", "b", "k x", "\"e\"") parses as XML: root PostResponse, children Location, Bucket, Key, ETag in that order,
    // Key text "k x", ETag text "\"e\""; a key "<a&b>" round-trips through the parser
}
#[test] fn error_response_from_s3_error() {      // http_error.rs
    // s3_error!(NoSuchBucket) → 404, <Code>NoSuchBucket</Code>; s3_error!(AccessDenied, "m") → 403, Message "m"; a Custom code with set_status_code(412) → 412
}
#[test] fn key_path_encoding() {                 // addressing.rs
    // encode_key_path("a b/c+d/é?#") == "a%20b/c%2Bd/%C3%A9%3F%23"; "" → ""; "~._-" unchanged
}
```

- [ ] **Step 2: Failing process-level tests** — `crates/mucket/tests/hardening.rs`: delete `assert_post_rejected_unread` and the eight `multipart_post_*` / `any_multipart_post_is_rejected` tests; add:

```rust
#[tokio::test(flavor = "multi_thread")] async fn non_form_multipart_post_is_412_without_reading_the_body() {
    // head-only chunked POST /nosuchbucketxyz for each of: "Multipart/Mixed; boundary=b", "application/x-multipart-thing", "multipart/form-data+x; boundary=b",
    // "multipart/form-data" (no boundary), two Content-Type lines (application/xml + multipart/form-data; boundary=b), a non-ASCII parameter →
    // within 2 s "HTTP/1.1 412 Precondition Failed", <Code>RequestIsNotMultiPartContent</Code>, <RequestId> == x-amz-request-id, "connection: close"
}
#[tokio::test(flavor = "multi_thread")] async fn form_variants_are_parsed() {
    // a complete unsigned form (key + file) to /nosuchbucketxyz with Content-Type "Multipart/Form-Data ; charset=utf-8; boundary=b0und4ry; x=y"
    // → "HTTP/1.1 404 Not Found", <Code>NoSuchBucket</Code>
}
#[tokio::test(flavor = "multi_thread")] async fn stalled_form_times_out() {
    // start_with(|s| s.set_post_form_timeout(Duration::from_millis(200))); send the head and half of the first field, then nothing →
    // within 2 s "HTTP/1.1 400 Bad Request", <Code>RequestTimeout</Code>, "connection: close"
}
```

`server.rs` unit test `post_forms_are_dispatched`: `is_post_form` is true for the six content types above and for `multipart/form-data; boundary=b`, false for `PUT` with that type and for `POST` with `application/xml`.

- [ ] **Step 3: Failing conformance tests** (`post_object.rs`; `soon()` = now + 10 min; `conds(json!([...]))`; `base(t, bucket, key)` = `t.post_form(bucket).field("key", key)`; every test asserts with `HEAD` whether the object exists):

```rust
#[tokio::test] async fn post_object_signed() {               // ops PostObject, GetObject
    // fields key "dir/a.txt", Content-Type "text/plain", x-amz-meta-color "blue", signed with conditions [{"bucket":b}, ["starts-with","$key","dir/"],
    // {"content-type":"text/plain"}, {"x-amz-meta-color":"blue"}], file "hello" → 204, empty body, ETag header == "\"5d41402abc4b2a76b9719d911017c592\"",
    // Location header ends with "/dir/a.txt".  GetObject → "hello", content type text/plain, metadata color=blue.  The same form sent `chunked()` → 204
}
#[tokio::test] async fn post_success_action_status() {       // ops PostObject
    // "200" → 200 empty; "201" → 201, XML root PostResponse with Bucket == b, Key == key, ETag == the quoted MD5, Location ending "/<key>";
    // "999" → 204; absent → 204 (each field covered by {"success_action_status": v})
}
#[tokio::test] async fn post_success_action_redirect() {     // ops PostObject, HeadObject
    // "https://app.example/done?x=1" → 303, empty body, Location starts with that URL and its query has bucket == b, key == the key, etag == the quoted ETag;
    // "not a url" → 204 and the object exists; with both redirect and success_action_status "201" → 303; a failing upload (expired policy) → 403, no Location
}
#[tokio::test] async fn post_filename_variable() {           // ops PostObject, HeadObject
    // key "up/${filename}", file filename "C:\\x\\photo.jpg", condition ["starts-with","$key","up/"] → 204; HEAD up/photo.jpg → 200
}
#[tokio::test] async fn post_policy_violations_store_nothing() { // ops PostObject, HeadObject
    // each → 403 "AccessDenied" and HEAD 404: key "other/a" against ["starts-with","$key","dir/"] (Message starts
    // "Invalid according to Policy: Policy Condition failed"); {"bucket":"some-other-bucket"}; an extra field x-amz-meta-b without a condition
    // (Message "Invalid according to Policy: Extra input fields: x-amz-meta-b"); expiration 1 min in the past (Message "Invalid according to Policy: Policy expired.").
    // an x-ignore-note field without a condition → 204
}
#[tokio::test] async fn post_tampered_policy_is_rejected() { // ops PostObject, HeadObject
    // after signing: set("policy", base64 of a looser policy) → 403 "SignatureDoesNotMatch"; set("x-amz-signature", 64 zeros) → 403 "SignatureDoesNotMatch";
    // signed_as(the target's key with a wrong secret) → 403 "SignatureDoesNotMatch"; signed_as(unknown key) → 403 "InvalidAccessKeyId";
    // remove("x-amz-signature") → 400 "InvalidArgument"; remove("policy") → 400 "InvalidArgument"; HEAD 404 after all of them
}
#[tokio::test] async fn post_content_length_range() {        // ops PostObject, HeadObject
    // ["content-length-range", 5, 10]: 5 and 10 bytes → 204; 11 bytes → 400 "EntityTooLarge"; 4 bytes → 400 "EntityTooSmall"; HEAD of the failed keys 404
}
#[tokio::test] async fn post_malformed_requests() {          // ops PostObject
    // no key field → 400 "InvalidArgument", Message "Bucket POST must contain a field named 'key'.  If it is specified, please check the order of the fields.";
    // no file part → 400 "InvalidArgument"; a body that is not multipart (raw POST, Content-Type multipart/form-data; boundary=x, body "junk") → 400
    // "MalformedPOSTRequest"; a 21,000-byte field before the file → 400 (code starts "MaxPostPreDataLengthExceeded"); raw POST /<b>/k with a form → 405
    // "MethodNotAllowed"; a random bucket name → 404 "NoSuchBucket"
}
#[tokio::test] async fn post_fields_after_file_are_ignored() { // ops PostObject, HeadObject
    // a signed form with after_file("submit", "Upload") and after_file("x-amz-meta-late", "1") (neither covered by the policy) → 204; HEAD: no x-amz-meta-late
}
#[tokio::test] async fn post_into_versioned_bucket() {       // ops PostObject, ListObjectVersions, PutBucketVersioning
    // versioned bucket: two posts of the same key → each 204 with a distinct x-amz-version-id header; ListObjectVersions shows both, the second latest
}
#[tokio::test] async fn post_checksum_mismatch_is_bad_digest() { // ops PostObject, HeadObject
    // x-amz-checksum-algorithm "CRC32" + x-amz-checksum-crc32 of the file → 204 with header x-amz-checksum-crc32; a wrong value → 400 "BadDigest", HEAD 404;
    // content-md5 of other bytes → 400 "BadDigest"; algorithm "SHA256" with an x-amz-checksum-crc32 field → 400 (unverified code "InvalidRequest")
}
#[tokio::test] async fn post_object_fields() {               // ops PostObject, HeadObject, GetObjectTagging
    // x-amz-storage-class "STANDARD_IA", tagging "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>",
    // x-amz-website-redirect-location "/x", cache-control "max-age=60", x-amz-server-side-encryption "AES256", acl "private" → 204;
    // HEAD: storage class, cache-control, redirect location, x-amz-server-side-encryption AES256; GetObjectTagging a=1.
    // x-amz-storage-class "NOPE" → 400 "InvalidStorageClass"; x-amz-website-redirect-location "x" → 400 "InvalidRedirectLocation"; tagging "<bad" → 400 "MalformedXML"
}
#[tokio::test] async fn post_is_authorized_as_put_object() { // ops PostObject, PutBucketPolicy, HeadObject
    // user U1 with Allow s3:PutObject on b/up/*: form signed_as(U1), key "up/a" → 204; key "other/a" → 403 "AccessDenied";
    // user U2 without policies → 403 "AccessDenied"; bucket policy Deny s3:PutObject to U1's ARN → U1 403; a form with tagging needs s3:PutObjectTagging:
    // U1 → 403, after adding it to U1's policy → 204
}
#[tokio::test] async fn post_with_temporary_credentials() {  // ops PostObject, HeadObject
    // session S of U1 (GetSessionToken): signed_as(S) → 204; the same form after remove("x-amz-security-token") → 400 "InvalidToken";
    // with set("x-amz-security-token", another token) → 400 "InvalidToken"
}
#[tokio::test] async fn anonymous_post_needs_public_policy() { // ops PostObject, PutBucketPolicy, DeletePublicAccessBlock, HeadObject
    // unsigned form (key + file only) on a fresh bucket → 403 "AccessDenied", HEAD 404; after allow_public_policies + Allow "*" s3:PutObject on b/pub/*:
    // key "pub/a" → 204, key "priv/a" → 403; after PutPublicAccessBlock { RestrictPublicBuckets: true } → 403 again
}
#[tokio::test] async fn post_unsupported_fields_are_501() {  // Mucket only; ops PostObject, HeadObject; deviation post-unsupported-fields
    // each signed and covered by a condition → 501 "NotImplemented", HEAD 404: x-amz-server-side-encryption "aws:kms";
    // x-amz-server-side-encryption-aws-kms-key-id; x-amz-server-side-encryption-customer-algorithm; acl "public-read"; x-amz-checksum-md5; if-none-match "*";
    // AWSAccessKeyId; an unknown field "frobnicate"
}
```

Deviations: delete `post-object-unsupported` (case `post_object_is_501`, its test, the README line). Add `post-unsupported-fields: Mucket answers 501 NotImplemented for a POST form that carries an SSE-KMS or SSE-C field, an x-amz-server-side-encryption other than AES256, an acl other than private or bucket-owner-full-control, a checksum field other than CRC32, CRC32C, CRC64NVME, SHA1 or SHA256, If-Match or If-None-Match, the Signature Version 2 fields AWSAccessKeyId and signature, or a field name S3 does not document; AWS applies the documented ones and its handling of unknown names is unverified`.

- [ ] **Step 4: Run** `cargo test -p mucket-s3 --lib post_ops && cargo test -p mucket --test hardening && cargo test -p conformance --test post_object` → FAIL.
- [ ] **Step 5: Implement.** Remove the two `#[allow(dead_code)]` of Task 7. `PostObject` flips to `Implemented`; `s3_config` keeps the four form limits at `0`.
- [ ] **Step 6: Run** → PASS; `cargo test --workspace` → PASS (`every_supported_op_has_an_action`, `readme_lists_every_deviation`, `plan_four_surface`). fmt + clippy.
- [ ] **Step 7: Docs.** README: Status gains `PostObject`; the `post-object-unsupported` line is deleted and `post-unsupported-fields` added; a "Browser uploads (POST Object)" paragraph (4–6 sentences): forms go to the bucket URL on the API listener; signed forms are verified against their policy, anonymous forms need a bucket policy allowing `s3:PutObject` to `*`; fields before the file are limited to 20 KB and must arrive within 30 s; the file is streamed; fields after the file are ignored as on S3. `docs/sizing.md`: one line — a POST form holds at most ~30 KiB before authentication (30 MiB at 1,024 connections). `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-HTTPPOSTConstructPolicy.html` on `post_object_signed`, `post_policy_violations_store_nothing`, `post_filename_variable`, `post_content_length_range`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-HTTPPOSTForms.html` on `post_success_action_status`, `post_success_action_redirect`, `post_fields_after_file_are_ignored`, `anonymous_post_needs_public_policy`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectPOST.html` on `post_object_fields`, `post_checksum_mismatch_is_bad_digest`; `# source: https://groups.google.com/g/ruby-shrine/c/xqEBgCXKeqc` on `post_malformed_requests`; `# unverified:` on `post_tampered_policy_is_rejected` ("codes for missing signing fields"), `post_is_authorized_as_put_object`, `post_with_temporary_credentials`, `post_into_versioned_bucket`, and — as a second comment line — on the "Extra input fields" and "Policy expired" messages of `post_policy_violations_store_nothing`.
- [ ] **Step 8: Commit** `feat(s3): POST Object with verified policy, streamed through the PutObject path`.

---

### Task 9: PutBucketWebsite, GetBucketWebsite, DeleteBucketWebsite

**Files:**
- Create: `crates/mucket-s3/src/{website.rs,website_ops.rs}`, `conformance/tests/website_config.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,op_table.rs,actions.rs,access.rs}` (`lib.rs`: `pub mod website; mod website_ops;`), `crates/mucket/src/server.rs` (`needs_body_digest` + its test), `conformance/tests/cors.rs`, `conformance/cases.toml`, `README.md`
- Test: unit tests in `website.rs`, `server.rs`, `access.rs`; `conformance/tests/website_config.rs`

**Interfaces:**
- Consumes: `Store::{bucket_website, set_bucket_website, get_bucket}` (Task 1); `s3s::dto::{WebsiteConfiguration, GetBucketWebsiteOutput, RoutingRule as DtoRule, …}`; `verify_body_digest`; "Website design" (Validation).
- Produces:

```rust
// website.rs
pub const MAX_ROUTING_RULES: usize = 50;
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)] pub enum Protocol { Http, Https }
impl Protocol { pub fn as_str(self) -> &'static str; }                                     // "http" / "https"
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RedirectAll { pub host_name: String, pub protocol: Option<Protocol> }
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RuleRedirect { pub protocol: Option<Protocol>, pub host_name: Option<String>, pub replace_key_prefix_with: Option<String>,
                          pub replace_key_with: Option<String>, pub http_redirect_code: Option<u16> }
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RoutingRule { pub key_prefix: Option<String>, pub error_code: Option<u16>, pub redirect: RuleRedirect }
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WebsiteConfig { pub index_suffix: Option<String>, pub error_key: Option<String>, pub redirect_all: Option<RedirectAll>, pub rules: Vec<RoutingRule> }
impl WebsiteConfig {
    pub fn from_dto(dto: &WebsiteConfiguration) -> S3Result<WebsiteConfig>;                // "Validation", top to bottom
    pub fn to_output(&self) -> GetBucketWebsiteOutput;                                     // absent members None; routing_rules None when there are none
    pub fn to_json(&self) -> String;
    pub fn from_json(text: &str) -> Result<WebsiteConfig, serde_json::Error>;
}
// website_ops.rs
pub(crate) async fn put_bucket_website(s3: &MucketS3, req: S3Request<PutBucketWebsiteInput>) -> S3Result<S3Response<PutBucketWebsiteOutput>>;
pub(crate) async fn get_bucket_website(s3: &MucketS3, req: S3Request<GetBucketWebsiteInput>) -> S3Result<S3Response<GetBucketWebsiteOutput>>;
pub(crate) async fn delete_bucket_website(s3: &MucketS3, req: S3Request<DeleteBucketWebsiteInput>) -> S3Result<S3Response<DeleteBucketWebsiteOutput>>;
// actions.rs rows: DeleteBucketWebsite → ["s3:DeleteBucketWebsite"]; GetBucketWebsite → ["s3:GetBucketWebsite"]; PutBucketWebsite → ["s3:PutBucketWebsite"] (Bucket)
// access.rs: body_cap("PutBucketWebsite") == Some(131_072);  server.rs: needs_body_digest → PUT keys gain `website`
```

`put`: `get_bucket` → `verify_body_digest(.., false)` → `from_dto` → `set_bucket_website(Some(to_json()))` → `200`. `get`: none → `404 NoSuchWebsiteConfiguration` "The specified bucket does not have a website configuration"; unparseable → logged, `InternalError`. `delete`: `204`, also without one.

- [ ] **Step 1: Failing unit tests.** `website.rs`:

```rust
#[test] fn validation_rows() {
    // one assertion per row of the "Validation" table, with the exact code and message: RedirectAll + IndexDocument; RedirectAll + ErrorDocument;
    // RedirectAll + RoutingRules; nothing at all; ErrorDocument only; Suffix "" and "a/b"; ErrorDocument key "" and 1,025 bytes; RedirectAll host "";
    // RoutingRules Some(empty); a Redirect with no child; Protocol "ftp"; both Replace* members; an empty Condition; HttpRedirectCode "300", "314", "399", "200", "abc", "400";
    // HttpErrorCodeReturnedEquals "399", "600", "x"; 51 rules (message starts "51 routing rules provided").
    // Ok: index only; index + error; RedirectAll host only; RedirectAll + Protocol https; 50 rules; redirect codes "301", "307", "308"; error codes "404", "503"; a rule without Condition
}
#[test] fn dto_and_json_round_trip() {
    // a config with index "index.html", error "err/404.html", two rules (prefix "docs/" → ReplaceKeyPrefixWith "documents/", code 302, host "h.example", https;
    // error 404 → ReplaceKeyWith "missing.html"): from_dto → to_output → equal members; from_json(to_json(c)) == c; to_output of an index-only config has
    // error_document, redirect_all_requests_to, routing_rules all None
}
```

`server.rs` `body_digest_applies_to_xml_bodies_only`: `PUT /b?website` → true, `GET /b?website` → false. `access.rs` `body_caps`: `PutBucketWebsite` → `Some(131_072)`.

- [ ] **Step 2: Failing conformance tests** (`website_config.rs`):

```rust
#[tokio::test] async fn put_get_delete_bucket_website() {    // ops PutBucketWebsite, GetBucketWebsite, DeleteBucketWebsite
    // fresh bucket: Get → 404 "NoSuchWebsiteConfiguration"; Delete → 204.  Put index "index.html" + error "error.html" → 200, empty body; Get → both, no rules,
    // no redirect.  Put RedirectAllRequestsTo { host "example.com", protocol https } → Get shows only that.  Delete → 204; Get → 404
}
#[tokio::test] async fn bucket_website_routing_rules_round_trip() { // ops PutBucketWebsite, GetBucketWebsite
    // the two rules of the unit test plus an unconditional rule with HostName only → Get returns the three in order with every member equal
}
#[tokio::test] async fn put_bucket_website_validation() {    // ops PutBucketWebsite, GetBucketWebsite
    // raw PUT ?website, each 400 with the code and message of the table: suffix "/index.html" (InvalidArgument "The IndexDocument Suffix is not well formed");
    // RedirectAll + IndexDocument (InvalidArgument); no IndexDocument (InvalidArgument); Protocol "ftp" (InvalidRequest); both Replace* (InvalidRequest);
    // empty Condition (InvalidRequest); <RoutingRules/> (MalformedXML); HttpRedirectCode 314 and 300 → 400 "InvalidRequest" (Message "The provided HTTP redirect code (314) is not valid. Valid codes are 3XX except 300."), 307 → 200; "not xml" → 400 "MalformedXML".
    // Get afterwards → the configuration of the one successful put
}
#[tokio::test] async fn bucket_website_errors() {            // ops PutBucketWebsite, GetBucketWebsite, DeleteBucketWebsite
    // the three ops on a random bucket name → 404 "NoSuchBucket"; a fresh user without policies → 403 on all three; a wrong Content-MD5 on Put → 400 "BadDigest";
    // no integrity header → 200
}
```

`cors_error_has_bucket_name` / `…_current_behavior` (`cors.rs`) also assert the same for `GetBucketWebsite` (ops gain `GetBucketWebsite`), and the deviation sentence becomes — every occurrence and the README line — `config-error-bucket-name: Mucket's NoSuchCORSConfiguration and NoSuchWebsiteConfiguration error bodies carry no BucketName element; AWS includes the bucket name`.

- [ ] **Step 3: Run** `cargo test -p mucket-s3 --lib website && cargo test -p mucket --lib body_digest && cargo test -p conformance --test website_config` → FAIL.
- [ ] **Step 4: Implement.** Flip the three ops; trait methods; the three `ACTIONS` rows.
- [ ] **Step 5: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 6: Docs.** README: Status gains the three ops; the edited deviation line. `# source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketWebsite.html` on `put_get_delete_bucket_website`, `bucket_website_routing_rules_round_trip`; `# source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json` on `put_bucket_website_validation`; `# unverified:` on `bucket_website_errors` and — second line — on the redirect-code row of `put_bucket_website_validation`.
- [ ] **Step 7: Commit** `feat(s3): bucket website configuration operations`.

---

### Task 10: Website routing engine (pure)

**Files:**
- Create: `crates/mucket-s3/src/website_route.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,addressing.rs}`
- Test: unit tests in `website_route.rs`, `addressing.rs`

**Interfaces:**
- Consumes: `RoutingRule`, `RuleRedirect`, `RedirectAll`, `Protocol` (Task 9); `encode_key_path`, `strip_port` (Tasks 4, 8); "Website design" (Bucket, Resolution steps 3–5 and 9, Rule redirect).
- Produces:

```rust
// addressing.rs
pub fn website_bucket(website_domain: &str, host: &str) -> String;          // "<label>.<domain>" → label; anything else → strip_port(host)
// website_route.rs  (#[allow(dead_code)] on the module until Task 11)
#[derive(Clone, Copy, Debug)] pub(crate) struct Via<'a> { pub secure: bool, pub host: &'a str }       // host: the Host header as sent, port included
#[derive(Clone, Debug, PartialEq, Eq)] pub(crate) struct Redirection { pub status: StatusCode, pub location: String }
pub(crate) fn matching_rule<'c>(rules: &'c [RoutingRule], key: &str, error: Option<u16>) -> Option<&'c RoutingRule>;
// error None: only rules with error_code None; error Some(s): only rules with error_code Some(s); key_prefix None = any key; first in order
pub(crate) fn rule_redirect(rule: &RoutingRule, key: &str, via: &Via<'_>) -> Redirection;
pub(crate) fn redirect_all(target: &RedirectAll, raw_path: &str, via: &Via<'_>) -> Redirection;        // 301
pub(crate) fn directory_redirect(key: &str) -> Redirection;                                           // 302, "/<encoded key>/"
pub(crate) fn object_redirect(location: &str) -> Redirection;                                         // 301, the stored value
pub(crate) fn index_key(key: &str, suffix: &str) -> Option<String>;                                   // Some(key + suffix) iff key is "" or ends with '/'
```

- [ ] **Step 1: Failing unit tests** (`r(prefix, error, redirect)`; `via(false, "site.example:9001")`):

```rust
#[test] fn prefix_rules_apply_before_lookup_only_without_error_code() {
    // rules [ (Some("docs/"), None), (Some("docs/"), Some(404)), (None, Some(403)), (None, None) ]:
    // ("docs/a", None) → rule 0; ("img/a", None) → rule 3; ("docs/a", Some(404)) → rule 1; ("img/a", Some(404)) → None; ("x", Some(403)) → rule 2;
    // ("", None) with rules [ (Some("index"), None) ] → None (the empty request key of "/" has no such prefix)
}
#[test] fn first_rule_in_document_order() { /* two rules with prefixes "a" and "ab": key "abc" → the first */ }
#[test] fn rule_locations() {
    // ReplaceKeyPrefixWith "documents/" for prefix "docs/", key "docs/a b.html" → 301 "http://site.example:9001/documents/a%20b.html";
    // ReplaceKeyWith "error.html" → ".../error.html"; HostName "h.example" only → "http://h.example/docs/a%20b.html"; Protocol https only →
    // "https://site.example:9001/docs/a%20b.html"; HttpRedirectCode 307 → status 307; via.secure true and no Protocol → "https://…";
    // ReplaceKeyPrefixWith "" with prefix "docs/" → ".../a%20b.html"; ReplaceKeyPrefixWith "x/" without a prefix → ".../x/docs/a%20b.html"
}
#[test] fn redirect_all_locations() {
    // host "example.com", no protocol, raw path "/a%20b/c" → 301 "http://example.com/a%20b/c"; protocol https → "https://example.com/a%20b/c"; "/" → "http://example.com/"
}
#[test] fn locations_are_encoded() {
    // rule_redirect with key "a\r\nSet-Cookie: x" → the location contains "%0D%0A" and no control character; directory_redirect("a b/é") == 302 "/a%20b/%C3%A9/";
    // object_redirect("/x") == 301 "/x"; every Redirection.location here parses as an http::HeaderValue
}
#[test] fn index_keys() { /* ("", "index.html") → Some("index.html"); ("a/", ..) → Some("a/index.html"); ("a", ..) → None */ }
#[test] fn website_buckets() {   // addressing.rs
    // ("s3-website.localhost", "My-Bucket.s3-website.localhost:9001") → "my-bucket"; ("…", "a.b.s3-website.localhost") → "a.b";
    // ("…", "s3-website.localhost") → "s3-website.localhost"; ("…", "www.example.com:80") → "www.example.com"
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-s3 --lib website_route && cargo test -p mucket-s3 --lib website_buckets` → FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(s3): website routing rules and redirect locations`.

---

### Task 11: Website handler — pages, index and error documents, redirects, anonymous authorization

The handler is complete and tested in-crate here; Task 12 puts it behind a listener.

**Files:**
- Create: `crates/mucket-s3/src/website_serve.rs`
- Modify: `crates/mucket-s3/src/{lib.rs,access.rs,object_headers.rs}`
- Test: unit tests in `website_serve.rs`, `object_headers.rs`, `access.rs`

**Interfaces:**
- Consumes: `WebsiteConfig` (Task 9); `matching_rule`, `rule_redirect`, `redirect_all`, `directory_redirect`, `object_redirect`, `index_key`, `Via`, `website_bucket` (Task 10); `cors::{preflight, preflight_response, probe, grant_for}`, `RequestTarget` (Tasks 4–5); `stored_redirect` (Task 6); `Authz::decide`, `Decision`, `PeerInfo`, `Caller::Anonymous` (Plan 4); `Store::{get_bucket, bucket_website, get_object, head_object}`, `VersionSelector::Latest`; `Conditionals`, `resolve_range`, `ObjectHeaders::new`, `READ_CHUNK`; "Website design" in full.
- Produces:

```rust
// access.rs
impl Authz { pub(crate) fn anonymous(peer: PeerInfo, account_id: Arc<str>) -> Authz; }      // Caller::Anonymous, peer.addr, peer.secure
// object_headers.rs
impl ObjectHeaders { pub(crate) fn into_http_headers(self) -> HeaderMap; }
// content-type, content-length, etag (quoted), last-modified (IMF-fixdate), accept-ranges "bytes", content-range, cache-control, content-disposition,
// content-encoding, content-language, expires, x-amz-meta-<name>; nothing else. A stored value that is not a valid header value is skipped.
// website_serve.rs
pub struct WebsiteRequest { pub method: Method, pub uri: Uri, pub headers: HeaderMap, pub peer: PeerInfo, pub request_id: String, pub host_id: String }
pub struct WebsiteService { /* store: Store, account_id: Arc<str>, domain: String */ }
impl WebsiteService {
    pub fn new(store: Store, account_id: &str, website_domain: &str) -> Self;
    pub async fn call(&self, req: WebsiteRequest) -> http::Response<s3s::Body>;            // "Resolution"; never reads a request body; never Err
}
pub(crate) fn html_escape(text: &str) -> String;                                           // & < > " ' → &amp; &lt; &gt; &quot; &#39;
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PageError { pub status: StatusCode, pub code: &'static str, pub message: &'static str, pub details: Vec<(&'static str, String)>,
                              pub document_error: Option<Box<PageError>> }
pub(crate) fn error_page(err: &PageError, request_id: &str, host_id: &str) -> String;       // "Error page", byte for byte
```

`call` does not add `x-amz-request-id` / `x-amz-id-2` (the listener does, as on the API side) but uses both ids inside pages. Request headers: `If-Modified-Since` / `If-Unmodified-Since` parsed as HTTP dates, an unparseable one ignored; `Range` parsed with `s3s::dto::Range`, an unparseable one ignored. A store error anywhere → `500 InternalError` page, logged with the request id. `Via.host` = the `Host` header as sent (absent → the bucket name).

- [ ] **Step 1: Failing unit tests** in `website_serve.rs` (helpers: `site()` = temp `Store` + `WebsiteService::new(store, "123456789012", "s3-website.localhost")`; `bucket(name)`; `put(bucket, key, bytes, content_type, redirect: Option<&str>)` through `begin_blob` + `put_object`; `public(bucket, actions: &[&str])` stores the canonical policy Allow `*` for those actions on the bucket and its objects; `website(bucket, WebsiteConfig)`; `get(host_label, path)` / `req(method, host_label, path, headers)` → `(status, headers, body bytes)`; default site W: bucket "w", index "index.html", `public(["s3:GetObject"])`, objects `index.html`, `docs/index.html`, `a.txt` ("hello"), `plain`):

```rust
#[tokio::test] async fn pages_for_missing_bucket_and_configuration() {
    // host "nope" → 404, body == error_page(NoSuchBucket with ("BucketName","nope")), content-type "text/html; charset=utf-8", x-amz-error-code "NoSuchBucket",
    // x-amz-error-message "The specified bucket does not exist"; bucket without website config, "/" and "/k" → 404 NoSuchWebsiteConfiguration with BucketName;
    // host "www.example.com" (outside the domain) → NoSuchBucket with BucketName "www.example.com"
}
#[tokio::test] async fn serves_index_and_objects() {
    // "/" → 200 body of index.html with its content-type, etag, last-modified, content-length; "/docs/" → docs/index.html; "/a.txt" → "hello";
    // "/a%2Etxt" → "hello"; "/a.txt?versionId=x&response-content-type=text/css" → 200, the stored content type; HEAD "/a.txt" → 200, content-length 5, empty body
}
#[tokio::test] async fn directory_without_slash_redirects() {
    // "/docs" → 302, location "/docs/", empty body; "/plain" (an object) → 200; "/nodir" → 403 (no list permission) — no redirect;
    // a key "a b/index.html": "/a%20b" → 302 "/a%20b/"
}
#[tokio::test] async fn website_reads_need_public_get_object() {
    // bucket without a policy but with a website config: "/" → 403 AccessDenied page ("Code: AccessDenied", "Message: Access Denied", no Key line);
    // policy Allow "*" s3:GetObject on w/pub/* only: "/pub/x" 200, "/a.txt" 403; a Deny "*" on w/a.txt next to the Allow → 403
}
#[tokio::test] async fn restrict_public_buckets_closes_the_website() {
    // W with public_access_block { restrict_public_buckets: true } → "/" 403, "/a.txt" 403
}
#[tokio::test] async fn missing_key_is_403_without_list_bucket() {
    // W: "/missing" → 403 AccessDenied; after public(["s3:GetObject","s3:ListBucket"]): 404 NoSuchKey, page line "Key: missing", header x-amz-error-detail-Key "missing";
    // "/nodir/" → 404 with "Key: nodir/index.html"; a delete marker as latest version → 404
}
#[tokio::test] async fn error_document_is_served_with_the_original_status() {
    // W + list permission + error key "err.html" (object, text/html, body "custom"): "/missing" → 404, body "custom", content-type of err.html,
    // x-amz-error-code "NoSuchKey"; without list permission → 403 with body "custom"; HEAD → 404, empty body
}
#[tokio::test] async fn error_document_needs_permission_too() {
    // error key "err.html" missing → 404, body == error_page(NoSuchKey{Key missing} with document_error NoSuchKey{Key err.html}) (contains
    // "<h3>An Error Occurred While Attempting to Retrieve a Custom Error Document</h3>"); error key present but outside the public prefix →
    // document_error AccessDenied; the "/" of a bucket whose index is missing uses the error document the same way
}
#[tokio::test] async fn resolution_order() {
    // RedirectAll config: every path → 301 "http://example.com<path>", even for a missing key, without any object read.
    // rules [prefix "docs/" → ReplaceKeyPrefixWith "documents/"]: "/docs/index.html" (exists) → 301; an object "docs/r" with its own redirect → the rule's
    //   location, not the object's.  rule [error 404 → ReplaceKeyWith "missing.html"] + error document + list permission: "/nope" → 301 to missing.html
    //   (the rule beats the error document); without list permission (403) → the error document.  rule [prefix "index"]: "/" → 200 (index document)
}
#[tokio::test] async fn object_redirects() {
    // object "old" with redirect "/new.html" → 301, location "/new.html", empty body; "https://example.com/x" → 301 with that location; HEAD → 301;
    // an error document that carries a redirect → 301 to it
}
#[tokio::test] async fn conditionals_and_ranges() {
    // If-None-Match: <etag> → 304, empty body, etag header; If-Modified-Since in the future → 304; If-Match: "other" → 412 PreconditionFailed page (not the
    // error document); Range bytes=1-3 → 206, "ell", content-range "bytes 1-3/5"; bytes=9-10 → 416 InvalidRange page; "Range: nonsense" → 200
}
#[tokio::test] async fn methods() {
    // POST, PUT, DELETE on "/a.txt" → 405, page lines "Code: MethodNotAllowed", "Method: POST", "ResourceType: OBJECT" — also for host "nope" (no store read);
    // "/-/health" → the key "-/health": 403 on W
}
#[test] fn error_page_shape() {
    // error_page(NoSuchKey with ("Key","index.html"), "RID", "HID") ==
    // "<html>\n<head><title>404 Not Found</title></head>\n<body>\n<h1>404 Not Found</h1>\n<ul>\n<li>Code: NoSuchKey</li>\n<li>Message: The specified key does not exist.</li>\n<li>Key: index.html</li>\n<li>RequestId: RID</li>\n<li>HostId: HID</li>\n</ul>\n<hr/>\n</body>\n</html>\n";
    // with document_error NoSuchKey{Key error.html}: after the first "</ul>\n" comes "<h3>An Error Occurred While Attempting to Retrieve a Custom Error Document</h3>\n<ul>\n<li>Code: NoSuchKey</li>\n<li>Message: The specified key does not exist.</li>\n<li>Key: error.html</li>\n</ul>\n" then "<hr/>\n";
    // MethodNotAllowed: "<li>Method: POST</li>\n<li>ResourceType: OBJECT</li>\n" before RequestId, title "405 Method Not Allowed"
}
#[tokio::test] async fn error_page_escapes_html() {
    // "/%3Cscript%3Ealert(1)%3C%2Fscript%3E" with list permission → 404; the body contains "&lt;script&gt;" and no "<script>"; x-amz-error-detail-Key is
    // percent-encoded where needed and a valid header; html_escape("a&b<c>\"d'") == "a&amp;b&lt;c&gt;&quot;d&#39;"; "/%ff" → 400 InvalidURI page
}
#[tokio::test] async fn website_cors() {
    // bucket CORS rule (https://a.example, [GET]): GET "/a.txt" + Origin → 200 with access-control-allow-origin; the 403 page of "/missing" + Origin → has it too;
    // other origin → none; OPTIONS "/a.txt" + Origin + Access-Control-Request-Method GET → 200 preflight answer; OPTIONS without Origin → 400 XML BadRequest
}
```

`object_headers.rs`: `http_headers_from_a_version` (a version with content type, cache-control, user metadata `a=1`, range 1..3 of 5 → the listed headers and no `x-amz-server-side-encryption`). `access.rs`: `anonymous_authz_is_anonymous` (`Authz::anonymous(..).caller() == &Caller::Anonymous`; `decide` on a bucket without a policy → `ImplicitDeny`).

- [ ] **Step 2: Run** `cargo test -p mucket-s3 --lib website_serve` → FAIL.
- [ ] **Step 3: Implement.** Remove the `#[allow(dead_code)]` of Task 10. `lib.rs`: `pub use website_serve::{WebsiteRequest, WebsiteService};`.
- [ ] **Step 4: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `feat(s3): website handler with index, error documents, redirects and HTML error pages`.

---

### Task 12: Website listener, settings, harness and conformance

**Files:**
- Create: `crates/mucket/src/website_listener.rs`, `crates/mucket/tests/website_listener.rs`, `conformance/tests/website.rs`
- Modify: `crates/mucket/src/{config.rs,server.rs,lib.rs,main.rs}`, `crates/mucket/tests/{common/mod.rs,config_file.rs,shutdown.rs}`, `conformance/src/lib.rs`, `conformance/cases.toml`, `Dockerfile` (`EXPOSE 9000 9001`), `docker/mucket.toml` (`website_addr = "0.0.0.0:9001"`; `website_domain` listed under "Other keys"), `README.md`
- Test: unit tests in `config.rs`; `crates/mucket/tests/{website_listener.rs,shutdown.rs}`; `conformance/tests/website.rs`

**Interfaces:**
- Consumes: `WebsiteService`, `WebsiteRequest` (Task 11); `bind_listener`, `accept_with_slot`, `peer_info`, `new_request_id`, `new_id_2`, the `serve` loop (`server.rs`); `Config::load`'s `Setting` / `Resolver` pattern and the `domain` validator.
- Produces:

```rust
// config.rs — Config and Sources gain (with Debug and Sources::log entries)
pub website_addr: SocketAddr,      // MUCKET_WEBSITE_ADDR / website_addr; default 0.0.0.0:9001
pub website_domain: String,        // MUCKET_WEBSITE_DOMAIN / website_domain; default "s3-website.localhost"; validated like MUCKET_DOMAIN, stored lowercased
// website_listener.rs
#[derive(Clone)] pub(crate) struct WebsiteHttpService { /* site: Arc<WebsiteService>, peer: IpAddr, trust_forwarded_proto: bool */ }
impl hyper::service::Service<Request<Incoming>> for WebsiteHttpService { /* Response = HttpResponse, Error = HttpError */ }
// server.rs
impl Server { pub fn website_local_addr(&self) -> SocketAddr; }
async fn accept_either(api: &TcpListener, website: &TcpListener, slots: &Arc<Semaphore>) -> (OwnedSemaphorePermit, Which, io::Result<(TcpStream, SocketAddr)>);
enum Which { Api, Website }
// conformance/src/lib.rs
pub struct WebsiteClient { /* http (no redirects), base: String, host: Option<String> */ }
pub struct WebsiteRequest { /* … */ }
impl Target {
    pub fn website(&self, bucket: &str) -> WebsiteClient;
    pub fn website_bare(&self) -> WebsiteClient;                                // the endpoint without a bucket label
    pub async fn public_read(&self, bucket: &str, actions: &[&str]);            // allow_public_policies + PutBucketPolicy Allow "*" for the actions, through eventually
}
impl WebsiteClient { pub fn request(&self, method: Method, path_and_query: &str) -> WebsiteRequest; pub async fn get(&self, path: &str) -> RawResponse; }
impl WebsiteRequest { pub fn header(self, name: &str, value: &str) -> Self; pub async fn send(self) -> RawResponse; }
impl RawResponse { pub fn html_field(&self, name: &str) -> Option<String>; }   // the text of the first "<li>{name}: …</li>", HTML-unescaped
```

`WebsiteHttpService::call`: ids, span and access log line as `HttpService` (with field `listener = "website"`), `WebsiteService::call(WebsiteRequest { .., peer: peer_info(..) })`, then `x-amz-request-id` and `x-amz-id-2`; the request body is dropped unread, with `Connection: close` when the request declares one. `Server::bind` binds the second listener with `bind_listener(config.website_addr, config.socket_buffer)` (error → `ServerError::Bind`) and logs it; `main.rs` adds `website_addr` and `website_domain` to the `mucket started` line; `serve` takes a slot, then `accept_either`, and serves the connection with the same `ConnBuilder`, `GracefulShutdown` and `JoinSet`; both listeners are dropped when shutdown begins. `tests/common/mod.rs`: `config()` sets `website_addr: 127.0.0.1:0`, `website_domain: "s3-website.localhost"`; `Mucket::spawn` adds `MUCKET_WEBSITE_ADDR=127.0.0.1:0` unless the caller's vars set it; the `Config` literal in `tests/shutdown.rs` and the conformance server set both. `Target::website`: Mucket → base `http://<website_local_addr>`, host `<bucket>.s3-website.localhost`; AWS → base `http://<bucket>.<suffix>`, no host override, suffix = `CONFORMANCE_WEBSITE_SUFFIX` or `s3-website-<region>.amazonaws.com` for us-east-1, us-west-1, us-west-2, ap-southeast-1, ap-southeast-2, ap-northeast-1, eu-west-1, sa-east-1, else `s3-website.<region>.amazonaws.com`. `website_bare`: the same without the label.

- [ ] **Step 1: Failing unit test** in `config.rs` — `website_settings`: defaults `0.0.0.0:9001` / `s3-website.localhost`, source `Default`; env `127.0.0.1:1234` and `Sites.Example` → that address and `sites.example`; file keys `website_addr`, `website_domain`; `MUCKET_WEBSITE_ADDR=nowhere` and `MUCKET_WEBSITE_DOMAIN=bad domain` → `ConfigError` naming the variable. `config_file.rs` expectations extended by the two settings.
- [ ] **Step 2: Failing process-level tests** (`crates/mucket/tests/website_listener.rs`; in-process `Server`; `web` = `server.website_local_addr()`; raw sockets as in `hardening.rs`):

```rust
#[tokio::test(flavor = "multi_thread")] async fn website_has_no_api_surface() {
    // on `web`: "GET /-/health" with Host x.s3-website.localhost → 404 HTML NoSuchBucket (not "ok"); a SigV4-signed "GET /" (ListBuckets) → 404 HTML;
    // "PUT /k" with a 1 MiB Content-Length and no body → 405 within 2 s, "connection: close"; every response has x-amz-request-id and x-amz-id-2.
    // on the API address: Host b.s3-website.localhost "GET /index.html" unsigned → an S3 XML error (404 NoSuchBucket for the path-style bucket "index.html"), never a page
}
#[tokio::test(flavor = "multi_thread")] async fn website_listener_hardening() {
    // on `web`: an h2c prior-knowledge preface is refused; a request head of 70 KiB → 431; a silent connection is closed after the header timeout
    // (set_header_read_timeout 200 ms); with set_max_connections(2), two idle API connections make a website connection wait until one closes
}
#[tokio::test(flavor = "multi_thread")] async fn website_socket_buffers_follow_the_setting() {
    // linux only: config socket_buffer 131072 → the accepted website socket reports SO_RCVBUF 262144 (as the API listener's existing test does)
}
```

`shutdown.rs` — `website_connections_drain_on_shutdown`: a website GET of a 64 MiB public object read slowly is in flight when shutdown starts → it completes; a new connection to `web` is refused; `serve` returns.

- [ ] **Step 3: Failing conformance tests** (`website.rs`; `site(t)` = fresh bucket + `public_read(["s3:GetObject"])` + PutBucketWebsite index `index.html` + objects `index.html` ("home"), `docs/index.html` ("docs"), `a.txt` ("hello"); `w` = `t.website(&bucket)`; every website call that follows a configuration change goes through `t.eventually`):

```rust
#[tokio::test] async fn website_serves_index_and_objects() { // ops PutBucketWebsite, PutBucketPolicy, PutObject
    // GET "/" → 200 "home"; "/docs/" → "docs"; "/a.txt" → "hello" with an ETag header; HEAD "/a.txt" → 200, empty body
}
#[tokio::test] async fn website_requires_configuration() {   // ops PutBucketPolicy, DeleteBucketWebsite
    // public bucket without website config: GET "/" → 404, html_field("Code") "NoSuchWebsiteConfiguration", Message "The specified bucket does not have a
    // website configuration", BucketName == bucket; a random bucket name → 404 "NoSuchBucket", Message "The specified bucket does not exist"
}
#[tokio::test] async fn website_403_vs_404() {               // ops PutBucketWebsite, PutBucketPolicy
    // GET "/missing" → 403, Code "AccessDenied"; after public_read(["s3:GetObject","s3:ListBucket"]) → 404, Code "NoSuchKey", Key "missing";
    // "/nodir/" → Key "nodir/index.html"; body starts "<html>\n<head><title>404 Not Found</title></head>"
}
#[tokio::test] async fn website_needs_public_read() {        // ops PutBucketWebsite, PutBucketPolicy, DeleteBucketPolicy, PutPublicAccessBlock
    // DeleteBucketPolicy → GET "/" 403 "AccessDenied"; policy back → 200; PutPublicAccessBlock { RestrictPublicBuckets: true } → 403
}
#[tokio::test] async fn website_directory_redirect() {       // ops PutBucketWebsite
    // GET "/docs" → 302, Location "/docs/", not followed
}
#[tokio::test] async fn website_error_document() {           // ops PutBucketWebsite, PutObject
    // config index + error "error.html" (object "custom"), list permission: GET "/missing" → 404 with body "custom"; delete error.html → 404, the body contains
    // "An Error Occurred While Attempting to Retrieve a Custom Error Document" and two "Code: NoSuchKey" lines
}
#[tokio::test] async fn website_routing_rules() {            // ops PutBucketWebsite
    // rules: prefix "old/" → ReplaceKeyPrefixWith "new/"; prefix "host/" → HostName "example.com"; prefix "temp/" → ReplaceKeyWith "a.txt", HttpRedirectCode 307;
    // error 404 → ReplaceKeyWith "a.txt".  GET "/old/x" → 301, Location ends "/new/x" and starts "http://"; "/host/k" → Location "http://example.com/host/k";
    // "/temp/z" → 307, Location ends "/a.txt"; with list permission "/nope" → 301 ending "/a.txt"
}
#[tokio::test] async fn website_routing_rules_order() {      // ops PutBucketWebsite, PutObject
    // rule prefix "docs/" → ReplaceKeyPrefixWith "x/": GET "/docs/index.html" (exists) → 301; an object docs/r with x-amz-website-redirect-location "/a.txt" →
    // the rule's Location; rule prefix "index" → GET "/" still 200 "home"
}
#[tokio::test] async fn website_redirect_all() {             // ops PutBucketWebsite
    // RedirectAllRequestsTo { example.com, https }: GET "/any/path" → 301, Location "https://example.com/any/path", empty body; "/" → "https://example.com/"
}
#[tokio::test] async fn website_object_redirect() {          // ops PutBucketWebsite, PutObject, GetObject
    // object "old.html" with x-amz-website-redirect-location "/a.txt": website GET → 301, Location "/a.txt"; the REST GetObject → 200 with its body and the header
}
#[tokio::test] async fn website_methods() {                  // ops PutBucketWebsite
    // POST and DELETE "/a.txt" → 405, Code "MethodNotAllowed", Method "POST" / "DELETE", ResourceType "OBJECT"; the object still exists
}
#[tokio::test] async fn website_conditionals_and_range() {   // ops PutBucketWebsite — Range unverified
    // If-None-Match: <etag> → 304 with an ETag header; Range: bytes=1-3 → 206 "ell"
}
#[tokio::test] async fn website_ignores_credentials() {      // ops PutBucketWebsite, PutBucketPolicy
    // policy allows only pub/*: a GET "/a.txt" signed with the target's own credentials (Authorization header) → 403 like the unsigned one; "/pub/x" → 200 both ways
}
#[tokio::test] async fn website_cors() {                     // ops PutBucketWebsite, PutBucketCors — unverified
    // CORS rule (https://a.example, [GET]): website GET "/a.txt" + Origin → access-control-allow-origin "https://a.example"; OPTIONS + Origin +
    // Access-Control-Request-Method GET → 200 with the grant
}
#[tokio::test] async fn website_bare_endpoint_redirects() {                 // AWS only; deviation website-bare-endpoint
    // t.website_bare().get("/") → 301 with a Location on aws.amazon.com
}
#[tokio::test] async fn website_bare_endpoint_current_behavior() {          // Mucket only; same deviation
    // → 404, Code "NoSuchBucket", BucketName "s3-website.localhost"
}
```

Deviation: `website-bare-endpoint: Mucket answers 404 NoSuchBucket for a website request whose Host is the bare website domain; AWS redirects it to its product page`.

- [ ] **Step 4: Run** `cargo test -p mucket --lib website_settings && cargo test -p mucket --test website_listener && cargo test -p mucket --test shutdown website && cargo test -p conformance --test website` → FAIL.
- [ ] **Step 5: Implement.**
- [ ] **Step 6: Run** → PASS; `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 7: Docs.** README settings table: `MUCKET_WEBSITE_ADDR` ("Website listener; plain HTTP, GET and HEAD, always anonymous") and `MUCKET_WEBSITE_DOMAIN` ("A request for `<bucket>.<domain>` is served from that bucket; any other Host is taken as the bucket name"); a "Static websites" section (6–8 sentences): `put-bucket-website`, a public-read bucket policy and — outside the container image — `delete-public-access-block`; open `http://<bucket>.s3-website.localhost:9001/`; index and error documents, routing rules, per-object redirects; no TLS; both listeners share one connection budget; "Docker": publish 9001 as well. The deviation line. `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/IndexDocumentSupport.html` on `website_serves_index_and_objects`, `website_directory_redirect`; `# source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json` on `website_requires_configuration`, `website_error_document`, `website_methods`, `website_routing_rules`, `website_routing_rules_order`, `website_redirect_all`, `website_object_redirect`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/WebsiteAccessPermissionsReqd.html` on `website_needs_public_read`; `# source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/CustomErrorDocSupport.html` on `website_bare_endpoint_redirects`; `# unverified:` on `website_403_vs_404` ("404 only with public s3:ListBucket; from third-party tests"), `website_conditionals_and_range`, `website_ignores_credentials`, `website_cors` ("the website endpoint applies the bucket's CORS configuration and answers preflight").
- [ ] **Step 8: Commit** `feat(server): website listener serving bucket websites anonymously`.

---

### Task 13: Restart and crash safety for CORS, website and POST

Pins the restart-safety invariant (Global Constraints) with the real binary. No production code is expected beyond Tasks 1–12; a failure here is a defect in an earlier task, fixed in this task's commit.

**Files:**
- Create: `crates/mucket/tests/web_restart.rs`
- Test: `crates/mucket/tests/web_restart.rs`

**Interfaces:**
- Consumes: the S3 surface of Tasks 3–12 through `aws_sdk_s3` and raw sockets; `Mucket`, `client`, `free_addr`, `read_response`, `has_tmp_data` (`tests/common/mod.rs`); the `Settings` / `restart` helpers of `tests/multipart_restart.rs`, copied.
- Produces (test helpers only):

```rust
struct Site { api: SocketAddr, web: SocketAddr, data_dir: PathBuf }        // both addresses from free_addr(), passed as MUCKET_API_ADDR / MUCKET_WEBSITE_ADDR
async fn raw(addr: SocketAddr, head: &str) -> common::Response;            // one request on a fresh connection, Connection: close
async fn answers(site: &Site) -> Vec<(String, String, Option<String>, Vec<u8>)>;
// (label, status line, Location or access-control-allow-origin, body) for: preflight b/k from https://a.example with PUT; preflight from https://evil.example;
// GET b/k with Origin (API); website "/", "/docs", "/old", "/missing", "/a.txt" with Origin, "/rule/x"; GetBucketCors and GetBucketWebsite as debug strings
fn post_form_head(bucket: &str, key: &str, file_len: usize) -> Vec<u8>;    // an unsigned form up to and including the file part's headers, Content-Length for the whole body
```

Every server runs with the default `fsync`, `MUCKET_ACCOUNT_ID=123456789012` and `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK=off`.

- [ ] **Step 1: Failing process-level tests:**

```rust
async fn web_configuration_survives_restart(stop: Signal) {
    // bucket b: policy Allow "*" s3:GetObject and s3:ListBucket; CORS rule (https://a.example, [GET, PUT], ["*"], expose ETag, max age 60);
    // website: index index.html, error err.html, rules [prefix "rule/" → ReplaceKeyPrefixWith "moved/"]; objects index.html, docs/index.html, err.html, a.txt,
    // k, and "old" with x-amz-website-redirect-location "/a.txt"; one object uploaded by an anonymous POST form after adding Allow "*" s3:PutObject on b/up/*.
    // before = answers().  stop; restart on the same data dir and the same two addresses.  answers() == before; HEAD of the POSTed object 200 with the
    // same ETag; HeadObject "old" still returns the redirect location
}
#[tokio::test] async fn web_configuration_survives_sigkill() { web_configuration_survives_restart(Signal::SIGKILL).await }
#[tokio::test] async fn web_configuration_survives_sigterm() { web_configuration_survives_restart(Signal::SIGTERM).await }
#[tokio::test] async fn deleted_configuration_stays_deleted_after_sigkill() {
    // put CORS and website; DeleteBucketCors and DeleteBucketWebsite; SIGKILL at once; restart: GetBucketCors → NoSuchCORSConfiguration, GetBucketWebsite →
    // NoSuchWebsiteConfiguration, the preflight → 403 "CORS is not enabled", the website "/" → 404 NoSuchWebsiteConfiguration page
}
#[tokio::test] async fn replaced_configuration_is_old_or_new_after_sigkill() {
    // loop 50 PutBucketCors alternating two documents A and B from one task; SIGKILL after 300 ms; restart: GetBucketCors equals A or B exactly, and
    // equals the last acknowledged document or the one in flight
}
#[tokio::test] async fn post_killed_mid_file_leaves_no_object() {
    // anonymous-writable bucket; send post_form_head(b, "up/big", 64 MiB) and 8 MiB of file bytes; wait until has_tmp_data(data dir); SIGKILL; restart
    // (startup GC): HEAD up/big → 404; has_tmp_data == false; ListObjectsV2 prefix "up/" is empty
}
#[tokio::test] async fn post_aborted_by_the_client_leaves_no_object() {
    // the same partial form, then the client closes the socket; the server keeps running: within 2 s has_tmp_data == false; HEAD up/big → 404;
    // a complete form for the same key afterwards → 204 and the object has the new bytes
}
#[tokio::test] async fn website_drains_on_sigterm() {
    // a website GET of a 32 MiB object read at 1 MiB per 50 ms is in flight; SIGTERM: the download completes with all bytes, the process exits 0 within 35 s,
    // and a new connection to the website address is refused meanwhile
}
#[tokio::test] async fn website_domain_comes_from_the_current_start() {
    // start with MUCKET_WEBSITE_DOMAIN=one.test: Host b.one.test → 200; SIGTERM; restart with two.test: Host b.two.test → 200, Host b.one.test → 404
    // NoSuchBucket page naming "b.one.test"; a routing-rule Location is built from the Host of the request, not from anything stored
}
```

- [ ] **Step 2: Run** `cargo test -p mucket --test web_restart` → fails to compile until the helpers exist; afterwards any failure is an invariant violation in Tasks 1–12.
- [ ] **Step 3: Implement** the helpers; fix what the tests expose.
- [ ] **Step 4: Run** → PASS (3 times: two tests race a kill); `cargo test --workspace` → PASS. fmt + clippy.
- [ ] **Step 5: Commit** `test: restart and crash safety of CORS, website configuration and POST uploads`.

---

### Task 14: Operation table, README, spec

**Files:**
- Modify: `crates/mucket-s3/src/op_table.rs`, `README.md`, `docs/sizing.md`, `docs/superpowers/specs/2026-11-27-mucket-design.md`, `conformance/cases.toml` (only if the sweep finds a stale sentence)
- Test: `crates/mucket-s3/src/op_table.rs`, `conformance/tests/coverage.rs`

**Interfaces:**
- Consumes: `OP_TABLE`, `support`, `Support`; everything Tasks 1–13 shipped.
- Produces: `plan_five_surface` unit test.

- [ ] **Step 1: Failing test** in `op_table.rs`, next to `plan_four_surface`:

```rust
#[test]
fn plan_five_surface() {
    for op in ["DeleteBucketCors", "DeleteBucketWebsite", "GetBucketCors", "GetBucketWebsite", "PostObject", "PutBucketCors", "PutBucketWebsite"] {
        assert_eq!(support(op), Some(Support::Implemented), "{op}");
    }
    for op in ["PutBucketAcl", "PutObjectAcl", "PutBucketLifecycleConfiguration", "PutBucketNotificationConfiguration", "RestoreObject"] {
        assert_eq!(support(op), Some(Support::NotImplemented), "{op}");
    }
}
```

- [ ] **Step 2: Run** `cargo test -p mucket-s3 --lib op_table` → PASS already if Tasks 3, 8 and 9 flipped the seven (a failure means a flip was missed — fix it here).
- [ ] **Step 3: Sweep.** `grep -rn "post_object_not_implemented\|POST_OBJECT_NOT_IMPLEMENTED\|is_post_object\|post-object-unsupported" crates/ conformance/ README.md` → nothing. `grep -rn "website-redirect-location" conformance/cases.toml README.md` → no deviation sentence mentions it. `grep -rn "allow(dead_code)" crates/mucket-s3/src/{post_form,post_policy,website_route}.rs crates/mucket-s3/src/lib.rs` → nothing left from Tasks 7 and 10. `grep -rn "transform_multipart\|into_final" crates/` → nothing (the form reader never validates a trailer and s3s's parser is not called). `grep -rn "9001" crates/*/src` → only the default in `config.rs`. `s3_config` still sets the four form limits to `0`. Every `Location` header written in `crates/mucket-s3/src` comes from `Redirection`, `success_redirect` or the POST `Location` of step 10.
- [ ] **Step 4: README.** Status list: the seven ops present, alphabetical. The sections of Tasks 5, 8 and 12 read as one "Browser-facing features" block (CORS → POST → websites). A **security note** (3–4 sentences): the website listener and CORS preflight are unauthenticated by design — expose port 9001 only when websites are wanted; website access is granted only by a bucket policy naming `*` and is closed by `RestrictPublicBuckets`; `success_action_redirect` and stored redirect locations send browsers wherever their author says, as on S3. `docs/sizing.md`: the POST line of Task 8 and one line for the website listener (shares the 1,024-connection budget; a website GET costs what an API GET costs).
- [ ] **Step 5: Spec touch-ups** (`docs/superpowers/specs/2026-11-27-mucket-design.md`). §6 diagram: the `:9001` line becomes `:9001  Website listener → website handler (CORS preflight and headers) → policy evaluation as anonymous → Store`. §7 Metadata, `buckets` bullet: "one column per stored config document (policy, cors, website, tags)" stays; `versions` bullet: after "website redirect" add "(an entry of the stored header map)". §9 CORS bullet: append "Preflight for a missing bucket or a bucket without configuration is S3's `403 AccessForbidden`; the headers are added to error responses as well." §9 POST bullet: replace the first sentence with "**POST Object** reads the form with the `s3s-multipart` parser and `s3s`'s policy model, outside `s3s`'s dispatch: `s3s` would buffer a chunked form's file in memory, reject fields after `file`, and drop fields it does not know." and append "Fields before the file are limited to 20,480 bytes and 30 s; the file is streamed through PutObject's write path; a field Mucket does not implement is `501`." §10: second bullet becomes "`GET` and `HEAD` only (plus CORS `OPTIONS`); …"; after the last bullet add "A `Host` outside the website domain is taken as the bucket name (S3's CNAME rule). Error documents apply to `403` and `404` of the object lookup. The website listener has the API listener's limits and shares its connection budget." §11: the shipped-config sentence gains `website_addr = "0.0.0.0:9001"`; the image bullet: `EXPOSE 9000 9001`. §12 known deviations: add "9. POST forms: unimplemented or undocumented fields answer `501`." and "10. The bare website domain is `NoSuchBucket`, not a redirect; configuration-error bodies lack `BucketName`."
- [ ] **Step 6: Manual check, only if `aws` and `curl` are on `PATH`** (skip silently otherwise; do not install them): against a locally started server run `aws s3api put-bucket-cors`, `put-bucket-website`, `aws s3 presign`-free `curl -X OPTIONS` preflight, and `curl -H 'Host: <bucket>.s3-website.localhost' http://127.0.0.1:9001/`; note the versions and outcome in the commit message body.
- [ ] **Step 7: Run** `cargo test --workspace` → PASS (`readme_lists_every_deviation`, `every_implemented_operation_has_a_case`, `no_case_is_marked_verified_yet`, `every_supported_op_has_an_action`). fmt + clippy. `scripts/docker-smoke.sh` and `scripts/bench.sh` are not changed.
- [ ] **Step 8: Commit** `docs: CORS, POST Object and website endpoint; plan_five_surface`.
