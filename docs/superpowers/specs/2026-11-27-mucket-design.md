# Mucket — design

Status: draft for approval · 2026-11-27 · project name: Mucket

Items marked **[call]** were decided by the design author, not by the owner; they are open to correction.

## 1. Intent

A small, single-node, S3-compatible object store, written in Rust, shipped as a Docker image, storing data on the local filesystem. It replaces MinIO for personal/dev/test use. MinIO is no longer maintained and differs from real S3 in ways that leak into applications; this project's reason to exist is **fidelity to real AWS S3 behavior** on the surface it implements, with every deviation written down.

Primary use: plain object storage (put/get/multipart). Secondary use: a target for test apps that exercise presigned URLs, scoped temporary credentials, versioning, CORS, browser form uploads and static website hosting.

## 2. Goals, non-goals, anti-goals

**Goals**

- Behave like AWS S3 for the supported surface: status codes, error codes, XML shapes, headers, ETags, checksums, list ordering, pagination, conditional semantics, authorization outcomes.
- Real S3 is ground truth. Where AWS docs and AWS behavior disagree, match behavior.
- One static binary, one container, one data volume. Zero required config beyond root credentials.
- A deviations document that cannot drift from the code.
- **Defaults rule (owner):** the binary's default behavior is S3's default behavior. The shipped container configuration may relax defaults for convenience; every such relaxation is an explicit setting, listed in §11.

**Non-goals (v1)**

- Clustering, replication, erasure coding, HA.
- Real encryption at rest; SSE-KMS and SSE-C (SSE-S3 is accepted as a no-op, §5).
- Importing existing MinIO data (owner) — start empty; copy in with any S3 client.
- Object lock, retention, legal hold, MFA delete.
- Lifecycle, notifications, inventory, analytics, metrics config, access logging.
- Real storage tiering; `RestoreObject`.
- S3 Select, torrent, accelerate, request payment, directory buckets / S3 Express (incl. append, rename), access points, Object Lambda.
- ACL writes (S3's own default is ACLs disabled).
- SigV2.
- Web console; MinIO admin API (`mc admin`) compatibility.
- Built-in TLS **[call]** — run behind a proxy if needed.
- Performance tuning beyond "comfortable with millions of objects per bucket on one disk".

**Anti-goals** — these make the project a failure even if it works

- Accepting a request for an unsupported feature and silently ignoring it.
- Matching MinIO's behavior where it differs from AWS.
- A deviations doc maintained by hand.

## 3. Constraints

- Rust, stable toolchain; `s3s` 0.17 needs Rust ≥ 1.96.
- Storage: local filesystem only. Linux is the supported runtime.
- Single process owns the data directory.
- Personal project: prefer fewer moving parts over configurability.

## 4. Approaches considered

### Protocol layer

| Option | Trade-off |
|---|---|
| **`s3s` crate — chosen** | S3 DTOs, XML, routing, SigV4 generated from the AWS Smithy model. Full surface quickly; unimplemented operations return `NotImplemented` by default. Fidelity bugs may sit in the dependency → fix upstream or carry a fork. |
| Hand-rolled on `hyper`/`axum` | Total control; months of XML and signature work before the first useful test. |
| Own codegen from Smithy | Control and coverage, but rebuilds `s3s`. |

Checked against `s3s` at `81dccd0` (v0.17.0, 2026-11-24):

- Has: `S3` trait per operation; `S3Auth` (access key → secret key); `S3Access` (general `check` plus per-operation hooks, called for anonymous requests too); `S3Route` (custom endpoints ahead of S3 routing — its own doc example is STS `AssumeRole`); `S3Host` (virtual-host parsing); SigV4 header + presigned with expiry and max-expiry enforcement; `aws-chunked` streaming with trailers; POST Object form parsing and `post_policy`; CRC64NVME; `PutBucketWebsite` etc. as DTOs; `s3s-policy` crate with the policy JSON model and wildcard matcher.
- Lacks, so we build: session-token validation, policy **evaluation**, CORS preflight/response headers, the website endpoint, IAM/STS services.

### Storage layout

| Option | Trade-off |
|---|---|
| Keys mirrored as paths | Browsable data dir. Cannot hold `a` and `a/b` together, 255-byte component limit vs 1024-byte keys, case-folding host mounts; versions and metadata bolted on via sidecars/xattrs. |
| **Opaque blobs + SQLite index — chosen** | Exact S3 ordering and pagination from an ordered index; atomic conditional writes and version flips in a transaction. Data dir is not human-readable; one writer at a time. |
| Opaque blobs + sidecar files, no DB | No DB dependency; listing is walk-and-sort, atomic conditionals need custom locking, version listing slow. |

SQLite over a pure-Rust KV store (`redb`, `fjall`): version and prefix queries are relational, and state is inspectable with `sqlite3` while debugging.

The owner picked `s3s` + opaque blobs/SQLite.

## 5. Supported surface

### Implemented faithfully

- **Bucket:** `CreateBucket`, `DeleteBucket`, `HeadBucket`, `ListBuckets`, `GetBucketLocation`.
- **Object:** `PutObject`, `GetObject` (range, conditionals, `partNumber`, `response-*` overrides), `HeadObject`, `DeleteObject`, `DeleteObjects`, `CopyObject`, `ListObjectsV2`, `ListObjects`, `GetObjectAttributes`.
- **Multipart:** `CreateMultipartUpload`, `UploadPart`, `UploadPartCopy`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts`, `ListMultipartUploads`.
- **Versioning:** `PutBucketVersioning`, `GetBucketVersioning`, `ListObjectVersions`; `versionId` on Get/Head/Delete, `DeleteObjects` entries, the copy source of `CopyObject` and `UploadPartCopy`, tagging and attributes; delete markers; suspended-state `null` version semantics. MFA delete (`MfaDelete`, `x-amz-mfa`) → `NotImplemented`.
- **Tagging:** object tagging (Get/Put/Delete, `x-amz-tagging`, `x-amz-tagging-count`); bucket tagging **[call]**.
- **Policy:** `PutBucketPolicy`, `GetBucketPolicy`, `DeleteBucketPolicy`, `GetBucketPolicyStatus`.
- **Block Public Access:** `PutPublicAccessBlock`, `GetPublicAccessBlock`, `DeletePublicAccessBlock`, enforced as S3 does: `BlockPublicPolicy` rejects a public policy on `PutBucketPolicy`; `RestrictPublicBuckets` denies anonymous access under a public policy. The two ACL flags are stored and returned; with ACLs absent they have nothing to act on. New buckets get all four flags **on**, as on AWS, unless `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK=off` (§11).
- **Default encryption (label only):** new buckets report SSE-S3 from `GetBucketEncryption`; object responses carry `x-amz-server-side-encryption: AES256`; a request header `x-amz-server-side-encryption: AES256` is accepted. Bytes on disk are plaintext — a listed deviation. `PutBucketEncryption` accepts only the `AES256` rule (with `BucketKeyEnabled`, which is stored and returned, and the SSE-C block, which is always on); `DeleteBucketEncryption` resets it. `aws:kms`, `aws:kms:dsse` and SSE-C → `NotImplemented`.
- **CORS:** `PutBucketCors`, `GetBucketCors`, `DeleteBucketCors`, preflight and actual-request headers, on the API listener and the website endpoint (§9, §10).
- **Website:** `PutBucketWebsite`, `GetBucketWebsite`, `DeleteBucketWebsite`, plus the website endpoint (§10).
- **POST Object** (browser form upload) with a signed policy document, or anonymous where the bucket policy allows (§9).
- **Integrity:** `Content-MD5`; CRC32, CRC32C, CRC64NVME, SHA1, SHA256 as headers or trailers; composite vs full-object multipart checksums; S3's ETag format (`md5` for single-part, `md5(md5s)-N` for multipart).
- **Conditional writes:** `If-None-Match: *` and `If-Match` on `PutObject` and `CompleteMultipartUpload`; copy-source conditionals.
- **Auth:** SigV4 header, presigned URL, streaming chunked (signed and unsigned, with trailers), `UNSIGNED-PAYLOAD`, anonymous where policy allows.
- **Addressing:** path-style and virtual-host-style.

### Storage classes (faked)

- Accept any valid S3 storage class on `PutObject`, `CreateMultipartUpload`, `CopyObject`, POST. Invalid value → `InvalidStorageClass`.
- Store it; return it wherever S3 does (S3 omits the `x-amz-storage-class` response header for `STANDARD`; list responses always carry `StorageClass`).
- No transitions, no pricing behavior. **[call]** Archive classes (`GLACIER`, `DEEP_ARCHIVE`, …) stay immediately readable; no `InvalidObjectState`, no `RestoreObject`. Listed as a deviation.

### Stubbed with S3's default answer

Clients probe these. They return what a fresh AWS bucket returns:

- `GetBucketAcl`, `GetObjectAcl` → owner `FULL_CONTROL`.
- `GetBucketOwnershipControls` → `BucketOwnerEnforced` **[call]** (AWS's default, and true of this server).
- `GetBucketLifecycleConfiguration`, `GetBucketReplication`, `GetObjectLockConfiguration`, `GetBucketNotificationConfiguration`, `GetBucketLogging`, `GetBucketAccelerateConfiguration`, `GetBucketRequestPayment` → what a fresh AWS bucket returns for each. The answers are in `DEVIATIONS.md`'s source, plan 6: three are `404` with the error code S3 uses (`NoSuchLifecycleConfiguration`, `ReplicationConfigurationNotFoundError`, `ObjectLockConfigurationNotFoundError`), four are an empty document or the default value. Each stub is authorized by its own IAM action.

### Everything else

`501 NotImplemented` in a standard S3 error body. Request headers that select an unsupported feature on a supported operation (KMS and SSE-C headers, object-lock headers) are also rejected with `NotImplemented` **[call]**, never ignored. ACLs answer as on an AWS bucket with ACLs disabled (`BucketOwnerEnforced`): an object write may carry no ACL, `bucket-owner-full-control` or `private`, CreateBucket no ACL or `private` (any other is `400 InvalidBucketAclWithObjectOwnership`); `PutBucketAcl` and `PutObjectAcl` accept only an ACL that grants the owner full control and nothing else, and change nothing; any other canned ACL or any `x-amz-grant-*` header is `400 AccessControlListNotSupported`; an unknown canned ACL is `400 InvalidArgument`.

## 6. Architecture

One binary, two listeners:

```
:9000  API listener
        ├─ CORS in the HTTP layer (preflight answered here, before auth; headers added to responses)
        ├─ POST multipart/form-data → POST service (own form reader → policy → PutObject path)
        ├─ s3s S3Service
        │    ├─ S3Host    path-style + virtual-host
        │    ├─ S3Auth    access key → secret (long-term + STS)
        │    ├─ S3Access  session token check → policy evaluation
        │    ├─ S3Route   IAM + STS query-protocol handlers
        │    └─ S3        operations → Store
        └─ GET /-/health  (bucket names cannot start with '-')
:9001  Website listener → website handler (CORS preflight and headers) → policy evaluation as anonymous → Store
```

Suggested crate split (builder may merge):

- `mucket` — binary: config, listeners and their HTTP layer (CORS, POST routing), wiring, shutdown.
- `mucket-store` — blob files + SQLite metadata. No HTTP or S3 types beyond plain structs.
- `mucket-s3` — `s3s` trait impls, CORS rules and preflight, POST service, website handler.
- `mucket-iam` — identities, credentials, policy evaluator, IAM/STS handlers.
- `conformance` — test suite (§12).

IAM and STS requests arrive on the API listener and are told apart from S3 by the service name in the SigV4 credential scope (`iam`, `sts`).

## 7. Storage

### On disk

```
/data/meta.sqlite        (WAL mode)
/data/blobs/<bucket-uuid>/<hh>/<blob-uuid>
/data/tmp/
```

- `blobs/` and `tmp/` are created mode 0700 and `meta.sqlite` (with its `-wal` and `-shm`) mode 0600, also tightened when they exist at startup; the data directory itself is created 0700 and, when it already exists, left as it is with a warning if other users can read it.
- Blobs are immutable. A blob is one `PutObject` body or one multipart part.
- **Write:** stream body to `/data/tmp` while computing MD5 and any requested checksum → verify declared digests and length → fsync → rename into `blobs/` → fsync dir → SQLite transaction (conditional checks, version bookkeeping, insert). A failed check deletes the blob.
- **Delete / overwrite:** transaction first, unlink after commit. A crash leaves an orphan blob, never a row pointing at nothing.
- **GC:** at startup and periodically, remove `tmp` leftovers and blobs with no referencing row older than a grace period.
- **Reads** hold an open file descriptor, so a concurrent delete does not break an in-flight `GetObject`.
- `MUCKET_FSYNC=off` skips fsyncs for throwaway test runs **[call]**. Default on.
- Copies (`CopyObject`, `UploadPartCopy`) physically copy bytes (`copy_file_range`); no shared-blob refcounting **[call]**.

### Metadata

`rusqlite` (bundled SQLite), one writer connection, a small reader pool, calls made off the async runtime. Tables, in outline:

- `buckets` — name, uuid, created, versioning state, and one column per stored config document (policy, cors, website, tags).
- `versions` — bucket, key (BLOB; SQLite's default BLOB ordering is byte order = S3's UTF-8 binary order), version id, monotonic sequence, is-latest (a stored copy of 'highest sequence of the key', kept for the current-objects listing index), is-delete-marker, size, ETag, checksums + checksum type, storage class, system headers (`Content-Type`, `Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Expires`, website redirect (an entry of the stored header map)), user metadata, tags, last-modified, and either one blob id or a part manifest (neither for a delete marker).
- `uploads`, `parts` — in-progress multipart state.
- `users`, `access_keys`, `user_policies`, `roles`, `role_policies`, `sts_sessions`.
- `secrets` — the per-data-dir key that masks version ids (below).

**Restart and volume attach (owner):** data must survive container restarts, and a volume must work when attached to a new container.

- All state lives under the data dir: objects, versions, in-progress multipart uploads, bucket config, users, access keys, roles, policies, unexpired STS sessions. Nothing is kept only in memory or elsewhere in the container.
- Nothing in the data dir depends on the container: no absolute paths, hostnames, or addresses are stored; blob paths are derived relative to the data dir.
- Region, account id and domains come from the environment at each start; a volume attached under different values keeps working (ARNs and locations are rendered from current config, not stored).
- Root credentials come from the environment and are not stored, so they can change between attachments. Bootstrap is create-if-absent and never overwrites existing state. It is decided per user, role and bucket: one that exists is never looked into, one that is missing is created with everything declared for it in one transaction, before the listeners serve.
- A lock file in the data dir stops two processes using one volume at once.
- Startup after an unclean stop: SQLite WAL recovery, then the GC sweep above. Kill-during-write and restart are tested (§12).
- At startup the server checks the data dir is writable by its user and fails with a clear message otherwise (the usual cause when a volume moves between images).

**Format stability [call]:** the database carries a format version. The server refuses to start on a version it does not know. Before the first tagged release, a format change means wiping the data dir; from the first release on, each change ships a forward migration. No downgrade path.

Version ids are 32 characters of `[A-Za-z0-9._]`: 16 random bytes (CSPRNG) followed by the row's sequence number XORed with a mask, base64url-encoded without padding with `-` replaced by `.`. The mask is the first 8 bytes of HMAC-SHA256 of the random bytes under a per-data-dir key: 32 bytes from the OS CSPRNG, written into the SQLite metadata in the transaction that creates the schema and never logged or rotated. Ids are unguessable and reveal nothing without that key, not even the sequence number (the server-wide write counter); the server recovers the sequence number, which lets a list marker naming a since-deleted version still resolve to its position, and a lookup must also match the stored id exactly. Order comes from the sequence column. Unversioned and suspended writes use the literal version id `null`.

### Semantics that fall out

- Strong read-after-write and list-after-write consistency, as S3 has.
- Concurrent writers to one key: last commit wins; conditional writes are decided inside the transaction.
- **Listing:** index range scan. With a delimiter, after emitting a common prefix the scan seeks past it instead of walking its contents. Continuation tokens are opaque. `max-keys` capped at 1000. `encoding-type=url` supported. `ListObjectVersions` pages on (key, version) markers; `NextKeyMarker` / `NextVersionIdMarker` name the last returned entry, and a marker naming a since-deleted version still resolves.
- **Multipart:** re-uploading a part number replaces it. `Complete` validates part order, ETags, and the 5 MiB minimum on all but the last part, then stores a manifest of part blobs — no concatenation. Ranged and `partNumber` reads walk the manifest. S3's limits apply: 10,000 parts, 5 GiB per part or single PUT, 5 TiB per object.

## 8. Identity, credentials, authorization

### Identities

- **Root:** one access key pair from environment. Always allowed, except where a bucket policy explicitly denies. The root principal can always call Get/Put/DeleteBucketPolicy, as on AWS.
- **Users:** long-term access keys, inline policies.
- **Roles:** trust policy + inline policies; assumed through STS.
- One fixed account id (default `000000000000`, configurable). ARNs are well-formed: `arn:aws:iam::<acct>:user/<name>`, `arn:aws:sts::<acct>:assumed-role/<role>/<session>`.

No groups, no managed policies, no permission boundaries.

### IAM API subset (query protocol, so `aws iam …` works)

`CreateUser`, `GetUser`, `DeleteUser`, `ListUsers`, `CreateAccessKey`, `DeleteAccessKey`, `ListAccessKeys`, `PutUserPolicy`, `GetUserPolicy`, `DeleteUserPolicy`, `ListUserPolicies`, `CreateRole`, `GetRole`, `DeleteRole`, `ListRoles`, `PutRolePolicy`, `GetRolePolicy`, `DeleteRolePolicy`, `ListRolePolicies`.

**[call]** Only root may call IAM. Other IAM and STS actions → `501` with `<Code>NotImplemented</Code>` in the query error envelope (AWS: `400 InvalidAction` for unknown actions).

**Fidelity bar for IAM and STS is lower than for S3 (owner agreed):** the stock `aws iam` / `aws sts` CLI and the AWS SDKs must work, with correct success shapes and the common errors (`NoSuchEntity`, `EntityAlreadyExists`, `DeleteConflict`, `MalformedPolicyDocument`, `AccessDenied`). Exhaustive parity with IAM's validation rules, limits and pagination is not a goal. S3 *authorization outcomes* produced by these identities and policies are held to the full S3 bar.

### STS subset

- `GetCallerIdentity`.
- `GetSessionToken` — temporary credentials for the calling user. Not available to the root credentials (they are never stored, so a root session could outlive their rotation).
- `AssumeRole` — checks the role's trust policy; honors `DurationSeconds`, `RoleSessionName`, and an inline session `Policy`. A trust policy naming a user or an assumed-role session grants on its own; one naming `*`, the account or a role delegates, so the caller's identity policies must also allow `sts:AssumeRole` on the role. Root cannot assume a role, as on AWS.

Temporary credentials are an `ASIA…` key, a secret, and a session token, stored with expiry (the secret in plaintext, the token as SHA-256). An expired session is kept 7 days, then forgotten. No web-identity, SAML, or federation-token flows.

### Request authentication

- `S3Auth` returns the secret for long-term or temporary keys; `s3s` verifies the signature.
- For a temporary key, the authentication step shared by `S3Access` and the IAM/STS route then requires the matching `X-Amz-Security-Token` (header or query): without one the key is unknown → `InvalidAccessKeyId` (403), with another session's or a malformed one → `InvalidToken` (400); past expiry → `ExpiredToken`; once the session is forgotten (7 days after expiry) → `InvalidAccessKeyId`. A long-term or root key sent with a token → `InvalidToken`.
- Presigned URLs: `X-Amz-Expires` enforced, 7-day maximum, signed headers must be present and match. A URL signed with temporary credentials stops working when those credentials expire, even if `X-Amz-Expires` is later.

### Policy evaluation (owner chose "core policy engine")

Inputs: principal, action, resource ARN, request context. Policies in play: identity policies (user or role), session policy (if any), bucket policy.

- Any matching explicit `Deny` → denied.
- Otherwise allowed if the identity policies **or** the bucket policy allow (single account, so same-account rules). A bucket-policy `Allow` naming the account (its id or `…:root`) only delegates: the identity policies must also allow.
- A session policy can only narrow: the identity side must be allowed by both role policy and session policy.
- A bucket-policy grant naming the role or the account is narrowed by the session policy; one naming the session, the user or `*` is not.
- A `Deny` with `NotPrincipal` exempts only root (by the account ARN) and, through `*`, everyone; never an IAM user or role session, even one listed by its own ARN (AWS S3 denies such a user, observed in runs 3-6, and such a session listed with its role and account ARNs, observed in run 7).
- Anonymous requests are allowed only by a bucket policy statement whose principal is `*`.
- Supported elements: `Effect`, `Principal` / `NotPrincipal`, `Action` / `NotAction`, `Resource` / `NotResource`, wildcards `*` and `?`, `Condition`.
- Condition operators: `StringEquals`, `StringNotEquals`, `StringLike`, `StringNotLike`, `Bool`, `IpAddress`, `NotIpAddress`, `NumericLessThanEquals` and siblings, with `IfExists` and `Null`.
- Condition keys: `s3:prefix`, `s3:delimiter`, `s3:max-keys`, `s3:x-amz-storage-class`, `s3:VersionId`, `aws:SourceIp`, `aws:SecureTransport`, `aws:username`, `aws:PrincipalArn`. Policy variable `${aws:username}`.
- **A policy using an unsupported operator, key, or variable, or an `s3:` action that matches no S3 action, is rejected when written** (`MalformedPolicy`; `MalformedPolicyDocument` for IAM and STS). Nothing is stored that the engine would not fully evaluate.
- Policies are stored in a canonical form with the account id replaced by a placeholder, so a volume attached under another `MUCKET_ACCOUNT_ID` keeps its grants; reads return the canonical form.
- `aws:SecureTransport` is false unless `MUCKET_TRUST_FORWARDED_PROTO=1` and the proxy says HTTPS **[call]**.

Operation → action mapping follows AWS's service authorization reference, including the non-obvious cases: `HeadObject` → `s3:GetObject`; `ListObjects*` → `s3:ListBucket`; reads with `versionId` → `s3:GetObjectVersion`; multipart writes → `s3:PutObject`; `CopyObject` → read on source and write on destination; `DeleteObjects` is authorized per key with per-key errors in the response body. A missing key or version returns `404` only when the caller holds `s3:ListBucket`, else `403`, as on AWS. A copy that carries a tagged source's tags also needs `s3:GetObjectTagging` on the source and `s3:PutObjectTagging` on the destination.

## 9. CORS and POST

- **CORS** is applied by the HTTP layer around the S3 service (the rules and matching live in `mucket-s3`), because preflight `OPTIONS` requests are unauthenticated and need answering before auth. Rules come from the bucket's CORS config; matching follows S3 (origin wildcard, method, requested headers, `ExposeHeaders`, `MaxAgeSeconds`). No matching rule → S3's `403` CORS error. Preflight for a missing bucket is S3's `403 AccessForbidden` "Bucket not found", for a bucket without configuration "CORS is not enabled for this bucket."; without `Origin` it is `400 BadRequest`. Actual requests carrying `Origin` get the matching response headers, matched on `Access-Control-Request-Method` and `Access-Control-Request-Headers` when present; the headers are added to error responses as well (unverified).
- **POST Object** reads the form with Mucket's own streaming reader (on `s3s-multipart`) and `s3s`'s policy model, outside `s3s`'s dispatch: `s3s` would buffer a chunked form's file in memory and drop fields it does not know. Signature and conditions (`eq`, `starts-with`, `content-length-range`, expiration) are verified; `success_action_status` and `success_action_redirect` honored. Authorized as `s3:PutObject` for the signing principal, or anonymous if bucket policy allows. Fields before the file are limited to 20,480 bytes and 30 s; then come, in order, `501` for a field of a documented feature Mucket does not implement, the signature and credential (session-token field included), the policy, the field values, and authorization; the file is streamed through PutObject's write path with `content-length-range` enforced. A `multipart/form-data` POST to an object URL is `405`.

## 10. Website endpoint

- Separate listener. Bucket chosen by `Host`: `<bucket>.<MUCKET_WEBSITE_DOMAIN>` (default `s3-website.localhost`; browsers resolve `*.localhost` to loopback). A `Host` outside the website domain is taken as the bucket name (S3's CNAME rule); one that is not a host name is `400 InvalidURI`.
- `GET` and `HEAD` only (plus CORS `OPTIONS`, unverified); always anonymous; every read goes through the policy engine as `s3:GetObject` — so public-read is granted the real way, by bucket policy, and `RestrictPublicBuckets` closes it.
- Index document suffix, error document, `RedirectAllRequestsTo`, routing rules (`KeyPrefixEquals`, `HttpErrorCodeReturnedEquals`, all redirect fields), per-object `x-amz-website-redirect-location`.
- HTML error pages, the `302` for a "directory" requested without trailing slash, and the 403-vs-404 distinction match S3's website endpoint.
- A bucket without a website config → `NoSuchWebsiteConfiguration`.
- Error documents apply to `403` and `404` of the object lookup. Same-host redirects use the request's `Host`; a `HostName` is a host name with an optional port; keys over 1,024 bytes are refused. A stored website configuration is validated again when read (invalid → `500`); a stored CORS configuration is only parsed, and one that does not parse counts as absent. The website listener has the API listener's limits and shares its 1,024-connection budget.

## 11. Configuration and packaging

| Variable | Default | Meaning |
|---|---|---|
| `MUCKET_ROOT_ACCESS_KEY`, `MUCKET_ROOT_SECRET_KEY` | required | Root credentials |
| `MUCKET_DATA_DIR` | `/data` | Data directory |
| `MUCKET_REGION` | `us-east-1` | Region accepted in SigV4 scope and reported |
| `MUCKET_DOMAIN` | unset | Base domain for virtual-host addressing; unset = path-style only |
| `MUCKET_WEBSITE_DOMAIN` | `s3-website.localhost` | Base domain for the website endpoint; no port, stored lowercased |
| `MUCKET_API_ADDR` | `0.0.0.0:9000` | API listener |
| `MUCKET_WEBSITE_ADDR` | `0.0.0.0:9001` | Website listener, always on; must differ from `MUCKET_API_ADDR` |
| `MUCKET_BOOTSTRAP` | unset | Path of a TOML file declaring users, access keys, roles, policies and buckets (with versioning, policy, public access block, CORS, website) created at startup if absent; an invalid file is a startup error (exit 2) and nothing is written |
| `MUCKET_ACCOUNT_ID` | `000000000000` | Account id in ARNs and owner ids; exactly 12 digits; a data dir keeps its grants under another value |
| `MUCKET_FSYNC` | `on` | See §7 |
| `MUCKET_TRUST_FORWARDED_PROTO` | `0` | See §8 |
| `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK` | `on` | Block Public Access flags applied to new buckets |
| `MUCKET_LOG_FORMAT` | `text` | `text` or `json` |
| `MUCKET_LOG_S3S_DEBUG` | `0` | `1` lets the `s3s` log targets go below `info` (otherwise clamped); their debug lines include expected signatures, so the log then needs the data directory's protection |
| `MUCKET_SOCKET_BUFFER` | `262144` | `SO_RCVBUF`/`SO_SNDBUF` in bytes for API and website connections, `0` or ≥ 65536, set on the listening socket so accepted sockets inherit it; `0` = kernel autotuning. Bounds unreclaimable socket memory charged to the container; caps one connection's throughput at ≈ buffer / RTT (≈ 5 MiB/s at 50 ms; raise it or use `0` for WAN clients) |
| `MUCKET_MAX_CONNECTIONS` | `auto` | Connections served at once; `auto` = 1024, or half the container memory limit divided by the applied receive buffer (minimum 32) |
| `MUCKET_CONFIG` | `/etc/mucket/mucket.toml` | Path of the TOML config file |

**Config file.** Every setting except `MUCKET_CONFIG` can also be given in a TOML file under its variable name without the `MUCKET_` prefix, lowercased (`root_access_key`, `data_dir`, `log_format`, …; `fsync` also accepts a TOML boolean, `socket_buffer` a TOML integer). Precedence, highest first: environment variable (an empty value counts as unset) → config file → built-in default. The file is the one named by `MUCKET_CONFIG`, which must exist and be readable, or else `/etc/mucket/mucket.toml` if it exists. An unknown key, a wrong type or an invalid value in the file is a startup error (exit 2) naming the file and the key, even when the environment overrides that key. At startup the server logs which file it loaded and, per setting, whether the value came from env, file or default — never credential values.

Defaults above are the binary's and follow S3. **Container relaxations [call]:** the image sets `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK=off` through its shipped config file, so a public bucket policy works without first calling `DeletePublicAccessBlock`. This is the only relaxation at design time; any added later goes in this paragraph and in `DEVIATIONS.md`.

**No default credentials [call]:** neither the binary nor the image has built-in root credentials. The image's shipped `/etc/mucket/mucket.toml` sets only `data_dir = "/data"`, `api_addr = "0.0.0.0:9000"`, `website_addr = "0.0.0.0:9001"`, `region = "us-east-1"`, `fsync = "on"`, `log_format = "text"` and `default_public_access_block = "off"`; a container without credentials from env or a mounted config file exits 2 with a message naming `MUCKET_ROOT_ACCESS_KEY`. A well-known default key pair would make every forgotten deployment open.

- Image: static musl binary on `scratch`, built with the Rust version pinned in `rust-toolchain.toml`, base image by digest, uid/gid `10001:10001`, `/data` owned by that user so a fresh named volume inherits it, `VOLUME /data`, `EXPOSE 9000 9001`, `HEALTHCHECK` running `mucket healthcheck` (which loads the same config and probes `/-/health` on loopback with a 3 s timeout), shipped config at `/etc/mucket/mucket.toml`. Drain on SIGTERM takes up to 30 s, so containers need a stop timeout above Docker's default 10 s (`--stop-timeout 35`). `scripts/docker-build.sh`, `docker-export.sh` and `docker-smoke.sh` build, save and smoke-test it.
- Logs: `tracing`, text or JSON. Every response carries `x-amz-request-id` and `x-amz-id-2`; the request id appears in logs and error bodies.
- Graceful shutdown on SIGTERM: stop accepting, drain in-flight requests, checkpoint WAL.
- Failures: metadata or disk errors → `500 InternalError`, logged with request id; a failed write never leaves a visible partial object. A request body that stops arriving for 30 s is answered `400 RequestTimeout`.

## 12. Fidelity and the deviations document

- **Conformance suite:** a Rust crate using the official AWS SDK, pointed at an endpoint by environment. The same tests run against `mucket` and against real AWS S3. A test is only trusted once it has passed against AWS. Running against AWS is manual/opt-in (needs an account; costs cents).
- **AWS credentials arrive later (owner).** Until then every test carries an `unverified` mark: its expectations come from AWS documentation and prior knowledge. Build steps gate on tests passing against `mucket`. When credentials arrive, one verification pass runs the whole suite against AWS, fixes wrong expectations and the server behavior behind them, and clears the marks. `DEVIATIONS.md` states how many tests are still unverified. Current state: `DEVIATIONS.md` ("Verification status") has the verified and pending counts; each AWS run is recorded in `conformance/aws-runs/`. The suite is written for both targets from day one (unique resource names, cleanup, tolerance for IAM propagation delay, endpoint and website-host abstraction) so that pass needs no rewrite.
- Credentials needed for full verification: S3, IAM user/role creation, STS, and permission to turn off Block Public Access on test buckets. S3-only credentials leave the IAM, website and anonymous tests unverified.
- Raw-HTTP tests alongside SDK tests, for what SDKs hide: malformed signatures, header edge cases, exact error bodies, chunked-encoding edge cases.
- **Operation table:** one source-of-truth table listing every S3 operation as `implemented` / `stubbed` / `not-implemented`. A test asserts it matches what the server actually does for every operation (`conformance/tests/op_table.rs` sends one request per operation).
- **Deviations:** a test where `mucket` intentionally differs from AWS is annotated with a deviation id and a sentence of explanation. `DEVIATIONS.md` is generated from the operation table plus those annotations, and CI fails if the committed file is stale. Differences no test can show (single account, no throttling) and the image's relaxations come from `conformance/design-deviations.toml`.
- **Secondary signals:** Ceph `s3-tests` (pinned commit, AWS-compatible markers) against `conformance/s3-tests-expected-failures.txt`, run on request; `boto3`, `rclone` and `aws` CLI smoke scripts run by hand.
- Unit tests where logic is dense: policy evaluator, list/delimiter/pagination, version state machine, crash recovery of the store.

Known deviations at design time:

1. Storage classes are labels only; archive classes are readable; no `RestoreObject`.
2. Single account, single region; no cross-account behavior.
3. IAM: inline policies only; root-only IAM administration; reduced condition-key set (unsupported → rejected at write); principals matched by name (deviation `policy-reduced-language`), and a role named in `NotPrincipal` does not exempt its sessions; expired sessions forgotten after 7 days (`expired-session-retention`).
4. Unsupported features return `NotImplemented` (lists in §2 and §5).
5. No eventual-consistency or throttling behavior (`SlowDown`), no request-rate limits.
6. SSE-S3 is reported but data is not encrypted at rest.
7. The container image creates buckets with Block Public Access off; the binary's default matches AWS.
8. IAM and STS APIs are a working subset, not an exact replica; unimplemented actions answer `501` in the query error envelope; root cannot call GetSessionToken.
9. `ListObjectVersions` returns every `DeleteMarker` element before every `Version` element (s3s serialization); S3 interleaves them. SDK clients see no difference.
10. Policies are returned in a canonical re-serialized form, not the bytes that were put.
11. An unsigned upload with an aws-chunked body is refused (`501`), not decoded.
12. XML and JSON request bodies are capped per operation (PutBucketPolicy 20,480 bytes once it parses, 40,960 unread; PutBucketVersioning 1,024; PutPublicAccessBlock, PutBucketAcl, PutObjectAcl, CreateBucket 4,096; PutObjectTagging 16,384; PutBucketCors and PutBucketEncryption 65,536; PutBucketWebsite 131,072; PutBucketTagging 163,840; DeleteObjects 2,048,000 for every caller; others 20 MiB; PutBucketVersioning, PutBucketTagging and DeleteObjects as on AWS) and the capped operations need `Content-Length`.
13. Access-key secrets and the secrets of temporary credentials are stored unencrypted in the data dir (SigV4 needs them); protect it like a credentials file.
14. POST forms: a field for a documented feature Mucket does not implement answers `501` (`post-unsupported-fields`); a `multipart/form-data` POST to an object URL answers `405` (`form-data-post-to-object`).
15. The bare website domain is `NoSuchBucket`, not a redirect (`website-bare-endpoint`); `NoSuchCORSConfiguration`, `NoSuchWebsiteConfiguration`, `NoSuchLifecycleConfiguration`, `ReplicationConfigurationNotFoundError` and `ObjectLockConfigurationNotFoundError` bodies lack `BucketName` (`config-error-bucket-name`).
16. PutBucketEncryption accepts only SSE-S3.
17. Connections beyond a memory-derived budget wait.

## 13. Suggested build order

Each step ends with conformance tests green against `mucket` for its surface. AWS verification is a separate pass once credentials exist (§12).

1. Store, buckets, basic object ops, root-credential SigV4, conformance harness. Schema is versioning-aware from the start.
2. Multipart, checksums, conditionals, copy, listing edge cases, tagging, storage classes.
3. Versioning.
4. IAM, STS, policy engine, bucket policy, Block Public Access, presigned URLs with temporary credentials.
5. CORS, POST Object, website endpoint.
6. Docker image, bootstrap file, generated `DEVIATIONS.md`, Ceph `s3-tests`, default encryption and stubs, client smokes, AWS runbook.
7. When AWS credentials arrive: verification pass.

## 14. Left to the builder

- Final crate boundaries and exact SQL schema.
- GC interval and grace period; reader pool size.
- Bootstrap file format: TOML (decided in plan 6).
- Whether to run `s3s` from crates.io or a pinned git revision; when to fork.
- Shape of the deviation annotation (attribute macro vs registry call).
