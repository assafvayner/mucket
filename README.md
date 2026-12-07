# Mucket

[![CI](https://github.com/assafvayner/mucket/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/assafvayner/mucket/actions/workflows/ci.yml)

Mucket is a small, single-node, S3-compatible object store written in Rust that keeps its data on the local filesystem.
Its goal is fidelity to real AWS S3 behavior on the surface it implements, with every deviation written down.

**Versioning.** A bucket is Unversioned until `PutBucketVersioning` sets it to Enabled or Suspended; once Enabled it can be Suspended but never returns to Unversioned. Version ids are 32 URL-safe characters (`[A-Za-z0-9._]`): random bytes plus the row's sequence number masked with a per-data-dir key, so they reveal nothing about write counts; objects written while the bucket is Unversioned or Suspended have the version id `null`, and a Suspended write replaces the existing `null` version. A `DeleteObject` without a `versionId` in an Enabled or Suspended bucket adds a delete marker that hides the object; deleting the marker by its `versionId` brings the previous version back, and deleting any version by `versionId` removes it permanently. `ListObjectVersions` lists every version and delete marker, and `versionId` selects a version on GET, HEAD, DELETE, DeleteObjects, copy sources, tagging and GetObjectAttributes. MFA delete, lifecycle expiration of noncurrent versions and object lock are not implemented, so noncurrent versions are kept until deleted by `versionId`, and emptying a versioned bucket for `DeleteBucket` means deleting every version and delete marker.

**Block Public Access.** New buckets get all four Block Public Access flags (`BlockPublicAcls`, `IgnorePublicAcls`, `BlockPublicPolicy`, `RestrictPublicBuckets`) unless `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK=off` (or `--default-public-access-block off`); `PutPublicAccessBlock`, `GetPublicAccessBlock` and `DeletePublicAccessBlock` manage them per bucket, and a flag left out of a `PutPublicAccessBlock` document is stored as `false`. `BlockPublicPolicy` is enforced now: `PutBucketPolicy` with a public policy answers `403 AccessDenied` while it is on, and turning it on keeps an existing public policy. `RestrictPublicBuckets` is enforced: while it is on and the bucket policy is public, the policy grants nothing to anonymous callers; callers of the account keep their access. The two ACL flags are stored only: every bucket has ACLs disabled (`BucketOwnerEnforced`), so every PutBucketAcl and PutObjectAcl answers `400 AccessControlListNotSupported`, and object writes accept only the owner-only canned ACLs `private`, `bucket-owner-read` and `bucket-owner-full-control`.

## Running

```bash
MUCKET_ROOT_ACCESS_KEY=admin \
MUCKET_ROOT_SECRET_KEY=change-me \
MUCKET_DATA_DIR=./data \
cargo run --release -p mucket
```

| Flag | Variable | File key | Default | Meaning |
|---|---|---|---|---|
| `--root-access-key` | `MUCKET_ROOT_ACCESS_KEY` | `root_access_key` | required | Root access key |
| `--root-secret-key` | `MUCKET_ROOT_SECRET_KEY` | `root_secret_key` | required | Root secret key |
| `--data-dir` | `MUCKET_DATA_DIR` | `data_dir` | `/data` | Data directory; all state lives here, and the directory can be moved and reused with a different region or root keys |
| `--region` | `MUCKET_REGION` | `region` | `us-east-1` | Region accepted in the SigV4 scope and reported by `GetBucketLocation` |
| `--domain` | `MUCKET_DOMAIN` | `domain` | unset | Base domain for virtual-host addressing; unset means path-style only |
| `--api-addr` | `MUCKET_API_ADDR` | `api_addr` | `0.0.0.0:9000` | Listen address |
| `--website-addr` | `MUCKET_WEBSITE_ADDR` | `website_addr` | `0.0.0.0:9001` | Website listener; plain HTTP, GET and HEAD, always anonymous (see *Static websites*). Always on; it must differ from `api_addr` (the same address with a port other than 0 is a startup error) |
| `--website-domain` | `MUCKET_WEBSITE_DOMAIN` | `website_domain` | `s3-website.localhost` | A request for `<bucket>.<domain>` is served from that bucket; any other Host is taken as the bucket name. A domain name without a port; stored lowercased |
| `--fsync` | `MUCKET_FSYNC` | `fsync` | `on` | Boolean; `off` skips fsyncs, for throwaway test runs |
| `--log-format` | `MUCKET_LOG_FORMAT` | `log_format` | `text` | `text` or `json` |
| `--socket-buffer` | `MUCKET_SOCKET_BUFFER` | `socket_buffer` | `262144` | `SO_RCVBUF` and `SO_SNDBUF` of API and website connections, in bytes: `0` or ≥ 65536 (whole number; the file also accepts a TOML integer); `0` leaves kernel autotuning on, smaller non-zero values are a startup error because the kernel would clamp them below one loopback segment; a value above `net.core.rmem_max` / `wmem_max` (212992 on stock kernels, below the default) is capped by the kernel and logged as a warning at startup |
| `--max-connections` | `MUCKET_MAX_CONNECTIONS` | `max_connections` | `auto` | Connections served at once on both listeners. `auto`: 1024, or less in a container with a memory limit — half the limit divided by the applied receive buffer (256 at 256 MiB with the default `socket_buffer`), never below 32. A whole number from 1 to 65536 (the file also accepts a TOML integer) sets it directly. The `listening` log line reports the budget (`max_connections`), where it came from (`max_connections_source`: `auto` or `setting`) and the memory limit read (`memory_limit`, bytes; absent when none) |
| `--account-id` | `MUCKET_ACCOUNT_ID` | `account_id` | `000000000000` | Account id in ARNs and owner ids; a data directory keeps working under another value. Exactly 12 digits, given as a string |
| `--trust-forwarded-proto` | `MUCKET_TRUST_FORWARDED_PROTO` | `trust_forwarded_proto` | `off` | Boolean; `on` makes `aws:SecureTransport` follow `X-Forwarded-Proto`; set it only behind a proxy that overwrites the header. `X-Forwarded-For` is never read: `aws:SourceIp` is always the TCP peer, so behind a reverse proxy it is the proxy's address |
| `--default-public-access-block` | `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK` | `default_public_access_block` | `on` | Block Public Access flags given to new buckets. Boolean; `on` sets all four, as on AWS; `off` sets none |
| `--bootstrap` | `MUCKET_BOOTSTRAP` | `bootstrap` | unset | TOML file declaring users, access keys, roles, policies and buckets to create at startup if they do not exist (see *Bootstrap file*). When set, the file must exist and be readable, or the server exits 2 |
| `--config` | `MUCKET_CONFIG` | | `/etc/mucket/mucket.toml` | Path of the TOML config file |
| | `RUST_LOG` | | `warn,mucket=info,mucket_s3=info,mucket_store=info,s3s=off` | Log filter; Mucket logs one `request` line per S3 request with its request id, method, path (no query string), status and duration (website requests add `listener=website`). The `s3s` targets stay at `info` or above whatever the filter says, unless `MUCKET_LOG_S3S_DEBUG=on` |
| `--log-s3s-debug` | `MUCKET_LOG_S3S_DEBUG` | `log_s3s_debug` | `off` | Boolean; `on` lets `RUST_LOG` enable `debug` and `trace` for the `s3s` targets, whose lines include the expected signature of a request that fails the signature check, so the log must then be protected like the data directory |

Before the first tagged release the schema may change between builds without a migration: a data directory written by a build with a different schema is refused at startup with the stale-schema message (`data directory <path> was created by a different (older or newer) pre-release build with another schema; …`) and must be moved aside or emptied, or served by the build that created it.

Each setting comes from its flag if given, otherwise its environment variable, otherwise the config file, otherwise the default (flag > env > file > default); `mucket --help` lists every flag. Flags take a value, `--fsync off` or `--fsync=off`, and a repeated flag takes its last value. A flag or environment variable that is empty counts as unset. Booleans accept `true`/`false`, `on`/`off` and `1`/`0` in every layer; the file also accepts TOML booleans and the integers `0`/`1`. The config file is the one named by `--config` or `MUCKET_CONFIG` (it must exist and be readable), or else `/etc/mucket/mucket.toml` if that file exists. An unknown key, a value of the wrong type or an invalid value in any layer is a startup error naming the setting as that layer spells it (`--api-addr`, `MUCKET_API_ADDR`, or the file and key), even when a higher layer overrides it. At startup Mucket logs one `configuration loaded` line with the config file it loaded and each setting's value and source (`flag`, `env`, `file` or `default`), and a warning for each flag that overrode a different environment value. Values are logged as given, credentials included, so keep that log as private as the keys.

```toml
root_access_key = "admin"
root_secret_key = "change-me"
data_dir = "/srv/mucket"
region = "eu-west-1"
fsync = true
```

**Socket buffers.** Kernel TCP buffers are charged to the container's memory limit and cannot be reclaimed. With autotuning, a connection's receive buffer grows to the host's `net.ipv4.tcp_rmem` maximum (32 MiB on the test host) whenever a client sends faster than the disk drains, which got a 256 MiB container OOM-killed by 16 concurrent large uploads ([docs/notes.md](docs/notes.md)). `socket_buffer` is set on both listening sockets, so every API and website connection inherits it and autotuning is off for them; Linux doubles the value for bookkeeping and caps it at `net.core.rmem_max` / `wmem_max`. Worst case is about connections × 2 × `socket_buffer` for receive plus the same for send. The connection budget (`max_connections`, both listeners together) bounds the receive side: by default it is half the container's memory limit (cgroup v2 `memory.max`, else cgroup v1 `memory.limit_in_bytes`) divided by the receive buffer the kernel applied, within 32 to 1024, so connections × applied receive buffer stays at or below half the limit (256 connections at 256 MiB with the default); send buffers are not counted. Without a readable limit (bare metal, or `max`), or with `socket_buffer = 0` (autotuning: no bound is possible, and a warning is logged when a limit exists), the budget is 1024. Trade-off: one connection's throughput is capped at roughly buffer / round-trip time, about 5 MiB/s for the 256 KiB default at 50 ms; the benchmarks ran over loopback, where that cap does not show. For clients on high-latency (WAN) links, raise the value or set `0` to give the memory budget back to autotuning. At startup the `listening` log line reports the requested value and the `so_rcvbuf` / `so_sndbuf` the kernel applied. Size it against the memory limit: at 256 MiB, 1 MiB did not survive 128 concurrent uploads (see *Sizing*).

The server speaks HTTP/1.1 only (no HTTP/2, including h2c) on both listeners; a connection that does not deliver complete request headers within 30 seconds, including an idle keep-alive connection, is closed, and at most `max_connections` connections are served at once (see *Socket buffers*). A connection beyond the budget is never refused: it waits in the kernel's accept queue (backlog 1024) until a served connection ends, so a client sees a slow connect or a slow first response, not an error; past the backlog the kernel drops further connection attempts and clients retry. A request whose body stops arriving for 30 seconds is answered `400 RequestTimeout` and its connection is closed; an upload that keeps sending, however slowly, is not limited. A response the client stops reading for 30 seconds ends its connection, so a stalled reader frees its slot. The API and website listeners share that one budget, so a flood of connections on one can starve the other; idle keep-alive connections count too, so a pooling client (an SDK keeps up to dozens per host) holds its slots for up to 30 seconds after its last request. Size it as: expected concurrent connections of all clients on both listeners, plus headroom; if that exceeds the auto value, raise the memory limit (the budget follows it) or set `MUCKET_MAX_CONNECTIONS` and accept that connections × 2 × `socket_buffer` may then exceed half the limit. A failure to bind either address is a startup error (exit code 1), and the `listening` log line is written once per listener.

`GET /-/health` answers `200 ok` (and `HEAD /-/health` a bodiless `200`) without authentication. `mucket healthcheck` resolves only `api_addr`, so it needs no root keys: from its own `--api-addr`, else the `--api-addr` of the running server found through `/proc` (exactly one other `mucket` process that is not a healthcheck; a relative `--config` of that server is resolved against its working directory), else `MUCKET_API_ADDR`, the config file (its own `--config`, else the server's) and the default. It sends `GET /-/health` to that port (on loopback when the listen address is `0.0.0.0` or `::`), and exits 0 on a `200` within 3 seconds, 1 otherwise, 2 on invalid configuration. A flag the server was started with therefore needs no repeating on the healthcheck. SIGTERM or SIGINT stops accepting connections on both listeners, drains in-flight requests (at most 30 seconds), checkpoints the metadata database and exits 0. A request is answered only after its write is committed, so after a clean stop, a SIGKILL or a crash (and, with `fsync` on, a power loss) a restarted server has every acknowledged object version, delete marker and versioning state, with the same version ids, and an interrupted write left either nothing or the complete new version. The same holds for users, access keys, inline policies, roles, bucket policies, Block Public Access settings, bucket CORS and website configurations and STS sessions (same names, ids, documents, tokens and expiries); the root credentials are never written to the data directory, and a data directory started under another `MUCKET_ACCOUNT_ID` keeps every entity and grant, with every ARN rendered under the new account id. Exit code 2 means invalid configuration (an invalid bootstrap file included); exit code 1 means a startup failure, such as a data directory that is in use by another process, not writable, or written by a newer version.

Example with the AWS CLI:

```bash
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=change-me AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://demo
aws --endpoint-url http://127.0.0.1:9000 s3 cp README.md s3://demo/readme
```

## Identities and policies

The root credentials come from the configuration (`--root-access-key` and `--root-secret-key`, `MUCKET_ROOT_ACCESS_KEY` and `MUCKET_ROOT_SECRET_KEY`, or the same keys in the config file) and are never stored. With them, `aws iam --endpoint-url http://127.0.0.1:9000` (signed for the region `MUCKET_REGION`) manages users, their access keys (at most two per user) and inline policies, and roles with a trust policy and inline policies; IAM is callable by the root credentials only. `aws sts get-session-token` gives a user temporary credentials with the user's permissions, `aws sts assume-role` gives a caller the role's permissions narrowed by an optional session `Policy`, and `aws sts get-caller-identity` answers every signed caller; the root credentials can call neither GetSessionToken nor AssumeRole. User and role names are unique ignoring case and are looked up ignoring case (`GetUser` of `Alice` finds `alice`), but answers, ARNs and policy matching use the stored spelling, and a policy principal must name the user or role with that spelling. A role can be assumed by a user or assumed-role session its trust policy names; when the trust policy names `*`, the account or a role instead, the caller's own policies must also allow `sts:AssumeRole` on the role. Temporary credentials need their `X-Amz-Security-Token` (header or presigned query parameter): a temporary access key sent without it, or with another session's token, is answered as an unknown key (`403 InvalidAccessKeyId`); and a presigned URL signed with them stops working when the session expires.

Policies support `Effect`, `Principal` / `NotPrincipal`, `Action` / `NotAction`, `Resource` / `NotResource` with the wildcards `*` and `?`, and `Condition` with the operators, keys and variable listed under `policy-reduced-language`; anything else, including an `s3:` action that matches no S3 action, is rejected when the policy is written, and every policy is returned in a canonical form (`policy-canonical-form`). Every request is decided by the caller's identity policies, its session policy and the bucket policy, with an explicit `Deny` in any of them winning over every `Allow`; root is allowed everything except what a bucket policy explicitly denies, and can always get, put and delete the bucket policy. A bucket-policy `Allow` naming a user, an assumed-role session or `*` grants on its own; one naming a role grants to the role's sessions within their session policy; one naming the account grants nothing by itself, the caller's identity policies must also allow. A `Deny` with `NotPrincipal` exempts only root (listed by the account ARN) and, through `*`, everyone: it never exempts an IAM user or an assumed-role session, even one it lists by its own ARN (AWS S3 denies an IAM user listed by its ARN, with or without the account ARN, and a role session listed by its session ARN with its role and account ARNs). DeleteObjects decides each entry on its own key (`s3:DeleteObject`, `s3:DeleteObjectVersion` with a `VersionId`) and reports denied entries as `AccessDenied` errors; a denial of an IAM user or role session names the caller's ARN, the action, the resource and the kind of policy that decided (`User: <arn> is not authorized to perform: <action> on resource: "<arn>" because no identity-based policy allows the <action> action`), other callers get `Access Denied`; a copy needs `s3:GetObject` (`s3:GetObjectVersion`) on the source under the source bucket's policy, plus `s3:GetObjectTagging` on the source and `s3:PutObjectTagging` on the destination when it copies a tagged source's tags (`s3:PutObjectTagging` also when it sets tags with `x-amz-tagging`). An unsigned request reaches a bucket only through a bucket-policy `Allow` naming the principal `*`, and never while `RestrictPublicBuckets` is on and that policy is public (see **Block Public Access** above). Even then an unsigned request cannot get, put or delete the bucket policy (`405 MethodNotAllowed`, as for any caller outside the bucket owner's account), cannot use the `response-*` overrides of GetObject and HeadObject (`400 InvalidRequest`), cannot start a multipart upload or call GetObjectAttributes (`403 AccessDenied`), and needs a `Content-Length` for PutObject (`501 NotImplemented` for a `Transfer-Encoding: chunked` body) and UploadPart (`411 MissingContentLength`); an unsigned DeleteObjects is answered `200` with each entry decided on its own. A missing key is answered `404 NoSuchKey` only to a caller allowed `s3:ListBucket` on the bucket, `403 AccessDenied` otherwise. `aws:SourceIp` is the TCP peer address and `X-Forwarded-For` is never trusted, so behind a reverse proxy every request has the proxy's address; `aws:SecureTransport` is `true` only with `MUCKET_TRUST_FORWARDED_PROTO=1` and an `X-Forwarded-Proto: https` header.

Aborting a multipart upload a second time answers `204`, as on AWS, for 7 days after the first abort (Mucket keeps the aborted upload id that long, purged hourly, or until the bucket is deleted); later, or for an id that was never issued, it answers `404 NoSuchUpload`.

XML and JSON request bodies are capped per operation before they are read: PutBucketPolicy 40,960 bytes (and 20,480 once the policy parses), PutBucketVersioning 1,024, PutBucketTagging 163,840 and DeleteObjects 2,048,000 for every caller (these three as on AWS), PutPublicAccessBlock and CreateBucket 4,096, PutObjectTagging 16,384, PutBucketCors and PutBucketEncryption 65,536, PutBucketWebsite 131,072 (`400 MaxMessageLengthExceeded`); an authorized PutBucketAcl or PutObjectAcl gets `400 AccessControlListNotSupported` whatever its size, as every ACL write does; these operations need a `Content-Length` (`411 MissingContentLength` without one), and CompleteMultipartUpload is bounded at 20 MiB. An IAM or STS request body is read before authentication, at most 40 KiB within 10 seconds; an anonymous DeleteObjects body is read before its entries are decided, at most 2,048,000 bytes within 10 seconds and 16 MiB across all of them at once (`503 SlowDown` beyond, unread).

Every limit on a slow or silent client is an idle or a pre-authentication bound, never a cap on a whole transfer, so a large upload or download over a slow link is served as long as it moves:

| Timeout | Value | Applies to |
|---|---|---|
| Request headers | 30 s | a new connection and the next request on a kept-alive one |
| Idle keep-alive | 30 s | a connection with no request in flight (the header timeout) |
| Request body idle | 30 s | no body byte arriving while the server waits for one, on every body it reads (PutObject, UploadPart, XML bodies, POST Object file); `400 RequestTimeout`, connection closed |
| Response write | 30 s | a pending response write during which the kernel's send queue to the client does not drain at all, both listeners; connection closed (on other systems than Linux: no write accepted, so a reader slower than about a third of the socket's send buffer per 30 s is cut off) |
| IAM/STS body | 10 s | the whole body (≤ 40 KiB), read before authentication; `408 RequestTimeout` |
| Anonymous DeleteObjects body | 10 s | the whole body (≤ 2,048,000 bytes), read before its entries are decided; `400 RequestTimeout`, connection closed. All such bodies in flight together may declare at most 16 MiB; one beyond that is answered `503 SlowDown` without being read |
| POST Object fields | 30 s | the fields before the file, read before authentication; `400 RequestTimeout` |
| Shutdown drain | 30 s | in-flight connections after SIGTERM; the timeouts above never extend it |

There is no total request time limit and no per-client connection limit.

**Security note.** Access-key secrets and the secrets of temporary credentials are stored unencrypted in `meta.sqlite` in the data directory, because SigV4 verification needs the secret itself; session tokens are stored only as SHA-256 hashes, and the per-data-dir key that masks version ids is in the same database (`secrets` table). Protect the data directory like a credentials file: Mucket creates `blobs/` and `tmp/` with mode 0700 and `meta.sqlite` (and its `-wal` and `-shm` files) with mode 0600, tightens them to those modes at every start, creates a missing data directory with mode 0700, and logs a warning at startup when an existing data directory is open to other users (it does not change that directory's mode or any ownership). A session stays valid until it expires, is answered `ExpiredToken` afterwards, and is forgotten 7 days after expiry (an hourly purge). A GetSessionToken session belongs to the user, not to the access key that minted it: deleting that key leaves the session valid until it expires, as on AWS; deleting the user ends it, and a `Deny` in the user's policies applies to it at once, so to cut a user's live sessions attach a `Deny` or delete the user (`aws:TokenIssueTime` is not supported). The s3s library's `debug` lines print request and response details, among them the expected signature of a request whose signature does not match (which lets a log reader confirm a guessed signature for that request); Mucket keeps them out of the log unless `MUCKET_LOG_S3S_DEBUG=on` is set, and then the log must be protected like the data directory. IAM and STS response bodies (which carry new secret keys and session tokens) are not printed even then.

## Bootstrap file

`MUCKET_BOOTSTRAP` names a TOML file of users (with access keys and inline policies), roles (with a trust policy and inline policies) and buckets (with versioning, Block Public Access, a bucket policy, CORS rules and a website configuration) that the server creates at startup when they do not exist. It runs after the data directory is opened and locked and before either listener serves a request, so nothing is answered until the declared state exists; the startup log line `bootstrap applied` gives the file's path and the number of entities created and already existing (never the file's content). Policies are JSON documents in TOML strings; a `'''` literal string takes a pasted document unchanged.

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

What create-if-absent means:

Deleting a declared user, role or bucket at runtime and restarting with the same file creates it again, as declared.

Changing or deleting a *part* of one (a key, a policy, the bucket policy, versioning) is permanent: bootstrap does not look inside an entity that exists.

To rotate a declared key: delete it through IAM and remove it from the file.

Rules:

- Every table rejects unknown keys.
- An unreadable, unparseable or invalid file stops the server with exit code 2 and a message naming the file and the entry (`mucket: … bootstrap file <path>: bucket "media" policy: <message>`, or the line and column of a syntax error); a TOML error never quotes the file's text.
- The whole file, including every principal a policy names, is validated before anything is written: an invalid file writes nothing. Each user, role and bucket is then created in one transaction with everything declared for it, so a crash or `SIGKILL` during bootstrap leaves every entity either complete or absent, and the next start with the same file finishes the job without duplicates. A store failure while applying exits 1.
- The file is at most 1 MiB (1,048,576 bytes).
- Policies go through the same parser as PutBucketPolicy and PutUserPolicy (and PutRolePolicy and the trust policy of CreateRole), CORS rules and website settings through the validators of PutBucketCors and PutBucketWebsite. A website has no routing rules.
- A declared user or role whose name already exists with another spelling, and a public bucket policy on a bucket with Block Public Access on, are errors (exit 2).
- Nothing about the file is stored: a data directory started with another file, or with none, keeps everything it has.

**Security note.** The file holds secret keys. Give it mode `0600`, owned by the server's user where possible; when a file that declares access keys is readable by group or others the server logs a warning (`bootstrap file contains secret keys and is readable by group or others`) and continues. Declared secrets are stored in `meta.sqlite` as IAM-created keys are (see *Identities and policies*).

## Browser-facing features

### CORS

A bucket's CORS rules are set with `aws s3api put-bucket-cors` (and read and removed with `get-bucket-cors` and `delete-bucket-cors`): at most 100 rules in a document of at most 64 KB, a rule `ID` of at most 255 characters, and at most one `*` in each `AllowedOrigin` and `AllowedHeader`. Who may manage them is decided by policy like any other bucket operation (`s3:PutBucketCORS`, `s3:GetBucketCORS`), for an unsigned caller too through a bucket policy naming `*` (unverified). A preflight `OPTIONS` request is answered from those rules before authentication and without reading a request body, with S3's observed answers when it cannot be granted: `400 BadRequest` without an `Origin`, `403 AccessForbidden` "CORSResponse: Bucket not found" for a missing bucket, "CORSResponse: CORS is not enabled for this bucket." for a bucket without a configuration (also when the stored one cannot be read), and "CORSResponse: This CORS request is not allowed. …" when no rule matches. A request with an `Origin` header that matches a rule (by origin, by `Access-Control-Request-Method` or else the request's method, and by `Access-Control-Request-Headers`) gets the rule's `Access-Control-*` headers and `Vary` on every response, errors and `304` included (unverified for errors); a request that matches no rule gets none, and the response is otherwise unchanged. Requests without `Origin` cost nothing: the configuration is read only when that header is present. The website listener applies the same rules to its `GET` and `HEAD` responses (error pages included) and answers `OPTIONS` there as a preflight for the bucket its `Host` names, with the same XML error bodies; whether S3's website endpoints do so is unverified.

### Browser uploads (POST Object)

A browser form (`multipart/form-data`) posted to a bucket URL on the API listener (`POST /<bucket>`, or `POST /` on a virtual-host name) uploads one object, as on S3. Mucket reads the form with its own streaming reader rather than the s3s library's, which would buffer a chunked form's file in memory and drop fields it does not know. A signed form (`policy`, `x-amz-algorithm`, `x-amz-credential`, `x-amz-date` and `x-amz-signature`, plus `x-amz-security-token` for temporary credentials; a token alone leaves the form anonymous) is verified against its policy (expiration, every condition, every field covered by a condition) and then authorized as `s3:PutObject` for the signing principal (plus `s3:PutObjectTagging` with a `tagging` field); an anonymous form needs a bucket policy allowing `s3:PutObject` to `*`. The checks run in this order: the fields before the file (at most 20,480 bytes of names and values and 28,672 body bytes in all, which must arrive within 30 s; over either, `400 MaxPostPreDataLengthExceeded`, or `400 MalformedPOSTRequest` when they hold no delimiter (a preamble) or a part before the file has a header other than `Content-Disposition` and `Content-Type`; nothing is authenticated yet), a field of a documented feature Mucket does not implement (`501`), the signature and the credential with its session token, the policy, the field values, the authorization, and then the file, streamed to disk like a PutObject body with the policy's `content-length-range` enforced while it flows. A policy condition on a field the form does not carry fails, and `${filename}` is replaced in the `key` field only. The object's `Content-Type` comes from the form's `Content-Type` field (the file part's own `Content-Type` is ignored; without the field the object is `binary/octet-stream`), and a field that would be stored as a header value that cannot be sent back in a response (a control character other than tab, a non-ASCII system header, a metadata name that is not a header name) is refused with `400 InvalidArgument`, and user metadata over 2 KB (the bytes of every `x-amz-meta-*` name without that prefix plus its value) with `400 MetadataTooLarge`, as on PutObject. A tab is a header-text character: the S3 API sends it back as stored, the website endpoint as a space. Fields after the file and `x-ignore-*` fields are ignored as on S3, and a field S3 does not document must be covered by the policy of a signed form and is then ignored. A form request that also carries an `Authorization` header or query-string authentication is refused, and one without `Content-Length` is answered `411 MissingContentLength` before its body is read. A `multipart/form-data` POST to an object URL is an S3 API request when its query names an object operation (for example `?uploads`, a CreateMultipartUpload of an object of that type), as on S3, and is otherwise answered `405` without reading it; POSTs with other `multipart/*` types are S3 API requests as usual.

### Static websites

A bucket becomes a website with `aws s3api put-bucket-website` and a bucket policy that lets everyone (`"Principal": "*"`) `s3:GetObject`; outside the container image, whose buckets start without Block Public Access, run `aws s3api delete-public-access-block` first. The website listener (`MUCKET_WEBSITE_ADDR`, port 9001) then serves it at `http://<bucket>.s3-website.localhost:9001/`: most systems resolve every `*.localhost` name to the loopback address, otherwise add the name to `/etc/hosts` or send the `Host` header yourself (`curl -H 'Host: <bucket>.s3-website.localhost' http://127.0.0.1:9001/`). The bucket is the `Host` without the `.<MUCKET_WEBSITE_DOMAIN>` suffix and port; any other `Host` is taken as the bucket name itself, and a `Host` that is not a host name (or more than one) gets `400 InvalidURI`. Every request is anonymous and authorized as `s3:GetObject` through the bucket policy, Block Public Access (`RestrictPublicBuckets`) and `Deny` statements included; credentials sent with it are ignored. A missing key is `404 NoSuchKey` to a caller the bucket policy allows anonymous `s3:GetObject` on that key (no `s3:ListBucket` needed, unlike the S3 API), and `403 AccessDenied` otherwise. A request is answered by the first of: `RedirectAllRequestsTo`; a routing rule whose condition is a key prefix only; the object, or the index document for `/` and every path ending in `/` (an object with an `x-amz-website-redirect-location` answers `301` to it); a `302` from `/dir` to `/dir/` when `dir/<index>` exists (with `x-amz-error-code: Found` and `x-amz-error-message: Resource Found` on `GET` and `HEAD`; a `GET` gets the HTML page "302 Moved Temporarily" with Code `Found` and Message `Resource Found`, a `HEAD` no body and no Content-Length); a routing rule for the `403` or `404` the lookup gave; the error document, served with that status; an HTML error page. A `HEAD` of either answers no body, Content-Type or Content-Length but `x-amz-error-code`, `x-amz-error-message` and, for a key, `x-amz-error-detail-key` headers, which a `GET` does not carry. Redirects to the same host use the request's `Host`; a routing rule's or `RedirectAllRequestsTo`'s `HostName` must be a host name (letters, digits, `-` and `_` in dot-separated labels, or a bracketed IPv6 address) with an optional port. A per-object redirect location starts with `/`, `http://` or `https://`, has only printable ASCII characters (a longer one than 2,048 bytes is `400 MetadataTooLarge`), and is checked when the object is written (PutObject, CreateMultipartUpload, CopyObject, POST). Keys longer than 1,024 bytes are refused with `400`, and a stored website configuration is validated again on every read: one that does not pass answers a `500` page (a stored CORS configuration that cannot be parsed is treated as absent). Only `GET`, `HEAD` and CORS `OPTIONS` are served (`405` otherwise), a request body is never read, and the query string is ignored. Nothing else is reachable there: no S3 API, no IAM or STS, no POST uploads, and no health endpoint (`/-/health` is an ordinary key). There is no TLS; the website and API listeners share one connection budget, so a flood of connections on one can starve the other.

**Security note.** The website listener and CORS preflight answer without authentication by design: publish port 9001 only when websites are wanted. The website listener is always on, so where it is not published (the bare binary on a shared host, for example) bind `MUCKET_WEBSITE_ADDR` to a loopback address such as `127.0.0.1:9001`. Website access is granted only by a bucket policy naming `*`, and `RestrictPublicBuckets` closes it. `success_action_redirect` and stored redirect locations send browsers wherever their author says, as on S3.

## Docker

The image is a statically linked (musl) `mucket` binary on `scratch`, running as uid/gid `10001:10001`, listening on port 9000 (API) and port 9001 (static websites), with its data in the `/data` volume. It is built with the Rust version of `rust-toolchain.toml`, from a `rust` build image pinned by digest. Publish port 9001 (`-p 9001:9001`) to serve static websites. Build it for the host platform and load it into the local daemon:

```bash
scripts/docker-build.sh            # tag mucket:dev; pass another tag as the first argument
```

The image ships `/etc/mucket/mucket.toml` with `data_dir = "/data"`, `api_addr = "0.0.0.0:9000"`, `website_addr = "0.0.0.0:9001"`, `region = "us-east-1"`, `fsync = "on"`, `log_format = "text"` and `default_public_access_block = "off"`, and no credentials: the container exits with `root_access_key must be set: pass --root-access-key, set MUCKET_ROOT_ACCESS_KEY or put root_access_key in the config file` until the root credentials are provided. `default_public_access_block = "off"` is the image's one relaxation of S3's defaults: new buckets are created without Block Public Access, so a public bucket policy works at once (the binary's default is `on`, as on AWS).

Run with credentials from the environment and a named volume:

```bash
docker run -d --name mucket --stop-timeout 35 -p 9000:9000 -p 9001:9001 -v mucket-data:/data \
  -e MUCKET_ROOT_ACCESS_KEY=admin -e MUCKET_ROOT_SECRET_KEY=change-me mucket:dev
```

Or with flags, which are the container's command (the entrypoint is `mucket`, the image has no `CMD`) and win over the environment and the file:

```bash
docker run -d --name mucket --stop-timeout 35 --read-only -p 9100:9100 -v mucket-data:/data mucket:dev \
  --root-access-key admin --root-secret-key change-me --api-addr 0.0.0.0:9100
```

The image's `HEALTHCHECK` finds the changed port from the server's flags, so the container still reports `healthy`.

Or with a config file mounted over the shipped one (it replaces it, so repeat the keys you need; it must be readable by uid 10001), or mounted elsewhere and named by `MUCKET_CONFIG` or `--config`:

```bash
docker run -d --name mucket --stop-timeout 35 -p 9000:9000 -p 9001:9001 -v mucket-data:/data \
  -v "$PWD/mucket.toml:/etc/mucket/mucket.toml:ro" mucket:dev
```

Flags and environment variables still override the mounted file. To bootstrap users and buckets, mount a bootstrap file (readable by uid 10001) and name it:

```bash
docker run -d --name mucket --stop-timeout 35 -p 9000:9000 -p 9001:9001 -v mucket-data:/data \
  -e MUCKET_ROOT_ACCESS_KEY=admin -e MUCKET_ROOT_SECRET_KEY=change-me \
  -v "$PWD/bootstrap.toml:/etc/mucket/bootstrap.toml:ro" -e MUCKET_BOOTSTRAP=/etc/mucket/bootstrap.toml mucket:dev
```

A fresh named volume inherits `/data`'s ownership by uid 10001; a bind-mounted host directory must be writable by uid 10001.

The image's `HEALTHCHECK` runs `mucket healthcheck`; `docker inspect --format '{{.State.Health.Status}}' mucket` reports `healthy` once the server answers. Its `--start-interval` (1-second probes while starting) needs Docker Engine 25 or newer.

The server drains in-flight requests for up to 30 seconds on SIGTERM, longer than Docker's default 10-second stop timeout, so give it `--stop-timeout 35` on `docker run` (or `docker stop --time 35`), or in Compose:

```yaml
services:
  mucket:
    image: mucket:dev
    stop_grace_period: 35s
```

Export the image to a tarball and import it elsewhere:

```bash
scripts/docker-export.sh           # writes dist/mucket-image.tar; args: [TAG] [OUT]
docker load -i dist/mucket-image.tar
```

`scripts/docker-smoke.sh [TAG]` runs the image against the smoke client in `conformance/examples/smoke.rs`: put/get/list/delete, data surviving a restart, new buckets without Block Public Access, a bootstrap file with a user and a public website bucket, applied once and skipped on restart, a second container reading the volume with credentials from a mounted config file, a read-only container configured only by flags (a non-default API port, healthy through the image's healthcheck), the no-credentials failure, and the uid. It removes every container and volume it creates, and stops within `MAX_MINUTES` (default 30).

`scripts/crash-test.sh [TAG]` SIGKILLs the image under concurrent load: for `CYCLES` (default 10) it runs the container on one named volume at `--memory 256m --cpus 1` with fsync on, drives it with `conformance/examples/crash_load.rs` (`WORKERS`, default 16, workers of puts of 0 B to 8 MiB, overwrites, deletes, copies and completed or aborted multipart uploads on an unversioned and a versioned bucket, each op journaled when started and when acknowledged) for a random 5-20 s, kills it, restarts it and verifies every acknowledged write is readable with its exact bytes, no object holds bytes no write sent, listings, HEAD and GET agree (sizes, ETags, version ids), every acknowledged version is listed, no upload whose completion or abort was acknowledged is listed again, and the remaining in-progress multipart uploads abort cleanly; what one verify saw becomes the baseline the next must still show. After the last cycle it restarts the server once more and checks the volume: SQLite `PRAGMA integrity_check` (run with Python in a throwaway `CHECK_IMAGE` container, default `python:3.12-slim-bookworm`, pulled if missing), an empty `tmp/`, no row referencing a missing or wrongly sized blob, and the orphan blob count (reported only, since GC keeps unreferenced blobs for an hour). It removes every container and volume it creates and stops within `MAX_MINUTES` (default 20, at most 30); a run the time box cuts short passes with the cycles it completed. `cargo test -p conformance --example crash_load` runs the unit tests of its journal checks.

### Sizing

Measured with `scripts/spec-probe.sh`; method, results and caveats in [docs/sizing.md](docs/sizing.md).

| Spec | Memory (no swap) | CPU |
| --- | --- | --- |
| Measured minimum (not for deployment) | 128 MiB | 0.25 |
| Recommended (average case); 256 MiB is the practical floor | 256 MiB | 1 |

Do not deploy below 256 MiB. Below 96 MiB a single large upload can get the container OOM-killed by its own dirty page cache ([docs/notes.md](docs/notes.md)). Kernel TCP buffers are charged to the container: while the disk is the bottleneck, each upload in flight holds about 2 × `socket_buffer` ([docs/notes.md](docs/notes.md)). At 256 MiB / 1 CPU every measured cell passed with the 256 KiB default and unchanged throughput, including the size-mix workload that autotuning got OOM-killed; 1 MiB was rejected because 128 concurrent 5 MB PUTs were OOM-killed with it. Keep uploads in flight × 2 × `socket_buffer` well below the limit; the default connection budget does that for the receive side (half the limit over the applied receive buffer, within 32 to 1024: 256 connections at 256 MiB). Keep `/data` on a volume; metadata costs about 280 bytes per object on top of the object bytes.

`mucket-bench` (`bench/`) is the load generator behind those numbers: `cargo run --release -p mucket-bench -- --help`.

### Performance

At 256 MiB / 1 CPU with fsync on, on an AWS EBS volume (network-attached: every write and fsync is a network round trip, so these ceilings are the volume's and differ on local NVMe), one client on the same host: 5 KB PUTs 235 req/s (fsync-bound; 1,587 req/s with `fsync = "off"`), 5 KB GETs 3,554 req/s (CPU-bound), 5 MB PUTs 117 MiB/s and 1 GB PUTs/GETs ~125–128 MiB/s (EBS throughput), 5 MB GETs from the page cache 1,262 MiB/s, all at 32 in flight (1 GB one at a time), with no errors. Writes reach that plateau from 0.5 CPU; GETs keep scaling with CPU. Method, all results, the spec ladder and known risks in [docs/benchmarks.md](docs/benchmarks.md); `scripts/bench.sh` re-runs them within a 30-minute time box. After Plan 2 (multipart, 64 KiB HTTP buffer cap; one run): the same within noise, except cached 5 MB GETs at 1,111 MiB/s (−12 %). A 1 GB multipart upload in 8 MiB parts runs at 125–140 MiB/s. Readiness check (2026-12-02, A/B against the Plan 2 image on a shared host): fsync- and EBS-bound cells unchanged; CPU-bound small-object requests slower, 5 KB GETs about 3,100 req/s (−20 %, p90 at 32 in flight 50 ms), cached 5 MB GETs at 8 in flight −6 % and 5 KB PUTs with fsync off about 1,530 req/s (−15 %); see [docs/benchmarks.md](docs/benchmarks.md).

## Testing

```bash
cargo test --workspace
```

The conformance suite in `conformance/` runs against an in-process Mucket by default. `conformance/tests/op_table.rs` sends one request per S3 operation and checks the answer against the operation table.

Each case in `conformance/cases.toml` lists the operations it covers, whether it has been verified against AWS, and, where Mucket intentionally differs from AWS, a deviation id and explanation; `conformance/design-deviations.toml` holds the differences that no test can show. Both feed the generated [DEVIATIONS.md](DEVIATIONS.md) (see *Status*).

Three client smoke scripts start a release build on free loopback ports with a temporary data directory and throwaway root credentials (no Docker), and remove both on exit: `scripts/boto3-smoke.sh` (boto3 1.44.13: CRC32-trailer uploads, multipart, list V1/V2, copy, presigned GET, versioning, stubbed reads, IAM and STS), `scripts/rclone-smoke.sh` (rclone 1.76.0 with ListObjects V2 and V1, plus a presigned link, a versioning toggle and a website + CORS check) and `scripts/aws-cli-smoke.sh [ENDPOINT]` (`aws` CLI v2; expected output in its header). All three are run by hand (owner-run); none is in CI.

`scripts/s3-tests.sh` runs Ceph s3-tests (`test_s3.py`, `test_headers.py`) against the image and compares the result with a tracked expected-failures list, every entry tagged with its reason ([docs/client-smoke.md](docs/client-smoke.md)); it runs in CI only on `workflow_dispatch`.

Running the suite against real AWS S3, IAM and STS (`CONFORMANCE_TARGET=aws`) needs a sandbox account, an IAM user with a scoped policy and a time box; the account requirements, the policy, the command (`scripts/aws-verify.sh`, owner-run), the cost and the cleanup tool for leaked test resources are in [docs/aws-verification.md](docs/aws-verification.md).

CI (GitHub Actions, Ubuntu) runs the nightly format check and, with the toolchain pinned in `rust-toolchain.toml`, clippy with `-D warnings`, the workspace build and tests, per-package isolated `cargo check`s plus a release build, and the Docker image build, smoke test and export (uploaded as a workflow artifact).

## Design

See the [design spec](docs/superpowers/specs/2026-11-27-mucket-design.md).

## Status

Which operations are implemented, stubbed or answered `501`, every known difference from AWS S3, and how many conformance cases have been verified against real S3 are in [DEVIATIONS.md](DEVIATIONS.md). That file is generated from the operation table and the conformance cases: regenerate it with `REGEN_DEVIATIONS=1 cargo test -p conformance --test coverage deviations_md_is_current` (or `cargo run -p conformance --example deviations`); `cargo test --workspace`, and so CI, fails when it is stale.

### IAM and STS

Query-protocol actions implemented (IAM by the root credentials only); every other IAM or STS action answers `501 NotImplemented` in the query error envelope:

- IAM: CreateAccessKey, CreateRole, CreateUser, DeleteAccessKey, DeleteRole, DeleteRolePolicy, DeleteUser, DeleteUserPolicy, GetRole, GetRolePolicy, GetUser, GetUserPolicy, ListAccessKeys, ListRolePolicies, ListRoles, ListUserPolicies, ListUsers, PutRolePolicy, PutUserPolicy
- STS: AssumeRole, GetCallerIdentity, GetSessionToken
