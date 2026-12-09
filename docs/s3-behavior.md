# S3, IAM and STS behavior

How Mucket behaves on the features where the details matter. Every known difference from AWS is listed in [DEVIATIONS.md](../DEVIATIONS.md).

## Versioning

A bucket is Unversioned until `PutBucketVersioning` sets it to Enabled or Suspended; once Enabled it can be Suspended but never returns to Unversioned.

- Version ids are 32 URL-safe characters (`[A-Za-z0-9._]`): random bytes plus the row's sequence number masked with a per-data-dir key, so they reveal nothing about write counts.
- Objects written while the bucket is Unversioned or Suspended have the version id `null`, and a Suspended write replaces the existing `null` version.
- A `DeleteObject` without a `versionId` in an Enabled or Suspended bucket adds a delete marker that hides the object; deleting the marker by its `versionId` promotes the next version, restoring the object only if that version contains data, and deleting any version by `versionId` removes it permanently.
- `ListObjectVersions` lists every version and delete marker, and `versionId` selects a version on GET, HEAD, DELETE, DeleteObjects, copy sources, tagging and GetObjectAttributes.

MFA delete, lifecycle expiration of noncurrent versions and object lock are not implemented, so noncurrent versions are kept until deleted by `versionId`, and emptying a versioned bucket for `DeleteBucket` means deleting every version and delete marker.

## Block Public Access

New buckets get all four Block Public Access flags (`BlockPublicAcls`, `IgnorePublicAcls`, `BlockPublicPolicy`, `RestrictPublicBuckets`) unless `default_public_access_block` is `off` (the container image sets it `off`). `PutPublicAccessBlock`, `GetPublicAccessBlock` and `DeletePublicAccessBlock` manage them per bucket, and a flag left out of a `PutPublicAccessBlock` document is stored as `false`.

- `BlockPublicPolicy` is enforced: `PutBucketPolicy` with a public policy answers `403 AccessDenied` while it is on, and turning it on keeps an existing public policy.
- `RestrictPublicBuckets` is enforced: while it is on and the bucket policy is public, the policy grants nothing to anonymous callers; callers of the account keep their access.
- The two ACL flags are stored only: every bucket has ACLs disabled (`BucketOwnerEnforced`), so every PutBucketAcl and PutObjectAcl answers `400 AccessControlListNotSupported`, and object writes accept only the owner-only canned ACLs `private`, `bucket-owner-read` and `bucket-owner-full-control`.

## Identities

The root credentials come from the configuration (`root_access_key` and `root_secret_key`) and are never stored. With them, `aws iam --endpoint-url http://127.0.0.1:9000` (signed for the configured region) manages users, their access keys (at most two per user) and inline policies, and roles with a trust policy and inline policies; IAM is callable by the root credentials only.

- `aws sts get-session-token` gives a user temporary credentials with the user's permissions, `aws sts assume-role` gives a caller the role's permissions narrowed by an optional session `Policy`, and `aws sts get-caller-identity` answers every signed caller; the root credentials can call neither GetSessionToken nor AssumeRole.
- User and role names are unique ignoring case and are looked up ignoring case (`GetUser` of `Alice` finds `alice`), but answers, ARNs and policy matching use the stored spelling, and a policy principal must name the user or role with that spelling.
- A role can be assumed by a user or assumed-role session its trust policy names; when the trust policy names `*`, the account or a role instead, the caller's own policies must also allow `sts:AssumeRole` on the role.
- Temporary credentials need their `X-Amz-Security-Token` (header or presigned query parameter): a temporary access key sent without it, or with another session's token, is answered as an unknown key (`403 InvalidAccessKeyId`); and a presigned URL signed with them stops working when the session expires.
- A session stays valid until it expires, is answered `ExpiredToken` afterwards, and is forgotten 7 days after expiry (an hourly purge). A GetSessionToken session belongs to the user, not to the access key that minted it: deleting that key leaves the session valid until it expires, as on AWS; deleting the user ends it, and a `Deny` in the user's policies applies to it at once, so to cut a user's live sessions attach a `Deny` or delete the user (`aws:TokenIssueTime` is not supported).

Implemented query-protocol actions; every other IAM or STS action answers `501 NotImplemented` in the query error envelope:

- IAM: CreateAccessKey, CreateRole, CreateUser, DeleteAccessKey, DeleteRole, DeleteRolePolicy, DeleteUser, DeleteUserPolicy, GetRole, GetRolePolicy, GetUser, GetUserPolicy, ListAccessKeys, ListRolePolicies, ListRoles, ListUserPolicies, ListUsers, PutRolePolicy, PutUserPolicy
- STS: AssumeRole, GetCallerIdentity, GetSessionToken

## Policies

Policies support `Effect`, `Principal` / `NotPrincipal`, `Action` / `NotAction`, `Resource` / `NotResource` with the wildcards `*` and `?`, and `Condition` with the operators, keys and variable listed under `policy-reduced-language` in DEVIATIONS.md; anything else, including an `s3:` action that matches no S3 action, is rejected when the policy is written, and every policy is returned in a canonical form (`policy-canonical-form`).

### Evaluation

Every request is decided by the caller's identity policies, its session policy and the bucket policy, with an explicit `Deny` in any of them winning over every `Allow`. Root is allowed everything except what a bucket policy explicitly denies, and can always get, put and delete the bucket policy.

- A bucket-policy `Allow` naming a user, an assumed-role session or `*` grants on its own; one naming a role grants to the role's sessions within their session policy; one naming the account grants nothing by itself, the caller's identity policies must also allow.
- A `Deny` with `NotPrincipal` exempts only root (listed by the account ARN) and, through `*`, everyone: it never exempts an IAM user or an assumed-role session, even one it lists by its own ARN (AWS S3 denies an IAM user listed by its ARN, with or without the account ARN, and a role session listed by its session ARN with its role and account ARNs).
- DeleteObjects decides each entry on its own key (`s3:DeleteObject`, `s3:DeleteObjectVersion` with a `VersionId`) and reports denied entries as `AccessDenied` errors.
- A copy needs `s3:GetObject` (`s3:GetObjectVersion`) on the source under the source bucket's policy, plus `s3:GetObjectTagging` on the source (`s3:GetObjectVersionTagging` for an explicit source version) and `s3:PutObjectTagging` on the destination when it copies a tagged source's tags (`s3:PutObjectTagging` also when it sets tags with `x-amz-tagging`).
- A missing key is answered `404 NoSuchKey` only to a caller allowed `s3:ListBucket` on the bucket, `403 AccessDenied` otherwise.
- A denial of an IAM user or role session names the caller's ARN, the action, the resource and the kind of policy that decided (`User: <arn> is not authorized to perform: <action> on resource: "<arn>" because no identity-based policy allows the <action> action`); other callers get `Access Denied`.
- `aws:SourceIp` is the TCP peer address and `X-Forwarded-For` is never trusted, so behind a reverse proxy every request has the proxy's address; `aws:SecureTransport` is `true` only with `trust_forwarded_proto` on and an `X-Forwarded-Proto: https` header.

### Anonymous requests

An unsigned request reaches a bucket only through a bucket-policy `Allow` naming the principal `*`, and never while `RestrictPublicBuckets` is on and that policy is public. Even then an unsigned request:

- cannot get, put or delete the bucket policy (`405 MethodNotAllowed`, as for any caller outside the bucket owner's account);
- cannot use the `response-*` overrides of GetObject and HeadObject (`400 InvalidRequest`);
- cannot start a multipart upload or call GetObjectAttributes (`403 AccessDenied`);
- needs a `Content-Length` for PutObject and UploadPart (`501 NotImplemented` for an ordinary `Transfer-Encoding: chunked` body on either operation).

An unsigned DeleteObjects is answered `200` with each entry decided on its own.

## Request limits

XML and JSON request bodies are capped per operation before they are read (`400 MaxMessageLengthExceeded`):

| Operation | Cap (bytes) |
|---|---|
| PutBucketPolicy | 40,960 (20,480 once the policy parses) |
| PutBucketVersioning | 1,024 (as on AWS) |
| PutBucketTagging | 163,840 (as on AWS) |
| DeleteObjects | 2,048,000 for every caller (as on AWS) |
| PutPublicAccessBlock, CreateBucket | 4,096 |
| PutObjectTagging | 16,384 |
| PutBucketCors, PutBucketEncryption | 65,536 |
| PutBucketWebsite | 131,072 |

For these operations, HTTP/1.1 without `Content-Length` or `Transfer-Encoding` counts as an empty body. Unknown-length bodies, such as transfer-chunked bodies, are refused with `411 MissingContentLength`. CompleteMultipartUpload is bounded at 20 MiB. An authorized PutBucketAcl or PutObjectAcl gets `400 AccessControlListNotSupported` whatever its size, as every ACL write does. An IAM or STS request body is read before authentication, at most 40 KiB within 10 seconds; an anonymous DeleteObjects body is read before its entries are decided, at most 2,048,000 bytes within 10 seconds and 16 MiB across all of them at once (`503 SlowDown` beyond, unread).

Aborting a multipart upload a second time answers `204`, as on AWS, for 7 days after the first abort (Mucket keeps the aborted upload id that long, purged hourly, or until the bucket is deleted); later, or for an id that was never issued, it answers `404 NoSuchUpload`.

## CORS

A bucket's CORS rules are set with `aws s3api put-bucket-cors` (and read and removed with `get-bucket-cors` and `delete-bucket-cors`): at most 100 rules in a document of at most 64 KB, a rule `ID` of at most 255 characters, and at most one `*` in each `AllowedOrigin` and `AllowedHeader`. Who may manage them is decided by policy like any other bucket operation (`s3:PutBucketCORS`, `s3:GetBucketCORS`), for an unsigned caller too through a bucket policy naming `*` (unverified).

A preflight `OPTIONS` request is answered from those rules before authentication and without reading a request body, with S3's observed answers when it cannot be granted:

- `400 BadRequest` without an `Origin`;
- `403 AccessForbidden` "CORSResponse: Bucket not found" for a missing bucket;
- "CORSResponse: CORS is not enabled for this bucket." for a bucket without a configuration (also when the stored one cannot be read);
- "CORSResponse: This CORS request is not allowed. …" when no rule matches.

A request with an `Origin` header that matches a rule (by origin, by `Access-Control-Request-Method` or else the request's method, and by `Access-Control-Request-Headers`) gets the rule's `Access-Control-*` headers and `Vary` on every response, errors and `304` included (unverified for errors); a request that matches no rule gets none, and the response is otherwise unchanged. Requests without `Origin` cost nothing: the configuration is read only when that header is present.

The website listener applies the same rules to its `GET` and `HEAD` responses (error pages included) and answers `OPTIONS` there as a preflight for the bucket its `Host` names, with the same XML error bodies; whether S3's website endpoints do so is unverified.

## Browser uploads (POST Object)

A browser form (`multipart/form-data`) posted to a bucket URL on the API listener (`POST /<bucket>`, or `POST /` on a virtual-host name) uploads one object, as on S3. Mucket reads the form with its own streaming reader rather than the s3s library's, which would buffer a chunked form's file in memory and drop fields it does not know.

A signed form (`policy`, `x-amz-algorithm`, `x-amz-credential`, `x-amz-date` and `x-amz-signature`, plus `x-amz-security-token` for temporary credentials; a token alone leaves the form anonymous) is verified against its policy (expiration, every condition, every field covered by a condition) and then authorized as `s3:PutObject` for the signing principal (plus `s3:PutObjectTagging` with a `tagging` field); an anonymous form needs a bucket policy allowing `s3:PutObject` to `*`.

The checks run in this order:

1. the fields before the file: at most 20,480 bytes of names and values and 28,672 body bytes in all, which must arrive within 30 s; over either, `400 MaxPostPreDataLengthExceeded`, or `400 MalformedPOSTRequest` when they hold no delimiter (a preamble) or a part before the file has a header other than `Content-Disposition` and `Content-Type`; nothing is authenticated yet;
2. a field of a documented feature Mucket does not implement (`501`);
3. the signature and the credential with its session token;
4. the policy;
5. the field values;
6. the authorization;
7. the file, streamed to disk like a PutObject body with the policy's `content-length-range` enforced while it flows.

Fields and headers:

- A policy condition on a field the form does not carry fails, and `${filename}` is replaced in the `key` field only.
- The object's `Content-Type` comes from the form's `Content-Type` field (the file part's own `Content-Type` is ignored; without the field the object is `binary/octet-stream`).
- A field that would be stored as a header value that cannot be sent back in a response (a control character other than tab, a non-ASCII system header, a metadata name that is not a header name) is refused with `400 InvalidArgument`, and user metadata over 2 KB (the bytes of every `x-amz-meta-*` name without that prefix plus its value) with `400 MetadataTooLarge`, as on PutObject. A tab is a header-text character: the S3 API sends it back as stored, the website endpoint as a space.
- Fields after the file and `x-ignore-*` fields are ignored as on S3, and a field S3 does not document must be covered by the policy of a signed form and is then ignored.

A form request that also carries an `Authorization` header or query-string authentication is refused, and one without `Content-Length` is answered `411 MissingContentLength` before its body is read. A `multipart/form-data` POST to an object URL is an S3 API request when its query names an object operation (for example `?uploads`, a CreateMultipartUpload of an object of that type), as on S3, and is otherwise answered `405` without reading it; POSTs with other `multipart/*` types are S3 API requests as usual.

## Static websites

A bucket becomes a website with `aws s3api put-bucket-website` and a bucket policy that lets everyone (`"Principal": "*"`) `s3:GetObject`; outside the container image, whose buckets start without Block Public Access, run `aws s3api delete-public-access-block` first. The website listener (`website_addr`, port 9001) then serves it at `http://<bucket>.s3-website.localhost:9001/`: most systems resolve every `*.localhost` name to the loopback address, otherwise add the name to `/etc/hosts` or send the `Host` header yourself (`curl -H 'Host: <bucket>.s3-website.localhost' http://127.0.0.1:9001/`).

### Requests

- The bucket is the `Host` without the `.<website_domain>` suffix and port; any other `Host` is taken as the bucket name itself, and a `Host` that is not a host name (or more than one) gets `400 InvalidURI`.
- Credentials sent to the website listener are ignored. Object lookups are authorized as anonymous `s3:GetObject` through the bucket policy, including Block Public Access (`RestrictPublicBuckets`) and `Deny` statements. Redirect-all and prefix-only redirects can run before that check; error rules can redirect lookup failures.
- A missing key is `404 NoSuchKey` to a caller the bucket policy allows anonymous `s3:GetObject` on that key (no `s3:ListBucket` needed, unlike the S3 API), and `403 AccessDenied` otherwise.
- Only `GET`, `HEAD` and CORS `OPTIONS` are served (`405` otherwise), a request body is never read, and the query string is ignored. Keys longer than 1,024 bytes are refused with `400`.
- Nothing else is reachable there: no S3 API, no IAM or STS, no POST uploads, and no health endpoint (`/-/health` is an ordinary key). There is no TLS; the website and API listeners share one connection budget, so a flood of connections on one can starve the other.

### Resolution order

A request is answered by the first of:

1. `RedirectAllRequestsTo`;
2. a routing rule whose condition is a key prefix only;
3. the object, or the index document for `/` and every path ending in `/` (an object with an `x-amz-website-redirect-location` answers `301` to it);
4. a `302` from `/dir` to `/dir/` when `dir/<index>` exists (with `x-amz-error-code: Found` and `x-amz-error-message: Resource Found` on `GET` and `HEAD`; a `GET` gets the HTML page "302 Moved Temporarily" with Code `Found` and Message `Resource Found`, a `HEAD` no body and no Content-Length);
5. a routing rule for the `403` or `404` the lookup gave;
6. the error document, served with that status;
7. an HTML error page.

A `HEAD` that ends in the error document or the HTML error page (steps 6 and 7) answers no body, Content-Type or Content-Length but `x-amz-error-code`, `x-amz-error-message` and, for a key, `x-amz-error-detail-key` headers, which a `GET` does not carry.

### Redirects and validation

- Redirects to the same host use the request's `Host`; a routing rule's or `RedirectAllRequestsTo`'s `HostName` must be a host name (letters, digits, `-` and `_` in dot-separated labels, or a bracketed IPv6 address) with an optional port.
- A per-object redirect location starts with `/`, `http://` or `https://`, has only printable ASCII characters (a longer one than 2,048 bytes is `400 MetadataTooLarge`), and is checked when the object is written (PutObject, CreateMultipartUpload, CopyObject, POST).
- A stored website configuration is validated again on every read: one that does not pass answers a `500` page (a stored CORS configuration that cannot be parsed is treated as absent).

## Security notes

**Stored secrets.** Access-key secrets and the secrets of temporary credentials are stored unencrypted in `meta.sqlite` in the data directory, because SigV4 verification needs the secret itself; session tokens are stored only as SHA-256 hashes, and the per-data-dir key that masks version ids is in the same database (`secrets` table). Protect the data directory like a credentials file: Mucket creates `blobs/` and `tmp/` with mode 0700 and `meta.sqlite` (and its `-wal` and `-shm` files) with mode 0600, tightens them to those modes at every start, creates a missing data directory with mode 0700, and logs a warning at startup when an existing data directory is open to other users (it does not change that directory's mode or any ownership).

**Logs.** The s3s library's `debug` lines print request and response details, among them the expected signature of a request whose signature does not match (which lets a log reader confirm a guessed signature for that request); Mucket keeps them out of the log unless `log_s3s_debug` is on, and then the log must be protected like the data directory. IAM and STS response bodies (which carry new secret keys and session tokens) are not printed even then.

**Unauthenticated listeners.** The website listener and CORS preflight answer without authentication by design: publish port 9001 only when websites are wanted. The website listener is always on, so where it is not published (the bare binary on a shared host, for example) bind `website_addr` to a loopback address such as `127.0.0.1:9001`. Website object reads need a bucket policy naming `*`; `RestrictPublicBuckets` blocks anonymous grants from a public policy. Configured redirects can still answer without an object grant. `success_action_redirect` and stored redirect locations send browsers wherever their author says, as on S3.
