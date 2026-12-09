# Bootstrap file

`MUCKET_BOOTSTRAP` (or `--bootstrap`, or `bootstrap` in the config file) names a TOML file of users (with access keys and inline policies), roles (with a trust policy and inline policies) and buckets (with versioning, Block Public Access, a bucket policy, CORS rules and a website configuration) that the server creates at startup when they do not exist.

It runs after the data directory is opened and locked and before either listener serves a request, so nothing is answered until the declared state exists. The startup log line `bootstrap applied` gives the file's path and the number of entities created and already existing (never the file's content). Policies are JSON documents in TOML strings; a `'''` literal string takes a pasted document unchanged.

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
index_document = "index.html"
error_document = "404.html"                           # optional
```

For a redirect-only website, replace both document settings with `redirect_all_requests_to = { host_name = "example.com", protocol = "https" }`.

## Create if absent

- Deleting a declared user, role or bucket at runtime and restarting with the same file creates it again, as declared.
- Changing or deleting a *part* of one (a key, a policy, the bucket policy, versioning) is permanent: bootstrap does not look inside an entity that exists.
- To rotate a declared key: delete it through IAM and remove it from the file.
- Nothing about the file is stored: a data directory started with another file, or with none, keeps everything it has.

## Rules

- Every table rejects unknown keys.
- The file is at most 1 MiB (1,048,576 bytes).
- Policies go through the same parser as PutBucketPolicy and PutUserPolicy (and PutRolePolicy and the trust policy of CreateRole), CORS rules and website settings through the validators of PutBucketCors and PutBucketWebsite. A website has no routing rules.
- A declared user or role whose name already exists with another spelling, and a public bucket policy on a bucket with Block Public Access on, are errors (exit 2).
- An unreadable, unparseable or invalid file stops the server with exit code 2 and a message naming the file and the entry (`mucket: … bootstrap file <path>: bucket "media" policy: <message>`, or the line and column of a syntax error); a TOML error never quotes the file's text.
- The whole file, including every principal a policy names, is validated before anything is written: this includes declarations that would otherwise be skipped because the entity already exists. An invalid file writes nothing. Each user, role and bucket is then created in one transaction with everything declared for it, so a crash or `SIGKILL` during bootstrap leaves every entity either complete or absent, and the next start with the same file finishes the job without duplicates. A store failure while applying exits 1.

## Security

The file holds secret keys. Give it mode `0600`, owned by the server's user where possible; when a file that declares access keys is readable by group or others the server logs a warning (`bootstrap file contains secret keys and is readable by group or others`) and continues. Declared secrets are stored in `meta.sqlite` as IAM-created keys are (see [Security notes](s3-behavior.md#security-notes)).
