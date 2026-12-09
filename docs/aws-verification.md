# AWS verification runbook

## 1. What this is

The conformance suite in `conformance/` runs unchanged against in-process Mucket and against real AWS S3, IAM and STS (spec §12). Every expectation in it was written from AWS documentation, recorded third-party observations or prior knowledge: no case is trusted before it has passed here. Plan 6 delivered this runbook, `scripts/aws-verify.sh` and the `aws_sweep` cleanup tool without making a single AWS call. The cases of `conformance/cases.toml` verified on AWS are recorded per run in `conformance/aws-runs/` (first: 2026-11-30, `2026-11-30-run2.toml`); the rest are pending. `DEVIATIONS.md` ("Verification status") has the current counts.

## 2. Account

Use a sandbox account that holds nothing else of value. Two hard requirements; without them the cases named stay unverified:

- **(a) Long-term access keys of an IAM *user*,** named outside the suite's `mucket-u-*` shape (e.g. `mucket-verifier`): the runner may edit `mucket-u-*` users' policies, its own included if its name matched. `GetSessionToken` must be called with an IAM user's long-term credentials; it cannot be called with a role session or an SSO session, and temporary credentials can call no STS API but `AssumeRole` and `GetCallerIdentity` (AWS behaviour research 27). With a role or SSO session, the session cases of `sts.rs` (and `post_with_temporary_credentials` in `post_object.rs`) cannot pass and stay unverified.
- **(b) Account-level Block Public Access with `BlockPublicPolicy` and `RestrictPublicBuckets` off (or absent).** The suite turns Block Public Access off per test bucket, which the account-level setting overrides. With either flag on, `anonymous.rs`, `website.rs` and the public-policy cases of `bucket_policy.rs` and `post_object.rs` cannot pass. An organization SCP that denies `s3:PutBucketPublicAccessBlock` or `s3:PutBucketPolicy` has the same effect.

## 3. Permissions

The complete identity policy of the IAM user that runs the suite. It reaches only resources whose names have the suite's shapes (`mucket-` buckets, `mucket-u-` users, `mucket-r-` roles), plus the account-wide listings and STS calls that cannot be scoped. It allows `iam:CreateUser`, `iam:CreateRole`, `iam:PutUserPolicy` and `iam:PutRolePolicy` only on principals whose permissions boundary is `mucket-boundary` (for the `Put*Policy` actions AWS checks `iam:PermissionsBoundary` against the target's current boundary), and denies removing or replacing a boundary: without that, the runner could create a user, or take over an unbounded `mucket-u-*`/`mucket-r-*` principal someone else made, give it an arbitrary inline policy and escalate. `iam:CreateAccessKey` has no `iam:PermissionsBoundary` condition key, and `sts:AssumeRole` has none either, so both stay unconditioned: `scripts/aws-verify.sh` refuses to start while a user or role whose ARN matches `user/mucket-u-*` or `role/mucket-r-*` (the `*` also matches a path) lacks the boundary, or while any user or role under a path starting `/mucket-` exists (the suite never creates pathed principals), since a key for such a user, or a session of such a role, carries whatever it already holds. A principal created between that pre-flight and the run is not checked; this is acceptable in a sandbox account dedicated to the run. A test role that trusts a principal outside the account gives that principal at most the boundary: access to `mucket-*` buckets (data exposure), not escalation. The runner's own name must not match `mucket-u-*` (use e.g. `mucket-verifier`), or it could rewrite its own policy. `IpFormBucketName` lets `buckets::invalid_names` reach S3's name validation for `192.0.2.157`, a TEST-NET-1 address (AWS authorizes before it rejects an IP-form name, so without it the answer is 403 AccessDenied; and it checks the global namespace before the IP-form rule, so a taken name such as `192.168.0.1` answers 409 BucketAlreadyExists, as run 3 saw). S3 is expected to refuse to create that bucket (unobserved: no run has passed `invalid_names` yet); should it create it, the test tracks it and deletes it at once, which `s3:DeleteBucket` on exactly that ARN allows (a bucket left behind is listed by the run's failure; delete it with an administrator's credentials):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TestBuckets",
      "Effect": "Allow",
      "Action": "s3:*",
      "Resource": ["arn:aws:s3:::mucket-*", "arn:aws:s3:::mucket-*/*"]
    },
    {
      "Sid": "ListBuckets",
      "Effect": "Allow",
      "Action": "s3:ListAllMyBuckets",
      "Resource": "*"
    },
    {
      "Sid": "IpFormBucketName",
      "Effect": "Allow",
      "Action": ["s3:CreateBucket", "s3:DeleteBucket"],
      "Resource": "arn:aws:s3:::192.0.2.157"
    },
    {
      "Sid": "TestUsersAndRoles",
      "Effect": "Allow",
      "Action": [
        "iam:GetUser",
        "iam:DeleteUser",
        "iam:ListUsers",
        "iam:DeleteAccessKey",
        "iam:ListAccessKeys",
        "iam:GetUserPolicy",
        "iam:DeleteUserPolicy",
        "iam:ListUserPolicies",
        "iam:GetRole",
        "iam:DeleteRole",
        "iam:ListRoles",
        "iam:GetRolePolicy",
        "iam:DeleteRolePolicy",
        "iam:ListRolePolicies"
      ],
      "Resource": ["arn:aws:iam::*:user/mucket-u-*", "arn:aws:iam::*:role/mucket-r-*"]
    },
    {
      "Sid": "WriteBoundedUsersAndRoles",
      "Effect": "Allow",
      "Action": ["iam:CreateUser", "iam:CreateRole", "iam:PutUserPolicy", "iam:PutRolePolicy"],
      "Resource": ["arn:aws:iam::*:user/mucket-u-*", "arn:aws:iam::*:role/mucket-r-*"],
      "Condition": {
        "StringEquals": {"iam:PermissionsBoundary": "arn:aws:iam::<ACCOUNT>:policy/mucket-boundary"}
      }
    },
    {
      "Sid": "KeepBoundaries",
      "Effect": "Deny",
      "Action": [
        "iam:DeleteUserPermissionsBoundary",
        "iam:DeleteRolePermissionsBoundary",
        "iam:PutUserPermissionsBoundary",
        "iam:PutRolePermissionsBoundary"
      ],
      "Resource": "*"
    },
    {
      "Sid": "TestUserKeys",
      "Effect": "Allow",
      "Action": "iam:CreateAccessKey",
      "Resource": "arn:aws:iam::*:user/mucket-u-*"
    },
    {
      "Sid": "AccountWide",
      "Effect": "Allow",
      "Action": ["iam:ListUsers", "iam:ListRoles", "sts:GetCallerIdentity", "sts:GetSessionToken"],
      "Resource": "*"
    },
    {
      "Sid": "AssumeTestRoles",
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "arn:aws:iam::*:role/mucket-r-*"
    }
  ]
}
```

Create the customer managed policy `mucket-boundary` below, and set `CONFORMANCE_IAM_BOUNDARY` to its ARN (section 4): the suite then attaches it to every user and role it creates. A boundary caps what the tests' inline policies can grant, so a created user or role never reaches past the suite's buckets and roles:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TestBuckets",
      "Effect": "Allow",
      "Action": "s3:*",
      "Resource": ["arn:aws:s3:::mucket-*", "arn:aws:s3:::mucket-*/*"]
    },
    {
      "Sid": "ListBuckets",
      "Effect": "Allow",
      "Action": "s3:ListAllMyBuckets",
      "Resource": "*"
    },
    {
      "Sid": "AssumeTestRoles",
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "arn:aws:iam::*:role/mucket-r-*"
    },
    {
      "Sid": "Sts",
      "Effect": "Allow",
      "Action": ["sts:GetCallerIdentity", "sts:GetSessionToken"],
      "Resource": "*"
    }
  ]
}
```

The users and roles the suite creates get their own inline policies from the tests; they never need more than the runner has. S3-only credentials (spec §12) leave the IAM, STS, website and anonymous cases unverified: `iam.rs`, `sts.rs`, `authz.rs`, `authorization_matrix.rs` and every other case that calls `fresh_user` or `fresh_role` fail at their first IAM call, and without `s3:PutBucketPublicAccessBlock` / `s3:DeleteBucketPublicAccessBlock` on the test buckets `anonymous.rs`, `website.rs` and the public-policy cases cannot pass.

## 4. Environment

| Variable | Value |
|---|---|
| `CONFORMANCE_TARGET` | `aws` (required; `mucket` or unset runs the in-process server) |
| `AWS_REGION` | required. Recommended `us-east-1`: the suite's location and website-host expectations were written for it; any region works |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, or `AWS_PROFILE` | the IAM user's long-term keys (section 2 a); no `AWS_SESSION_TOKEN` |
| `CONFORMANCE_SLOW` | `1` adds the expiry cases (`expire_session` waits until the session answers `ExpiredToken`: one 15-minute sleep). Run it as a second invocation so the 30-minute box holds |
| `CONFORMANCE_IAM_BOUNDARY` | required with the section 3 policy: ARN of the `mucket-boundary` managed policy (`arn:aws:iam::<ACCOUNT>:policy/mucket-boundary`), attached as the permissions boundary of every user and role the suite creates. Ignored on Mucket. `scripts/aws-verify.sh` refuses to start without it unless `CONFORMANCE_ALLOW_NO_BOUNDARY` is `1` |
| `CONFORMANCE_ALLOW_NO_BOUNDARY` | `1` lets `scripts/aws-verify.sh` start without `CONFORMANCE_IAM_BOUNDARY` (no pre-flight; under the section 3 policy every user and role creation then fails with `AccessDenied`) |
| `CONFORMANCE_WEBSITE_SUFFIX` | overrides the website endpoint suffix (default derived from the region: `s3-website-<region>.amazonaws.com` or `s3-website.<region>.amazonaws.com`) |
| `MAX_MINUTES` | time box of `scripts/aws-verify.sh` (default `30`) |
| `CONFORMANCE_DEADLINE` | set by `scripts/aws-verify.sh`, not by hand: unix time in seconds after which no test starts, no bucket, user or role is created and every AWS wait of the harness gives up (section 5). Unset, nothing is stopped and the waits keep their own timeouts |

## 5. Run

```bash
CONFORMANCE_TARGET=aws AWS_REGION=us-east-1 scripts/aws-verify.sh --i-accept-the-cost
```

The script refuses to start without `CONFORMANCE_TARGET=aws`, `AWS_REGION` and `--i-accept-the-cost` as its first argument, prints the account id the harness will use, builds the test binaries, then runs `cargo test -p conformance --no-fail-fast --test <binary> -- --test-threads 4` (8 for `authz`, whose tests mostly wait for IAM propagation; its IAM calls go through the SDK's throttling retry or the raw client's) under a 30-minute box (`MAX_MINUTES`), in two lanes that both start with the box:

- the main lane, one binary at a time in value order: `objects get_semantics list_v2 list_v1 multipart multipart_checksums copy checksums conditional_writes tagging versioning list_versions delete_objects attributes storage_class buckets auth sts iam stubs expected_owner body_caps bucket_policy public_access_block redirect_location op_table coverage anonymous acl_writes post_object authz`, then any other file under `conformance/tests/` alphabetically, and `authorization_matrix` (one case, about 630 s) last, so the box cuts the least valuable last;
- lane B, one binary at a time: `website cors encryption website_config`. Each spends most of its time waiting for S3 to serve a replaced bucket configuration (about 200 s per replace, observed in runs 4 and 5) and creates at most two IAM users, so running it next to the main lane adds no IAM throttling. The IAM-heavy binaries (`iam`, `sts`, `authz`, `authorization_matrix`) stay in the main lane.

Each binary writes `dist/aws-verify/<UTC>.<binary>.log`; the main lane also writes to the terminal, lane B only its start and end lines. Every `=== <binary>` line carries the UTC time, the lane and the seconds left. When both lanes are done, the per-binary logs are appended to `dist/aws-verify/<UTC>.log` (after the build output) in lane order, so the summary never sees two binaries' output interleaved. Lane B is never killed, since that would stop its tests without cleanup: it is bounded by its own `timeout` and `CONFORMANCE_DEADLINE`, and a script that exits early waits for it. A lane B that exits nonzero before recording its end makes the run end with `INCOMPLETE: lane B exited <n> before it finished` and a nonzero exit. Afterwards it prints the passed, failed and not-run cases, the cases whose test, or a helper of the same file it calls, mentions `is_aws` or `expire_session` (section 8), and an `aws_sweep` dry run with `--min-age 0s` (section 7).

The box is enforced so that a test cut by it still cleans up. The script exports `CONFORMANCE_DEADLINE`, the end of the box minus a 90-second cleanup margin (`CLEANUP_MARGIN` in the script, `BOX_MARGIN` in `conformance/src/lib.rs`), in unix seconds. Past it the harness panics with `AWS run deadline reached`:

- when a test starts (`case`), so that libtest's queued tests create nothing;
- before it creates a bucket, user or role (every create path, and `track_bucket` / `track_user` / `track_role`; the resource is recorded first, so Drop deletes it if it exists);
- in every AWS wait (`settle`, `settle_change` and the `eventually` and `until` helpers built on them, `await_key`, the `create_role` retry, the `put_public_policy` retry, the raw IAM and STS throttling retry, `expire_session`), whose sleeps are also cut at the deadline.

The test unwinds, its `Target` is dropped and deletes what the test created (section 7) before `timeout` kills the binary at the end of the box (a killed binary runs no cleanup). Every AWS request is bounded too: 60 seconds per SDK operation attempt and per raw request, so a hung request ends within the margin. Drop waits for its cleanup at most until 5 seconds before the end of the box (`KILL_SLACK`), so its "not done … left behind" line is printed before the kill. What remains: a test that keeps running past the deadline without a wait or a creation (its requests are at most 60 s each, but it is not stopped), a cleanup slower than the margin, or a retried SDK operation whose attempts add up to more than the margin; each of these can still be killed with resources left. A binary is started only when at least its minimum is left: the 90-second cleanup margin plus its own need, 400 s for `website` (its waits after DeleteBucketPolicy run up to 5 minutes) and 60 s for the others (`min_seconds` in the script: 490 s and 150 s). Both lanes apply the same rule and the same deadline, and a lane in which the box ended reports it (`INCOMPLETE: the 30-minute box ended in <binary>`, one name per lane). A binary not started is listed under `binaries not started`, and its cases under `not run`; a test stopped by the deadline is listed under `not run (AWS run deadline reached)`, not as failed. Either makes the run end with an `INCOMPLETE:` line and a nonzero exit. Mucket runs never set the variable and are unaffected.

The script also counts the `AWS-FLAKE:` lines: a test that retried an AWS transient says so on stderr (a raw IAM `GetUser` or a `ListRoles` page answered `SignatureDoesNotMatch` and retried). The raw IAM/STS client prints AWS's `SignatureDoesNotMatch` details next to its own canonical request for any request answered so, except one built to fail its signature check (`RawRequest::expect_signature_mismatch`: a tampered body, a wrong secret).

At the end the script also prints every `AWS-PROBE:` line of the log: an answer a test records on stderr without asserting it (for instance whether a `s3:VersionId`-conditioned Deny applies to a copy source), to be settled in the next triage.

Arguments after `--i-accept-the-cost` are passed to libtest. Use `--exact <case>` to target cases. The verifier requires plain pretty output with capture; `-q` / `--quiet`, non-pretty `--format`, `--color always`, `--report-time`, and `--no-capture` / `--nocapture` are rejected before AWS preflight. Leave `RUST_TEST_NOCAPTURE` unset or set it to `0`.

A run cut by the box says `INCOMPLETE`. For a full run or a run with only `--exact --skip <case>` filtering, the script prints a continuation command with the skip list beside the log. It carries forward prior exact exclusions and adds passes only from binaries with validated logs and exit statuses. Logs from rejected, timed-out, or logging-error binaries remain available for diagnosis, but their results do not count. Targeted runs and substring exclusions do not get a continuation command; rerun with the original filters to avoid widening the billed run.

The expiry cases run in their own invocation with `CONFORMANCE_SLOW=1`, for example `CONFORMANCE_SLOW=1 CONFORMANCE_TARGET=aws AWS_REGION=us-east-1 cargo test -p conformance --test sts --test post_object -- --exact expired_session_is_refused_everywhere presigned_url_dies_with_session post_with_temporary_credentials`.

## 6. Cost

An estimate, with its arithmetic:

- Requests: 512 cases (`DEVIATIONS.md`, "Conformance cases") × about 30 requests ≈ 15,360 ≈ 1.5 × 10⁴ requests; at 0.005 USD per 1,000 PUT-class requests (the expensive class, so an upper bound) ≈ 0.08 USD.
- Storage: the largest case writes tens of MiB for minutes: < 0.01 USD.
- Transfer out: < 1 GiB: < 0.10 USD.
- IAM and STS: free.

Expected total: under 1 USD per full run. The only open-ended cost is leaked buckets (section 7).

## 7. Cleanup

Every test destroys its bucket, users and roles before asserting. Besides, the harness records every bucket, user and role a test creates (`fresh_bucket`, `create_user`, `fresh_user`, `fresh_role`, `create_role`, and `track_bucket` / `track_user` / `track_role` for those a test creates by name) until a `destroy_*` call deletes it; dropping the test's `Target`, which a panic does too, deletes whatever is left, on a thread of its own, within 5 minutes. Only a killed process (the box's timeout, in the cases section 5 lists) or a failed deletion leaks. The sweeper lists and removes what was leaked:

```bash
CONFORMANCE_TARGET=aws AWS_REGION=us-east-1 cargo run -p conformance --example aws_sweep              # dry run
CONFORMANCE_TARGET=aws AWS_REGION=us-east-1 cargo run -p conformance --example aws_sweep -- --delete
```

It touches only names of the exact shapes `mucket-` + 20 lowercase hex digits (optionally followed by `-` and one digit 1–9: `list_buckets_prefix_and_pagination` shares one random name as the prefix of three buckets), `mucket-u-` + 12 and `mucket-r-` + 12 (optionally followed by exactly 43 `x`: the 64-character role of `iam::create_role_limits`) that are older than one hour (`--min-age`, default `1h`), so a running suite is never swept. A dry run also lists the younger ones as `young (skipped): …` and ends with `dry run: <n> resources would be deleted; <m> younger than --min-age skipped`. `scripts/aws-verify.sh` ends with a dry run with `--min-age 0s`: the run is over by then, so everything it lists leaked. Deleting goes through the harness's own `destroy_bucket`, `destroy_role` and `destroy_user` (uploads, then objects and versions through DeleteObjects, whose XML body carries a key with a dot segment such as `../x` that no DeleteObject path can name; policies and access keys first). Each deletion runs on its own: one that fails is printed as `not deleted: …`, the others still run, and the sweep ends with `deleted <n> resources; <m> not deleted` and a nonzero exit when `<m>` is not 0.

The sweeper lists buckets in every region (ListBuckets is global; each bucket's region comes from `BucketRegion`, or from GetBucketLocation) and deletes each through a client of its own region, so a bucket created elsewhere (`wrong_location_constraint` on us-east-1 creates one in eu-west-1) is found as well. Users and roles are global.

## 8. After the run (Plan 7)

Review follow-ups: use `--exact` with `quoted_star_etag_probe`, `post_checksum_selector_only_probe`, `website_if_range_probe`, and `basic_date_works_for_sts_and_iam` after the command in section 5. The first three print `AWS-PROBE` observations; a passing probe is not a verified behavior assertion. The basic-date case asserts the behavior documented in the AWS SigV4 reference and still needs service-specific confirmation.

- A case flips to `verified = true` only when it ran its assertions on AWS and passed: not a Mucket-only case (`if t.is_aws { return; }`), not a case that returned early on AWS (an `expire_session` case without `CONFORMANCE_SLOW=1`). The script lists the candidates to check by hand.
- A failing case is a wrong expectation or a wrong server: fix both, in that order — first the expectation from what AWS answered, then the server behind it.
- `DEVIATIONS.md` is regenerated (`cargo run -p conformance --example deviations`) and its counts move.
- Each run that flips cases is committed as `conformance/aws-runs/<date>-<run>.toml` (date, region, identity kind, harness commit, counts and the sorted `passed` test names; no account id, no secrets). `every_verified_case_passed_a_recorded_aws_run` (`conformance/tests/coverage.rs`) fails when a `verified = true` case is in no record's `passed`, or when a record names neither a case nor a test fn. A flipped case carries `# verified: aws <date> <run>` directly above its header.
- The op-table probe (`conformance/tests/op_table.rs`) runs signed as root, so the AWS pass will not re-check that each `OP_TABLE`/ACTIONS row names the right IAM action; the authorization cases cover it partially.
