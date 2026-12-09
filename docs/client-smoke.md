# Client and third-party suite runs

The client smoke scripts (`scripts/boto3-smoke.sh`, `scripts/rclone-smoke.sh`, `scripts/aws-cli-smoke.sh`) are described in [testing.md](testing.md#client-smoke-scripts); the expected output of `aws-cli-smoke.sh` is in its header.

## Ceph s3-tests

A secondary conformance signal: the Rust conformance suite in `conformance/` is the primary one, and an s3-tests result never overrides a case there.

**Suite.** `https://github.com/ceph/s3-tests` at commit `5b3987116eca0b4b8fa57d6b10f3db57bab196b6`, the default of `S3TESTS_REF` in `scripts/s3-tests.sh` and line 1 of `conformance/s3-tests-expected-failures.txt`. It is pinned because the standalone repository is frozen: that commit is its last, and the tests have moved into `ceph/ceph` under `src/test/rgw/s3-tests/`, a multi-gigabyte clone for the same files. The script fetches only that commit (`git fetch --depth 1`).

**Selection.** `s3tests/functional/test_s3.py` and `s3tests/functional/test_headers.py`, deselecting by marker everything AWS itself fails (`fails_on_aws`, `fails_on_s3`), Signature Version 2 (`auth_aws2`) and the features Mucket does not have (logging, lifecycle, cloud transition, SSE-KMS, S3 Select, SNS, S3 Control, storage classes, IAM accounts, tenants, web identity, ABAC, groups). The exact expression is `MARKERS` in the script and line 2 of the list. `test_iam.py`, `test_sts.py` and `test_s3select.py` are not run. A run of the selection (491 tests) takes about 3 minutes on the development host.

**Server.** The image (default `mucket:dev`) at 256 MiB / 1 CPU, `MUCKET_FSYNC=off` (a fidelity run, not a durability run), root credentials `smokeroot` / `smokerootsecret`, and a bootstrap file declaring the users `s3tests-alt` and `s3tests-tenant`. The suite's "alt" and "tenant" users are IAM users of the one account, each with one policy allowing `s3:*` on `*`, because the suite's cleanup fixture needs them to list and delete buckets. Every test that expects them to be another account therefore fails and is listed as `multi-account`.

**Cleanup plugin.** The suite empties buckets with `DeleteObjects` and `x-amz-bypass-governance-retention: true`, which Mucket answers `501` (no object lock; deviation `delete-objects-unsupported-inputs`). Without a change every test would error in its teardown. `scripts/s3-tests/mucket_cleanup.py`, loaded with `-p mucket_cleanup`, drops that one header from the suite's cleanup helper `nuke_bucket` only; a test that sends it itself still gets the `501`.

**Tags.** Each line of the list is `<nodeid>  # <tag>`:

- `acl`: the test writes an ACL or a grant (`put_bucket_acl`, `put_object_acl`, `ACL=`, `Grant*`); every bucket has ACLs disabled.
- `multi-account`: the test expects the alt or tenant user to be refused or to own something.
- `sigv2`: the test uses Signature Version 2.
- `not-implemented:<feature>`: the test fails on a `501` of a feature Mucket does not implement (`object-lock`, `ownership-controls`, `other`, …).
- `deviation:<id>`: the failure is a deviation listed in `DEVIATIONS.md`.
- `rgw-specific`: the test asserts RGW's own answer where an AWS page or an observation recorded in the plans' AWS research says otherwise (`GetBucketEncryption` on a bucket that has SSE-S3 by default, `416 InvalidPartNumber` for a part number past the last, no `DisplayName` in owners, a `LocationConstraint` of `null` for `us-east-1`, …), or tests what the suite itself marks `fails_on_rgw` as a harness limit (removing `Authorization` or `Content-Length` before signing). An expectation that is only this project's unverified choice is a `bug:`, not `rgw-specific`.
- `bug:<anchor>`: a suspected Mucket defect, with an entry `## s3-tests: <anchor>` in `docs/notes.md` (test, request, Mucket's answer, the test's expectation, what AWS documents).

`cargo test -p conformance --test coverage s3_tests_expected_failures_file_is_well_formed` checks the list's form on every push: the header against the script, the tags, the sort order, each `deviation:` id against `DEVIATIONS.md` and each `bug:` anchor against `docs/notes.md`. `DEVIATIONS.md` ends with a section counting the list by tag family.

**Run.** `scripts/docker-build.sh`, then `scripts/s3-tests.sh [TAG]`. It needs Docker, `git` and network access (GitHub for the suite, PyPI for its unpinned Python dependencies, inside a `python:3.12-slim-bookworm` container). `MAX_MINUTES` (default 30) is a hard time box; pytest is interrupted 60 seconds before it. Output goes to `dist/s3-tests/<UTC>/`: `junit.xml`, `pytest.log`, `pip-freeze.txt`, `server.log`, `s3tests.conf`, `summary.txt` (and the runner's own logs). The last line is `PASS: s3-tests <ref7>: <p> passed, <f> failed as expected, <s> skipped` (exit 0; `UPDATED: …` instead of `PASS: …` when `UPDATE=1`), `FAIL: <n> unexpected failures, <m> unexpected passes` (exit 1; the lists are in `summary.txt`) or `INCOMPLETE: time box of <N> minutes reached after <k> tests` (exit 2). `S3TESTS_KEEP=1` leaves the server container, its network and its volume for inspection and prints their names. Everything the script creates is named `s3-tests-<8 hex>-…` and removed on exit; it never prunes. In GitHub Actions the `s3-tests` job runs it on `workflow_dispatch` only (not on push: network clone, unpinned dependencies) and uploads `dist/s3-tests`.

**Updating the list.** After a change that makes listed tests pass or new ones fail, run `UPDATE=1 scripts/s3-tests.sh`. The runner records selected tests in `collected.txt` and replaces the tracked list only when pytest completes with exit 0 or 1, JUnit covers that inventory without setup or teardown errors, and ref and markers match the baseline. Interrupted or incomplete runs keep their diagnostics under `dist/s3-tests/` without replacing the baseline. The comparator preserves existing tags and writes `# TODO` for each new failure. Replace every `# TODO` by a tag, reading the failure in `junit.xml`; the coverage test rejects the file until then. Then regenerate `DEVIATIONS.md` (`cargo run -p conformance --example deviations`). To move to another s3-tests commit, change the default of `S3TESTS_REF` and line 1 of the list together.
