# Testing

```bash
cargo test --workspace
```

## Conformance suite

The conformance suite in `conformance/` runs against an in-process Mucket by default. `conformance/tests/op_table.rs` sends one request per S3 operation and checks the answer against the operation table.

Each case in `conformance/cases.toml` lists the operations it covers, whether it has been verified against AWS, and, where Mucket intentionally differs from AWS, a deviation id and explanation; `conformance/design-deviations.toml` holds the differences that no test can show. Both feed the generated [DEVIATIONS.md](../DEVIATIONS.md). Regenerate it with `REGEN_DEVIATIONS=1 cargo test -p conformance --test coverage deviations_md_is_current` (or `cargo run -p conformance --example deviations`); `cargo test --workspace`, and so CI, fails when it is stale.

Running the suite against real AWS S3, IAM and STS (`CONFORMANCE_TARGET=aws`) needs a sandbox account, an IAM user with a scoped policy and a time box; the account requirements, the policy, the command (`scripts/aws-verify.sh`, run by hand), the cost and the cleanup tool for leaked test resources are in [aws-verification.md](aws-verification.md).

## Client smoke scripts

By default, three scripts start a release build on free loopback ports with a temporary data directory and throwaway root credentials (no Docker), and remove both on exit. They are run by hand; none is in CI.

- `scripts/boto3-smoke.sh`: boto3 1.44.13, covering CRC32-trailer uploads, multipart, list V1/V2, copy, presigned GET, versioning, stubbed reads, IAM and STS.
- `scripts/rclone-smoke.sh`: rclone 1.76.0 with ListObjects V2 and V1, plus a presigned link, a versioning toggle and a website + CORS check.
- `scripts/aws-cli-smoke.sh [ENDPOINT]`: `aws` CLI v2; expected output in its header. With `ENDPOINT`, it uses that server’s root credentials and writes test resources there; cleanup is best-effort. Use only a disposable Mucket instance.

`scripts/s3-tests.sh` runs Ceph s3-tests (`test_s3.py`, `test_headers.py`) against the image and compares the result with a tracked expected-failures list, every entry tagged with its reason ([client-smoke.md](client-smoke.md)); it runs in CI only on `workflow_dispatch`.

Docker image tests (`scripts/docker-smoke.sh`, `scripts/crash-test.sh`) are described in [docker.md](docker.md#image-tests).

## CI

CI (GitHub Actions, Ubuntu) runs the nightly format check and, with the toolchain pinned in `rust-toolchain.toml`, clippy with `-D warnings`, the workspace build and tests, per-package isolated `cargo check`s plus a release build, and the Docker image build, smoke test and export (uploaded as a workflow artifact).
