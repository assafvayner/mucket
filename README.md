# Mucket

[![CI](https://github.com/assafvayner/mucket/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/assafvayner/mucket/actions/workflows/ci.yml)

Mucket is an S3 mock for local development and testing, not for production workloads. Use synthetic data and throwaway Mucket credentials, never real AWS credentials.
It runs as a single Rust binary and keeps its data on the local filesystem.

Its goal is to behave like AWS S3 on everything it implements.
Every known difference is listed in [DEVIATIONS.md](DEVIATIONS.md).

## Features

- Buckets, objects, multipart uploads, copies, tagging and presigned URLs
- Path-style addressing, and virtual-host addressing with `--domain`
- Versioning with delete markers
- IAM users, roles, access keys and inline policies (managed by the root credentials)
- STS session tokens and AssumeRole
- Bucket policies with conditions, and Block Public Access
- CORS, browser form uploads (POST Object) and static website hosting
- A bootstrap file that creates users, roles and buckets at startup
- Acknowledged writes survive process crashes with `fsync` on ([durability details](docs/configuration.md#shutdown-durability-and-exit-codes))

Not supported: ACLs (buckets are `BucketOwnerEnforced`), TLS, HTTP/2, object lock and lifecycle rules.

## Quick start

With Docker:

```bash
docker run -d --name mucket --stop-timeout 35 -p 127.0.0.1:9000:9000 -v mucket-data:/data \
  -e MUCKET_ROOT_ACCESS_KEY=admin -e MUCKET_ROOT_SECRET_KEY=change-me \
  cr.hf.co/assafvayner/mucket:dev-f387c94
```

To build locally, run `scripts/docker-build.sh`, then use `mucket:dev` as the image in the command above.

From source:

```bash
MUCKET_ROOT_ACCESS_KEY=admin MUCKET_ROOT_SECRET_KEY=change-me MUCKET_DATA_DIR=./data \
  MUCKET_API_ADDR=127.0.0.1:9000 MUCKET_WEBSITE_ADDR=127.0.0.1:9001 \
  cargo run --release -p mucket
```

Then use any S3 client:

```bash
unset AWS_SESSION_TOKEN
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=change-me AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://demo
aws --endpoint-url http://127.0.0.1:9000 s3 cp README.md s3://demo/readme
```

Next steps:

- Create users, roles and buckets at startup with a [bootstrap file](docs/bootstrap.md).
- Run with a config file or flags in Docker: [docs/docker.md](docs/docker.md).
- Check health with `GET /-/health` or `mucket healthcheck` ([details](docs/configuration.md#health-check)).

In the container image, new buckets start without Block Public Access.
Public bucket policies therefore work at once.
The binary keeps the AWS default: all four flags on.

## Configuration

Each setting can be a flag or an environment variable.
All of them except `--config` can also be a key in the TOML config file.
Precedence is flag > environment > file > default.

Common settings:

| Flag | Variable | Default | Meaning |
|---|---|---|---|
| `--root-access-key` | `MUCKET_ROOT_ACCESS_KEY` | required | Root access key |
| `--root-secret-key` | `MUCKET_ROOT_SECRET_KEY` | required | Root secret key |
| `--data-dir` | `MUCKET_DATA_DIR` | `/data` | Where all state lives |
| `--region` | `MUCKET_REGION` | `us-east-1` | Region in the SigV4 scope |
| `--api-addr` | `MUCKET_API_ADDR` | `0.0.0.0:9000` | S3, IAM and STS listener |
| `--website-addr` | `MUCKET_WEBSITE_ADDR` | `0.0.0.0:9001` | Static website listener |
| `--fsync` | `MUCKET_FSYNC` | `on` | `off` is faster, for throwaway runs |
| `--bootstrap` | `MUCKET_BOOTSTRAP` | unset | [Bootstrap file](docs/bootstrap.md) |
| `--config` | `MUCKET_CONFIG` | `/etc/mucket/mucket.toml` | Config file path |

Advanced settings:

| Flag | Variable | Default | Meaning |
|---|---|---|---|
| `--domain` | `MUCKET_DOMAIN` | unset | Base domain for virtual-host addressing |
| `--website-domain` | `MUCKET_WEBSITE_DOMAIN` | `s3-website.localhost` | Website host suffix |
| `--log-format` | `MUCKET_LOG_FORMAT` | `text` | `text` or `json` |
| `--socket-buffer` | `MUCKET_SOCKET_BUFFER` | `262144` | TCP buffer per connection; `0` autotunes |
| `--max-connections` | `MUCKET_MAX_CONNECTIONS` | `auto` | Connection limit; `auto` follows memory |
| `--account-id` | `MUCKET_ACCOUNT_ID` | `000000000000` | Account id in ARNs |
| `--trust-forwarded-proto` | `MUCKET_TRUST_FORWARDED_PROTO` | `off` | Trust `X-Forwarded-Proto` |
| `--default-public-access-block` | `MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK` | `on` | BPA flags for new buckets |
| `--log-s3s-debug` | `MUCKET_LOG_S3S_DEBUG` | `off` | Allow s3s debug logs |

`RUST_LOG` sets the log filter.
Its default is `warn,mucket=info,mucket_s3=info,mucket_store=info,s3s=off`.

A config file key is the variable name without `MUCKET_`, in lowercase:

```toml
root_access_key = "admin"
root_secret_key = "change-me"
data_dir = "/srv/mucket"
region = "eu-west-1"
fsync = true
```

- Booleans accept `true`/`false`, `on`/`off` and `1`/`0`.
- An invalid value stops startup with exit code 2.
- The `configuration loaded` log line shows each value and its source.

Details on every setting: [docs/configuration.md](docs/configuration.md).

## Sizing and performance

| Spec | Memory (no swap) | CPU |
| --- | --- | --- |
| Measured minimum | 128 MiB | 0.25 |
| Recommended | 256 MiB | 1 |

Start with 256 MiB for local containers; the measured minimum leaves little headroom.
Keep `/data` on a volume.
Metadata costs about 280 bytes per object.

Historical throughput baseline at 256 MiB and 1 CPU, with fsync on:

| Workload | Throughput | Limited by |
|---|---|---|
| 5 KB PUT | 235 req/s (1,587 with fsync off) | fsync |
| 5 KB GET | 3,554 req/s | CPU |
| 5 MB PUT | 117 MiB/s | disk |
| 5 MB GET, cached | 1,262 MiB/s | CPU |
| 1 GB PUT / GET | 128 / 125 MiB/s | disk |

These ran with 32 requests in flight (1 GB one at a time), on an AWS EBS volume.
Local NVMe will move the disk-bound numbers. Later comparable cached 5 MB GET runs measured 1,083–1,104 MiB/s.
Full results and later reruns: [docs/benchmarks.md](docs/benchmarks.md) and [docs/sizing.md](docs/sizing.md).

## Security

Mucket is a development tool.

- Access-key secrets are stored unencrypted in the data directory. Protect it like a credentials file.
- The website listener needs no authentication. Bind it to loopback if it should not be reachable.
- The startup log prints credentials. Keep it private.

Details: [docs/s3-behavior.md](docs/s3-behavior.md#security-notes).

## Documentation

- [docs/configuration.md](docs/configuration.md): settings, connections, timeouts, health check, shutdown
- [docs/s3-behavior.md](docs/s3-behavior.md): versioning, access control, IAM and STS, CORS, uploads, websites
- [docs/bootstrap.md](docs/bootstrap.md): bootstrap file format and rules
- [docs/docker.md](docs/docker.md): image, run examples, image tests
- [docs/testing.md](docs/testing.md): conformance suite, client smoke scripts, CI
- [DEVIATIONS.md](DEVIATIONS.md): implemented operations and every known difference from AWS S3
- [Design spec](docs/superpowers/specs/2026-11-27-mucket-design.md)

## Testing

```bash
cargo test --workspace
```

See [docs/testing.md](docs/testing.md).
