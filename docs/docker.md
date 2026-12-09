# Docker

The image is a statically linked (musl) `mucket` binary on `scratch`, running as uid/gid `10001:10001`, listening on port 9000 (API) and port 9001 (static websites), with its data in the `/data` volume. It is built with the Rust version of `rust-toolchain.toml`, from a `rust` build image pinned by digest. The entrypoint is `mucket` and the image has no `CMD`, so arguments given to `docker run` are Mucket's flags.

## Build

Build the image for the host platform and load it into the local daemon, or export it to a tarball and load it elsewhere:

```bash
scripts/docker-build.sh            # tag mucket:dev; pass another tag as the first argument
scripts/docker-export.sh           # writes dist/mucket-image.tar; args: [TAG] [OUT]
docker load -i dist/mucket-image.tar
```

## Shipped config

The image ships `/etc/mucket/mucket.toml` with `data_dir = "/data"`, `api_addr = "0.0.0.0:9000"`, `website_addr = "0.0.0.0:9001"`, `region = "us-east-1"`, `fsync = "on"`, `log_format = "text"` and `default_public_access_block = "off"`, and no credentials. Until the root credentials are provided the container exits with:

```
root_access_key must be set: pass --root-access-key, set MUCKET_ROOT_ACCESS_KEY or put root_access_key in the config file
```

`default_public_access_block = "off"` is the image's one relaxation of S3's defaults: new buckets are created without Block Public Access, so a public bucket policy works at once (the binary's default is `on`, as on AWS).

## Run

Credentials from the environment, data in a named volume:

```bash
docker run -d --name mucket --stop-timeout 35 -p 127.0.0.1:9000:9000 -v mucket-data:/data \
  -e MUCKET_ROOT_ACCESS_KEY=admin -e MUCKET_ROOT_SECRET_KEY=change-me mucket:dev
```

Flags only, which win over the environment and the file. The image's `HEALTHCHECK` finds the changed port from the server's flags, so the container still reports `healthy`:

```bash
docker run -d --name mucket --stop-timeout 35 --read-only -p 127.0.0.1:9100:9100 -v mucket-data:/data mucket:dev \
  --root-access-key admin --root-secret-key change-me --api-addr 0.0.0.0:9100
```

A config file mounted over the shipped one (it replaces it, so repeat the keys you need; it must be readable by uid 10001), or mounted elsewhere and named by `MUCKET_CONFIG` or `--config`. Flags and environment variables still override it:

```bash
docker run -d --name mucket --stop-timeout 35 -p 127.0.0.1:9000:9000 -v mucket-data:/data \
  -v "$PWD/mucket.toml:/etc/mucket/mucket.toml:ro" mucket:dev
```

A [bootstrap file](bootstrap.md) (readable by uid 10001) to create users and buckets at startup:

```bash
docker run -d --name mucket --stop-timeout 35 -p 127.0.0.1:9000:9000 -v mucket-data:/data \
  -e MUCKET_ROOT_ACCESS_KEY=admin -e MUCKET_ROOT_SECRET_KEY=change-me \
  -v "$PWD/bootstrap.toml:/etc/mucket/bootstrap.toml:ro" -e MUCKET_BOOTSTRAP=/etc/mucket/bootstrap.toml mucket:dev
```

Notes:

- Add `-p 127.0.0.1:9001:9001` only to serve static websites from the host. For Compose tests with no host clients, use the project network without publishing either port.
- A fresh named volume inherits `/data`'s ownership by uid 10001; a bind-mounted host directory must be writable by uid 10001.
- The image's `HEALTHCHECK` runs `mucket healthcheck`; `docker inspect --format '{{.State.Health.Status}}' mucket` reports `healthy` once the server answers. Its `--start-interval` (1-second probes while starting) needs Docker Engine 25 or newer.
- The server drains in-flight requests for up to 30 seconds on SIGTERM, longer than Docker's default 10-second stop timeout, so give it `--stop-timeout 35` on `docker run` (or `docker stop --time 35`), or in Compose:

```yaml
services:
  mucket:
    image: mucket:dev
    stop_grace_period: 35s
```

## Image tests

`scripts/docker-smoke.sh [TAG]` runs the image against the smoke client in `conformance/examples/smoke.rs`:

- put/get/list/delete, and data surviving a restart;
- new buckets without Block Public Access;
- a bootstrap file with a user and a public website bucket, applied once and skipped on restart;
- a second container reading the volume with credentials from a mounted config file;
- a read-only container configured only by flags (a non-default API port, healthy through the image's healthcheck);
- the no-credentials failure, and the uid.

It removes every container and volume it creates, and stops within `MAX_MINUTES` (default 30).

`scripts/crash-test.sh [TAG]` SIGKILLs the image under concurrent load. For `CYCLES` (default 10) it runs the container on one named volume at `--memory 256m --cpus 1` with fsync on, drives it with `conformance/examples/crash_load.rs` (`WORKERS`, default 16, workers of puts of 0 B to 8 MiB, overwrites, deletes, copies and completed or aborted multipart uploads on an unversioned and a versioned bucket, each op journaled when started and when acknowledged) for a random 5-20 s, kills it, restarts it and verifies that:

- every acknowledged write is readable with its exact bytes, and no object holds bytes no write sent;
- listings, HEAD and GET agree (sizes, ETags, version ids), and every acknowledged version is listed;
- no upload whose completion or abort was acknowledged is listed again, and the remaining in-progress multipart uploads abort cleanly.

What one verify saw becomes the baseline the next must still show. After the last cycle it restarts the server once more and checks the volume: SQLite `PRAGMA integrity_check` and `PRAGMA foreign_key_check` (run with Python in a throwaway `CHECK_IMAGE` container, default `python:3.12-slim-bookworm`, pulled if missing), no orphan multipart manifests, an empty `tmp/`, no row referencing a missing or wrongly sized blob, and the orphan blob count (reported only, since GC keeps unreferenced blobs for an hour). It removes every container and volume it creates and stops within `MAX_MINUTES` (default 20, at most 30); a run the time box cuts short passes with the cycles it completed. `cargo test -p conformance --example crash_load` runs the unit tests of its journal checks.
