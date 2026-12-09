# Configuration and operation

The settings table in the [README](../README.md#configuration) lists every setting with a one-line summary. This page has the details.

## Settings in detail

| Setting | Details |
|---|---|
| `data_dir` | All state lives here; the directory can be moved and reused with a different region or root keys |
| `region` | Region accepted in the SigV4 scope and reported by `GetBucketLocation` |
| `domain` | Base domain for virtual-host addressing; unset means path-style only |
| `website_addr` | Plain HTTP, GET and HEAD, always anonymous (see [Static websites](s3-behavior.md#static-websites)). Always on; it must differ from `api_addr` (the same address with a port other than 0 is a startup error) |
| `website_domain` | A request for `<bucket>.<domain>` is served from that bucket; any other Host is taken as the bucket name. A domain name without a port; stored lowercased |
| `fsync` | `off` skips fsyncs, for throwaway test runs |
| `socket_buffer` | `SO_RCVBUF` and `SO_SNDBUF` of API and website connections, in bytes: `0` or ≥ 65536 (whole number; the file also accepts a TOML integer). `0` leaves kernel autotuning on; smaller non-zero values are a startup error because the kernel would clamp them below one loopback segment. A value above `net.core.rmem_max` / `wmem_max` (212992 on stock kernels, below the default) is capped by the kernel and logged as a warning at startup. See [Socket buffers](#socket-buffers) |
| `max_connections` | Connections served at once on both listeners. `auto`: 1024, or less in a container with a memory limit — half the limit divided by the applied receive buffer (256 at 256 MiB with the default `socket_buffer`), never below 32. A whole number from 1 to 65536 (the file also accepts a TOML integer) sets it directly. The `listening` log line reports the budget (`max_connections`), where it came from (`max_connections_source`: `auto` or `setting`) and the memory limit read (`memory_limit`, bytes; absent when none) |
| `account_id` | Account id in ARNs and owner ids; a data directory keeps working under another value. Exactly 12 digits, given as a string |
| `trust_forwarded_proto` | `on` makes `aws:SecureTransport` follow `X-Forwarded-Proto`; set it only behind a proxy that overwrites the header. `X-Forwarded-For` is never read: `aws:SourceIp` is always the TCP peer, so behind a reverse proxy it is the proxy's address |
| `default_public_access_block` | `on` sets all four Block Public Access flags on new buckets, as on AWS; `off` sets none |
| `bootstrap` | TOML file declaring users, access keys, roles, policies and buckets to create at startup if they do not exist (see [Bootstrap file](bootstrap.md)). When set, the file must exist and be readable, or the server exits 2 |
| `RUST_LOG` | Mucket logs one `request` line per S3 request with its request id, method, path (no query string), status and duration (website requests add `listener=website`). The `s3s` targets stay at `info` or above whatever the filter says, unless `log_s3s_debug` is on |
| `log_s3s_debug` | `on` lets `RUST_LOG` enable `debug` and `trace` for the `s3s` targets, whose lines include the expected signature of a request that fails the signature check, so the log must then be protected like the data directory |

## Precedence and validation

Each setting comes from its flag if given, otherwise its environment variable, otherwise the config file, otherwise the default (flag > env > file > default); `mucket --help` lists every flag.

- Flags take a value, `--fsync off` or `--fsync=off`, and a repeated flag takes its last value.
- A flag or environment variable that is empty counts as unset.
- Booleans accept `true`/`false`, `on`/`off` and `1`/`0` in every layer; the file also accepts TOML booleans and the integers `0`/`1`.
- The config file is the one named by `--config` or `MUCKET_CONFIG` (it must exist and be readable), or else `/etc/mucket/mucket.toml` if that file exists.
- An unknown key, a value of the wrong type or an invalid value in any layer is a startup error naming the setting as that layer spells it (`--api-addr`, `MUCKET_API_ADDR`, or the file and key), even when a higher layer overrides it.
- At startup Mucket logs one `configuration loaded` line with the config file it loaded and each setting's value and source (`flag`, `env`, `file` or `default`), and a warning for each flag that overrode a different environment value. Values are logged as given, credentials included, so keep that log as private as the keys.

Before the first tagged release the schema may change between builds without a migration: a data directory written by a build with a different schema is refused at startup with the stale-schema message (`data directory <path> was created by a different (older or newer) pre-release build with another schema; …`) and must be moved aside or emptied, or served by the build that created it.

## Socket buffers

Kernel TCP buffers are charged to the container's memory limit and cannot be reclaimed. With autotuning, a connection's receive buffer grows to the host's `net.ipv4.tcp_rmem` maximum (32 MiB on the test host) whenever a client sends faster than the disk drains, which got a 256 MiB container OOM-killed by 16 concurrent large uploads ([notes](notes.md)).

`socket_buffer` is set on both listening sockets, so every API and website connection inherits it and autotuning is off for them; Linux doubles the value for bookkeeping and caps it at `net.core.rmem_max` / `wmem_max`. Worst case is about connections × 2 × `socket_buffer` for receive plus the same for send.

The connection budget (`max_connections`, both listeners together) bounds the receive side: by default it is half the container's memory limit (cgroup v2 `memory.max`, else cgroup v1 `memory.limit_in_bytes`) divided by the receive buffer the kernel applied, within 32 to 1024, targeting half the limit except when the 32-slot minimum forces a higher budget. The auto calculation uses the process’s controller limit, not every inherited ceiling. Set `max_connections` explicitly for stricter nested limits. Send buffers are not counted. Without a readable limit (bare metal, or `max`), or with `socket_buffer = 0` (autotuning: no bound is possible, and a warning is logged when a limit exists), the budget is 1024.

Trade-off: one connection's throughput is capped at roughly buffer / round-trip time, about 5 MiB/s for the 256 KiB default at 50 ms; the benchmarks ran over loopback, where that cap does not show. For clients on high-latency (WAN) links, raise the value or set `0` to give the memory budget back to autotuning. At startup the `listening` log line reports the requested value and the `so_rcvbuf` / `so_sndbuf` the kernel applied. Size it against the memory limit: at 256 MiB, 1 MiB did not survive 128 concurrent uploads (see [sizing](sizing.md)).

## Connections and timeouts

The server speaks HTTP/1.1 only (no HTTP/2, including h2c) on both listeners. A failure to bind either address is a startup error (exit code 1), and the `listening` log line is written once per listener.

At most `max_connections` connections are served at once. A connection beyond the budget is never refused: it waits in the kernel's accept queue (backlog 1024) until a served connection ends, so a client sees a slow connect or a slow first response, not an error; past the backlog the kernel drops further connection attempts and clients retry. The API and website listeners share that one budget, so a flood of connections on one can starve the other; idle keep-alive connections count too, so a pooling client (an SDK keeps up to dozens per host) holds its slots for up to 30 seconds after its last request.

Size `max_connections` as: expected concurrent connections of all clients on both listeners, plus headroom. If that exceeds the auto value, raise the memory limit (the budget follows it) or set `MUCKET_MAX_CONNECTIONS` and accept that connections × 2 × `socket_buffer` may then exceed half the limit.

Every limit on a slow or silent client is an idle or a pre-authentication bound, never a cap on a whole transfer, so a large upload or download over a slow link is served as long as it moves. There is no total request time limit and no per-client connection limit.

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

## Health check

`GET /-/health` answers `200 ok` (and `HEAD /-/health` a bodiless `200`) without authentication on the service endpoint. On a virtual-hosted bucket, `-/health` remains an object key.

`mucket healthcheck` sends `GET /-/health` to the server's API port (on loopback when the listen address is `0.0.0.0` or `::`) and exits 0 on a `200` within 3 seconds, 1 otherwise, 2 on invalid configuration. It resolves only `api_addr`, so it needs no root keys, in this order:

1. its own `--api-addr`;
2. the `--api-addr` of the running server, found through `/proc` (exactly one other `mucket` process that is not a healthcheck; a relative `--config` of that server is resolved against its working directory);
3. `MUCKET_API_ADDR`, the config file (its own `--config`, else the server's) and the default.

A flag the server was started with therefore needs no repeating on the healthcheck unless the API uses port `0`. In that case pass the actual bound address from the API `listening` log using `mucket healthcheck --api-addr <address>`.

## Shutdown, durability and exit codes

SIGTERM or SIGINT stops accepting connections on both listeners, drains in-flight requests (at most 30 seconds), checkpoints the metadata database and exits 0.

A request is answered only after its write is committed, so with `fsync` on, after a clean stop, a SIGKILL or a process crash a restarted server has every acknowledged object version, delete marker and versioning state, with the same version ids, and an interrupted write left either nothing or the complete new version. The same holds for users, access keys, inline policies, roles, bucket policies, Block Public Access settings, bucket CORS and website configurations and STS sessions (same names, ids, documents, tokens and expiries). The root credentials are never written to the data directory, and a data directory started under another `MUCKET_ACCOUNT_ID` keeps every entity and grant, with every ARN rendered under the new account id.

Power-loss recovery depends on filesystem and device sync guarantees and a durably provisioned data directory. Newly created data-path ancestors are not synced by Mucket; process-crash tests do not establish power-loss guarantees. When embedding the store, finish active readers before closing it and reopening the same path.

| Exit code | Meaning |
|---|---|
| 0 | clean shutdown |
| 1 | startup failure, such as a data directory that is in use by another process, not writable, or written by a newer version; or a failure to bind a listener |
| 2 | invalid configuration, an invalid bootstrap file included |
