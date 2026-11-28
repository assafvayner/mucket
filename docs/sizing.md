# Sizing the Mucket container

How much memory and CPU the Mucket container needs, measured with `scripts/spec-probe.sh` and the `mucket-bench` load generator (`bench/`). PUT/GET throughput at these specs and on a ladder of others is in [docs/benchmarks.md](benchmarks.md), which confirms the recommended spec.

> All measurements ran on an **AWS EBS volume** (network-attached block storage): every disk write and fsync is a network round trip. The fsync-bound small-PUT rate and the disk-bound large-object rate below are properties of that volume and will differ on local NVMe/SSD (not measured).

## Specs

| Spec | Memory (`--memory`, no swap) | CPU (`--cpus`) | Disk |
| --- | --- | --- | --- |
| **Measured minimum** (not for deployment) | 128 MiB | 0.25 | image 18 MiB; data volume ≥ stored bytes + ~0.3 KiB/object metadata + filesystem overhead |
| **Recommended (average case); 256 MiB is the practical floor** | 256 MiB | 1 | same, on a volume with fsync on (the default) |

**256 MiB is the practical floor for real deployments; nothing below it is recommended.** The 128 MiB / 0.25 CPU row is what every workload survived in these probes, kept as a measurement, not a deployment target: it leaves little margin for the dirty-page behaviour in finding 1 ([docs/notes.md](notes.md)) and for per-upload memory under many concurrent multi-MB PUTs (~0.4 MiB anon each since the 64 KiB HTTP buffer cap, ~0.9 MiB before; [docs/benchmarks.md](benchmarks.md#after-plan-2-2026-11-27)). **Caveat at 256 MiB: socket buffers.** Kernel TCP buffers are charged to the container and are not reclaimable (finding 6, [docs/notes.md](notes.md)). With kernel autotuning, 16 concurrent uploads including 1 GB objects were OOM-killed (237 MiB `sock`). `socket_buffer` now fixes each connection's buffers instead, which fixed that workload, but while the disk is the bottleneck every connection fills them: `sock` ≈ uploads in flight × 2 × `socket_buffer`. With the 256 KiB default every measured cell passed at 256 MiB with unchanged throughput; the rejected 1 MiB candidate got 128 concurrent 5 MB PUTs OOM-killed. Keep uploads in flight × 2 × `socket_buffer` well below the limit. The recommendation stays 256 MiB / 1 CPU: every fixed-size cell passed at 256 MiB after Plan 2, anon memory per upload halved, and throughput is unchanged within noise. For write-heavy use 256 MiB / 0.5 CPU reaches the same PUT throughput (EBS-bound); GETs are CPU-bound and halve at 0.5 CPU.

### Measured minimum: 128 MiB, 0.25 CPU

- **Headroom rule.** Minimum memory = the smallest probed limit at which every workload passed with no OOM kill, multiplied by 1.25 and rounded up to the next conventional size (power of two). Every workload passed at 96 MiB; 96 × 1.25 = 120 → **128 MiB**. That is also ≥ 1.25 × the largest non-cache usage observed at 96 MiB (anon + kernel 80.5 MiB during listing, most of it reclaimable dentry/inode slab).
- **What sets it.** The 1 GiB PUT (the large-object workload) was OOM-killed at 64, 48 and 32 MiB while the process itself held under 2.5 MiB of anonymous memory: the container is killed by its own **dirty page cache** (see *Findings*). Without the large-object workload the smallest all-pass limit would be 48 MiB (small objects fail at 32 MiB).
- **CPU.** The small- and medium-object workloads pass at every CPU limit tried (0.25, 0.5, 1, 2); at 0.25 CPU the whole workload set also passed at 128 MiB (validation run below). 0.25 CPU is a correctness floor, not a performance target: GETs of 4 KiB objects reach 758 req/s at 0.25 CPU against 3,194 at 1 CPU.

### Recommended (average case): 256 MiB, 1 CPU

Reasoning from where memory goes (all numbers are from the runs below):

| Cost | Measured / derived | Scales with |
| --- | --- | --- |
| Binary + allocator baseline (musl malloc, 3 threads) | 1.0 MiB anon, 1.4 MiB anon + kernel idle; `memory.peak` 7–8 MiB at start (includes `runc` setup and the binary's mapped pages, ~6.5 MiB file RSS) | constant |
| SQLite page cache, 5 connections (1 writer + 4 readers) | SQLite default `cache_size` = 2,000 KiB per connection → ≤ ~10 MiB anon once the database is warm; anon peaked at 9.3–9.9 MiB during 100k-key listing, 5.8 MiB after restart with 100k keys | database size up to the 10 MiB cap |
| Temp store in memory (`temp_store = MEMORY`) | not exercised by these workloads (listing uses an index, no sort) | queries needing temp b-trees |
| Per-connection buffers + 64 KiB read buffer per in-flight GET | 256 connections of 4 KiB GETs: 12–17 MiB anon (64 KiB × 256 = 16 MiB is the bound for the GET buffers alone) | in-flight GETs; at most 1,024 connections (`max_connections`; 256 by default at 256 MiB) → ~64 MiB of GET buffers |
| Tokio blocking-pool threads (file I/O, SQLite) | 63–117 threads at peak under 32–256 concurrent requests (kernel stack 16 KiB each + touched user stack); tokio's default cap is 512 | concurrent requests doing I/O |
| IAM/STS request body, buffered before authentication | ≤ 40 KiB per connection (read within 10 s); 40 MiB at 1,024 connections; derived, not measured | concurrent IAM/STS requests |
| POST Object form fields before the file, held before authentication | ≤ ~30 KiB per connection (20 KiB of fields plus one 8 KiB part header, read within 30 s); 30 MiB at 1,024 connections; derived, not measured | concurrent form uploads |
| Website listener | nothing of its own: its connections count against the same connection budget as the API's (`max_connections`: 256 by default at 256 MiB, at most 1,024), and a website GET costs what an API GET costs (64 KiB read buffer); derived, not measured | in-flight website GETs, within the shared budget |
| Kernel dentry/inode slab for blob files | ~1.3–1.5 KiB per blob file: +30 MiB after 20k objects, up to +128 MiB after 100k objects when the limit allows; reclaimable, it shrinks to fit smaller limits | number of blob files touched |
| Page cache (dirty and clean) | fills whatever the limit leaves; dirty pages during large uploads are not reclaimable until written back | upload rate vs. disk write-back rate |

Anonymous memory never exceeded 17 MiB in any workload, did not grow with object size (1 GiB PUT/GET: 6.2 MiB anon), and grew with concurrency only through GET buffers and threads. The rest of a limit is page cache and kernel slab, which make reads of recent data fast (500 MiB of 1 MiB objects read back at 511 MiB/s with a 512 MiB limit, at the disk's 129 MiB/s with 256 MiB or less) and absorb write bursts. 256 MiB is 2.7× the smallest limit at which large uploads survived (96 MiB), keeps the warm SQLite cache, a full 1,024-connection GET burst (~64 MiB buffers + threads) and the slab for ~100k recently used objects resident, and leaves room for dirty pages of several concurrent large uploads. TCP buffers are not in this table: since `socket_buffer` they cost up to 2 × `socket_buffer` per connection for receive and the same for send, filled whenever the disk or the client is slower than the network (finding 6). A stalled upload holds its connection slot and up to 2 × `socket_buffer` for at most 30 s.

**CPU: 1.** PUT throughput is bound by fsync on the EBS volume, not CPU (237 req/s for 4 KiB at every CPU limit; each fsync is a network round trip); 1 MiB objects are bound by EBS write throughput (~125–140 MiB/s) at ≥ 1 CPU (≥ 0.5 CPU in the benchmark ladder). GETs of small objects are CPU-bound (758 → 1,582 → 3,194 req/s at 0.25 / 0.5 / 1 CPU here). This probe saw only 9 % more at 2 CPUs (96 MiB, count-based run); the benchmark ladder at 512 MiB measured +55 % at 2 CPUs and 2.3× at 4 CPUs for 5 KB GETs (2 runs each), so more CPU keeps buying GET throughput: 1 CPU is a balanced default, not a plateau. Tokio sizes its worker pool from the CPU quota, so `--cpus` also sets the worker-thread count.

**Disk.**
- Image: 18,247,132 bytes (static musl binary on `scratch`).
- Metadata: SQLite (`meta.sqlite`, checkpointed on clean stop) measured 2.80–2.83 MB at 10,000 objects and 27.7–27.9 MB at 100,000 objects: **~280 bytes per object** for 15-byte keys and default headers. Longer keys and user metadata add to that.
- Blobs: one file per object under `blobs/<bucket-uuid>/<2 hex>/<blob-id>`; each small object costs at least one filesystem block (4 KiB on ext4) plus an inode.
- fsync is on by default (`fsync = "on"`): every PUT syncs its blob and the SQLite commit, which caps small-object PUTs at ~220–240/s on this EBS volume (each sync is a network round trip) regardless of CPU or concurrency; with `fsync = "off"` the same PUTs reach ~1,590/s, CPU-bound ([docs/benchmarks.md](benchmarks.md)). Keep `/data` on a volume (named volume or bind mount), never the container's writable layer.

## Findings

1. **Large uploads can OOM-kill a small container through dirty page cache (defect, not fixed; see [docs/notes.md](notes.md)).** At 64, 48 and 32 MiB the 1 GiB PUT killed the container about 1 s in (exit 137, `OOMKilled=true`). The kernel's OOM report at 64 MiB: `anon 1974272`, `file 61997056` of which `file_dirty 36831232` and `file_writeback 25165824`; `Killed process … (mucket) … anon-rss:1928kB`. The process's own memory does not grow with object size; the blob writer produces dirty pages faster than the EBS volume (~125 MiB/s) writes them back, and dirty/under-writeback pages charged to the container cannot be reclaimed. The 4 × 256 MiB concurrent PUTs passed at 96 MiB and above. Possible mitigations (a separate decision): bounding dirty data per blob write, e.g. `sync_file_range`/`fdatasync` every few MiB, or documenting a ≥ 96 MiB floor for large uploads. Logs: `dist/spec-probe-main/memory-large-{64,48,32}m-1c/`.
2. **Reclaimable slab is not always reclaimed in time.** At 32 MiB the 20,000 × 4 KiB GETs were OOM-killed with `anon 17567744`, `slab_reclaimable 13731720` and no page cache left; at 24 and 16 MiB the same for small objects and the 256-connection GETs. Dentry/inode slab from many blob files is charged to the container.
3. **Small-object PUTs are fsync-bound at ~220–240 req/s** (p50 ≈ 135 ms at 32 in flight, ≈ 290 ms at 64), whatever the CPU or memory limit; the limit underneath is EBS write latency (network round trips), confirmed by the benchmark's `fsync = "off"` comparison. This made the 100k-key setup take ~7 minutes per run.
4. **Settings looked at for small containers.** None is clearly mis-sized for 128 MiB: SQLite's default 2 MiB cache × 5 connections (≤ 10 MiB) fits; the 1,024-connection cap bounds GET buffers at ~64 MiB, which is half of the 128 MiB minimum, so a minimum-sized container hit by 1,024 concurrent GETs plus slab would be at risk (not measured); the tokio blocking pool (cap 512) peaked at ~117 threads.
5. **Restart with 100,000 keys** answered `/-/health` ~50 ms after `docker start` returned (~1.4 s including `docker start` itself; Docker reported `healthy` after ~1.2 s, at its 1-second start interval), with `memory.peak` 8–12 MiB including the startup GC. GC scans blob directories one 2-hex prefix at a time (bounded memory); blobs younger than the 1-hour grace period are not candidates, so this run measured the scan, not mass deletion.
6. **Socket receive buffers can OOM-kill at 256 MiB (mitigated, not closed; see [docs/notes.md](notes.md)).** In the after-Plan-2 benchmark, 16 concurrent uploads including 1 GB objects were killed at 256 MiB / 1 CPU. Kernel report: `sock 248016896` (TCP receive buffers charged to the container), `anon 5558272`, dirty + writeback 12.7 MB. The server now sets `SO_RCVBUF`/`SO_SNDBUF` on API and website connections (`MUCKET_SOCKET_BUFFER`, default 256 KiB, `0` = autotuning). Measured at 256 MiB / 1 CPU, n = 1 ([docs/benchmarks.md](benchmarks.md#socket-buffer-cap-2026-11-27)): at the 256 KiB default the size mix passes (`sock` peak 7.9 MiB; still killed at `0`) and 5 MB PUT at 128 in flight passes (63 MiB = 128 × 512 KiB), throughput unchanged within noise. 1 MiB was rejected: it passed the size mix (29.5 MiB) but 5 MB PUT c128 was killed (`sock` 245 MiB = 128 × 2 MiB). Remaining exposure: connections × 2 × `socket_buffer` per direction, 512 MiB receive at 1,024 connections; since Plan 6 the default connection budget is half the memory limit over the applied receive buffer, within 32 to 1,024 (256 at 256 MiB with the default `socket_buffer`), so receive buffers stay within half the limit. This probe never measured socket memory: `memory.stat` `kernel` excludes it; `scripts/bench.sh` now samples `sock`.

## Method

- `scripts/spec-probe.sh` builds the image if missing (`scripts/docker-build.sh`) and `mucket-bench` in release mode, then for each memory limit in `512 256 128 96 64 48 32 24 16` MiB runs each workload in a **fresh container and named volume** with `--memory=<M> --memory-swap=<M> --cpus=1`, test credentials in the environment, port 9000 published on 127.0.0.1. Each workload stops descending two limits after its first failure. Then the small- and medium-object workloads are repeated at the smallest all-pass limit (96 MiB) with `--cpus` 0.25, 0.5, 1 and 2.
- A workload **passes** when every `mucket-bench` step exits 0 (no request errors, every GET body the right length, CRC32 checked on every 16th GET and every large GET), the container is still running, and it stops cleanly with exit 0. OOM kills are read from `docker inspect` (`.State.OOMKilled`, exit 137); the restart count is recorded (always 0: no restart policy, so an OOM kill ends the run instead of hiding behind a restart).
- **Memory** is read from the container's cgroup v2 directory on the host (`/sys/fs/cgroup/<path from /proc/<pid>/cgroup>`; nothing can be read from inside a `scratch` image): `memory.peak` (exact, but includes page cache and the runtime's setup; it is reset when a restarted container gets a new cgroup, so runs with a restart take the maximum over segments; it is lost when the container is OOM-killed, shown as 0), plus `memory.stat` `anon`/`kernel` and the process's thread count sampled every 0.2 s (misses shorter spikes). **CPU seconds** are `cpu.stat` `usage_usec`, summed over segments.
- Workloads (exactly as briefed): idle 30 s; small objects 20,000 × 4 KiB PUT then GET at concurrency 32; medium 500 × 1 MiB PUT then GET at 16; large one 1 GiB PUT, one 1 GiB GET, delete, then 4 concurrent 256 MiB PUTs (skipped if `/` has < 3 GB free; never skipped here); high concurrency 1,000 × 4 KiB PUT then 30 s of GETs over 256 connections; listing 100,000 × 4 KiB keys written at concurrency 64 (stopped at 10,000 to measure SQLite), then ListObjectsV2 with `max-keys=1000` without a delimiter, with `/` (100 pages of keys), and with `/` from the bucket root (one common prefix); restart: stop/start with the 100k keys, time to ready and healthy, one more full listing.
- Re-run: `scripts/spec-probe.sh` (about 2 h); see its header for `MEM_LIMITS`, `WORKLOADS`, `PHASES`, `CPU_MEM`, `CPU_LIST`. Results land in `dist/spec-probe-<UTC time>/results.{jsonl,csv}` with per-step `mucket-bench` JSON and container logs.

## Environment

- Host: AWS EC2 m6a.4xlarge, AMD EPYC 7R13, 16 vCPUs, 61 GiB RAM; kernel 7.0.0-1014-aws; host `vm.dirty_ratio` 20, `vm.dirty_background_ratio` 10.
- Docker 29.8.1, overlayfs storage driver, cgroup v2 with the systemd driver; volumes on ext4 on the **EBS root volume** (`Amazon Elastic Block Store`, 256 GB, NVMe-attached; type and provisioned IOPS/throughput not readable without the AWS API). EBS is network-attached: every write and fsync is a round trip to the storage service. ~125–140 MiB/s sequential, the bound for every large transfer below.
- Image `mucket:dev` 18,247,132 bytes, shipped config (fsync on, text logs at info, one log line per request).
- **Client and server share the host** and talk over loopback through Docker's port publishing; `mucket-bench` itself is not CPU-limited and competes with the container for the host's CPUs only when the container is allowed more than it uses.

## Results

### Memory search (`--cpus=1`)

`peak` = cgroup `memory.peak` (MiB, includes page cache; 0 = lost to an OOM kill); `anon+kern` = sampled peak of anon + kernel memory (MiB); `threads` = sampled peak thread count; `cpu` = CPU seconds.

| Limit | Workload | Result | peak | anon+kern | anon | threads | cpu |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 512 | idle | pass | 7 | 1.4 | 1.0 | 3 | 0.1 |
| 512 | small | pass | 138 | 43.3 | 13.4 | 36 | 25.9 |
| 512 | medium | pass | 513 | 23.5 | 9.4 | 19 | 3.6 |
| 512 | large | pass | 512 | 21.2 | 6.2 | 6 | 8.3 |
| 512 | highconc | pass | 33 | 21.4 | 15.2 | 77 | 31.1 |
| 512 | listing | pass | 512 | 138.0 | 9.7 | 101 | 108.4 |
| 512 | restart | pass | 8 | 6.3 | 5.8 | 4 | 1.0 |
| 256 | idle | pass | 7 | 1.4 | 1.0 | 3 | 0.1 |
| 256 | small | pass | 134 | 43.6 | 13.5 | 43 | 26.0 |
| 256 | medium | pass | 257 | 16.9 | 8.0 | 19 | 4.0 |
| 256 | large | pass | 256 | 14.2 | 6.1 | 6 | 8.2 |
| 256 | highconc | pass | 32 | 19.1 | 12.6 | 104 | 31.1 |
| 256 | listing | pass | 256 | 129.7 | 9.3 | 83 | 107.3 |
| 256 | restart | pass | 8 | 6.6 | 6.2 | 3 | 0.9 |
| 128 | idle | pass | 8 | 1.4 | 1.0 | 3 | 0.1 |
| 128 | small | pass | 128 | 43.9 | 13.7 | 55 | 26.1 |
| 128 | medium | pass | 128 | 12.4 | 7.0 | 21 | 4.1 |
| 128 | large | pass | 128 | 10.7 | 6.3 | 6 | 8.0 |
| 128 | highconc | pass | 31 | 17.3 | 12.1 | 63 | 31.1 |
| 128 | listing | pass | 128 | 97.8 | 9.9 | 80 | 107.8 |
| 128 | restart | pass | 8 | 6.2 | 5.8 | 3 | 0.9 |
| 96 | idle | pass | 7 | 1.4 | 1.0 | 3 | 0.1 |
| 96 | small | pass | 96 | 41.3 | 13.4 | 39 | 26.6 |
| 96 | medium | pass | 96 | 12.0 | 7.0 | 20 | 4.1 |
| 96 | large | pass | 96 | 10.1 | 6.2 | 6 | 8.0 |
| 96 | highconc | pass | 34 | 23.8 | 16.7 | 110 | 31.1 |
| 96 | listing | pass | 96 | 80.5 | 9.6 | 69 | 105.4 |
| 96 | restart | pass | 12 | 6.2 | 5.7 | 3 | 1.0 |
| 64 | idle | pass | 7 | 1.4 | 1.0 | 3 | 0.1 |
| 64 | small | pass | 64 | 41.3 | 13.6 | 42 | 26.6 |
| 64 | medium | pass | 64 | 12.2 | 8.4 | 20 | 4.1 |
| 64 | large | **OOM** (1 GiB PUT) | 0 | 4.7 | 2.2 | 3 | – |
| 64 | highconc | pass | 32 | 21.6 | 15.2 | 85 | 31.1 |
| 64 | listing | pass | 64 | 49.5 | 9.3 | 70 | 103.3 |
| 64 | restart | pass | 8 | 6.2 | 5.7 | 3 | 0.9 |
| 48 | idle | pass | 7 | 1.4 | 1.0 | 3 | 0.1 |
| 48 | small | pass | 48 | 40.7 | 13.6 | 48 | 26.3 |
| 48 | medium | pass | 48 | 12.8 | 10.5 | 19 | 4.1 |
| 48 | large | **OOM** (1 GiB PUT) | 0 | 4.2 | 2.3 | 3 | – |
| 48 | highconc | pass | 32 | 21.9 | 15.6 | 88 | 31.1 |
| 48 | listing | pass | 48 | 39.2 | 9.8 | 81 | 105.5 |
| 48 | restart | pass | 8 | 6.2 | 5.7 | 3 | 1.0 |
| 32 | idle | pass | 8 | 1.4 | 1.0 | 3 | 0.1 |
| 32 | small | **OOM** (GETs) | 0 | 29.1 | 13.4 | 36 | – |
| 32 | medium | pass | 32 | 10.9 | 8.1 | 19 | 4.1 |
| 32 | large | **OOM** (1 GiB PUT) | 0 | 4.0 | 2.3 | 3 | – |
| 32 | highconc | pass | 32 | 19.3 | 12.7 | 109 | 31.0 |
| 32 | listing | pass | 32 | 27.2 | 9.1 | 72 | 105.8 |
| 32 | restart | pass | 8 | 6.3 | 5.9 | 4 | 0.9 |
| 24 | idle | pass | 7 | 1.4 | 1.0 | 3 | 0.1 |
| 24 | small | **OOM** (GETs) | 0 | 23.0 | 13.2 | 38 | – |
| 24 | medium | pass | 24 | 11.2 | 9.3 | 20 | 4.1 |
| 24 | highconc | **OOM** (GETs) | 0 | 20.5 | 14.0 | 117 | – |
| 24 | listing | pass | 24 | 20.5 | 9.3 | 68 | 107.4 |
| 24 | restart | pass | 8 | 6.4 | 6.0 | 3 | 1.0 |
| 16 | idle | pass | 7 | 1.4 | 1.0 | 3 | 0.1 |
| 16 | small | **OOM** (GETs) | 0 | 14.6 | 9.4 | 35 | – |
| 16 | medium | pass | 16 | 10.1 | 7.5 | 20 | 4.1 |
| 16 | highconc | **OOM** (GETs) | 0 | 6.6 | 3.2 | 35 | – |
| 16 | listing | **OOM** (writing keys 10k–100k) | 16 | 14.7 | 8.9 | 69 | 11.3 |

Throughput was the same at every passing limit except where page cache helped: small PUT ~220–240 req/s; small GET ~3,500 req/s; 1 MiB PUT ~140 MiB/s; 1 MiB GET 511 MiB/s at 512 MiB (from cache), 129 MiB/s below; 1 GiB PUT 138 MiB/s, GET 126 MiB/s; 256-connection 4 KiB GETs ~3,800 req/s, p99 ~104 ms; listing 100 pages of 1,000 keys in ~1 s (p50 9–12 ms per page), the root delimiter listing in 1.5 ms.

SQLite size: 2,797,568–2,826,240 bytes at 10,000 objects and 27,664,384–27,926,528 bytes at 100,000 objects across the nine runs.

### CPU comparison (96 MiB)

| `--cpus` | Workload | PUT | GET | anon+kern | cpu |
| --- | --- | --- | --- | --- | --- |
| 0.25 | small | 235 req/s, p99 190 ms | 758 req/s, p50 6.8 ms, p99 96 ms | 41.6 | 26.6 |
| 0.5 | small | 238 req/s, p99 147 ms | 1,582 req/s, p50 6.0 ms, p99 81 ms | 41.4 | 26.4 |
| 1 | small | 237 req/s, p99 145 ms | 3,194 req/s, p50 6.0 ms, p99 51 ms | 41.2 | 26.3 |
| 2 | small | 237 req/s, p99 145 ms | 3,466 req/s, p50 10.0 ms, p99 35 ms | 41.1 | 28.6 |
| 0.25 | medium | 47.6 MiB/s, p99 496 ms | 96.7 MiB/s, p99 287 ms | 17.8 | 4.0 |
| 0.5 | medium | 97.1 MiB/s, p99 275 ms | 166.3 MiB/s, p99 165 ms | 14.5 | 3.9 |
| 1 | medium | 137.8 MiB/s, p99 157 ms | 129.0 MiB/s, p99 162 ms | 13.5 | 4.0 |
| 2 | medium | 139.4 MiB/s, p99 246 ms | 128.4 MiB/s, p99 160 ms | 12.4 | 4.4 |

Every run passed. The 1 MiB GETs at 0.5 CPU beating 1 and 2 CPUs is page-cache luck, not CPU: at ≥ 1 CPU both directions sit at the disk's bandwidth.

### Validation of the minimum spec (128 MiB, 0.25 CPU, whole workload set)

Every workload passed with no OOM kill (`MEM_LIMITS=128 CPUS=0.25 PHASES=memory scripts/spec-probe.sh`):

| Workload | Result | peak | anon+kern | threads | cpu | Throughput |
| --- | --- | --- | --- | --- | --- | --- |
| idle | pass | 7 | 1.4 | 3 | 0.1 | – |
| small | pass | 128 | 43.1 | 37 | 26.4 | PUT 236 req/s; GET 747 req/s, p99 97 ms |
| medium | pass | 131 | 17.5 | 20 | 4.0 | PUT 47 MiB/s; GET 91 MiB/s |
| large | pass | 129 | 13.2 | 7 | 8.1 | 1 GiB PUT 83 MiB/s, GET 117 MiB/s; 4 × 256 MiB PUT 84 MiB/s |
| highconc | pass | 31 | 20.8 | 73 | 8.6 | 798 req/s, p99 501 ms |
| listing | pass | 128 | 98.0 | 78 | 105.4 | 1,000-key page p99 68–74 ms (vs 11–16 ms at 1 CPU) |
| restart | pass | 8 | 6.6 | 3 | 1.0 | – |

(`peak` a few MiB above the limit is what `memory.peak` reported; not investigated.)

## Not measured

- Memory or CPU under sustained mixed traffic for hours (fragmentation, allocator growth); the longest run was ~9 minutes.
- More than 256 concurrent connections (the cap is 1,024), large objects at high concurrency, multipart uploads, range GETs, versioned buckets, deletes at scale, many buckets.
- Startup GC deleting many orphaned blobs (all blobs here were younger than the 1-hour grace period), and recovery after a crash rather than a clean stop.
- Listings needing SQLite temp storage (sorts), deep key hierarchies, long keys or large user metadata.
- **Local NVMe / any non-network disk** (all numbers here are on network-attached EBS), other EBS types, network filesystems, other filesystems than ext4, other kernels or `vm.dirty_*` settings (finding 1 depends on them), cgroup v1, arm64.
- Client on a separate host or over a real network; TLS termination in front of Mucket.
- A full `scripts/spec-probe.sh` run takes about 2 h, beyond the 30-minute limit on benchmark runs; it now stops at `MAX_MINUTES` (default 30) and records the probes it skipped. Subset with `MEM_LIMITS`, `WORKLOADS` and `PHASES`.
- The effect of request logging volume (one line per request to stdout) on CPU at high request rates.
