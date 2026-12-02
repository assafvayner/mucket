# PUT/GET benchmarks

Throughput and latency of the Mucket container at the recommended spec (256 MiB, 1 CPU) and on a ladder of other specs, measured with `scripts/bench.sh` and `mucket-bench` (`bench/`). It refines [docs/sizing.md](sizing.md); known issues that are deliberately not being fixed are in [docs/notes.md](notes.md).

> **Keep-alive latency caveat (2026-11-28).** Every measurement below predates `TCP_NODELAY` on API connections. Before it, a response whose head and body left in separate writes waited for the client's delayed ACK: 38–40 ms per sequential GET of a 5 KB object on one keep-alive connection (measured in the Plan 4 review). Latencies and small-object request rates measured over keep-alive connections may include that delay; they have not been rerun.

> **Storage caveat.** All data lived on an **AWS EBS volume** (network-attached block storage, `Amazon Elastic Block Store`, 256 GB, NVMe-attached, ext4). Every disk write and every fsync is a network round trip. The ~230 PUT/s ceiling for small objects (fsync latency) and the ~120–140 MiB/s ceiling for large objects (EBS throughput) are properties of this volume, not of Mucket: on local NVMe/SSD both will be different (not measured). Volume type, provisioned IOPS and throughput could not be read without AWS credentials.

## Readiness check (2026-12-02)

Image `mucket:dev` built from 217fcbe, 256 MiB / 1 CPU, fsync on unless stated, same EBS host. The host was shared with another workload (load average 3–15), so every comparison below is an A/B run interleaved in the same window, not against the numbers further down.

**`PHASES=REBENCH`** (one run, 22:48–22:59 UTC, nothing skipped, 0 errors; `dist/bench-20261202T224847Z`): the size-mix writes that were OOM-killed after Plan 2 completed (8.7 req/s, 85.7 MiB/s, anon peak 7 MiB). Its 5 MB put c8 (54 MiB/s) and multipart part concurrency 4/8 (72/69 MiB/s) were not reproduced by the A/B below and are host noise. Its 5 KB put c32 with fsync off (1,434 req/s, against 1,863 after Plan 2) was re-run in the second A/B below.

**A/B, Plan 2 image (2a49aa3) against 217fcbe**, alternating, 3 runs each (`PHASES="custom MP"`, `SIZES="5000 5000000"`, `CONCURRENCIES="8 32"`, `OPS="put get"`, `MULTIPART_PART_CONCURRENCIES=4`; `dist/bench-20261202T2302*` to `T2321*`), range over the 3 runs:

| Cell | 2a49aa3 | 217fcbe |
| --- | --- | --- |
| 5 KB get c8 (cached) | 3,781–3,951 req/s | 3,008–3,048 req/s |
| 5 KB get c32 (cached) | 3,472–3,864 req/s, p90 6–15 ms | 3,096–3,139 req/s, p90 50 ms |
| 5 MB get c8 (cached) | 591–598 MiB/s | 553–557 MiB/s |
| 5 MB get c32 (cached) | 1,077–1,087 MiB/s | 1,083–1,104 MiB/s |
| 5 KB put c8 / c32 | 249–251 / 224–251 req/s | 247–250 / 246–247 req/s |
| 5 MB put c8 / c32 | 120–121 / 117–118 MiB/s | 121–122 / 117–120 MiB/s |
| 1 GB multipart put, part concurrency 4 | 140 MiB/s | 139 MiB/s |
| GET of that object | 128 MiB/s | 128 MiB/s |

A second A/B the same way (`FSYNC=off`, `SIZES=5000`, `CONCURRENCIES=32`, `OPS=put`, `MULTIPART_PART_CONCURRENCIES=8`; the multipart cell itself runs with fsync on):

| Cell | 2a49aa3 | 217fcbe |
| --- | --- | --- |
| 5 KB put c32, fsync off | 1,714–1,869 req/s | 1,527–1,537 req/s |
| 1 GB multipart put, part concurrency 8 | 138–139 MiB/s | 137 MiB/s |

- **Regression: CPU-bound small-object requests are slower**: cached 5 KB GETs about 20 %, 5 KB PUTs with fsync off about 15 %. Small cached GETs (CPU-bound at 100 % in both), and p90 at c32 rose from 6–15 ms to 50 ms, the size of a delayed-ACK stall under CPU saturation. It is about 65 µs more server CPU per request; 2a49aa3 predates versioning and all IAM and bucket-policy evaluation (Plans 3–4), which every request now runs. Not bisected (255 commits); the cause of the p90 rise is not investigated. On an idle server, 20 sequential anonymous GETs of a 5 KB object on one keep-alive connection (curl) took 0.5 ms each after the first (1.3 ms).
- Every fsync- or EBS-bound cell measured is unchanged.

## After Plan 2 (2026-11-27)

A rebench of `main` at 2a49aa3 (multipart upload, CopyObject, CRC64NVME computed on every PutObject, and hyper's read buffer / write queue and request head capped at 64 KiB in `crates/mucket/src/server.rs`), plus the first multipart measurements. Everything below *After Plan 2* is the **baseline** (pre-Plan-2) and is kept unchanged.

> **Same EBS caveat.** Same host, same EBS volume: every disk write and fsync is a network round trip, and the fsync-bound and throughput-bound ceilings are properties of this volume, not of Mucket.
>
> **Every number in this section is a single run (n = 1).** The baseline's 3-run cells spread up to 4 % on stable cells (26 % on 5 MB mixed; 24 % on the ladder's 5 MB GET at the same spec). A difference smaller than that spread is reported as *within noise*, not as a regression or an improvement.

### Headline

- **No throughput regression on any EBS-bound cell** (5 KB PUT, 5 MB PUT, 1 GB PUT and GET): all within noise.
- **Memory per in-flight 5 MB PUT fell from ~0.9 MiB to ~0.4 MiB** (anon 138 → 47 MiB at 128 in flight). The 64 KiB cap does what it was meant to.
- **Cost of the cap:** 5 MB GETs served from the page cache (CPU-bound) ran at 1,111 MiB/s against 1,262 (−12 %, server CPU per GiB +13 %). That is outside the baseline's 1 % 3-run spread, but n = 1 and the ladder's cell at the same spec measured 1,137 (24 % spread), so it is likely but not proven. Server CPU per GiB for 1 GB PUT is +17 % and for 1 GB GET +6 %. Neither costs 1 GB throughput, because those cells are EBS-bound with the CPU at 29–42 % of its quota.
- **1 GB multipart upload in 8 MiB parts:** 140 MiB/s at 1 part in flight (the tool's default), and 125 MiB/s at 4 and at 8, against 128 MiB/s for a single-stream PUT. CompleteMultipartUpload took 24–25 ms on the server. GET of the multipart object ran at 128 MiB/s, against 126 for a single-blob object.
- **New defect: OOM kill at 256 MiB.** The size-mix write workload (16 in flight, 1 % of objects 1 GB) was OOM-killed after ~101 s. The kernel charged **237 MiB of socket buffers** (`sock 248016896`) to the container. Anon memory was only 5.3 MiB and dirty + writeback pages 12 MiB. See *Defects (after Plan 2)*; mitigated afterwards, see *Socket buffer cap*.

### Method deltas

- Image `mucket:dev` `sha256:f1740f95…`, 19,447,541 bytes, built 2026-11-27T14:30:26Z from 2a49aa3 (committed 14:28:11Z). `mucket-bench` was built from the same commit.
- `scripts/bench.sh` gained a preset, `PHASES=REBENCH`, which runs the cells in priority order. At 256 MiB / 1 CPU with fsync on: 5 KB put and get at c32; 5 MB put c32, get c32, mixed c128 (same read group); 1 GB put and get at c1, 4 objects each (the arrangement of the baseline's 128 / 125 MiB/s headline); 5 MB put c128; MP; the size-mix writes (180 s, 500 keys, c16, no read phase: `MIX_READS=0`); 5 KB put c32 with fsync off; 5 MB put c8 last. MP now runs one 1 GB multipart PUT per `MULTIPART_PART_CONCURRENCIES` (default `1 4 8`), then one GET of the first object with CRC32 over the whole body. It saves the server's POST log lines (Create/Complete, with `duration_ms`) to `logs/MP-posts.log`.
- **Time box:** one measurement run, `MAX_MINUTES=30`, **14:39:17–14:48:12 UTC (8 min 55 s)**. Nothing was skipped by the deadline. Before it: a dry run with `MAX_MINUTES=0` (no load; every step recorded as skipped) and a 31-second MP pre-flight with `MAX_MINUTES=2` (14:38:37–14:39:08). The pre-flight's numbers are not reported.
- **CPU per GiB** = server `cpu.stat` seconds ÷ GiB moved by successful requests. The baseline's values come from `dist/bench-main/results.jsonl` (the same fields).
- **Socket memory** is not sampled by the script: `memory.stat` `kernel` excludes `sock`. "Unaccounted" below is `memory.current − anon − kernel − file`, peak over the run's 0.2 s samples, which is `sock` plus small terms. The kernel's OOM report gives the exact `sock` value at the kill.
- Data: `dist/bench-plan2/`. The container log of the killed group is `logs/M-256m-1c-mix{,.tail}.log`.

### The run (256 MiB / 1 CPU, n = 1)

| # | Cell | req/s | MiB/s | p50 / p99 | srv CPU | CPU s/GiB | anon peak MiB | unaccounted peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 5 KB put c32 | 240 | 1.1 | 133 / 143 ms | 22 % | | 4.9 | 3 |
| 2 | 5 KB get c32 (cached) | 3,923 | 18.7 | 4.5 / 52.7 ms | 100 % | 63.0 | 12.5 | 3 |
| 3 | 5 MB put c32 | 24.8 | 118.1 | 1,377 / 2,109 ms | 58 % | 5.76 | 11.9 | 26 |
| 4 | 5 MB get c32 (cached) | 233 | 1,111 | 129 / 173 ms | 100 % | 1.06 | 7.3 | 3 |
| 5 | 5 MB mixed 80/20 c128 | 35.6 | 169.6 | 839 ms / 20.3 s | 44 % | | 41.7 | 132 |
| 6 | 1 GB put c1 (4 objects) | 0.13 | 128.2 | 7.63 / 7.69 s | 42 % | 3.33 | 1.6 | 2 |
| 7 | 1 GB get c1 (4 keys, from EBS) | 0.13 | 125.6 | 7.63 / 7.63 s | 30 % | 2.42 | 4.4 | 2 |
| 8 | 5 MB put c128 | 22.9 | 109.1 | 4,960 / 7,799 ms | 60 % | 6.41 | 47.2 | 39 |
| 9 | 1 GB multipart put, part concurrency 1 | | 139.9 | 6.82 s | 46 % | 3.40 | 1.6 | 8 |
| 10 | GET of that multipart object (from EBS) | | 127.8 | 7.46 s | 32 % | 2.59 | 1.7 | 1 |
| 11 | 1 GB multipart put, part concurrency 4 | | 125.1 | 7.62 s | 45 % | 3.75 | 2.5 | 8 |
| 12 | 1 GB multipart put, part concurrency 8 | | 125.0 | 7.63 s | 48 % | 3.94 | 3.9 | 4 |
| 13 | size mix writes c16, 500 keys, 180 s | — | — | — | — | | 7 | **237 → OOM kill** |
| 14 | 5 KB put c32, fsync off | 1,863 | 8.9 | 5.4 / 78.8 ms | 100 % | | 6.1 | 3 |
| 15 | 5 MB put c8 | 25.2 | 120.2 | 350 / 508 ms | 57 % | 5.56 | 3.8 | 24 |

Errors: 0 in every cell except 13. The client still counted 1,597 successes before the kill, including 4 × 1 GB with p50 46 s. Its 504,643 `transport` errors came after the kill: the client kept issuing requests to the dead endpoint for the rest of the 180 s (its 6.6 client cores in that cell are that loop). Every 1 GB cell was within 1 % of its disk-bound rate, and its disk reads or writes equal the bytes moved (`io.stat`).

### Before / after (256 MiB / 1 CPU, fsync on)

| Cell | Before (runs, spread) | After (n = 1) | Change | Verdict |
| --- | --- | --- | --- | --- |
| 5 KB PUT c32 | 235 req/s (3, 1 %), p99 256 ms | 240 req/s, p99 143 ms | +2 % | within noise |
| 5 KB GET c32 (cached) | 3,554 req/s (3, 4 %); 69–72 CPU s/GiB | 3,923 req/s; 63 CPU s/GiB | +10 % | above the spread, n = 1: possibly faster, not claimed |
| 5 MB PUT c32 | 117 MiB/s (3, 4 %); 5.1–5.3 CPU s/GiB | 118 MiB/s; 5.8 CPU s/GiB | +1 % (CPU +8–14 %) | within noise; CPU higher, EBS-bound |
| 5 MB GET c32 (cached) | 1,262 MiB/s (3, 1 %); 0.93–0.94 CPU s/GiB | 1,111 MiB/s; 1.06 CPU s/GiB | **−12 %** (CPU +13 %) | likely cost of the 64 KiB write queue (one flush per 64 KiB). Ladder cell at the same spec: 1,137 (2 runs, 24 %) |
| 5 MB GET c32 (cold) | 667 MiB/s (3, 4 %) | not measured | | left out of the preset (see *Not measured*) |
| 1 GB PUT c1 (4 objects) | 128 MiB/s (1); 2.85 CPU s/GiB (ladder 2.78–2.89) | 128.2 MiB/s; 3.33 CPU s/GiB | 0 % (CPU +17 %) | within noise; CPU includes the new CRC64NVME |
| 1 GB GET c1 (4 keys) | 125 MiB/s (1); 2.29 CPU s/GiB (ladder 2.23–2.24) | 125.6 MiB/s; 2.42 CPU s/GiB | 0 % (CPU +6 %) | within noise |
| 5 MB PUT c128: anon peak | 138 MiB (108 MiB/s) | 47 MiB (109 MiB/s) | −66 % | improvement (far beyond any spread) |
| 5 MB mixed 80/20 c128 | 153 MiB/s, PUT p50 11.5 s / p99 19.8 s | 170 MiB/s, PUT p50 14.7 s / p99 20.7 s | | collapse unchanged |
| 5 KB PUT c32, fsync off | 1,587 req/s (1) | 1,863 req/s | +17 % | both n = 1: possibly faster, not claimed |
| Size-mix writes c16 | 123 MiB/s, p99 6.0 s (1) | OOM-killed after ~101 s | | **new defect** |

### Memory per in-flight upload

| 5 MB PUT | c8 | c32 | c128 | Slope c32 → c128 |
| --- | --- | --- | --- | --- |
| anon peak, before | 11 MiB | 54 MiB | 138 MiB | 0.88 MiB per request |
| anon peak, after | 3.8 MiB | 11.9 MiB | 47.2 MiB | **0.37 MiB per request** |
| unaccounted (≈ socket buffers) peak, before | 19 MiB | 36–46 MiB (3 runs) | 54 MiB | |
| unaccounted peak, after | 24 MiB | 26 MiB | 39 MiB | |

The 64 KiB cap cuts anon memory per in-flight multi-MB upload by ~60 %. The remaining ~0.37 MiB per request was not broken down. `BlobWriter`'s tokio file buffer, which is unchanged (see [docs/notes.md](notes.md)), is the obvious candidate. Multipart parts behave the same way: anon peaked at 1.6 / 2.5 / 3.9 MiB with 1 / 4 / 8 parts in flight. Extrapolated to the 1,024-connection cap: ~0.4 GiB of anon memory, against ~1 GiB before. That is still above 256 MiB, and the extrapolation is not measured. Kernel socket memory is not bounded by the cap and is now the larger term under load (next sections).

### 1 GB multipart, 8 MiB parts (119 parts + 1)

| | Part concurrency 1 (tool default) | 4 | 8 | Single-stream PUT |
| --- | --- | --- | --- | --- |
| Throughput | 139.9 MiB/s (6.82 s) | 125.1 MiB/s (7.62 s) | 125.0 MiB/s (7.63 s) | 128.2 MiB/s (4 objects); 136–140 MiB/s for one object in the baseline ladder |
| Server CPU per GiB | 3.40 s | 3.75 s | 3.94 s | 3.33 s |
| Anon peak / dirty + writeback peak | 1.6 / 8 MiB | 2.5 / 27 MiB | 3.9 / 55 MiB | 1.6 / 102 MiB |
| CreateMultipartUpload / CompleteMultipartUpload (server `duration_ms`) | 4 / 25 ms | 5 / 24 ms | 3 / 25 ms | |

- Multipart costs no throughput. One object at part concurrency 1 matches the single-object baseline (136–140 MiB/s for one 1 GB object, which partly fits in dirty page cache). More parts in flight buy nothing on this EBS-bound volume.
- **Complete is small:** 24–25 ms for 120 parts. It copies no bytes. The 25 ms was not broken down; it is in the range of a few fsync round trips on this volume.
- GET of the multipart object (CRC32 over all of it): 127.8 MiB/s, 2.59 CPU s/GiB, from EBS. GET of single-blob 1 GB objects: 125.6 MiB/s, 2.42 CPU s/GiB. Within noise.
- **Ranged GET across a part boundary: not run.** `mucket-bench` has no range option, and the tool was not extended for it.

### Bottlenecks (after Plan 2)

Unchanged from the baseline. Small PUTs are bound by fsync on EBS (CPU 22 %). Large PUTs and GETs from disk are bound by EBS throughput (CPU 29–60 %). Small and cached 5 MB GETs are bound by the server CPU (100 %). The client used ≤ 1.1 cores. Plan 2 moved CPU per byte up on large transfers (CRC64NVME on PUT, 64 KiB reads and flushes), which is invisible where EBS is the limit and shows on the CPU-bound cached 5 MB GET.

### Defects (after Plan 2)

1. **OOM kill at 256 MiB from socket buffer memory (new; mitigated, see *Socket buffer cap* below).** The size-mix write run (`--size-mix 5000:70,5000000:25,64000000:4,1000000000:1`, 500 keys, c16) was OOM-killed ~101 s into 180 s (exit 137, `OOMKilled=true`). Kernel OOM report: `memory: usage 262152kB, limit 262144kB`, `anon 5558272`, `file 12800000`, `file_dirty 9437184`, `file_writeback 3297280`, **`sock 248016896`**, `Killed process 1024295 (mucket) … anon-rss:5428kB`. The memory went to **TCP receive buffers** of the server's connections, charged to the container's cgroup: 16 uploads of up to 1 GB, sent over loopback faster than the server writes them to EBS. That memory is outside anon, outside the 64 KiB hyper cap, and not reclaimable. The samples show it rising from ~40 to 226 MiB over the last 40 s. The container log has nothing after startup (`dist/bench-plan2/logs/M-256m-1c-mix.log`; the per-request tail is in `.tail.log`). Before Plan 2 the same workload already reached **158–164 MiB** of this unaccounted memory (`dist/bench-main/runs/0051…`, `0052…`), without a kill. So the risk predates the 64 KiB cap; whether the cap made it worse cannot be separated from run-to-run variation with n = 1. Other cells also show it: 5 MB mixed c128 132 MiB (73 before), 64 MB sustained c4 126 MiB (before). The host's `net.ipv4.tcp_rmem` maximum is 32 MiB per socket; the container network namespace's value was not read. Throughput up to the kill (~91 MiB/s over the first 100 s, against 114 for the same span before) is not comparable: the run is bursty (baseline CV 0.78) and was cut short.
2. **5 MB mixed c128 latency collapse persists** (baseline defect 1): PUT p50 14.7 s, p99 20.7 s, 2.1 GiB read back from EBS in 26 s.
3. No other errors, hangs or exits: every other group stopped cleanly with exit 0. Multipart had no failures.

### Not measured (after Plan 2)

- **Nothing was skipped by the time box** (the run used 9 of its 30 minutes).
- 5 MB cold GET (baseline 667 MiB/s): left out of the `REBENCH` preset by mistake, so no comparison. 1 GB GET is the from-EBS read check that was run.
- Size-mix writes: lost to the OOM kill. The read phase was not planned.
- Ranged GET across a part boundary: the tool has no range option.
- Any repeat: no spread exists for this section's numbers.
- 5 MB PUT above 128 in flight with the connection budget — owner check: `PHASES=custom SPECS=256:1 SIZES=5000000 CONCURRENCIES=512 OPS=put MAX_MINUTES=10 scripts/bench.sh`; expected: no OOM kill, 0 errors, `sock` peak ≤ 134 MiB.
- 5 KB GET on one keep-alive connection since `TCP_NODELAY` (landed after the Plan 4 numbers; every keep-alive latency figure here predates it) — owner-run, inside the 30-minute box: `PHASES=custom SPECS=256:1 SIZES=5000 CONCURRENCIES=1 OPS=get MAX_MINUTES=30 scripts/bench.sh`; expected: well under the 38–40 ms per request measured before.

### Socket buffer cap (2026-11-27)

Fix for defect 1 above: `SO_RCVBUF` / `SO_SNDBUF` set on the listening socket from the new setting `MUCKET_SOCKET_BUFFER` (default 256 KiB, Linux applies 512 KiB; `0` = autotuning, the previous behaviour). 1 MiB was the first candidate default and was rejected on the c128 result below. See [docs/notes.md](notes.md#socket-receive-buffers-can-oom-kill-a-256-mib-container).

> Same EBS caveat (every disk write and fsync is a network round trip) and **n = 1 for every cell**; within ~4 % is noise. **Loopback caveat:** client and server share the host, so RTT is ~0 and a fixed buffer costs nothing here. Over a real link one connection is capped at roughly buffer / RTT (256 KiB default at 50 ms ≈ 5 MiB/s; 1 MiB ≈ 20 MiB/s).

**Method.** Image `mucket:sockbuf` `sha256:f1a2a93f…`, 19,432,970 bytes, built from bb85524; `mucket-bench` from the same tree. `scripts/bench.sh` gained `PHASES=SOCKBUF` (size-mix writes, then 1 GB put/get c1 × 4, 5 MB put c32 and c128, MP at part concurrency 8), `SOCKET_BUFFER` (passed to every container as `MUCKET_SOCKET_BUFFER`), and `sock` plus `memory.current` in the 0.2 s samples (`sock_peak_mib`, `current_peak_mib` in `results.jsonl`). **Time box:** one 30-minute box, 19:35:26–20:05:26 UTC; measuring took 19:35:26–19:53:02 (17 min 36 s) in three script runs: the `SOCKBUF` preset (19:35–19:41), then, after the c128 kill, follow-up cells at 256 KiB and `0` (19:41:53–19:46:37 and 19:48:14–19:53:02). Nothing planned was skipped. Data: `dist/bench-sockbuf{,-f1…-f8}/`.

| Cell (256 MiB / 1 CPU, fsync on) | After Plan 2 (autotuning) | **256 KiB (default)** | 1 MiB (rejected) | `0` (autotuning, this build) |
| --- | --- | --- | --- | --- |
| Size-mix writes c16, 500 keys, 180 s | OOM-killed ~101 s (`sock` 237 MiB) | **122.3 MiB/s, 0 errors**; `sock` peak 7.9 MiB | 122.7 MiB/s, 0 errors; `sock` 29.5 MiB | OOM-killed ~104 s (`sock 246231040`) |
| 1 GB PUT c1 (4 objects) | 128.2 MiB/s | 128.2 MiB/s | 128.3 MiB/s | |
| 1 GB GET c1 (4 keys, from EBS) | 125.6 MiB/s | 125.6 MiB/s | 125.6 MiB/s | |
| 5 MB PUT c32 | 118.1 MiB/s; unaccounted 26 MiB | 116.7 MiB/s; `sock` 15.9 MiB | 115.5 MiB/s (−2 %); `sock` 61.6 MiB | |
| 5 MB PUT c128 | 109.1 MiB/s; unaccounted 39 MiB | 109.0 MiB/s; `sock` 63.4 MiB | **OOM-killed within 0.2 s** (`sock 257294336`) | 108.0 MiB/s; `sock` 31.0 MiB |
| 1 GB multipart, 8 MiB parts, 8 in flight | 125.0 MiB/s (3rd object in its container) | 137.7 MiB/s (1st object) | 137.6 MiB/s (1st object) | |
| GET of that multipart object | 127.8 MiB/s (pc1 object) | 127.6 MiB/s | 126.5 MiB/s | |

- **Cell (a), the size mix:** fixed at both sizes: 0 errors, no kill, throughput as before Plan 2 (123 MiB/s). Memory was measured in detail at 1 MiB: `memory.peak` 259.7 MiB, which is the page cache filling the limit (`file` peak 238.9 MiB, dirty + writeback 86 MiB), anon 8.2 MiB, anon + kernel 21.8 MiB, `sock` 29.5 MiB. The control with `0` was killed like the original, so the fix, not run-to-run luck, made the difference.
- **Why 1 MiB was rejected: 5 MB PUT c128.** While EBS is the bottleneck every connection fills its whole buffer, so `sock` ≈ connections × 2 × `socket_buffer`: 61.6 MiB at c32 (32 × 2 MiB = 64), 63.4 MiB at c128 with 256 KiB (128 × 512 KiB = 64), and 128 × 2 MiB = 256 MiB at c128 with 1 MiB, the whole limit. Kernel report: `anon 8900608`, `file 540672`, `sock 257294336`. Autotuning keeps many short uploads small (31 MiB at c128) and lets few long ones grow large (the size mix), which is why the old behaviour failed the mix but passed c128.
- **Throughput:** no cell moved beyond noise at 1 MiB or 256 KiB. The multipart pc8 rise (125 → 138 MiB/s) is the arrangement, not the fix: here it was the container's first 1 GB object, which partly fits in dirty page cache, as pc1 (139.9) was in the After-Plan-2 run.
- **Not measured:** GET at high concurrency to slow readers (send buffers fill the same way); the size mix's read phase; anything over a non-loopback link; a repeat of any cell.

## Headline numbers (256 MiB, 1 CPU, fsync on, 1 client on the same host)

| Workload | Result | Runs | Limit |
| --- | --- | --- | --- |
| 5 KB PUT, 32 in flight | **235 req/s**, p50 135 ms, p99 256 ms | 3 (1 % spread) | fsync on EBS |
| 5 KB GET (in page cache), 32 in flight | **3,554 req/s**, p50 5.5 ms, p99 49 ms | 3 (4 %) | server CPU |
| 5 MB PUT, 32 in flight | **117 MiB/s** (24.6 req/s) | 3 (4 %) | EBS write throughput |
| 5 MB GET (in page cache), 32 in flight | **1,262 MiB/s** | 3 (1 %) | server CPU |
| 5 MB GET (evicted, from EBS), 32 in flight | **667 MiB/s** | 3 (4 %) | EBS read + CPU |
| 1 GB PUT / GET, 1 at a time | **128 / 125 MiB/s** (7.6 s each) | 1 | EBS throughput |
| Size mix (70 % 5 KB … 1 % 1 GB), writes, 16 in flight | 123 MiB/s, 12.9 req/s; p99 6.0 s | 1 | EBS write throughput |
| 5 KB PUT with `fsync = "off"` | 1,587 req/s (6.7×) | 1 | server CPU |

Errors: 0 in every one of the 251 measured runs (plus 50 at the superseded sizes). No container was OOM-killed at any spec, including 128 MiB.

**Recommendation: keep 256 MiB / 1 CPU.** Every write workload is on its plateau from 0.5 CPU at every memory size (EBS-bound), so writes alone would allow 256 MiB / 0.5 CPU; but reads are CPU-bound and have no plateau up to 4 CPUs, so the "smallest spec within 10 % of the plateau" does not exist for GETs, and 1 CPU doubles small-object GETs over 0.5 CPU (3,426 vs 1,513 req/s). 256 MiB is the practical memory floor; nothing below it is recommended. Details and what the truncated ladder leaves undecided are in *Conclusions*.

## What was measured, and what was not

The run was stopped by the owner before the end and time-boxed afterwards (see *Method*). Every number says how many runs it rests on.

| Part | Planned | Measured |
| --- | --- | --- |
| A: matrix at 256 MiB / 1 CPU, fsync on | 5 KB and 5 MB × concurrency 1, 8, 32, 128 × put / get (warm and cold) / mixed; 64 MB × 1, 4, 16 × put / get; 1 GB × 1, 4 × put / get | all cells once; concurrency-32 cells of 5 KB and 5 MB **3 times** |
| S: sustained writes (3 min; 12 × 1 GB) | 5 KB c32, 5 MB c16, 64 MB c4, 1 GB c2 | all once |
| M: size mix, writes then 80 % reads (3 min each) | c16 | both once |
| B: `fsync = "off"` | 5 KB and 5 MB × 8, 32 × put / get | all once |
| C: spec ladder (7 specs) × 3 repeats | 5 KB and 5 MB c32 put / get / mixed, 1 GB put + get | repeats 1 and 2 of every spec; repeat 3 only of 128 MiB / 0.25 (all cells) and 128 MiB / 0.5 (5 KB cells). Every other ladder cell has **2 runs** |
| 1 GB multipart, 8 MiB parts | not run in this round | multipart was not yet implemented (below) |
| EBS fsync / sequential-write probe | optional | **not run** (stopped before the driver was idle) |
| Supplementary: earlier sizes 4 KiB, 64 KiB, 1 MiB | superseded matrix | once each (appendix) |

Driver wall time: 95 minutes for this data set (09:48–11:23 UTC), plus 16 minutes for the superseded-size run and ~2 minutes validating the time box.

## Method

- `scripts/bench.sh` starts a **fresh container and named volume** (`mucket-bench-<random>-…`) per write cell and per read group (populate, then the reads), with `--memory=<M> --memory-swap=<M> --cpus=<C>`, `MUCKET_FSYNC`, port 9000 on 127.0.0.1, image `mucket:dev` (`sha256:294bbfb9…`, 18,247,132 bytes, the image Task S measured; no server code changed since). Containers and volumes are removed after each group.
- Object sizes are exact decimal byte counts: **5 KB = 5,000 B, 5 MB = 5,000,000 B, 64 MB = 64,000,000 B, 1 GB = 1,000,000,000 B**.
- Duration-based cells: 3 s warm-up excluded from every statistic, then 20 s measured. 1 GB cells are count-based (4 objects; 1 in the ladder). Requests in flight at the end of the measured period are counted when they finish.
- Reads: a populate step writes the keys first. Working sets: 5 KB 5,000 keys (25 MB), 5 MB 32 keys (160 MB) — both fit the 256 MiB container's page cache; 64 MB 32 keys (2 GB) and 1 GB 4 keys (4 GB) do not, so their "warm" reads come from EBS. **Cold** reads: container stopped, every file of its volume evicted from the page cache (`posix_fadvise(DONTNEED)` after `fdatasync`, via `sudo`, only the run's own volume), container restarted, every key read exactly once; the cgroup's `io.stat` confirms each cold pass read the whole working set from disk. GETs check the length of every body and a CRC32 of every 16th.
- **Mixed**: 80 % GETs, 20 % PUTs overwriting existing keys with identical bodies. **Size mix**: each key's size is drawn by weight — by request count 70 % 5 KB, 25 % 5 MB, 4 % 64 MB, 1 % 1 GB — as a fixed function of the key (`--size-mix`), 500 keys (~7 GB expected live), 16 in flight, 3 minutes of writes (keys overwritten in turn), then 3 minutes of 80/20 reads/writes. Sustained writes overwrite keys after 10 GB (5 MB: 2,000 keys; 64 MB: 156) and after 4 keys for 1 GB; an overwrite unlinks the old blob immediately.
- Per run: req/s and MiB/s of successful requests, p50/p90/p99/max latency, errors (a number counts only with 0 errors; all were 0), **server CPU seconds** (cgroup `cpu.stat`; utilisation = CPU s ÷ (wall s × `--cpus`)), **peak anon memory** and dirty/writeback pages (cgroup `memory.stat` every 0.2 s), disk bytes read/written (cgroup `io.stat`), **client CPU** (`/usr/bin/time` around `mucket-bench`), and per-interval throughput and latency (`mucket-bench --interval`; 1 s, or 5 s for 3-minute runs).
- Repeats: a cell's value is the median; **spread = (max − min) ÷ median**. Cells with a spread above 15 % are marked and no conclusion is drawn from them.
- Live data stayed under ~10 GB; the driver stops if `/` has less than 15 GB free (never triggered: 51–57 GB free).
- **Time box.** Any benchmark run is limited to 30 minutes. `scripts/bench.sh` enforces `MAX_MINUTES` (default 30): before each container and each step it compares the step's estimate with the time left, records steps that do not fit as `skipped_deadline` in `results.jsonl` and `summary.csv` instead of running them, and kills `mucket-bench` at the deadline. Its default matrix (~25 minutes) runs the most valuable cells first: the recommended spec (5 KB and 5 MB put/get at 32, one 1 GB put and get), a 1-minute size-mix run, fsync off, then the ladder (`LADDER_OPS`, default put/get). The long phases measured here (`A`, `S`, `D`, the 3-minute `M`) are opt-in (`PHASES`). `scripts/spec-probe.sh` has the same `MAX_MINUTES` deadline. The data in this document predates the time box: it was taken with `PHASES="A S M B D C MP"` and no deadline, which is why it was stopped.

Re-run: `scripts/bench.sh` (defaults above); results in `dist/bench-<UTC time>/{results.jsonl,results.csv,summary.csv}` with per-run JSON and samples under `runs/`. This data set: `dist/bench-main/`; superseded sizes: `dist/bench-old-sizes/`.

## Environment

- Host: AWS EC2 m6a.4xlarge, AMD EPYC 7R13, 16 vCPUs, 61 GiB RAM; kernel 7.0.0-1014-aws; `vm.dirty_ratio` 20, `vm.dirty_background_ratio` 10.
- **Storage: one AWS EBS volume** (`lsblk`/`nvme id-ctrl`: model `Amazon Elastic Block Store`, 256 GB, non-rotational, firmware 2.0), ext4 (`relatime,discard,commit=30`), holding the root filesystem and the Docker data root, so the volumes. EBS is network-attached: each write, and each fsync, is a round trip over the network to the storage service. Measured ceilings: ~120–140 MiB/s sequential writes and ~125 MiB/s reads per stream, ~230 fsync-bound PUTs/s. The EBS type, provisioned IOPS and throughput need the AWS API (not used).
- Docker 29.8.1, overlayfs, cgroup v2 (systemd driver).
- **Client and server share the host** over loopback through Docker's port publishing. `mucket-bench` (tokio, 16 worker threads, not CPU-limited) used at most 2.3 cores of 16 (5 KB GETs at 4 CPUs; ~1 core at 1 CPU), so it was never the bottleneck. Other people's containers were running on the host (idle databases); their load was not controlled.

## Results at 256 MiB / 1 CPU, fsync on

Medians; runs = 3 for concurrency 32 of 5 KB and 5 MB, otherwise 1. `cpu` = server CPU utilisation of its 1-CPU quota; `client` = client cores.

### 5 KB (5,000 B)

| Op | Conc | req/s | p50 ms | p90 ms | p99 ms | max ms | cpu | client | anon MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| put | 1 | 103 | 9.4 | 10.9 | 12.2 | 14.7 | 11 % | 0.03 | 2 |
| put | 8 | 228 | 35.2 | 38.2 | 47.5 | 78.7 | 23 % | 0.07 | 3 |
| put | 32 | 235 (3×, 1 %) | 134.5 | 145.8 | 256.1 | 400.1 | 23 % | 0.08 | 5 |
| put | 128 | 226 | 554 | 573 | 1,078 | 1,666 | 25 % | 0.08 | 11 |
| get warm | 1 | 1,859 | 0.53 | 0.58 | 0.67 | 3.3 | 57 % | 0.43 | 6 |
| get warm | 8 | 3,385 | 1.41 | 1.88 | 41.9 | 56.5 | 100 % | 0.92 | 12 |
| get warm | 32 | 3,554 (3×, 4 %) | 5.46 | 7.68 | 49.4 | 66.4 | 100 % | 0.96 | 10 |
| get warm | 128 | 3,638 | 22.8 | 63.7 | 73.3 | 95.2 | 100 % | 1.01 | 13 |
| get cold | 1 | 857 | 1.16 | 1.25 | 1.44 | 3.6 | 31 % | 0.22 | 4 |
| get cold | 8 | 3,133 | 1.59 | 1.94 | 40.8 | 45.6 | 100 % | 0.88 | 6 |
| get cold | 32 | 3,195 (3×, 8 %) | 5.83 | 15.8 | 52.9 | 55.8 | 100 % | 0.92 | 7 |
| get cold | 128 | 3,513 | 23.4 | 68.8 | 75.3 | 83.0 | 100 % | 1.1 | 11 |
| mixed 80/20 | 1 | 389 | 0.62 | 9.9 | 12.0 | 16.2 | 20 % | 0.11 | 7 |
| mixed 80/20 | 8 | 1,148 | 0.68 | 31.0 | 36.8 | 68.2 | 52 % | 0.29 | 7 |
| mixed 80/20 | 32 | 1,131 (3×, 0.4 %) | 0.66 | 136.8 | 148.9 | 506.6 | 51 % | 0.29 | 6 |
| mixed 80/20 | 128 | 1,103 | 0.63 | 561 | 581 | 1,668 | 51 % | 0.30 | 10 |

Cold 5 KB reads are only 5–10 % slower than warm ones at ≥ 8 in flight: EBS serves 4 KiB random reads in ~1 ms and the CPU is the limit either way. Mixed throughput is the PUT ceiling divided by the PUT share (~226 ÷ 0.2): GETs (p50 0.66 ms) wait for nothing, PUTs queue on fsync.

### 5 MB (5,000,000 B)

| Op | Conc | MiB/s | req/s | p50 ms | p99 ms | max ms | cpu | client | anon MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| put | 1 | 122 | 25.6 | 39 | 45 | 59 | 47 % | 0.12 | 2 |
| put | 8 | 120 | 25.3 | 320 | 496 | 530 | 49 % | 0.12 | 11 |
| put | 32 | 117 (3×, 4 %) | 24.6 | 1,269 | 2,216 | 2,398 | 51 % | 0.13 | 54 |
| put | 128 | 108 | 22.7 | 5,001 | 7,295 | 7,537 | 54 % | 0.13 | **138** |
| get warm | 1 | 597 | 125 | 6.8 | 22 | 26 | 100 % | 0.29 | 2 |
| get warm | 8 | 613 | 129 | 67 | 83 | 100 | 100 % | 0.31 | 3 |
| get warm | 32 | 1,262 (3×, 1 %) | 265 | 114 | 160 | 202 | 100 % | 0.63 | 8 |
| get warm | 128 | 1,122 | 235 | 534 | 598 | 636 | 100 % | 0.62 | 27 |
| get cold | 1 | 191 | 40 | 25 | 27 | 27 | 37 % | 0.11 | 1 |
| get cold | 8 | 557 | 117 | 67 | 78 | 78 | 100 % | 0.29 | 3 |
| get cold | 32 | 667 (3×, 4 %) | 140 | 217 | 229 | 238 | 78 % | 0.50 | 6 |
| get cold | 128 | 672 | 141 | 203 | 226 | 226 | 81 % | 0.54 | 6 |
| mixed 80/20 | 1 | 398 | 83 | 7.1 | 33 | 36 | 85 % | 0.23 | 4 |
| mixed 80/20 | 8 | 470 | 99 | 83 | 112 | 135 | 100 % | 0.30 | 6 |
| mixed 80/20 | 32 | 423 (3×, **26 %**, unstable) | 89 | 222 | 2,669 | 4,633 | 79 % | 0.29 | 31 |
| mixed 80/20 | 128 | **153** | 32 | 262 | **19,792** | 20,742 | 45 % | 0.14 | 109 |

The cold pass reads 32 objects once (152 MiB), so it measures a short burst; EBS delivered ~620 MiB/s of reads to 32 parallel streams. Warm 5 MB GETs at 8 and 32 in flight both use 100 % of the CPU but differ 2× in throughput (the superseded 1 MiB data shows the same, 491 → 1,004 MiB/s); not explained.

### 64 MB and 1 GB (working sets larger than the page cache)

| Size | Op | Conc | MiB/s | p50 s | p99 s | cpu | anon MiB | dirty+writeback peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 64 MB | put | 1 | 124 | 0.49 | 0.50 | 43 % | 3 | |
| 64 MB | put | 4 | 115 | 1.95 | 2.79 | 44 % | 9 | |
| 64 MB | put | 16 | 102 | 7.67 | 10.27 | 47 % | 28 | |
| 64 MB | get | 1 | 123 | 0.49 | 0.52 | 29 % | 5 | |
| 64 MB | get | 4 | 120 | 1.95 | 1.98 | 29 % | 2 | |
| 64 MB | get | 16 | 98 | 7.78 | 8.00 | 30 % | 3 | |
| 1 GB | put | 1 | 128 | 7.63 | 7.67 | 36 % | 3 | |
| 1 GB | put | 4 | 128 | 20.4 | 29.8 | 35 % | 6 | |
| 1 GB | get | 1 | 126 | 7.63 | 7.63 | 28 % | 1 | |
| 1 GB | get | 4 | 125 | 30.4 | 30.4 | 28 % | 2 | |

All one run each. Disk reads equal bytes served (`io.stat`): these GETs come from EBS. Aggregate throughput is flat in concurrency; per-request latency grows linearly with it.

### Sustained writes (256 MiB / 1 CPU, one run each)

| Size | Conc | Length | Objects | MiB/s | req/s | 5 s intervals: min–max req/s, CV | p50 / p99 / max | cpu | anon first → peak MiB | other memory |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 5 KB | 32 | 180 s | 41,421 new keys | 1.1 | 230 | 222–243, 1.7 % | 138 / 266 / 511 ms | 23 % | 1 → 8 | kernel (dentry/inode slab) 0.4 → 71 MiB, linear |
| 5 MB | 16 | 180 s | 4,606 (2,000 keys, then overwrites) | 122 | 25.5 | 24–27, 2.4 % | 629 / 1,047 / 1,417 ms | 49 % | 1 → 23 | dirty+writeback ≤ 62 MiB |
| 64 MB | 4 | 180 s | 369 (156 keys, then overwrites) | 125 | 2.0 | 1.8–2.4, 8.6 % | 2.05 / 2.83 / 2.97 s | 43 % | 1 → 8 | dirty+writeback ≤ 96 MiB |
| 1 GB | 2 | 93 s | 12 (4 keys, overwritten) | 126 | 0.13 | 1–2 per 10 s | 14.9 / 16.9 / 16.9 s | 35 % | 1 → 6 | dirty+writeback ≤ 111 MiB |

Throughput is flat for the whole of every run: no degradation as the object count grows (41k new 5 KB objects), when overwrites start, or as dirty pages accumulate; per-interval p99 stays within 238–277 ms for 5 KB and 0.66–1.19 s for 5 MB. Anon memory does not grow over time (5 KB: 5.1–5.2 MiB from 30 s to the end). The one thing that grows is the kernel's dentry/inode slab for new blob files (~1.7 KiB per object), charged to the container and reclaimable (sizing finding 2). Per-interval series: `runs/0047…0050-S-*.json` (`intervals`) and `.samples`.

### Size mix (256 MiB / 1 CPU, c16, 500 keys, one run each)

| Phase | Length | req/s | MiB/s | p50 | p99 | max | EBS read / write |
| --- | --- | --- | --- | --- | --- | --- | --- |
| writes only | 183 s | 12.9 | 123 | 615 ms | 6.0 s | 28.0 s | 0.04 / 22.1 GiB |
| 80 % reads | 218 s | 12.9 | 124 | 18.8 ms | 16.4 s | 157 s | 19.6 / 6.9 GiB |

Per size class (requests realised: 67.8 % 5 KB, 28.1 % 5 MB, 3.5 % 64 MB, 0.6 % 1 GB of the writes):

| Class | Writes: n, p50 / p99 | Mixed GETs: n, p50 / p99 | Mixed PUTs: n, p50 / p99 |
| --- | --- | --- | --- |
| 5 KB | 1,601, 412 ms / 4.3 s | 1,562, 8 ms / 50 ms | 348, 1.9 s / 5.9 s |
| 5 MB | 664, 915 ms / 4.9 s | 604, 220 ms / 447 ms | 189, 3.5 s / 7.8 s |
| 64 MB | 83, 3.4 s / 7.1 s | 78, 2.6 s / 4.9 s | 22, 16.1 s / 26.1 s |
| 1 GB | 15, 15.0 s / 28.0 s | 13, 31.9 s / 48.8 s | 5, 102 s / 157 s |

The mix is bound by EBS throughput (123–124 MiB/s, CPU 34–40 %) and its byte volume is dominated by the rare 1 GB objects (63 % of written bytes). Per-interval throughput is bursty (CV 0.78 for writes) because single 1 GB transfers occupy the disk for 8+ s; small objects queue behind them: a 5 KB PUT, normally ~135 ms at 32 in flight, has p50 412 ms and p99 4.3 s here. In the 80/20 phase the reads of 1 GB objects from EBS starve the writes: the worst 1 GB PUT took 157 s and the run's tail ran 38 s past its 180 s. 1 % of requests at 1 GB was practical at this disk speed and was kept.

### `fsync = "off"` (256 MiB / 1 CPU, one run each)

| Cell | fsync on (median) | fsync off | Ratio |
| --- | --- | --- | --- |
| 5 KB put c8 | 228 req/s, p50 35 ms | 1,581 req/s, p50 1.8 ms, CPU 100 % | 6.9× |
| 5 KB put c32 | 235 req/s, p50 135 ms | 1,587 req/s, p50 7.6 ms, CPU 100 % | 6.8× |
| 5 MB put c8 | 120 MiB/s | 122 MiB/s, CPU 47 % | 1.0× |
| 5 MB put c32 | 117 MiB/s | 118 MiB/s, CPU 50 % | 1.0× |
| 5 KB get c8 / c32 | 3,385 / 3,554 req/s | 3,332 / 3,339 req/s | 1.0× |
| 5 MB get c8 / c32 | 613 / 1,262 MiB/s | 580 / 1,227 MiB/s | 1.0× |

Durability costs small-object PUTs 6.8× (each PUT waits for EBS fsync round trips: blob, directory, SQLite commit); it costs nothing for 5 MB PUTs, which are bound by EBS write throughput either way, and nothing for GETs.

## Spec ladder (fsync on, concurrency 32; 1 GB at 1)

Median (runs, spread). 5 KB in req/s, 5 MB and 1 GB in MiB/s. Repeat 3 exists only for 128 MiB / 0.25 and the 5 KB cells of 128 MiB / 0.5. **Bold spread** = above 15 %, no conclusion drawn. The 128 MiB rungs are informational only (below the 256 MiB practical floor).

| Spec | 5 KB put | 5 KB get | 5 KB mixed | 5 MB put | 5 MB get | 5 MB mixed | 1 GB put | 1 GB get |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 128 MiB / 0.25 | 238 (3, 1 %) | 746 (3, 4 %) | 478 (3, 11 %) | 55 (3, 14 %) | 197 (3, **46 %**) | 116 (3, 8 %) | 77 (3, 7 %) | 115 (3, 6 %) |
| 128 MiB / 0.5 | 238 (3, 0 %) | 1,627 (3, **17 %**) | 1,069 (3, **25 %**) | 112 (2, 4 %) | 120 (2, 0 %) | 101 (2, 2 %) | 121 (2, 11 %) | 139 (2, 1 %) |
| 256 MiB / 0.5 | 234 (2, 0 %) | 1,513 (2, **20 %**) | 919 (2, **32 %**) | 118 (2, 1 %) | 585 (2, 6 %) | 317 (2, 3 %) | 140 (2, 0 %) | 127 (2, 0 %) |
| **256 MiB / 1** | 222 (2, 13 %) | 3,426 (2, 7 %) | 1,069 (2, 9 %) | 118 (2, 0 %) | 1,137 (2, **24 %**) | 505 (2, **43 %**) | 140 (2, 0 %) | 127 (2, 0 %) |
| 512 MiB / 1 | 237 (2, 0 %) | 3,489 (2, 7 %) | 1,104 (2, 2 %) | 116 (2, 1 %) | 1,242 (2, 4 %) | 605 (2, 4 %) | 136 (2, 1 %) | 127 (2, 0 %) |
| 512 MiB / 2 | 235 (2, 3 %) | 5,412 (2, 3 %) | 1,109 (2, 1 %) | 120 (2, 1 %) | 2,167 (2, 3 %) | 593 (2, 2 %) | 138 (2, 1 %) | 127 (2, 0 %) |
| 1024 MiB / 4 | 237 (2, 1 %) | 7,824 (2, 1 %) | 1,109 (2, 0 %) | 119 (2, 2 %) | 3,069 (2, 9 %) | 599 (2, 1 %) | 136 (2, 0 %) | 716 (2, 3 %) |

For the recommended spec, the 3-run values from part A are tighter: 5 KB put 235 (1 %), get 3,554 (4 %), mixed 1,131 (0.4 %); 5 MB put 117 (4 %), get 1,262 (1 %); 5 MB mixed 423 (**26 %**).

Server CPU in the ladder: 5 KB PUTs use 91 % of 0.25 CPU, 46 % of 0.5, 25 % of 1 and 7 % of 4; 5 KB and 5 MB GETs use 100 % of every quota. At 128 MiB the 160 MB 5 MB working set no longer fits the page cache, so 5 MB GETs come from EBS (119–197 MiB/s); at 1024 MiB the 1 GB object stays cached (716 MiB/s). The 1 GB PUT passed 3 of 3 times at 128 MiB / 0.25 CPU (memory.peak at the limit, anon 2.4 MiB, dirty ≤ 38 MiB) — no OOM kill anywhere on the ladder.

## Conclusions

### Bottlenecks at 256 MiB / 1 CPU

- **Small PUTs: fsync on EBS.** 235 req/s at 8, 32 and 128 in flight (only latency grows), at every spec from 0.25 to 4 CPUs and every memory size; server CPU 23 % of its quota; the same PUTs with `fsync = "off"` run at 1,587 req/s with the CPU at 100 %. Each PUT waits for synchronous EBS writes (a network round trip each); on local NVMe this ceiling will be much higher (not measured). This confirms Task S's ~230 req/s. Group commit ([docs/notes.md](notes.md)) is the lever.
- **Large PUTs (5 MB and up): EBS write throughput.** 117–128 MiB/s whatever the concurrency, CPU 35–54 %, identical with fsync off, identical from 0.5 to 4 CPUs and from 128 to 1024 MiB.
- **Small GETs: server CPU.** 100 % of the quota at ≥ 8 in flight, scaling with `--cpus` (746 → 1,513 → 3,426 → 5,412 → 7,824 req/s at 0.25 / 0.5 / 1 / 2 / 4 CPUs), not with memory (256 vs 512 MiB at 1 CPU: 3,426 vs 3,489). The client used ≤ 1 core at 1 CPU and 2.3 cores at 4 CPUs of the host's 16, so it was not the limit.
- **5 MB GETs from the page cache: server CPU** (100 %, 1,262 MiB/s, scaling to 3,069 MiB/s at 4 CPUs). Reads that miss the page cache (64 MB, 1 GB, cold 5 MB, 5 MB at 128 MiB) are bound by **EBS read throughput** (~125 MiB/s for one stream; ~620 MiB/s for 32 parallel streams in a short burst).
- **Mixed 80/20: the PUT share.** 5 KB mixed runs at ~1,100 req/s = PUT ceiling ÷ 0.2. 5 MB mixed is limited by memory pressure (next section).

### "Minimal good performance" spec

| Workload | Plateau | Smallest spec within 10 % of it (≥ 256 MiB) | Confidence |
| --- | --- | --- | --- |
| 5 KB PUT | ~235 req/s at every spec | 256 MiB / 0.5 (234) | 2–3 runs, spread ≤ 3 %; every rung equal |
| 5 MB PUT | ~118 MiB/s from 0.5 CPU | 256 MiB / 0.5 (118) | 2–3 runs, spread ≤ 4 % |
| 1 GB PUT | ~136–140 MiB/s from 0.5 CPU | 256 MiB / 0.5 (140) | 2 runs, 0 % |
| 1 GB GET (from EBS) | ~127 MiB/s | 256 MiB / 0.5 (127) | 2 runs, 0 % (1024 MiB caches it: 716) |
| 5 KB GET | **no plateau** up to 4 CPUs (7,824) | none; 1 CPU gives 3,426–3,554, 0.5 CPU 1,513 (spread 20 %) | |
| 5 MB GET (in cache) | **no plateau** up to 4 CPUs (3,069) | none; 1 CPU gives 1,137–1,262, 0.5 CPU 585 | |
| 5 MB mixed | ~600 MiB/s from 512 MiB / 1 | 512 MiB / 1 (605); 256 MiB / 1 is **undecided** (505, spread 43 %, 2 runs; part A: 423, spread 26 %, 3 runs) | low |

**Keep 256 MiB / 1 CPU.** Writes reach their EBS-bound plateau at 0.5 CPU, so 256 MiB / 0.5 CPU is enough for write-heavy use; reads are CPU-bound without a plateau, and 1 CPU is where small and 5 MB GETs roughly double over 0.5 CPU while costing no write throughput. More CPU keeps buying GET throughput (2 CPUs: +55 % small GETs, +74 % 5 MB GETs), which is a cost choice, not a sizing floor. This corrects `docs/sizing.md`'s earlier "only 9 % more at 2 CPUs" for small GETs (measured at 96 MiB with a count-based run); the ladder shows +55 % at 512 MiB / 2 CPU (2 runs, 3 % spread). Memory above 256 MiB does not change any cell inside the measured spread except 5 MB mixed, where 512 MiB looks better but 256 MiB's cell is too noisy to decide.

**What the truncated ladder leaves undecided:** every ladder cell above 128 MiB has 2 runs instead of 3; whether 256 MiB costs throughput for mixed reads/writes of multi-MB objects (5 MB mixed at 256 MiB / 1 has 26–43 % spread); 5 KB GET at 0.5 CPU (17–20 % spread); the 1 GB multipart case; and whether the EBS-bound numbers hold on another volume type.

### Defects and risks found (not fixed)

1. **Latency collapse under mixed 5 MB reads/writes at 256 MiB.** At 128 in flight, 80/20 GET/PUT over 32 keys: 153 MiB/s (vs 470 at 8), PUT p50 11.5 s, p99 19.8 s, max 20.7 s; 0 errors. The container sits at its 256 MiB limit with anon 108 MiB plus up to 96 MiB dirty/writeback pages, so the cached objects are pushed out (1.9 GiB read back from EBS in 23 s) and writes stall in cgroup dirty throttling. At 32 in flight the same cell degrades within a run (140 → ~55 req/s per second after ~8 s) and varies 26 % between runs. Data: `dist/bench-main/runs/0034…` (c128), `0033…`, and the repeats. Related to the dirty-page behaviour in [docs/notes.md](notes.md).
2. **Server anon memory grows ~1 MiB per in-flight multi-MB PUT.** 5 MB PUTs: 11 / 54 / 138 MiB anon at 8 / 32 / 128 in flight (fsync off: same); 64 MB at 16 in flight: 28 MiB. 1 GB PUTs do not show it (≤ 6 MiB). Extrapolated to the 1,024-connection cap that is ~1 GiB, far above 256 MiB: an OOM kill by many concurrent multi-MB uploads is plausible but **not measured** (no cell above 128 in flight). Not investigated; per-request buffering on the upload path (e.g. `tokio::fs::File`'s write buffer) is a candidate.
3. **Large transfers starve small ones on a shared EBS stream.** In the size mix, 5 KB PUTs that normally take ~135 ms reached p99 4.3–5.9 s, and one 1 GB PUT took 157 s while 1 GB reads ran. Consistent with no I/O prioritisation; a property to document rather than a crash.
4. **No OOM kill at any spec ≥ 128 MiB**, including 3 × 1 GB PUT at 128 MiB / 0.25 CPU and 12 × 1 GB at 256 MiB, and no errors, hangs or crashes in 301 runs. The dirty-page OOM of [docs/notes.md](notes.md) stays confined to ≤ 64 MiB on this host.

### Not measured

- **Local NVMe / any non-network disk** (instance store, local SSD): both the fsync-bound small-PUT ceiling and the ~125 MiB/s large-object ceiling are EBS properties here; other EBS types or provisioned IOPS/throughput; other filesystems.
- **1 GB multipart upload with 8 MiB parts**: not run in this round; Mucket had no multipart support then (below).
- A third repeat for most ladder cells; concurrency above 128 (the cap is 1,024; see risk 2); more than one client host; a client over a real network; TLS.
- Runs longer than 3–4 minutes, range GETs, deletes at scale, listings under load, many buckets.

## 1 GB multipart upload, 8 MiB parts (re-run commands)

Not run in the baseline: the runs above predate multipart support, when it answered 501 NotImplemented. It was measured in *After Plan 2*. `mucket-bench put --multipart [--part-size 8MiB] [--part-concurrency N]` uploads through CreateMultipartUpload / UploadPart / CompleteMultipartUpload and aborts the upload on failure. The same call sequence is pinned by the conformance test `three_part_8_mib_upload_round_trips` (`conformance/tests/multipart.rs`). Measure it with:

```bash
PHASES=MP scripts/bench.sh                       # 256 MiB / 1 CPU, 1 GB in 8 MiB parts at part concurrency 1, 4, 8, then a GET
PHASES=REBENCH scripts/bench.sh                  # the whole after-Plan-2 rebench (~9 minutes)
# or directly against a running container:
MUCKET_BENCH_ENDPOINT=http://127.0.0.1:9000 MUCKET_BENCH_ACCESS_KEY=… MUCKET_BENCH_SECRET_KEY=… \
  target/release/mucket-bench --prefix mp/ put --size 1000000000 --count 4 -c 1 \
  --multipart --part-size 8MiB --part-concurrency 4
```

## Appendix: superseded sizes (4 KiB, 64 KiB, 1 MiB; 256 MiB / 1 CPU; one run each)

Measured before the size list changed; part A only, concurrency 1, 8, 32, 128 (1 MiB mixed at 128 not finished). Same method. They agree with the new sizes: PUTs of 4 KiB and 64 KiB cap at 218–242 req/s (fsync), 1 MiB PUTs at 108–113 MiB/s (EBS), and GETs are CPU-bound.

| Size | put c32 | get warm c32 | get cold c32 | mixed c32 | get warm c1 / c8 / c128 |
| --- | --- | --- | --- | --- | --- |
| 4 KiB | 229 req/s, p99 158 ms | 3,676 req/s | 3,272 req/s | 1,135 req/s | 1,855 / 3,703 / 3,701 req/s |
| 64 KiB | 241 req/s (15.0 MiB/s) | 2,458 req/s (154 MiB/s) | 2,214 req/s | 1,148 req/s | 1,551 / 2,449 / 2,915 req/s |
| 1 MiB | 112 MiB/s | 1,004 MiB/s | 772 MiB/s | 408 MiB/s | 493 / 491 / 916 MiB/s |

Data: `dist/bench-old-sizes/`.
