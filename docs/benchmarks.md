# PUT/GET benchmarks

Throughput and latency of the Mucket container at the recommended spec (256 MiB, 1 CPU) and on a ladder of other specs, measured with `scripts/bench.sh` and `mucket-bench` (`bench/`). It refines [docs/sizing.md](sizing.md); known issues that are deliberately not being fixed are in [docs/notes.md](notes.md).

> **Storage caveat.** All data lived on an **AWS EBS volume** (network-attached block storage, `Amazon Elastic Block Store`, 256 GB, NVMe-attached, ext4). Every disk write and every fsync is a network round trip. The ~230 PUT/s ceiling for small objects (fsync latency) and the ~120–140 MiB/s ceiling for large objects (EBS throughput) are properties of this volume, not of Mucket: on local NVMe/SSD both will be different (not measured). Volume type, provisioned IOPS and throughput could not be read without AWS credentials.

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
| 1 GB multipart, 8 MiB parts | pending server support | not measurable: Mucket answers 501 (below) |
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
- **1 GB multipart upload with 8 MiB parts**: pending multipart support in Mucket (below).
- A third repeat for most ladder cells; concurrency above 128 (the cap is 1,024; see risk 2); more than one client host; a client over a real network; TLS.
- Runs longer than 3–4 minutes, range GETs, deletes at scale, listings under load, many buckets.

## Pending: 1 GB multipart upload, 8 MiB parts

Multipart upload is not implemented in Mucket yet. `mucket-bench put --multipart [--part-size 8MiB] [--part-concurrency N]` uploads through CreateMultipartUpload / UploadPart / CompleteMultipartUpload and aborts the upload on failure. Against `mucket:dev` (256 MiB / 1 CPU) it fails cleanly on the first call, with exit code 1, `"errors":{"NotImplemented":1}` and:

```
first NotImplemented error on put: service error: unhandled error (NotImplemented): Error { code: "NotImplemented", message: "A header you provided implies functionality that is not implemented.", … }
```

(HTTP 501, `<Code>NotImplemented</Code><Message>A header you provided implies functionality that is not implemented.</Message>`; no upload id was returned, so there was nothing to abort.) Once multipart is supported, measure it with:

```bash
PHASES=MP scripts/bench.sh                       # 256 MiB / 1 CPU, one 1 GB upload in 8 MiB parts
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
