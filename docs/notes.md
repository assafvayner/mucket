# Notes

Ideas and known issues that are deliberately not being worked on yet. Each entry says what would make it worth picking up.

## Large uploads can OOM-kill a very small container (dirty page cache)

**Seen:** `docs/sizing.md`, finding 1. A single 1 GiB PUT gets the container OOM-killed (exit 137) at memory limits of 64 MiB and below. All workloads pass at 96 MiB and above.

**Cause:** not process memory (under 2.5 MiB anon at the time of the kill). The blob writer produces dirty pages faster than the disk writes them back (~125 MiB/s on the test host); dirty and under-writeback pages are charged to the container's cgroup and cannot be reclaimed, so the cgroup hits its limit.

**Idea:** bound dirty data per blob write — `fdatasync` (or `sync_file_range` with `SYNC_FILE_RANGE_WRITE`, then wait) every few MiB while streaming the body to the temp file, so a write never has more than a fixed amount of unflushed data. Cost: slightly lower peak upload throughput on fast disks; needs a benchmark before and after.

**Status:** not fixed. In practice 256 MiB is treated as the floor for a real deployment, which is well clear of the failing range.

**Revisit if:** an OOM kill shows up at 128 MiB or above (slower disks, several concurrent large uploads, multipart with many parts in flight), or a deployment target below 96 MiB becomes a goal.

## Small-object PUTs are fsync-bound

**Seen:** `docs/sizing.md`, finding 3. PUTs of ~4 KiB objects top out at ~220–240 req/s at every CPU and memory limit and every concurrency, because each PUT fsyncs its blob file, the directory and the SQLite commit.

**Idea:** group commit — batch the SQLite commits (and, where possible, the directory fsyncs) of PUTs that arrive within a short window, acknowledging each request only after its batch is durable. Durability semantics stay the same; throughput scales with concurrency instead of with fsync latency.

**Status:** not started; decide after the PUT/GET benchmark (`docs/benchmarks.md`).

## Memory per in-flight upload

**Seen:** final review of Plan 2. Each in-flight PutObject or UploadPart costs roughly 1 MiB of server memory (inferred from the code, not measured in isolation).

**Cause:** two buffers per request. hyper's HTTP/1 read buffer had no `max_buf_size`, so it grew to its default ceiling of ~400 KiB on every connection streaming a body. `BlobWriter::write` (`crates/mucket-store/src/blob.rs`) uses `tokio::fs::File::write_all`, which copies each chunk into an internal buffer handed to a blocking task; that buffer stays as large as the biggest chunk seen.

**Mitigation:** `crates/mucket/src/server.rs` sets `max_buf_size(64 KiB)` on the hyper connection builder, so the read buffer, and with it the largest body chunk s3s hands to the blob writer, stays near 64 KiB. `max_buf_size` also caps hyper's write queue, so a GET response body is flushed to the socket once per 64 KiB. hyper can overshoot that target by one allocation while reading a request head, so `max_header_size(64 KiB)` caps the head separately: a larger request head is answered `431 Request Header Fields Too Large` and the connection is closed. The blob writer is unchanged.

**Status:** measured; keep the cap. The after-Plan-2 rebench is one run per cell ([docs/benchmarks.md](benchmarks.md#after-plan-2-2026-11-27)):
- **Memory.** Anon memory per in-flight 5 MB PUT fell from ~0.88 to ~0.37 MiB (138 → 47 MiB at 128 in flight). Multipart parts in flight cost about the same: 1.6 / 2.5 / 3.9 MiB anon at 1 / 4 / 8 parts.
- **PUT throughput.** 5 MB PUT: 118 MiB/s against 117. 1 GB PUT: 128 MiB/s against 128. Both within noise (EBS-bound).
- **GET throughput.** 1 GB GET: 126 MiB/s against 125, within noise (EBS-bound).
- **Cost.** Server CPU per GiB rose 17 % on 1 GB PUT (this also includes the new CRC64NVME) and 6 % on 1 GB GET. Cached 5 MB GETs, which are CPU-bound, ran 12 % slower (1,111 against 1,262 MiB/s, CPU per GiB +13 %); that is likely the per-64-KiB flush, but it is n = 1.

The fallback below is not needed for throughput. Kernel socket buffers are not bounded by the cap and are now the larger per-upload term; see the next entry.

**Fallback if throughput drops:** keep the 64 KiB cap and replace the tokio file in `BlobWriter` with a std `File` written by one blocking task per blob, fed through a bounded channel of chunks, so memory stays bounded without the small reads costing a blocking-pool hop each.

## Socket receive buffers can OOM-kill a 256 MiB container

**Seen:** after-Plan-2 rebench ([docs/benchmarks.md](benchmarks.md#defects-after-plan-2)). The size-mix write workload was OOM-killed at 256 MiB / 1 CPU: 16 uploads in flight, 1 % of them 1 GB. Kernel report: `sock 248016896`, `anon 5558272`, dirty + writeback 12.7 MB.

**Cause:** the server's TCP receive buffers are charged to the container's cgroup and are not reclaimable. Uploads arrive over loopback faster than the blob writer drains them to EBS, so the kernel grows each connection's receive window (host `tcp_rmem` max 32 MiB). Before Plan 2 the same workload reached ~160 MiB of this memory without a kill. That figure is inferred: `memory.current − anon − kernel − file`. So the 64 KiB cap did not introduce it; whether the cap adds to it is not determined.

**Idea:** bound the receive buffer per connection (`SO_RCVBUF` on accepted sockets, which also disables autotuning for them), or limit concurrent large uploads. Cost: possibly lower single-stream throughput on high-latency links; needs a benchmark.

**Status:** not fixed; found by the benchmark only.

**Revisit:** now. It breaks the 256 MiB floor for concurrent large uploads.
