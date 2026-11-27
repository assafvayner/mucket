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

**Mitigation:** `crates/mucket/src/server.rs` sets `max_buf_size(64 KiB)` on the hyper connection builder, so the read buffer, and with it the largest body chunk s3s hands to the blob writer, stays near 64 KiB. hyper can overshoot that target by one allocation while reading a request head, so `max_header_size(64 KiB)` caps the head separately: a larger request head is answered `431 Request Header Fields Too Large` and the connection is closed. The blob writer is unchanged.

**Status:** to be validated by the next benchmark: memory per in-flight part, and 5 MB and 1 GB PUT throughput before and after.

**Fallback if throughput drops:** keep the 64 KiB cap and replace the tokio file in `BlobWriter` with a std `File` written by one blocking task per blob, fed through a bounded channel of chunks, so memory stays bounded without the small reads costing a blocking-pool hop each.
