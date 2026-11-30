# Notes

Ideas and known issues that are deliberately not being worked on yet. Each entry says what would make it worth picking up.

**Parked before the AWS verification.** Five performance items stay out of Plan 6, because each changes a path that restart safety or the measured numbers rest on and none can be judged inside one 30-minute benchmark run; the AWS verification comes first.

- *Dirty-page cap for large uploads* (entry below): bites at 64 MiB and below only, while the floor is 256 MiB. Revisit if an OOM kill shows up at 128 MiB or above, or a target below 96 MiB becomes a goal.
- *Group commit for small PUTs* (entry below): 235 req/s is the EBS fsync ceiling, and the fix rewrites the commit path that durability rests on. Revisit if a deployment needs more small-object PUT throughput than one fsync per request gives.
- *5 MB mixed-workload latency collapse at 128 in flight* (`docs/benchmarks.md`, "Defects and risks found", 1): no errors and no kill, and its cause (dirty throttling suspected) is not established; it needs measurement, not a fix. Revisit if it produces errors or a kill, or a deployment runs mixed multi-MB traffic at that concurrency.
- *Large transfers starving small ones* (`docs/benchmarks.md`, "Defects and risks found", 3): a property of one disk without I/O priorities, documented rather than fixed. Revisit if a deployment mixes gigabyte transfers with latency-sensitive small requests on one volume.
- *Parsed-policy cache* (Plan 4): performance only, and a cache is new state to get wrong. Revisit if profiling shows policy parsing as a significant share of request CPU.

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

The fallback below is not needed for throughput. Kernel socket buffers are not bounded by this cap and were the larger per-upload term; `socket_buffer` now bounds them per connection (next entry).

**Fallback if throughput drops:** keep the 64 KiB cap and replace the tokio file in `BlobWriter` with a std `File` written by one blocking task per blob, fed through a bounded channel of chunks, so memory stays bounded without the small reads costing a blocking-pool hop each.

## Socket receive buffers can OOM-kill a 256 MiB container

**Seen:** after-Plan-2 rebench ([docs/benchmarks.md](benchmarks.md#defects-after-plan-2)). The size-mix write workload was OOM-killed at 256 MiB / 1 CPU: 16 uploads in flight, 1 % of them 1 GB. Kernel report: `sock 248016896`, `anon 5558272`, dirty + writeback 12.7 MB. Reproduced on 2026-11-27 with `MUCKET_SOCKET_BUFFER=0` (autotuning, the old behaviour): killed ~104 s in, `sock 246231040`.

**Cause:** the server's TCP buffers are charged to the container's cgroup and are not reclaimable. Uploads arrive over loopback faster than the blob writer drains them to EBS, and autotuning grows each long-lived connection's receive buffer up to the host's `tcp_rmem` max (32 MiB). Before Plan 2 the same workload reached ~160 MiB of this memory without a kill, so the 64 KiB hyper cap did not introduce it.

**Mitigation:** `crates/mucket/src/server.rs` sets `SO_RCVBUF` and `SO_SNDBUF` on the listening socket before `listen()`, so every accepted API connection inherits them, the window scale is negotiated for them and autotuning is off for them. The size is the new setting `MUCKET_SOCKET_BUFFER` / `socket_buffer` (bytes, default `262144`; `0` keeps autotuning). Linux doubles the value and caps it at `net.core.rmem_max` / `wmem_max`; the `listening` log line reports what the kernel applied (`so_rcvbuf`, `so_sndbuf`).

**Measured** ([docs/benchmarks.md](benchmarks.md#socket-buffer-cap-2026-11-27), 256 MiB / 1 CPU, n = 1):
- Size-mix writes c16 for 180 s: no OOM kill, 0 errors at both 1 MiB (`sock` peak 29.5 MiB) and 256 KiB (7.9 MiB). With `0`: OOM-killed again.
- **1 MiB (the first candidate default, rejected) breaks a cell that passed before:** 5 MB PUT at 128 in flight was OOM-killed within 0.2 s (`sock 257294336`). Each connection fills its full 2 MiB (2 × 1 MiB) while the disk is the bottleneck, and 128 × 2 MiB is the whole 256 MiB limit. At 256 KiB the cell passed (`sock` peak 63 MiB, 128 × 512 KiB) and with autotuning it passed (31 MiB).
- Throughput is unchanged within noise at 1 MiB and at 256 KiB (1 GB PUT/GET, 5 MB PUT c32 and c128, multipart; all EBS-bound).

**Remaining exposure:** a fixed buffer is a per-connection bound, not a total one. Worst case ≈ connections × 2 × `socket_buffer` per direction, and only the connection budget limits connections (1,024 before Plan 6, now derived from the memory limit; see *Status*): at 1,024 connections, 512 MiB of receive buffers at the 256 KiB default, the same again for send. Slow-draining uploads fill their buffers completely, so a 256 MiB container is safe only while connections × 2 × `socket_buffer` stays well under the limit: about 500 concurrent uploads at most at the default, before page cache and anon. GETs to slow readers fill send buffers the same way (not measured). Over high-latency links a fixed buffer caps one connection at roughly buffer / RTT: ~5 MiB/s at 50 ms with the default (1 MiB would give ~20 MiB/s); for WAN clients raise the setting or set `0`. The benchmarks ran over loopback, where this does not show.

**Status:** mitigated at the default (256 KiB): every measured cell passes at 256 MiB / 1 CPU with unchanged throughput. Bounded in total by the connection budget (Plan 6): connections × applied receive buffer ≤ half the memory limit; send buffers are not counted. `crates/mucket/src/budget.rs` reads the limit (cgroup v2 `memory.max` of the process's own cgroup, then `/sys/fs/cgroup/memory.max`, then cgroup v1 `memory.limit_in_bytes`) and derives `max_connections` = clamp((limit / 2) / applied `SO_RCVBUF`, 32, 1024): 256 at 256 MiB with the default. No limit, or `socket_buffer = 0`, keeps 1024; `MUCKET_MAX_CONNECTIONS` overrides it. Price: fewer slots make slot pinning cheaper — with header and idle keep-alive at 30 s, about 9 new connections per second hold all 256 slots (34 per second held 1,024); the body-idle and write-stall timeouts (30 s) keep a pinned slot from lasting longer, and a per-client limit stays parked (NAT and proxies; no AWS analogue).

**Revisit:** before raising the connection cap, before serving clients over high-latency links, or when a kill shows `sock` near the limit.

## Slow clients hold connection slots

**Seen:** Plan 4 final review. An authenticated request could send its body one byte a minute (probed unbounded at ≥ 45 s), and a client that stopped reading a response stalled its write forever; at about 34 new connections per second such clients hold all 1,024 slots, since only request headers and idle keep-alive had a deadline (30 s).

**Now:** `crates/mucket/src/idle_body.rs` wraps every request body s3s or `PostService` reads (an IAM/STS body is already read whole within 10 s): no byte for 30 s while the server is waiting for one answers `400 RequestTimeout` and closes the connection (time the server spends writing to disk does not count). `crates/mucket/src/write_stall.rs` wraps every accepted socket: a write, flush or shutdown that makes no progress for 30 s fails and the connection is closed, on both listeners. Both are idle bounds: progress resets them. Progress for a write is the kernel's send queue draining, not a write being accepted: Linux reports a socket writable only once about a third of its send buffer is free, so a steady reader slower than that per 30 s (≈ 5–6 KiB/s with the 256 KiB default, ≈ 45 KiB/s with autotuning) would see no accepted write in a whole period. When the deadline fires, the unsent byte count (`SIOCOUTQ`) is compared with its value when the clock was armed; a smaller count re-arms the clock, an unchanged one closes. Other systems keep the accepted-write rule and that rate floor.

**Still open:** no total request time (a cap would cut legitimate large transfers on slow links; a client trickling one byte every 29 s still holds a slot), no per-IP connection limit (NAT and proxies; S3 has no analogue), and the bounded lingering close below.

**Revisit if:** slot exhaustion shows up with clients that do make progress, or a deployment needs per-client fairness.

## Write-stall progress accepts any send-queue shrink

**Seen:** final review of Plan 6. A GET reader that ACKs a few bytes every <30 s counts as "progress" in `crates/mucket/src/write_stall.rs`, holding its connection slot indefinitely; enough such clients exhaust the memory-derived connection budget (`budget.rs` queues, never refuses), and queued health checks then time out, so an orchestrator can kill a live container.

**Idea:** require a minimum drain per window (≥1 KiB or ≥10% of the send queue) or cap total stall lifetime per response.

**Status:** documented bound, not fixed; the target deployment is single-node and not internet-facing.

**Revisit if:** slow-reader clients appear in practice, before raising `MUCKET_MAX_CONNECTIONS`, or before exposing the server to untrusted networks.

## Anonymous aws-chunked uploads are refused

**Seen:** Task 9 review (Plan 4). `aws --no-sign-request s3 cp` sends PutObject (and UploadPart) with `x-amz-content-sha256: STREAMING-UNSIGNED-PAYLOAD-TRAILER` and an aws-chunked body. s3s 0.17 decodes aws-chunked only inside signature verification, so for an unsigned request the chunk framing and the trailer reached the store as object bytes.

**Now:** `Access::decide` answers `501 NotImplemented` to an anonymous request whose `x-amz-content-sha256` starts with `STREAMING-` or whose `Content-Encoding` names `aws-chunked`, after authorization (an unauthorized caller still gets `403`). Deviation `anonymous-streaming-upload-unsupported`. `UNSIGNED-PAYLOAD` uploads work.

**Idea:** decode in the HTTP layer with `s3s::stream::aws_chunked_stream::AwsChunkedStream` in unsigned mode. It needs a signing context it does not use, and its trailing-headers handle cannot be handed to the handler (`S3Request::trailing_headers` is filled by s3s only), so trailer checksums would be unverified unless the decoder is reimplemented or s3s decodes unsigned streams itself.

**Revisit if:** anonymous uploads through a public-write bucket policy matter to a user (CLI uploads to a drop bucket), or an s3s release decodes unsigned aws-chunked bodies.

## s3-tests list is a one-shot gate

**Seen:** final review of Plan 6. A listed test that starts failing for a new reason still counts "failed as expected" in the s3-tests triage, and `not-implemented` tags aren't cross-checked against `OP_TABLE`; only unexpected passes flip red. Plan 7 should re-dispatch the s3-tests workflow after each feature flip and re-triage.

## An early refusal can reach the client as a connection reset

**Seen:** Task 15 (Plan 4), `conformance/tests/body_caps.rs`. A request refused before its body is read (body cap `400 MaxMessageLengthExceeded`, `411 MissingContentLength`, a `403` decided from the headers) is answered and the connection is then closed with the unread body still arriving. A client that is still writing the body (an 8 MiB DeleteObjects over loopback, often) gets `EPIPE` or `ECONNRESET` on its next write, and its HTTP library reports that transport error instead of the response already sent. The conformance test retries only that send-side failure.

**Cause:** the server does not drain an unread request body before closing the connection. Closing a socket with unread received data, or receiving data on a closed one, makes the kernel send a reset, and a reset can make the client discard a response it has not read yet.

**Idea:** a bounded lingering close: after an early response, keep reading and discarding the request body for a short deadline (a few seconds) or up to a byte budget, then close. The request-body idle timeout (see *Slow clients hold connection slots*) does not do this: it bounds a body the server is reading, not one it has refused. It needs hyper's `without_shutdown` and a drain outside `GracefulShutdown::watch`. Draining without a deadline would let a client hold a connection open with a slow body.

**Status:** not fixed. Clients that read the response while still sending (or that send `Expect: 100-continue`) see the answer; others may see a reset and, if they retry, the same refusal.

**Revisit with:** a client report of resets on rejected uploads.

## s3-tests: content-encoding-list-spacing

**Seen:** Ceph s3-tests (`scripts/s3-tests.sh`), `s3tests/functional/test_s3.py::test_object_content_encoding_aws_chunked`. Suspected defect, recorded, not fixed.

**Request:** `PutObject` with `Content-Encoding: deflate, gzip`, then `HeadObject`.

**Mucket answered:** `Content-Encoding: deflate,gzip` (the list re-joined without the space).

**Test expected:** `deflate, gzip`, the header as sent. The same test's `aws-chunked` cases (`gzip, aws-chunked` → `gzip`, `aws-chunked` → no header) pass.

**AWS documents:** `Content-Encoding` is stored and returned as object metadata; the test is not marked `fails_on_aws`, so AWS returns the value byte for byte.

## s3-tests: empty-content-md5

**Seen:** Ceph s3-tests, `s3tests/functional/test_headers.py::test_object_create_bad_md5_empty`. Suspected defect, recorded, not fixed.

**Request:** `PutObject` (SigV4) with an empty `Content-MD5:` header and body `bar` (reproduced with `curl -H 'Content-MD5;'`).

**Mucket answered:** `200`, object stored.

**Test expected:** `400 InvalidDigest`.

**AWS documents:** "InvalidDigest: The Content-MD5 or checksum value that you specified is not valid" (S3 error code list); an empty value is not a base64 MD5, and the test is not marked `fails_on_aws`.

## s3-tests: list-v1-prefix-url-encoded

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_bucket_list_prefix_unreadable`. Suspected defect, recorded, not fixed.

**Request:** `ListObjects` (V1) with `prefix=%0A&encoding-type=url` (boto3 adds `encoding-type=url` and decodes the fields it knows to be encoded).

**Mucket answered:** `<Prefix>%0A</Prefix>` with `<EncodingType>url</EncodingType>`; boto3 hands `%0A` to the caller.

**Test expected:** `Prefix == '\n'`. The V2 twin `test_bucket_listv2_prefix_unreadable` passes.

**AWS documents:** the ListObjects page says encoding applies to `Delimiter`, `Marker`, `Prefix`, `NextMarker` and `Key`, but botocore (whose V1 decoding follows observed S3) decodes the top-level `Prefix` only for V2, and the test passes on AWS (not `fails_on_aws`): S3 does not encode the echoed V1 `Prefix`. To check against AWS in Plan 7 before changing anything.

## s3-tests: listv2-empty-continuation-token

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_bucket_listv2_continuationtoken_empty`. Suspected defect, recorded, not fixed.

**Request:** `ListObjectsV2` with `continuation-token=` (present, empty).

**Mucket answered:** `400 InvalidArgument` "The continuation token provided is incorrect".

**Test expected:** `200`, `ContinuationToken` echoed as `""`, the whole listing, `IsTruncated` false.

**AWS documents:** nothing about an empty token; the test is not marked `fails_on_aws`, so S3 treats an empty token as the start of the listing.

## s3-tests: sigv4-date-header

**Seen:** Ceph s3-tests, `s3tests/functional/test_headers.py::test_object_create_date_and_amz_date` and `::test_object_create_amz_date_and_no_date`. Suspected defect, recorded, not fixed (the check is in s3s's SigV4 code).

**Request:** a SigV4 `PutObject` whose signing time comes from the `Date` header and that carries no `X-Amz-Date` (botocore, given both headers by the test, sends `Date: <RFC 1123 date>` and signs `date;host;…`).

**Mucket answered:** `400 InvalidRequest` "missing header: x-amz-date"; a `curl` request with a `Date` header and `--aws-sigv4` gets `400 InvalidRequest` "invalid header: authorization".

**Test expected:** `200`.

**AWS documents:** "The date can be specified using either the HTTP `Date` or the `x-amz-date` header. If both headers are present, `x-amz-date` takes precedence" (Signature Version 4, *Authenticating Requests: Using the Authorization Header*).

## s3-tests: checksum-header-invalid-value

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_object_checksum_sha256` and `::test_object_checksum_crc64nvme`. Suspected defect, recorded, not fixed.

**Request:** `PutObject` with `x-amz-sdk-checksum-algorithm` SHA256 (CRC64NVME) and `x-amz-checksum-sha256: bad` (`x-amz-checksum-crc64nvme: bad`), a value that is not a base64 digest of the right length.

**Mucket answered:** `400 InvalidRequest` "Value for x-amz-checksum-sha256 header is invalid."

**Test expected:** `400 BadDigest`.

**AWS documents:** nothing for a malformed (as opposed to mismatching) checksum value; Mucket's code is this project's unverified choice. The tests are not marked `fails_on_aws`.

**AWS observed:** run 3 (2026-11-30) answered `x-amz-checksum-sha256: bad` on CompleteMultipartUpload of a SHA256 COMPOSITE upload with `400 InvalidRequest` (`complete_checks_checksums`), so the s3-tests expectation of `BadDigest` for that object-level header in `test_multipart_checksum_sha256` is contradicted too.

## s3-tests: complete-missing-part-checksum

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_multipart_checksum_sha256` and `::test_get_multipart_checksum_object_attributes`. Suspected defect, recorded, not fixed.

**Request:** an upload created with `x-amz-checksum-algorithm: SHA256` (COMPOSITE), parts uploaded with their SHA256, then `CompleteMultipartUpload` whose `<Part>` entries carry no `ChecksumSHA256` (in the first test also with an object-level `x-amz-checksum-sha256: bad`).

**Mucket answered:** `400 InvalidRequest` "The upload was created using a sha256 checksum. The complete request must include the checksum for each part. It was missing for part 1 in the request."

**Test expected:** `400 BadDigest` for the wrong object checksum; `200` (the checksums the parts were uploaded with are used) when none is given.

**AWS documents:** nothing that settles it; `InvalidRequest` for a missing part checksum is this project's unverified choice (`cases.toml`, `complete_part_checksum_claims`). The tests are not marked `fails_on_aws`.

## s3-tests: copy-source-range-past-end

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_multipart_copy_invalid_range`. Suspected defect, recorded, not fixed.

**Request:** `UploadPartCopy` with `x-amz-copy-source-range: bytes=0-21` from a 5-byte source.

**Mucket answered:** `400 InvalidArgument`.

**Test expected:** `400` or `416` with `InvalidRange`.

**AWS documents:** nothing for a range past the end of the source; `InvalidArgument` is this project's unverified choice (`cases.toml`, `upload_part_copy_bad_ranges`, which notes that s3-tests expects `InvalidRange`). The test is not marked `fails_on_aws`.

## s3-tests: get-part-checksum-type

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_multipart_use_cksum_helper_crc32`, `::test_multipart_use_cksum_helper_crc32c` and `::test_multipart_use_cksum_helper_crc64nvme`. Suspected defect, recorded, not fixed.

**Request:** a `FULL_OBJECT` CRC32 (CRC32C, CRC64NVME) multipart upload, completed; then `GetObject` with `partNumber=1`.

**Mucket answered:** `200` without `x-amz-checksum-type` and without a checksum header (also with `x-amz-checksum-mode: ENABLED`).

**Test expected:** `x-amz-checksum-type: FULL_OBJECT` and the part's own checksum. Complete, HeadObject and GetObjectAttributes in the same test pass.

**AWS documents:** nothing about checksums of a part read; "none for a full-object upload" is this project's unverified choice (`cases.toml`, `part_number_checksum_mode`). The tests are not marked `fails_on_aws`.

## s3-tests: key-with-control-character

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_object_read_unreadable`. Suspected defect, recorded, not fixed.

**Request:** `GetObject` of the key `'\xae\x8a-'` (botocore sends it UTF-8 percent-encoded: `%C2%AE%C2%8A-`, the second character being the C1 control U+008A) in an empty bucket.

**Mucket answered:** `404 NoSuchKey`.

**Test expected:** `400` with the message "Couldn't parse the specified URI." (S3's `InvalidURI`).

**AWS documents:** the object key naming guide lists control characters among the characters that "might require special handling"; it does not say they are refused. The test is not marked `fails_on_aws`. Unverified either way.

## s3-tests: policy-status-without-policy

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_get_bucket_policy_status`, `::test_get_publicpolicy_acl_bucket_policy_status` and `::test_get_nonpublicpolicy_acl_bucket_policy_status`. Suspected defect, recorded, not fixed.

**Request:** `GetBucketPolicyStatus` on a new bucket that has no bucket policy.

**Mucket answered:** `404 NoSuchBucketPolicy`.

**Test expected:** `200` with `<PolicyStatus><IsPublic>false</IsPublic></PolicyStatus>`.

**AWS documents:** nothing about a bucket without a policy; `NoSuchBucketPolicy` is this project's unverified choice (`cases.toml`, `bucket_policy_status`). The tests are not marked `fails_on_aws`.

## s3-tests: presigned-negative-expires

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_object_raw_put_authenticated_expired`. Suspected defect, recorded, not fixed.

**Request:** a presigned `PUT` URL generated with `ExpiresIn=-1000` (`X-Amz-Expires=-1000`).

**Mucket answered:** `400 AuthorizationQueryParametersError`.

**Test expected:** `403` (the request has expired).

**AWS documents:** `X-Amz-Expires` ranges from 1 to 604800 seconds; the status for a negative value is not documented. The test is not marked `fails_on_aws`. Unverified.

## s3-tests: suspended-put-version-id-null

**Seen:** Ceph s3-tests, `s3tests/functional/test_s3.py::test_versioning_bucket_atomic_upload_return_version_id` (line 12409) and `::test_versioning_bucket_multipart_upload_return_version_id` (line 12450). Suspected defect, recorded, not fixed. The never-versioned assertions of both tests pass; only the Suspended ones fail.

**Request:** `PutObject` (and `CompleteMultipartUpload`) in a bucket whose versioning is `Suspended`.

**Mucket answered:** `200` with `x-amz-version-id: null`.

**Test expected:** no `x-amz-version-id` header.

**AWS documents:** in a Suspended bucket a PUT stores the object with version ID `null` (*Adding objects to versioning-suspended buckets*); whether the response carries `x-amz-version-id: null` is not stated. Returning it is this project's unverified choice (`cases.toml`, `put_returns_version_ids_per_state`). The tests are not marked `fails_on_aws`.
