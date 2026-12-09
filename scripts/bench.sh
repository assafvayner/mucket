#!/usr/bin/env bash
# PUT/GET throughput and latency of the Mucket container at given specs, measured with mucket-bench.
# Results go to dist/bench-<UTC time>/: results.jsonl (one line per cell, measured or skipped),
# results.csv, summary.csv (cells grouped: median and spread over repeats, skipped counts), per-run
# mucket-bench JSON and 0.2 s server samples under runs/, and a printed summary table. Sizes are in
# bytes (or with a KiB/MiB/GiB suffix); objects of LARGE_THRESHOLD bytes or more run count-based.
#
# Time box: the whole run ends within MAX_MINUTES (default 30). Before each container and each
# measured step the driver compares an estimate of the step with the time left; a step that does not
# fit is not run and is recorded with status "skipped_deadline", and every mucket-bench invocation is
# killed at the deadline. The default PHASES fit in about 25 minutes, most valuable first.
#
# PHASES (default "R M B C"; a preset name below expands to its phases):
#   REBENCH  the post-Plan-2 rebench (~15 minutes), most valuable first: at MEM/CPUS, fsync on,
#       5 KB put/get c32; 5 MB put c32, get c32, mixed c128; 1 GB put and get c1 (4 objects);
#       5 MB put c128; MP; the size mix writes only (MIX_DURATION default 180s, MIX_KEYS default
#       500); fsync off 5 KB put c32; 5 MB put c8
#   R   recommended spec MEM/CPUS, fsync on: 5 KB and 5 MB put/get at c32, one 1 GB put and get
#   M   size mix SIZE_MIX at c16, MIX_KEYS keys: writes only for MIX_DURATION, then READ_RATIO reads
#   B   fsync off at MEM/CPUS: 5 KB and 5 MB put at c32
#   C   each of SPECS: 5 KB and 5 MB x LADDER_OPS at c32 (plus 1 GB put+get if LADDER_LARGE=1)
#   A   (opt-in, long) the full matrix at MEM/CPUS: 5 KB and 5 MB x 1,8,32,128 x put/get/cold/mixed;
#       64 MB x 1,4,16 x put/get; 1 GB x 1,4 x put/get
#   D   (opt-in) REPEATS-1 more repeats of A's concurrency-32 cells
#   S   (opt-in, long) sustained writes for SUSTAIN: 5 KB c32, 5 MB c16, 64 MB c4; 1 GB c2 x
#       SUSTAIN_GB_COUNT; keys wrap (overwrite, which unlinks the old blob) at LIVE_BYTES, at 4 for 1 GB
#   MP  (opt-in) one 1 GB multipart PUT with MULTIPART_PART_SIZE parts per part concurrency in
#       MULTIPART_PART_CONCURRENCIES, then one GET of the first; the server's POST log lines
#       (CreateMultipartUpload, CompleteMultipartUpload with duration_ms) go to logs/MP-posts.log
#   SOCKBUF  the socket-buffer check (~10 minutes), most valuable first: at MEM/CPUS, fsync on, the
#       size mix writes only (MIX_DURATION default 180s, MIX_KEYS default 500); if that group is
#       OOM-killed, the same again with SOCKET_BUFFER=SOCKBUF_FALLBACK (default 262144); 1 GB put
#       and get c1 (4 objects); 5 MB put c32 and c128; MP at part concurrency 8
#   custom  each of SPECS with FSYNC, SIZES, CONCURRENCIES, OPS, REPEATS as given
#
# Environment (all optional):
#   MAX_MINUTES    hard time box of the whole run (default 30)
#   TAG            image (default mucket:dev; built with scripts/docker-build.sh if missing)
#   MEM, CPUS      spec of R, M, B, A, D, S, MP (default 256 and 1)
#   SPECS          "MiB:cpus ..." for C and custom (default "256:0.5 512:1 128:0.25 128:0.5 512:2 1024:4")
#   LADDER_OPS     subset of "put get mixed" for C (default "put get"); LADDER_LARGE 1 adds 1 GB
#   FSYNC, SIZES, CONCURRENCIES, OPS   for custom; OPS is a subset of "put get cold mixed":
#                  get = reads after population (not guaranteed resident); cold = restart then read
#                  each key once, with optional eviction advice; mixed = READ_RATIO GETs, the rest
#                  overwriting PUTs
#   DURATION, WARMUP   measured time and the warm-up before it (default 20s and 3s)
#   MIX_DURATION   length of each M run (default 60s); SIZE_MIX its weights by request count (default
#                  5000:70,5000000:25,64000000:4,1000000000:1); MIX_KEYS distinct keys (default 200);
#                  MIX_READS 0 skips M's read phase (default 1)
#   SUSTAIN, SUSTAIN_INTERVAL, SUSTAIN_GB_COUNT   S's length (180s), sample length (5s), 1 GB count (12)
#   READ_RATIO     GET fraction of mixed runs (default 0.8)
#   WORKING_SET    bytes of distinct keys written for reads: keys = WORKING_SET / size clamped to
#                  [32, 5000] (default 128MiB); large objects: max(LARGE_OBJECTS, concurrency)
#   LIVE_BYTES     cap on live bytes of one overwrite-wrapping write run (default 10 GB)
#   LARGE_THRESHOLD    bytes from which runs are count-based (default 256MiB)
#   REPEATS        repeats of D, C and custom (default 1)
#   MULTIPART_PART_SIZE   (default 8MiB); MULTIPART_PART_CONCURRENCIES (default "1 4 8")
#   EVICT          1 evicts with `sudo -n` (posix_fadvise DONTNEED on the volume's files) before
#                  cold reads, 0 only restarts; default 1 if passwordless sudo works
#   SOCKET_BUFFER  MUCKET_SOCKET_BUFFER of every container (default: unset, the image's default)
#   MIN_FREE_GB    stop when / has less free (default 15)
#   OUT            output directory
#   SUMMARIZE      an existing output directory: only rebuild its results.csv and summary.csv
#
# Server CPU seconds come from the container's cgroup cpu.stat, disk bytes from its io.stat, anon
# memory, dirty pages and socket memory (sock) from memory.stat and memory.current sampled every 0.2 s; client CPU from /usr/bin/time around
# mucket-bench. Every container and volume it creates is named mucket-bench-<random>-... and removed
# on exit.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TAG="${TAG:-mucket:dev}"
PHASES="${PHASES:-R M B C}"
MAX_MINUTES="${MAX_MINUTES:-30}"
MEM="${MEM:-256}"
CPUS="${CPUS:-1}"
FSYNC="${FSYNC:-on}"
SPECS="${SPECS:-256:0.5 512:1 128:0.25 128:0.5 512:2 1024:4}"
LADDER_OPS="${LADDER_OPS:-put get}"
LADDER_LARGE="${LADDER_LARGE:-0}"
SIZES="${SIZES:-5000 5000000}"
CONCURRENCIES="${CONCURRENCIES:-1 8 32 128}"
OPS="${OPS:-put get cold mixed}"
DURATION="${DURATION:-20s}"
WARMUP="${WARMUP:-3s}"
SUSTAIN="${SUSTAIN:-180s}"
SUSTAIN_INTERVAL="${SUSTAIN_INTERVAL:-5s}"
SUSTAIN_GB_COUNT="${SUSTAIN_GB_COUNT:-12}"
SIZE_MIX="${SIZE_MIX:-5000:70,5000000:25,64000000:4,1000000000:1}"
MIX_KEYS="${MIX_KEYS:-}"
MIX_DURATION="${MIX_DURATION:-}"
MIX_READS="${MIX_READS:-1}"
READ_RATIO="${READ_RATIO:-0.8}"
WORKING_SET="${WORKING_SET:-$((128 << 20))}"
LIVE_BYTES="${LIVE_BYTES:-10000000000}"
LARGE_THRESHOLD="${LARGE_THRESHOLD:-$((256 << 20))}"
REPEATS="${REPEATS:-1}"
MULTIPART_PART_SIZE="${MULTIPART_PART_SIZE:-8MiB}"
MULTIPART_PART_CONCURRENCIES="${MULTIPART_PART_CONCURRENCIES:-1 4 8}"
MIN_FREE_GB="${MIN_FREE_GB:-15}"
SOCKET_BUFFER="${SOCKET_BUFFER:-}"
SOCKBUF_FALLBACK="${SOCKBUF_FALLBACK:-262144}"
[[ -z "${SOCKET_BUFFER}" || "${SOCKET_BUFFER}" =~ ^[0-9]+$ ]] || { echo "SOCKET_BUFFER must be digits (bytes)" >&2; exit 1; }
[[ "${SOCKBUF_FALLBACK}" =~ ^[0-9]+$ ]] || { echo "SOCKBUF_FALLBACK must be digits (bytes)" >&2; exit 1; }
OUT="${SUMMARIZE:-${OUT:-${ROOT}/dist/bench-$(date -u +%Y%m%dT%H%M%SZ)}}"
PREFIX="mucket-bench-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
ACCESS_KEY=bench-key
SECRET_KEY=bench-secret
BENCH="${ROOT}/target/release/mucket-bench"
RESULTS="${OUT}/results.jsonl"
GROUPS_LOG="${OUT}/groups.jsonl"
RUN_TIMEOUT=1800
EVICT_PY='
import os, sys

def raise_walk_error(error):
    raise error

n = 0
for root, _, files in os.walk(sys.argv[1], onerror=raise_walk_error):
    for f in files:
        fd = os.open(os.path.join(root, f), os.O_RDONLY)
        try:
            os.fdatasync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            n += 1
        finally:
            os.close(fd)
print(n)
'

# shellcheck source=lib/container.sh
source "${ROOT}/scripts/lib/container.sh"
require_tools docker jq curl awk /usr/bin/time

RUN_N=0
LARGE_OBJECTS=4
G_NAME="" G_VOL="" G_FAILED=0 G_SKIP=0 CG="" COLD_CACHE=not-run COLD_EVICTED=""
MIB_PER_S_ESTIMATE=100

size_bytes() {
    local s="$1" n unit
    [[ "${s}" != mix ]] || { echo 0; return; }
    n="${s%%[!0-9]*}"
    unit="${s#"${n}"}"
    case "${unit}" in
        "" | B) echo "${n}" ;;
        K | KiB) echo $((n << 10)) ;;
        M | MiB) echo $((n << 20)) ;;
        G | GiB) echo $((n << 30)) ;;
        *) echo "unknown size ${s}" >&2; exit 1 ;;
    esac
}

# seconds DURATION : a duration like 20s, 3m or 500ms in whole seconds (rounded up).
seconds() {
    local n="${1%%[!0-9]*}"
    case "${1#"${n}"}" in
        ms) echo $(((n + 999) / 1000)) ;;
        "" | s) echo "${n}" ;;
        m) echo $((n * 60)) ;;
        h) echo $((n * 3600)) ;;
        *) echo "unknown duration $1" >&2; exit 1 ;;
    esac
}

# est_bytes BYTES : seconds to move BYTES at the disk-bound rate, plus overhead.
est_bytes() { echo $(($1 / (MIB_PER_S_ESTIMATE << 20) + 5)); }

# est_load SIZE COUNT : seconds of a run of `amount SIZE COUNT`.
est_load() {
    if is_large "$1"; then
        est_bytes "$(($(size_bytes "$1") * $2))"
    else
        echo $(($(seconds "${DURATION}") + $(seconds "${WARMUP}") + 5))
    fi
}

# est_populate SIZE KEYS : seconds to write KEYS objects (small PUTs are fsync-bound at ~200/s).
est_populate() {
    local b
    b="$(size_bytes "$1")"
    if ((b < 1 << 20)); then echo $(($2 / 200 + 5)); else est_bytes "$((b * $2))"; fi
}

is_large() { (($(size_bytes "$1") >= LARGE_THRESHOLD)); }

# keys_for SIZE MAX_CONCURRENCY : distinct keys written before reads.
keys_for() {
    local b k
    b="$(size_bytes "$1")"
    if is_large "$1"; then
        k=$(($2 > LARGE_OBJECTS ? $2 : LARGE_OBJECTS))
    else
        k=$((WORKING_SET / b))
        ((k >= 32)) || k=32
        ((k <= 5000)) || k=5000
    fi
    echo "${k}"
}

max_of() {
    local m=0 x
    for x in "$@"; do ((x <= m)) || m="${x}"; done
    echo "${m}"
}

check_disk() {
    local free
    free="$(free_kb)"
    if ((free < MIN_FREE_GB * 1000 * 1000)); then
        log "only ${free} KiB free on /, below ${MIN_FREE_GB} GB: stopping"
        summarize
        exit 3
    fi
}

cpu_usec() { awk '$1 == "usage_usec" { print $2 }' "${CG}/cpu.stat" 2>/dev/null || echo 0; }

# io_bytes : "rbytes wbytes" of the container's cgroup, summed over devices.
io_bytes() {
    awk '{ for (i = 2; i <= NF; i++) { split($i, a, "="); if (a[1] == "rbytes") r += a[2]; if (a[1] == "wbytes") w += a[2] } }
        END { print r + 0, w + 0 }' "${CG}/io.stat" 2>/dev/null || echo "0 0"
}

container_up() {
    wait_ready "${G_NAME}" || return 1
    EP="$(endpoint "${G_NAME}")"
    CG="$(cgroup_dir "${G_NAME}")"
    G_PID="$(docker inspect --format '{{.State.Pid}}' "${G_NAME}")"
}

# group_begin LABEL MEM CPUS FSYNC : fresh volume and container for one group of runs.
group_begin() {
    check_disk
    G_NAME="${PREFIX}-$1" G_MEM="$2" G_CPUS="$3" G_FSYNC="$4" G_FAILED=0 G_SKIP=0 G_NOTE="" CG=""
    G_VOL="${G_NAME}"
    if ! fits 20; then
        G_SKIP=1
        return 0
    fi
    docker volume create "${G_VOL}" >/dev/null
    VOLUMES+=("${G_VOL}")
    start_container "${G_NAME}" "${G_VOL}" "${G_MEM}" "${G_CPUS}" --env MUCKET_FSYNC="${G_FSYNC}" \
        ${SOCKET_BUFFER:+--env MUCKET_SOCKET_BUFFER="${SOCKET_BUFFER}"}
    if ! container_up; then
        G_FAILED=1 G_NOTE="not healthy within 60 s"
        log "  FAIL: ${G_NOTE}"
    fi
}

# group_end : clean stop (exit 0 expected), logs kept on failure, container and volume removed.
group_end() {
    local code oom label="${G_NAME#"${PREFIX}-"}"
    if ((G_SKIP)); then
        jq -c -n --arg group "${label}" '{group: $group, skipped_deadline: true}' >>"${GROUPS_LOG}"
        return 0
    fi
    docker stop --time 35 "${G_NAME}" >/dev/null 2>&1 || true
    code="$(docker inspect --format '{{.State.ExitCode}}' "${G_NAME}" 2>/dev/null || echo -1)"
    oom="$(docker inspect --format '{{.State.OOMKilled}}' "${G_NAME}" 2>/dev/null || echo unknown)"
    if [[ "${code}" != 0 || "${oom}" == true ]]; then
        G_FAILED=1
        G_NOTE="${G_NOTE:+${G_NOTE}; }exit ${code}, OOMKilled=${oom}"
    fi
    if ((G_FAILED)); then
        log "  group ${label} FAILED: ${G_NOTE}"
        docker logs "${G_NAME}" 2>&1 | grep -v ' request ' >"${OUT}/logs/${label}.log" || true
        docker logs "${G_NAME}" 2>&1 | tail -n 300 >"${OUT}/logs/${label}.tail.log" || true
    fi
    jq -c -n --arg group "${label}" --argjson exit "${code}" --arg oom "${oom}" \
        --argjson failed "${G_FAILED}" --arg note "${G_NOTE}" \
        '{group: $group, exit_code: $exit, oom_killed: ($oom == "true"), failed: ($failed == 1), note: $note}' \
        >>"${GROUPS_LOG}"
    remove_container "${G_NAME}"
    docker volume rm "${G_VOL}" >/dev/null 2>&1 || true
}

# cold_restart EST_SECONDS : restart with enough time for the read; record eviction advice outcome.
cold_restart() {
    local code mp
    COLD_CACHE=not-run COLD_EVICTED=""
    ((!G_FAILED && !G_SKIP)) && fits "$((30 + $1))" || return 0
    if ! docker stop --time 35 "${G_NAME}" >/dev/null 2>&1; then
        G_FAILED=1 G_NOTE="${G_NOTE:+${G_NOTE}; }could not stop before cold read"
        return 1
    fi
    code="$(docker inspect --format '{{.State.ExitCode}}' "${G_NAME}")" || code=unknown
    if [[ "${code}" != 0 ]]; then
        G_FAILED=1 G_NOTE="${G_NOTE:+${G_NOTE}; }exit ${code} on stop before cold read"
        return 1
    fi
    COLD_CACHE=restart-only
    if ((EVICT)); then
        if mp="$(docker volume inspect --format '{{.Mountpoint}}' "${G_VOL}")" \
            && [[ -n "${mp}" ]] \
            && COLD_EVICTED="$(sudo -n python3 -I -c "${EVICT_PY}" "${mp}")" \
            && [[ "${COLD_EVICTED}" =~ ^[0-9]+$ ]]; then
            if [[ "${COLD_EVICTED}" == 0 ]]; then
                COLD_CACHE=eviction-no-files
            else
                COLD_CACHE=eviction-advised
            fi
        else
            COLD_CACHE=eviction-failed COLD_EVICTED=""
        fi
    fi
    docker start "${G_NAME}" >/dev/null \
        && container_up || { G_FAILED=1 G_NOTE="${G_NOTE:+${G_NOTE}; }not healthy after restart"; return 1; }
}

# run OP CACHE CONCURRENCY KEYS EST_SECONDS BENCH_ARGS... : one measured mucket-bench invocation,
# or a "skipped_deadline" record if EST_SECONDS does not fit in the time box; sets RUN_OK.
run() {
    local op="$1" cache="$2" conc="$3" keys="$4" est="$5"
    shift 5
    RUN_N=$((RUN_N + 1))
    RUN_OK=0
    local base
    base="${OUT}/runs/$(printf '%04d' "${RUN_N}")-${PHASE}-r${REP}-${G_MEM}m-${G_CPUS}c-fsync_${G_FSYNC}-${SIZE}-${op}-${cache}-c${conc}"
    local rc=0 cpu0=0 cpu1=0 io0="0 0" io1="0 0" t0 wall_ms alive=true status=ok
    : >"${base}.samples"
    if ((G_SKIP)) || ! fits "${est}" || [[ "${cache}" == not-run && "${G_FAILED}" == 0 ]]; then
        status=skipped_deadline
        echo '{}' >"${base}.json"
        echo "0 0 0" >"${base}.time"
        wall_ms=0
    elif ((G_FAILED)) || ! running "${G_NAME}"; then
        status=skipped
        echo '{}' >"${base}.json"
        echo "0 0 0" >"${base}.time"
        wall_ms=0
    else
        cpu0="$(cpu_usec)"
        io0="$(io_bytes)"
        start_sampler "${CG}" "${base}.samples" "${G_PID}"
        t0="$(now_ms)"
        MUCKET_BENCH_ENDPOINT="${EP}" MUCKET_BENCH_ACCESS_KEY="${ACCESS_KEY}" \
            MUCKET_BENCH_SECRET_KEY="${SECRET_KEY}" \
            /usr/bin/time -f '%e %U %S' -o "${base}.time" \
            timeout "$(step_timeout "${RUN_TIMEOUT}")" "${BENCH}" --timeout 300s "$@" >"${base}.json" 2>"${base}.err" || rc=$?
        wall_ms=$(($(now_ms) - t0))
        stop_sampler
        cpu1="$(cpu_usec)"
        io1="$(io_bytes)"
        running "${G_NAME}" || alive=false
        [[ -s "${base}.json" ]] || echo '{}' >"${base}.json"
        if [[ "${alive}" == false ]]; then
            status=container_died G_FAILED=1 G_NOTE="${G_NOTE:+${G_NOTE}; }died during ${op} c${conc}"
        elif ((rc != 0)); then
            status="bench_exit_${rc}"
        fi
        [[ -s "${base}.time" ]] || echo "0 0 0" >"${base}.time"
    fi
    jq -c -n \
        --arg phase "${PHASE}" --argjson rep "${REP}" --argjson mem "${G_MEM}" --arg cpus "${G_CPUS}" \
        --arg fsync "${G_FSYNC}" --arg socket_buffer "${SOCKET_BUFFER}" --arg size "${SIZE}" --argjson size_bytes "$(size_bytes "${SIZE}")" \
        --arg op "${op}" --arg cache "${cache}" --argjson conc "${conc}" --argjson keys "${keys}" \
        --arg status "${status}" --argjson wall_ms "${wall_ms}" --argjson est "${est}" \
        --argjson cpu_usec "$((cpu1 - cpu0))" \
        --argjson rbytes "$((${io1% *} - ${io0% *}))" --argjson wbytes "$((${io1#* } - ${io0#* }))" \
        --arg time "$(tail -n 1 "${base}.time")" --arg evicted "${COLD_EVICTED}" \
        --arg mempeak "$(cat "${CG}/memory.peak" 2>/dev/null || echo 0)" --arg file "${base##*/}" \
        --slurpfile b "${base}.json" --rawfile samples "${base}.samples" '
        ($b[0]) as $b
        | ($samples | split("\n") | map(select(length > 0) | split(" ") | map(tonumber))) as $s
        | ($time | split(" ") | map(tonumber? // 0)) as $t
        | (($b.intervals // []) | map(.ok) | if length > 2 then .[1:-1] else . end) as $ps
        | ($ps | if length > 0 then add / length else 0 end) as $psmean
        | {file: $file, phase: $phase, rep: $rep, mem_mib: $mem, cpus: ($cpus | tonumber), fsync: $fsync,
           socket_buffer: (if $socket_buffer == "" then null else ($socket_buffer | tonumber) end),
           size: $size, size_bytes: $size_bytes, size_mix: ($b.size_mix // null),
           multipart_part_size: ($b.multipart_part_size // null),
           op: $op, cache: $cache, concurrency: $conc,
           keys: $keys, estimate_s: $est, status: (if $status == "ok" and ($b.error_count // 1) > 0 then "errors" else $status end),
           requests: ($b.requests // 0), ok: ($b.ok // 0), error_count: ($b.error_count // 0),
           errors: ($b.errors // {}), warmup_s: ($b.warmup_s // 0), duration_s: ($b.duration_s // 0),
           req_per_s: ($b.requests_per_s // 0), mib_per_s: ($b.mib_per_s // 0),
           latency_ms: ($b.latency_ms // {}), by_op: ($b.by_op // {}), by_size: ($b.by_size // {}),
           interval_ok_min: ($ps | min // 0), interval_ok_max: ($ps | max // 0),
           interval_cv: (if $psmean > 0 then (($ps | map((. - $psmean) * (. - $psmean)) | add / length) | sqrt) / $psmean else 0 end),
           intervals: ($b.intervals // []),
           wall_s: ($wall_ms / 1000), server_cpu_s: ($cpu_usec / 1e6),
           server_cpu_util: (if $wall_ms > 0 then $cpu_usec / 1e3 / $wall_ms / ($cpus | tonumber) else 0 end),
           client_cpu_s: (($t[1] // 0) + ($t[2] // 0)),
           client_cores: (if ($t[0] // 0) > 0 then (($t[1] // 0) + ($t[2] // 0)) / $t[0] else 0 end),
           anon_peak_mib: ([$s[][0]] | max // 0 | . / 1048576),
           anon_first_mib: (($s[0][0] // 0) / 1048576), anon_last_mib: (($s[-1][0] // 0) / 1048576),
           anon_kernel_peak_mib: ([$s[] | .[0] + .[1]] | max // 0 | . / 1048576),
           dirty_peak_mib: ([$s[] | (.[7] // 0) + (.[8] // 0)] | max // 0 | . / 1048576),
           sock_peak_mib: ([$s[][9] // 0] | max // 0 | . / 1048576),
           current_peak_mib: ([$s[][3]] | max // 0 | . / 1048576),
           threads_peak: ([$s[][4]] | max // 0),
           memory_peak_mib: (($mempeak | tonumber) / 1048576),
           disk_read_mib: ($rbytes / 1048576), disk_write_mib: ($wbytes / 1048576),
           cold_evicted_files: (if $cache == "eviction-advised" or $cache == "eviction-no-files" then ($evicted | tonumber) else null end)}' \
        >>"${RESULTS}"
    RUN_OK="$(jq -r '.ok' <<<"$(tail -n 1 "${RESULTS}")")"
    log "  ${op}/${cache} ${SIZE} c${conc}: $(jq -r '"\(.status) \(.req_per_s * 10 | floor / 10) req/s \(.mib_per_s * 10 | floor / 10) MiB/s p50 \(.latency_ms.p50 // 0) p99 \(.latency_ms.p99 // 0) ms, srv cpu \(.server_cpu_util * 100 | floor)%, client \(.client_cores * 100 | floor)% core, anon \(.anon_peak_mib | floor) MiB, disk r/w \(.disk_read_mib | floor)/\(.disk_write_mib | floor) MiB"' <<<"$(tail -n 1 "${RESULTS}")")"
}

# amount SIZE COUNT : load arguments, count-based for large objects.
amount() {
    if is_large "$1"; then
        echo "--count $2"
    else
        echo "--duration ${DURATION} --warmup ${WARMUP}"
    fi
}

# matrix PHASE MEM CPUS FSYNC REP "SIZES" "CONCURRENCIES" "OPS" ["MIXED_CONCURRENCIES"]
matrix() {
    PHASE="$1" REP="$5"
    local mem="$2" cpus="$3" fsync="$4" sizes="$6" concs="$7" ops=" $8 " mixed_concs="${9:-$7}" c n keys tag est cache=populated
    for SIZE in ${sizes}; do
        # shellcheck disable=SC2086
        keys="$(keys_for "${SIZE}" "$(max_of ${concs})")"
        tag="${PHASE}-r${REP}-${mem}m-${cpus//./_}c-${fsync}-${SIZE}"
        if [[ "${ops}" == *" put "* ]]; then
            for c in ${concs}; do
                log "${PHASE} rep ${REP}: ${mem} MiB, ${cpus} CPU, fsync ${fsync}, ${SIZE} put c${c}"
                group_begin "${tag}-put-c${c}" "${mem}" "${cpus}" "${fsync}"
                # shellcheck disable=SC2046
                n=$((c > LARGE_OBJECTS ? c : LARGE_OBJECTS))
                run put - "${c}" 0 "$(est_load "${SIZE}" "${n}")" --prefix put/ put --size "${SIZE}" -c "${c}" \
                    $(amount "${SIZE}" "${n}")
                group_end
            done
        fi
        [[ "${ops}" == *" get "* || "${ops}" == *" cold "* || "${ops}" == *" mixed "* ]] || continue
        log "${PHASE} rep ${REP}: ${mem} MiB, ${cpus} CPU, fsync ${fsync}, ${SIZE} reads over ${keys} keys"
        group_begin "${tag}-read" "${mem}" "${cpus}" "${fsync}"
        c=$((keys < 32 ? keys : 32))
        run populate - "${c}" "${keys}" "$(est_populate "${SIZE}" "${keys}")" --prefix obj/ put --size "${SIZE}" --count "${keys}" -c "${c}"
        cache=populated
        if [[ "${ops}" == *" get "* ]]; then
            for c in ${concs}; do
                # shellcheck disable=SC2046
                run get "${cache}" "${c}" "${keys}" "$(est_load "${SIZE}" "${keys}")" --prefix obj/ get --size "${SIZE}" --keys "${keys}" -c "${c}" \
                    $(amount "${SIZE}" "${keys}")
            done
        fi
        if [[ "${ops}" == *" cold "* ]]; then
            est="$(est_populate "${SIZE}" "${keys}")"
            for c in ${concs}; do
                cold_restart "${est}" || true
                run get "${COLD_CACHE}" "${c}" "${keys}" "${est}" --prefix obj/ get --size "${SIZE}" --keys "${keys}" -c "${c}" \
                    --count "${keys}"
                if [[ "${COLD_CACHE}" != not-run ]]; then cache=post-restart; fi
            done
        fi
        if [[ "${ops}" == *" mixed "* ]]; then
            for c in ${mixed_concs}; do
                # shellcheck disable=SC2046
                run mixed "${cache}" "${c}" "${keys}" "$(est_load "${SIZE}" "$((2 * keys))")" --prefix obj/ mixed --size "${SIZE}" --keys "${keys}" \
                    --read-ratio "${READ_RATIO}" -c "${c}" $(amount "${SIZE}" "$((2 * keys))")
            done
        fi
        group_end
    done
}

# sustained SIZE CONCURRENCY : one long write-only run; keys wrap (overwrite) at LIVE_BYTES.
sustained() {
    PHASE=S REP=1 SIZE="$1"
    local c="$2" wrap
    wrap=$((LIVE_BYTES / $(size_bytes "${SIZE}")))
    ! is_large "${SIZE}" || wrap=4
    log "S: ${MEM} MiB, ${CPUS} CPU, sustained ${SIZE} put c${c}, keys wrap at ${wrap}"
    group_begin "S-${MEM}m-${CPUS//./_}c-${SIZE}-sustained-c${c}" "${MEM}" "${CPUS}" on
    if is_large "${SIZE}"; then
        run put - "${c}" "${wrap}" "$(est_bytes "$(($(size_bytes "${SIZE}") * SUSTAIN_GB_COUNT))")" \
            --prefix sus/ --interval 10s put --size "${SIZE}" -c "${c}" \
            --keys "${wrap}" --count "${SUSTAIN_GB_COUNT}"
    else
        run put - "${c}" "${wrap}" "$(($(seconds "${SUSTAIN}") + 10))" --prefix sus/ --interval "${SUSTAIN_INTERVAL}" put --size "${SIZE}" \
            -c "${c}" --keys "${wrap}" --duration "${SUSTAIN}"
    fi
    group_end
}

# size_mix DURATION KEYS : writes only, then (if MIX_READS) READ_RATIO reads, over KEYS keys of
# SIZE_MIX at c16.
size_mix() {
    PHASE=M REP=1 SIZE=mix
    local duration="$1" keys="$2"
    log "M: ${MEM} MiB, ${CPUS} CPU, size mix ${SIZE_MIX} over ${keys} keys, c16, ${duration}"
    group_begin "M-${MEM}m-${CPUS//./_}c-mix${SOCKET_BUFFER:+-sb${SOCKET_BUFFER}}" "${MEM}" "${CPUS}" on
    local est=$(($(seconds "${duration}") + 60))
    run put - 16 "${keys}" "${est}" --prefix mix/ --interval "${SUSTAIN_INTERVAL}" put \
        --size-mix "${SIZE_MIX}" -c 16 --keys "${keys}" --duration "${duration}"
    if ((MIX_READS)); then
        if ((RUN_OK < keys)); then
            run populate - 16 "${keys}" "${est}" --prefix mix/ put --size-mix "${SIZE_MIX}" -c 16 \
                --count "$((keys - RUN_OK))" --offset "${RUN_OK}"
        fi
        run mixed populated 16 "${keys}" "${est}" --prefix mix/ --interval "${SUSTAIN_INTERVAL}" mixed \
            --size-mix "${SIZE_MIX}" --keys "${keys}" --read-ratio "${READ_RATIO}" -c 16 \
            --duration "${duration}"
    fi
    group_end
}

# multipart : one 1 GB multipart PUT per part concurrency, then a GET of the first object.
multipart() {
    PHASE=MP REP=1 SIZE=1000000000
    local pc first=""
    log "MP: ${MEM} MiB, ${CPUS} CPU, 1 GB multipart put, ${MULTIPART_PART_SIZE} parts, part concurrency ${MULTIPART_PART_CONCURRENCIES}"
    group_begin "MP-${MEM}m-${CPUS//./_}c-multipart" "${MEM}" "${CPUS}" on
    for pc in ${MULTIPART_PART_CONCURRENCIES}; do
        run "put-multipart-pc${pc}" - 1 1 "$(est_bytes 1000000000)" --prefix "mp${pc}/" put --size "${SIZE}" \
            --count 1 --multipart --part-size "${MULTIPART_PART_SIZE}" --part-concurrency "${pc}"
        if [[ -z "${first}" ]]; then
            first="${pc}"
            ((RUN_OK < 1)) || run get-multipart populated 1 1 "$(est_bytes 1000000000)" --prefix "mp${first}/" get \
                --size "${SIZE}" --keys 1 --count 1 --verify-every 1
        fi
    done
    if ((!G_SKIP)); then
        docker logs "${G_NAME}" 2>&1 | grep 'method=POST' >"${OUT}/logs/MP-posts.log" || true
    fi
    group_end
}

# sockbuf : the SOCKBUF preset (see PHASES).
sockbuf() {
    MIX_READS=0 size_mix "${MIX_DURATION:-180s}" "${MIX_KEYS:-500}"
    if [[ "$(tail -n 1 "${GROUPS_LOG}" | jq -r '.oom_killed')" == true ]]; then
        log "SOCKBUF: size mix OOM-killed; again with SOCKET_BUFFER=${SOCKBUF_FALLBACK}"
        SOCKET_BUFFER="${SOCKBUF_FALLBACK}" MIX_READS=0 size_mix "${MIX_DURATION:-180s}" "${MIX_KEYS:-500}"
    fi
    matrix SB "${MEM}" "${CPUS}" on 1 1000000000 1 "put get"
    matrix SB "${MEM}" "${CPUS}" on 1 5000000 "32 128" put
    MULTIPART_PART_CONCURRENCIES=8 multipart
}

# rebench : the REBENCH preset (see PHASES).
rebench() {
    matrix RB "${MEM}" "${CPUS}" on 1 5000 32 "put get"
    matrix RB "${MEM}" "${CPUS}" on 1 5000000 32 "put get mixed" 128
    matrix RB "${MEM}" "${CPUS}" on 1 1000000000 1 "put get"
    matrix RB "${MEM}" "${CPUS}" on 1 5000000 128 put
    multipart
    MIX_READS=0 size_mix "${MIX_DURATION:-180s}" "${MIX_KEYS:-500}"
    matrix RB "${MEM}" "${CPUS}" off 1 5000 32 put
    matrix RB "${MEM}" "${CPUS}" on 1 5000000 8 put
}

summarize() {
    [[ -s "${RESULTS}" ]] || return 0
    jq -r '[.phase, .rep, .mem_mib, .cpus, .fsync, .size, .op, .cache, .concurrency, .keys, .status,
            .requests, .ok, .error_count, (.req_per_s | . * 10 | round / 10), (.mib_per_s | . * 10 | round / 10),
            .latency_ms.p50, .latency_ms.p90, .latency_ms.p99, .latency_ms.max,
            ((.interval_cv // .per_second_cv // 0) | . * 1000 | round / 1000), (.server_cpu_s | . * 100 | round / 100),
            (.server_cpu_util | . * 1000 | round / 1000), (.client_cores | . * 1000 | round / 1000),
            (.anon_peak_mib | . * 10 | round / 10), ((.dirty_peak_mib // 0) | . * 10 | round / 10),
            (.memory_peak_mib | . * 10 | round / 10),
            (.disk_read_mib | round), (.disk_write_mib | round), .wall_s] | @csv' "${RESULTS}" \
        | sed '1i "phase","rep","mem_mib","cpus","fsync","size","op","cache","concurrency","keys","status","requests","ok","errors","req_per_s","mib_per_s","p50_ms","p90_ms","p99_ms","max_ms","interval_cv","server_cpu_s","server_cpu_util","client_cores","anon_peak_mib","dirty_peak_mib","memory_peak_mib","disk_read_mib","disk_write_mib","wall_s"' \
            >"${OUT}/results.csv"
    jq -s -r '
        def median: sort | if length == 0 then 0 elif length % 2 == 1 then .[length / 2 | floor]
            else (.[length / 2 - 1] + .[length / 2]) / 2 end;
        def r(n): . * n | round / n;
        map(.phase |= (if . == "D" then "A" else . end))
        | group_by([.phase, .mem_mib, .cpus, .fsync, .size_bytes, .op, .cache, .concurrency])
        | map((map(select(.status == "ok"))) as $ok
            | ($ok | map(.req_per_s)) as $rps
            | ($rps | median) as $m
            | [.[0].phase, .[0].mem_mib, .[0].cpus, .[0].fsync, .[0].size,
               .[0].op, .[0].cache, .[0].concurrency, length, ($ok | length),
               ($m | r(10)), ($ok | map(.mib_per_s) | median | r(10)),
               (if $m > 0 and ($rps | length) > 1 then (($rps | max) - ($rps | min)) / $m * 100 | r(10) else 0 end),
               ($ok | map(.latency_ms.p50) | median | r(100)), ($ok | map(.latency_ms.p90) | median | r(100)),
               ($ok | map(.latency_ms.p99) | median | r(100)), ($ok | map(.latency_ms.max) | max // 0 | r(100)),
               (map(.error_count) | add),
               ($ok | map(.server_cpu_util) | median | r(1000)), ($ok | map(.client_cores) | median | r(1000)),
               (map(.anon_peak_mib) | max | r(10)), (map(select(.status == "skipped_deadline")) | length),
               ($ok | map(.disk_read_mib / (.wall_s + 0.001)) | median | r(10))])
        | .[] | @csv' "${RESULTS}" \
        | sed '1i "phase","mem_mib","cpus","fsync","size","op","cache","concurrency","runs","ok_runs","req_per_s","mib_per_s","spread_pct","p50_ms","p90_ms","p99_ms","max_ms","errors","server_cpu_util","client_cores","anon_peak_mib","skipped_deadline","disk_read_mib_per_s"' \
            >"${OUT}/summary.csv"
    echo
    echo "results: ${OUT}"
    tr -d '"' <"${OUT}/summary.csv" | column -t -s ,
}

# --- main ----------------------------------------------------------------------------------

if [[ -n "${SUMMARIZE:-}" ]]; then
    trap - EXIT
    summarize
    exit 0
fi

if [[ -z "${EVICT:-}" ]]; then
    if sudo -n true 2>/dev/null; then EVICT=1; else EVICT=0; fi
fi
deadline_init "${MAX_MINUTES}"
mkdir -p "${OUT}/runs" "${OUT}/logs"
: >"${RESULTS}"
: >"${GROUPS_LOG}"
ensure_image_and_bench
{
    environment_info
    echo "vm.dirty_ratio $(cat /proc/sys/vm/dirty_ratio), vm.dirty_background_ratio $(cat /proc/sys/vm/dirty_background_ratio)"
    echo "cold-read setup requested: $( ((EVICT)) && echo "posix_fadvise DONTNEED via sudo" || echo "restart only")"
    echo "time box: ${MAX_MINUTES} minutes"
    echo "socket buffer: ${SOCKET_BUFFER:-image default}"
    echo "phases: ${PHASES}; duration ${DURATION} after ${WARMUP} warm-up; sustained ${SUSTAIN}; working set ${WORKING_SET} bytes; repeats ${REPEATS}"
} | tee "${OUT}/environment.txt"

for phase in ${PHASES}; do
    case "${phase}" in
        R)
            matrix R "${MEM}" "${CPUS}" on 1 "5000 5000000" 32 "put get"
            LARGE_OBJECTS=1
            matrix R "${MEM}" "${CPUS}" on 1 1000000000 1 "put get"
            LARGE_OBJECTS=4
            ;;
        A)
            matrix A "${MEM}" "${CPUS}" on 1 "5000 5000000" "1 8 32 128" "put get cold mixed"
            matrix A "${MEM}" "${CPUS}" on 1 64000000 "1 4 16" "put get"
            matrix A "${MEM}" "${CPUS}" on 1 1000000000 "1 4" "put get"
            ;;
        S)
            sustained 5000 32
            sustained 5000000 16
            sustained 64000000 4
            sustained 1000000000 2
            ;;
        M) size_mix "${MIX_DURATION:-60s}" "${MIX_KEYS:-200}" ;;
        B) matrix B "${MEM}" "${CPUS}" off 1 "5000 5000000" 32 put ;;
        D)
            for ((rep = 2; rep <= REPEATS; rep++)); do
                matrix D "${MEM}" "${CPUS}" on "${rep}" "5000 5000000" 32 "put get cold mixed"
            done
            ;;
        C | custom)
            for ((rep = 1; rep <= REPEATS; rep++)); do
                for spec in ${SPECS}; do
                    if [[ "${phase}" == C ]]; then
                        matrix C "${spec%%:*}" "${spec#*:}" on "${rep}" "5000 5000000" 32 "${LADDER_OPS}"
                        if ((LADDER_LARGE)); then
                            LARGE_OBJECTS=1
                            matrix C "${spec%%:*}" "${spec#*:}" on "${rep}" 1000000000 1 "put get"
                            LARGE_OBJECTS=4
                        fi
                    else
                        matrix custom "${spec%%:*}" "${spec#*:}" "${FSYNC}" "${rep}" "${SIZES}" "${CONCURRENCIES}" "${OPS}"
                    fi
                done
            done
            ;;
        MP) multipart ;;
        REBENCH) rebench ;;
        SOCKBUF) sockbuf ;;
        *) echo "unknown phase ${phase}" >&2; exit 1 ;;
    esac
done

summarize
