#!/usr/bin/env bash
# PUT/GET throughput and latency of the Mucket container at given specs, measured with mucket-bench.
# Results go to dist/bench-<UTC time>/: results.jsonl (one line per measured run), results.csv,
# summary.csv (runs grouped by cell: median and spread over repeats) and a printed summary table.
#
# PHASES selects what runs (default "A D B C", the plan in docs/benchmarks.md):
#   A  256 MiB / 1 CPU, fsync on: SIZES x CONCURRENCIES x OPS, then LARGE_SIZE x LARGE_CONCURRENCIES
#   D  REPEATS-1 more repeats of A at concurrency 32 (A's large objects excluded)
#   B  fsync off: 4KiB and 1MiB, concurrency 8 and 32, put/get
#   C  each of SPECS: 4KiB and 1MiB, concurrency 32, put/get/mixed, REPEATS times (repeat-major)
#   custom  each of SPECS with FSYNC, SIZES, CONCURRENCIES, OPS, REPEATS as given
#
# Environment (all optional):
#   TAG            image (default mucket:dev; built with scripts/docker-build.sh if missing)
#   MEM, CPUS      spec of phases A, B, D (default 256 and 1)
#   FSYNC          on|off for the custom phase (default on)
#   SPECS          "MiB:cpus ..." for C and custom (default "128:0.25 128:0.5 256:0.5 256:1 512:1 512:2 1024:4")
#   SIZES          object sizes (default "4KiB 64KiB 1MiB 16MiB"); sizes >= 64MiB run count-based
#   CONCURRENCIES  (default "1 8 32 128")
#   OPS            subset of "put get cold mixed" (default all four): get = cache-warm reads;
#                  cold = container stopped, the volume's files evicted from the page cache, restarted,
#                  then every key read once; mixed = READ_RATIO GETs, the rest overwriting PUTs
#   LARGE_SIZE, LARGE_CONCURRENCIES, LARGE_COUNT   count-based large objects in A (128MiB, "1 4", 8)
#   DURATION, WARMUP   measured time and the warm-up before it (default 20s and 3s)
#   READ_RATIO     GET fraction of mixed (default 0.8)
#   WORKING_SET    bytes of distinct keys written for reads, as keys = WORKING_SET / size clamped to
#                  [8, 5000] (default 128MiB)
#   REPEATS        repeats of D, C and custom (default 3)
#   EVICT          1 evicts with `sudo -n` (posix_fadvise DONTNEED on the volume's files) before
#                  cold reads, 0 only restarts; default 1 if passwordless sudo works
#   MIN_FREE_GB    stop when / has less free (default 15)
#   OUT            output directory
#
# Server CPU seconds come from the container's cgroup cpu.stat, disk bytes from its io.stat, anon
# memory from memory.stat sampled every 0.2 s; client CPU from /usr/bin/time around mucket-bench.
# Every container and volume it creates is named mucket-bench-<random>-... and removed on exit.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TAG="${TAG:-mucket:dev}"
PHASES="${PHASES:-A D B C}"
MEM="${MEM:-256}"
CPUS="${CPUS:-1}"
FSYNC="${FSYNC:-on}"
SPECS="${SPECS:-128:0.25 128:0.5 256:0.5 256:1 512:1 512:2 1024:4}"
SIZES="${SIZES:-4KiB 64KiB 1MiB 16MiB}"
CONCURRENCIES="${CONCURRENCIES:-1 8 32 128}"
OPS="${OPS:-put get cold mixed}"
LARGE_SIZE="${LARGE_SIZE:-128MiB}"
LARGE_CONCURRENCIES="${LARGE_CONCURRENCIES:-1 4}"
LARGE_COUNT="${LARGE_COUNT:-8}"
DURATION="${DURATION:-20s}"
WARMUP="${WARMUP:-3s}"
READ_RATIO="${READ_RATIO:-0.8}"
WORKING_SET="${WORKING_SET:-$((128 << 20))}"
REPEATS="${REPEATS:-3}"
MIN_FREE_GB="${MIN_FREE_GB:-15}"
OUT="${OUT:-${ROOT}/dist/bench-$(date -u +%Y%m%dT%H%M%SZ)}"
PREFIX="mucket-bench-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
ACCESS_KEY=bench-key
SECRET_KEY=bench-secret
BENCH="${ROOT}/target/release/mucket-bench"
RESULTS="${OUT}/results.jsonl"
GROUPS_LOG="${OUT}/groups.jsonl"
RUN_TIMEOUT=900
COUNT_THRESHOLD=$((64 << 20))
EVICT_PY='
import os, sys
n = 0
for root, _, files in os.walk(sys.argv[1]):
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

if [[ -z "${EVICT:-}" ]]; then
    if sudo -n true 2>/dev/null; then EVICT=1; else EVICT=0; fi
fi

RUN_N=0
G_NAME="" G_VOL="" G_FAILED=0 CG=""

size_bytes() {
    local s="$1" n unit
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

keys_for() {
    local k=$((WORKING_SET / $(size_bytes "$1")))
    ((k < 8)) && k=8
    ((k > 5000)) && k=5000
    echo "${k}"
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
    G_NAME="${PREFIX}-$1" G_MEM="$2" G_CPUS="$3" G_FSYNC="$4" G_FAILED=0 G_NOTE="" CG=""
    G_VOL="${G_NAME}"
    docker volume create "${G_VOL}" >/dev/null
    VOLUMES+=("${G_VOL}")
    start_container "${G_NAME}" "${G_VOL}" "${G_MEM}" "${G_CPUS}" --env MUCKET_FSYNC="${G_FSYNC}"
    if ! container_up; then
        G_FAILED=1 G_NOTE="not healthy within 60 s"
        log "  FAIL: ${G_NOTE}"
    fi
}

# group_end : clean stop (exit 0 expected), logs kept on failure, container and volume removed.
group_end() {
    local code oom
    docker stop --time 35 "${G_NAME}" >/dev/null 2>&1 || true
    code="$(docker inspect --format '{{.State.ExitCode}}' "${G_NAME}" 2>/dev/null || echo -1)"
    oom="$(docker inspect --format '{{.State.OOMKilled}}' "${G_NAME}" 2>/dev/null || echo unknown)"
    if [[ "${code}" != 0 || "${oom}" == true ]]; then
        G_FAILED=1
        G_NOTE="${G_NOTE:+${G_NOTE}; }exit ${code}, OOMKilled=${oom}"
    fi
    if ((G_FAILED)); then
        log "  group ${G_NAME#"${PREFIX}-"} FAILED: ${G_NOTE}"
        docker logs "${G_NAME}" 2>&1 | grep -v ' request ' >"${OUT}/logs/${G_NAME#"${PREFIX}-"}.log" || true
        docker logs "${G_NAME}" 2>&1 | tail -n 300 >"${OUT}/logs/${G_NAME#"${PREFIX}-"}.tail.log" || true
    fi
    jq -c -n --arg group "${G_NAME#"${PREFIX}-"}" --argjson exit "${code}" --arg oom "${oom}" \
        --argjson failed "${G_FAILED}" --arg note "${G_NOTE}" \
        '{group: $group, exit_code: $exit, oom_killed: ($oom == "true"), failed: ($failed == 1), note: $note}' \
        >>"${GROUPS_LOG}"
    remove_container "${G_NAME}"
    docker volume rm "${G_VOL}" >/dev/null 2>&1 || true
}

# cold_restart : stop, evict the volume's files from the page cache, start again.
cold_restart() {
    local code mp evicted=0
    docker stop --time 35 "${G_NAME}" >/dev/null 2>&1 || true
    code="$(docker inspect --format '{{.State.ExitCode}}' "${G_NAME}")"
    if [[ "${code}" != 0 ]]; then
        G_FAILED=1 G_NOTE="${G_NOTE:+${G_NOTE}; }exit ${code} on stop before cold read"
    fi
    if ((EVICT)); then
        mp="$(docker volume inspect --format '{{.Mountpoint}}' "${G_VOL}")"
        evicted="$(sudo -n python3 -I -c "${EVICT_PY}" "${mp}")" || evicted=-1
    fi
    COLD_EVICTED="${evicted}"
    docker start "${G_NAME}" >/dev/null
    container_up || { G_FAILED=1 G_NOTE="${G_NOTE:+${G_NOTE}; }not healthy after restart"; return 1; }
}

# run OP CACHE CONCURRENCY KEYS BENCH_ARGS... : one measured mucket-bench invocation.
run() {
    local op="$1" cache="$2" conc="$3" keys="$4"
    shift 4
    RUN_N=$((RUN_N + 1))
    local base
    base="${OUT}/runs/$(printf '%04d' "${RUN_N}")-${PHASE}-r${REP}-${G_MEM}m-${G_CPUS}c-fsync_${G_FSYNC}-${SIZE}-${op}-${cache}-c${conc}"
    local rc=0 cpu0=0 cpu1=0 io0="0 0" io1="0 0" t0 wall_ms alive=true status=ok
    : >"${base}.samples"
    if ((G_FAILED)) || ! running "${G_NAME}"; then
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
            timeout "${RUN_TIMEOUT}" "${BENCH}" --timeout 120s "$@" >"${base}.json" 2>"${base}.err" || rc=$?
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
        --arg fsync "${G_FSYNC}" --arg size "${SIZE}" --argjson size_bytes "$(size_bytes "${SIZE}")" \
        --arg op "${op}" --arg cache "${cache}" --argjson conc "${conc}" --argjson keys "${keys}" \
        --arg status "${status}" --argjson wall_ms "${wall_ms}" \
        --argjson cpu_usec "$((cpu1 - cpu0))" \
        --argjson rbytes "$(( ${io1% *} - ${io0% *} ))" --argjson wbytes "$(( ${io1#* } - ${io0#* } ))" \
        --arg time "$(tail -n 1 "${base}.time")" --arg evicted "${COLD_EVICTED:-}" \
        --arg mempeak "$(cat "${CG}/memory.peak" 2>/dev/null || echo 0)" \
        --slurpfile b "${base}.json" --rawfile samples "${base}.samples" '
        ($b[0]) as $b
        | ($samples | split("\n") | map(select(length > 0) | split(" ") | map(tonumber))) as $s
        | ($time | split(" ") | map(tonumber? // 0)) as $t
        | (($b.per_second // []) | if length > 2 then .[1:-1] else . end) as $ps
        | ($ps | if length > 0 then add / length else 0 end) as $psmean
        | {phase: $phase, rep: $rep, mem_mib: $mem, cpus: ($cpus | tonumber), fsync: $fsync,
           size: $size, size_bytes: $size_bytes, op: $op, cache: $cache, concurrency: $conc,
           keys: $keys, status: (if $status == "ok" and ($b.error_count // 1) > 0 then "errors" else $status end),
           requests: ($b.requests // 0), ok: ($b.ok // 0), error_count: ($b.error_count // 0),
           errors: ($b.errors // {}), warmup_s: ($b.warmup_s // 0), duration_s: ($b.duration_s // 0),
           req_per_s: ($b.requests_per_s // 0), mib_per_s: ($b.mib_per_s // 0),
           latency_ms: ($b.latency_ms // {}), by_op: ($b.by_op // {}),
           per_second_min: ($ps | min // 0), per_second_max: ($ps | max // 0),
           per_second_cv: (if $psmean > 0 then (($ps | map((. - $psmean) * (. - $psmean)) | add / length) | sqrt) / $psmean else 0 end),
           per_second: ($b.per_second // []),
           wall_s: ($wall_ms / 1000), server_cpu_s: ($cpu_usec / 1e6),
           server_cpu_util: (if $wall_ms > 0 then $cpu_usec / 1e3 / $wall_ms / ($cpus | tonumber) else 0 end),
           client_cpu_s: (($t[1] // 0) + ($t[2] // 0)),
           client_cores: (if ($t[0] // 0) > 0 then (($t[1] // 0) + ($t[2] // 0)) / $t[0] else 0 end),
           anon_peak_mib: ([$s[][0]] | max // 0 | . / 1048576),
           anon_kernel_peak_mib: ([$s[] | .[0] + .[1]] | max // 0 | . / 1048576),
           threads_peak: ([$s[][4]] | max // 0),
           memory_peak_mib: (($mempeak | tonumber) / 1048576),
           disk_read_mib: ($rbytes / 1048576), disk_write_mib: ($wbytes / 1048576),
           cold_evicted_files: (if $cache == "cold" then ($evicted | tonumber? // null) else null end)}' \
        >>"${RESULTS}"
    log "  ${op}/${cache} ${SIZE} c${conc}: $(jq -r '"\(.status) \(.req_per_s | floor) req/s \(.mib_per_s * 10 | floor / 10) MiB/s p50 \(.latency_ms.p50 // 0) p99 \(.latency_ms.p99 // 0) ms, srv cpu \(.server_cpu_util * 100 | floor)%, client \(.client_cores * 100 | floor)% core, disk r/w \(.disk_read_mib | floor)/\(.disk_write_mib | floor) MiB"' <<<"$(tail -n 1 "${RESULTS}")")"
}

# amount SIZE COUNT : load arguments, duration-based unless SIZE is large.
amount() {
    if (($(size_bytes "$1") >= COUNT_THRESHOLD)); then
        echo "--count $2"
    else
        echo "--duration ${DURATION} --warmup ${WARMUP}"
    fi
}

# matrix PHASE MEM CPUS FSYNC REP "SIZES" "CONCURRENCIES" "OPS"
matrix() {
    PHASE="$1" REP="$5"
    local mem="$2" cpus="$3" fsync="$4" sizes="$6" concs="$7" ops=" $8 " c keys tag large
    for SIZE in ${sizes}; do
        large=$(($(size_bytes "${SIZE}") >= COUNT_THRESHOLD))
        keys="$(keys_for "${SIZE}")"
        ((large)) && keys="${LARGE_COUNT}"
        tag="${PHASE}-r${REP}-${mem}m-${cpus//./_}c-${fsync}-${SIZE}"
        if [[ "${ops}" == *" put "* ]]; then
            for c in ${concs}; do
                log "${PHASE} rep ${REP}: ${mem} MiB, ${cpus} CPU, fsync ${fsync}, ${SIZE} put c${c}"
                group_begin "${tag}-put-c${c}" "${mem}" "${cpus}" "${fsync}"
                # shellcheck disable=SC2046
                run put - "${c}" 0 --prefix put/ put --size "${SIZE}" -c "${c}" $(amount "${SIZE}" "${LARGE_COUNT}")
                group_end
            done
        fi
        [[ "${ops}" == *" get "* || "${ops}" == *" cold "* || "${ops}" == *" mixed "* ]] || continue
        log "${PHASE} rep ${REP}: ${mem} MiB, ${cpus} CPU, fsync ${fsync}, ${SIZE} reads over ${keys} keys"
        group_begin "${tag}-read" "${mem}" "${cpus}" "${fsync}"
        c=$((keys < 32 ? keys : 32))
        run populate - "${c}" "${keys}" --prefix obj/ put --size "${SIZE}" --count "${keys}" -c "${c}"
        if [[ "${ops}" == *" get "* ]]; then
            for c in ${concs}; do
                # shellcheck disable=SC2046
                run get warm "${c}" "${keys}" --prefix obj/ get --size "${SIZE}" --keys "${keys}" -c "${c}" \
                    $(amount "${SIZE}" "${keys}")
            done
        fi
        if [[ "${ops}" == *" cold "* ]]; then
            for c in ${concs}; do
                ((G_FAILED)) || cold_restart || true
                run get cold "${c}" "${keys}" --prefix obj/ get --size "${SIZE}" --keys "${keys}" -c "${c}" \
                    --count "${keys}"
            done
        fi
        if [[ "${ops}" == *" mixed "* ]]; then
            for c in ${concs}; do
                # shellcheck disable=SC2046
                run mixed warm "${c}" "${keys}" --prefix obj/ mixed --size "${SIZE}" --keys "${keys}" \
                    --read-ratio "${READ_RATIO}" -c "${c}" $(amount "${SIZE}" "$((2 * keys))")
            done
        fi
        group_end
    done
}

summarize() {
    [[ -s "${RESULTS}" ]] || return 0
    jq -r '[.phase, .rep, .mem_mib, .cpus, .fsync, .size, .op, .cache, .concurrency, .keys, .status,
            .requests, .ok, .error_count, (.req_per_s | . * 10 | round / 10), (.mib_per_s | . * 10 | round / 10),
            .latency_ms.p50, .latency_ms.p90, .latency_ms.p99, .latency_ms.max,
            (.per_second_cv | . * 1000 | round / 1000), (.server_cpu_s | . * 100 | round / 100),
            (.server_cpu_util | . * 1000 | round / 1000), (.client_cores | . * 1000 | round / 1000),
            (.anon_peak_mib | . * 10 | round / 10), (.memory_peak_mib | . * 10 | round / 10),
            (.disk_read_mib | round), (.disk_write_mib | round), .wall_s] | @csv' "${RESULTS}" \
        | sed '1i "phase","rep","mem_mib","cpus","fsync","size","op","cache","concurrency","keys","status","requests","ok","errors","req_per_s","mib_per_s","p50_ms","p90_ms","p99_ms","max_ms","per_second_cv","server_cpu_s","server_cpu_util","client_cores","anon_peak_mib","memory_peak_mib","disk_read_mib","disk_write_mib","wall_s"' \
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
               (map(.anon_peak_mib) | max | r(10)),
               ($ok | map(.disk_read_mib / (.wall_s + 0.001)) | median | r(10))])
        | .[] | @csv' "${RESULTS}" \
        | sed '1i "phase","mem_mib","cpus","fsync","size","op","cache","concurrency","runs","ok_runs","req_per_s","mib_per_s","spread_pct","p50_ms","p90_ms","p99_ms","max_ms","errors","server_cpu_util","client_cores","anon_peak_mib","disk_read_mib_per_s"' \
            >"${OUT}/summary.csv"
    echo
    echo "results: ${OUT}"
    tr -d '"' <"${OUT}/summary.csv" | column -t -s ,
}

# --- main ----------------------------------------------------------------------------------

mkdir -p "${OUT}/runs" "${OUT}/logs"
: >"${RESULTS}"
: >"${GROUPS_LOG}"
ensure_image_and_bench
{
    environment_info
    echo "vm.dirty_ratio $(cat /proc/sys/vm/dirty_ratio), vm.dirty_background_ratio $(cat /proc/sys/vm/dirty_background_ratio)"
    echo "cold-read eviction: $( ((EVICT)) && echo "posix_fadvise DONTNEED via sudo" || echo "restart only")"
    echo "phases: ${PHASES}; duration ${DURATION} after ${WARMUP} warm-up; working set ${WORKING_SET} bytes; repeats ${REPEATS}"
} | tee "${OUT}/environment.txt"

for phase in ${PHASES}; do
    case "${phase}" in
        A)
            matrix A "${MEM}" "${CPUS}" on 1 "${SIZES}" "${CONCURRENCIES}" "${OPS}"
            [[ -z "${LARGE_SIZE}" ]] || matrix A "${MEM}" "${CPUS}" on 1 "${LARGE_SIZE}" "${LARGE_CONCURRENCIES}" "${OPS}"
            ;;
        D)
            for ((rep = 2; rep <= REPEATS; rep++)); do
                matrix D "${MEM}" "${CPUS}" on "${rep}" "${SIZES}" 32 "${OPS}"
            done
            ;;
        B) matrix B "${MEM}" "${CPUS}" off 1 "4KiB 1MiB" "8 32" "put get" ;;
        C | custom)
            for ((rep = 1; rep <= REPEATS; rep++)); do
                for spec in ${SPECS}; do
                    if [[ "${phase}" == C ]]; then
                        matrix C "${spec%%:*}" "${spec#*:}" on "${rep}" "4KiB 1MiB" 32 "put get mixed"
                    else
                        matrix custom "${spec%%:*}" "${spec#*:}" "${FSYNC}" "${rep}" "${SIZES}" "${CONCURRENCIES}" "${OPS}"
                    fi
                done
            done
            ;;
        *) echo "unknown phase ${phase}" >&2; exit 1 ;;
    esac
done

summarize
