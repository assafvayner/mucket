#!/usr/bin/env bash
# Measures the smallest container spec Mucket runs in: for each memory limit (descending) it runs
# every workload against a fresh container and volume, then compares CPU limits at one memory
# limit. Results go to dist/spec-probe-<UTC time>/results.{jsonl,csv}; a table is printed at the end.
#
# Environment (all optional):
#   TAG         image to probe (default mucket:dev; built with scripts/docker-build.sh if missing)
#   MEM_LIMITS  MiB, descending (default "512 256 128 96 64 48 32 24 16"); each workload stops
#               descending two limits after its first failure
#   CPUS        --cpus for the memory search (default 1)
#   WORKLOADS   subset of "idle small medium large highconc listing" (listing includes restart)
#   PHASES      "memory", "cpu" or both (default "memory cpu")
#   CPU_MEM     MiB for the CPU comparison (default: smallest limit where every workload passed)
#   CPU_LIST    --cpus values to compare (default "0.25 0.5 1 2")
#   OUT         output directory
#
# Memory is read from the container's cgroup v2 directory on the host (the image is `scratch`, so
# nothing can be read from inside): memory.peak (exact, but includes page cache and the runtime's
# own setup), plus memory.stat anon/kernel and the process's thread count sampled every 0.2 s
# (misses spikes shorter than that).
# Every container and volume it creates is named mucket-spec-<random>-... and removed on exit.
set -euo pipefail

for tool in docker jq curl awk; do
    command -v "${tool}" >/dev/null || { echo "${tool} not found in PATH" >&2; exit 1; }
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TAG="${TAG:-mucket:dev}"
MEM_LIMITS="${MEM_LIMITS:-512 256 128 96 64 48 32 24 16}"
CPUS="${CPUS:-1}"
WORKLOADS="${WORKLOADS:-idle small medium large highconc listing}"
PHASES="${PHASES:-memory cpu}"
CPU_MEM="${CPU_MEM:-}"
CPU_LIST="${CPU_LIST:-0.25 0.5 1 2}"
OUT="${OUT:-${ROOT}/dist/spec-probe-$(date -u +%Y%m%dT%H%M%SZ)}"
PREFIX="mucket-spec-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
ACCESS_KEY=spec-probe-key
SECRET_KEY=spec-probe-secret
LARGE_MIN_FREE_KB=$((3 * 1000 * 1000))
STEP_TIMEOUT=1800
BENCH="${ROOT}/target/release/mucket-bench"
RESULTS="${OUT}/results.jsonl"
CONTAINERS=()
VOLUMES=()
SAMPLER_PID=""

cleanup() {
    local status=$?
    stop_sampler
    for name in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
        docker rm --force "${name}" >/dev/null 2>&1 || true
    done
    for vol in ${VOLUMES[@]+"${VOLUMES[@]}"}; do
        docker volume rm "${vol}" >/dev/null 2>&1 || true
    done
    echo "cleaned up ${PREFIX}"
    exit "${status}"
}
trap cleanup EXIT

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

now_ms() { date +%s%3N; }

free_kb() { df --output=avail -k / | tail -n 1 | tr -d ' '; }

# --- container lifecycle -------------------------------------------------------------------

# start_container NAME VOLUME MEM_MIB CPUS
start_container() {
    local name="$1" vol="$2" mem="$3" cpus="$4"
    CONTAINERS+=("${name}")
    docker run --detach --name "${name}" --stop-timeout 35 \
        --memory "${mem}m" --memory-swap "${mem}m" --cpus "${cpus}" \
        --publish 127.0.0.1::9000 --volume "${vol}:/data" \
        --env MUCKET_ROOT_ACCESS_KEY="${ACCESS_KEY}" --env MUCKET_ROOT_SECRET_KEY="${SECRET_KEY}" \
        "${TAG}" >/dev/null
}

remove_container() {
    docker rm --force "$1" >/dev/null 2>&1 || true
}

running() {
    [[ "$(docker inspect --format '{{.State.Running}}' "$1" 2>/dev/null)" == true ]]
}

endpoint() {
    echo "http://$(docker port "$1" 9000/tcp | head -n 1)"
}

# wait_ready NAME : waits for /-/health to answer, then for Docker to report healthy.
# Sets READY_MS (start of wait -> HTTP 200) and HEALTHY_MS (-> Docker healthy).
wait_ready() {
    local name="$1" t0 url="" status
    t0="$(now_ms)"
    READY_MS="" HEALTHY_MS=""
    while (($(now_ms) - t0 < 60000)); do
        running "${name}" || return 1
        [[ -n "${url}" ]] || url="$(endpoint "${name}" 2>/dev/null)/-/health" || url=""
        if [[ -n "${url}" ]] && curl -fsS -o /dev/null --max-time 1 "${url}" 2>/dev/null; then
            READY_MS=$(($(now_ms) - t0))
            break
        fi
        sleep 0.05
    done
    [[ -n "${READY_MS}" ]] || return 1
    while (($(now_ms) - t0 < 60000)); do
        status="$(docker inspect --format '{{.State.Status}} {{.State.Health.Status}}' "${name}")"
        case "${status}" in
            "running healthy") HEALTHY_MS=$(($(now_ms) - t0)); return 0 ;;
            exited* | dead*) return 1 ;;
        esac
        sleep 0.2
    done
    return 1
}

cgroup_dir() {
    local pid
    pid="$(docker inspect --format '{{.State.Pid}}' "$1")"
    [[ "${pid}" != 0 ]] || return 1
    echo "/sys/fs/cgroup$(cut -d: -f3 "/proc/${pid}/cgroup")"
}

# --- measurement ---------------------------------------------------------------------------

# Appends "anon kernel file current threads" every 0.2 s while the cgroup exists.
sampler() {
    local cg="$1" out="$2" pid="$3" cur threads
    while true; do
        cur="$(cat "${cg}/memory.current" 2>/dev/null)" || { sleep 0.2; continue; }
        threads="$(awk '$1 == "Threads:" { print $2 }' "/proc/${pid}/status" 2>/dev/null)" || threads=0
        awk -v cur="${cur}" -v threads="${threads:-0}" \
            '$1 == "anon" { a = $2 } $1 == "kernel" { k = $2 } $1 == "file" { f = $2 }
            END { print a + 0, k + 0, f + 0, cur, threads }' "${cg}/memory.stat" 2>/dev/null >>"${out}" || true
        sleep 0.2
    done
}

start_sampler() {
    stop_sampler
    sampler "$1" "$2" "$3" &
    SAMPLER_PID=$!
}

stop_sampler() {
    if [[ -n "${SAMPLER_PID}" ]]; then
        kill "${SAMPLER_PID}" 2>/dev/null || true
        wait "${SAMPLER_PID}" 2>/dev/null || true
        SAMPLER_PID=""
    fi
}

# segment_open NAME : begins measuring a container's current cgroup.
segment_open() {
    local name="$1"
    CG="$(cgroup_dir "${name}")" || CG=""
    [[ -z "${CG}" ]] || start_sampler "${CG}" "${SAMPLES}" "$(docker inspect --format '{{.State.Pid}}' "${name}")"
}

# segment_close : folds the cgroup's counters into the run totals (call before the container stops).
segment_close() {
    local peak usec oom
    if [[ -n "${CG}" && -r "${CG}/memory.peak" ]]; then
        peak="$(cat "${CG}/memory.peak")"
        usec="$(awk '$1 == "usage_usec" { print $2 }' "${CG}/cpu.stat")"
        oom="$(awk '$1 == "oom_kill" { print $2 }' "${CG}/memory.events")"
        ((peak > PEAK)) && PEAK="${peak}"
        CPU_USEC=$((CPU_USEC + usec))
        OOM_EVENTS=$((OOM_EVENTS + oom))
    fi
    CG=""
    stop_sampler
}

# --- runs ----------------------------------------------------------------------------------

# run_begin WORKLOAD MEM CPUS PHASE : fresh volume and container; sets NAME, VOL, DIR, EP.
run_begin() {
    WORKLOAD="$1" MEM="$2" RUN_CPUS="$3" PHASE="$4"
    local tag="${WORKLOAD}-${MEM}m-${RUN_CPUS//./_}c"
    NAME="${PREFIX}-${tag}"
    VOL="${NAME}"
    DIR="${OUT}/${PHASE}-${tag}"
    mkdir -p "${DIR}"
    SAMPLES="${DIR}/samples-${WORKLOAD}"
    : >"${SAMPLES}"
    STATUS=pass REASON="" PEAK=0 CPU_USEC=0 OOM_EVENTS=0 READY_MS="" HEALTHY_MS="" CG=""
    EXTRA='{}'
    STEPS=()
    T0="$(now_ms)"
    docker volume create "${VOL}" >/dev/null
    VOLUMES+=("${VOL}")
    log "${PHASE} ${WORKLOAD} at ${MEM} MiB, ${RUN_CPUS} CPU"
    start_container "${NAME}" "${VOL}" "${MEM}" "${RUN_CPUS}"
    segment_open "${NAME}"
    if ! wait_ready "${NAME}"; then
        fail "not healthy within 60 s"
        return 1
    fi
    EP="$(endpoint "${NAME}")"
    extra startup_ready_ms "${READY_MS}"
}

fail() {
    if [[ "${STATUS}" == pass ]]; then
        STATUS=fail
        REASON="$*"
    fi
    log "  FAIL: $*"
}

extra() {
    EXTRA="$(jq -c --arg k "$1" --argjson v "$2" '.[$k] = $v' <<<"${EXTRA}")"
}

# step LABEL BENCH_ARGS... : runs mucket-bench; a non-zero exit or a dead container fails the run.
step() {
    local label="$1" n=${#STEPS[@]} rc=0
    shift
    local out="${DIR}/$(printf '%02d' "${n}")-${label}"
    STEPS+=("${label}")
    MUCKET_BENCH_ENDPOINT="${EP}" MUCKET_BENCH_ACCESS_KEY="${ACCESS_KEY}" \
        MUCKET_BENCH_SECRET_KEY="${SECRET_KEY}" timeout "${STEP_TIMEOUT}" \
        "${BENCH}" --timeout 300s "$@" >"${out}.json" 2>"${out}.err" || rc=$?
    if [[ -s "${out}.json" ]]; then
        log "  ${label}: $(jq -r '"\(.ok)/\(.requests) ok, \(.requests_per_s | floor) req/s, \(.mib_per_s * 10 | floor / 10) MiB/s, p99 \(.latency_ms.p99) ms, errors \(.errors)"' "${out}.json")"
    else
        echo '{}' >"${out}.json"
    fi
    if ((rc != 0)); then
        if running "${NAME}"; then
            fail "${label}: mucket-bench exited ${rc}"
        else
            fail "${label}: container died"
        fi
        return 1
    fi
    running "${NAME}" || { fail "${label}: container died"; return 1; }
}

# stop_container : clean stop; a non-zero exit fails the run. Sets STOP_MS.
stop_container() {
    local t0 code
    segment_close
    t0="$(now_ms)"
    docker stop --time 35 "${NAME}" >/dev/null 2>&1 || true
    STOP_MS=$(($(now_ms) - t0))
    code="$(docker inspect --format '{{.State.ExitCode}}' "${NAME}")"
    [[ "${code}" == 0 ]] || fail "exited ${code} on stop"
}

restart_container() {
    docker start "${NAME}" >/dev/null
    segment_open "${NAME}"
    wait_ready "${NAME}" || { fail "not healthy within 60 s after restart"; return 1; }
    EP="$(endpoint "${NAME}")"
}

# sqlite_bytes : size of meta.sqlite plus any WAL in the stopped container's volume.
sqlite_bytes() {
    docker cp "${NAME}:/data/." - 2>/dev/null \
        | tar -tvf - 2>/dev/null \
        | awk '$NF ~ /meta\.sqlite(-wal)?$/ { s += $3 } END { print s + 0 }'
}

# finish : stops the container if it still runs and records the run as WORKLOAD.
finish() {
    local oom exit_code restarts
    if running "${NAME}"; then
        stop_container
    else
        segment_close
    fi
    oom="$(docker inspect --format '{{.State.OOMKilled}}' "${NAME}" 2>/dev/null || echo unknown)"
    exit_code="$(docker inspect --format '{{.State.ExitCode}}' "${NAME}" 2>/dev/null || echo -1)"
    restarts="$(docker inspect --format '{{.RestartCount}}' "${NAME}" 2>/dev/null || echo -1)"
    if [[ "${oom}" == true || "${exit_code}" == 137 ]]; then
        STATUS=fail
        REASON="OOM-killed (OOMKilled=${oom}, exit ${exit_code})${REASON:+ during ${REASON%%:*}}"
        log "  FAIL: ${REASON}"
    fi
    if [[ "${STATUS}" == fail ]]; then
        docker logs "${NAME}" >"${DIR}/container-${WORKLOAD}.log" 2>&1 || true
    else
        docker logs "${NAME}" 2>&1 | grep -v ' request ' | tail -n 200 >"${DIR}/container-${WORKLOAD}.log" || true
    fi
    record "${WORKLOAD}" "${oom}" "${exit_code}" "${restarts}" $(($(now_ms) - T0))
}

cleanup_run() {
    remove_container "${NAME}"
    docker volume rm "${VOL}" >/dev/null 2>&1 || true
}

# record WORKLOAD OOM EXIT RESTARTS WALL_MS : appends one JSON line to results.jsonl.
record() {
    local steps='{}' i f
    for i in "${!STEPS[@]}"; do
        f="${DIR}/$(printf '%02d' "${i}")-${STEPS[i]}.json"
        steps="$(jq -c --arg k "${STEPS[i]}" --slurpfile v "${f}" '.[$k] = $v[0]' <<<"${steps}")"
    done
    jq -c -n \
        --arg phase "${PHASE}" --arg workload "$1" --argjson mem "${MEM}" --arg cpus "${RUN_CPUS}" \
        --arg status "${STATUS}" --arg reason "${REASON}" --arg oom "$2" --argjson exit "$3" \
        --argjson restarts "$4" --argjson wall_ms "$5" --argjson peak "${PEAK}" \
        --argjson cpu_usec "${CPU_USEC}" --argjson oom_events "${OOM_EVENTS}" \
        --argjson extra "${EXTRA}" --argjson steps "${steps}" \
        --rawfile samples "${SAMPLES}" '
        ($samples | split("\n") | map(select(length > 0) | split(" ") | map(tonumber))) as $s
        | {phase: $phase, workload: $workload, mem_mib: $mem, cpus: ($cpus | tonumber),
           status: $status, reason: $reason, oom_killed: ($oom == "true"), exit_code: $exit,
           restart_count: $restarts, oom_kill_events: $oom_events,
           memory_peak_bytes: $peak,
           anon_peak_bytes: ([$s[][0]] | max // 0),
           kernel_peak_bytes: ([$s[][1]] | max // 0),
           anon_kernel_peak_bytes: ([$s[] | .[0] + .[1]] | max // 0),
           current_peak_sampled_bytes: ([$s[][3]] | max // 0),
           threads_peak: ([$s[][4]] | max // 0),
           samples: ($s | length),
           cpu_seconds: ($cpu_usec / 1e6), wall_seconds: ($wall_ms / 1000),
           extra: $extra, steps: $steps}' >>"${RESULTS}"
    log "  -> ${STATUS}${REASON:+ (${REASON})}, memory.peak $((PEAK >> 20)) MiB, cpu $((CPU_USEC / 1000)) ms"
}

# --- workloads -----------------------------------------------------------------------------

w_idle() {
    sleep 30
    running "${NAME}" || fail "container died while idle"
}

w_small() {
    step put --prefix small/ put --size 4KiB --count 20000 --concurrency 32 \
        && step get --prefix small/ get --size 4KiB --keys 20000 --count 20000 --concurrency 32
}

w_medium() {
    step put --prefix medium/ put --size 1MiB --count 500 --concurrency 16 \
        && step get --prefix medium/ get --size 1MiB --keys 500 --count 500 --concurrency 16
}

w_large() {
    local free
    free="$(free_kb)"
    extra free_kb_before "${free}"
    if ((free < LARGE_MIN_FREE_KB)); then
        STATUS=skip REASON="only ${free} KiB free on /, need ${LARGE_MIN_FREE_KB}"
        log "  SKIP: ${REASON}"
        return 0
    fi
    step put-1g --prefix large/ put --size 1GiB --count 1 \
        && step get-1g --prefix large/ get --size 1GiB --keys 1 --count 1 --verify-every 1 \
        && step delete-1g --prefix large/ delete --keys 1 \
        && step put-4x256m --prefix quad/ put --size 256MiB --count 4 --concurrency 4
}

w_highconc() {
    step put --prefix hc/ put --size 4KiB --count 1000 --concurrency 32 \
        && step get --prefix hc/ get --size 4KiB --keys 1000 --duration 30s --concurrency 256
}

# listing, then the restart run on the same volume (recorded as its own row).
w_listing() {
    local db10k db100k
    step put-10k --prefix list/ put --size 4KiB --count 10000 --concurrency 64 || return 1
    stop_container
    db10k="$(sqlite_bytes)"
    extra sqlite_bytes_10k "${db10k}"
    restart_container || return 1
    step put-90k --prefix list/ put --size 4KiB --count 90000 --offset 10000 --concurrency 64 \
        && step list --prefix list/ list --max-keys 1000 --expect 100000 \
        && step list-delim --prefix list/ list --max-keys 1000 --delimiter / --expect 100000 \
        && step list-rollup --prefix '' list --max-keys 1000 --delimiter / --expect 1 \
        || return 1
    stop_container
    db100k="$(sqlite_bytes)"
    extra sqlite_bytes_100k "${db100k}"
    extra stop_ms "${STOP_MS}"
}

w_restart() {
    local t0
    t0="$(now_ms)"
    restart_container || return 1
    extra restart_ready_ms "${READY_MS}"
    extra restart_healthy_ms "${HEALTHY_MS}"
    extra restart_start_to_ready_ms "$(($(now_ms) - t0))"
    sleep 10
    step list --prefix list/ list --max-keys 1000 --expect 100000
}

# probe WORKLOAD MEM CPUS PHASE : one run; returns 0 if it passed (or was skipped).
probe() {
    local workload="$1" status
    if run_begin "$@"; then
        "w_${workload}" || true
    fi
    finish
    status="${STATUS}"
    if [[ "${workload}" == listing && "${STATUS}" == pass ]]; then
        WORKLOAD=restart PEAK=0 CPU_USEC=0 OOM_EVENTS=0 EXTRA='{}' STEPS=() T0="$(now_ms)"
        SAMPLES="${DIR}/samples-restart"
        : >"${SAMPLES}"
        w_restart || true
        finish
        [[ "${STATUS}" == pass ]] || status=fail
    fi
    cleanup_run
    [[ "${status}" != fail ]]
}

# --- main ----------------------------------------------------------------------------------

mkdir -p "${OUT}"
: >"${RESULTS}"
if ! docker image inspect "${TAG}" >/dev/null 2>&1; then
    log "image ${TAG} missing; building it"
    "${ROOT}/scripts/docker-build.sh" "${TAG}"
fi
log "building mucket-bench (release)"
cargo build --quiet --release --manifest-path "${ROOT}/Cargo.toml" -p mucket-bench

{
    echo "host: $(nproc) CPUs, $(awk '/MemTotal/ { print int($2 / 1024) " MiB" }' /proc/meminfo), $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')"
    echo "kernel: $(uname -r)"
    echo "docker: $(docker version --format '{{.Server.Version}}') ($(docker info --format '{{.Driver}}, cgroup v{{.CgroupVersion}} {{.CgroupDriver}}'))"
    echo "image: ${TAG} $(docker image inspect --format '{{.Id}} {{.Size}} bytes' "${TAG}")"
    echo "volume filesystem: $(df --output=fstype "$(docker info --format '{{.DockerRootDir}}')" 2>/dev/null | tail -n 1 || echo unknown)"
    echo "free on /: $(free_kb) KiB"
} | tee "${OUT}/environment.txt"

PASSED_ALL=()
if [[ " ${PHASES} " == *" memory "* ]]; then
    declare -A STOP_AT=()
    limits=(${MEM_LIMITS})
    for i in "${!limits[@]}"; do
        mem="${limits[i]}"
        any=false all=true
        for w in ${WORKLOADS}; do
            if [[ -n "${STOP_AT[${w}]:-}" ]] && ((i > STOP_AT[${w}])); then
                all=false
                continue
            fi
            any=true
            if ! probe "${w}" "${mem}" "${CPUS}" memory; then
                all=false
                [[ -n "${STOP_AT[${w}]:-}" ]] || STOP_AT[${w}]=$((i + 2))
            fi
        done
        ${all} && PASSED_ALL+=("${mem}")
        ${any} || break
    done
    log "every workload passed at: ${PASSED_ALL[*]:-none} MiB"
fi

if [[ " ${PHASES} " == *" cpu "* ]]; then
    if [[ -z "${CPU_MEM}" ]]; then
        ((${#PASSED_ALL[@]} > 0)) || { log "no limit passed every workload; set CPU_MEM"; exit 1; }
        CPU_MEM="${PASSED_ALL[-1]}"
    fi
    log "CPU comparison at ${CPU_MEM} MiB"
    for cpus in ${CPU_LIST}; do
        for w in small medium; do
            probe "${w}" "${CPU_MEM}" "${cpus}" cpu || true
        done
    done
fi

jq -r '[.phase, .workload, .mem_mib, .cpus, .status, .oom_killed, .exit_code, .restart_count,
        (.memory_peak_bytes / 1048576 | . * 10 | round / 10),
        (.anon_kernel_peak_bytes / 1048576 | . * 10 | round / 10), .threads_peak,
        .cpu_seconds, .wall_seconds, .reason] | @csv' "${RESULTS}" \
    | sed '1i "phase","workload","mem_mib","cpus","status","oom_killed","exit_code","restart_count","memory_peak_mib","anon_kernel_peak_mib","threads_peak","cpu_seconds","wall_seconds","reason"' \
    >"${OUT}/results.csv"

echo
echo "results: ${OUT}"
jq -r '[.phase, .workload, "\(.mem_mib)M", "\(.cpus)c", .status, (if .oom_killed then "OOM" else "-" end),
        "\(.memory_peak_bytes / 1048576 | floor)M", "\(.anon_kernel_peak_bytes / 1048576 | floor)M", .threads_peak,
        "\(.cpu_seconds | . * 10 | floor / 10)s", "\(.wall_seconds | floor)s", .reason] | @tsv' "${RESULTS}" \
    | sed '1i phase\tworkload\tmem\tcpus\tstatus\toom\tpeak\tanon+kern\tthreads\tcpu\twall\treason' \
    | column -t -s $'\t'
