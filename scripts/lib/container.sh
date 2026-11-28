# Container, volume and cgroup helpers shared by scripts/spec-probe.sh and scripts/bench.sh.
# Source it after `set -euo pipefail` and after setting:
#   ROOT                     repository root
#   TAG                      image to run
#   PREFIX                   unique name prefix of every container and volume the script creates
#   ACCESS_KEY, SECRET_KEY   root credentials passed to the container
# It defines CONTAINERS, VOLUMES, NETWORKS and SAMPLER_PID and installs an EXIT trap that stops the
# sampler and removes every container, volume and network registered in them (and nothing else; it
# never prunes).

CONTAINERS=()
VOLUMES=()
NETWORKS=()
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
    for net in ${NETWORKS[@]+"${NETWORKS[@]}"}; do
        docker network rm "${net}" >/dev/null 2>&1 || true
    done
    echo "cleaned up ${PREFIX}"
    exit "${status}"
}
trap cleanup EXIT

require_tools() {
    local tool
    for tool in "$@"; do
        command -v "${tool}" >/dev/null || { echo "${tool} not found in PATH" >&2; exit 1; }
    done
}

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

now_ms() { date +%s%3N; }

free_kb() { df --output=avail -k / | tail -n 1 | tr -d ' '; }

# Time box: deadline_init MINUTES sets the deadline; remaining_s and fits SECONDS read it.
deadline_init() { DEADLINE_S=$(($(date +%s) + $1 * 60)); }

remaining_s() { echo $((DEADLINE_S - $(date +%s))); }

fits() { (($(remaining_s) >= $1)); }

# step_timeout CAP : seconds a step may run, at most CAP and never past the deadline (at least 1).
step_timeout() {
    local r
    r="$(remaining_s)"
    ((r < $1)) || r="$1"
    ((r > 1)) || r=1
    echo "${r}"
}

# ensure_image_and_bench : builds TAG if missing and mucket-bench in release mode.
ensure_image_and_bench() {
    if ! docker image inspect "${TAG}" >/dev/null 2>&1; then
        log "image ${TAG} missing; building it"
        "${ROOT}/scripts/docker-build.sh" "${TAG}"
    fi
    log "building mucket-bench (release)"
    cargo build --quiet --release --manifest-path "${ROOT}/Cargo.toml" -p mucket-bench
}

# environment_info : host, kernel, Docker, image and disk facts, one per line.
environment_info() {
    echo "host: $(nproc) CPUs, $(awk '/MemTotal/ { print int($2 / 1024) " MiB" }' /proc/meminfo), $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')"
    echo "kernel: $(uname -r)"
    echo "docker: $(docker version --format '{{.Server.Version}}') ($(docker info --format '{{.Driver}}, cgroup v{{.CgroupVersion}} {{.CgroupDriver}}'))"
    echo "image: ${TAG} $(docker image inspect --format '{{.Id}} {{.Size}} bytes' "${TAG}")"
    echo "volume filesystem: $(df --output=fstype "$(docker info --format '{{.DockerRootDir}}')" 2>/dev/null | tail -n 1 || echo unknown)"
    echo "free on /: $(free_kb) KiB"
}

# --- container lifecycle -------------------------------------------------------------------

# start_container NAME VOLUME MEM_MIB CPUS [DOCKER_RUN_ARGS...]
start_container() {
    local name="$1" vol="$2" mem="$3" cpus="$4"
    shift 4
    CONTAINERS+=("${name}")
    docker run --detach --name "${name}" --stop-timeout 35 \
        --memory "${mem}m" --memory-swap "${mem}m" --cpus "${cpus}" \
        --publish 127.0.0.1::9000 --volume "${vol}:/data" \
        --env MUCKET_ROOT_ACCESS_KEY="${ACCESS_KEY}" --env MUCKET_ROOT_SECRET_KEY="${SECRET_KEY}" \
        "$@" "${TAG}" >/dev/null
}

# create_network NAME : creates a bridge network and registers it for removal on exit.
create_network() {
    NETWORKS+=("$1")
    docker network create "$1" >/dev/null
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

# --- memory sampling -----------------------------------------------------------------------

# sampler CGROUP_DIR OUT PID : every 0.2 s appends
# "anon kernel file current threads unix_ms cpu_usage_usec file_dirty file_writeback sock".
sampler() {
    local cg="$1" out="$2" pid="$3" cur threads usec
    while true; do
        cur="$(cat "${cg}/memory.current" 2>/dev/null)" || { sleep 0.2; continue; }
        threads="$(awk '$1 == "Threads:" { print $2 }' "/proc/${pid}/status" 2>/dev/null)" || threads=0
        usec="$(awk '$1 == "usage_usec" { print $2 }' "${cg}/cpu.stat" 2>/dev/null)" || usec=0
        awk -v cur="${cur}" -v threads="${threads:-0}" -v now="$(date +%s%3N)" -v usec="${usec:-0}" \
            '$1 == "anon" { a = $2 } $1 == "kernel" { k = $2 } $1 == "file" { f = $2 }
            $1 == "file_dirty" { d = $2 } $1 == "file_writeback" { w = $2 } $1 == "sock" { s = $2 }
            END { print a + 0, k + 0, f + 0, cur, threads, now, usec, d + 0, w + 0, s + 0 }' \
            "${cg}/memory.stat" 2>/dev/null >>"${out}" || true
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
