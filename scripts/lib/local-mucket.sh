# Local (non-Docker) Mucket for the client smoke scripts: a release build on free loopback ports,
# a temporary data directory and throwaway root credentials.
# Source it after `set -euo pipefail` and after setting:
#   ROOT     repository root
#   PREFIX   name of the script, used for the temporary directory
# It defines WORK, ACCESS_KEY, SECRET_KEY, ENDPOINT, WEBSITE_ENDPOINT (after start_mucket), STEP,
# and installs an EXIT trap that stops the server and removes WORK. A script may set CLEANUP_HOOK to
# a function the trap calls first, best effort, when the run fails.

WORK=""
MUCKET_PID=""
STEP="setup"
CLEANUP_HOOK=""
ACCESS_KEY="smoke-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
SECRET_KEY="$(od -An -N20 -tx1 /dev/urandom | tr -d ' \n')"

stop_mucket() {
    local i
    [[ -n "${MUCKET_PID}" ]] || return 0
    kill -TERM "${MUCKET_PID}" 2>/dev/null || true
    for i in $(seq 1 350); do
        kill -0 "${MUCKET_PID}" 2>/dev/null || break
        sleep 0.1
    done
    kill -KILL "${MUCKET_PID}" 2>/dev/null || true
    wait "${MUCKET_PID}" 2>/dev/null || true
    MUCKET_PID=""
}

cleanup() {
    local status=$?
    if ((status != 0)); then
        echo "FAIL: ${STEP} (exit ${status})" >&2
        if [[ -n "${WORK}" && -s "${WORK}/mucket.log" ]]; then
            echo "--- last server log lines ---" >&2
            tail -n 20 "${WORK}/mucket.log" >&2
        fi
        [[ -z "${CLEANUP_HOOK}" ]] || "${CLEANUP_HOOK}" || true
    fi
    stop_mucket
    [[ -z "${WORK}" ]] || rm -rf "${WORK}"
    echo "cleaned up ${PREFIX}"
    exit "${status}"
}
trap cleanup EXIT

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

require_tools() {
    local tool
    for tool in "$@"; do
        command -v "${tool}" >/dev/null || { STEP="require ${tool}"; echo "${tool} not found in PATH" >&2; exit 1; }
    done
}

# Time box: deadline_init MINUTES; step_timeout gives the seconds left (at least 1).
deadline_init() { DEADLINE_S=$(($(date +%s) + $1 * 60)); }

step_timeout() {
    local r=$((DEADLINE_S - $(date +%s)))
    ((r > 1)) || r=1
    echo "${r}"
}

# boxed CMD... : runs CMD, killed at the deadline; a step cut off by the deadline says so.
boxed() {
    local rc=0
    timeout "$(step_timeout)" "$@" || rc=$?
    ((rc != 124)) || echo "time box of ${MAX_MINUTES} minutes reached during: ${STEP}" >&2
    return "${rc}"
}

# run STEP CMD... : runs CMD under the time box; a failure names STEP.
run() {
    STEP="$1"
    shift
    boxed "$@"
}

make_work() {
    WORK="$(mktemp -d "${TMPDIR:-/tmp}/${PREFIX}.XXXXXX")"
}

# start_mucket : builds and starts the release binary; sets ENDPOINT and WEBSITE_ENDPOINT.
start_mucket() {
    local i api="" web=""
    STEP="cargo build --release -p mucket"
    boxed cargo build --quiet --release --manifest-path "${ROOT}/Cargo.toml" -p mucket
    STEP="start mucket"
    : >"${WORK}/mucket.toml"
    MUCKET_CONFIG="${WORK}/mucket.toml" \
        MUCKET_ROOT_ACCESS_KEY="${ACCESS_KEY}" MUCKET_ROOT_SECRET_KEY="${SECRET_KEY}" \
        MUCKET_DATA_DIR="${WORK}/data" MUCKET_API_ADDR=127.0.0.1:0 MUCKET_WEBSITE_ADDR=127.0.0.1:0 \
        MUCKET_REGION=us-east-1 MUCKET_FSYNC=off MUCKET_LOG_FORMAT=json \
        MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK=off \
        "${ROOT}/target/release/mucket" >"${WORK}/mucket.log" 2>&1 &
    MUCKET_PID=$!
    for i in $(seq 1 300); do
        kill -0 "${MUCKET_PID}" 2>/dev/null || { echo "mucket exited during startup" >&2; exit 1; }
        api="$(jq -r 'select(.fields.message == "listening" and .fields.listener == "api") | .fields.addr' "${WORK}/mucket.log" 2>/dev/null || true)"
        web="$(jq -r 'select(.fields.message == "listening" and .fields.listener == "website") | .fields.addr' "${WORK}/mucket.log" 2>/dev/null || true)"
        [[ -z "${api}" || -z "${web}" ]] || break
        sleep 0.1
    done
    [[ -n "${api}" && -n "${web}" ]] || { echo "no listening lines within 30 s" >&2; exit 1; }
    ENDPOINT="http://${api}"
    WEBSITE_ENDPOINT="http://${web}"
    curl -fsS -o /dev/null --max-time 3 "${ENDPOINT}/-/health"
    log "mucket ${ENDPOINT} (website ${WEBSITE_ENDPOINT}), data ${WORK}/data"
}
