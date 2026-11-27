#!/usr/bin/env bash
# Smoke-tests a Mucket image: runs it with a temporary named volume, exercises it with the
# smoke client (conformance/examples/smoke.rs), restarts it, reopens the volume with
# credentials from a mounted config file, checks the no-credentials failure and the uid.
# Every container and volume it creates is named mucket-smoke-<random> and removed on exit.
set -euo pipefail

command -v docker >/dev/null || { echo "docker not found in PATH" >&2; exit 1; }

TAG="${1:-mucket:dev}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX="mucket-smoke-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
VOLUME="${PREFIX}-data"
TMP="$(mktemp -d)"
CONTAINERS=()

cleanup() {
    local status=$?
    for name in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
        docker rm --force --volumes "${name}" >/dev/null 2>&1 || true
    done
    docker volume rm "${VOLUME}" >/dev/null 2>&1 || true
    rm -rf "${TMP}"
    echo "cleaned up ${PREFIX} (containers: ${CONTAINERS[*]:-none}, volume: ${VOLUME})"
    exit "${status}"
}
trap cleanup EXIT

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

# stop NAME : stops the container and requires a clean exit (137 would mean SIGTERM was ignored).
stop() {
    local name="${PREFIX}-$1" code
    docker stop --time 35 "${name}" >/dev/null
    code="$(docker inspect --format '{{.State.ExitCode}}' "${name}")"
    [[ "${code}" == 0 ]] || fail "${name} exited ${code} on stop"
    echo "stopped ${name} (exit 0)"
}

# start NAME DOCKER_RUN_ARGS... : starts a detached container from TAG with the volume mounted.
start() {
    local name="${PREFIX}-$1"
    shift
    CONTAINERS+=("${name}")
    docker run --detach --name "${name}" --stop-timeout 35 \
        --publish 127.0.0.1::9000 --volume "${VOLUME}:/data" "$@" "${TAG}" >/dev/null
    echo "started ${name}"
}

wait_healthy() {
    local name="${PREFIX}-$1" status
    for _ in $(seq 1 60); do
        status="$(docker inspect --format '{{.State.Status}} {{.State.Health.Status}}' "${name}")"
        case "${status}" in
            "running healthy") echo "${name} is healthy"; return 0 ;;
            exited* | dead*) docker logs "${name}" >&2 || true; fail "${name} stopped: ${status}" ;;
        esac
        sleep 1
    done
    docker logs "${name}" >&2 || true
    fail "${name} not healthy after 60s: ${status}"
}

endpoint() {
    echo "http://$(docker port "${PREFIX}-$1" 9000/tcp | head -n 1)"
}

smoke() {
    local name="$1" access_key="$2" secret_key="$3"
    shift 3
    echo "smoke $* against ${PREFIX}-${name}"
    SMOKE_ENDPOINT="$(endpoint "${name}")" SMOKE_ACCESS_KEY="${access_key}" \
        SMOKE_SECRET_KEY="${secret_key}" SMOKE_REGION=us-east-1 \
        "${SMOKE_BIN}" "$@"
}

echo "building smoke client"
cargo build --quiet --manifest-path "${ROOT}/Cargo.toml" -p conformance --example smoke
SMOKE_BIN="${ROOT}/target/debug/examples/smoke"

docker volume create "${VOLUME}" >/dev/null
echo "created volume ${VOLUME}"

echo "== env credentials"
start a --env MUCKET_ROOT_ACCESS_KEY=smokekey --env MUCKET_ROOT_SECRET_KEY=smokesecret
wait_healthy a
smoke a smokekey smokesecret roundtrip
smoke a smokekey smokesecret put keep object.bin

echo "== runs as uid 10001"
uids="$(docker top "${PREFIX}-a" -o pid,uid,gid,comm | awk 'NR > 1 { print $2 ":" $3 " " $4 }')"
echo "${uids}"
[[ "${uids}" == "10001:10001 mucket" ]] || fail "unexpected processes: ${uids}"

echo "== restart keeps data"
mp_begin="$(smoke a smokekey smokesecret mp-begin keep mp.bin)"
echo "${mp_begin}"
upload_id="$(sed -n 's/^upload-id //p' <<<"${mp_begin}")"
part_etag="$(sed -n 's/^etag //p' <<<"${mp_begin}")"
[[ -n "${upload_id}" ]] || fail "mp-begin printed no upload id"
[[ -n "${part_etag}" ]] || fail "mp-begin printed no part etag"
stop a
docker start "${PREFIX}-a" >/dev/null
echo "restarted ${PREFIX}-a"
wait_healthy a
smoke a smokekey smokesecret check keep object.bin
smoke a smokekey smokesecret mp-finish keep mp.bin "${upload_id}" "${part_etag}"
stop a

echo "== credentials from a mounted config file"
cat >"${TMP}/mucket.toml" <<'EOF'
data_dir = "/data"
api_addr = "0.0.0.0:9000"
region = "us-east-1"
root_access_key = "filekey"
root_secret_key = "filesecret"
EOF
chmod 0644 "${TMP}/mucket.toml"
start b --volume "${TMP}/mucket.toml:/etc/mucket/mucket.toml:ro"
wait_healthy b
smoke b filekey filesecret check keep object.bin
docker logs "${PREFIX}-b" 2>&1 | grep 'configuration loaded' | grep -q 'root_secret_key="file"' \
    || fail "${PREFIX}-b did not report credentials from the file"
echo "${PREFIX}-b took its credentials from the config file"
stop b

echo "== no credentials"
name="${PREFIX}-nocreds"
CONTAINERS+=("${name}")
docker run --detach --name "${name}" "${TAG}" >/dev/null
echo "started ${name}"
code="$(timeout 30 docker wait "${name}")" || fail "${name} did not exit"
logs="$(docker logs "${name}" 2>&1)"
echo "${name} exited ${code}: ${logs}"
[[ "${code}" != 0 ]] || fail "${name} exited 0"
[[ "${logs}" == *"MUCKET_ROOT_ACCESS_KEY must be set"* ]] || fail "${name} logs lack the message"

echo "PASS: smoke tests for ${TAG}"
