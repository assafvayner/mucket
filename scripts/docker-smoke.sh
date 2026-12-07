#!/usr/bin/env bash
# Smoke-tests a Mucket image: runs it with a temporary named volume, exercises it with the
# smoke client (conformance/examples/smoke.rs), restarts it, checks the image's Block Public
# Access default, applies a bootstrap file (a user and a public website bucket served on port
# 9001) once and skips it on restart, reopens the volume with credentials from a mounted config
# file, runs a read-only container configured only by command-line flags on a non-default API
# port (its healthcheck finds that port from the running server's flags), checks the
# no-credentials failure and the uid.
# Every container and volume it creates is named mucket-smoke-<random> and removed on exit; it
# creates no networks and prunes nothing.
# Time box: the whole run ends within MAX_MINUTES (default 30); a step still running at the
# deadline is killed and the run fails.
set -euo pipefail

command -v docker >/dev/null || { echo "docker not found in PATH" >&2; exit 1; }

TAG="${1:-mucket:dev}"
MAX_MINUTES="${MAX_MINUTES:-30}"
DEADLINE_S=$(($(date +%s) + MAX_MINUTES * 60))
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

# step_timeout [CAP] : seconds the next step may run, at most CAP and never past the deadline
# (at least 1).
step_timeout() {
    local r=$((DEADLINE_S - $(date +%s)))
    [[ -z "${1:-}" ]] || ((r < $1)) || r="$1"
    ((r > 1)) || r=1
    echo "${r}"
}

# boxed CMD... : runs CMD, killed at the deadline; a step cut off by the deadline fails the run.
boxed() {
    local rc=0
    timeout "$(step_timeout)" "$@" || rc=$?
    ((rc != 124)) || fail "time box of ${MAX_MINUTES} minutes reached during: $*"
    return "${rc}"
}

# stop NAME : stops the container and requires a clean exit (137 would mean SIGTERM was ignored).
stop() {
    local name="${PREFIX}-$1" code
    boxed docker stop --time 35 "${name}" >/dev/null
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
        (($(date +%s) < DEADLINE_S)) || fail "time box of ${MAX_MINUTES} minutes reached waiting for ${name}"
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
        boxed "${SMOKE_BIN}" "$@"
}

echo "time box: ${MAX_MINUTES} minutes"
echo "building smoke client"
boxed cargo build --quiet --manifest-path "${ROOT}/Cargo.toml" -p conformance --example smoke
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

echo "== image relaxation"
smoke a smokekey smokesecret no-pab relaxed
stop a

echo "== bootstrap"
cat >"${TMP}/bootstrap.toml" <<'TOML'
[[user]]
name = "smoke-app"
access_keys = [{ access_key = "SMOKEAPPKEY000000001", secret_key = "smoke-app-secret-0001" }]
[user.policies]
all = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}'''

[[bucket]]
name = "smoke-site"
versioning = "enabled"
public_access_block = "off"
policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::smoke-site/*"}]}'''
[bucket.website]
index_document = "index.html"
TOML
chmod 0644 "${TMP}/bootstrap.toml"
start c --publish 127.0.0.1::9001 \
    --env MUCKET_ROOT_ACCESS_KEY=smokekey --env MUCKET_ROOT_SECRET_KEY=smokesecret \
    --env MUCKET_BOOTSTRAP=/etc/mucket/bootstrap.toml \
    --volume "${TMP}/bootstrap.toml:/etc/mucket/bootstrap.toml:ro"
wait_healthy c
smoke c SMOKEAPPKEY000000001 smoke-app-secret-0001 bootstrap-check smoke-site
smoke c SMOKEAPPKEY000000001 smoke-app-secret-0001 put-text smoke-site index.html smoke-index
smoke c SMOKEAPPKEY000000001 smoke-app-secret-0001 website \
    "http://$(docker port "${PREFIX}-c" 9001/tcp | head -n 1)/" smoke-site.s3-website.localhost
logs="$(docker logs "${PREFIX}-c" 2>&1)"
applied="$(grep 'bootstrap applied' <<<"${logs}" | tail -n 1)" || true
echo "${applied}"
[[ "${applied}" == *"created=2"* ]] || fail "${PREFIX}-c did not report created=2"
[[ "${logs}" == *"bootstrap file contains secret keys and is readable by group or others"* ]] \
    || fail "${PREFIX}-c logs lack the bootstrap file permission warning"
[[ "${logs}" != *"smoke-app-secret-0001"* ]] || fail "${PREFIX}-c logged the bootstrap secret"
stop c
docker start "${PREFIX}-c" >/dev/null
echo "restarted ${PREFIX}-c"
wait_healthy c
applied="$(docker logs "${PREFIX}-c" 2>&1 | grep 'bootstrap applied' | tail -n 1)" || true
echo "${applied}"
[[ "${applied}" == *"created=0"* && "${applied}" == *"existing=2"* ]] \
    || fail "${PREFIX}-c did not skip the bootstrap file on restart"
smoke c SMOKEAPPKEY000000001 smoke-app-secret-0001 bootstrap-check smoke-site
stop c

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
docker logs "${PREFIX}-b" 2>&1 | grep 'configuration loaded' | grep -q 'root_secret_key="filesecret (file)"' \
    || fail "${PREFIX}-b did not report credentials from the file"
echo "${PREFIX}-b took its credentials from the config file"
stop b

echo "== flags only, read-only root filesystem, port 9100"
name="${PREFIX}-flags"
CONTAINERS+=("${name}")
docker run --detach --name "${name}" --read-only --stop-timeout 35 \
    --publish 127.0.0.1::9100 --volume "${VOLUME}:/data" "${TAG}" \
    --root-access-key k --root-secret-key s --api-addr 0.0.0.0:9100 >/dev/null
echo "started ${name}"
for _ in $(seq 1 60); do
    (($(date +%s) < DEADLINE_S)) || fail "time box of ${MAX_MINUTES} minutes reached waiting for ${name}"
    status="$(docker inspect --format '{{.State.Status}} {{.State.Health.Status}}' "${name}")" || status=missing
    case "${status}" in
        "running healthy") break ;;
        exited* | dead*) docker logs "${name}" >&2 || true; fail "${name} stopped: ${status}" ;;
    esac
    sleep 1
done
[[ "${status}" == "running healthy" ]] || { docker logs "${name}" >&2 || true; fail "${name} not healthy after 60s: ${status}"; }
echo "${name} is healthy on 9100"
SMOKE_ENDPOINT="http://$(docker port "${name}" 9100/tcp | head -n 1)" SMOKE_ACCESS_KEY=k \
    SMOKE_SECRET_KEY=s SMOKE_REGION=us-east-1 boxed "${SMOKE_BIN}" roundtrip
boxed docker rm --force --volumes "${name}" >/dev/null
echo "removed ${name}"

echo "== no credentials"
name="${PREFIX}-nocreds"
CONTAINERS+=("${name}")
docker run --detach --name "${name}" "${TAG}" >/dev/null
echo "started ${name}"
code="$(timeout "$(step_timeout 30)" docker wait "${name}")" || fail "${name} did not exit"
logs="$(docker logs "${name}" 2>&1)"
echo "${name} exited ${code}: ${logs}"
[[ "${code}" != 0 ]] || fail "${name} exited 0"
[[ "${logs}" == *"root_access_key must be set"* ]] || fail "${name} logs lack the message"

echo "PASS: smoke tests for ${TAG}"
