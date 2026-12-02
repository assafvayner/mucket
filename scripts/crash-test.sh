#!/usr/bin/env bash
# Crash-consistency test of a Mucket image: repeatedly SIGKILLs the container under concurrent
# mixed load and checks that every acknowledged write survived and nothing torn is readable.
# Each cycle starts (or restarts) the container on one named volume (--memory 256m --cpus 1,
# MUCKET_FSYNC on), runs `crash_load load` (conformance/examples/crash_load.rs) for a random 5-20
# s, kills the container with SIGKILL, restarts it and runs `crash_load verify` against the
# journal of every cycle so far. After the last cycle it restarts once more (startup recovery and
# GC), stops the server and inspects the volume from a throwaway container: SQLite
# `PRAGMA integrity_check`, an empty tmp/, no row referencing a missing blob file, and the count
# of orphan blob files (GC keeps unreferenced blobs younger than its 1 h grace, so orphans are
# reported, not failed).
# Every container and volume it creates is named mucket-crash-<random>-... and removed on exit;
# it creates no networks and prunes nothing.
# Environment: CYCLES (default 10), MAX_MINUTES (default 20; hard time box of the whole run),
# WORKERS (default 16), CHECK_IMAGE (image with python3, default python:3.12-slim-bookworm).
set -euo pipefail

command -v docker >/dev/null || { echo "docker not found in PATH" >&2; exit 1; }

TAG="${1:-mucket:dev}"
CYCLES="${CYCLES:-10}"
MAX_MINUTES="${MAX_MINUTES:-20}"
WORKERS="${WORKERS:-16}"
CHECK_IMAGE="${CHECK_IMAGE:-python:3.12-slim-bookworm}"
FINAL_RESERVE_S=120
DEADLINE_S=$(($(date +%s) + MAX_MINUTES * 60))
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX="mucket-crash-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
VOLUME="${PREFIX}-data"
SERVER="${PREFIX}-server"
CHECK="${PREFIX}-check"
ACCESS_KEY=crashkey
SECRET_KEY=crashsecret
TMP="$(mktemp -d)"
JOURNAL="${TMP}/journal.jsonl"
CONTAINERS=()
LOAD_PID=""
VERDICT=""

cleanup() {
    local status=$?
    [[ -z "${LOAD_PID}" ]] || kill -KILL "${LOAD_PID}" 2>/dev/null || true
    for name in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
        docker rm --force --volumes "${name}" >/dev/null 2>&1 || true
    done
    docker volume rm "${VOLUME}" >/dev/null 2>&1 || true
    if ((status != 0)) && [[ -s "${JOURNAL}" ]]; then
        mkdir -p "${ROOT}/target"
        cp "${JOURNAL}" "${ROOT}/target/${PREFIX}-journal.jsonl"
        echo "journal kept at ${ROOT}/target/${PREFIX}-journal.jsonl"
    fi
    rm -rf "${TMP}"
    echo "cleaned up ${PREFIX} (containers: ${CONTAINERS[*]:-none}, volume: ${VOLUME})"
    ((status == 0)) || [[ "${VERDICT}" == FAIL* ]] || VERDICT="FAIL: exited ${status}"
    echo "${VERDICT}"
    exit "${status}"
}
trap cleanup EXIT

fail() {
    VERDICT="FAIL: $*"
    exit 1
}

remaining() {
    echo $((DEADLINE_S - $(date +%s)))
}

# boxed CMD... : runs CMD, killed at the deadline; a step cut off by the deadline fails the run.
boxed() {
    local rc=0 r
    r="$(remaining)"
    ((r > 1)) || r=1
    timeout "${r}" "$@" || rc=$?
    ((rc != 124)) || fail "time box of ${MAX_MINUTES} minutes reached during: $*"
    return "${rc}"
}

wait_healthy() {
    local status
    for _ in $(seq 1 90); do
        (($(remaining) > 0)) || fail "time box of ${MAX_MINUTES} minutes reached waiting for ${SERVER}"
        status="$(docker inspect --format '{{.State.Status}} {{.State.Health.Status}}' "${SERVER}")"
        case "${status}" in
            "running healthy") return 0 ;;
            exited* | dead*) docker logs --tail 50 "${SERVER}" || true; fail "${SERVER} stopped: ${status}" ;;
        esac
        sleep 1
    done
    docker logs --tail 50 "${SERVER}" || true
    fail "${SERVER} not healthy after 90s: ${status}"
}

crash_load() {
    CRASH_ENDPOINT="http://$(docker port "${SERVER}" 9000/tcp | head -n 1)" \
        CRASH_ACCESS_KEY="${ACCESS_KEY}" CRASH_SECRET_KEY="${SECRET_KEY}" CRASH_REGION=us-east-1 \
        boxed "${CRASH_BIN}" "$@"
}

echo "time box: ${MAX_MINUTES} minutes, ${CYCLES} cycles, ${WORKERS} workers"
echo "building crash_load"
boxed cargo build --quiet --manifest-path "${ROOT}/Cargo.toml" -p conformance --example crash_load
CRASH_BIN="${ROOT}/target/debug/examples/crash_load"

docker volume create "${VOLUME}" >/dev/null
echo "created volume ${VOLUME}"
CONTAINERS+=("${SERVER}")
docker run --detach --name "${SERVER}" --memory 256m --cpus 1 --stop-timeout 35 \
    --publish 127.0.0.1::9000 --volume "${VOLUME}:/data" \
    --env MUCKET_ROOT_ACCESS_KEY="${ACCESS_KEY}" --env MUCKET_ROOT_SECRET_KEY="${SECRET_KEY}" \
    --env MUCKET_FSYNC=on "${TAG}" >/dev/null
echo "started ${SERVER}"
wait_healthy

done_cycles=0
verified=""
for cycle in $(seq 1 "${CYCLES}"); do
    if (($(remaining) < FINAL_RESERVE_S + 60)); then
        echo "time box: stopping after ${done_cycles} cycles"
        break
    fi
    run_s=$((5 + RANDOM % 16))
    echo "== cycle ${cycle}: load for ${run_s}s, then SIGKILL"
    crash_load load "${JOURNAL}" --workers "${WORKERS}" --seconds 300 &
    LOAD_PID=$!
    sleep "${run_s}"
    state="$(docker inspect --format '{{.State.Status}} oom={{.State.OOMKilled}}' "${SERVER}")"
    [[ "${state}" == running* ]] || fail "${SERVER} died under load before the kill: ${state}"
    docker kill --signal KILL "${SERVER}" >/dev/null
    echo "killed ${SERVER}"
    rc=0
    timeout 60 tail --pid "${LOAD_PID}" -f /dev/null || rc=$?
    ((rc == 0)) || { kill -KILL "${LOAD_PID}" 2>/dev/null || true; echo "load did not stop; killed it"; }
    wait "${LOAD_PID}" || echo "load exited $?"
    LOAD_PID=""
    docker start "${SERVER}" >/dev/null
    wait_healthy
    echo "restarted ${SERVER}"
    out="$(crash_load verify "${JOURNAL}")" || { echo "${out}"; fail "verify after cycle ${cycle}"; }
    echo "${out}"
    verified="$(sed -n 's/^verified \([0-9]*\) acked ops$/\1/p' <<<"${out}")"
    done_cycles="${cycle}"
done
((done_cycles > 0)) || fail "time box left no room for a cycle"

echo "== final restart and on-disk checks"
boxed docker stop --time 35 "${SERVER}" >/dev/null
since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
docker start "${SERVER}" >/dev/null
wait_healthy
for _ in $(seq 1 30); do
    gc="$(docker logs --since "${since}" "${SERVER}" 2>&1 | grep 'garbage collection finished' | tail -n 1)" || true
    [[ -z "${gc}" ]] || break
    sleep 1
done
echo "startup gc: ${gc:-no gc line within 30s}"
out="$(crash_load verify "${JOURNAL}")" || { echo "${out}"; fail "verify after final restart"; }
verified="$(sed -n 's/^verified \([0-9]*\) acked ops$/\1/p' <<<"${out}")"
echo "final verify: ${verified} acked ops"
boxed docker stop --time 35 "${SERVER}" >/dev/null
code="$(docker inspect --format '{{.State.ExitCode}}' "${SERVER}")"
[[ "${code}" == 0 ]] || fail "${SERVER} exited ${code} on stop"

cat >"${TMP}/check.py" <<'PY'
import os
import sqlite3
import sys

data = "/data"
db = sqlite3.connect(os.path.join(data, "meta.sqlite"))
integrity = [r[0] for r in db.execute("PRAGMA integrity_check")]
print("integrity_check:", ", ".join(integrity))
tmp = sorted(os.listdir(os.path.join(data, "tmp")))
print("tmp entries:", len(tmp), tmp[:10])
files = {}
blobs = os.path.join(data, "blobs")
for bucket in os.listdir(blobs):
    for prefix in os.listdir(os.path.join(blobs, bucket)):
        for blob in os.listdir(os.path.join(blobs, bucket, prefix)):
            files[(bucket, blob)] = os.path.getsize(os.path.join(blobs, bucket, prefix, blob))
refs = set(db.execute(
    "SELECT b.uuid, v.blob_id FROM versions v JOIN buckets b ON b.id = v.bucket_id "
    "WHERE v.blob_id IS NOT NULL "
    "UNION SELECT b.uuid, vp.blob_id FROM version_parts vp JOIN versions v ON v.seq = vp.seq "
    "JOIN buckets b ON b.id = v.bucket_id "
    "UNION SELECT b.uuid, p.blob_id FROM parts p JOIN uploads u ON u.upload_id = p.upload_id "
    "JOIN buckets b ON b.id = u.bucket_id"
))
dangling = sorted(refs - files.keys())
orphans = files.keys() - refs
print("blob files:", len(files), "referenced:", len(refs))
print("dangling references:", len(dangling), dangling[:10])
print("orphan blob files:", len(orphans), "bytes:", sum(files[o] for o in orphans))
ok = integrity == ["ok"] and not tmp and not dangling
sys.exit(0 if ok else 1)
PY
chmod 0644 "${TMP}/check.py"
CONTAINERS+=("${CHECK}")
check_rc=0
boxed docker run --name "${CHECK}" --network none --user 10001:10001 \
    --volume "${VOLUME}:/data" --volume "${TMP}/check.py:/check.py:ro" \
    "${CHECK_IMAGE}" python3 -I /check.py || check_rc=$?
((check_rc == 0)) || fail "on-disk checks after ${done_cycles} cycles (see above)"

VERDICT="PASS: crash test ${done_cycles} cycles, ${verified} acked ops verified"
