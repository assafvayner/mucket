#!/usr/bin/env bash
# Crash-consistency test of a Mucket image: repeatedly SIGKILLs the container under concurrent
# mixed load and checks that every acknowledged write survived and nothing torn is readable.
# Each cycle starts (or restarts) the container on one named volume (--memory 256m --cpus 1,
# MUCKET_FSYNC on), runs `crash_load load` (conformance/examples/crash_load.rs) for a random 5-20
# s, kills the container with SIGKILL, restarts it and runs `crash_load verify` against the
# journal of every cycle so far. After the last cycle it restarts once more (startup recovery and
# GC), stops the server and inspects the volume from a throwaway container: SQLite
# `PRAGMA integrity_check`, `PRAGMA foreign_key_check`, attached multipart manifests, an empty
# tmp/, every blob reference at its canonical path, no misplaced blobs, and the count of orphan
# blob files (GC keeps unreferenced blobs younger than its 1 h grace, so orphans are reported,
# not failed).
# Every container and volume it creates is named mucket-crash-<random>-... and removed on exit;
# it creates no networks and prunes nothing.
# Environment: CYCLES (default 10), MAX_MINUTES (default 20, at most 30; hard time box of the
# whole run, final checks included),
# WORKERS (default 16), CHECK_IMAGE (image with python3, default python:3.12-slim-bookworm).
set -euo pipefail

command -v docker >/dev/null || { echo "docker not found in PATH" >&2; exit 1; }

TAG="${1:-mucket:dev}"
CYCLES="${CYCLES:-10}"
MAX_MINUTES="${MAX_MINUTES:-20}"
WORKERS="${WORKERS:-16}"
CHECK_IMAGE="${CHECK_IMAGE:-python:3.12-slim-bookworm}"
FINAL_RESERVE_S=180
((MAX_MINUTES >= 1 && MAX_MINUTES <= 30)) || { echo "MAX_MINUTES must be 1-30" >&2; exit 1; }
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
    [[ -z "${LOAD_PID}" ]] || kill -KILL -- "-${LOAD_PID}" 2>/dev/null || true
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

# capped CAP : seconds a wait may last, at most CAP and never past the deadline (at least 1).
capped() {
    local r
    r="$(remaining)"
    ((r < $1)) || r="$1"
    ((r > 1)) || r=1
    echo "${r}"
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

crash_env() {
    export CRASH_ENDPOINT="http://$(docker port "${SERVER}" 9000/tcp | head -n 1)"
    export CRASH_ACCESS_KEY="${ACCESS_KEY}" CRASH_SECRET_KEY="${SECRET_KEY}" CRASH_REGION=us-east-1
}

# verify : runs crash_load verify, prints its output, sets VERIFIED; fails the run on violations.
verify() {
    local out rc=0
    crash_env
    out="$(boxed "${CRASH_BIN}" verify "${JOURNAL}")" || rc=$?
    echo "${out}"
    ((rc == 0)) || fail "verify after $1"
    VERIFIED="$(sed -n 's/^verified \([0-9]*\) acked ops$/\1/p' <<<"${out}")"
    [[ -n "${VERIFIED}" ]] || fail "verify after $1 printed no verified count"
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
VERIFIED=0
for cycle in $(seq 1 "${CYCLES}"); do
    if (($(remaining) < FINAL_RESERVE_S + 90)); then
        echo "time box: stopping after ${done_cycles} cycles"
        break
    fi
    run_s=$((5 + RANDOM % 16))
    echo "== cycle ${cycle}: load for ${run_s}s, then SIGKILL"
    crash_env
    # timeout makes itself a process group leader, so the group holds the load and nothing else.
    timeout "$(capped 300)" "${CRASH_BIN}" load "${JOURNAL}" --workers "${WORKERS}" --seconds 300 \
        >"${TMP}/load.out" 2>&1 &
    LOAD_PID=$!
    sleep "${run_s}"
    state="$(docker inspect --format '{{.State.Status}} oom={{.State.OOMKilled}}' "${SERVER}")"
    [[ "${state}" == running* ]] || fail "${SERVER} died under load before the kill: ${state}"
    boxed docker kill --signal KILL "${SERVER}" >/dev/null
    echo "killed ${SERVER}"
    rc=0
    timeout "$(capped 60)" tail --pid "${LOAD_PID}" -f /dev/null || rc=$?
    if ((rc != 0)); then
        kill -KILL -- "-${LOAD_PID}" 2>/dev/null || true
        cat "${TMP}/load.out"
        fail "load did not stop within 60s of the kill"
    fi
    rc=0
    wait "${LOAD_PID}" || rc=$?
    LOAD_PID=""
    cat "${TMP}/load.out"
    ((rc == 0)) || fail "load exited ${rc} in cycle ${cycle}"
    acked="$(sed -n 's/^load run .* done: \([0-9]*\) ops acked.*/\1/p' "${TMP}/load.out")"
    [[ "${acked:-0}" -gt 0 ]] || fail "load acked no ops in cycle ${cycle}"
    boxed docker start "${SERVER}" >/dev/null
    wait_healthy
    echo "restarted ${SERVER}"
    before="${VERIFIED}"
    verify "cycle ${cycle}"
    ((VERIFIED > before)) || fail "verified count did not grow in cycle ${cycle} (${before} -> ${VERIFIED})"
    done_cycles="${cycle}"
done
((done_cycles > 0)) || fail "time box left no room for a cycle"

echo "== final restart and on-disk checks"
boxed docker stop --time 35 "${SERVER}" >/dev/null
since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
boxed docker start "${SERVER}" >/dev/null
wait_healthy
for _ in $(seq 1 "$(capped 30)"); do
    gc="$(docker logs --since "${since}" "${SERVER}" 2>&1 | grep 'garbage collection finished' | tail -n 1)" || true
    [[ -z "${gc}" ]] || break
    sleep 1
done
echo "startup gc: ${gc:-no gc line within 30s}"
verify "final restart"
((VERIFIED > 0)) || fail "no acked ops verified"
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
foreign_keys = db.execute("PRAGMA foreign_key_check").fetchall()
print("foreign key violations:", len(foreign_keys), foreign_keys[:10])
# version_parts.seq has no declared foreign key; the blob joins would hide orphan rows.
orphan_parts = db.execute(
    "SELECT vp.seq, vp.part_number FROM version_parts vp "
    "WHERE vp.seq NOT IN (SELECT seq FROM versions)"
).fetchall()
print("orphan version parts:", len(orphan_parts), orphan_parts[:10])
tmp = sorted(os.listdir(os.path.join(data, "tmp")))
print("tmp entries:", len(tmp), tmp[:10])
files = {}
misplaced = []
blobs = os.path.join(data, "blobs")
for bucket in os.listdir(blobs):
    for prefix in os.listdir(os.path.join(blobs, bucket)):
        for blob in os.scandir(os.path.join(blobs, bucket, prefix)):
            path = (bucket, prefix, blob.name)
            if prefix != blob.name[:2] or not blob.is_file(follow_symlinks=False):
                misplaced.append(path)
            else:
                files[path] = blob.stat().st_size

# Match mucket-store's blob_path: blobs/<bucket UUID>/<first two ID characters>/<ID>.
refs = set()
wrong_size = []
for bucket, blob, expected in db.execute(
    "SELECT b.uuid, v.blob_id, v.size FROM versions v JOIN buckets b ON b.id = v.bucket_id "
    "WHERE v.blob_id IS NOT NULL "
    "UNION ALL SELECT b.uuid, vp.blob_id, vp.size FROM version_parts vp "
    "JOIN versions v ON v.seq = vp.seq JOIN buckets b ON b.id = v.bucket_id "
    "UNION ALL SELECT b.uuid, p.blob_id, p.size FROM parts p "
    "JOIN uploads u ON u.upload_id = p.upload_id JOIN buckets b ON b.id = u.bucket_id"
):
    path = (bucket, blob[:2], blob)
    refs.add(path)
    if path in files and files[path] != expected:
        wrong_size.append((path, expected, files[path]))
dangling = sorted(refs - files.keys())
referenced_ids = {blob for _, _, blob in refs}
orphans = set()
for path in files.keys() - refs:
    if path[2] in referenced_ids:
        misplaced.append(path)
    else:
        orphans.add(path)
print("blob files:", len(files), "referenced:", len(refs))
print("dangling references:", len(dangling), dangling[:10])
print("misplaced blob entries:", len(misplaced), sorted(misplaced)[:10])
print("rows whose blob size differs:", len(wrong_size), wrong_size[:10])
print("orphan blob files:", len(orphans), "bytes:", sum(files[o] for o in orphans))
ok = integrity == ["ok"] and not any((foreign_keys, orphan_parts, tmp, dangling, wrong_size, misplaced))
sys.exit(0 if ok else 1)
PY
chmod 0644 "${TMP}/check.py"
CONTAINERS+=("${CHECK}")
check_rc=0
boxed docker run --name "${CHECK}" --network none --user 10001:10001 \
    --volume "${VOLUME}:/data" --volume "${TMP}/check.py:/check.py:ro" \
    "${CHECK_IMAGE}" python3 -I /check.py || check_rc=$?
((check_rc == 0)) || fail "on-disk checks after ${done_cycles} cycles (see above)"

VERDICT="PASS: crash test ${done_cycles} cycles, ${VERIFIED} acked ops verified"
