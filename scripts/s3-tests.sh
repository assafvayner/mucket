#!/usr/bin/env bash
# Runs Ceph s3-tests (test_s3.py and test_headers.py, AWS-compatible markers) against the Mucket
# image and compares the result with conformance/s3-tests-expected-failures.txt.
#
#   scripts/s3-tests.sh [TAG]          TAG defaults to mucket:dev (build it with scripts/docker-build.sh)
#
# Environment (all optional):
#   S3TESTS_REF    ceph/s3-tests commit (default: the pinned one below, the repository's last)
#   MAX_MINUTES    hard time box of the whole run (default 30); pytest is interrupted 60 s before it
#   UPDATE=1       rewrite the expected-failures list from this run (new failures get `# TODO`)
#   S3TESTS_KEEP=1 leave the server container, its network and volume for inspection
#
# The suite's own bucket cleanup sends DeleteObjects with x-amz-bypass-governance-retention, which
# Mucket answers 501 (no object lock); the pytest plugin scripts/s3-tests/mucket_cleanup.py drops
# that header from the cleanup helper only, so tests that send it still see the 501.
#
# Needs: docker, git, timeout, sha256sum (also flock for UPDATE=1). The suite is fetched from
# GitHub and its Python dependencies from PyPI inside a python:3.12-slim-bookworm container.
# Every container, network and volume is named s3-tests-<8 hex>-* and removed on exit.
# Output: dist/s3-tests/<UTC>/ with junit.xml, collected.txt, pytest.log, pip-freeze.txt, server.log,
# s3tests.conf, summary.txt. The last line is `PASS: …` (`UPDATED: …` with UPDATE=1; exit 0),
# `FAIL: …` (exit 1) or `INCOMPLETE: …` (exit 2, including an interrupted or invalid pytest run).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TAG="${1:-mucket:dev}"
S3TESTS_REF="${S3TESTS_REF:-5b3987116eca0b4b8fa57d6b10f3db57bab196b6}"
MAX_MINUTES="${MAX_MINUTES:-30}"
UPDATE="${UPDATE:-0}"
S3TESTS_KEEP="${S3TESTS_KEEP:-0}"
RUNNER_IMAGE=python:3.12-slim-bookworm
MARKERS='not fails_on_aws and not fails_on_s3 and not auth_aws2 and not appendobject and not bucket_logging and not bucket_logging_cleanup and not fails_without_logging_rollover and not cloud_transition and not cloud_restore and not target_by_bucket and not lifecycle and not lifecycle_expiration and not lifecycle_transition and not encryption and not s3select and not sns and not s3control and not storage_class and not iam_tenant and not iam_account and not iam_cross_account and not webidentity_test and not abac_test and not group and not group_policy'
EXPECTED="${ROOT}/conformance/s3-tests-expected-failures.txt"

START_S="$(date +%s)"
DEADLINE_S=$((START_S + MAX_MINUTES * 60))
PREFIX="s3-tests-$(head -c 4 /dev/urandom | od -An -tx1 | tr -d ' \n')"
OUT="${ROOT}/dist/s3-tests/$(date -u +%Y%m%dT%H%M%SZ)"
SERVER="${PREFIX}-server"
RUNNER="${PREFIX}-runner"
NETWORK="${PREFIX}-net"
VOLUME="${PREFIX}-data"
CONTAINERS=()
PROMOTION_LOCK=""
PROMOTION_TMP=""
RESULT=""
RESULT_CODE=1

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

finish() { RESULT="$1"; RESULT_CODE="$2"; exit "$2"; }

fail() { finish "FAIL: $*" 1; }

remaining_s() { echo $((DEADLINE_S - $(date +%s))); }

tests_run() { { grep -o '<testcase ' "${OUT}/junit.xml" 2>/dev/null || true; } | wc -l; }

incomplete() { finish "INCOMPLETE: time box of ${MAX_MINUTES} minutes reached after $(tests_run) tests" 2; }

# budget_s : seconds left before the deadline; ends the run INCOMPLETE when none are left, so a
# `timeout` never gets 0 (which would mean no limit).
budget_s() {
    local r
    r="$(remaining_s)"
    ((r > 0)) || incomplete
    BUDGET="${r}"
}

cleanup() {
    local status=$?
    trap - EXIT
    if [[ -n "${PROMOTION_LOCK}" ]]; then
        exec {PROMOTION_LOCK}<&-
    fi
    [[ -z "${PROMOTION_TMP}" ]] || rm -f -- "${PROMOTION_TMP}" || true
    if docker inspect "${SERVER}" >/dev/null 2>&1; then
        docker logs "${SERVER}" >"${OUT}/server.log" 2>&1 || true
    fi
    if [[ "${S3TESTS_KEEP}" == 1 ]]; then
        docker rm --force "${RUNNER}" >/dev/null 2>&1 || true
        echo "kept ${SERVER} (network ${NETWORK}, volume ${VOLUME}); remove with: docker rm -f ${SERVER}; docker network rm ${NETWORK}; docker volume rm ${VOLUME}"
    else
        for name in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
            docker rm --force "${name}" >/dev/null 2>&1 || true
        done
        docker volume rm "${VOLUME}" >/dev/null 2>&1 || true
        docker network rm "${NETWORK}" >/dev/null 2>&1 || true
        echo "cleaned up ${PREFIX}"
    fi
    [[ -n "${RESULT}" ]] || RESULT="FAIL: s3-tests.sh stopped (exit ${status})"
    [[ -d "${OUT}" ]] && echo "${RESULT}" >>"${OUT}/summary.txt"
    echo "${RESULT}"
    exit "${RESULT_CODE}"
}

tools=(docker git timeout sha256sum)
[[ "${UPDATE}" != 1 ]] || tools+=(flock)
for tool in "${tools[@]}"; do
    command -v "${tool}" >/dev/null || { echo "FAIL: ${tool} not found in PATH"; exit 1; }
done
[[ "${S3TESTS_REF}" =~ ^[0-9a-f]{40}$ ]] || { echo "FAIL: S3TESTS_REF must be a 40-hex commit"; exit 1; }
mkdir -p "${OUT%/*}"
mkdir "${OUT}" || { echo "FAIL: cannot create fresh run directory ${OUT}"; exit 1; }
trap cleanup EXIT
log "output in ${OUT}"

if [[ "${UPDATE}" == 1 ]]; then
    cp "${EXPECTED}" "${OUT}/expected-failures.initial.txt"
    cp "${OUT}/expected-failures.initial.txt" "${OUT}/expected-failures.txt"
else
    cp "${EXPECTED}" "${OUT}/expected-failures.txt"
fi

docker image inspect "${TAG}" >/dev/null 2>&1 || fail "image ${TAG} not found (run scripts/docker-build.sh)"

log "fetching ceph/s3-tests ${S3TESTS_REF}"
git init --quiet "${OUT}/s3-tests"
budget_s
set +e
timeout "${BUDGET}" git -C "${OUT}/s3-tests" fetch --quiet --depth 1 https://github.com/ceph/s3-tests "${S3TESTS_REF}"
fetch_status=$?
set -e
((fetch_status != 124)) || incomplete
((fetch_status == 0)) || fail "git fetch of ceph/s3-tests ${S3TESTS_REF} (exit ${fetch_status})"
git -C "${OUT}/s3-tests" -c advice.detachedHead=false checkout --quiet FETCH_HEAD
[[ "$(git -C "${OUT}/s3-tests" rev-parse HEAD)" == "${S3TESTS_REF}" ]] || fail "checkout is not ${S3TESTS_REF}"

OWNER="$(printf %s 000000000000 | sha256sum | cut -d' ' -f1)"
cat >"${OUT}/s3tests.conf" <<EOF
[DEFAULT]
host = mucket
port = 9000
is_secure = False
ssl_verify = False
[fixtures]
bucket prefix = s3t-{random}-
[s3 main]
display_name = mucket
user_id = ${OWNER}
email = main@example.com
api_name = us-east-1
access_key = smokeroot
secret_key = smokerootsecret
[s3 alt]
display_name = mucket
user_id = ${OWNER}
email = alt@example.com
access_key = S3TESTSALT0000000001
secret_key = s3tests-alt-secret-0001
[s3 tenant]
display_name = mucket
user_id = ${OWNER}
email = tenant@example.com
access_key = S3TESTSTENANT0000001
secret_key = s3tests-tenant-secret-01
tenant = testx
[iam]
display_name = mucket
user_id = ${OWNER}
email = iam@example.com
access_key = smokeroot
secret_key = smokerootsecret
[iam root]
access_key = smokeroot
secret_key = smokerootsecret
user_id = ${OWNER}
email = iamroot@example.com
[iam alt root]
access_key = smokeroot
secret_key = smokerootsecret
user_id = ${OWNER}
email = iamaltroot@example.com
EOF

cat >"${OUT}/bootstrap.toml" <<'TOML'
[[user]]
name = "s3tests-alt"
access_keys = [{ access_key = "S3TESTSALT0000000001", secret_key = "s3tests-alt-secret-0001" }]
[user.policies]
all = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}'''

[[user]]
name = "s3tests-tenant"
access_keys = [{ access_key = "S3TESTSTENANT0000001", secret_key = "s3tests-tenant-secret-01" }]
[user.policies]
all = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}'''
TOML
chmod 0644 "${OUT}/bootstrap.toml"

docker network create "${NETWORK}" >/dev/null
docker volume create "${VOLUME}" >/dev/null
CONTAINERS+=("${SERVER}")
docker run --detach --name "${SERVER}" --network "${NETWORK}" --network-alias mucket \
    --memory 256m --cpus 1 --stop-timeout 35 --volume "${VOLUME}:/data" \
    --env MUCKET_ROOT_ACCESS_KEY=smokeroot --env MUCKET_ROOT_SECRET_KEY=smokerootsecret \
    --env MUCKET_REGION=us-east-1 --env MUCKET_FSYNC=off \
    --env MUCKET_BOOTSTRAP=/etc/mucket/bootstrap.toml \
    --volume "${OUT}/bootstrap.toml:/etc/mucket/bootstrap.toml:ro" \
    "${TAG}" >/dev/null
log "started ${SERVER} from ${TAG}"
for _ in $(seq 1 60); do
    (($(remaining_s) > 0)) || incomplete
    status="$(docker inspect --format '{{.State.Status}} {{.State.Health.Status}}' "${SERVER}")"
    case "${status}" in
        "running healthy") break ;;
        exited* | dead*) fail "${SERVER} stopped: ${status}" ;;
    esac
    sleep 1
done
[[ "${status}" == "running healthy" ]] || fail "${SERVER} not healthy after 60s: ${status}"
log "${SERVER} is healthy"

COMPARE_FLAGS=""
[[ "${UPDATE}" == 1 ]] && COMPARE_FLAGS="--update"
CONTAINERS+=("${RUNNER}")
log "running s3-tests in ${RUNNER} (${RUNNER_IMAGE})"
budget_s
set +e
timeout --signal=KILL "${BUDGET}" docker run --name "${RUNNER}" --network "${NETWORK}" \
    --user "$(id -u):$(id -g)" --env HOME=/tmp --env PYTHONDONTWRITEBYTECODE=1 \
    --env S3TEST_CONF=/out/s3tests.conf --env AWS_DEFAULT_REGION=us-east-1 \
    --env DEADLINE_S="${DEADLINE_S}" --env MARKERS="${MARKERS}" --env COMPARE_FLAGS="${COMPARE_FLAGS}" \
    --volume "${OUT}/s3-tests:/src:ro" --volume "${ROOT}/scripts/s3-tests:/tools:ro" \
    --volume "${OUT}:/out" --workdir /src \
    "${RUNNER_IMAGE}" bash -euo pipefail -c '
        python -m venv /tmp/venv
        /tmp/venv/bin/pip install --quiet --disable-pip-version-check -r requirements.txt >/out/pip-install.log 2>&1
        /tmp/venv/bin/pip freeze >/out/pip-freeze.txt
        python -I /tools/compare.py --self-test >/out/compare-self-test.txt
        budget=$((DEADLINE_S - 60 - $(date +%s)))
        ((budget > 0)) || { echo 124 >/out/pytest.exit; exit 0; }
        pytest_status=0
        MUCKET_S3TESTS_COLLECTED=/out/collected.txt PYTHONPATH=/tools \
            timeout --signal=INT "${budget}" /tmp/venv/bin/python -m pytest -p mucket_cleanup \
            s3tests/functional/test_s3.py s3tests/functional/test_headers.py -m "${MARKERS}" \
            -p no:cacheprovider -o junit_family=xunit2 --junitxml=/out/junit.xml -rA \
            >/out/pytest.log 2>&1 || pytest_status=$?
        echo "${pytest_status}" >/out/pytest.exit
        compare_status=0
        python -I /tools/compare.py /out/junit.xml /out/expected-failures.txt /out/collected.txt \
            "${pytest_status}" ${COMPARE_FLAGS} >/out/compare.txt 2>&1 || compare_status=$?
        echo "${compare_status}" >/out/compare.exit
    ' >"${OUT}/runner.log" 2>&1
runner_status=$?
set -e
if [[ "${runner_status}" == 124 || "${runner_status}" == 137 ]]; then
    incomplete
fi
[[ "${runner_status}" == 0 ]] || { tail -n 20 "${OUT}/runner.log" >&2; fail "runner container exited ${runner_status} (see ${OUT}/runner.log)"; }

cat "${OUT}/compare.txt" >"${OUT}/summary.txt" 2>/dev/null || true
pytest_exit="$(cat "${OUT}/pytest.exit" 2>/dev/null || true)"
[[ ! -f "${OUT}/compare.txt" ]] || cat "${OUT}/compare.txt"
case "${pytest_exit}" in
    124) incomplete ;;
    0|1) ;;
    *) finish "INCOMPLETE: invalid pytest status (${pytest_exit:-missing}); see ${OUT}/pytest.log" 2 ;;
esac

compare_exit="$(cat "${OUT}/compare.exit" 2>/dev/null || true)"
case "${compare_exit}" in
    0|1) ;;
    *) finish "INCOMPLETE: no valid comparison (exit ${compare_exit:-missing}); see ${OUT}/summary.txt" 2 ;;
esac
counts="$(grep '^counts:' "${OUT}/compare.txt" | tail -n 1)" \
    || finish "INCOMPLETE: comparison did not report counts; see ${OUT}/compare.txt" 2
count() { sed -n "s/.* $1=\([0-9]*\).*/\1/p" <<<"${counts}"; }
listed() { sed -n "s/^$1: \([0-9]*\)$/\1/p" "${OUT}/compare.txt" | tail -n 1; }
[[ "${compare_exit}" == 0 ]] \
    || fail "$(listed 'unexpected failures') unexpected failures, $(listed 'unexpected passes') unexpected passes, $(listed 'not run') not run"
verdict=PASS
if [[ "${UPDATE}" == 1 ]]; then
    # Lock the directory, not the inode that promotion replaces.
    exec {PROMOTION_LOCK}<"${EXPECTED%/*}"
    budget_s
    flock -w "${BUDGET}" "${PROMOTION_LOCK}" \
        || finish "INCOMPLETE: could not lock baseline for promotion" 2
    budget_s
    if ! {
        IFS= read -r baseline_ref && IFS= read -r baseline_markers
    } <"${EXPECTED}" || [[ "${baseline_ref}" != "# s3-tests ${S3TESTS_REF}" ||
                           "${baseline_markers}" != "# markers: ${MARKERS}" ]]; then
        finish "INCOMPLETE: baseline ref or markers differ from this run" 2
    fi
    PROMOTION_TMP="$(mktemp "${EXPECTED}.XXXXXX")"
    cp "${OUT}/expected-failures.txt" "${PROMOTION_TMP}"
    chmod --reference="${EXPECTED}" "${PROMOTION_TMP}"
    cmp -s "${OUT}/expected-failures.initial.txt" "${EXPECTED}" \
        || finish "INCOMPLETE: baseline changed during this run; rerun UPDATE=1" 2
    mv -fT -- "${PROMOTION_TMP}" "${EXPECTED}"
    PROMOTION_TMP=""
    exec {PROMOTION_LOCK}<&-
    PROMOTION_LOCK=""
    log "rewrote ${EXPECTED}"
    verdict=UPDATED
fi
finish "${verdict}: s3-tests ${S3TESTS_REF:0:7}: $(count passed) passed, $(count expected_failed) failed as expected, $(count skipped) skipped" 0
