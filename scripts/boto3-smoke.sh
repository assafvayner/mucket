#!/usr/bin/env bash
# boto3 smoke run. OWNER-RUN: agents never execute this script (it needs a local boto3, which is
# installed and run by hand). Verified by agents with `bash -n` only.
#
# It starts a release-build Mucket on free loopback ports with a temporary data
# directory and throwaway root credentials (no Docker), runs scripts/smoke/boto3_smoke.py against
# it, then stops the server and removes the directory.
#
# Needs: cargo, jq, curl, and a Python with boto3 (pinned version 1.44.13:
# `pip install boto3==1.44.13` in a virtualenv; another version runs with a warning).
#
# Environment (all optional):
#   PYTHON       interpreter with boto3 (default python3)
#   MAX_MINUTES  hard time box (default 10)
#
# Prints `ok <step>` per step; the last line is `PASS: boto3 smoke (boto3 <version>)`.
# A failure prints `FAIL: <step> (exit <code>)` and the last server log lines.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX="mucket-boto3-smoke"
PYTHON="${PYTHON:-python3}"
MAX_MINUTES="${MAX_MINUTES:-10}"
BOTO3_PIN=1.44.13

# shellcheck source=lib/local-mucket.sh
source "${ROOT}/scripts/lib/local-mucket.sh"
require_tools cargo jq curl timeout "${PYTHON}"
deadline_init "${MAX_MINUTES}"

STEP="import boto3"
version="$("${PYTHON}" -c 'import boto3; print(boto3.__version__)')"
[[ "${version}" == "${BOTO3_PIN}" ]] || log "warning: boto3 ${version}, pinned ${BOTO3_PIN}"

make_work
start_mucket

SMOKE_ENDPOINT="${ENDPOINT}" SMOKE_ACCESS_KEY="${ACCESS_KEY}" SMOKE_SECRET_KEY="${SECRET_KEY}" \
    SMOKE_REGION=us-east-1 \
    run "boto3_smoke.py" "${PYTHON}" "${ROOT}/scripts/smoke/boto3_smoke.py"

STEP="stop mucket"
stop_mucket
echo "PASS: boto3 smoke (boto3 ${version})"
