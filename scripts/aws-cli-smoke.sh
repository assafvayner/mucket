#!/usr/bin/env bash
# aws CLI smoke run. OWNER-RUN: agents and CI never execute this script (it needs the `aws` CLI v2,
# which is run by hand only). Verified by agents with `bash -n` only.
#
# Usage:
#   scripts/aws-cli-smoke.sh            starts a release-build Mucket on free loopback ports with a
#                                       temporary data directory and throwaway root credentials
#                                       (no Docker), and stops it and removes the directory on exit
#   scripts/aws-cli-smoke.sh ENDPOINT   runs against an existing Mucket; needs AWS_ACCESS_KEY_ID and
#                                       AWS_SECRET_ACCESS_KEY of its root user; on failure the
#                                       EXIT trap removes, best effort, the bucket and the IAM user
#                                       the run created there (a run killed with SIGKILL leaves them:
#                                       names start with cli-)
#
# It sets AWS_ENDPOINT_URL, AWS_DEFAULT_REGION=us-east-1, AWS_EC2_METADATA_DISABLED=true and a
# temporary AWS_CONFIG_FILE with `s3.addressing_style = path` (AWS_SHARED_CREDENTIALS_FILE points at
# an empty file, so no profile of yours is read). Environment: MAX_MINUTES (default 10).
#
# Expected output (bucket and user names carry 8 random hex digits; <version> is `aws --version`):
#   [hh:mm:ss] mucket http://127.0.0.1:<port> (website http://127.0.0.1:<port>), data <dir>/data
#                                                         (only without ENDPOINT)
#   ok s3 mb s3://cli-<hex>
#   ok s3 cp 5 KiB
#   ok s3 cp 12 MiB (multipart ETag -3)
#   ok s3 cp download equals upload
#   ok s3 ls
#   ok s3 sync
#   ok s3 presign + curl
#   ok s3api put-bucket-versioning Enabled
#   ok s3api get-bucket-encryption AES256
#   ok s3api get-bucket-acl FULL_CONTROL
#   ok s3api get-bucket-ownership-controls BucketOwnerEnforced
#   ok iam create-user cli-<hex>
#   ok iam create-access-key
#   ok iam put-user-policy
#   ok iam list-users
#   ok sts get-caller-identity (root)
#   ok sts get-caller-identity (user)
#   ok iam cleanup
#   ok s3 rm --recursive
#   ok s3 rb
#   PASS aws-cli <version>
#   cleaned up mucket-aws-cli-smoke
# A failure prints `FAIL: <step> (exit <code>)` (and, for the local server, its last log lines).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX="mucket-aws-cli-smoke"
MAX_MINUTES="${MAX_MINUTES:-10}"
TARGET="${1:-}"

# shellcheck source=lib/local-mucket.sh
source "${ROOT}/scripts/lib/local-mucket.sh"
require_tools aws jq curl cmp timeout
deadline_init "${MAX_MINUTES}"

ok() { echo "ok $*"; }
hex() { od -An -N4 -tx1 /dev/urandom | tr -d ' \n'; }

make_work
if [[ -n "${TARGET}" ]]; then
    STEP="credentials"
    : "${AWS_ACCESS_KEY_ID:?set AWS_ACCESS_KEY_ID to the root access key}"
    : "${AWS_SECRET_ACCESS_KEY:?set AWS_SECRET_ACCESS_KEY to the root secret key}"
    export AWS_ENDPOINT_URL="${TARGET}"
else
    require_tools cargo
    start_mucket
    export AWS_ENDPOINT_URL="${ENDPOINT}"
    export AWS_ACCESS_KEY_ID="${ACCESS_KEY}" AWS_SECRET_ACCESS_KEY="${SECRET_KEY}"
fi
unset AWS_SESSION_TOKEN AWS_PROFILE
export AWS_DEFAULT_REGION=us-east-1 AWS_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
export AWS_PAGER="" AWS_CONFIG_FILE="${WORK}/aws-config" AWS_SHARED_CREDENTIALS_FILE="${WORK}/aws-credentials"
# 5 MiB parts make the 12 MiB upload a 3-part multipart upload (the CLI's default is 8 MiB).
printf '[default]\ns3 =\n    addressing_style = path\n    multipart_threshold = 5MB\n    multipart_chunksize = 5MB\n' \
    >"${AWS_CONFIG_FILE}"
: >"${AWS_SHARED_CREDENTIALS_FILE}"

STEP="aws --version"
version="$(aws --version 2>&1 | awk '{ print $1 }' | cut -d/ -f2)"

B="cli-$(hex)"
U="cli-$(hex)"
UK=""

# remove_remote : best-effort removal of what this run created on ENDPOINT (EXIT trap, on failure).
remove_remote() {
    local key vid
    echo "removing ${B} and IAM user ${U} from ${AWS_ENDPOINT_URL} (best effort)" >&2
    timeout 30 aws iam delete-user-policy --user-name "${U}" --policy-name all-s3 >/dev/null 2>&1 || true
    [[ -z "${UK}" ]] || timeout 30 aws iam delete-access-key --user-name "${U}" --access-key-id "${UK}" >/dev/null 2>&1 || true
    timeout 30 aws iam delete-user --user-name "${U}" >/dev/null 2>&1 || true
    timeout 60 aws s3api list-object-versions --bucket "${B}" --output json 2>/dev/null \
        | jq -r '(.Versions // []) + (.DeleteMarkers // []) | .[] | [.Key, .VersionId] | @tsv' 2>/dev/null \
        | while IFS=$'\t' read -r key vid; do
            timeout 30 aws s3api delete-object --bucket "${B}" --key "${key}" --version-id "${vid}" >/dev/null 2>&1 || true
        done || true
    timeout 30 aws s3 rb "s3://${B}" >/dev/null 2>&1 || true
}
[[ -z "${TARGET}" ]] || CLEANUP_HOOK=remove_remote
SRC="${WORK}/src"
mkdir -p "${SRC}/tree/sub"
head -c $((5 * 1024)) /dev/urandom >"${SRC}/small.bin"
head -c $((12 * 1024 * 1024)) /dev/urandom >"${SRC}/big.bin"
for i in 1 2 3; do head -c $((i * 1024)) /dev/urandom >"${SRC}/tree/f${i}.txt"; done
head -c 2048 /dev/urandom >"${SRC}/tree/sub/g.txt"

run "s3 mb" aws s3 mb "s3://${B}" >/dev/null
ok "s3 mb s3://${B}"
run "s3 cp 5 KiB" aws s3 cp "${SRC}/small.bin" "s3://${B}/small.bin" >/dev/null
ok "s3 cp 5 KiB"
run "s3 cp 12 MiB" aws s3 cp "${SRC}/big.bin" "s3://${B}/big.bin" >/dev/null
STEP="s3 cp 12 MiB: head-object ETag"
etag="$(boxed aws s3api head-object --bucket "${B}" --key big.bin --query ETag --output text)"
[[ "${etag}" == *-3\" || "${etag}" == *-3 ]]
ok "s3 cp 12 MiB (multipart ETag -3)"
run "s3 cp download" aws s3 cp "s3://${B}/big.bin" "${WORK}/big.out" >/dev/null
cmp "${SRC}/big.bin" "${WORK}/big.out"
ok "s3 cp download equals upload"
STEP="s3 ls"
listing="$(boxed aws s3 ls "s3://${B}/")"
grep -q ' small.bin$' <<<"${listing}"
grep -q ' big.bin$' <<<"${listing}"
ok "s3 ls"
run "s3 sync" aws s3 sync "${SRC}/tree" "s3://${B}/tree" >/dev/null
STEP="s3 sync: listing"
[[ "$(boxed aws s3 ls --recursive "s3://${B}/tree/" | wc -l)" == 4 ]]
ok "s3 sync"
STEP="s3 presign + curl"
url="$(boxed aws s3 presign "s3://${B}/small.bin" --expires-in 300)"
boxed curl -fsS -o "${WORK}/small.out" "${url}"
cmp "${SRC}/small.bin" "${WORK}/small.out"
ok "s3 presign + curl"

run "s3api put-bucket-versioning" aws s3api put-bucket-versioning --bucket "${B}" \
    --versioning-configuration Status=Enabled
STEP="s3api get-bucket-versioning"
[[ "$(boxed aws s3api get-bucket-versioning --bucket "${B}" --query Status --output text)" == Enabled ]]
ok "s3api put-bucket-versioning Enabled"
STEP="s3api get-bucket-encryption"
[[ "$(boxed aws s3api get-bucket-encryption --bucket "${B}" \
    --query 'ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm' \
    --output text)" == AES256 ]]
ok "s3api get-bucket-encryption AES256"
STEP="s3api get-bucket-acl"
[[ "$(boxed aws s3api get-bucket-acl --bucket "${B}" --query 'Grants[*].Permission' --output text)" == FULL_CONTROL ]]
ok "s3api get-bucket-acl FULL_CONTROL"
STEP="s3api get-bucket-ownership-controls"
[[ "$(boxed aws s3api get-bucket-ownership-controls --bucket "${B}" \
    --query 'OwnershipControls.Rules[0].ObjectOwnership' --output text)" == BucketOwnerEnforced ]]
ok "s3api get-bucket-ownership-controls BucketOwnerEnforced"

run "iam create-user" aws iam create-user --user-name "${U}" >/dev/null
ok "iam create-user ${U}"
STEP="iam create-access-key"
boxed aws iam create-access-key --user-name "${U}" >"${WORK}/key.json"
UK="$(jq -r .AccessKey.AccessKeyId "${WORK}/key.json")"
US="$(jq -r .AccessKey.SecretAccessKey "${WORK}/key.json")"
ok "iam create-access-key"
run "iam put-user-policy" aws iam put-user-policy --user-name "${U}" --policy-name all-s3 \
    --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}'
ok "iam put-user-policy"
STEP="iam list-users"
boxed aws iam list-users --query 'Users[*].UserName' --output text | tr '\t' '\n' | grep -qx "${U}"
ok "iam list-users"
STEP="sts get-caller-identity (root)"
boxed aws sts get-caller-identity --query Arn --output text | grep -q ':root$'
ok "sts get-caller-identity (root)"
STEP="sts get-caller-identity (user)"
AWS_ACCESS_KEY_ID="${UK}" AWS_SECRET_ACCESS_KEY="${US}" \
    boxed aws sts get-caller-identity --query Arn --output text | grep -q ":user/${U}\$"
AWS_ACCESS_KEY_ID="${UK}" AWS_SECRET_ACCESS_KEY="${US}" boxed aws s3 ls "s3://${B}/" >/dev/null
ok "sts get-caller-identity (user)"
run "iam delete-user-policy" aws iam delete-user-policy --user-name "${U}" --policy-name all-s3
run "iam delete-access-key" aws iam delete-access-key --user-name "${U}" --access-key-id "${UK}"
run "iam delete-user" aws iam delete-user --user-name "${U}"
ok "iam cleanup"

run "s3 rm --recursive" aws s3 rm --recursive "s3://${B}" >/dev/null
STEP="s3api delete versions"
boxed aws s3api list-object-versions --bucket "${B}" --output json \
    | jq -r '(.Versions // []) + (.DeleteMarkers // []) | .[] | [.Key, .VersionId] | @tsv' \
    | while IFS=$'\t' read -r key vid; do
        boxed aws s3api delete-object --bucket "${B}" --key "${key}" --version-id "${vid}" >/dev/null
    done
ok "s3 rm --recursive"
run "s3 rb" aws s3 rb "s3://${B}" >/dev/null
ok "s3 rb"

STEP="stop mucket"
stop_mucket
echo "PASS aws-cli ${version}"
