#!/usr/bin/env bash
# rclone smoke run. OWNER-RUN: agents never execute this script (it needs a local rclone, which is
# installed and run by hand). Verified by agents with `bash -n` only.
#
# It starts a release-build Mucket on free loopback ports with a temporary data
# directory and throwaway root credentials (no Docker) and drives it with a local `rclone`
# (pinned version 1.76.0) configured through the environment only (no rclone.conf is read or
# written). The sequence runs once with ListObjects V2 and once with V1:
#   mkdir; copy of 20 small files (names with a space, a nested path and non-ASCII) and one 12 MiB
#   file as a 3-part multipart upload; check; lsf -R equals the local listing; sync after removing
#   one local file; cat equals the local bytes; purge; lsd no longer lists the bucket.
# Then, once: a presigned link (`rclone link`) fetched with curl, `backend versioning` toggle, and
# a website + CORS spot check through curl (SigV4 by curl --aws-sigv4).
# It stops the server and removes the directory on exit.
#
# Needs: cargo, jq, curl (7.75+ for --aws-sigv4), openssl, cmp, rclone.
#
# Environment (all optional):
#   RCLONE       rclone binary (default rclone)
#   MAX_MINUTES  hard time box (default 10)
#
# Prints `ok <step>` per step; the last line is `PASS: rclone smoke (rclone <version>)`.
# A failure prints `FAIL: <step> (exit <code>)` and the last server log lines.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX="mucket-rclone-smoke"
RCLONE="${RCLONE:-rclone}"
MAX_MINUTES="${MAX_MINUTES:-10}"
RCLONE_PIN=v1.76.0

# shellcheck source=lib/local-mucket.sh
source "${ROOT}/scripts/lib/local-mucket.sh"
require_tools cargo jq curl openssl cmp timeout "${RCLONE}"
deadline_init "${MAX_MINUTES}"

STEP="rclone version"
version="$("${RCLONE}" version | head -n 1 | awk '{ print $2 }')"
[[ "${version}" == "${RCLONE_PIN}" ]] || log "warning: rclone ${version}, pinned ${RCLONE_PIN}"

ok() { echo "ok $*"; }

make_work
start_mucket

export RCLONE_CONFIG="${WORK}/rclone.conf"
export RCLONE_CONFIG_M_TYPE=s3
export RCLONE_CONFIG_M_PROVIDER=Other
export RCLONE_CONFIG_M_ENDPOINT="${ENDPOINT}"
export RCLONE_CONFIG_M_ACCESS_KEY_ID="${ACCESS_KEY}"
export RCLONE_CONFIG_M_SECRET_ACCESS_KEY="${SECRET_KEY}"
export RCLONE_CONFIG_M_REGION=us-east-1
export RCLONE_CONFIG_M_FORCE_PATH_STYLE=true
RC=("${RCLONE}" --retries 1 --low-level-retries 1 --contimeout 10s --timeout 60s)

STEP="generate data"
DATA="${WORK}/src"
mkdir -p "${DATA}/dir/sub"
names=("a b.txt" "dir/sub/c.txt" "ünï.txt")
for i in $(seq 1 17); do names+=("f${i}.bin"); done
for i in "${!names[@]}"; do
    head -c $(((i * 3 + 1) * 1024)) /dev/urandom >"${DATA}/${names[i]}"
done
head -c $((12 * 1024 * 1024)) /dev/urandom >"${DATA}/big.bin"
(cd "${DATA}" && find . -type f | sed 's|^\./||' | LC_ALL=C sort) >"${WORK}/local.lst"

# sequence LIST_VERSION
sequence() {
    local lv="$1" b
    b="rc-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
    export RCLONE_CONFIG_M_LIST_VERSION="${lv}"
    run "list v${lv}: mkdir" "${RC[@]}" mkdir "m:${b}"
    ok "list v${lv}: mkdir m:${b}"
    run "list v${lv}: copy" "${RC[@]}" copy "${DATA}" "m:${b}" --s3-upload-cutoff 5Mi --s3-chunk-size 5Mi
    ok "list v${lv}: copy"
    STEP="list v${lv}: multipart ETag"
    [[ "$(boxed curl -fsS -I --aws-sigv4 aws:amz:us-east-1:s3 --user "${ACCESS_KEY}:${SECRET_KEY}" \
        "${ENDPOINT}/${b}/big.bin" | tr -d '\r' | awk 'tolower($1) == "etag:" { print $2 }')" == *'-3"' ]]
    ok "list v${lv}: multipart ETag -3"
    run "list v${lv}: check" "${RC[@]}" check "${DATA}" "m:${b}"
    ok "list v${lv}: check"
    STEP="list v${lv}: lsf"
    boxed "${RC[@]}" lsf -R --files-only "m:${b}" | LC_ALL=C sort >"${WORK}/remote.lst"
    diff "${WORK}/local.lst" "${WORK}/remote.lst"
    ok "list v${lv}: lsf -R equals local listing"
    mv "${DATA}/f17.bin" "${WORK}/f17.bin"
    run "list v${lv}: sync" "${RC[@]}" sync "${DATA}" "m:${b}"
    STEP="list v${lv}: lsf after sync"
    [[ "$(boxed "${RC[@]}" lsf -R --files-only "m:${b}" | wc -l)" == $(($(wc -l <"${WORK}/local.lst") - 1)) ]]
    mv "${WORK}/f17.bin" "${DATA}/f17.bin"
    ok "list v${lv}: sync removed one"
    run "list v${lv}: cat" "${RC[@]}" cat "m:${b}/a b.txt" >"${WORK}/cat.out"
    cmp "${DATA}/a b.txt" "${WORK}/cat.out"
    ok "list v${lv}: cat equals local bytes"
    run "list v${lv}: purge" "${RC[@]}" purge "m:${b}"
    STEP="list v${lv}: lsd"
    if boxed "${RC[@]}" lsd m: | grep -q " ${b}\$"; then exit 1; fi
    ok "list v${lv}: purge, lsd no longer lists ${b}"
}

sequence 2
sequence 1

export RCLONE_CONFIG_M_LIST_VERSION=2
B="rcx-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
sig() { boxed curl -fsS --aws-sigv4 aws:amz:us-east-1:s3 --user "${ACCESS_KEY}:${SECRET_KEY}" "$@"; }

run "extras: mkdir" "${RC[@]}" mkdir "m:${B}"
run "extras: copyto" "${RC[@]}" copyto "${DATA}/a b.txt" "m:${B}/a b.txt"
run "link" "${RC[@]}" link --expire 10m "m:${B}/a b.txt" >"${WORK}/link.url"
STEP="fetch presigned link"
boxed curl -fsS -o "${WORK}/link.out" "$(cat "${WORK}/link.url")"
cmp "${DATA}/a b.txt" "${WORK}/link.out"
ok "presigned link fetched"

V="rcv-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
run "versioning: mkdir" "${RC[@]}" mkdir "m:${V}"
run "backend versioning Enabled" "${RC[@]}" backend versioning "m:${V}" Enabled
STEP="versioning status"
[[ "$(boxed "${RC[@]}" backend versioning "m:${V}" | tr -d '"')" == Enabled ]]
run "backend versioning Suspended" "${RC[@]}" backend versioning "m:${V}" Suspended
STEP="versioning status"
[[ "$(boxed "${RC[@]}" backend versioning "m:${V}" | tr -d '"')" == Suspended ]]
run "versioning: rmdir" "${RC[@]}" rmdir "m:${V}"
ok "versioning toggled Enabled -> Suspended"

STEP="website: put index.html"
printf '<h1>rclone smoke</h1>\n' >"${WORK}/index.html"
run "website: copyto index.html" "${RC[@]}" copyto "${WORK}/index.html" "m:${B}/index.html"
STEP="website: put-bucket-website"
website='<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>'
sig -o /dev/null -X PUT --data-binary "${website}" "${ENDPOINT}/${B}?website"
STEP="website: put-bucket-policy"
policy='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::'"${B}"'/*"}]}'
sig -o /dev/null -X PUT --data-binary "${policy}" "${ENDPOINT}/${B}?policy"
STEP="website: put-bucket-cors"
cors='<CORSConfiguration><CORSRule><AllowedOrigin>http://smoke.test</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>'
sig -o /dev/null -X PUT -H "Content-MD5: $(printf '%s' "${cors}" | openssl dgst -md5 -binary | base64)" \
    --data-binary "${cors}" "${ENDPOINT}/${B}?cors"
STEP="website: GET /"
boxed curl -fsS -H "Host: ${B}.s3-website.localhost" -H 'Origin: http://smoke.test' \
    -D "${WORK}/web.hdr" -o "${WORK}/web.out" "${WEBSITE_ENDPOINT}/"
cmp "${WORK}/index.html" "${WORK}/web.out"
STEP="website: Access-Control-Allow-Origin"
tr -d '\r' <"${WORK}/web.hdr" | grep -qix 'access-control-allow-origin: http://smoke.test'
ok "website index served with CORS header"
STEP="cors: preflight"
boxed curl -fsS -X OPTIONS -H 'Origin: http://smoke.test' -H 'Access-Control-Request-Method: GET' \
    -D "${WORK}/pre.hdr" -o /dev/null "${ENDPOINT}/${B}/index.html"
tr -d '\r' <"${WORK}/pre.hdr" | grep -qix 'access-control-allow-origin: http://smoke.test'
ok "cors preflight allowed"

run "extras: purge" "${RC[@]}" purge "m:${B}"
ok "extras: purge"

STEP="stop mucket"
stop_mucket
echo "PASS: rclone smoke (rclone ${version})"
