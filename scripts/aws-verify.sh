#!/usr/bin/env bash
# Runs the conformance suite against real AWS S3, IAM and STS. OWNER-RUN: agents and CI never
# execute this script (it spends money in an AWS account). Verified by agents with `bash -n` only.
# Runbook (account, permissions, cost, cleanup): docs/aws-verification.md.
#
# Usage:
#   CONFORMANCE_TARGET=aws AWS_REGION=us-east-1 scripts/aws-verify.sh --i-accept-the-cost [ARGS...]
#
# ARGS are passed to every test binary after `--` (the continuation command printed at the end
# uses them for `--exact --skip <case>`).
#
# Environment:
#   CONFORMANCE_TARGET   must be aws
#   AWS_REGION           required; credentials from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY or
#                        AWS_PROFILE (an IAM user's long-term keys, see the runbook)
#   CONFORMANCE_SLOW     1 adds the session-expiry cases (a 15-minute sleep each); run it as a
#                        separate invocation
#   CONFORMANCE_IAM_BOUNDARY  ARN of the mucket-boundary policy attached to every created user
#                        and role (docs/aws-verification.md section 3); required unless
#                        CONFORMANCE_ALLOW_NO_BOUNDARY=1
#   CONFORMANCE_ALLOW_NO_BOUNDARY  1 starts without CONFORMANCE_IAM_BOUNDARY (no pre-flight; under
#                        the runbook policy every user and role creation then fails)
#   CONFORMANCE_WEBSITE_SUFFIX  overrides the website endpoint suffix of the region
#   MAX_MINUTES          time box of the test run (default 30); the test binaries run one at a
#                        time in value order, so the box cuts the least valuable last
#
# The script exports CONFORMANCE_DEADLINE (unix seconds: the end of the box minus
# CLEANUP_MARGIN): past it every AWS wait of the harness panics, so a test unwinds and deletes
# what it created before `timeout` kills its binary. A binary is not started when less than its
# minimum (min_seconds) is left; its cases are listed as not run.
#
# Output: dist/aws-verify/<UTC>.log (full cargo output, with the captured output of passing
# tests), then the passed, failed and not-run cases, the cases to review by hand (their test
# mentions is_aws or expire_session, so a pass may be an early return), the command that
# continues with what did not pass, an aws_sweep dry run with --min-age 0s listing what the run
# leaked, the count of AWS-FLAKE: lines (a test retried an AWS transient) and every AWS-PROBE:
# line (an answer a test records without asserting it).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MAX_MINUTES="${MAX_MINUTES:-30}"
ORDER=(objects get_semantics list_v2 list_v1 multipart multipart_checksums copy checksums
    conditional_writes tagging versioning list_versions delete_objects attributes storage_class
    buckets auth)

# Seconds between CONFORMANCE_DEADLINE and the end of the box, for Drop cleanup to run; the same
# as BOX_MARGIN in conformance/src/lib.rs, which caps Drop's wait at the end of the box.
CLEANUP_MARGIN=90

die() { echo "aws-verify: $*" >&2; exit 2; }

# The least time a binary needs to be worth starting: its longest single wait plus cleanup.
min_seconds() {
    case "$1" in
        website) echo 400 ;;
        *) echo 60 ;;
    esac
}

[[ "${1:-}" == "--i-accept-the-cost" ]] || die "refusing to start: the first argument must be --i-accept-the-cost (this run is billed to your AWS account)"
shift
[[ "${CONFORMANCE_TARGET:-}" == "aws" ]] || die "refusing to start: CONFORMANCE_TARGET must be aws"
[[ -n "${AWS_REGION:-}" ]] || die "refusing to start: AWS_REGION must be set"
for tool in aws cargo timeout tee; do
    command -v "${tool}" >/dev/null || die "${tool} not found in PATH"
done
export CONFORMANCE_TARGET AWS_REGION

cd "${ROOT}"
account="$(aws sts get-caller-identity --query Account --output text)"
echo "account ${account} region ${AWS_REGION}"

if [[ -z "${CONFORMANCE_IAM_BOUNDARY:-}" ]]; then
    [[ "${CONFORMANCE_ALLOW_NO_BOUNDARY:-}" == "1" ]] \
        || die "refusing to start: CONFORMANCE_IAM_BOUNDARY is unset (set CONFORMANCE_ALLOW_NO_BOUNDARY=1 to run without it)"
    echo "aws-verify: WARNING: CONFORMANCE_IAM_BOUNDARY is unset; under the runbook policy every user and role creation fails with AccessDenied" >&2
else
    # The runbook policy names users/mucket-u-* and role/mucket-r-*, whose `*` also matches a
    # path, so principals are matched by ARN; the suite never creates a pathed principal.
    pathed="$(aws iam list-users --query "Users[?starts_with(Path, '/mucket-')].Arn" --output text)" \
        || die "pre-flight: cannot list users"
    [[ -z "${pathed}" ]] || die "refusing to start: users under the path /mucket- exist: ${pathed}; delete them first"
    pathed="$(aws iam list-roles --query "Roles[?starts_with(Path, '/mucket-')].Arn" --output text)" \
        || die "pre-flight: cannot list roles"
    [[ -z "${pathed}" ]] || die "refusing to start: roles under the path /mucket- exist: ${pathed}; delete them first"
    users="$(aws iam list-users --query "Users[?contains(Arn, ':user/mucket-u-')].UserName" --output text)" \
        || die "pre-flight: cannot list users"
    for user in ${users}; do
        boundary="$(aws iam get-user --user-name "${user}" --query User.PermissionsBoundary.PermissionsBoundaryArn --output text)" \
            || die "pre-flight: cannot read user ${user}"
        [[ "${boundary}" == "${CONFORMANCE_IAM_BOUNDARY}" ]] \
            || die "refusing to start: ${user} has boundary ${boundary}, not ${CONFORMANCE_IAM_BOUNDARY}; delete it first (the runner can mint keys for it)"
    done
    roles="$(aws iam list-roles --query "Roles[?contains(Arn, ':role/mucket-r-')].RoleName" --output text)" \
        || die "pre-flight: cannot list roles"
    for role in ${roles}; do
        boundary="$(aws iam get-role --role-name "${role}" --query Role.PermissionsBoundary.PermissionsBoundaryArn --output text)" \
            || die "pre-flight: cannot read role ${role}"
        [[ "${boundary}" == "${CONFORMANCE_IAM_BOUNDARY}" ]] \
            || die "refusing to start: ${role} has boundary ${boundary}, not ${CONFORMANCE_IAM_BOUNDARY}; delete it first (the runner can assume it)"
    done
fi

binaries=("${ORDER[@]}")
for file in conformance/tests/*.rs; do
    name="$(basename "${file}" .rs)"
    [[ " ${ORDER[*]} " == *" ${name} "* ]] || binaries+=("${name}")
done
for name in "${ORDER[@]}"; do
    [[ -f "conformance/tests/${name}.rs" ]] || die "conformance/tests/${name}.rs does not exist"
done
tests=()
for name in "${binaries[@]}"; do tests+=(--test "${name}"); done

mkdir -p dist/aws-verify
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
LOG="dist/aws-verify/${stamp}.log"
echo "log ${LOG}"

echo "building the test binaries (outside the time box)"
cargo test -p conformance --no-run "${tests[@]}" >>"${LOG}" 2>&1 \
    || die "building the test binaries failed; the compiler output is in ${LOG}"

deadline=$(($(date +%s) + MAX_MINUTES * 60))
export CONFORMANCE_DEADLINE=$((deadline - CLEANUP_MARGIN))
incomplete=""
skipped_binaries=""
for name in "${binaries[@]}"; do
    left=$((deadline - $(date +%s)))
    if ((left <= 0)); then
        incomplete="${name}"
        break
    fi
    if ((left < $(min_seconds "${name}"))); then
        echo "=== ${name} skipped (${left} s left, needs $(min_seconds "${name}") s)" | tee -a "${LOG}"
        skipped_binaries+="${name}"$'\n'
        continue
    fi
    echo "=== ${name} (${left} s left)" | tee -a "${LOG}"
    status=0
    timeout "${left}" cargo test -p conformance --no-fail-fast --test "${name}" -- --show-output --test-threads 4 "$@" \
        2>&1 | tee -a "${LOG}" || status=$?
    if ((status == 124)); then
        incomplete="${name}"
        break
    fi
done

cases="$(sed -n 's/^\[\([a-z0-9_]*\)\]$/\1/p' conformance/cases.toml | sort -u)"
passed="$(sed -n 's/^test \([a-z0-9_]*\) \.\.\. ok$/\1/p' "${LOG}" | sort -u | comm -12 - <(echo "${cases}"))"
# A test that panicked with "AWS run deadline reached" (in a wait, at its start or before a
# creation) did not run to the end: it is listed as not run, not as failed.
deadline_hit="$(awk '
    /^---- [a-z0-9_]+ stdout ----$/ { name = $2 }
    /AWS run deadline reached/ && name != "" { print name }
' "${LOG}" | sort -u | comm -12 - <(echo "${cases}"))"
failed="$(sed -n 's/^test \([a-z0-9_]*\) \.\.\. FAILED$/\1/p' "${LOG}" | sort -u | comm -12 - <(echo "${cases}") | comm -23 - <(echo "${deadline_hit}"))"
not_run="$(comm -23 <(echo "${cases}") <(printf '%s\n%s\n%s\n' "${passed}" "${failed}" "${deadline_hit}" | sort -u) | sed '/^$/d')"
# A case is a review candidate when its function, or a helper of the same file it calls
# (transitively), mentions is_aws or expire_session: such a pass may be an early return on AWS.
review="$(awk '
    FNR == 1 { f = "" }
    /^(async )?fn [a-z0-9_]+/ {
        match($0, /fn [a-z0-9_]+/)
        f = FILENAME ":" substr($0, RSTART + 3, RLENGTH - 3)
        fns[f] = 1
    }
    f != "" { body[f] = body[f] " " $0 }
    /is_aws|expire_session/ && f != "" { flagged[f] = 1 }
    END {
        do {
            changed = 0
            for (g in flagged) {
                split(g, part, ":")
                for (h in fns) {
                    if (h in flagged) continue
                    split(h, other, ":")
                    if (other[1] == part[1] && body[h] ~ ("[^a-z0-9_]" part[2] "\\(")) {
                        flagged[h] = 1
                        changed = 1
                    }
                }
            }
        } while (changed)
        for (g in flagged) { split(g, part, ":"); print part[2] }
    }
' conformance/tests/*.rs | sort -u | comm -12 - <(echo "${cases}"))"

count() { sed '/^$/d' <<<"$1" | wc -l | tr -d ' '; }
section() {
    echo
    echo "## $1 ($(count "$2"))"
    [[ -z "$2" ]] || sed 's/^/  /' <<<"$2"
}
section "passed" "${passed}"
section "failed" "${failed}"
section "not run" "${not_run}"
section "not run (AWS run deadline reached)" "${deadline_hit}"
section "binaries not started (less than their minimum time was left)" "${skipped_binaries}"
section "review by hand before marking verified (the test or a helper it calls mentions is_aws or expire_session)" "${review}"

# The skip list carries the cases this invocation was told to skip (earlier runs' passes) plus
# this run's passes, so each continuation run skips everything that has passed so far.
skipped=""
prev=""
for arg in "$@"; do
    [[ "${prev}" != "--skip" ]] || skipped+="${arg}"$'\n'
    prev="${arg}"
done
skip_file="dist/aws-verify/${stamp}.skip"
printf '%s\n%s\n' "${skipped}" "${passed}" | sed '/^$/d' | sort -u | sed 's/^/--skip /' | tr '\n' ' ' >"${skip_file}"
echo "continue with what did not pass:"
echo "  CONFORMANCE_TARGET=aws AWS_REGION=${AWS_REGION} scripts/aws-verify.sh --i-accept-the-cost --exact \$(cat ${skip_file})"

echo
echo "aws_sweep dry run (--min-age 0s: the run is over, so whatever is listed leaked):"
cargo run --quiet -p conformance --example aws_sweep -- --min-age 0s || echo "aws_sweep failed (exit $?)"

echo
echo "AWS-FLAKE lines (a test retried an AWS transient; grep ${LOG} for them): $(grep -c 'AWS-FLAKE:' "${LOG}" || true)"
echo
echo "AWS-PROBE lines (answers recorded without an assertion):"
grep 'AWS-PROBE:' "${LOG}" | sort -u || echo "  none"

echo
if [[ -n "${incomplete}" ]]; then
    echo "INCOMPLETE: the ${MAX_MINUTES}-minute box ended in ${incomplete}"
fi
if [[ -n "${skipped_binaries}" ]]; then
    echo "INCOMPLETE: binaries not started for lack of time: $(sed '/^$/d' <<<"${skipped_binaries}" | tr '\n' ' ')"
fi
if [[ -n "${deadline_hit}" ]]; then
    echo "INCOMPLETE: $(count "${deadline_hit}") tests stopped at the AWS run deadline"
fi
[[ -z "${failed}" && -z "${incomplete}" && -z "${skipped_binaries}" && -z "${deadline_hit}" ]]
