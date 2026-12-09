#!/usr/bin/env bash
# Runs the conformance suite against real AWS S3, IAM and STS. OWNER-RUN: agents and CI never
# execute it against AWS (it spends money in an AWS account). Test locally with offline stubs only.
# Runbook (account, permissions, cost, cleanup): docs/aws-verification.md.
#
# Usage:
#   CONFORMANCE_TARGET=aws AWS_REGION=us-east-1 scripts/aws-verify.sh --i-accept-the-cost [ARGS...]
#
# ARGS are passed to every test binary after `--`. Output must stay plain pretty with capture.
# The continuation command is only printed for full runs and exact `--skip <case>` runs.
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
#   MAX_MINUTES          time box of the test run (default 30). Two lanes run from its start:
#                        the main lane runs the binaries one at a time in value order
#                        (authorization_matrix last), so the box cuts the least valuable last;
#                        lane B runs the S3-wait-bound binaries (LANE_B: few IAM principals, long
#                        waits for replaced bucket configurations) next to it, one at a time
#
# The script exports CONFORMANCE_DEADLINE (unix seconds: the end of the box minus
# CLEANUP_MARGIN): past it every AWS wait of the harness panics, so a test unwinds and deletes
# what it created before `timeout` kills its binary. A binary is not started when less than its
# minimum (min_seconds: CLEANUP_MARGIN plus its own need) is left; its cases are listed as not
# run.
#
# Output: dist/aws-verify/<UTC>.log (the build output, then each binary's full cargo output, with
# the captured output of passing tests, in lane order; each binary also has <UTC>.<name>.log), then the passed, failed and not-run cases, the cases to review by hand (their test
# mentions is_aws or expire_session, so a pass may be an early return), the command that
# continues with what did not pass, an aws_sweep dry run with --min-age 0s listing what the run
# leaked, the count of AWS-FLAKE: lines (a test retried an AWS transient) and every AWS-PROBE:
# line (an answer a test records without asserting it).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MAX_MINUTES="${MAX_MINUTES:-30}"
# The main lane: the fast binaries, then the rest by value; any binary listed nowhere runs before
# authorization_matrix, which is last (one case, about 630 s).
ORDER=(objects get_semantics list_v2 list_v1 multipart multipart_checksums copy checksums
    conditional_writes tagging versioning list_versions delete_objects attributes storage_class
    buckets auth sts iam stubs expected_owner body_caps bucket_policy public_access_block
    redirect_location op_table coverage anonymous acl_writes post_object authz)
LAST=authorization_matrix
# Lane B: bound by S3's wait for a replaced bucket subresource (about 200 s each), creating few
# IAM principals, so they run next to the main lane without adding IAM throttling.
LANE_B=(website cors encryption website_config)

# Seconds between CONFORMANCE_DEADLINE and the end of the box, for Drop cleanup to run; the same
# as BOX_MARGIN in conformance/src/lib.rs, which caps Drop's wait at the end of the box.
CLEANUP_MARGIN=90

die() { echo "aws-verify: $*" >&2; exit 2; }

# The least time a binary needs to be worth starting: CLEANUP_MARGIN (the tests stop at
# CONFORMANCE_DEADLINE, that much before the box ends) plus its own longest wait.
min_seconds() {
    case "$1" in
        website) echo $((CLEANUP_MARGIN + 400)) ;;
        *) echo $((CLEANUP_MARGIN + 60)) ;;
    esac
}

# Test threads per binary: authz's tests mostly wait for IAM propagation, and its IAM calls go
# through the SDK's throttling retry or THROTTLE_RETRIES.
threads() {
    case "$1" in
        authz) echo 8 ;;
        *) echo 4 ;;
    esac
}

[[ "${1:-}" == "--i-accept-the-cost" ]] || die "refusing to start: the first argument must be --i-accept-the-cost (this run is billed to your AWS account)"
shift
ARGS=("$@")
# Only exact exclusions can be round-tripped by the generated --exact --skip list.
continuable=1
exact=0
prior_skips=""
format_seen=0
while (($#)); do
    case "$1" in
        --exact) exact=1 ;;
        --skip|--skip=*)
            if [[ "$1" == --skip ]]; then
                shift
                (($#)) || die "--skip requires a filter"
                skip="$1"
            else
                skip="${1#--skip=}"
            fi
            if [[ "${skip}" =~ ^[a-zA-Z0-9_:]+$ ]]; then
                prior_skips+="${skip}"$'\n'
            else
                continuable=0
            fi
            ;;
        --format|--format=*|--color|--color=*)
            option="${1%%=*}"
            if [[ "$1" == *=* ]]; then
                value="${1#*=}"
            else
                shift
                (($#)) || die "${option} requires a value"
                value="$1"
            fi
            case "${option}=${value}" in
                --format=pretty)
                    ((format_seen == 0)) || die "--format may only be specified once"
                    format_seen=1
                    ;;
                --color=auto|--color=never) ;;
                *) die "${option} ${value} is incompatible with the verifier's plain pretty output" ;;
            esac
            ;;
        --quiet|--quiet=*|--report-time|--report-time=*|--no-capture|--no-capture=*|--nocapture|--nocapture=*|-[!-]*q*|-q*)
            die "$1 is incompatible with the verifier's plain pretty output"
            ;;
        --logfile|--shuffle-seed|--test-threads|-Z)
            continuable=0
            option="$1"
            shift
            (($#)) || die "${option} requires a value"
            ;;
        --logfile=*|--shuffle-seed=*|--test-threads=*|-Z*) continuable=0 ;;
        --) continuable=0; break ;;
        *) continuable=0 ;;
    esac
    shift
done
if [[ -n "${prior_skips}" && "${exact}" == 0 ]]; then continuable=0; fi
[[ "${RUST_TEST_NOCAPTURE-0}" == 0 ]] || die "RUST_TEST_NOCAPTURE is incompatible with captured test output"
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

main_lane=("${ORDER[@]}")
for file in conformance/tests/*.rs; do
    name="$(basename "${file}" .rs)"
    [[ " ${ORDER[*]} ${LAST} ${LANE_B[*]} " == *" ${name} "* ]] || main_lane+=("${name}")
done
main_lane+=("${LAST}")
for name in "${ORDER[@]}" "${LAST}" "${LANE_B[@]}"; do
    [[ -f "conformance/tests/${name}.rs" ]] || die "conformance/tests/${name}.rs does not exist"
done
binaries=("${main_lane[@]}" "${LANE_B[@]}")
tests=()
for name in "${binaries[@]}"; do tests+=(--test "${name}"); done

mkdir -p dist/aws-verify
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
LOG="dist/aws-verify/${stamp}.log"
echo "log ${LOG}"

echo "building the test binaries (outside the time box)"
cargo test -p conformance --no-run "${tests[@]}" >>"${LOG}" 2>&1 \
    || die "building the test binaries failed; the compiler output is in ${LOG}"

# Runs the binaries of one lane in order, each into ${LOG%.log}.<name>.log (the main lane also
# to the terminal; lane B prints only its start and end lines). Records each command's exit status
# and any time-box skips in ${LOG%.log}.<lane>.state.
run_lane() {
    local lane="$1" name left status binlog
    local -a pipeline_status
    shift
    local state="${LOG%.log}.${lane}.state"
    : >"${state}"
    for name in "$@"; do
        binlog="${LOG%.log}.${name}.log"
        left=$((deadline - $(date +%s)))
        if ((left <= 0)); then
            echo "incomplete ${name}" >>"${state}"
            break
        fi
        if ((left < $(min_seconds "${name}"))); then
            echo "=== ${name} skipped ($(date -u +%H:%M:%SZ), lane ${lane}, ${left} s left, needs $(min_seconds "${name}") s)" \
                | tee "${binlog}"
            echo "skipped ${name}" >>"${state}"
            continue
        fi
        echo "=== ${name} ($(date -u +%H:%M:%SZ), lane ${lane}, ${left} s left)" | tee "${binlog}"
        status=0
        if [[ "${lane}" == "main" ]]; then
            timeout "${left}" cargo test -p conformance --no-fail-fast --test "${name}" -- \
                --show-output --test-threads "$(threads "${name}")" ${ARGS[@]+"${ARGS[@]}"} \
                2>&1 | tee -a "${binlog}" || {
                pipeline_status=("${PIPESTATUS[@]}")
                status=${pipeline_status[0]}
                if ((pipeline_status[1] != 0)); then
                    echo "logging ${name} (tee exit ${pipeline_status[1]})" >>"${state}"
                fi
            }
        else
            timeout "${left}" cargo test -p conformance --no-fail-fast --test "${name}" -- \
                --show-output --test-threads "$(threads "${name}")" ${ARGS[@]+"${ARGS[@]}"} \
                >>"${binlog}" 2>&1 || status=$?
            echo "=== ${name} ended ($(date -u +%H:%M:%SZ), lane ${lane}, exit ${status}): $(grep '^test result' "${binlog}" | tail -1 || true)"
        fi
        echo "exit ${name} ${status}" >>"${state}"
        if ((status == 124)); then
            echo "incomplete ${name}" >>"${state}"
            break
        fi
    done
}

deadline=$(($(date +%s) + MAX_MINUTES * 60))
export CONFORMANCE_DEADLINE=$((deadline - CLEANUP_MARGIN))
run_lane B "${LANE_B[@]}" &
lane_b=$!
# Lane B is never killed: killing it would kill its test binaries mid-test, with no unwind and so
# no Drop cleanup. It is bounded by its own `timeout` and CONFORMANCE_DEADLINE; if the main lane
# exits early (an error), the script waits for lane B before it exits.
trap 'wait "${lane_b}" 2>/dev/null || true' EXIT
run_lane main "${main_lane[@]}"
lane_b_status=0
wait "${lane_b}" || lane_b_status=$?
trap - EXIT
# A lane B that died before recording its end (set -e) leaves its unstarted binaries unaccounted
# for: count it as incomplete, so the run ends nonzero.
if ((lane_b_status != 0)); then
    echo "died lane B exited ${lane_b_status} before it finished" >>"${LOG%.log}.B.state"
fi
for name in "${binaries[@]}"; do
    binlog="${LOG%.log}.${name}.log"
    [[ ! -f "${binlog}" ]] || cat "${binlog}" >>"${LOG}"
done
incomplete="$(sed -n 's/^incomplete //p' "${LOG%.log}.main.state" "${LOG%.log}.B.state")"
skipped_binaries="$(sed -n 's/^skipped //p' "${LOG%.log}.main.state" "${LOG%.log}.B.state")"
lane_died="$(sed -n 's/^died //p' "${LOG%.log}.B.state")"
logging_errors="$(sed -n 's/^logging //p' "${LOG%.log}.main.state")"

runner_errors=""
filtered=""
executed=0
trusted_logs=()
declare -A rejected_logs=()
while read -r kind name status; do
    if [[ "${kind}" == logging ]]; then
        rejected_logs["${name}"]=1
    fi
    [[ "${kind}" == exit ]] || continue
    if [[ "${status}" == 124 || -n "${rejected_logs[${name}]:-}" ]]; then
        continue
    fi
    binlog="${LOG%.log}.${name}.log"
    # Cargo's exit alone does not prove libtest ran. Match its summary to the result lines,
    # including names outside the case registry. List-only and runner failures have no summary.
    if summary="$(awk -v status="${status}" '
        /^test [^ ]+ \.\.\. ok$/ { passed++ }
        /^test [^ ]+ \.\.\. FAILED$/ { failed++ }
        /^test [^ ]+ \.\.\. ignored(,.*)?$/ { ignored++ }
        /^test result: (ok|FAILED)\. [0-9]+ passed; [0-9]+ failed; [0-9]+ ignored; 0 measured; [0-9]+ filtered out/ {
            summaries++
            valid = ((status == 0 && $3 == "ok." && $6 == 0) ||
                     (status == 101 && $3 == "FAILED." && $6 > 0))
            n_passed = $4
            n_failed = $6
            n_ignored = $8
            filtered = $12
        }
        END {
            if (summaries != 1 || !valid || n_passed != passed + 0 ||
                n_failed != failed + 0 || n_ignored != ignored + 0) exit 1
            print passed + failed, filtered
        }
    ' "${binlog}")"; then
        trusted_logs+=("${binlog}")
        read -r ran n_filtered <<<"${summary}"
        executed=$((executed + ran))
        if ((n_filtered > 0)); then
            filtered+="${name}: ${n_filtered}"$'\n'
        fi
    else
        runner_errors+="${name} (exit ${status})"$'\n'
    fi
done < <(cat "${LOG%.log}.main.state" "${LOG%.log}.B.state")
filtered="${filtered%$'\n'}"
runner_errors="${runner_errors%$'\n'}"

# The combined log is diagnostic only. Summarize only binaries with validated output.
cases="$(sed -n 's/^\[\([a-z0-9_]*\)\]$/\1/p' conformance/cases.toml | sort -u)"
passed="$(sed -n 's/^test \([a-z0-9_]*\) \.\.\. ok$/\1/p' "${trusted_logs[@]}" </dev/null | sort -u | comm -12 - <(echo "${cases}"))"
# A deadline panic means the test did not run to the end, even if libtest reported FAILED.
all_failed="$(sed -n 's/^test \([^ ]*\) \.\.\. FAILED$/\1/p' "${trusted_logs[@]}" </dev/null | sort -u)"
all_deadline_hit="$(awk '
    FNR == 1 || /^test result:/ { name = "" }
    /^---- [^ ]+ stdout ----$/ { name = $2 }
    /AWS run deadline reached/ && name != "" { print name }
' "${trusted_logs[@]}" </dev/null | sort -u | comm -12 - <(echo "${all_failed}"))"
deadline_hit="$(comm -12 <(echo "${all_deadline_hit}") <(echo "${cases}") | sed '/^$/d')"
actual_failed="$(comm -23 <(echo "${all_failed}") <(echo "${all_deadline_hit}"))"
failed="$(comm -12 <(echo "${actual_failed}") <(echo "${cases}"))"
untracked_failed="$(comm -23 <(echo "${actual_failed}") <(echo "${cases}") | sed '/^$/d')"
not_run="$(comm -23 <(echo "${cases}") <(printf '%s\n%s\n%s\n' "${passed}" "${failed}" "${deadline_hit}" | sort -u) | sed '/^$/d')"
missing=""
if ((continuable)) && [[ -z "${prior_skips}" ]]; then
    # The registry's op-table case represents two Mucket-only test functions, not a libtest name.
    missing="$(sed '/^operation_table_matches_the_server$/d' <<<"${not_run}")"
fi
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
section "failed outside conformance/cases.toml" "${untracked_failed}"
section "not run" "${not_run}"
section "not run (AWS run deadline reached)" "${all_deadline_hit}"
section "filtered out by libtest (counts by binary, not failures)" "${filtered}"
section "runner errors" "${runner_errors}"
section "logging errors" "${logging_errors}"
section "binaries not started (less than their minimum time was left)" "${skipped_binaries}"
section "review by hand before marking verified (the test or a helper it calls mentions is_aws or expire_session)" "${review}"

# The skip list carries the cases this invocation was told to skip (earlier runs' passes) plus
# this run's passes, so each continuation run skips everything that has passed so far.
if ((continuable)); then
    skip_file="dist/aws-verify/${stamp}.skip"
    printf '%s\n%s\n' "${prior_skips}" "${passed}" | sed '/^$/d' | sort -u | sed 's/^/--skip /' | tr '\n' ' ' >"${skip_file}"
    echo "continue with what did not pass:"
    printf '  CONFORMANCE_TARGET=aws AWS_REGION=%q scripts/aws-verify.sh --i-accept-the-cost --exact $(cat %s)\n' "${AWS_REGION}" "${skip_file}"
fi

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
    echo "INCOMPLETE: the ${MAX_MINUTES}-minute box ended in $(tr '\n' ' ' <<<"${incomplete}")"
fi
if [[ -n "${lane_died}" ]]; then
    echo "INCOMPLETE: ${lane_died}"
fi
if [[ -n "${skipped_binaries}" ]]; then
    echo "INCOMPLETE: binaries not started for lack of time: $(sed '/^$/d' <<<"${skipped_binaries}" | tr '\n' ' ')"
fi
if [[ -n "${all_deadline_hit}" ]]; then
    echo "INCOMPLETE: $(count "${all_deadline_hit}") tests stopped at the AWS run deadline"
fi
if [[ -n "${runner_errors}" || -n "${logging_errors}" ]]; then
    echo "INCOMPLETE: runner or logging errors (see sections above)"
fi
if [[ -n "${missing}" ]]; then
    echo "INCOMPLETE: $(count "${missing}") registered cases did not run without a test filter"
fi
if ((executed == 0)); then
    echo "INCOMPLETE: no tests ran"
    exit 1
fi
[[ -z "${failed}${untracked_failed}${incomplete}${skipped_binaries}${all_deadline_hit}${lane_died}${runner_errors}${logging_errors}${missing}" ]]
