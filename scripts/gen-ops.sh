#!/usr/bin/env bash
# Regenerates crates/mucket-s3/s3s-ops.txt from the vendored S3 trait. --check only checks drift.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
out="$repo_root/crates/mucket-s3/s3s-ops.txt"
trait_file="$repo_root/vendor/s3s/src/s3_trait.rs"

ops="$(grep -oE 'async fn [a-z0-9_]+' "$trait_file" \
    | sed -E 's/^async fn //' \
    | awk -F_ '{ out = ""; for (i = 1; i <= NF; i++) out = out toupper(substr($i, 1, 1)) substr($i, 2); print out }' \
    | LC_ALL=C sort -u)"

if [[ "$#" == 1 && "$1" == --check ]]; then
    diff -u "$out" - <<< "$ops"
elif [[ "$#" == 0 ]]; then
    printf '%s\n' "$ops" > "$out"
    echo "wrote $(wc -l < "$out") operations to $out"
else
    echo "usage: $0 [--check]" >&2
    exit 2
fi
