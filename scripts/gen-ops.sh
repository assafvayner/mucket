#!/usr/bin/env bash
# Regenerates crates/bucketd-s3/s3s-ops.txt from the s3s S3 trait.
set -euo pipefail

S3S_VERSION="0.17.0"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
out="$repo_root/crates/bucketd-s3/s3s-ops.txt"
cargo_home="${CARGO_HOME:-$HOME/.cargo}"

trait_file="$(find "$cargo_home/registry/src" -path "*/s3s-$S3S_VERSION/src/s3_trait.rs" -print 2>/dev/null | sort | head -n 1)"
if [[ -z "$trait_file" ]]; then
    echo "s3s-$S3S_VERSION not found under $cargo_home/registry/src; run 'cargo fetch' first" >&2
    exit 1
fi

grep -oE 'async fn [a-z0-9_]+' "$trait_file" \
    | sed -E 's/^async fn //' \
    | awk -F_ '{ out = ""; for (i = 1; i <= NF; i++) out = out toupper(substr($i, 1, 1)) substr($i, 2); print out }' \
    | LC_ALL=C sort -u > "$out"

echo "wrote $(wc -l < "$out") operations to $out"
