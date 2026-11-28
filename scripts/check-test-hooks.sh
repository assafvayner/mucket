#!/usr/bin/env bash
# Fails when mucket-store's `test-hooks` feature (Store::set_session_expiry) reaches the mucket
# binary or a default `cargo build` at the workspace root. Only test crates may enable it.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
status=0
for selection in "-p mucket" "default members"; do
    args=()
    [[ "$selection" == "-p mucket" ]] && args=(-p mucket)
    tree="$(cargo tree --locked "${args[@]}" -e features,no-dev -i mucket-store)"
    if grep -q test-hooks <<<"$tree"; then
        echo "mucket-store/test-hooks is enabled for ${selection}" >&2
        status=1
    fi
done
exit "$status"
