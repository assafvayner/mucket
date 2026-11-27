#!/usr/bin/env bash
# Saves a local Mucket image to a tarball that `docker load -i` can import.
set -euo pipefail

command -v docker >/dev/null || { echo "docker not found in PATH" >&2; exit 1; }

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TAG="${1:-mucket:dev}"
OUT="${2:-${ROOT}/dist/mucket-image.tar}"

mkdir -p "$(dirname "${OUT}")"
docker save --output "${OUT}" "${TAG}"
echo "saved ${TAG} to ${OUT} ($(wc -c <"${OUT}" | tr -d ' ') bytes)"
