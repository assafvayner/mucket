#!/usr/bin/env bash
# Saves a local Mucket image to a tarball that `docker load -i` can import.
set -euo pipefail

TAG="${1:-mucket:dev}"
OUT="${2:-dist/mucket-image.tar}"

mkdir -p "$(dirname "${OUT}")"
docker save --output "${OUT}" "${TAG}"
echo "saved ${TAG} to ${OUT} ($(wc -c <"${OUT}" | tr -d ' ') bytes)"
