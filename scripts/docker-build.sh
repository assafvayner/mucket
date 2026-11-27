#!/usr/bin/env bash
# Builds the Mucket image for the host platform and loads it into the local daemon.
# TAG may be a full reference (e.g. ghcr.io/OWNER/mucket:1.0); publishing it later is one
# added `docker push "$TAG"`.
set -euo pipefail

command -v docker >/dev/null || { echo "docker not found in PATH" >&2; exit 1; }

TAG="${1:-mucket:dev}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

case "$(uname -m)" in
    x86_64 | amd64) PLATFORM=linux/amd64 ;;
    aarch64 | arm64) PLATFORM=linux/arm64 ;;
    *) echo "unsupported host architecture: $(uname -m)" >&2; exit 1 ;;
esac

echo "building ${TAG} for ${PLATFORM}"
docker buildx build --platform "${PLATFORM}" --load --tag "${TAG}" "${ROOT}"

echo "loaded ${TAG} ($(docker image inspect --format '{{.Size}}' "${TAG}") bytes)"
