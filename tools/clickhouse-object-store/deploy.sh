#!/usr/bin/env bash
# Build the ClickHouse object-store Pyroscope image for multiple architectures
# and push it to the registry.
#
# Usage:
#   tools/clickhouse-object-store/deploy.sh <tag>
#   tools/clickhouse-object-store/deploy.sh v2.2.3-beta8
#
# Environment:
#   IMAGE      image repository        (default: myyrakle/pyroscope-plus)
#   PLATFORMS  target platforms        (default: linux/amd64,linux/arm64)
#   BUILDER    buildx builder name     (default: pyroscope-plus-builder)
#   LATEST=1   also tag and push :latest
set -euo pipefail

IMAGE="${IMAGE:-myyrakle/pyroscope-plus}"
PLATFORMS="${PLATFORMS:-linux/amd64,linux/arm64}"
BUILDER="${BUILDER:-pyroscope-plus-builder}"

if [[ $# -ne 1 || -z "$1" ]]; then
	echo "usage: $0 <tag>   (e.g. $0 v2.2.3-beta8)" >&2
	exit 2
fi
TAG="$1"

ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$ROOT"

if [[ -n "$(git status --porcelain)" ]]; then
	echo "warning: working tree has uncommitted changes; they will be baked into the image" >&2
fi

# The default docker driver cannot build multi-platform images, so use a
# docker-container builder.
if ! docker buildx inspect "$BUILDER" >/dev/null 2>&1; then
	docker buildx create --name "$BUILDER" --driver docker-container >/dev/null
fi

tags=(--tag "$IMAGE:$TAG")
if [[ "${LATEST:-0}" == 1 ]]; then
	tags+=(--tag "$IMAGE:latest")
fi

echo "building $IMAGE:$TAG for $PLATFORMS ($(git rev-parse --short HEAD))"
docker buildx build \
	--builder "$BUILDER" \
	--platform "$PLATFORMS" \
	--file tools/clickhouse-object-store/Dockerfile.pyroscope \
	--label "org.opencontainers.image.revision=$(git rev-parse HEAD)" \
	"${tags[@]}" \
	--push \
	.

docker buildx imagetools inspect "$IMAGE:$TAG"
