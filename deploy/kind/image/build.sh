#!/usr/bin/env bash
# Builds the SprigDB image deploy/kind/smoke.sh installs.
#
#   deploy/kind/image/build.sh <tag> [bin dir]
#
# bin dir holds sprigdb and sprigctl already built (a release build:
# `cargo build --release --locked -p sprigdb -p sprigctl`). Without it this
# script runs that build here first, into $CARGO_TARGET_DIR (default
# target/), and packs target/release.
#
# Environment: RUNTIME_IMAGE, the base image (debian:trixie-slim; its glibc
# must be at least the one the binaries were built against).
set -euo pipefail
tag=${1:?usage: build.sh <tag> [bin dir]}
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$here/../../.." && pwd)
bin=${2:-}
if [[ -z $bin ]]; then
    echo "build.sh: cargo build --release (sprigdb, sprigctl)"
    (cd "$repo" && cargo build --release --locked -p sprigdb -p sprigctl)
    bin=${CARGO_TARGET_DIR:-$repo/target}/release
fi
for b in sprigdb sprigctl; do
    [[ -x $bin/$b ]] || { echo "build.sh: no $bin/$b" >&2; exit 2; }
done
ctx=$(mktemp -d "${TMPDIR:-/tmp}/sprig-kind-image.XXXXXX")
trap 'rm -rf "$ctx"' EXIT
install -m 0755 "$bin/sprigdb" "$bin/sprigctl" "$ctx/"
version=$(sed -n 's/^version = "\(.*\)"/\1/p' "$repo/Cargo.toml" | head -1)
echo "build.sh: packing $tag"
docker build -q -f "$here/Dockerfile" ${RUNTIME_IMAGE:+--build-arg RUNTIME_IMAGE="$RUNTIME_IMAGE"} \
    --build-arg SPRIGDB_VERSION="${version:-dev}" -t "$tag" "$ctx"
docker image inspect -f '{{.Id}} {{.Size}}' "$tag"
