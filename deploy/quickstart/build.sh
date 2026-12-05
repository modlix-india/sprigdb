#!/usr/bin/env bash
# Builds the single-node quick-start release: a tarball
# sprigdb-<version>-linux-<arch>.tar.gz and the image sprigdb:<version>-quickstart
# (also tagged sprigdb:quickstart), holding the same files. Run it from the
# repository root on a Linux machine with Docker:
#
#   deploy/quickstart/build.sh [--version V] [--out DIR] [--bin DIR] [--no-image]
#
#   --version V  the version in the names (default: the workspace version)
#   --out DIR    where the tarball, its unpacked folder and the build cache go
#                (default target/quickstart)
#   --bin DIR    use sprigdb and sprigctl already built in DIR instead of building
#   --no-image   only the tarball
#
# Without --bin, sprigdb and sprigctl are built in release mode inside
# rust:<toolchain>-slim-bookworm, so they need glibc 2.36 or newer (Debian 12,
# Ubuntu 23.04 and later). Studio is embedded when studio/dist exists. etcd and
# etcdctl are copied out of the etcd image the live stack uses
# (quay.io/coreos/etcd, Apache-2.0).
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$ROOT"
VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
OUT=$ROOT/target/quickstart BIN= IMAGE=1
ETCD_IMAGE=${ETCD_IMAGE:-quay.io/coreos/etcd:v3.6.5}
TOOLCHAIN=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)
while (($#)); do
    case $1 in
    --version) VERSION=$2; shift 2 ;;
    --out) OUT=$2; shift 2 ;;
    --bin) BIN=$2; shift 2 ;;
    --no-image) IMAGE=; shift ;;
    *) echo "build.sh: unknown argument $1" >&2; exit 2 ;;
    esac
done
case $(uname -m) in x86_64) ARCH=amd64 ;; aarch64 | arm64) ARCH=arm64 ;; *) ARCH=$(uname -m) ;; esac
NAME=sprigdb-$VERSION-linux-$ARCH
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)

if [[ -z $BIN ]]; then
    # The builder image: the Rust image plus protoc and libclang.
    BUILDER=sprigdb-build:$TOOLCHAIN-bookworm
    docker image inspect "$BUILDER" >/dev/null 2>&1 || docker build -t "$BUILDER" - <<DOCKERFILE
FROM rust:$TOOLCHAIN-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler libprotobuf-dev clang libclang-dev make pkg-config \
 && rm -rf /var/lib/apt/lists/*
DOCKERFILE
    # A release build in Debian 12, with this user's ids so the files stay ours.
    mkdir -p "$OUT/cargo-target" "$OUT/cargo-home"
    docker run --rm -u "$(id -u):$(id -g)" \
        -v "$ROOT:/src:ro" -v "$OUT/cargo-target:/target" -v "$OUT/cargo-home:/cargo" \
        -e CARGO_HOME=/cargo -e CARGO_TARGET_DIR=/target -e CARGO_PROFILE_RELEASE_DEBUG=false -e RUSTUP_TOOLCHAIN="$TOOLCHAIN" \
        -e CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-8}" ${SPRIG_STUDIO_DIST:+-e SPRIG_STUDIO_DIST="$SPRIG_STUDIO_DIST"} \
        -w /src "$BUILDER" cargo build --release --locked -p sprigdb -p sprigctl
    BIN=$OUT/cargo-target/release
fi

# The release folder.
D=$OUT/$NAME
rm -rf "$D"
mkdir -p "$D/bin"
install -m 0755 "$BIN/sprigdb" "$BIN/sprigctl" deploy/quickstart/sprigdb-quickstart "$D/bin/"
cid=$(docker create "$ETCD_IMAGE")
trap 'docker rm -f "$cid" >/dev/null 2>&1 || true' EXIT
docker cp "$cid:/usr/local/bin/etcd" "$D/bin/etcd"
docker cp "$cid:/usr/local/bin/etcdctl" "$D/bin/etcdctl"
cp LICENSE NOTICE "$D/"
sed -e "s/@VERSION@/$VERSION/g" -e "s/@ARCH@/$ARCH/g" -e "s#@ETCD_IMAGE@#$ETCD_IMAGE#g" \
    deploy/quickstart/README.txt >"$D/README.txt"
tar -C "$OUT" -czf "$OUT/$NAME.tar.gz" "$NAME"
(cd "$OUT" && sha256sum "$NAME.tar.gz" >"$NAME.tar.gz.sha256")
echo "build.sh: $OUT/$NAME.tar.gz ($(du -h "$OUT/$NAME.tar.gz" | cut -f1))"

if [[ -n $IMAGE ]]; then
    docker build -f deploy/quickstart/Dockerfile --build-arg SPRIGDB_VERSION="$VERSION" \
        -t "sprigdb:$VERSION-quickstart" -t sprigdb:quickstart "$D"
    echo "build.sh: image sprigdb:$VERSION-quickstart"
fi
