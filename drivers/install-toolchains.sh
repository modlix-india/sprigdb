#!/usr/bin/env bash
# Installs the drivers' toolchains for the build user under $T (default /build/drivers-tools), never system-wide.
# Linux on arm64 (the build VM) or x86_64. Re-running skips what is there.
set -euo pipefail
T=${1:-/build/drivers-tools}
NODE=v26.15.0 GO=go1.27.5 JDK=25 MAVEN=3.9.16
case $(uname -m) in aarch64|arm64) A=arm64 GA=arm64 JA=aarch64 ;; x86_64) A=x64 GA=amd64 JA=x64 ;; *) echo "unsupported CPU"; exit 1 ;; esac
mkdir -p "$T"; cd "$T"
if [ ! -x node/bin/node ]; then
  curl -fsSL "https://nodejs.org/dist/$NODE/node-$NODE-linux-$A.tar.xz" -o node.tar.xz
  mkdir -p node && tar xf node.tar.xz -C node --strip-components 1 && rm node.tar.xz
fi
if [ ! -x go/bin/go ]; then
  curl -fsSL "https://go.dev/dl/$GO.linux-$GA.tar.gz" -o go.tgz && tar xzf go.tgz && rm go.tgz
fi
if [ ! -x jdk/bin/java ]; then
  curl -fsSL "https://api.adoptium.net/v3/binary/latest/$JDK/ga/linux/$JA/jdk/hotspot/normal/eclipse" -o jdk.tgz
  mkdir -p jdk && tar xzf jdk.tgz -C jdk --strip-components 1 && rm jdk.tgz
fi
if [ ! -x maven/bin/mvn ]; then
  curl -fsSL "https://dlcdn.apache.org/maven/maven-3/$MAVEN/binaries/apache-maven-$MAVEN-bin.tar.gz" -o mvn.tgz
  mkdir -p maven && tar xzf mvn.tgz -C maven --strip-components 1 && rm mvn.tgz
fi
if [ ! -x py/bin/maturin ]; then
  python3 -m venv py && py/bin/pip install --quiet --upgrade pip maturin
fi
cat > env.sh <<ENV
export PATH=$T/node/bin:$T/go/bin:$T/jdk/bin:$T/maven/bin:$T/py/bin:\$PATH
export JAVA_HOME=$T/jdk GOPATH=$T/gopath GOMODCACHE=$T/gopath/pkg/mod GOFLAGS=-modcacherw npm_config_cache=$T/npm-cache
ENV
. ./env.sh
echo "node $(node --version), npm $(npm --version), $(go version), $(java -version 2>&1 | head -1), $(mvn -v | head -1), $(python3 --version), maturin $(maturin --version)"
