# The single-node quick-start image: one container that runs a whole SprigDB
# node (etcd, the controller, the node and a worker) with sane defaults, and
# prints how to connect. For trying SprigDB, not for production.
#
#   docker run --name sprigdb -v sprigdb-data:/var/lib/sprigdb \
#     -p 127.0.0.1:3306:3306 -p 127.0.0.1:3307:3307 -p 127.0.0.1:27017:27017 \
#     -p 127.0.0.1:6379:6379 -p 127.0.0.1:9092:9092 -p 127.0.0.1:8080:8080 \
#     -p 127.0.0.1:54726:54726 \
#     sprigdb:quickstart
#
# Keep the 127.0.0.1: inside the container the node listens on every address,
# and Studio takes passwords over plain HTTP (sprigdb-quickstart sets
# studio.allow_insecure_http when it listens beyond loopback).
#
# The build context is the unpacked release tarball that deploy/quickstart/build.sh
# makes (bin/sprigdb, bin/sprigctl, bin/etcd, bin/etcdctl, bin/sprigdb-quickstart,
# LICENSE, NOTICE, README.txt), so the image and the tarball hold the same files.
ARG RUNTIME_IMAGE=debian:bookworm-slim
FROM ${RUNTIME_IMAGE}
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 sprigdb \
 && useradd --system --uid 10001 --gid sprigdb --home-dir /var/lib/sprigdb --create-home sprigdb
COPY . /opt/sprigdb/
RUN ln -s /opt/sprigdb/bin/sprigdb /opt/sprigdb/bin/sprigctl /opt/sprigdb/bin/sprigdb-quickstart /usr/local/bin/
ARG SPRIGDB_VERSION=dev
LABEL org.opencontainers.image.title="sprigdb-quickstart" \
      org.opencontainers.image.description="SprigDB, one node with every protocol, for trying it out (not production-ready)" \
      org.opencontainers.image.version="${SPRIGDB_VERSION}" \
      org.opencontainers.image.licenses="Apache-2.0"
ENV SPRIGDB_QS_DATA=/var/lib/sprigdb SPRIGDB_QS_BIND=0.0.0.0
USER sprigdb
WORKDIR /var/lib/sprigdb
VOLUME /var/lib/sprigdb
# mysql, mariadb, mongo, redis, kafka, amqp, bolt, http
EXPOSE 3306 3307 27017 6379 9092 5672 7687 8080 54726
STOPSIGNAL SIGTERM
ENTRYPOINT ["/opt/sprigdb/bin/sprigdb-quickstart"]
