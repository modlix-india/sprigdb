# The SprigDB image deploy/kind/smoke.sh installs the chart with: one image
# for every role the chart runs (engine node, controller, worker, the
# settings Job). build.sh packs binaries already built; the build context
# is a directory holding sprigdb and sprigctl.
#
# The chart runs the image as uid 65532 with a read-only root file system
# and its data on a volume at /var/lib/sprigdb. The node's start script
# needs /bin/sh, getent and awk, which the Debian base has.
#
# The binaries link glibc dynamically: the base must have the glibc they
# were built against or a newer one. trixie (2.41) takes binaries built on
# Debian 12 or 13 and on Ubuntu up to 24.04.
ARG RUNTIME_IMAGE=debian:trixie-slim
FROM ${RUNTIME_IMAGE}
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && install -d /etc/sprigdb /var/lib/sprigdb
COPY sprigdb sprigctl /usr/bin/
ARG SPRIGDB_VERSION=dev
LABEL org.opencontainers.image.title="sprigdb" \
      org.opencontainers.image.description="SprigDB for deploy/kind/smoke.sh (not a release image)" \
      org.opencontainers.image.version="${SPRIGDB_VERSION}" \
      org.opencontainers.image.licenses="Apache-2.0"
USER 65532:65532
WORKDIR /var/lib/sprigdb
ENTRYPOINT ["/usr/bin/sprigdb"]
