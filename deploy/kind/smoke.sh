#!/usr/bin/env bash
# End-to-end smoke test of charts/sprigdb on a local kind cluster: the
# storage engine nodes (node.enabled), the controllers, etcd and a worker.
#
#   deploy/kind/smoke.sh                 # every phase
#   SMOKE_PHASES="lint install" deploy/kind/smoke.sh
#
# Phases (in this order; SMOKE_PHASES picks a subset, each phase after
# "install" needs the release it leaves behind):
#   lint      helm lint and helm template: the defaults, every listener and
#             clientTls on, values-smoke.yaml (engine nodes in place of the
#             gateway Deployment), and the render-time refusals; the
#             key-encryption key: values-smoke.yaml's devKek, and a
#             kekSecret mounted read-only in place of it; with three
#             nodes also the issued Raft certificates (CA key on the
#             controllers only) and the refusal without a CA key.
#   install   kind cluster, image, certificates (the node's Raft
#             certificate too; with three nodes the internal CA's key),
#             then helm install with values-smoke.yaml (TLS on, every
#             optional listener on, one engine node, two controllers).
#   admin     the controller StatefulSet and its headless Service, each
#             controller's registered Admin address, HTTPS with
#             `sprigctl --ca-file`, the NetworkPolicy on the Admin port;
#             the engine node StatefulSet and the node in the registry.
#   clients   a tenant and its login made with sprigctl (as
#             tools/live/stack.sh makes them), logins on the MySQL and
#             MariaDB ports, the node Service's ports, and REST, gRPC,
#             Redis, Bolt, Kafka and AMQP (TLS and plain) clients; Kafka's
#             broker address and a KILL from another session.
#   raft3     (SMOKE_NODES=3 only) issued Raft certificates and a leader
#             kill: `sprigctl ca show` lists nodes 1-3; each node pod's
#             node.pem names node-<n> and its pod's DNS name and no other
#             node; the controllers logged each issue; the CA key is in no
#             log and no event; the Raft port presents the certificate; the
#             tenant's unit has 3 voters and a leader. Then a writer inserts
#             numbered rows through the node Service while the pod leading
#             the unit is deleted: writes resume within SMOKE_RAFT3_GAP
#             seconds (60), every acknowledged row is read back, and the pod
#             comes back with the same key and rejoins.
#   hardkill  (SMOKE_NODES=3 only) the same writer while the sprigdb
#             process of the node leading the unit is killed with SIGKILL
#             inside its kind node (crictl finds the container's pid; no
#             graceful stop, so no handover): the container restarts and
#             the pod is Ready within SMOKE_HARDKILL_READY seconds (120),
#             writes resume within SMOKE_RAFT3_GAP seconds, every
#             acknowledged row is read back, the node rejoins (voters
#             1,2,3, one leader, its committed = applied) with the same
#             key. raft-engine's "Truncating log file due to broken batch"
#             after the restart is expected (the zero-filled tail the log
#             allocates ahead) and only counted.
#   mtls      helm upgrade with a client CA and client_cert required on the
#             MySQL port: with a client certificate a login works, without
#             one it is refused; a hand-set client_cert survives an upgrade
#             without clientCa. The node pod is replaced by hand for the new
#             mounts (the StatefulSet's updateStrategy is OnDelete), and the
#             data is still there after.
#   metrics   the controller, node and worker telemetry Services and each
#             pod's /metrics.
#
# SMOKE_NODES=3 installs three engine nodes on a kind cluster of one
# control plane and three workers (zones kind-a, kind-b, kind-c), with
# values-smoke3.yaml over values-smoke.yaml: node.raftTls auto, which is
# issued with three replicas, and a CA-key Secret the script makes
# (sprigdb-internal-ca-key, random, never printed).
#
# cert-manager, trust-manager and Prometheus Operator are not installed:
# stub CRDs (stub-crds.yaml) take their objects, and the
# script makes the Secrets each Certificate names with openssl, from the
# chart's own rendered Certificates (names, subject, DNS names).
#
# Needs: docker, kind, helm, kubectl, openssl, jq. Images: the SprigDB
# image ($SMOKE_IMAGE; built with deploy/kind/image/build.sh when missing
# and SMOKE_BUILD=1), mariadb:11.8 (only its mariadb command-line client,
# in a test pod), quay.io/coreos/etcd:v3.6.5 and node:22-bookworm-slim
# (pulled by docker when missing).
#
# Environment:
#   SMOKE_NODES     engine nodes: 1 (default) or 3.
#   SMOKE_CLUSTER   kind cluster name (sprigdb-smoke; sprigdb-smoke3 with
#                   SMOKE_NODES=3); created when missing,
#                   deleted at the end unless SMOKE_KEEP=1 or it existed.
#   SMOKE_IMAGE     the SprigDB image (sprigdb:kind-smoke).
#   SMOKE_BUILD     1: build SMOKE_IMAGE when it is missing.
#   SMOKE_BIN       for SMOKE_BUILD: a directory with release builds of
#                   sprigdb and sprigctl (unset: build.sh runs cargo here).
#   SMOKE_NODE_IMAGE kind's node image (kindest/node:v1.36.4).
#   SMOKE_NODE_MEMORY cap on each kind node container (6g).
#   SMOKE_KIND_DATA a host directory for the kind nodes' /var/lib/containerd
#                   and local volumes, when Docker's own disk is small: each
#                   worker's (SMOKE_NODES=3), or the one node's, seeded with
#                   the node image's preloaded images. Deleted with the
#                   cluster.
#   SMOKE_RAFT3_GAP longest pause in acknowledged writes the leader kill
#                   (raft3) or hard kill (hardkill) may cause, seconds (60).
#   SMOKE_HARDKILL_READY seconds from the SIGKILL until the pod is Ready
#                   again (120).
#   SMOKE_WORK      work directory (a new temporary one).
#   KIND, HELM, KUBECTL  the binaries (from PATH).
#
# Every client command names its host and port. Nothing listens on the
# host: all clients run in pods inside the kind cluster.
set -uo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$here/../.." && pwd)
KIND=${KIND:-kind}
HELM=${HELM:-helm}
KUBECTL=${KUBECTL:-kubectl}
nodes=${SMOKE_NODES:-1}
if [[ $nodes == 3 ]]; then
    cluster=${SMOKE_CLUSTER:-sprigdb-smoke3}
    phases=${SMOKE_PHASES:-lint install admin clients raft3 hardkill mtls metrics}
else
    cluster=${SMOKE_CLUSTER:-sprigdb-smoke}
    phases=${SMOKE_PHASES:-lint install admin clients mtls metrics}
fi
image=${SMOKE_IMAGE:-sprigdb:kind-smoke}
node_image=${SMOKE_NODE_IMAGE:-kindest/node:v1.36.4}
work=${SMOKE_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/sprig-kind-smoke.XXXXXX")}
mkdir -p "$work"
ns=sprigdb
dc=kind1
chart=$repo/charts/sprigdb
# helm's values: three nodes add values-smoke3.yaml.
values=(-f "$here/values-smoke.yaml")
[[ $nodes == 3 ]] && values+=(-f "$here/values-smoke3.yaml")
# The Secret holding the internal CA's key (SMOKE_NODES=3).
ca_key_secret=sprigdb-internal-ca-key
kind_data=${SMOKE_KIND_DATA:-}
# Where images are loaded: every node, or with three nodes the workers
# only (the control plane runs none of these pods).
load_nodes=()
[[ $nodes == 3 ]] && load_nodes=(--nodes "$cluster-worker,$cluster-worker2,$cluster-worker3")
kcfg=$work/kubeconfig
# The engine nodes' client Service.
svc=sprigdb-node.$ns.svc
ctl_svc=sprigdb-controller.$ns.svc
tenant=smoke
user=app
login=$tenant.$user
fail=0
created_cluster=0

say() { printf '\n== %s\n' "$*"; }
pass() { printf 'PASS  %-46s %s\n' "$1" "${2:-}"; }
bad() { printf 'FAIL  %-46s %s\n' "$1" "${2:-}"; fail=1; }
die() { printf 'smoke: %s\n' "$*" >&2; exit 2; }
want() { [[ " $phases " == *" $1 "* ]]; }
k() { "$KUBECTL" --kubeconfig "$kcfg" -n "$ns" "$@"; }
h() { "$HELM" --kubeconfig "$kcfg" -n "$ns" "$@"; }
# Runs a command in one of the test pods.
in_ctl() { k exec smoke-ctl -- "$@"; }
in_js() { k exec smoke-js -- "$@"; }
in_sql() { k exec smoke-sql -- "$@"; }
# sprigctl through the controller Service; a call only the DC leader serves
# is refused elsewhere with 39504 naming the leader, and is then sent to
# the leader's own name under the headless Service (as the settings Job
# does).
sprigctl() {
    local out leader
    if out=$(in_ctl sprigctl --endpoint "https://$ctl_svc:7480" --ca-file /ca/ca.crt "$@" 2>&1); then
        [[ -z $out ]] || printf '%s\n' "$out"
        return 0
    fi
    leader=$(sed -n 's/.*send the request to the leader, \([A-Za-z0-9._-]*\).*/\1/p' <<<"$out" | head -1)
    if [[ -n $leader ]]; then
        in_ctl sprigctl --endpoint "https://$leader.sprigdb-controller-pods.$ns.svc:7480" --ca-file /ca/ca.crt "$@" 2>&1
        return
    fi
    printf '%s\n' "$out"
    return 1
}
pw_file=$work/app-password

[[ $nodes == 1 || $nodes == 3 ]] || die "SMOKE_NODES is 1 or 3, not $nodes"
for b in docker "$KIND" "$HELM" "$KUBECTL" openssl jq; do
    command -v "$b" >/dev/null || die "$b is not on PATH"
done

# --- lint -------------------------------------------------------------------------

# One rendered object: <file> <kind> <name> -> its YAML (empty when absent).
rendered() {
    awk -v k="kind: $2" -v n="  name: $3" '
        /^---/ { if (m && f) printf "%s", buf; buf = ""; m = 0; f = 0; next }
        { buf = buf $0 "\n" }
        $0 == k { m = 1 }
        $0 == n { f = 1 }
        END { if (m && f) printf "%s", buf }' "$1"
}

phase_lint() {
    say "helm lint and helm template"
    local all=$work/all-on.yaml out
    cat >"$all" <<'EOF'
gateway:
  listeners:
    mongo: {enabled: true, port: 27017}
    redis: {enabled: true, port: 6379}
    bolt: {enabled: true, port: 7687}
    kafka: {enabled: true, port: 9092}
    amqp: {enabled: true, port: 5672}
    amqps: {enabled: true, port: 5671}
    native: {enabled: true, port: 54726}
  clientTls:
    secretName: client-tls
    clientCert:
      default: required
      listeners: {http: optional, amqp: "off"}
    clientCa: {secretName: client-ca}
monitoring: {serviceMonitor: true}
controller: {adminApi: {tlsSecret: admin-tls}}
EOF
    if out=$("$HELM" lint --strict "$chart" 2>&1); then pass "helm lint --strict (defaults)"; else bad "helm lint --strict (defaults)" "$out"; fi
    if out=$("$HELM" lint --strict "$chart" -f "$all" 2>&1); then pass "helm lint --strict (all listeners, clientTls)"; else bad "helm lint --strict (all listeners, clientTls)" "$out"; fi
    if out=$("$HELM" lint --strict "$chart" "${values[@]}" 2>&1); then pass "helm lint --strict (values-smoke.yaml)"; else bad "helm lint --strict (values-smoke.yaml)" "$out"; fi
    if "$HELM" template t "$chart" -n "$ns" >"$work/default.out" 2>&1; then
        pass "helm template (defaults)" "$(grep -c '^kind:' "$work/default.out") objects"
    else bad "helm template (defaults)" "$(cat "$work/default.out")"; fi
    if "$HELM" template t "$chart" -n "$ns" -f "$all" >"$work/all-on.out" 2>&1; then
        local ports n
        ports=$(awk '/^kind: Service$/{s=1} s&&/name: sprigdb-gateway$/{g=1} g&&/port:/{print} /^---/{s=0;g=0}' "$work/all-on.out" | grep -c port)
        n=$(grep -c 'client_cert' "$work/all-on.out")
        if [[ $ports == 11 && $n == 11 ]]; then pass "helm template (all listeners, clientTls)" "11 Service ports, 11 client_cert settings"
        else bad "helm template (all listeners, clientTls)" "Service ports $ports, client_cert settings $n (want 11, 11)"; fi
    else bad "helm template (all listeners, clientTls)" "$(cat "$work/all-on.out")"; fi
    # The engine nodes take the gateway Deployment's place: their Service
    # publishes every listener, their pods mount the client certificate,
    # and their certificate names each pod's registered address.
    if "$HELM" template sprigdb "$chart" -n "$ns" "${values[@]}" >"$work/smoke.out" 2>&1; then
        local sts nsvc cert why=()
        sts=$(rendered "$work/smoke.out" StatefulSet sprigdb-node)
        nsvc=$(rendered "$work/smoke.out" Service sprigdb-node | grep -c 'port:')
        cert=$(rendered "$work/smoke.out" Certificate sprigdb-node-tls)
        [[ -n $sts ]] || why+=("no StatefulSet sprigdb-node")
        grep -q 'name: client-tls' <<<"$sts" || why+=("node pods without client-tls")
        [[ -z $(rendered "$work/smoke.out" Deployment sprigdb-gateway) ]] || why+=("a gateway Deployment")
        # The native listener (54726) is on by default (SE1816).
        [[ $nsvc == 11 ]] || why+=("Service sprigdb-node has $nsvc ports (want 11)")
        grep -q 'port: 54726' <<<"$(rendered "$work/smoke.out" Service sprigdb-node)" || why+=("Service sprigdb-node without native 54726")
        grep -q "\*.sprigdb-node-pods.$ns.svc" <<<"$cert" || why+=("no Certificate sprigdb-node-tls naming *.sprigdb-node-pods")
        if [[ ${#why[@]} == 0 ]]; then pass "helm template (values-smoke.yaml)" "node StatefulSet, 11 Service ports (native too), node certificate, no gateway Deployment"
        else bad "helm template (values-smoke.yaml)" "$(printf '%s; ' "${why[@]}")"; fi
    else bad "helm template (values-smoke.yaml)" "$(cat "$work/smoke.out")"; fi
    if out=$("$HELM" template t "$chart" -n "$ns" --set tls.enabled=false 2>&1); then
        bad "refuses plain Admin API" "rendered without allowPlain"
    elif grep -q allowPlain <<<"$out"; then pass "refuses plain Admin API" "names controller.adminApi.allowPlain"
    else bad "refuses plain Admin API" "$out"; fi
    if out=$("$HELM" template t "$chart" -n "$ns" --set gateway.clientTls.clientCert.default=required 2>&1); then
        bad "refuses client certificates without a CA" "rendered"
    elif grep -q clientCa <<<"$out"; then pass "refuses client certificates without a CA" "names gateway.clientTls.clientCa"
    else bad "refuses client certificates without a CA" "$out"; fi
    # A bare YAML off (false) is off.
    out=$(printf 'gateway: {clientTls: {clientCert: {default: off}}}\n' | "$HELM" template t "$chart" -n "$ns" -f - 2>&1)
    if [[ $? == 0 ]] && ! grep -q client_cert <<<"$out"; then pass "a bare off renders as off" "no client_cert settings without clientCa"
    else bad "a bare off renders as off" "$(tail -3 <<<"$out")"; fi
    lint_kek
    if [[ $nodes == 3 ]]; then lint_issued; fi
}

# The key-encryption key (SE2029): values-smoke.yaml's devKek sets
# SPRIGDB_KEK_DEV on the nodes and mounts nothing; a kekSecret install
# mounts that Secret read-only at /etc/sprigdb/kek, names the file with
# SPRIGDB_KEK_FILE and drops devKek; the defaults set neither (a node then
# refuses to start).
lint_kek() {
    local sts why=() out
    sts=$(rendered "$work/smoke.out" StatefulSet sprigdb-node)
    grep -q 'name: SPRIGDB_KEK_DEV, value: allow' <<<"$sts" || why+=("nodes without SPRIGDB_KEK_DEV=allow")
    grep -q 'SPRIGDB_KEK_FILE\|name: kek' <<<"$sts" && why+=("a KEK mount without kekSecret")
    if [[ ${#why[@]} == 0 ]]; then pass "helm template (devKek)" "SPRIGDB_KEK_DEV=allow, no KEK mount"
    else bad "helm template (devKek)" "$(printf '%s; ' "${why[@]}")"; fi
    why=()
    if out=$("$HELM" template sprigdb "$chart" -n "$ns" "${values[@]}" --set node.encryption.kekSecret=smoke-kek 2>&1); then
        sts=$(rendered <(printf '%s\n' "$out") StatefulSet sprigdb-node)
        grep -q 'name: SPRIGDB_KEK_FILE, value: "/etc/sprigdb/kek/kek"' <<<"$sts" || why+=("no SPRIGDB_KEK_FILE=/etc/sprigdb/kek/kek")
        grep -q '{name: kek, mountPath: /etc/sprigdb/kek, readOnly: true}' <<<"$sts" || why+=("no read-only kek mount at /etc/sprigdb/kek")
        grep -q 'secret: {secretName: smoke-kek, defaultMode: 0400}' <<<"$sts" || why+=("no kek volume from Secret smoke-kek (mode 0400)")
        grep -q 'SPRIGDB_KEK_DEV' <<<"$sts" && why+=("SPRIGDB_KEK_DEV still set beside kekSecret")
        grep -q 'smoke-kek' <<<"$(rendered <(printf '%s\n' "$out") StatefulSet sprigdb-controller)" && why+=("controllers mount the KEK")
        if [[ ${#why[@]} == 0 ]]; then pass "helm template (kekSecret)" "Secret mounted read-only at /etc/sprigdb/kek, SPRIGDB_KEK_FILE, no devKek"
        else bad "helm template (kekSecret)" "$(printf '%s; ' "${why[@]}")"; fi
    else bad "helm template (kekSecret)" "$(tail -3 <<<"$out")"; fi
    # One replica: with more and TLS on, the chart wants a CA key.
    if out=$("$HELM" template t "$chart" -n "$ns" --set node.enabled=true --set node.replicas=1 2>&1); then
        sts=$(rendered <(printf '%s\n' "$out") StatefulSet sprigdb-node)
        if [[ -n $sts ]] && ! grep -q 'SPRIGDB_KEK_DEV\|SPRIGDB_KEK_FILE\|name: kek' <<<"$sts"; then
            pass "helm template (node.enabled, no KEK values)" "neither SPRIGDB_KEK_DEV nor a KEK mount (the node refuses to start)"
        else bad "helm template (node.enabled, no KEK values)" "$([[ -z $sts ]] && echo 'no node StatefulSet' || echo 'a KEK setting')"; fi
    else bad "helm template (node.enabled, no KEK values)" "$(tail -3 <<<"$out")"; fi
}

# Three nodes: issued Raft certificates (node.raftTls auto with 3 replicas).
lint_issued() {
    local sts ctl why=() out
    sts=$(rendered "$work/smoke.out" StatefulSet sprigdb-node)
    ctl=$(rendered "$work/smoke.out" StatefulSet sprigdb-controller)
    grep -q 'replicas: 3' <<<"$sts" || why+=("node replicas not 3")
    grep -q 'SPRIGDB_ENGINE_RAFT_TLS_ISSUED' <<<"$sts" || why+=("nodes without SPRIGDB_ENGINE_RAFT_TLS_ISSUED")
    grep -q 'value: /var/lib/sprigdb/raft-tls' <<<"$sts" || why+=("nodes' Raft TLS dir not on the data volume")
    grep -q 'name: raft-tls' <<<"$sts" && why+=("nodes mount the shared Raft Secret")
    grep -q "$ca_key_secret\|CA_KEY" <<<"$sts" && why+=("nodes see the CA key")
    grep -q 'SPRIGDB_CA_KEY_FILE' <<<"$ctl" || why+=("controllers without SPRIGDB_CA_KEY_FILE")
    grep -q "secretName: $ca_key_secret" <<<"$ctl" || why+=("controllers don't mount $ca_key_secret")
    if [[ ${#why[@]} == 0 ]]; then pass "helm template (3 nodes, issued Raft certificates)" "nodes issued, CA key on the controllers only"
    else bad "helm template (3 nodes, issued Raft certificates)" "$(printf '%s; ' "${why[@]}")"; fi
    if out=$("$HELM" template t "$chart" -n "$ns" "${values[@]}" --set node.raftTls.caKeySecret= 2>&1); then
        bad "refuses 3 nodes without a CA key" "rendered"
    elif grep -q caKeySecret <<<"$out"; then pass "refuses 3 nodes without a CA key" "names node.raftTls.caKeySecret"
    else bad "refuses 3 nodes without a CA key" "$(tail -2 <<<"$out")"; fi
}

# --- install ----------------------------------------------------------------------

# One certificate signed by the smoke CA: <out prefix> <subject> <SANs>.
sign() {
    local p=$1 subj=$2 sans=$3
    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$p.key" 2>/dev/null
    openssl req -new -key "$p.key" -subj "$subj" -out "$p.csr" 2>/dev/null
    printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth\nkeyUsage=critical,digitalSignature,keyEncipherment\nbasicConstraints=critical,CA:FALSE\n' "$sans" >"$p.ext"
    openssl x509 -req -in "$p.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
        -days 30 -sha256 -extfile "$p.ext" -out "$p.crt" 2>/dev/null
}

tls_secret() { # <name> <cert prefix> [ca file]
    k create secret generic "$1" --type=kubernetes.io/tls --from-file=tls.crt="$2.crt" \
        --from-file=tls.key="$2.key" --from-file=ca.crt="${3:-$work/ca.crt}" \
        --dry-run=client -o yaml | k apply -f - >/dev/null
}

# The Secrets cert-manager would make for the chart's Certificates, from
# the rendered Certificates of <chart dir> (secret name, subject, DNS names).
certificates_for() {
    local dir=$1 rendered
    rendered=$("$HELM" template sprigdb "$dir" -n "$ns" "${values[@]}" --show-only templates/certificates.yaml) || die "render certificates"
    k create --dry-run=client -o json -f - <<<"$rendered" | jq -r '
        (if .kind == "List" then .items[] else . end) | .spec as $s |
        [$s.secretName,
         ([("/O=" + ($s.subject.organizations // [] | .[])), ("/OU=" + ($s.subject.organizationalUnits // [] | .[]))] | join("")) + "/CN=" + $s.commonName,
         ($s.dnsNames | map("DNS:" + .) | join(","))] | @tsv' >"$work/certs.tsv" || die "read certificates"
    local name subj sans
    while IFS=$'\t' read -r name subj sans; do
        sign "$work/$name" "$subj" "$sans"
        tls_secret "$name" "$work/$name"
    done <"$work/certs.tsv"
}

ensure_image() {
    if ! docker image inspect "$image" >/dev/null 2>&1; then
        [[ ${SMOKE_BUILD:-0} == 1 ]] || die "image $image is missing (set SMOKE_BUILD=1 to build it)"
        "$here/image/build.sh" "$image" ${SMOKE_BIN:+"$SMOKE_BIN"} || die "image build failed"
    fi
    local i
    for i in mariadb:11.8 quay.io/coreos/etcd:v3.6.5 node:22-bookworm-slim; do
        docker image inspect "$i" >/dev/null 2>&1 || docker pull -q "$i" >/dev/null || die "pull $i"
    done
}

# Loads a docker image into the kind node. With Docker's containerd image
# store a pulled multi-platform image holds only this machine's platform,
# and `kind load docker-image` fails on the missing ones ("content digest
# ... not found"): then save that one platform and load the archive.
load_image() {
    "$KIND" load docker-image --name "$cluster" ${load_nodes[@]+"${load_nodes[@]}"} "$1" >/dev/null 2>&1 && return 0
    local platform
    platform=$(docker image inspect -f '{{.Os}}/{{.Architecture}}' "$1") || return 1
    docker save --platform "$platform" -o "$work/image.tar" "$1" &&
        "$KIND" load image-archive --name "$cluster" ${load_nodes[@]+"${load_nodes[@]}"} "$work/image.tar" >/dev/null
    local rc=$?
    rm -f "$work/image.tar"
    return $rc
}

test_pods() {
    k apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: smoke-ctl
  # The chart's name label: the NetworkPolicies admit it like a SprigDB pod.
  labels: {app.kubernetes.io/name: sprigdb, app.kubernetes.io/component: smoke}
spec:
  enableServiceLinks: false
  containers:
    - name: ctl
      image: $image
      imagePullPolicy: Never
      command: [sleep, infinity]
      env: [{name: SPRIGCTL_TOKEN_FILE, value: /admin/token}]
      volumeMounts:
        - {name: ca, mountPath: /ca}
        - {name: admin, mountPath: /admin}
  volumes:
    - {name: ca, configMap: {name: sprigdb-ca-bundle}}
    - {name: admin, secret: {secretName: sprigdb-admin-token}}
---
apiVersion: v1
kind: Pod
metadata:
  name: smoke-js
  labels: {app.kubernetes.io/name: sprigdb, app.kubernetes.io/component: smoke}
spec:
  enableServiceLinks: false
  containers:
    - name: js
      image: node:22-bookworm-slim
      imagePullPolicy: Never
      command: [sleep, infinity]
      volumeMounts:
        - {name: ca, mountPath: /ca}
        - {name: js, mountPath: /js}
  volumes:
    - {name: ca, configMap: {name: sprigdb-ca-bundle}}
    - {name: js, configMap: {name: smoke-js}}
---
apiVersion: v1
kind: Pod
metadata:
  # No chart labels: a client outside SprigDB. Only the image's mariadb
  # command-line client runs here.
  name: smoke-sql
spec:
  enableServiceLinks: false
  containers:
    - name: sql
      image: mariadb:11.8
      imagePullPolicy: Never
      command: [sleep, infinity]
      volumeMounts:
        - {name: ca, mountPath: /ca}
        - {name: cc, mountPath: /client}
  volumes:
    - {name: ca, configMap: {name: sprigdb-ca-bundle}}
    - {name: cc, secret: {secretName: smoke-client-cert}}
EOF
    k wait --for=condition=Ready pod/smoke-ctl pod/smoke-js pod/smoke-sql --timeout=180s >/dev/null || die "test pods not ready"
}

phase_install() {
    say "kind cluster $cluster"
    ensure_image
    if "$KIND" get clusters 2>/dev/null | grep -qx "$cluster"; then
        "$KIND" get kubeconfig --name "$cluster" >"$kcfg"
    else
        if [[ $nodes == 3 ]]; then
            # One worker per engine node (their anti-affinity on the
            # hostname is required); the control plane keeps kind's
            # NoSchedule taint, so every pod runs on a worker.
            printf 'kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n  - role: control-plane\n' >"$work/kind.yaml"
            local z
            for z in a b c; do
                printf '  - role: worker\n    labels: {topology.kubernetes.io/zone: kind-%s}\n' "$z" >>"$work/kind.yaml"
                # SMOKE_KIND_DATA: the worker's images and volumes in that
                # host directory instead of on Docker's disk.
                if [[ -n $kind_data ]]; then
                    mkdir -p "$kind_data/$cluster/$z/containerd" "$kind_data/$cluster/$z/local-path" || die "mkdir $kind_data"
                    printf '    extraMounts:\n      - {hostPath: %s, containerPath: /var/lib/containerd}\n      - {hostPath: %s, containerPath: /var/local-path-provisioner}\n' \
                        "$kind_data/$cluster/$z/containerd" "$kind_data/$cluster/$z/local-path" >>"$work/kind.yaml"
                fi
            done
        else
            cat >"$work/kind.yaml" <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    # The chart's etcd spreads over zones (DoNotSchedule).
    labels: {topology.kubernetes.io/zone: kind-a}
EOF
            # SMOKE_KIND_DATA: the node's images and volumes in that host
            # directory, seeded with the images the node image preloads.
            if [[ -n $kind_data ]]; then
                local d=$kind_data/$cluster/cp
                mkdir -p "$d/containerd" "$d/local-path" || die "mkdir $kind_data"
                docker image inspect "$node_image" >/dev/null 2>&1 || docker pull -q "$node_image" >/dev/null || die "pull $node_image"
                docker run --rm -v "$d/containerd:/d" --entrypoint /bin/cp "$node_image" -a /var/lib/containerd/. /d/ ||
                    die "seed $d/containerd"
                printf '    extraMounts:\n      - {hostPath: %s, containerPath: /var/lib/containerd}\n      - {hostPath: %s, containerPath: /var/local-path-provisioner}\n' \
                    "$d/containerd" "$d/local-path" >>"$work/kind.yaml"
            fi
        fi
        "$KIND" create cluster --name "$cluster" --image "$node_image" --config "$work/kind.yaml" \
            --kubeconfig "$kcfg" --wait 180s || die "kind create cluster"
        created_cluster=1
        local c
        for c in $("$KIND" get nodes --name "$cluster"); do
            docker update --memory "${SMOKE_NODE_MEMORY:-6g}" --memory-swap "${SMOKE_NODE_MEMORY:-6g}" "$c" >/dev/null
        done
    fi
    local i
    for i in "$image" mariadb:11.8 quay.io/coreos/etcd:v3.6.5 node:22-bookworm-slim; do
        load_image "$i" || die "kind load $i"
    done
    # The chart's image reference must name the image as loaded.
    image_values=(--set "image.repository=${image%:*}" --set "image.tag=${image##*:}")

    say "namespace, stub CRDs, certificates"
    "$KUBECTL" --kubeconfig "$kcfg" create namespace "$ns" --dry-run=client -o yaml |
        "$KUBECTL" --kubeconfig "$kcfg" apply -f - >/dev/null
    "$KUBECTL" --kubeconfig "$kcfg" apply -f "$here/stub-crds.yaml" >/dev/null
    "$KUBECTL" --kubeconfig "$kcfg" wait --for=condition=Established crd --all --timeout=60s >/dev/null
    if [[ ! -f $work/ca.crt ]]; then
        openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$work/ca.key" 2>/dev/null
        openssl req -x509 -new -key "$work/ca.key" -subj "/O=sprigdb smoke/CN=sprigdb smoke CA" -days 30 \
            -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
            -out "$work/ca.crt" 2>/dev/null
        # A second CA signs client certificates only.
        openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$work/client-ca.key" 2>/dev/null
        openssl req -x509 -new -key "$work/client-ca.key" -subj "/O=sprigdb smoke/CN=sprigdb smoke client CA" -days 30 \
            -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
            -out "$work/client-ca.crt" 2>/dev/null
        openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$work/client.key" 2>/dev/null
        openssl req -new -key "$work/client.key" -subj "/O=sprigdb smoke/CN=$login" -out "$work/client.csr" 2>/dev/null
        printf 'extendedKeyUsage=clientAuth\nbasicConstraints=critical,CA:FALSE\n' >"$work/client.ext"
        openssl x509 -req -in "$work/client.csr" -CA "$work/client-ca.crt" -CAkey "$work/client-ca.key" \
            -CAcreateserial -days 30 -sha256 -extfile "$work/client.ext" -out "$work/client.crt" 2>/dev/null
        # A client certificate from a CA the node doesn't trust.
        sign "$work/stranger" "/CN=stranger" "DNS:stranger"
        openssl rand -hex 16 >"$pw_file"
    fi
    k create configmap sprigdb-ca-bundle --from-file=ca.crt="$work/ca.crt" --dry-run=client -o yaml | k apply -f - >/dev/null
    certificates_for "$chart"
    # The certificate clients see (gateway.clientTls): the node Service
    # and each node's registered address, where Kafka's metadata sends
    # clients.
    sign "$work/node-public" "/O=sprigdb smoke/CN=$svc" \
        "DNS:sprigdb-node,DNS:$svc,DNS:$svc.cluster.local,DNS:*.sprigdb-node-pods.$ns.svc,DNS:localhost,IP:127.0.0.1"
    tls_secret smoke-node-public-tls "$work/node-public"
    if [[ $nodes == 3 ]]; then
        # Issued Raft certificates: the internal CA's key, 64 random hex
        # characters, made once and never printed (read from a pipe, so it
        # is in no file and no command line).
        k get secret "$ca_key_secret" >/dev/null 2>&1 ||
            k create secret generic "$ca_key_secret" --from-file=ca-key=<(openssl rand -hex 32 | tr -d '\n') >/dev/null ||
            die "create $ca_key_secret"
    else
        # Raft's mutual TLS (node.raftTlsSecret): node 1's certificate names
        # it node-1 (its first DNS name).
        sign "$work/raft-node-1" "/CN=node-1" "DNS:node-1"
        k create secret generic sprigdb-node-raft-tls --from-file=ca.pem="$work/ca.crt" \
            --from-file=node.pem="$work/raft-node-1.crt" --from-file=node-key.pem="$work/raft-node-1.key" \
            --dry-run=client -o yaml | k apply -f - >/dev/null
    fi
    k create secret generic smoke-client-ca --from-file=ca.crt="$work/client-ca.crt" --dry-run=client -o yaml | k apply -f - >/dev/null
    k create secret generic smoke-client-cert --from-file=tls.crt="$work/client.crt" --from-file=tls.key="$work/client.key" \
        --from-file=stranger.crt="$work/stranger.crt" --from-file=stranger.key="$work/stranger.key" \
        --dry-run=client -o yaml | k apply -f - >/dev/null
    k create configmap smoke-js --from-file=smoke.mjs="$here/smoke.mjs" \
        --from-file=amqp-plain.mjs="$here/amqp-plain.mjs" --dry-run=client -o yaml | k apply -f - >/dev/null

    say "helm install"
    local t0=$SECONDS
    if h upgrade --install sprigdb "$chart" "${values[@]}" "${image_values[@]}" --wait --timeout 10m >"$work/install.log" 2>&1; then
        pass "helm install" "$((SECONDS - t0)) s, settings Job done"
    else
        bad "helm install" "$(tail -5 "$work/install.log")"
        k get pods -o wide
        return 1
    fi
    test_pods
}

# --- admin ------------------------------------------------------------------------

phase_admin() {
    say "controllers: StatefulSet, headless Service, Admin API over HTTPS"
    local kind svcs
    kind=$(k get statefulset sprigdb-controller -o jsonpath='{.spec.serviceName}/{.status.readyReplicas}/{.spec.replicas}' 2>&1)
    if [[ $kind == sprigdb-controller-pods/2/2 ]]; then pass "controller StatefulSet" "serviceName sprigdb-controller-pods, 2/2 ready"
    else bad "controller StatefulSet" "$kind"; fi
    if k get deployment sprigdb-controller >/dev/null 2>&1; then bad "no controller Deployment" "still there"; else pass "no controller Deployment"; fi
    svcs=$(k get svc sprigdb-controller-pods -o jsonpath='{.spec.clusterIP} {.spec.publishNotReadyAddresses} {.spec.ports[*].port}')
    if [[ $svcs == "None true 7480 9180" ]]; then pass "headless Service sprigdb-controller-pods" "$svcs"; else bad "headless Service sprigdb-controller-pods" "$svcs"; fi

    # Each controller's registration in the DC tier.
    local etcd=(k exec sprigdb-etcd-dc-0 -- etcdctl --endpoints="https://sprigdb-etcd-dc-0.sprigdb-etcd-dc.$ns.svc:2379"
        --cacert=/etc/etcd/ca/ca.crt --cert=/etc/etcd/tls/tls.crt --key=/etc/etcd/tls/tls.key)
    local regs i want got out
    regs=$("${etcd[@]}" get --prefix "" 2>&1 | grep -a -A1 'controllers/sprigdb-controller-' | grep -a -v '^--$')
    printf '%s\n' "$regs" >"$work/controller-registrations.txt"
    for i in 0 1; do
        want="sprigdb-controller-$i.sprigdb-controller-pods.$ns.svc:7480"
        got=$(grep -a -A1 "controllers/sprigdb-controller-$i\$" <<<"$regs" | tail -1)
        if grep -q "$want" <<<"$got"; then pass "controller-$i registers its Admin address" "$want"
        else bad "controller-$i registers its Admin address" "want $want, got ${got:0:200}"; fi
        # The name resolves inside the cluster and the certificate covers it.
        if out=$(in_ctl sprigctl --endpoint "https://$want" --ca-file /ca/ca.crt dc list 2>&1); then
            pass "Admin API at controller-$i's address" "HTTPS, certificate verified"
        else bad "Admin API at controller-$i's address" "${out:0:300}"; fi
    done

    if out=$(sprigctl dc list 2>&1) && grep -q "$dc" <<<"$out"; then pass "sprigctl --ca-file dc list" "$(tr -s ' \n' ' ' <<<"$out" | cut -c1-80)"
    else bad "sprigctl --ca-file dc list" "${out:0:300}"; fi
    if out=$(in_ctl sprigctl --endpoint "https://$ctl_svc:7480" dc list 2>&1); then
        bad "sprigctl without the CA is refused" "it connected: ${out:0:200}"
    else pass "sprigctl without the CA is refused" "$(head -1 <<<"$out" | cut -c1-90)"; fi
    if out=$(in_ctl sprigctl --endpoint "http://$ctl_svc:7480" dc list 2>&1); then
        bad "plain HTTP to the Admin API is refused" "it answered"
    else pass "plain HTTP to the Admin API is refused"; fi
    # NetworkPolicy: a pod without the chart's labels can't reach 7480.
    if in_sql timeout 5 bash -c "</dev/tcp/$ctl_svc/7480" 2>/dev/null; then
        bad "NetworkPolicy closes 7480 to other pods" "an unlabelled pod connected (CNI without NetworkPolicy?)"
    else pass "NetworkPolicy closes 7480 to other pods"; fi

    say "engine node: StatefulSet, registry"
    kind=$(k get statefulset sprigdb-node -o jsonpath='{.spec.serviceName}/{.status.readyReplicas}/{.spec.replicas}' 2>&1)
    if [[ $kind == sprigdb-node-pods/$nodes/$nodes ]]; then pass "node StatefulSet" "serviceName sprigdb-node-pods, $nodes/$nodes ready"
    else bad "node StatefulSet" "$kind"; fi
    if k get deployment sprigdb-gateway >/dev/null 2>&1; then bad "no gateway Deployment" "still there"; else pass "no gateway Deployment"; fi
    # devKek (SE2029): each node started with its KEK beside the data and
    # said so (development only).
    local p n=0
    for p in $(k get pods -l app.kubernetes.io/component=node -o jsonpath='{.items[*].metadata.name}'); do
        # grep -c, not -q: under pipefail an early exit fails the pipe.
        [[ $(k logs "$p" -c node 2>/dev/null | grep -c 'SPRIGDB_KEK_DEV=allow') -gt 0 ]] && n=$((n + 1))
    done
    if [[ $n == "$nodes" ]]; then pass "nodes start with devKek" "$n of $nodes logged the development KEK (SPRIGDB_KEK_DEV=allow)"
    else bad "nodes start with devKek" "$n of $nodes logged SPRIGDB_KEK_DEV=allow"; fi
    # Each node registers for placement and reports ready.
    local ok id
    for id in $(seq 1 "$nodes"); do
        ok=0
        for i in $(seq 1 30); do
            out=$(sprigctl -o json node list 2>&1)
            jq -e --argjson id "$id" '.[] | select(.id == $id and .state == "active" and .ready == true)' <<<"$out" >/dev/null 2>&1 && { ok=1; break; }
            sleep 2
        done
        if [[ $ok == 1 ]]; then pass "node $id in the registry" "$(jq -c --argjson id "$id" '.[] | select(.id == $id) | {id, state, ready, version}' <<<"$out")"
        else bad "node $id in the registry" "${out:0:300}"; fi
    done
}

# --- clients ----------------------------------------------------------------------

sql() { # <port> [mariadb client options...] -e <sql>
    local port=$1
    shift
    in_sql mariadb -h "$svc" -P "$port" -u "$login" "-p$(cat "$pw_file")" --ssl --ssl-ca=/ca/ca.crt \
        --ssl-verify-server-cert -N -B "$@" 2>&1
}

phase_clients() {
    say "tenant and login"
    local out i ok=0
    out=$(sprigctl tenant create "$tenant" --yes 2>&1) || grep -qi 'exists' <<<"$out" || { bad "tenant create" "${out:0:300}"; return 1; }
    # The tenant's unit may still be starting on the node: retry a while.
    for i in $(seq 1 20); do
        out=$(sprigctl tenant user add "$tenant" "$user" --password "$(cat "$pw_file")" --if-not-exists --yes 2>&1) && { ok=1; break; }
        sleep 2
    done
    [[ $ok == 1 ]] || { bad "tenant user add" "${out:0:300}"; return 1; }
    pass "tenant $tenant, user $login"

    for i in $(seq 1 20); do
        out=$(sql 3306 -e "CREATE DATABASE IF NOT EXISTS smoke_db; CREATE TABLE IF NOT EXISTS smoke_db.t (id INT PRIMARY KEY, v VARCHAR(20)); REPLACE INTO smoke_db.t VALUES (1,'mysql'),(2,'persona'); SELECT COUNT(*) FROM smoke_db.t; SELECT @@version")
        [[ $(sed -n 1p <<<"$out") == 2 ]] && break
        sleep 3
    done
    if [[ $(sed -n 1p <<<"$out") == 2 ]]; then pass "MySQL login (3306, TLS)" "2 rows, version $(sed -n 2p <<<"$out")"
    else bad "MySQL login (3306, TLS)" "${out:0:300}"; fi
    out=$(sql 3307 -e "SELECT GROUP_CONCAT(v ORDER BY id) FROM smoke_db.t; SELECT @@version")
    if [[ $(sed -n 1p <<<"$out") == mysql,persona ]]; then pass "MariaDB login (3307, TLS)" "read back, version $(sed -n 2p <<<"$out")"
    else bad "MariaDB login (3307, TLS)" "${out:0:300}"; fi
    # Bolt's default graph and AMQP's vhost / live in these databases.
    sql 3306 -e "CREATE DATABASE IF NOT EXISTS graph; CREATE DATABASE IF NOT EXISTS mq" >/dev/null

    say "node Service ports and the other protocols"
    out=$(k get svc sprigdb-node -o jsonpath='{range .spec.ports[*]}{.name}={.port} {end}')
    if [[ $out == "mysql=3306 mariadb=3307 http=8080 https=8443 mongo=27017 redis=6379 bolt=7687 kafka=9092 amqp=5672 amqps=5671 native=54726 " ]]; then
        pass "node Service publishes every toggle" "$out"
    else bad "node Service publishes every toggle" "$out"; fi
    out=$(k get statefulset sprigdb-node -o jsonpath='{range .spec.template.spec.containers[0].ports[*]}{.name}={.containerPort} {end}')
    [[ $out == *"amqps=5671"* && $out == *"bolt=7687"* && $out == *"native=54726"* && $out == *"raft=7404"* ]] && pass "node pod ports" "$out" || bad "node pod ports" "$out"
    out=$(in_js node /js/smoke.mjs "$svc" /ca/ca.crt "$login" "$(cat "$pw_file")" \
        '{"https":8443,"redis":6379,"bolt":7687,"kafka":9092,"amqps":5671}' 2>&1)
    printf '%s\n' "$out" | sed 's/^/      /'
    grep -q '^FAIL' <<<"$out" && fail=1
    grep -q '^PASS  Bolt' <<<"$out" && grep -q '^PASS  Kafka' <<<"$out" && grep -q '^PASS  AMQP' <<<"$out" &&
        pass "Bolt, Kafka and AMQP (TLS) clients" || bad "Bolt, Kafka and AMQP (TLS) clients"
    out=$(in_js node /js/amqp-plain.mjs "$svc" 5672 "$login" "$(cat "$pw_file")" 2>&1)
    if [[ $? == 0 ]]; then pass "AMQP 0-9-1 (plain, 5672)" "$out"; else bad "AMQP 0-9-1 (plain, 5672)" "$out"; fi
    node_addresses
}

# The node registers <pod>.sprigdb-node-pods.<ns>.svc: Kafka's metadata
# names it, and clients inside the cluster resolve it and verify it.
node_addresses() {
    say "node address: Kafka broker, KILL"
    local out host id i
    out=$(in_js node /js/smoke.mjs "$svc" /ca/ca.crt "$login" "$(cat "$pw_file")" '{"kafka":9092}' 2>&1 | grep 'Kafka')
    host=$(sed -n 's/.*brokers [0-9]*@\([^:,]*\):9092.*/\1/p' <<<"$out")
    if [[ $host =~ ^sprigdb-node-[0-$((nodes - 1))]\.sprigdb-node-pods\.$ns\.svc$ ]]; then pass "Kafka advertises the node's name" "$host"
    else bad "Kafka advertises the node's name" "${out:0:200}"; fi
    out=$(in_js node -e "const s=require('tls').connect({host:'$host',port:9092,ca:require('fs').readFileSync('/ca/ca.crt'),servername:'$host'},()=>{console.log(s.authorized?'verified':'not verified: '+s.authorizationError);s.end()});s.on('error',e=>{console.log(String(e));process.exit(1)})" 2>&1)
    [[ $out == verified ]] && pass "Kafka broker address: TLS, name verified" "$host:9092" || bad "Kafka broker address: TLS, name verified" "$out"
    # A statement in one session, killed from another.
    in_sql sh -c "rm -f /tmp/kill.out; nohup mariadb -h $svc -P 3307 -u $login -p$(cat "$pw_file") --ssl --ssl-ca=/ca/ca.crt --ssl-verify-server-cert -N -B -n -e 'SELECT CONNECTION_ID(); SELECT SLEEP(60)' >/tmp/kill.out 2>&1 &"
    for i in $(seq 1 20); do id=$(in_sql sh -c 'head -1 /tmp/kill.out 2>/dev/null'); [[ $id =~ ^[0-9]+$ ]] && break; sleep 0.5; done
    [[ $id =~ ^[0-9]+$ ]] || { bad "KILL QUERY from another session" "no connection id: $(in_sql cat /tmp/kill.out)"; return; }
    sleep 1
    out=$(sql 3307 -e "KILL QUERY $id")
    for i in $(seq 1 20); do [[ $(in_sql sh -c 'wc -l </tmp/kill.out') -ge 2 ]] && break; sleep 0.5; done
    if [[ $(in_sql sh -c 'wc -l </tmp/kill.out') -ge 2 ]]; then
        pass "KILL QUERY from another session" "connection $id's SLEEP(60) ended"
    else bad "KILL QUERY from another session" "KILL: ${out:0:200}; still running: $(in_sql cat /tmp/kill.out | tr '\n' ' ')"; fi
}

# --- mtls -------------------------------------------------------------------------

setting() { # <key>: the effective value at the DC's scope
    sprigctl -o json settings get "$1" --scope "dc:$dc" 2>/dev/null | jq -r '.value // .effective.value // empty' | tr -d '"'
}

# The node StatefulSet's updateStrategy is OnDelete: after an upgrade that
# changes its pod template, replace each pod still on the old revision, one
# at a time, as `sprigctl node rollout` would. Prints how many it replaced.
roll_nodes() {
    local rev pod n=0 i ok
    rev=$(k get statefulset sprigdb-node -o jsonpath='{.status.updateRevision}')
    for pod in $(k get pods -l app.kubernetes.io/component=node -o jsonpath='{.items[*].metadata.name}'); do
        [[ $(k get pod "$pod" -o jsonpath='{.metadata.labels.controller-revision-hash}') == "$rev" ]] && continue
        k delete pod "$pod" --wait=true >/dev/null || return 1
        ok=0
        for i in $(seq 1 100); do
            [[ $(k get pod "$pod" -o jsonpath='{.metadata.labels.controller-revision-hash}' 2>/dev/null) == "$rev" ]] &&
                k wait --for=condition=Ready "pod/$pod" --timeout=5s >/dev/null 2>&1 && { ok=1; break; }
            sleep 3
        done
        [[ $ok == 1 ]] || return 1
        n=$((n + 1))
    done
    echo "$n"
}

phase_mtls() {
    say "client certificates"
    local out v n
    # A value set by hand while the chart has no clientCa.
    sprigctl settings set listener.mariadb.client_cert optional --scope "dc:$dc" --reason smoke --yes >/dev/null 2>&1
    h upgrade sprigdb "$chart" "${values[@]}" "${image_values[@]}" --wait --timeout 10m >"$work/upgrade-noca.log" 2>&1 ||
        bad "helm upgrade without clientCa" "$(tail -3 "$work/upgrade-noca.log")"
    v=$(setting listener.mariadb.client_cert)
    if [[ $v == optional ]]; then pass "settings Job keeps a hand-set client_cert" "listener.mariadb.client_cert = optional after an upgrade"
    else bad "settings Job keeps a hand-set client_cert" "listener.mariadb.client_cert = '$v' (set optional by hand)"; fi
    sprigctl settings set listener.mariadb.client_cert off --scope "dc:$dc" --reason smoke --yes >/dev/null 2>&1

    h upgrade sprigdb "$chart" "${values[@]}" "${image_values[@]}" \
        --set gateway.clientTls.clientCa.secretName=smoke-client-ca \
        --set gateway.clientTls.clientCert.listeners.mysql=required \
        --wait --timeout 10m >"$work/upgrade-mtls.log" 2>&1 || { bad "helm upgrade with clientCa" "$(tail -3 "$work/upgrade-mtls.log")"; return 1; }
    pass "helm upgrade with clientCa, mysql required"
    # The client CA is a new mount on the node pod.
    if n=$(roll_nodes) && [[ $n -ge 1 ]]; then pass "node pod replaced for the client CA mount" "$n pod(s), OnDelete"
    else bad "node pod replaced for the client CA mount" "replaced ${n:-none}"; k get pods -o wide; fi
    for kv in "tls.bundles.default.client_ca_path=/etc/sprigdb/client-ca/ca.crt" listener.mysql.client_cert=required \
        listener.mariadb.client_cert=off listener.https.client_cert=off; do
        v=$(setting "${kv%%=*}")
        [[ $v == "${kv#*=}" ]] && pass "settings Job set ${kv%%=*}" "$v" || bad "settings Job set ${kv%%=*}" "got '$v', want ${kv#*=}"
    done
    # The node picks the settings up live; give it a few seconds. The rows
    # written before the pod was replaced must still be there.
    local i ok=0
    for i in $(seq 1 20); do
        out=$(sql 3306 --ssl-cert=/client/tls.crt --ssl-key=/client/tls.key -e "SELECT COUNT(*) FROM smoke_db.t")
        [[ $out == 2 ]] && { ok=1; break; }
        sleep 3
    done
    [[ $ok == 1 ]] && pass "3306 with a client certificate" "login works, 2 rows kept across the pod's replacement" || bad "3306 with a client certificate" "${out:0:300}"
    out=$(sql 3306 -e "SELECT 1")
    if [[ $out == 1 ]]; then bad "3306 without a client certificate" "login worked"
    else pass "3306 without a client certificate" "refused: $(grep -m1 ERROR <<<"$out" | cut -c1-90)"; fi
    out=$(sql 3306 --ssl-cert=/client/stranger.crt --ssl-key=/client/stranger.key -e "SELECT 1")
    if [[ $out == 1 ]]; then bad "3306 with an untrusted client certificate" "login worked"
    else pass "3306 with an untrusted client certificate" "refused: $(grep -m1 ERROR <<<"$out" | cut -c1-90)"; fi
    out=$(sql 3307 -e "SELECT 1")
    [[ $out == 1 ]] && pass "3307 (off) without a client certificate" "login works" || bad "3307 (off) without a client certificate" "${out:0:300}"

    # Back to no client certificates: modes off, CA kept for this upgrade.
    h upgrade sprigdb "$chart" "${values[@]}" "${image_values[@]}" \
        --set gateway.clientTls.clientCa.secretName=smoke-client-ca \
        --wait --timeout 10m >"$work/upgrade-off.log" 2>&1 || bad "helm upgrade, modes off" "$(tail -3 "$work/upgrade-off.log")"
    v=$(setting listener.mysql.client_cert)
    [[ $v == off ]] && pass "modes off with clientCa kept" "listener.mysql.client_cert = off" || bad "modes off with clientCa kept" "got '$v'"
}

# --- metrics ----------------------------------------------------------------------

metric_get() { # <ip> -> "HTTP <status>" and the /metrics body (from the labelled js pod)
    in_js node -e "fetch('http://$1:9180/metrics').then(async r=>{const t=await r.text();process.stdout.write('HTTP '+r.status+'\\n'+t)}).catch(e=>{console.error(String(e));process.exit(1)})"
}

phase_metrics() {
    say "telemetry Services and /metrics"
    local s ips ip body n
    for s in sprigdb-controller-pods sprigdb-node-pods sprigdb-worker-telemetry; do
        if ! k get svc "$s" >/dev/null 2>&1; then bad "Service $s" "missing"; continue; fi
        ips=$(k get endpointslices -l "kubernetes.io/service-name=$s" -o jsonpath='{range .items[*].endpoints[*]}{.addresses[0]} {end}')
        n=0
        for ip in $ips; do
            body=$(metric_get "$ip" 2>&1)
            if [[ $(head -1 <<<"$body") == "HTTP 200" ]]; then n=$((n + 1)); else bad "$s $ip /metrics" "${body:0:200}"; fi
        done
        [[ $n -gt 0 ]] && pass "$s /metrics" "$n pod(s) answer 200, $(grep -c '^# TYPE sprig_' <<<"$body") sprig_ families on the last" || bad "$s /metrics" "no endpoint answered"
    done
    # With monitoring.serviceMonitor off, only SprigDB's own pods reach a
    # controller's telemetry port.
    ip=$(k get pod sprigdb-controller-0 -o jsonpath='{.status.podIP}')
    if in_sql timeout 5 bash -c "</dev/tcp/$ip/9180" 2>/dev/null; then
        bad "controller 9180 closed to other pods (no ServiceMonitor)" "connected"
    else pass "controller 9180 closed to other pods (no ServiceMonitor)"; fi
}

# --- raft3 ------------------------------------------------------------------------

# A node pod's public Raft certificate (node.pem: its certificate and the
# issuing CA), copied to $work/raft3/<pod><suffix>.pem. Only node.pem and
# ca.pem are read here, never node-key.pem.
node_pem() { # <pod> [suffix]
    local f=$work/raft3/$1${2:-}.pem
    k exec "$1" -- cat /var/lib/sprigdb/raft-tls/node.pem >"$f" 2>/dev/null && [[ -s $f ]] && echo "$f"
}
pubkey_fp() { openssl x509 -noout -pubkey -in "$1" | openssl sha256 | awk '{print $NF}'; }
# A certificate's subject alternative names, sorted, on one line.
san_names() { openssl x509 -noout -ext subjectAltName -in "$1" 2>/dev/null | sed 1d | tr ',' '\n' | sed 's/^ *//;/^$/d' | sort | tr '\n' ' '; }
node_ep() { echo "http://sprigdb-node-$1.sprigdb-node-pods.$ns.svc:8080"; } # <ordinal>: its HTTP endpoint
# Unit <id> as the node at <endpoint> holds it: {voters, leader, committed,
# applied}; nothing when it doesn't hold it.
unit_at() {
    in_ctl sprigctl --endpoint "$1" -o json unit list 2>/dev/null |
        jq -c --argjson u "$2" '.units[]? | select(.unit == $u) | {voters: (.voters | sort), leader, committed, applied}' 2>/dev/null
}
# Unit <id> on every node: "<voters> <leader>" when all agree on voters
# 1,2,3 and a leader; otherwise what each said, and false.
unit_agreed() {
    local i u all=()
    for i in $(seq 0 $((nodes - 1))); do
        u=$(unit_at "$(node_ep "$i")" "$1")
        all+=("$(jq -r '"\(.voters | map(tostring) | join(",")) \(.leader)"' <<<"$u" 2>/dev/null)")
    done
    if [[ $(printf '%s\n' "${all[@]}" | sort -u | wc -l) -eq 1 && ${all[0]} =~ ^1,2,3\ [1-3]$ ]]; then
        echo "${all[0]}"
        return 0
    fi
    printf 'node %s: %s; ' 1 "${all[0]:-none}" 2 "${all[1]:-none}" 3 "${all[2]:-none}"
    return 1
}
# Every pod's log (all containers, and the last run's when it restarted)
# and every Kubernetes event, into <dir>.
save_logs() {
    local d=$1 p
    mkdir -p "$d"
    for p in $(k get pods -o jsonpath='{.items[*].metadata.name}'); do
        k logs "$p" --all-containers >"$d/$p.log" 2>&1
        k logs "$p" --all-containers --previous >"$d/$p.previous.log" 2>/dev/null || rm -f "$d/$p.previous.log"
    done
    "$KUBECTL" --kubeconfig "$kcfg" get events -A -o json >"$d/events.json" 2>&1
}
# Lines holding the CA key (any case) in the files of the given dirs. The
# key goes from the Secret into a variable and to grep through a pipe: it
# is never printed and never on a command line.
key_matches() {
    local key n=0 c f
    key=$(k get secret "$ca_key_secret" -o json | jq -r '.data["ca-key"]' | base64 -d)
    [[ ${#key} == 64 ]] || { echo "the key is ${#key} characters, not 64"; return 1; }
    for f in "$@"; do
        [[ -f $f ]] || continue
        c=$(grep -c -i -F -f <(printf '%s\n' "$key") "$f")
        n=$((n + c))
    done
    echo "$n"
}

# The writer: inserts rows 1, 2, ... into smoke_db.<table> (its fourth
# argument, w by default) through the node Service, one connection each,
# until /tmp/w.stop exists. /tmp/w.log has
# "ok <id> <sent ms> <acked ms>" per acknowledged row and "err <id> <sent
# ms> <ms> <message>" per failed one (its row may or may not be there).
writer_script() {
    cat <<'EOF'
h=$1 u=$2 p=$3 tb=${4:-w} i=0
rm -f /tmp/w.stop /tmp/w.log
while [ ! -f /tmp/w.stop ]; do
    i=$((i + 1))
    t0=$(date +%s%3N)
    if out=$(timeout 20 mariadb -h "$h" -P 3306 -u "$u" "-p$p" --ssl --ssl-ca=/ca/ca.crt --ssl-verify-server-cert \
        --connect-timeout=5 -N -B -e "INSERT INTO smoke_db.$tb VALUES ($i, $t0)" 2>&1); then
        echo "ok $i $t0 $(date +%s%3N)" >>/tmp/w.log
    else
        echo "err $i $t0 $(date +%s%3N) $(printf '%s' "$out" | tr -s '\n' ' ' | cut -c1-160)" >>/tmp/w.log
        sleep 0.2
    fi
done
echo done >>/tmp/w.log
EOF
}

raft3_fp=()

phase_raft3() {
    [[ $nodes == 3 ]] || { bad "raft3" "needs SMOKE_NODES=3"; return 1; }
    local r=$work/raft3 out got want i id pod f ok n c tid leader
    mkdir -p "$r"

    say "issued Raft certificates"
    ok=0
    for i in $(seq 1 60); do
        out=$(sprigctl -o json ca show 2>&1)
        got=$(jq -r '[.nodes[] | select(.requested and .key_matches and (.revoked | not) and .serial != "") | .node] | sort | map(tostring) | join(",")' <<<"$out" 2>/dev/null)
        [[ $got == 1,2,3 ]] && { ok=1; break; }
        sleep 2
    done
    printf '%s\n' "$out" >"$r/ca-show.json"
    if [[ $ok == 1 ]]; then
        pass "sprigctl ca show: nodes 1-3 certified" "CA key on the controller $(jq -r .enabled <<<"$out"), $(jq -r '.node_cert_seconds / 86400 | floor' <<<"$out")-day certificates, keys match"
    else bad "sprigctl ca show: nodes 1-3 certified" "certified '$got': ${out:0:300}"; fi
    for i in $(seq 0 $((nodes - 1))); do
        pod=sprigdb-node-$i id=$((i + 1))
        if ! f=$(node_pem "$pod"); then bad "$pod node.pem" "not readable"; continue; fi
        k exec "$pod" -- cat /var/lib/sprigdb/raft-tls/ca.pem >"$r/$pod-ca.pem" 2>/dev/null
        raft3_fp[i]=$(pubkey_fp "$f")
        got=$(san_names "$f")
        want=$(printf '%s\n' "DNS:node-$id" "DNS:$pod.sprigdb-node-pods.$ns.svc" | sort | tr '\n' ' ')
        if [[ $got == "$want" ]]; then pass "$pod certificate: node-$id and its pod only" "$got"
        else bad "$pod certificate: node-$id and its pod only" "names '$got', want '$want'"; fi
        if out=$(openssl verify -CAfile "$r/$pod-ca.pem" -untrusted "$f" "$f" 2>&1); then
            pass "$pod certificate chains to its ca.pem" "until $(openssl x509 -noout -enddate -in "$f" | cut -d= -f2), key sha256 ${raft3_fp[i]:0:16}"
        else bad "$pod certificate chains to its ca.pem" "$out"; fi
    done
    n=$(k get pods -l app.kubernetes.io/component=node -o json | jq --arg s "$ca_key_secret" '[.items[].spec.volumes[]? | select(.secret.secretName == $s)] | length')
    c=$(k get pods -l app.kubernetes.io/component=controller -o json | jq --arg s "$ca_key_secret" '[.items[].spec.volumes[]? | select(.secret.secretName == $s)] | length')
    if [[ $n == 0 && $c == 2 ]]; then pass "CA key Secret mounted on the controllers only" "2 controllers, 0 nodes"
    else bad "CA key Secret mounted on the controllers only" "controllers $c, nodes $n"; fi

    say "controller logs; the CA key in no log or event"
    save_logs "$r/logs-before"
    got=$(cat "$r/logs-before"/sprigdb-controller-*.log | grep 'internal CA: node certificate issued' |
        sed $'s/\x1b\\[[0-9;]*m//g' | grep -oE '(^|[ ,{])("node":|node=)[0-9]+' | grep -oE '[0-9]+$' | sort -un | tr '\n' ' ')
    n=$(cat "$r/logs-before"/sprigdb-controller-*.log | grep -c 'internal CA: node certificate issued')
    if [[ $got == "1 2 3 " ]]; then pass "controllers logged each certificate issued" "nodes $got($n lines)"
    else bad "controllers logged each certificate issued" "nodes '$got' ($n lines)"; fi
    n=$(key_matches "$r/logs-before"/*)
    c=$(ls "$r/logs-before" | wc -l | tr -d ' ')
    if [[ $n == 0 ]]; then pass "CA key in no pod log and no event" "0 matches in $c files"
    else bad "CA key in no pod log and no event" "$n matching lines in $c files"; fi

    say "Raft over TLS: nodes up, the tenant's unit"
    ok=0
    for i in $(seq 1 30); do
        out=$(sprigctl -o json node list 2>&1)
        n=$(jq '[.[] | select(.state == "active" and .ready == true)] | length' <<<"$out" 2>/dev/null)
        [[ $n == 3 ]] && { ok=1; break; }
        sleep 2
    done
    if [[ $ok == 1 ]]; then pass "sprigctl node list: 3 nodes up" "$(jq -c '[.[] | {id, state, ready}]' <<<"$out")"
    else bad "sprigctl node list: 3 nodes up" "${out:0:300}"; fi
    # Each Raft listener answers TLS with its issued certificate.
    for i in $(seq 0 $((nodes - 1))); do
        pod=sprigdb-node-$i id=$((i + 1))
        out=$(in_ctl sh -c "timeout 10 openssl s_client -connect $pod.sprigdb-node-pods.$ns.svc:7404 </dev/null 2>/dev/null | openssl x509 -noout -ext subjectAltName" 2>&1)
        if grep -qE "DNS:node-$id(,|$)" <<<"$out"; then pass "$pod Raft port: TLS, issued certificate" "$(sed 1d <<<"$out" | tr -s ' \n' ' ')"
        else bad "$pod Raft port: TLS, issued certificate" "${out:0:200}"; fi
    done
    out=$(sprigctl -o json tenant show "$tenant" 2>&1)
    tid=$(jq -r '[.tenant_id | .. | numbers][0] // (.tenant_id | tonumber?) // empty' <<<"$out" 2>/dev/null)
    [[ $tid =~ ^[0-9]+$ ]] || { bad "tenant $tenant's id" "${out:0:300}"; return 1; }
    ok=0
    for i in $(seq 1 30); do
        got=$(unit_agreed "$tid") && { ok=1; break; }
        sleep 2
    done
    if [[ $ok != 1 ]]; then bad "tenant $tenant's unit $tid: 3 voters, a leader" "$got"; return 1; fi
    leader=${got#* }
    pass "tenant $tenant's unit $tid: 3 voters, a leader" "voters ${got% *}, leader node $leader, all 3 nodes agree"

    say "leader kill: node $leader's pod deleted under a writer"
    out=$(sql 3306 -e "CREATE DATABASE IF NOT EXISTS smoke_db; DROP TABLE IF EXISTS smoke_db.w; CREATE TABLE smoke_db.w (id INT PRIMARY KEY, t BIGINT); SELECT 1")
    [[ $(tail -1 <<<"$out") == 1 ]] || { bad "table smoke_db.w" "${out:0:300}"; return 1; }
    writer_script | k exec -i smoke-sql -- sh -c 'cat >/tmp/writer.sh'
    in_sql sh -c "nohup bash /tmp/writer.sh $svc $login $(cat "$pw_file") >/dev/null 2>&1 &"
    ok=0
    for i in $(seq 1 60); do
        n=$(in_sql sh -c 'grep -c "^ok" /tmp/w.log 2>/dev/null')
        [[ ${n:-0} -ge 20 ]] && { ok=1; break; }
        sleep 1
    done
    if [[ $ok != 1 ]]; then
        bad "writer started" "$(in_sql tail -3 /tmp/w.log 2>&1)"
        in_sql touch /tmp/w.stop
        return 1
    fi
    pod=sprigdb-node-$((leader - 1))
    local uid0 uid t_kill t_back lp
    uid0=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
    # Its log to the end (the stop hands its units away).
    "$KUBECTL" --kubeconfig "$kcfg" -n "$ns" logs -f "$pod" --all-containers >"$r/$pod.deleted.log" 2>&1 &
    lp=$!
    t_kill=$(in_sql date +%s%3N)
    k delete pod "$pod" --wait=false >/dev/null
    ok=0
    for i in $(seq 1 150); do
        uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)
        [[ -n $uid && $uid != "$uid0" ]] && k wait --for=condition=Ready "pod/$pod" --timeout=5s >/dev/null 2>&1 && { ok=1; break; }
        sleep 2
    done
    t_back=$(in_sql date +%s%3N)
    kill "$lp" 2>/dev/null
    wait "$lp" 2>/dev/null
    if [[ $ok == 1 ]]; then pass "$pod deleted, back and ready" "$(((t_back - t_kill) / 1000)) s after the delete"
    else bad "$pod deleted, back and ready" "not ready after $(((t_back - t_kill) / 1000)) s"; k get pods -o wide; fi
    # It rejoins: all three agree on the unit again and it has applied
    # what it knows committed.
    ok=0
    for i in $(seq 1 60); do
        if got=$(unit_agreed "$tid"); then
            out=$(unit_at "$(node_ep $((leader - 1)))" "$tid")
            [[ $(jq -r '.applied >= .committed' <<<"$out" 2>/dev/null) == true ]] && { ok=1; break; }
        fi
        sleep 2
    done
    if [[ $ok == 1 ]]; then pass "node $leader rejoins the unit" "voters ${got% *}, leader now node ${got#* }; node $leader at $(jq -c '{committed, applied}' <<<"$out")"
    else bad "node $leader rejoins the unit" "$got ${out:0:200}"; fi
    # Writes go on a little longer, then stop.
    sleep 5
    in_sql touch /tmp/w.stop
    for i in $(seq 1 30); do in_sql sh -c 'tail -1 /tmp/w.log' | grep -qx 'done' && break; sleep 1; done
    in_sql cat /tmp/w.log >"$r/writer.log"
    local acked errs gap after
    read -r acked errs gap after <<<"$(awk -v k="$t_kill" '
        $1 == "ok" { n++; if ($4 > k) { a++; if (p && $4 - p > g) g = $4 - p } p = $4 }
        $1 == "err" && $4 > k { e++ }
        END { printf "%d %d %d %d\n", n, e, g, a }' "$r/writer.log")"
    if [[ $after -gt 0 && $gap -le $((${SMOKE_RAFT3_GAP:-60} * 1000)) ]]; then
        pass "writes resume after the leader's pod goes" "longest pause ${gap} ms; $after acked after the delete, $errs failed"
    else bad "writes resume after the leader's pod goes" "longest pause ${gap} ms, $after acked after the delete, $errs failed (limit ${SMOKE_RAFT3_GAP:-60} s)"; fi
    awk '$1 == "ok" {print $2}' "$r/writer.log" | sort >"$r/acked.txt"
    ok=0
    for i in $(seq 1 10); do
        out=$(sql 3306 -e "SELECT id FROM smoke_db.w")
        grep -qvE '^[0-9]+$' <<<"$out" || { ok=1; break; }
        sleep 3
    done
    printf '%s\n' "$out" | sort >"$r/read.txt"
    n=$(comm -23 "$r/acked.txt" "$r/read.txt" | wc -l | tr -d ' ')
    c=$(comm -13 "$r/acked.txt" "$r/read.txt" | wc -l | tr -d ' ')
    if [[ $ok == 1 && $n == 0 && $acked -gt 0 ]]; then
        pass "every acknowledged row read back" "$acked acknowledged, $(wc -l <"$r/read.txt" | tr -d ' ') read ($c from failed attempts), 0 missing"
    else bad "every acknowledged row read back" "$acked acknowledged, $n missing: $(comm -23 "$r/acked.txt" "$r/read.txt" | head -5 | tr '\n' ' ') ${out:0:200}"; fi
    # The same key: the pod's volume kept node-key.pem.
    if f=$(node_pem "$pod" .after); then
        got=$(pubkey_fp "$f")
        if [[ $got == "${raft3_fp[leader - 1]}" ]]; then pass "$pod back with the same key" "public key sha256 ${got:0:16}... before and after"
        else bad "$pod back with the same key" "before ${raft3_fp[leader - 1]:0:16}, after ${got:0:16}"; fi
        got=$(san_names "$f")
        [[ $got == *"DNS:node-$leader "* ]] && pass "$pod certificate after the restart" "$got" || bad "$pod certificate after the restart" "$got"
    else bad "$pod back with the same key" "node.pem not readable"; fi
    save_logs "$r/logs-after"
    n=$(key_matches "$r/logs-after"/* "$r/$pod.deleted.log")
    if [[ $n == 0 ]]; then pass "CA key in no log or event after the kill" "0 matches"
    else bad "CA key in no log or event after the kill" "$n matching lines"; fi
}

# --- hardkill ---------------------------------------------------------------------

# A pod's container "node" as its kind node's containerd runs it: "<kind
# node> <container id> <pid>" (the pid in the kind node's pid namespace).
node_container() { # <pod>
    local kn cid pid
    kn=$(k get pod "$1" -o jsonpath='{.spec.nodeName}') && [[ -n $kn ]] || return 1
    cid=$(docker exec "$kn" crictl ps -q --state running --name '^node$' \
        --label "io.kubernetes.pod.name=$1" --label "io.kubernetes.pod.namespace=$ns" 2>/dev/null | head -1)
    [[ -n $cid ]] || return 1
    pid=$(docker exec "$kn" crictl inspect -o go-template --template '{{.info.pid}}' "$cid" 2>/dev/null)
    [[ $pid =~ ^[0-9]+$ ]] || return 1
    echo "$kn $cid $pid"
}

phase_hardkill() {
    [[ $nodes == 3 ]] || { bad "hardkill" "needs SMOKE_NODES=3"; return 1; }
    local r=$work/hardkill out got i ok n c tid leader pod f fp kn cid pid comm r0 uid0 uid
    local t_kill t_ready t_join limit=${SMOKE_HARDKILL_READY:-120}
    mkdir -p "$r"
    [[ -d $work/raft3 ]] || mkdir -p "$work/raft3"

    say "hard kill: the unit's leader, SIGKILL under a writer"
    out=$(sprigctl -o json tenant show "$tenant" 2>&1)
    tid=$(jq -r '[.tenant_id | .. | numbers][0] // (.tenant_id | tonumber?) // empty' <<<"$out" 2>/dev/null)
    [[ $tid =~ ^[0-9]+$ ]] || { bad "tenant $tenant's id" "${out:0:300}"; return 1; }
    ok=0
    for i in $(seq 1 60); do
        got=$(unit_agreed "$tid") && { ok=1; break; }
        sleep 2
    done
    if [[ $ok != 1 ]]; then bad "unit $tid before the hard kill: 3 voters, a leader" "$got"; return 1; fi
    leader=${got#* }
    pod=sprigdb-node-$((leader - 1))
    pass "unit $tid before the hard kill: 3 voters, a leader" "voters ${got% *}, leader node $leader ($pod)"
    # Its key before (node.pem only, never node-key.pem).
    f=$(node_pem "$pod" .hk-before) && fp=$(pubkey_fp "$f") || { bad "$pod node.pem before the kill" "not readable"; return 1; }

    out=$(sql 3306 -e "CREATE DATABASE IF NOT EXISTS smoke_db; DROP TABLE IF EXISTS smoke_db.k; CREATE TABLE smoke_db.k (id INT PRIMARY KEY, t BIGINT); SELECT 1")
    [[ $(tail -1 <<<"$out") == 1 ]] || { bad "table smoke_db.k" "${out:0:300}"; return 1; }
    writer_script | k exec -i smoke-sql -- sh -c 'cat >/tmp/writer.sh'
    in_sql sh -c "nohup bash /tmp/writer.sh $svc $login $(cat "$pw_file") k >/dev/null 2>&1 &"
    ok=0
    for i in $(seq 1 60); do
        n=$(in_sql sh -c 'grep -c "^ok" /tmp/w.log 2>/dev/null')
        [[ ${n:-0} -ge 20 ]] && { ok=1; break; }
        sleep 1
    done
    if [[ $ok != 1 ]]; then
        bad "writer started (table k)" "$(in_sql tail -3 /tmp/w.log 2>&1)"
        in_sql touch /tmp/w.stop
        return 1
    fi

    # The leader's sprigdb process, found inside its kind node.
    if ! read -r kn cid pid <<<"$(node_container "$pod")" || [[ -z $pid ]]; then
        bad "$pod: its container's pid (crictl)" "not found"
        in_sql touch /tmp/w.stop
        return 1
    fi
    comm=$(docker exec "$kn" cat "/proc/$pid/comm" 2>/dev/null)
    if [[ $comm != sprigdb ]]; then
        bad "$pod: its container's pid (crictl)" "pid $pid on $kn is '$comm', not sprigdb"
        in_sql touch /tmp/w.stop
        return 1
    fi
    r0=$(k get pod "$pod" -o jsonpath='{.status.containerStatuses[?(@.name=="node")].restartCount}')
    uid0=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
    t_kill=$(date +%s%3N)
    if ! docker exec "$kn" kill -9 "$pid"; then
        bad "SIGKILL $pod's sprigdb" "kill -9 $pid on $kn failed"
        in_sql touch /tmp/w.stop
        return 1
    fi
    pass "SIGKILL $pod's sprigdb" "pid $pid in container ${cid:0:13} on $kn (restarts before: ${r0:-0})"
    # Back: the container restarted in the same pod, and the pod is Ready.
    ok=0
    for i in $(seq 1 $((limit + 60))); do
        n=$(k get pod "$pod" -o jsonpath='{.status.containerStatuses[?(@.name=="node")].restartCount}' 2>/dev/null)
        if [[ ${n:-0} -gt ${r0:-0} && $(k get pod "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null) == True ]]; then
            ok=1
            break
        fi
        sleep 1
    done
    t_ready=$(date +%s%3N)
    uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)
    hk_ready_ms=$((t_ready - t_kill))
    if [[ $ok == 1 && $hk_ready_ms -le $((limit * 1000)) ]]; then
        pass "$pod restarted and Ready" "$((hk_ready_ms / 1000)).$(printf '%03d' $((hk_ready_ms % 1000))) s after the SIGKILL (limit $limit s); restarts $r0 -> $n, $([[ $uid == "$uid0" ]] && echo 'same pod' || echo 'a new pod')"
    else
        bad "$pod restarted and Ready" "ready=$ok after $((hk_ready_ms / 1000)) s (limit $limit s), restarts ${r0:-0} -> ${n:-?}"
        k get pods -o wide
    fi
    # It rejoins: all three agree on the unit (voters 1,2,3, one leader)
    # and it has applied all it knows committed.
    ok=0
    for i in $(seq 1 90); do
        if got=$(unit_agreed "$tid"); then
            out=$(unit_at "$(node_ep $((leader - 1)))" "$tid")
            [[ $(jq -r '.committed > 0 and .applied == .committed' <<<"$out" 2>/dev/null) == true ]] && { ok=1; break; }
        fi
        sleep 2
    done
    t_join=$(date +%s%3N)
    if [[ $ok == 1 ]]; then pass "node $leader rejoins the unit" "$(((t_join - t_kill) / 1000)) s after the SIGKILL; voters ${got% *}, leader now node ${got#* }; node $leader at $(jq -c '{committed, applied}' <<<"$out")"
    else bad "node $leader rejoins the unit" "$got ${out:0:200}"; fi
    sleep 5
    in_sql touch /tmp/w.stop
    for i in $(seq 1 30); do in_sql sh -c 'tail -1 /tmp/w.log' | grep -qx 'done' && break; sleep 1; done
    in_sql cat /tmp/w.log >"$r/writer.log"
    # With the writes stopped: the node has applied what the leader
    # committed, and committed = applied on it.
    local lo
    ok=0
    for i in $(seq 1 15); do
        if got=$(unit_agreed "$tid"); then
            out=$(unit_at "$(node_ep $((leader - 1)))" "$tid")
            lo=$(unit_at "$(node_ep $((${got#* } - 1)))" "$tid")
            [[ $(jq -r '.applied == .committed' <<<"$out" 2>/dev/null) == true &&
                $(jq -r .applied <<<"$out") == $(jq -r .committed <<<"$lo") ]] && { ok=1; break; }
        fi
        sleep 2
    done
    if [[ $ok == 1 ]]; then pass "node $leader caught up after the writes" "node $leader $(jq -c '{committed, applied}' <<<"$out"), leader node ${got#* } $(jq -c '{committed, applied}' <<<"$lo")"
    else bad "node $leader caught up after the writes" "$got; node $leader ${out:0:120}; leader ${lo:0:120}"; fi

    local acked errs gap after
    read -r acked errs gap after <<<"$(awk -v k="$t_kill" '
        $1 == "ok" { n++; if ($4 > k) { a++; if (p && $4 - p > g) g = $4 - p } p = $4 }
        $1 == "err" && $4 > k { e++ }
        END { printf "%d %d %d %d\n", n, e, g, a }' "$r/writer.log")"
    if [[ $after -gt 0 && $gap -le $((${SMOKE_RAFT3_GAP:-60} * 1000)) ]]; then
        pass "writes resume after the SIGKILL" "longest pause ${gap} ms; $after acked after the kill, $errs failed attempts"
    else bad "writes resume after the SIGKILL" "longest pause ${gap} ms, $after acked after the kill, $errs failed (limit ${SMOKE_RAFT3_GAP:-60} s)"; fi
    awk '$1 == "ok" {print $2}' "$r/writer.log" | sort >"$r/acked.txt"
    ok=0
    for i in $(seq 1 10); do
        out=$(sql 3306 -e "SELECT id FROM smoke_db.k")
        grep -qvE '^[0-9]+$' <<<"$out" || { ok=1; break; }
        sleep 3
    done
    printf '%s\n' "$out" | sort >"$r/read.txt"
    n=$(comm -23 "$r/acked.txt" "$r/read.txt" | wc -l | tr -d ' ')
    c=$(comm -13 "$r/acked.txt" "$r/read.txt" | wc -l | tr -d ' ')
    if [[ $ok == 1 && $n == 0 && $acked -gt 0 ]]; then
        pass "every acknowledged row read back (hard kill)" "$acked acknowledged, $(wc -l <"$r/read.txt" | tr -d ' ') read ($c from failed attempts), 0 missing"
    else bad "every acknowledged row read back (hard kill)" "$acked acknowledged, $n missing: $(comm -23 "$r/acked.txt" "$r/read.txt" | head -5 | tr '\n' ' ') ${out:0:200}"; fi
    # The same key: node-key.pem stayed on the pod's volume.
    if f=$(node_pem "$pod" .hk-after); then
        got=$(pubkey_fp "$f")
        if [[ $got == "$fp" ]]; then pass "$pod back with the same key (hard kill)" "public key sha256 ${got:0:16}... before and after"
        else bad "$pod back with the same key (hard kill)" "before ${fp:0:16}, after ${got:0:16}"; fi
    else bad "$pod back with the same key (hard kill)" "node.pem not readable"; fi
    # Logs: the killed run's and the restarted one's. raft-engine's
    # "Truncating log file due to broken batch" is expected after a restart
    # (the zero-filled tail it allocates ahead): counted, not a failure.
    k logs "$pod" -c node --previous >"$r/$pod.killed.log" 2>&1
    k logs "$pod" -c node >"$r/$pod.restarted.log" 2>&1
    n=$(grep -c 'Truncating log file due to broken batch' "$r/$pod.restarted.log")
    c=$(grep -c ' ERROR ' "$r/$pod.restarted.log")
    pass "$pod restarted log" "$(wc -l <"$r/$pod.restarted.log" | tr -d ' ') lines; raft-engine tail truncation (expected): $n; ERROR lines: $c"
    save_logs "$r/logs-after"
    n=$(key_matches "$r/logs-after"/* "$r/$pod.killed.log")
    if [[ $n == 0 ]]; then pass "CA key in no log or event after the hard kill" "0 matches"
    else bad "CA key in no log or event after the hard kill" "$n matching lines"; fi
}

# --- run --------------------------------------------------------------------------

cleanup() {
    if [[ $created_cluster == 1 && ${SMOKE_KEEP:-0} != 1 ]]; then
        "$KIND" delete cluster --name "$cluster" >/dev/null 2>&1
        # The workers' files there belong to root: delete them from a
        # container (the kind node image is at hand).
        if [[ -n $kind_data && -d $kind_data/$cluster ]]; then
            docker run --rm -v "$kind_data:/d" --entrypoint /bin/rm "$node_image" -rf "/d/$cluster" >/dev/null 2>&1
        fi
    fi
}
trap cleanup EXIT

printf 'smoke: cluster %s, image %s, work %s\n' "$cluster" "$image" "$work"
image_values=(--set "image.repository=${image%:*}" --set "image.tag=${image##*:}")
if [[ " $phases " != *" install "* ]] && [[ $phases != lint ]]; then
    "$KIND" get kubeconfig --name "$cluster" >"$kcfg" 2>/dev/null || die "no kind cluster $cluster (run the install phase)"
fi
for p in lint install admin clients raft3 hardkill mtls metrics; do
    want "$p" || continue
    "phase_$p" || fail=1
done
say "result: $([[ $fail == 0 ]] && echo PASS || echo FAIL)"
exit $fail
