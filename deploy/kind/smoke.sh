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
#             gateway Deployment), and the render-time refusals.
#   install   kind cluster, image, certificates (the node's Raft
#             certificate too), then helm install with values-smoke.yaml
#             (TLS on, every optional listener on, one engine node, two
#             controllers).
#   admin     the controller StatefulSet and its headless Service, each
#             controller's registered Admin address, HTTPS with
#             `sprigctl --ca-file`, the NetworkPolicy on the Admin port;
#             the engine node StatefulSet and the node in the registry.
#   clients   a tenant and its login made with sprigctl (as
#             tools/live/stack.sh makes them), logins on the MySQL and
#             MariaDB ports, the node Service's ports, and REST, gRPC,
#             Redis, Bolt, Kafka and AMQP (TLS and plain) clients; Kafka's
#             broker address and a KILL from another session.
#   mtls      helm upgrade with a client CA and client_cert required on the
#             MySQL port: with a client certificate a login works, without
#             one it is refused; a hand-set client_cert survives an upgrade
#             without clientCa. The node pod is replaced by hand for the new
#             mounts (the StatefulSet's updateStrategy is OnDelete), and the
#             data is still there after.
#   metrics   the controller, node and worker telemetry Services and each
#             pod's /metrics.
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
#   SMOKE_CLUSTER   kind cluster name (sprigdb-smoke); created when missing,
#                   deleted at the end unless SMOKE_KEEP=1 or it existed.
#   SMOKE_IMAGE     the SprigDB image (sprigdb:kind-smoke).
#   SMOKE_BUILD     1: build SMOKE_IMAGE when it is missing.
#   SMOKE_BIN       for SMOKE_BUILD: a directory with release builds of
#                   sprigdb and sprigctl (unset: build.sh runs cargo here).
#   SMOKE_NODE_IMAGE kind's node image (kindest/node:v1.36.4).
#   SMOKE_NODE_MEMORY cap on the kind node container (6g).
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
cluster=${SMOKE_CLUSTER:-sprigdb-smoke}
image=${SMOKE_IMAGE:-sprigdb:kind-smoke}
node_image=${SMOKE_NODE_IMAGE:-kindest/node:v1.36.4}
phases=${SMOKE_PHASES:-lint install admin clients mtls metrics}
work=${SMOKE_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/sprig-kind-smoke.XXXXXX")}
mkdir -p "$work"
ns=sprigdb
dc=kind1
chart=$repo/charts/sprigdb
values=$here/values-smoke.yaml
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
    if out=$("$HELM" lint --strict "$chart" -f "$values" 2>&1); then pass "helm lint --strict (values-smoke.yaml)"; else bad "helm lint --strict (values-smoke.yaml)" "$out"; fi
    if "$HELM" template t "$chart" -n "$ns" >"$work/default.out" 2>&1; then
        pass "helm template (defaults)" "$(grep -c '^kind:' "$work/default.out") objects"
    else bad "helm template (defaults)" "$(cat "$work/default.out")"; fi
    if "$HELM" template t "$chart" -n "$ns" -f "$all" >"$work/all-on.out" 2>&1; then
        local ports n
        ports=$(awk '/^kind: Service$/{s=1} s&&/name: sprigdb-gateway$/{g=1} g&&/port:/{print} /^---/{s=0;g=0}' "$work/all-on.out" | grep -c port)
        n=$(grep -c 'client_cert' "$work/all-on.out")
        if [[ $ports == 10 && $n == 10 ]]; then pass "helm template (all listeners, clientTls)" "10 Service ports, 10 client_cert settings"
        else bad "helm template (all listeners, clientTls)" "Service ports $ports, client_cert settings $n (want 10, 10)"; fi
    else bad "helm template (all listeners, clientTls)" "$(cat "$work/all-on.out")"; fi
    # The engine nodes take the gateway Deployment's place: their Service
    # publishes every listener, their pods mount the client certificate,
    # and their certificate names each pod's registered address.
    if "$HELM" template sprigdb "$chart" -n "$ns" -f "$values" >"$work/smoke.out" 2>&1; then
        local sts nsvc cert why=()
        sts=$(rendered "$work/smoke.out" StatefulSet sprigdb-node)
        nsvc=$(rendered "$work/smoke.out" Service sprigdb-node | grep -c 'port:')
        cert=$(rendered "$work/smoke.out" Certificate sprigdb-node-tls)
        [[ -n $sts ]] || why+=("no StatefulSet sprigdb-node")
        grep -q 'name: client-tls' <<<"$sts" || why+=("node pods without client-tls")
        [[ -z $(rendered "$work/smoke.out" Deployment sprigdb-gateway) ]] || why+=("a gateway Deployment")
        [[ $nsvc == 10 ]] || why+=("Service sprigdb-node has $nsvc ports (want 10)")
        grep -q "\*.sprigdb-node-pods.$ns.svc" <<<"$cert" || why+=("no Certificate sprigdb-node-tls naming *.sprigdb-node-pods")
        if [[ ${#why[@]} == 0 ]]; then pass "helm template (values-smoke.yaml)" "node StatefulSet, 10 Service ports, node certificate, no gateway Deployment"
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
    rendered=$("$HELM" template sprigdb "$dir" -n "$ns" -f "$values" --show-only templates/certificates.yaml) || die "render certificates"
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
    "$KIND" load docker-image --name "$cluster" "$1" >/dev/null 2>&1 && return 0
    local platform
    platform=$(docker image inspect -f '{{.Os}}/{{.Architecture}}' "$1") || return 1
    docker save --platform "$platform" -o "$work/image.tar" "$1" &&
        "$KIND" load image-archive --name "$cluster" "$work/image.tar" >/dev/null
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
        cat >"$work/kind.yaml" <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    # The chart's etcd spreads over zones (DoNotSchedule).
    labels: {topology.kubernetes.io/zone: kind-a}
EOF
        "$KIND" create cluster --name "$cluster" --image "$node_image" --config "$work/kind.yaml" \
            --kubeconfig "$kcfg" --wait 180s || die "kind create cluster"
        created_cluster=1
        docker update --memory "${SMOKE_NODE_MEMORY:-6g}" --memory-swap "${SMOKE_NODE_MEMORY:-6g}" \
            "$cluster-control-plane" >/dev/null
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
    # Raft's mutual TLS (node.raftTlsSecret): node 1's certificate names
    # it node-1 (its first DNS name).
    sign "$work/raft-node-1" "/CN=node-1" "DNS:node-1"
    k create secret generic sprigdb-node-raft-tls --from-file=ca.pem="$work/ca.crt" \
        --from-file=node.pem="$work/raft-node-1.crt" --from-file=node-key.pem="$work/raft-node-1.key" \
        --dry-run=client -o yaml | k apply -f - >/dev/null
    k create secret generic smoke-client-ca --from-file=ca.crt="$work/client-ca.crt" --dry-run=client -o yaml | k apply -f - >/dev/null
    k create secret generic smoke-client-cert --from-file=tls.crt="$work/client.crt" --from-file=tls.key="$work/client.key" \
        --from-file=stranger.crt="$work/stranger.crt" --from-file=stranger.key="$work/stranger.key" \
        --dry-run=client -o yaml | k apply -f - >/dev/null
    k create configmap smoke-js --from-file=smoke.mjs="$here/smoke.mjs" \
        --from-file=amqp-plain.mjs="$here/amqp-plain.mjs" --dry-run=client -o yaml | k apply -f - >/dev/null

    say "helm install"
    local t0=$SECONDS
    if h upgrade --install sprigdb "$chart" -f "$values" "${image_values[@]}" --wait --timeout 10m >"$work/install.log" 2>&1; then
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
    if [[ $kind == sprigdb-node-pods/1/1 ]]; then pass "node StatefulSet" "serviceName sprigdb-node-pods, 1/1 ready"
    else bad "node StatefulSet" "$kind"; fi
    if k get deployment sprigdb-gateway >/dev/null 2>&1; then bad "no gateway Deployment" "still there"; else pass "no gateway Deployment"; fi
    # The node registers for placement and reports ready.
    local ok=0
    for i in $(seq 1 30); do
        out=$(sprigctl -o json node list 2>&1)
        jq -e '.[] | select(.id == 1 and .state == "active" and .ready == true)' <<<"$out" >/dev/null 2>&1 && { ok=1; break; }
        sleep 2
    done
    if [[ $ok == 1 ]]; then pass "node 1 in the registry" "$(jq -c '.[] | select(.id == 1) | {id, state, ready, version}' <<<"$out")"
    else bad "node 1 in the registry" "${out:0:300}"; fi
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
    if [[ $out == "mysql=3306 mariadb=3307 http=8080 https=8443 mongo=27017 redis=6379 bolt=7687 kafka=9092 amqp=5672 amqps=5671 " ]]; then
        pass "node Service publishes every toggle" "$out"
    else bad "node Service publishes every toggle" "$out"; fi
    out=$(k get statefulset sprigdb-node -o jsonpath='{range .spec.template.spec.containers[0].ports[*]}{.name}={.containerPort} {end}')
    [[ $out == *"amqps=5671"* && $out == *"bolt=7687"* && $out == *"raft=7404"* ]] && pass "node pod ports" "$out" || bad "node pod ports" "$out"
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
    if [[ $host == sprigdb-node-0.sprigdb-node-pods.$ns.svc ]]; then pass "Kafka advertises the node's name" "$host"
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
    h upgrade sprigdb "$chart" -f "$values" "${image_values[@]}" --wait --timeout 10m >"$work/upgrade-noca.log" 2>&1 ||
        bad "helm upgrade without clientCa" "$(tail -3 "$work/upgrade-noca.log")"
    v=$(setting listener.mariadb.client_cert)
    if [[ $v == optional ]]; then pass "settings Job keeps a hand-set client_cert" "listener.mariadb.client_cert = optional after an upgrade"
    else bad "settings Job keeps a hand-set client_cert" "listener.mariadb.client_cert = '$v' (set optional by hand)"; fi
    sprigctl settings set listener.mariadb.client_cert off --scope "dc:$dc" --reason smoke --yes >/dev/null 2>&1

    h upgrade sprigdb "$chart" -f "$values" "${image_values[@]}" \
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
    h upgrade sprigdb "$chart" -f "$values" "${image_values[@]}" \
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

# --- run --------------------------------------------------------------------------

cleanup() {
    if [[ $created_cluster == 1 && ${SMOKE_KEEP:-0} != 1 ]]; then
        "$KIND" delete cluster --name "$cluster" >/dev/null 2>&1
    fi
}
trap cleanup EXIT

printf 'smoke: cluster %s, image %s, work %s\n' "$cluster" "$image" "$work"
image_values=(--set "image.repository=${image%:*}" --set "image.tag=${image##*:}")
if [[ " $phases " != *" install "* ]] && [[ $phases != lint ]]; then
    "$KIND" get kubeconfig --name "$cluster" >"$kcfg" 2>/dev/null || die "no kind cluster $cluster (run the install phase)"
fi
for p in lint install admin clients mtls metrics; do
    want "$p" || continue
    "phase_$p" || fail=1
done
say "result: $([[ $fail == 0 ]] && echo PASS || echo FAIL)"
exit $fail
