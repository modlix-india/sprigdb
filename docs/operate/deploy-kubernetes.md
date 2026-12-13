---
title: Deploy on Kubernetes
audience: [operator]
sidebar:
  order: 2
---

# Deploy on Kubernetes

The Helm chart in `charts/sprigdb/` installs one SprigDB data centre into one Kubernetes cluster. Install it once per data centre, each in its own Kubernetes cluster.

Every install has etcd, the controllers, a gateway Deployment and workers. Tenants' data lives on the storage-engine nodes, a part of the chart that is off by default: turn it on with `node.enabled: true` (see [Storage-engine nodes](#storage-engine-nodes)). The rest of this page, from [Before you install](#before-you-install) on, describes the parts every install has.

## Storage-engine nodes

With `node.enabled: true` the chart adds a StatefulSet, `sprigdb-node`, of storage-engine nodes. Each pod is one `sprigdb gateway` with its data on a local volume; its Raft id is its ordinal plus one, and it finds its peers by their stable pod names in the headless Service `sprigdb-node-pods`. Each tenant's unit is placed on three nodes in distinct failure domains (`SPRIGDB_ENGINE_PLACEMENT=on`).

| Value | Default | Meaning |
|---|---|---|
| `node.enabled` | `false` | Install the engine nodes |
| `node.replicas` | `5` | Nodes |
| `node.raftPort` | `7404` | The Raft port |
| `node.engineMb` | `4096` | The engine's memory per node, in MiB |
| `node.failureDomain` | empty | The failure domain every pod reports; empty, each node is its own (rely on the chart's zone anti-affinity, or install one release per zone) |
| `node.storage` | `{size: 1Ti, storageClassName: local-nvme}` | Each node's volume |
| `node.resources` | `{requests: {cpu: "8", memory: 64Gi}}` | Each node's resources |
| `node.terminationGracePeriodSeconds` | `120` | Long enough for a stopping node to hand the units it leads to other voters and drain its sessions |
| `node.service` | `{type: LoadBalancer}` | The client Service |
| `node.raftTls.mode` | `auto` | With `tls.enabled`, where each node's Raft certificate comes from: `secret` (one shared Secret, so one replica), `issued` (each node's own, from the controllers' internal CA) or `auto` (`secret` for one replica, `issued` for more). See [Raft certificates](#raft-certificates) |
| `node.raftTls.caKeySecret`, `.caKeyKey` | `""`, `ca-key` | In issued mode: the Secret, and its key, holding the internal CA key (64 hex characters). Required: without it the chart refuses to render |
| `node.raftTlsSecret` | `sprigdb-node-raft-tls` | In secret mode: the Secret with `ca.pem`, `node.pem` and `node-key.pem`; the certificate names the node `node-<raft id>` |
| `node.encryption.kekSecret` | empty | A Secret holding the key-encryption key (64 hexadecimal characters) under `node.encryption.kekKey` (`kek`). Mounted read-only and named by `SPRIGDB_KEK_FILE`. Empty: the nodes refuse to start, unless `node.encryption.devKek` |
| `node.encryption.devKek` | `false` | Without `kekSecret`, nodes refuse to start; `true` lets each keep a development key beside its data (kind and other development clusters only) |
| `node.encryption.backupKeySecret` | empty | A Secret holding the backup key (64 hexadecimal characters) under `node.encryption.backupKeyKey` (`backup-key`), named by `SPRIGDB_BACKUP_KEY_FILE`. Empty: each node makes its own, and nodes can't restore each other's backups |

### Encryption keys

Every node encrypts its data ([Encryption at rest](../security/encryption-at-rest.md)). Give all the nodes of a data centre the same two keys from Secrets, made once:

```sh
kubectl -n sprigdb create secret generic sprigdb-kek --from-literal=kek="$(openssl rand -hex 32)"
kubectl -n sprigdb create secret generic sprigdb-backup-key --from-literal=backup-key="$(openssl rand -hex 32)"
helm upgrade --install sprigdb charts/sprigdb -n sprigdb --reuse-values \
  --set node.encryption.kekSecret=sprigdb-kek \
  --set node.encryption.backupKeySecret=sprigdb-backup-key
```

Keep a copy of both keys outside the cluster, apart from the backups: losing the key-encryption key loses every node's data, and losing the backup key loses every backup. Set them before the nodes first start; a node whose data was encrypted with its development key won't open with another one.

### Raft certificates

Raft traffic between engine nodes uses mutual TLS, and a node accepts a peer only for the Raft id its certificate names (`node-<raft id>`). So every node needs a certificate of its own.

With more than one replica the chart uses issued certificates:

- Each node makes its private key (P-256) in `/var/lib/sprigdb/raft-tls` on its own data volume. The key never leaves the volume: the node publishes only the public half.
- The DC leader's controller signs it with the internal CA. The certificate names `node-<raft id>` and the pod's DNS name, `<pod>.sprigdb-node-pods.<namespace>.svc`. It never signs a name of the form `node-<n>` that a node asks for, so no node can claim another's id.
- The CA key comes only from `node.raftTls.caKeySecret`, mounted read-only into the controllers. Make it once, for example `kubectl -n sprigdb create secret generic sprigdb-internal-ca-key --from-literal=ca-key=$(openssl rand -hex 32)`, and set `node.raftTls.caKeySecret: sprigdb-internal-ca-key`.
- **Back the CA key Secret up.** It seals the internal CA's own keys in etcd: without it no node gets a new certificate, and replacing it means re-keying the data centre.

Lifetimes and rotation:

| Certificate | Lifetime | Renewal |
|---|---|---|
| Node | 30 days (`SPRIGDB_CA_NODE_CERT_SECONDS`) | Re-issued for the same key when a third of its life is left; the node swaps the files and its Raft connections pick up the new certificate, with no restart |
| The DC's issuing CA | 2 years | Re-made 90 days before it expires; nodes get certificates from the new one at their next renewal |
| The root | 10 years | Kept in etcd, sealed under the CA key |

A node removed with `sprigctl node remove` has its certificates revoked: the other nodes drop its connections and refuse it from then on. A restarted pod keeps its key on its volume, so it keeps its certificate. `sprigctl ca show` lists the CAs and every node's certificate; `sprigctl ca renew <node>`, `revoke <node>` and `readmit <node>` act on one node (see [sprigctl](../tools/sprigctl.md)).

With one replica, `auto` keeps the shared Secret, `node.raftTlsSecret`, as before.

Pods are spread over hosts (required) and zones (preferred). The StatefulSet's update strategy is `OnDelete`, so whoever drives an upgrade replaces pods one at a time, for example with `sprigctl node rollout`. A stopping pod hands the units it leads to other voters on `SIGTERM`. A pod gone longer than `replication.dead_node_minutes` has its units copied to the other nodes.

The chart's smoke test covers one engine node, and three engine nodes with issued Raft certificates (see [What has been tested on a cluster](#what-has-been-tested-on-a-cluster)).

## Before you install

You need:

| Requirement | Why |
|---|---|
| Kubernetes 1.27 or later | the chart's `kubeVersion` |
| Helm 3 | |
| cert-manager | issues every role's certificate (with `tls.enabled`, the default) |
| trust-manager | publishes the CA bundle every pod trusts, as a ConfigMap (with `tls.enabled`) |
| A cert-manager `ClusterIssuer` for this DC | named in `tls.issuerRef` |
| A `sprigdb` image in a registry the cluster can pull from | named in `image.repository` and `image.tag` |
| A storage class for etcd's and the engine nodes' volumes | |

The chart installs neither cert-manager nor trust-manager. The image needs `sprigdb` and `sprigctl` in `/usr/bin/` and a `/bin/sh`, which the pods start the binary through: build both binaries for Linux (`cargo build --release -p sprigdb -p sprigctl`), copy them into a small Debian-based image with CA certificates, push it, and set `image.repository` and `image.tag` to it.

## What the chart installs

| Resource | Name | Notes |
|---|---|---|
| StatefulSet and headless Service | `sprigdb-etcd-dc` | The DC tier: `etcd.replicas` members spread across zones, mutual TLS, a volume of `etcd.storage` each |
| StatefulSet and Service | `sprigdb-etcd-global` | This DC's member of the global tier, when `global.voter.enabled` |
| CronJob | `sprigdb-etcd-defrag` | Defragments each DC-tier member in turn, on `etcd.defrag.schedule` |
| StatefulSet and Service | `sprigdb-controller` | Admin API on 7480, internal port 7400 (permits and peer pings), telemetry on 9180. Pods are `sprigdb-controller-0`, `-1`, ...; they start in parallel and elect a leader through etcd |
| Headless Service | `sprigdb-controller-pods` | One DNS name per controller pod, published before the pod is ready. Each controller registers `<pod>.sprigdb-controller-pods.<namespace>.svc:7480` as its Admin address, where gateways forward Admin calls to the leader. Also the controllers' telemetry port, 9180 |
| Deployment, HorizontalPodAutoscaler and Service | `sprigdb-gateway` | Client ports 3306, 3307, 27017, 6379, 8080 and 8443; peer port 7403 |
| Headless Service | `sprigdb-gateway-pods` | One DNS name per gateway pod, `<pod IP with dashes>.sprigdb-gateway-pods.<namespace>.svc`, published before the pod is ready. Each gateway registers that name, so Kafka clients, other gateways (cross-gateway `KILL`, drains, transaction forwarding, queue and pub/sub relays on 7403) and workers can reach it; the gateway certificate covers it |
| Service | `sprigdb-gateway-health` | The gateways' telemetry port, 9180 |
| Deployment | `sprigdb-worker` | Background jobs |
| Headless Service | `sprigdb-worker-telemetry` | The workers' telemetry port, 9180 |
| ConfigMaps | `sprigdb-controller`, `-gateway`, `-worker` | Each role's `sprigdb.toml` |
| Secret | `sprigdb-admin-token` | The Admin API's bearer token, generated once and kept across upgrades and uninstalls |
| cert-manager Certificates | `sprigdb-<role>-tls` | One per role (below) |
| Job | `sprigdb-settings-<revision>` | After every install and upgrade: registers the DC with its tags and applies `settings` |
| PodDisruptionBudgets | etcd, controller, gateway | `maxUnavailable: 1` each |
| NetworkPolicies | `sprigdb-etcd-dc`, `sprigdb-controller` | With `networkPolicy.enabled`. With `monitoring.serviceMonitor` too, the controllers' port 9180 is open to any source, so Prometheus can scrape it wherever it runs |
| ServiceMonitor | `sprigdb` | With `monitoring.serviceMonitor` |

Every SprigDB pod runs as a non-root user (65532) with a read-only root file system, no privilege escalation, all capabilities dropped and the `RuntimeDefault` seccomp profile. No pod mounts a service-account token. Readiness probes use `/readyz` and liveness probes `/healthz` on port 9180.

## Values

| Value | Type | Default | Meaning |
|---|---|---|---|
| `dc.id` | string | `fra1` | The data centre's id: lowercase letters, digits and hyphens, starting with a letter, at most 32 characters |
| `dc.tags` | map | `{jurisdiction: EU, country: DE}` | Tags the settings Job registers the DC with |
| `deploymentId` | string | an example UUID | The deployment's id; the same in every DC |
| `global.endpoints` | list | two example URLs | The global tier's client URLs (`[meta] global_seeds`) |
| `global.voter.enabled` | bool | `true` | Run this DC's global-tier etcd member |
| `global.voter.advertise` | string | an example name | The name other DCs reach this DC's global member at |
| `etcd.replicas` | int | `3` | DC-tier members: 1, 3 or 5 |
| `etcd.storage` | string | `20Gi` | Volume per member |
| `etcd.image` | string | `quay.io/coreos/etcd:v3.6.5` | |
| `etcd.autoCompaction` | object | `{mode: periodic, retention: 1h}` | Keeps one hour of revisions; without it etcd's database grows with every write |
| `etcd.defrag.enabled` | bool | `true` | The defrag CronJob |
| `etcd.defrag.schedule` | string | `17 3 * * *` | Cron schedule |
| `etcd.defrag.clientSecret` | string | `""` | A TLS Secret whose certificate's CN is `root`, needed when etcd authentication is on; empty uses the DC tier's own certificate |
| `controller.replicas` | int | `3` | One leads the DC; the others stand by and serve permits |
| `controller.globalCandidate` | bool | `true` | Whether these controllers may lead the global tier |
| `controller.adminApi.tlsSecret` | string | `""` | A `kubernetes.io/tls` Secret for the Admin API; its names must include `sprigdb-controller.<namespace>.svc` and `*.sprigdb-controller-pods.<namespace>.svc`. Empty: the controller's own certificate, which covers both |
| `controller.adminApi.allowPlain` | bool | `false` | Allow a plain-HTTP Admin API when `tls.enabled` is `false`. Development only; without it such an install is refused |
| `controller.bootstrap` | bool | `false` | Set `true` in the deployment's first DC only: its controllers write the deployment id, its DC record and the tenant id counter once. Without it, controllers wait for another DC to bootstrap |
| `gateway.autoscaling.minReplicas` | int | `3` | |
| `gateway.autoscaling.maxReplicas` | int | `30` | |
| `gateway.autoscaling.targetCPUUtilizationPercentage` | int | `60` | The autoscaler's CPU target |
| `gateway.service.type` | string | `LoadBalancer` | `LoadBalancer`, `NodePort` or `ClusterIP` |
| `gateway.listeners.<name>.enabled` | bool | `false` (`native`: `true`) | Turns on an optional client listener: `mongo`, `redis`, `bolt`, `kafka`, `amqp` (without TLS), `amqps` (over TLS) or `native` (the [SprigDB native protocol](../connect/native.md), TLS required). See [Client listeners and TLS](#client-listeners-and-tls) |
| `gateway.listeners.<name>.port` | int | 27017, 6379, 7687, 9092, 5672, 5671, 54726 | The listener's port, in the same order |
| `gateway.clientTls.secretName` | string | `""` | A `kubernetes.io/tls` Secret with the certificate clients see. Empty: nothing is mounted |
| `gateway.clientTls.mountPath` | string | `/etc/sprigdb/client-tls` | Where that Secret is mounted in the gateways |
| `gateway.clientTls.clientCert.default` | string | `"off"` | Client certificates on every TLS listener (`mysql`, `mariadb`, `https`, `mongo`, `redis`, `bolt`, `kafka`, `amqps`, `native`): `"off"`, `optional` or `required`. Quote `"off"`; a bare `off` is read as false, which the chart also treats as off. See [Client certificates](#client-certificates) |
| `gateway.clientTls.clientCert.listeners.<name>` | string | none | One listener's mode, overriding `default`. The only way to set `http` and `amqp`, whose TLS is off by default |
| `gateway.clientTls.clientCa.secretName`, `.configMap` | string | `""` | A Secret, or a ConfigMap (such as a trust-manager bundle), holding the PEM CAs that sign client certificates. Required when any listener isn't off. Without it, the chart leaves the client-certificate settings alone |
| `gateway.clientTls.clientCa.key` | string | `ca.crt` | The file in that Secret or ConfigMap |
| `gateway.clientTls.clientCa.mountPath` | string | `/etc/sprigdb/client-ca` | Where it is mounted in the gateways |
| `worker.replicas` | int | `2` | |
| `tls.enabled` | bool | `true` | `false` is for development only: no Certificates, etcd and the roles without TLS. It also needs `controller.adminApi.allowPlain: true` |
| `tls.issuerRef` | object | `{kind: ClusterIssuer, name: sprig-fra1-ca}` | The issuer of every certificate |
| `tls.bundleConfigMap` | string | `sprigdb-ca-bundle` | The trust-manager bundle with every DC's CA, mounted as `ca.crt` |
| `image.repository`, `image.tag` | string | placeholders | Your `sprigdb` image |
| `image.pullPolicy` | string | `IfNotPresent` | |
| `settings.global`, `settings.dc` | map | `{}` | Settings the Job sets at global scope and at this DC's scope, as `key: value` |
| `monitoring.serviceMonitor` | bool | `false` | Create a Prometheus Operator `ServiceMonitor` |
| `networkPolicy.enabled` | bool | `true` | Only SprigDB pods may reach etcd, and the controller's Admin and telemetry ports |

`values.schema.json` checks the values on install: a wrong type or an etcd size other than 1, 3 or 5 is refused before anything is created.

## What has been tested on a cluster

The chart's smoke test, `deploy/kind/smoke.sh`, installs it on a local kind cluster with TLS on (one engine node, two controllers, one worker; no gateway Deployment) and checks, from pods inside the cluster:

- `helm lint` and `helm template`;
- the controller StatefulSet, each controller's per-pod Admin address, and the Admin API over HTTPS with `--ca-file`;
- the engine node StatefulSet and the node in the registry;
- a tenant and a login made with `sprigctl`, then logins on the MySQL and MariaDB ports;
- the node Service publishing all its listener ports, with REST, gRPC, Redis, Bolt, Kafka and AMQP clients connecting, and a `KILL` from another session;
- required client certificates: a valid certificate is accepted, a missing or foreign one refused;
- a hand-set `listener.<name>.client_cert` value surviving `helm upgrade`, and the node's data kept when its pod is replaced;
- `/metrics` on the controllers', the node's and the worker's telemetry Services.

With `SMOKE_NODES=3` it uses three kind workers (zones `kind-a`, `kind-b`, `kind-c`), three engine nodes with issued Raft certificates and the CA key from a Secret, and also checks:

- `sprigctl ca show` listing a current certificate for each node, each certificate naming only `node-<n>` and its own pod's DNS name, and chaining to the CA;
- the CA key mounted on the controllers only, and never appearing in a pod log or event;
- Raft over TLS with each node's own certificate, and one unit with three voters and one leader;
- the leader's pod deleted under a writer: every acknowledged write read back, the pod rejoining with the same key, and a write pause well under a minute (about 0.1 s in our runs).
- the unit leader's engine process killed with `kill -9` under a writer (the `hardkill` phase): the pod restarting Ready (in about 2.4 s in our runs), rejoining its unit, and every acknowledged write read back.

Run it with `deploy/kind/smoke.sh`; `SMOKE_PHASES` picks a subset of its phases (`lint`, `install`, `admin`, `clients`, `raft3`, `hardkill`, `mtls`, `metrics`; `raft3` and `hardkill` run only with `SMOKE_NODES=3`), and `SMOKE_KEEP=1` keeps the cluster afterwards. `deploy/kind/image/build.sh` packs Linux `sprigdb` and `sprigctl` binaries into the image it uses.

Not covered by that test: cert-manager itself (the test uses stand-ins) and MongoDB clients.

## Install

Write one values file per DC:

```yaml
# values-fra1.yaml
dc:
  id: fra1
  tags: {jurisdiction: EU, country: DE}
deploymentId: 6f1c0d52-3b1e-4c47-9a55-0d6f8f6b2a10
global:
  endpoints: [https://etcd-g.fra1.example.net:2379, https://etcd-g.ams1.example.net:2379]
  voter: {enabled: true, advertise: etcd-g.fra1.example.net}
controller:
  bootstrap: true            # first DC of the deployment only
image:
  repository: registry.example.net/sprigdb
  tag: "1.0.0"
tls:
  issuerRef: {kind: ClusterIssuer, name: sprig-fra1-ca}
  bundleConfigMap: sprigdb-ca-bundle
node:
  enabled: true
settings:
  dc:
    listener.mongo.enabled: true
```

```sh
helm install sprigdb charts/sprigdb -n sprigdb --create-namespace -f values-fra1.yaml
kubectl -n sprigdb get pods
```

What happens next:

1. etcd starts; the controllers connect, the first DC's controllers bootstrap the deployment, and one controller becomes the DC leader.
2. The settings Job waits for the controller, registers the DC with `dc.tags`, and applies `settings.global`, the optional listeners, the client certificate, the client-certificate modes and CA (only when `gateway.clientTls.clientCa` is set), and then `settings.dc` (all recorded with reason `helm`). It runs again after every upgrade.
3. The engine nodes start, find each other through `sprigdb-node-pods`, and register with the controller.

Then reach the Admin API with `sprigctl`:

```sh
kubectl -n sprigdb port-forward svc/sprigdb-controller 7480:7480 &
kubectl -n sprigdb get secret sprigdb-admin-token -o jsonpath='{.data.token}' | base64 -d > admin.token
kubectl -n sprigdb get configmap sprigdb-ca-bundle -o jsonpath='{.data.ca\.crt}' > ca.crt
sprigctl --endpoint https://sprigdb-controller.sprigdb.svc:7480 --ca-file ca.crt --token-file admin.token node list
```

With `tls.enabled` (the default), the Admin API is HTTPS, and every client in the chart checks it against the CA bundle. Its certificate names the in-cluster Service, so map `sprigdb-controller.sprigdb.svc` to `127.0.0.1` in `/etc/hosts` while you use the port forward, or set `controller.adminApi.tlsSecret` to a certificate that also names `localhost`. The API is protected by the bearer token and the network policy; reach it only through a port forward. Create named operators next, as in [sprigctl](../tools/sprigctl.md#the-first-operator): the bootstrap token stops working once the first operator logs in.

### Further data centres

Install the chart in each other DC's Kubernetes cluster with its own `dc.id`, the same `deploymentId`, the same `global.endpoints`, and `controller.bootstrap: false`. Each DC's trust bundle must hold every DC's CA, so controllers and etcd members in different DCs trust each other. See [Data centres](data-centres.md).

## Client listeners and TLS

Each role gets a certificate from `tls.issuerRef`, with DNS names `sprigdb-<role>`, `sprigdb-<role>.<namespace>.svc` and `*.sprigdb-<role>.<namespace>.svc`, used for both server and client authentication:

| Certificate | Lifetime |
|---|---|
| `sprigdb-gateway-tls` | 24 hours, renewed 8 hours before expiry |
| `sprigdb-controller-tls`, `-worker-tls` | 720 hours |
| `sprigdb-etcd-dc-tls`, `sprigdb-etcd-global-tls` | 2160 hours |

Gateways re-read their certificate files when cert-manager renews them, with no restart.

The client listeners take their certificate from the `tls.bundles.default.*` settings. To serve clients a certificate for your public name, put it in a `kubernetes.io/tls` Secret (the chain with the leaf first in `tls.crt`, and `tls.key`) and name it in `gateway.clientTls.secretName`. The chart mounts it in every gateway, and the settings Job points `tls.bundles.default.cert_path` and `key_path` at it. Gateways re-read it when it changes, with no restart.

```yaml
gateway:
  clientTls: {secretName: sprigdb-public-tls}
```

Without `clientTls.secretName`, set those two settings yourself (in `settings.dc`) to files the gateways can read, for example the mounted gateway certificate at `/etc/sprigdb/tls/tls.crt` and `tls.key`, which names only the in-cluster Service names. Listener changes apply live: see [TLS](../security/tls.md).

### Client certificates

To let accounts require client certificates (`REQUIRE X509`, `REQUIRE SUBJECT`, `REQUIRE ISSUER`), or to use Studio's `studio.operator_mtls`, have the listeners ask for them. Put the CA that signs your clients' certificates in a Secret or ConfigMap and name it, then choose the mode:

```yaml
gateway:
  clientTls:
    secretName: sprigdb-public-tls
    clientCert:
      default: optional          # every TLS listener: verify a certificate when the client sends one
      listeners: {https: required}
    clientCa: {secretName: sprigdb-client-ca, key: ca.crt}
```

What the chart does with these values:

- It mounts the CA in every gateway at `clientCa.mountPath`, and the settings Job sets `tls.bundles.default.client_ca_path` to `<mountPath>/<key>` at this DC's scope.
- When `clientCa.secretName` or `clientCa.configMap` is set, the settings Job sets `listener.<name>.client_cert` on all ten listeners at this DC's scope, on every install and upgrade: the listener's entry under `clientCert.listeners`, else `clientCert.default` for the TLS listeners, else `off`. The chart then owns these values, and one set by hand with `sprigctl` at the DC scope is overwritten at the next upgrade; put lasting values in these chart values, or in `settings.dc`, which the Job applies afterwards.
- When no `clientCa` is set, the Job writes neither `tls.bundles.default.client_ca_path` nor any `listener.<name>.client_cert`, so values you set by hand with `sprigctl` survive upgrades.
- To turn client certificates off with the chart, set the modes to `"off"` and keep `clientCa` for that upgrade, so the Job writes the `off` values; remove `clientCa` afterwards if you like.
- `http` and `amqp` take a value only from `clientCert.listeners`, and their TLS must be turned on first (`listener.http.tls` or `listener.amqp.tls` in `settings.dc`); otherwise the gateway rejects the listener change.
- If any listener's mode isn't off and neither `clientCa.secretName` nor `clientCa.configMap` is set, the chart refuses to render: "gateway.clientTls.clientCert asks for client certificates: name the CA that signs them in gateway.clientTls.clientCa (secretName or configMap)".
- The gateways re-read the CA file within a few seconds of it changing, as they do the server certificate, with no restart. When the Secret or ConfigMap is updated (by trust-manager, for example), Kubernetes updates the mounted file and the gateways pick it up. Keep the old and the new CA in the bundle while clients move to certificates from the new one.

`helm install` and `helm upgrade` print which listeners ask for certificates. See [Client certificates](../security/tls.md#client-certificates) for the modes and what each protocol checks.

The gateway Service always publishes 3306, 3307, 8080 and 8443. The other listeners are off by default. Turn one on with its toggle; the settings Job then sets `listener.<name>.enabled` and `listener.<name>.bind` at this DC's scope, and the Service publishes the port:

```yaml
gateway:
  listeners:
    mongo: {enabled: true, port: 27017}
    kafka: {enabled: true, port: 9092}
    amqps: {enabled: true, port: 5671}
```

Kafka clients also connect to each gateway directly, at the address Kafka's metadata gives them: each gateway's registered address, unless `[gateway] kafka_advertise_host` is set. Clients outside the Kubernetes cluster need those addresses to be routable.

## Scaling

- **Gateways** scale with the HorizontalPodAutoscaler between `minReplicas` and `maxReplicas` on CPU. Gateways are stateless; any number can run.
- **Controllers and workers**: change `controller.replicas` or `worker.replicas` and run `helm upgrade`. Only one controller leads the DC; more replicas make takeover faster, not work faster.

## Upgrades

```sh
helm upgrade sprigdb charts/sprigdb -n sprigdb -f values-fra1.yaml --set image.tag=1.0.1
```

- Deployments and StatefulSets roll one pod at a time within the PodDisruptionBudgets. A gateway being replaced turns `/readyz` off, keeps serving for `gateway.drain_lb_delay_seconds` (10 seconds) so the Service stops sending it connections, closes its listeners, and gives open sessions up to `gateway.drain_timeout_seconds` (30 seconds); its pod's grace period is 90 seconds.
- The settings Job runs again after each upgrade and re-applies `settings`.
- The admin token is kept (`helm.sh/resource-policy: keep`), so upgrades and reinstalls don't change it.
- From a chart version whose controllers were a Deployment, `helm upgrade` replaces the `sprigdb-controller` Deployment with a StatefulSet of the same name; see [Upgrades](upgrades.md#kubernetes).

See [Upgrades](upgrades.md) for the order of roles and catalog migrations.

## Monitoring

Every pod serves `/metrics` on 9180. With `monitoring.serviceMonitor: true` the chart creates a ServiceMonitor for the Prometheus Operator, scraping every 15 seconds. It selects every Service of the release that has a port named `telemetry`, so it scrapes:

| Role | Service |
|---|---|
| Engine nodes | `sprigdb-node-pods` (with `node.enabled`) |
| Gateways | `sprigdb-gateway-health` |
| Controllers | `sprigdb-controller-pods` |
| Workers | `sprigdb-worker-telemetry` |

etcd isn't among them; scrape its metrics separately, since two alert rules read them.

Load the alert rules in `deploy/alerts/` and the dashboards in `deploy/dashboards/`; see [Monitoring](monitoring.md).

## Related

- [Deploy on VMs](deploy-vms.md)
- [Clusters](clusters.md)
- [Data centres](data-centres.md)
- [Failover](failover.md)
- [Configuration](configuration.md)
