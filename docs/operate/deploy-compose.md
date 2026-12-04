---
title: Deploy with Docker Compose
audience: [operator]
sidebar:
  order: 1
---

# Deploy with Docker Compose

SprigDB stores its data in its own storage engine, so a deployment is SprigDB's own processes plus etcd. There is no Compose file for storage-engine nodes yet. On one machine, run them with `tools/live/stack.sh`, below.

The Compose setup in the repository, the **VM bundle** in `deploy/compose-vm/`, deploys SprigDB's earlier MariaDB-based layout: a TLS-everywhere data centre in containers, with MariaDB as its storage. (The MariaDB development stack that `deploy/compose/` held, with `gateway-dev.sh` and the three-DC layout, is gone with the MariaDB backend. `deploy/compose/` now holds the client harnesses of the heavy test suites and the test kit's fault-injection and Elle containers.)

| | Engine-only stack | VM bundle |
|---|---|---|
| Directory | `tools/live/` | `deploy/compose-vm/` |
| Runs in containers | etcd | etcd, MariaDB, controller, worker, gateway, Prometheus, Envoy |
| SprigDB processes | on the host, started by `stack.sh` | in the `sprigdb` image |
| Where data lives | each gateway's engine directory | MariaDB |
| Ports | loopback only, 45xxx | the product defaults (3306, 3307, 8443, ...) |
| Fit for | trying SprigDB, development, the live test suites | the earlier layout only |

## Engine-only stack

`tools/live/stack.sh` runs etcd in a container, a controller and one to five gateways on the host, each gateway with its own engine directory. With three or more gateways, every tenant's data is copied between them over Raft. No MariaDB runs.

```sh
cargo build -p sprigdb -p sprigctl          # target/debug/sprigdb, sprigctl
tools/live/stack.sh up 3                    # etcd, the controller, gateways 1 to 3
tools/live/stack.sh tenant acme             # tenant acme, login acme.app / sprig-live-app
tools/live/stack.sh tenant shop pw-1 acme   # tenant shop, a child of acme, login shop.app / pw-1
tools/live/stack.sh env acme                # every address, as VAR=value lines
tools/live/stack.sh stop gw2                # stop one gateway (start, kill for kill -9)
tools/live/stack.sh ctl node list           # sprigctl against this stack's controller
tools/live/stack.sh setdc api.stream.heartbeat_seconds 1   # a dc-scope setting (JSON value; - deletes it)
tools/live/stack.sh down                    # stop; purge also deletes target/live-stack
```

Ports are on 127.0.0.1 from a base `B` of 45000 (`SPRIG_LIVE_PORT`):

| Process | Ports |
|---|---|
| etcd | `B`+79 |
| Controller | Admin API `B`+80, telemetry `B`+81 |
| Gateway `n` (1 to 5) | Bolt `B`+100n, HTTP +1, Kafka +2, peer +3, MongoDB +4, AMQP +5, MySQL +6, MariaDB +7, Redis +9; Raft `B`+70+n; telemetry `B`+90+n |

So gateway 1's MySQL port is 45106. Tenant ids start at `B` × 1,000,000.

| Variable | Default | Meaning |
|---|---|---|
| `SPRIG_LIVE_BIN` | `target/debug` | Where `sprigdb` and `sprigctl` are |
| `SPRIG_LIVE_STATE` | `target/live-stack` | Logs, engine directories and configs |
| `SPRIG_LIVE_PORT` | `45000` | The port base |
| `LIVE_PREFIX` | `sprig-live-$USER` | Prefix of the etcd container's name |
| `SPRIG_LIVE_PLACEMENT` | unset | `on`: each tenant's unit only on the three nodes its descriptor names (`SPRIGDB_ENGINE_PLACEMENT`); unset, every node holds every unit |

The stack reads the development certificate in `deploy/compose/gateway-certs/` (see the [Quick start](../get-started/quick-start.md) for making it), sets the MySQL, MariaDB, Redis, MongoDB and Bolt listeners to TLS `optional` (HTTP, Kafka and AMQP without TLS), turns on the Redis, HTTP, MongoDB, Kafka, AMQP and Bolt listeners (HTTPS and AMQPS stay off), and turns self-fencing off. Its passwords and certificates are for development only.

Studio's end-to-end tests run on this stack: `tools/live/studio-e2e.sh up` starts it with the HTTP listener at 127.0.0.1:18080 (TLS off; browsers treat loopback as a secure context) and AMQP at 127.0.0.1:18682, and `tools/live/studio-e2e.sh setup` adds the sample data and named operators. Then open <http://127.0.0.1:18080/studio> and sign in as `acme.app`. See [Studio](../tools/studio.md).

For building from source, running single roles and the tests, see [Developing SprigDB](development.md).

## The VM bundle

`deploy/compose-vm/` deploys the earlier MariaDB-based layout: it has no storage-engine nodes. It runs one data centre in containers, with TLS on every client port, an HTTPS Admin API, mutual TLS to etcd, encrypted backups, and every password, token and key read from files that each process checks at start. It runs on one VM, or on three for high availability.

### Requirements

- Ubuntu 24.04 or Debian 12, Docker Engine 27 or later with the Compose plugin, `openssl`, `jq` and (for three VMs) `rsync`.
- NTP on every VM. Leases tolerate clock drift up to `failover.clock_drift_margin_ms` (500 ms), not minutes.
- The `sprigdb` image. Build it on a machine with at least 6 GB of memory for the compiler:

```sh
deploy/compose-vm/build-image.sh sprigdb:1.0.0
docker save sprigdb:1.0.0 | gzip > sprigdb-1.0.0.tar.gz     # copy to the VM, then:
docker load < sprigdb-1.0.0.tar.gz
```

`build-image.sh` compiles in a capped container (`SPRIG_BUILD_MEM`, default `6g`; `SPRIG_BUILD_JOBS`, default 2) and copies the two binaries into a `debian:bookworm-slim` image. On a builder with enough memory, `deploy/compose-vm/Dockerfile` does both steps in one `docker build`. A registry works too: push the image and set `SPRIGDB_IMAGE` to its name.

### Services

| Service | What it runs | Healthcheck |
|---|---|---|
| `etcd` | the DC tier (and, in single-etcd mode, the global tier), mutual TLS | `etcdctl endpoint health` |
| `mariadb-1` | MariaDB 11.8, TLS required, accounts `sprig_ctl` and `sprig_repl` created on first start | connects with root's password file |
| `controller` | `sprigdb controller`, Admin API on HTTPS 7480 | `/readyz` |
| `worker` | `sprigdb worker` | `/readyz` |
| `gateway` | `sprigdb gateway`, every client listener | `/readyz` |
| `prometheus` | Prometheus on 127.0.0.1:9090 (profile `monitoring`) | |

Extra Compose files add the other layouts:

| File | Adds |
|---|---|
| `compose.ha.yaml` | The first of three VMs: publishes etcd, MariaDB, the controller's internal port and the gateway's peer port on the private network |
| `compose.gateway-vm.yaml` | The second and third VMs: an etcd member, a controller and a gateway (a worker under the profile `worker`), no MariaDB |
| `compose.mariadb-2.example.yaml` | A second MariaDB container on the same VM, as its own cluster |
| `compose.lb.yaml` | Envoy as a TCP load balancer in front of the gateways |

### Install on one VM

1. Copy `deploy/compose-vm/` to the VM, for example to `/opt/sprigdb`, and load the image.
2. `cp .env.example .env`, then set at least `SPRIGDB_IMAGE`, `SPRIG_DC`, `SPRIG_PUBLIC_HOST` (the name clients use; it goes into the gateway's certificate and into the address Kafka advertises), `SPRIG_TLS_SANS` for any other names, and the memory limits.
3. `./sprig-vm.sh init` makes `secrets/`: the deployment's CA, every certificate, MariaDB's passwords, the bootstrap Admin token, the gateways' token, the workload key, cluster credentials, the backend-account secret and the backups' key pair. Move `secrets/ca/ca-key.pem` and `secrets/backup/backup-key.pem` off the VM; they come back only to rotate certificates or to restore. Back up the rest of `secrets/` somewhere other than the data backups: a restored backup can't be opened without it.
4. `./sprig-vm.sh up` checks `secrets/` (owner, modes, no symbolic links), starts the containers, waits for every healthcheck, registers the MariaDB node as cluster `<SPRIG_DC>-main` and writes the listener settings: TLS required on every listener, plain HTTP and plain AMQP off.
5. `./sprig-vm.sh status`, then create the first operator and a tenant (below), and run the smoke test from a machine that reaches the ports: `SMOKE_PASSWORD=<password> smoke/smoke.sh acme.app <public host>`. It logs in over verified TLS on MySQL, MariaDB, MongoDB, REST, gRPC, Redis, Bolt, Kafka and AMQP, does one operation on each, and checks that a plaintext MySQL login is refused.

A process that finds a token, key or backends file that isn't a regular file, or is writable by everyone, stops with 39998 naming the file.

### First operator and tenants

The bootstrap token in `secrets/sprig/admin-token` works only until the first named operator logs in. Create one, log in through an SSH tunnel to the Admin API, then give `sprig-vm.sh` a service token of its own:

```sh
docker compose exec controller sprigctl --endpoint https://127.0.0.1:7480 --ca-file /run/sprig/tls/ca.pem \
    --token-file /run/sprig/sprig/admin-token operator create alice --role platform --display-name "Alice"
#   asks for alice's password (12 characters or more)

ssh -L 7480:127.0.0.1:7480 vm1                 # on alice's machine, in another terminal
export SPRIGCTL_CA_FILE=~/sprigdb-ca.pem       # a copy of secrets/tls/ca.pem
sprigctl --endpoint https://127.0.0.1:7480 login --name alice
#   first login: enrol a TOTP authenticator; keep the ten recovery codes

sprigctl --endpoint https://127.0.0.1:7480 token create --service sprig-vm --kind ci \
    --scope '*:write' --never-expires --label "sprig-vm.sh on vm1"
#   save the sprigsvc_... value as secrets/sprig/ops-token
```

After the first operator logs in, the bootstrap token is refused with 39310. If every operator is locked out, set `admin_token_break_glass = true` under `[controller]` in `config/controller.toml`, restart the controller, repair the accounts with the bootstrap token, and remove the setting; every call made that way is audited as `breakglass.admin_token`.

Create a tenant with its first user (the password comes from standard input):

```sh
echo 's3cret-Passw0rd' | ./sprig-vm.sh tenant acme app       # logs in as acme.app
```

### Ports

Every port number is a variable in `.env`. The gateway listens inside its container on the number it is published on, so Kafka advertises the address clients really use.

| Default | What | TLS | Published on |
|---|---|---|---|
| 3306 | MySQL 8.4 persona | required | `SPRIG_BIND_IP` (all interfaces) |
| 3307 | MariaDB persona | required | `SPRIG_BIND_IP` |
| 8443 | REST, gRPC and Studio | required | `SPRIG_BIND_IP` |
| 27017 | MongoDB | required | `SPRIG_BIND_IP` |
| 6379 | Redis | required | `SPRIG_BIND_IP` |
| 7687 | Bolt | required | `SPRIG_BIND_IP` |
| 9092 | Kafka | required | `SPRIG_BIND_IP` |
| 5671 | AMQP 0-9-1 and 1.0 | required | `SPRIG_BIND_IP` |
| 7480 | Admin API | HTTPS | 127.0.0.1 (reach it over SSH); with three VMs, the private address |
| 9090 | Prometheus | no | 127.0.0.1 |
| 2379, 2380 | etcd client and peer | mutual TLS | inside the Compose network; with three VMs, the private address |
| 7481 | controller internal port (permits, peer pings) | with three VMs, mutual TLS | inside the network; with three VMs, the private address |
| 7403 | gateway peer service (`KILL`, drains) | mutual TLS | inside the network; with three VMs, the private address |
| 9180–9182 | telemetry of the gateway, controller and worker | no | inside the network; with three VMs, the private address |

### Three VMs

One VM is a single point of failure, and restarting its controller fences writes for a few seconds (39501), because only that controller renews the DC lease. Three VMs on one private network remove both:

| Layout | Compose files on each VM | Runs |
|---|---|---|
| MariaDB on VM 1 only | VM 1: `compose.yaml:compose.ha.yaml`; VMs 2 and 3: `compose.gateway-vm.yaml` | etcd members and controllers on all three; MariaDB and the worker on VM 1 |

What changes with three VMs:

- etcd has three members with mutual TLS, and keeps working with any two.
- A gateway renews its write permit from any controller in its DC, so restarting one controller fences nothing. The DC-leader loops move to another controller within the leader lease.
- Calls that only the DC leader serves (creating a tenant, for example) get 39504 from the others; `./sprig-vm.sh ctl` resends them to the leader.
- Gateways sit behind a load balancer that checks each gateway's `/readyz`.

Settings that are the same on every VM: `SPRIG_DC`, `SPRIG_DEPLOYMENT_ID`, the client ports, `SPRIG_ETCD_INITIAL_CLUSTER`, `SPRIG_ETCD_SEEDS` and `SPRIG_INTERNAL_SANS` (every VM's private address). Per VM: `COMPOSE_FILE`, `SPRIG_VM_ID` (1, 2, 3), `SPRIG_CONTROLLER_BOOTSTRAP` (`true` on VM 1 only), `SPRIG_ETCD_NAME`, `SPRIG_PRIVATE_HOST`, `SPRIG_PRIVATE_IP`, `SPRIG_ADMIN_BIND_IP` and `SPRIG_KAFKA_HOST`. With MariaDB high availability also `SPRIG_DB_NODES=db1=<VM 1>:3306,db2=<VM 2>:3306,db3=<VM 3>:3306` and `SPRIG_DB_PRIMARY=db1`.

Install:

1. On VM 1: `./sprig-vm.sh init` with `SPRIG_INTERNAL_SANS` set.
2. Copy `secrets/` to VM 2 and VM 3 without the two offline keys: `rsync -a --exclude ca/ --exclude backup/backup-key.pem secrets/ vm2:/opt/sprigdb/secrets/`, then `chmod 700 secrets` there.
3. On every VM, within a few minutes of each other: `./sprig-vm.sh up-etcd`.
4. `./sprig-vm.sh up` on VM 1, then VM 2, then VM 3.
5. The load balancer (below), then `./sprig-vm.sh ctl dc show <dc>` to see the DC leader.

Open between the VMs only: etcd 2379 and 2380, MariaDB 3306, the controller's 7480 and 7481, the gateway's 7403 and telemetry 9180–9182. If etcd refuses its peers with `does not match any of DNSNames`, a member connects from an address its certificate doesn't name (NAT); add that address to `SPRIG_INTERNAL_SANS` and re-issue the certificates, or set `SPRIG_ETCD_PEER_SKIP_SAN=true`.

How failover works in this layout is in [Failover](failover.md). The MariaDB high-availability layout (`compose.db-ha.yaml`, a node agent beside each MariaDB node) was removed with the agent role.

### Load balancer

`compose.lb.yaml` runs Envoy as a TCP load balancer: one listener per client port, each sending a new connection to the ready gateway with the fewest open connections. TLS passes through untouched, so the gateways' certificate must name the balancer's address (`SPRIG_PUBLIC_HOST`, `SPRIG_TLS_SANS`).

```sh
# on the balancer's VM: this directory and an .env with the client ports
SPRIG_LB_GATEWAYS=10.0.0.11,10.0.0.12,10.0.0.13 ./sprig-vm.sh lb-up
curl -s http://127.0.0.1:9901/clusters | grep health_flags     # each gateway's state
```

Envoy checks `GET /readyz` on each gateway's telemetry port every second: two failures take a gateway out, two successes bring it back. A cloud TCP load balancer does the same job with this health check: HTTP `GET /readyz` on port 9180, expecting 200, every 1 to 2 seconds, two failures to mark a gateway down.

Kafka clients use the balancer only for their first connection. Kafka's metadata then names every gateway by its own `SPRIG_KAFKA_HOST` (`[gateway] kafka_advertise_host`), so each VM needs a public name clients resolve, and its Kafka port open to them.

### Day-two commands

| Command | What it does |
|---|---|
| `status` | Containers, etcd members, clusters |
| `ctl <args>` | Runs `sprigctl` against the local controller, forwarding leader-only calls |
| `tenant <tenant> <user>` | Creates a tenant and its first user |
| `backup`, `verify-backup <ts> [dir]`, `restore <ts> [dir]` | Encrypted backups of every MariaDB container and etcd; see [Backups and moves](backups-and-moves.md) |
| `upgrade <image>`, `rollback` | Takes a backup, then replaces the controller, worker and gateway in turn; see [Upgrades](upgrades.md) |
| `rotate-certs`, `reload-certs` | New certificates from the same CA, with no restart |
| `etcd-rejoin` | Re-adds a member that lost its data |
| `etcd-defrag` | Defragments etcd; run it daily from cron or a systemd timer |
| `monitoring-config` | Writes Prometheus targets for every VM; see [Monitoring](monitoring.md) |
| `lb-config`, `lb-up` | Writes the Envoy configuration and starts the balancer |
| `stop`, `down` | Stops, or removes, this VM's containers |

### Sizing the bundle

The memory limits in `.env` default to a small VM. For three VMs of 4 vCPU and 16 GB each, set MariaDB to 8 GB with a 5 GB buffer pool, the gateway to 3 GB, the controller and worker to 1 GB each, and etcd to 512 MB.

| Variable | Default | Meaning |
|---|---|---|
| `MARIADB_MEM_LIMIT` | `4g` | MariaDB container limit |
| `MARIADB_BUFFER_POOL` | `2G` | `innodb_buffer_pool_size` |
| `MARIADB_REDO_SIZE` | `1G` | `innodb_log_file_size` |
| `MARIADB_MAX_CONNECTIONS` | `1000` | `max_connections` |
| `GATEWAY_MEM_LIMIT` | `2g` | Gateway container limit |
| `CONTROLLER_MEM_LIMIT`, `WORKER_MEM_LIMIT` | `1g` | |
| `ETCD_MEM_LIMIT` | `512m` | |
| `SPRIG_CLUSTER_MEMORY_GB`, `SPRIG_CLUSTER_STORAGE_GB` | `4`, `100` | The capacity the cluster is registered with, which placement uses |

A MariaDB container that restarts with exit code 137 ran out of memory: raise `MARIADB_MEM_LIMIT`, or lower `MARIADB_BUFFER_POOL` and `MARIADB_MAX_CONNECTIONS`. See [Sizing](sizing.md).

### Logs

Every container logs to Docker's `json-file` driver, rotated at `SPRIG_LOG_MAX_SIZE` (50 MB) times `SPRIG_LOG_MAX_FILES` (5). SprigDB's processes log JSON lines: `docker compose logs -f gateway | jq .`. Ship the container logs elsewhere if you need them longer than the rotation keeps them.

## Development or production

Use the engine-only stack only for development and tests: its passwords are fixed and public, self-fencing is off, etcd is one plaintext member, and the SprigDB processes run from your build directory, with no supervisor.

There is no production Compose deployment of storage-engine nodes yet. The VM bundle's production checklist (`deploy/compose-vm/GO-LIVE.md`) is for the earlier MariaDB layout.

## Related

- [Deploy on VMs](deploy-vms.md)
- [Deploy on Kubernetes](deploy-kubernetes.md)
- [Configuration](configuration.md)
- [Developing SprigDB](development.md)
- [Monitoring](monitoring.md)
