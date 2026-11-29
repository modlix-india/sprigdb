---
title: Developing SprigDB
audience: [operator]
---

# Developing SprigDB

How to build SprigDB from source, run its roles and the local environment, and run the tests.

You need the Rust toolchain pinned in `rust-toolchain.toml` (rustup installs it on first use), `protoc` and `libclang` for the build, and Docker for etcd and the reference servers.

## Build and test

```sh
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
cargo deny check          # needs `cargo install cargo-deny`
```

CI (`.github/workflows/ci.yml`) runs the same checks on every push.

`cargo test` doesn't run live tests, the ones that need a running stack, a reference server, etcd or Docker. Each is marked `#[ignore = "live: needs …"]`, so it is listed as ignored. Run on purpose (`-- --ignored`) without its variables set, it fails rather than passing. [tools/live/README.md](../../tools/live/README.md) shows how to start a local engine stack and run the live suites.

The `sprigdb` binary allocates memory with mimalloc by default. To use the platform allocator instead (glibc on Linux), build with `cargo build -p sprigdb --features system-alloc`. With glibc, the gateway's systemd unit sets no `MALLOC_ARENA_MAX`; add it in a unit drop-in if you want the cap.

## Run a role

The server is one binary; the role is a subcommand (`gateway`, `controller`, `worker`, `agent`, `operator`). Each role serves `/healthz`, `/readyz` and `/metrics` on port 9180 and drains on SIGTERM. The controller connects to etcd, bootstraps or verifies the deployment, elects a DC leader and runs the job scheduler (below).

```sh
SPRIGDB_NODE_DC=dc-a SPRIGDB_TELEMETRY_LOG_FORMAT=pretty cargo run -p sprigdb -- gateway
curl localhost:9180/readyz
```

A gateway is a storage-engine node: it opens its engine in `SPRIGDB_ENGINE_DIR` (default `/var/lib/sprigdb/engine`; point it at a directory you own when you run it by hand) the first time a tenant needs it. See [Deploy on VMs](deploy-vms.md#storage-engine-nodes) for the engine's variables.

Configuration comes from `sprigdb.toml` (`--config`, or `./sprigdb.toml` if present) with `SPRIGDB_<SECTION>_<FIELD>` environment overrides. A minimal file:

```toml
[node]
dc = "dc-a"

[telemetry]
log_format = "pretty"            # json (default) or pretty
bootstrap_addr = "127.0.0.1:9180"
```

## Run a controller (one DC)

With the Compose etcd running (below), `deploy/compose/sprigdb.dev.toml` runs a controller in single-etcd mode: the first one to start bootstraps the deployment (`system.deployment_id`, `dcs/dc-a`, `ids/tenant`), then the controllers elect a DC leader that runs the job scheduler and the `registry` loop, which probes every registered cluster and keeps its capability profile and health current. Settings at global, dc and cluster scope are mirrored from etcd and apply live. Start a second one with `SPRIGDB_NODE_ID=ctl-2 SPRIGDB_TELEMETRY_BOOTSTRAP_ADDR=127.0.0.1:9181 SPRIGDB_CONTROLLER_ADMIN_ADDR=127.0.0.1:7481` to see a hand-over on SIGTERM.

Each controller serves the Admin API (REST under `/admin/v1/`) on `[controller] admin_addr`, by default `127.0.0.1:7480`; `sprigctl` talks to it (`--endpoint`, or `SPRIGCTL_ENDPOINT`), never to etcd. A non-loopback address needs `[controller] admin_token_file`, whose token `sprigctl` sends from `--token-file`. Calls that write cluster records go to the DC leader; elsewhere they fail with 39504, naming it.

```sh
cargo run -p sprigdb -- --config deploy/compose/sprigdb.dev.toml controller
cargo run -p sprigctl -- dc list
cargo run -p sprigctl -- dc show dc-a          # includes the current leader
cargo run -p sprigctl -- dc register ams1 --tags jurisdiction=EU
```

## Change settings

Every setting is declared once in code, with its type, default, accepted scopes and hard bounds, and set at one of six scopes: object > database > tenant (and its ancestors) > cluster > dc > global. The nearest value wins, and every wider scope's bounds (min, max, allowed values, lock) limit it. `global`, `dc` and `cluster` values live in etcd and are written through the DC leader; tenant, database and object values live in the tenant's catalog. Everything applies live. `sprigctl settings` (also `sprigctl config`) shows and changes them through the Admin API:

```sh
sprigctl settings list --prefix catalog.            # keys, types, defaults, scopes; --tenant-settable, --accepts tenant
sprigctl settings describe catalog.cache_max_mb      # type, default, scopes, hard bounds, who may set it
sprigctl settings get auto_index.max_per_table --tenant acme --db shop --object orders
                                                     # effective value, where it comes from, each scope's row and bounds
sprigctl settings set catalog.cache_max_mb 1024 --scope dc --reason "bigger caches"
sprigctl settings set auto_index.mode auto --scope object --tenant acme --db shop --object orders
sprigctl settings bounds auto_index.max_per_table --scope global --max 8    # parts not named are kept
sprigctl settings bounds auto_index.mode --scope tenant --tenant acme --allowed recommend
sprigctl settings lock auto_index.mode --scope tenant --tenant acme         # unlock undoes it
sprigctl settings reset auto_index.mode --scope tenant --tenant acme [--bounds | --all]
sprigctl tenant settings acme [--all]                # the tenant's own rows; --all adds its ancestors' copies
```

`--scope` also takes a one-word form (`--scope object:acme.shop.orders`, `--scope dc:dc-a`). A value outside the bounds in force is refused (39080), as are an unknown key (39081), a scope the key doesn't accept (39082), a key locked by a wider scope (39083) and a value of the wrong type (39084). Tightening bounds is accepted and lists the narrower values that will now be clamped or ignored. Writes are recorded as `op:<actor>` (`--actor`, `SPRIGCTL_ACTOR` or `$USER`) with `--reason`, and logged as `settings.changed` events.

## Register clusters

`sprigctl cluster register` prechecks a cluster (TLS, grants, the binlog settings the mover and the change feed need, account creation, a short binlog read as `sprig_repl`, the capability profile) and registers it as `active`, or refuses it with 39511 and every missing item. A binlog `sprig_repl` can't read (no `REPLICATION SLAVE`, or a binlog checksum or format the reader doesn't know; the reader speaks TLS but only `mysql_native_password`) doesn't block registration: the feed and the mover show as `unsupported`, with the fix among the advisories. Credentials are never stored in etcd: the record names them by reference (`file:<path>` or `env:<name>`), and a credentials file holds a `[sprig_ctl]` and a `[sprig_repl]` table. For the Compose servers, which have self-signed certificates and no system accounts, use root:

```sh
cat > /tmp/sprig-dev-creds.toml <<'TOML'
[sprig_ctl]
user = "root"
password = "sprig-dev-root"
tls = "skip_verify"     # development only; the default verifies the certificate
[sprig_repl]
user = "root"
password = "sprig-dev-root"
tls = "skip_verify"
TOML
C=file:/tmp/sprig-dev-creds.toml
cargo run -p sprigctl -- cluster register dc-a-single --topology single --node 127.0.0.1:13301 --credentials $C
cargo run -p sprigctl -- cluster register dc-a-repl --topology primary_replica \
    --node 127.0.0.1:13311 --node 127.0.0.1:13312 --node 127.0.0.1:13313 --credentials $C
cargo run -p sprigctl -- cluster register dc-a-galera --topology galera \
    --node 127.0.0.1:13321 --node 127.0.0.1:13322 --node 127.0.0.1:13323 --credentials $C
cargo run -p sprigctl -- cluster list
cargo run -p sprigctl -- cluster show dc-a-c2            # nodes, health, profile, gaps
cargo run -p sprigctl -- cluster probe dc-a-c2 --full     # probe now, with the active probes
cargo run -p sprigctl -- cluster drain dc-a-c2 --yes
```

`--dry-run` runs the prechecks only; `-f cluster.toml` takes the registration fields (`dc`, `name`, `topology`, `[endpoints]` or `[[nodes]]`, `credentials_ref`, `[capacity]`, `[declared]`); `-o json` prints the API's JSON. `sprigctl`'s text output is pinned by golden files in `crates/sprigctl/tests/golden/`; after an intended change, rewrite them with `SPRIG_UPDATE_GOLDEN=1 cargo test -p sprigctl` and review the diff.

## The cluster registration check

`crates/sprigctl/tests/m01_done_when.rs` is the end-to-end check for cluster registration, ignored by default because it needs the whole Compose stack (`docker compose --profile all up -d --wait`). It runs a controller in its own DC (`m01-<hex>`) against the Compose etcd, registers the single node, the primary with replicas and the Galera cluster with the `sprigctl` binary, checks each capability profile, then switches semi-sync off on the primary and waits for the published profile to lose `zero_loss_failover`, and switches it back on and waits for the upgrade. Semi-sync is restored to its original value whatever happens, and the etcd keys the test wrote are deleted.

```sh
cargo test -p sprigctl --test m01_done_when -- --ignored --nocapture
```

## Local environment

For an engine-only stack (etcd, a controller and one to five gateways, no MariaDB), use `tools/live/stack.sh`; see the [Quick start](../get-started/quick-start.md) and [Deploy with Docker Compose](deploy-compose.md#engine-only-stack).

`deploy/compose/` runs etcd and MariaDB for SprigDB's earlier MariaDB-based layout and for the tests that still use it. Pick a topology with a profile:

```sh
cd deploy/compose
docker compose --profile single up -d --wait        # one node
docker compose --profile replication up -d --wait   # primary + 2 replicas, semi-sync AFTER_SYNC
docker compose --profile galera up -d --wait        # 3-node Galera
docker compose --profile all down -v                # stop and delete the data
```

| Service | Host port |
|---|---|
| etcd | 2379 |
| single | 13301 |
| primary, replica-1, replica-2 | 13311, 13312, 13313 |
| galera-1, galera-2, galera-3 | 13321, 13322, 13323 |

MariaDB 11.8 is the default; use `MARIADB_IMAGE=mariadb:12.3 docker compose ...` for 12.3. Development credentials are in `deploy/compose/.env` (root password `sprig-dev-root`); never reuse them.

## Run the gateway locally

`deploy/compose/gateway-dev.sh` runs a controller, a worker and a gateway on the host against the Compose stack, so real MySQL and MariaDB clients can log in and run statements on a registered cluster. It needs the stack (`docker compose --profile all up -d --wait`), `curl`, `jq` and `openssl`.

```sh
deploy/compose/gateway-dev.sh up        # build, start the controller, register clusters, set listeners, start the worker and the gateway
deploy/compose/gateway-dev.sh status
deploy/compose/gateway-dev.sh restart   # restart the processes, keeping tenants
deploy/compose/gateway-dev.sh tls required   # or optional / off; applies live
deploy/compose/gateway-dev.sh down      # stop them and remove what up wrote to etcd
```

`up` builds `sprigdb` and `sprigctl`, starts a controller with `sprigdb.dev.toml` (Admin API on 127.0.0.1:7480, bootstrapping the deployment if etcd is empty), registers `dc-a-single`, `dc-a-repl` and `dc-a-galera` as `dc-a-c1`, `dc-a-c2` and `dc-a-c3`, writes the listener settings to etcd at dc scope, starts a worker (readiness on 9185), and starts the gateway with `sprigdb.gateway.dev.toml`, waiting for `/readyz` on 9190.

The gateway has two login modes, chosen with `SPRIG_GATEWAY_LOGIN_MODE`. In `catalog` mode (the default), `up` creates the tenants `acme` and `globex` on `dc-a-c1`, each with the user `app`: log in as `acme.app` or `globex.app`, and `down` deletes them. In `accounts_file` mode, the logins of `gateway-accounts.dev.toml` (`app`, `app_repl` and `app_galera`) reach the three raw clusters with names unchanged; this mode needs the cluster ids above, and `up` stops if they would differ. Re-running it leaves running processes alone; after a code change run `down` and `up`. `SPRIG_GATEWAY_PROFILE=release up` builds and runs release binaries (for latency and sysbench numbers); `CARGO_TARGET_DIR` picks the target directory. Processes, logs and what `up` created are in `deploy/compose/.gateway-dev/`, the development CA and server certificate (made once with `openssl`, git-ignored) in `deploy/compose/gateway-certs/`.

| Listener | Address | Logins (password `sprig-dev-app`) |
|---|---|---|
| MySQL persona | 127.0.0.1:13306 | `catalog` mode: `acme.app`, `globex.app`. `accounts_file` mode: `app` → `dc-a-c1` (single), `app_repl` → `dc-a-c2` (primary + replicas), `app_galera` → `dc-a-c3` (Galera) |
| MariaDB persona | 127.0.0.1:13307 | the same |

TLS is `optional` on both (`SPRIG_GATEWAY_TLS=required up` for the gateway's own default). A first `caching_sha2_password` login over plaintext needs TLS once (no RSA key exchange); after a TLS login the account's fast-auth entry lets plaintext logins through.

```sh
mysql -h 127.0.0.1 -P 13306 -u acme.app -psprig-dev-app --ssl-mode=VERIFY_IDENTITY --ssl-ca=deploy/compose/gateway-certs/ca.pem
mysql -h 127.0.0.1 -P 13306 -u acme.app -psprig-dev-app --ssl-mode=DISABLED
docker run --rm -v "$PWD/deploy/compose/gateway-certs/ca.pem:/ca.pem:ro" mariadb:11.8 \
    mariadb -h host.docker.internal -P 13307 -u acme.app -psprig-dev-app --ssl-ca=/ca.pem -e 'SELECT @@version_comment'
```

On Docker Desktop a container reaches the host as `host.docker.internal` (the certificate names it); `--network host` with 127.0.0.1 works only where host networking is enabled. The MariaDB 11.8 client verifies the server certificate by default, so give it `--ssl-ca`, or `--disable-ssl-verify-server-cert`, or `--skip-ssl`.

To run a second instance next to the first (another etcd, other ports), set `SPRIG_GATEWAY_DEV_STATE`, `SPRIG_ETCD`, `SPRIG_GATEWAY_MYSQL_PORT`, `SPRIG_GATEWAY_MARIADB_PORT`, `SPRIG_ADMIN_PORT`, `SPRIG_CTL_TELEMETRY_PORT` and `SPRIG_GW_TELEMETRY_PORT` for `up`; `status` and `down` need only `SPRIG_GATEWAY_DEV_STATE`.

## Three data centers

`deploy/compose/compose.3dc.yaml` simulates three DCs on one machine, each with its own etcd (the DC tier) and a MariaDB cluster in a different topology, plus a three-member global etcd tier with one member per DC. A `netem` service adds latency between the DCs' subnets with `tc netem`. Run it through `3dc.sh`, which always uses the project name `sprigdb-3dc` (the `.env` file's project name belongs to the single-DC setup):

```sh
cd deploy/compose
./3dc.sh up -d --build --wait     # about a minute; builds the small netem image first
./3dc.sh latency                  # ping between the DCs
./3dc.sh down -v                  # stop and delete the data
```

| DC | Subnet | MariaDB cluster | Ports: DC etcd, global etcd, MariaDB |
|---|---|---|---|
| mum1 | 10.10.1.0/24 | `mum1-c1`: primary + 2 replicas, semi-sync AFTER_SYNC | 34179, 34180, 34106–34108 |
| fra1 | 10.10.2.0/24 | `fra1-c1`: 3-node Galera | 34279, 34280, 34206–34208 |
| iad1 | 10.10.3.0/24 | `iad1-c1`: single node | 34379, 34380, 34306 |

One-way delays: mum1–fra1 30 ms, mum1–iad1 80 ms, fra1–iad1 60 ms, so a ping shows twice that. Change them with `SPRIG3DC_DELAY_MUM1_FRA1_MS`, `SPRIG3DC_DELAY_MUM1_IAD1_MS`, `SPRIG3DC_DELAY_FRA1_IAD1_MS` and `SPRIG3DC_JITTER_MS`. Traffic from the host through published ports isn't delayed. The layout can run next to the single-DC one but only once per Docker host.

## Integration tests

Integration tests use `sprig-testkit`. They are ignored by default (`#[ignore = "live: needs …"]`, naming the variables they read), and fail rather than skip when run with `--ignored` without those variables. Point the MariaDB-era ones at the single-DC environment with:

```sh
export SPRIG_TEST_ETCD=http://127.0.0.1:2379
export SPRIG_TEST_MARIADB_SINGLE=mysql://root:sprig-dev-root@127.0.0.1:13301
export SPRIG_TEST_MARIADB_REPLICATION=mysql://root:sprig-dev-root@127.0.0.1:13311,mysql://root:sprig-dev-root@127.0.0.1:13312,mysql://root:sprig-dev-root@127.0.0.1:13313
export SPRIG_TEST_MARIADB_GALERA=mysql://root:sprig-dev-root@127.0.0.1:13321,mysql://root:sprig-dev-root@127.0.0.1:13322,mysql://root:sprig-dev-root@127.0.0.1:13323
export SPRIG_TEST_DOCKER=1        # tests that start their own Compose projects
cargo test --workspace -- --ignored
```

A list holds the writer first. With `SPRIG_TEST_DOCKER=1`, clock-skew tests start throwaway MariaDB containers with `libfaketime` preloaded, from an image (`sprigdb-mariadb-faketime:<tag>`) they build once, which needs the network; the shared Compose servers' clocks are never skewed (faultd can't move one container's wall clock, see `sprig_testkit::faults::faketime`). `SPRIG_TEST_ENV_FILE=deploy/compose/env.3dc.toml` describes the three-DC layout instead (`sprig_testkit::Env`). `SPRIG_TEST_STRICT=1` turns a skip into a failure, as in CI; `SPRIG_TEST_KEEP=1` leaves Compose projects that tests start running after the test. CI runs in stages (`.github/workflows/ci.yml`): S0 (format, no design-book references, clippy, the workspace tests, the generated reference pages, `cargo deny`, Compose files, alert rules, dashboards and Studio's checks) on every push and pull request; S1's simulations and fuzz smoke on pull requests, `main`, weekly and on demand; S1's live suites, on the engine-only stack (`tools/live`) and on the MariaDB Compose stack, on demand and weekly; and S2, the three-DC MariaDB layout, weekly and on demand.
