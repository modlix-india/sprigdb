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

The server is one binary; the role is a subcommand (`gateway`, `controller`, `worker`). Each role serves `/healthz`, `/readyz` and `/metrics` on port 9180 and drains on SIGTERM. The controller connects to etcd, bootstraps or verifies the deployment, elects a DC leader and runs the job scheduler (below).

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

`tools/live/stack.sh up` starts etcd in a container and a controller on the host (its configuration is `target/live-stack/controller.toml`). The first controller to start against an empty etcd bootstraps the deployment (`system.deployment_id`, `dcs/dc-a`, `ids/tenant`); the controllers then elect a DC leader that runs the job scheduler. Settings at global and dc scope are mirrored from etcd and apply live. Start a second one with `SPRIGDB_NODE_ID=ctl-2 SPRIGDB_TELEMETRY_BOOTSTRAP_ADDR=127.0.0.1:9181 SPRIGDB_CONTROLLER_ADMIN_ADDR=127.0.0.1:7481` and the same configuration file to see a hand-over on SIGTERM.

Each controller serves the Admin API (REST under `/admin/v1/`) on `[controller] admin_addr`, by default `127.0.0.1:7480` (the stack's is 127.0.0.1:45080); `sprigctl` talks to it (`--endpoint`, or `SPRIGCTL_ENDPOINT`), never to etcd. A non-loopback address needs `[controller] admin_token_file`, whose token `sprigctl` sends from `--token-file`. Calls that write DC records go to the DC leader; elsewhere they fail with 39504, naming it.

```sh
tools/live/stack.sh up
tools/live/stack.sh ctl dc list
tools/live/stack.sh ctl dc show dc-a          # includes the current leader
tools/live/stack.sh ctl dc register ams1 --tags jurisdiction=EU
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

## Local environment

For an engine-only stack (etcd, a controller and one to five gateways, no MariaDB), use `tools/live/stack.sh`; see the [Quick start](../get-started/quick-start.md) and [Deploy with Docker Compose](deploy-compose.md#engine-only-stack). `tools/live/stack.sh tenant acme sprig-dev-app` makes tenant `acme` with the login `acme.app`; `tools/live/stack.sh env acme sprig-dev-app` prints every address.

The listeners take TLS `optional` with the development certificate in `deploy/compose/gateway-certs/` (made once with `openssl`, git-ignored; see the Quick start). A first `caching_sha2_password` login over plaintext needs TLS once (no RSA key exchange); after a TLS login the account's fast-auth entry lets plaintext logins through.

```sh
mysql -h 127.0.0.1 -P 45106 -u acme.app -psprig-dev-app --ssl-mode=VERIFY_IDENTITY --ssl-ca=deploy/compose/gateway-certs/ca.pem
mysql -h 127.0.0.1 -P 45106 -u acme.app -psprig-dev-app --ssl-mode=DISABLED
docker run --rm -v "$PWD/deploy/compose/gateway-certs/ca.pem:/ca.pem:ro" mariadb:11.8 \
    mariadb -h host.docker.internal -P 45107 -u acme.app -psprig-dev-app --ssl-ca=/ca.pem -e 'SELECT @@version_comment'
```

On Docker Desktop a container reaches the host as `host.docker.internal` (the certificate names it); `--network host` with 127.0.0.1 works only where host networking is enabled. The MariaDB 11.8 client verifies the server certificate by default, so give it `--ssl-ca`, or `--disable-ssl-verify-server-cert`, or `--skip-ssl`.

## Integration tests

Integration tests use `sprig-testkit`. They are ignored by default (`#[ignore = "live: needs …"]`, naming the variables they read), and fail rather than skip when run with `--ignored` without those variables. `tools/live/run.sh` starts what each suite needs (the engine-only stack, reference servers in containers), sets its variables and runs it; [tools/live/README.md](../../tools/live/README.md) lists the suites and the variables of the tests that run on their own.

With `SPRIG_TEST_DOCKER=1`, tests may start their own containers: clock-skew tests start throwaway MariaDB containers with `libfaketime` preloaded, from an image (`sprigdb-mariadb-faketime:<tag>`) they build once, which needs the network (faultd can't move one container's wall clock, see `sprig_testkit::faults::faketime`). `deploy/compose/compose.yaml` keeps the test kit's fault-injection (`faults`: toxiproxy, faultd) and Elle (`elle`) containers. `SPRIG_TEST_STRICT=1` turns a skip into a failure, as in CI; `SPRIG_TEST_KEEP=1` leaves Compose projects that tests start running after the test. CI runs in stages (`.github/workflows/ci.yml`): S0 (format, no design-book references, clippy, the workspace tests, the generated reference pages, `cargo deny`, Compose files, alert rules, dashboards and Studio's checks) on every push and pull request; S1's simulations and fuzz smoke on pull requests, `main`, weekly and on demand; and S1's live suites on the engine-only stack (`tools/live`), on demand and weekly.
