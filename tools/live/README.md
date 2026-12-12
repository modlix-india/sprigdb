# Live test suites

A live test needs something running: a SprigDB stack, a reference server
(Redis, MongoDB, MySQL), etcd, Docker. Each one is marked

```rust
#[ignore = "live: needs SPRIG_TEST_MONGO_URI; tools/live/README.md"]
```

so `cargo test` and `cargo nextest run` list it as ignored (skipped) instead
of passing it without running. Run on purpose (`--ignored`,
`--run-ignored all`) without its variables, it fails: a green run means the
tests ran. The attribute's text names the variables the test reads; the
test file's header says what each holds.

## The local stack

```sh
cargo build -p sprigdb -p sprigctl          # target/debug/sprigdb, sprigctl
tools/live/stack.sh up 1                    # etcd container, controller, gateway 1
tools/live/stack.sh tenant live             # tenant live, login live.app / sprig-live-app
tools/live/stack.sh env live                # the addresses, as VAR=value lines
tools/live/stack.sh pause gw2               # SIGSTOP one gateway: stopped, not dead (it keeps its sockets)
tools/live/stack.sh cont gw2                # SIGCONT: it runs on from where it stopped
tools/live/stack.sh down                    # stop and remove etcd (the next `up` starts the engines empty, logs kept)
tools/live/stack.sh purge                   # down, and delete target/live-stack too
```

`pause` and `cont` are for failover tests: a paused leader keeps its lease
and connections but answers nothing, unlike `kill` (SIGKILL) or `stop`.

`up 3` starts three gateways whose units replicate over Raft, for the
checkers in `tools/checkers`. Without Raft TLS (`SPRIGDB_ENGINE_RAFT_TLS_DIR`)
they start only with `SPRIGDB_ENGINE_INSECURE_CLUSTER=true` in the
environment, as on a development machine. Ports are on 127.0.0.1 from a base of 45000
(`SPRIG_LIVE_PORT`): gateway n's MySQL port is 45000 + 100n + 6, MariaDB +7,
Redis +9, MongoDB +4, HTTP +1, Kafka +2, AMQP +5, Bolt +0, native +10
(the SprigDB native protocol, enabled on the stack, TLS optional); `stack.sh port
<n> <listener>` prints one. The script's header lists every variable. These
matter most:

- `SPRIG_LIVE_WORKER=1` makes `up` start a worker as well, so sinks and
  scheduled jobs run.
- `SPRIG_LIVE_GW1_LISTEN` gives some of gateway 1's listeners fixed ports
  as `listener=port` pairs (`mongo=28017,redis=26379`), so a client
  harness keeps the port it expects.
- `SPRIG_LIVE_LOG` is the controller's and gateways' log filter (default
  `info`), e.g. `info,sprig_raft::engine_node=debug`. The logs are in
  `target/live-stack/` (`SPRIG_LIVE_STATE`), one file per process.
- `SPRIG_LIVE_PLACEMENT=off` makes every node hold every tenant's unit;
  unset, the product's default (placement on) applies.
- `SPRIG_LIVE_RAFT_TLS=issued` runs Raft over mutual TLS with issued node
  certificates, as the chart's issued mode does: each gateway makes its key
  in `$S/raft-tls-<n>` and the controller's internal CA (its key made by the
  script) signs it (SE2130).
- The gateways start with `SPRIGDB_KEK_DEV=allow`, since their key-encryption
  key is the development one inside each engine directory, which a node
  otherwise refuses (SE2029). `SPRIGDB_KEK_DEV=` (empty) tests the refusal.

### Several data centres on one machine

```sh
tools/live/stack.sh up --dcs a:3,b:3,w:1 --wan a-b=30,a-w=60,b-w=80
tools/live/stack.sh wan a-b=50,a-w=60,b-w=80   # rewrite every gateway's delays from round trips
tools/live/stack.sh link gw1 gw4 100          # an extra round trip between two gateways (off clears it)
tools/live/stack.sh delays                    # print the delay files
tools/live/stack.sh ctlat b node finalize     # sprigctl against DC b's controller
```

`up --dcs` starts DCs `dc-a`, `dc-b`, `dc-w` (2 to 4 DCs, 9 gateways at most,
numbered in that order), an etcd per DC tier plus the global one, and a
controller per DC: the first DC's bootstraps, the others are registered
with `sprigctl dc register`. `--wan` gives round trips in ms between DCs,
half each way. The delays come from each gateway's link delay file
(`SPRIGDB_TEST_LINK_DELAY_FILE`), which a node reads only on a test
cluster, so the gateways get `SPRIGDB_ENGINE_INSECURE_CLUSTER=true`.
Gateways 6 to 9 use ports from `B`+520 (below `B`+600); the script's header
lists them. `run.sh dc-smoke` runs this layout and checks it (SE2109).

## Suites

```sh
tools/live/run.sh list
tools/live/run.sh redis-engine     # Docker only: a reference Redis 7.4.11
tools/live/run.sh redis            # + the stack: the gateway's Redis port
tools/live/run.sh mongo            # + the stack and a reference MongoDB 7.0.48 (8.0.34 won't start on Linux 6.19+), started as a one-member replica set (rs0) because change streams need one
tools/live/run.sh elle             # three gateways, placement on: Elle list-append on both SQL ports (SE1106)
tools/live/run.sh elle-sharded     # the same over a table split four ways, clocks skewed; ELLE_PAUSES=1 also pauses unit leaders (SE1614)
tools/live/run.sh isolation        # three gateways, tenants isoa and isob: no physical name leaks, object settings on every gateway, grants and revokes across gateways
tools/live/run.sh kafka            # + the stack and its Kafka port: sprig-proto-kafka's 8 live tests (SPRIG_LIVE_GATEWAYS=3: three gateways)
tools/live/run.sh gateway          # one gateway and a worker: sprig-gateway's live tests that ran on the MariaDB Compose stack before (SE1501)
tools/live/run.sh rls              # the gateway suite's stack: row-level security over SQL, definer routines, Redis keys and search
tools/live/run.sh gateway3         # three gateways: the ones that need a second gateway (a forwarded Studio cursor, a drain)
tools/live/run.sh soak             # soak_live for SPRIG_SOAK_SECONDS (default 600): rebinds, certificate rotation, live settings under load
tools/live/run.sh logins-notls     # MySQL/MariaDB logins without TLS: mysql 8.4/8.0, mariadb, sysbench, Connector/J (SPRIG_LIVE_GATEWAYS=3: three gateways)
tools/live/run.sh dc-smoke        # three DCs on this machine (stack.sh up --dcs): the DCs and their controllers, every delay file, SQL through gateway 1, a commit's extra round trip while its DC is 100 ms away, a clean shutdown
```

`logins-notls` runs `logins_notls.sh` against tenant `notls`: the RSA
exchange and fast cache of `caching_sha2_password`, `FLUSH PRIVILEGES`,
`mysql_native_password`, `sha256_password` and 1524 for other plugins,
with MySQL 8.4's and 8.0's `mysql`, MariaDB 11.8's `mariadb`, sysbench,
and MySQL and MariaDB Connector/J. It needs Docker (the mysql:8.4.11,
mariadb:11.8.9 and eclipse-temurin:21-jdk images), sysbench, curl,
openssl and a `mysql` client on the host, and fetches the two driver jars
from Maven Central once (`NOTLS_JARS` names their folder).

The `gateway` suites make what those tests expected of a private
deployment: tenants `acme` and `globex` (login `app`, password
`sprig-dev-app`) and the child tenants the inheritance tests read, `app`
holding `SPRIG_SINK_ADMIN`, the database `gwbig`, acme's Redis database (a
first Redis command), `sink.internal_destinations` covering loopback,
`api.stream.heartbeat_seconds = 1`, and HTTPS on gateway 1 (`B`+108). The
binaries they run are `GATEWAY_TESTS` in `run.sh`; `tools/live/stack.sh
setdc` is the dc-setting command the tests call.

`sink_test_live` (`TEST CONNECTION` and `TEST SINK`) runs in the `gateway`
suite against acme's AMQP and HTTP ports, a webhook receiver the test
starts on `B`+176 and a port nobody listens on, `B`+177; both are on
acme's `sink.destination_allowlist`, with loopback on
`sink.internal_destinations`. Its PostgreSQL, Kafka and MinIO checks run
only when `SPRIG_TEST_SINKTEST_PG`, `_KAFKA` and `_S3` (with their
passwords and keys) name a server; the suite sets none of them.

The `kafka` suite makes what those tests read before it runs them: TLS
(optional) on the Kafka port, a database, a user with a retained second
password, a user without SCRAM verifiers (exported, dropped and imported
again, as an imported account arrives), a consumer group whose offsets are
committed from SQL and compared with what Kafka prints, and a `FOR EACH
TENANT` stream with records in a member tenant. Its stream names carry
the run's process id, so it also runs on a stack it ran on before. The tests'
client bootstraps from `SPRIG_KAFKA_ADDR` (gateway 1's by default) and
follows Metadata as Kafka clients do (the controller for topic DDL and
groups, each partition's leader for produce and fetch, Metadata again on
NOT_LEADER), so `SPRIG_LIVE_GATEWAYS=3 tools/live/run.sh kafka` runs all 8
on three gateways too.

Studio's end-to-end suite has its own harness on this stack:

```sh
tools/live/studio-e2e.sh up        # stack.sh up 1 with Studio's HTTP and AMQP ports, tenants acme and globex
tools/live/studio-e2e.sh setup     # settings, child tenant, index recommendations, tokens, operators
tools/live/studio-e2e.sh run --project chromium
tools/live/studio-e2e.sh down
```

It needs a gateway built with Studio (`SPRIG_STUDIO_DIST=$PWD/studio/dist
cargo build -p sprigdb -p sprigctl`), Node 22 with pnpm, the mysql client,
jq and openssl.

`run.sh` starts what the suite needs, sets its `SPRIG_TEST_*` variables,
runs its ignored tests one at a time, and removes its containers (`--keep`
leaves them). Its containers and the stack's etcd are named from
`LIVE_PREFIX` (`<prefix>-redis-ref`, `<prefix>-mongo-ref`, `<prefix>-etcd`;
default `<agent>-live` on the build VM, else `sprig-live-$USER`), so two
agents' runs on one machine don't remove each other's; give each run its
own `SPRIG_LIVE_PORT` and `SPRIG_LIVE_REF_PORT` too.

`shard_split_live` checks that nothing was lost by reading the table in
primary-key ranges of `SPRIG_SPLIT_CHECK_CHUNK` rows (default 50,000), so a
20M-row table never needs one result that large (39003, SE2046).

Moves on emulated cloud volumes (Linux, sudo; each gateway's engine on a
volume of its own with capped I/O) have their own harness,
`tools/live/m10follow/` (see its README.md; SE2122).

The engine-only stack also runs `sprig-gateway`'s `engine_only_live` and
`engine_live` with the stack's variables (`stack.sh env live`, plus
`SPRIG_TEST_ENGINE_PORTS=<mysql port>,<mariadb port>`,
`SPRIG_TEST_ENGINE_USER`, `SPRIG_TEST_ENGINE_PASSWORD`, and `SPRIG_LIVE_STATE`
for the log checks); `engine_only_live`'s follower-login test needs `up 3`. CI's "S1 live suites (engine)" job runs `redis-engine` and,
on demand, the others.

## Tests that still need an environment of their own

Most live tests were written for the stacks before the engine (MariaDB
clusters on Compose) or for one agent's private deployment, and read
variables no suite above sets. They are
ignored like the rest; run one by setting the variables its `#[ignore]`
text names and

```sh
cargo test -p <crate> --test <file> -- --ignored <test name>
```

CI's MariaDB jobs `integration`, `three-dc`, `connectors`, `m03` and `m04`
were removed with the MariaDB backend, and so were the Compose harnesses
`deploy/compose/m03/` and `deploy/compose/m05/` (`isolation` runs their
suites on the engine; SE1788). `studio-e2e` runs on this stack
(`studio-e2e.sh`). sprig-gateway's tests that checked engine behaviour on
the old Compose stack run in the `gateway`, `gateway3` and `soak` suites
(SE1501); the ones that needed MariaDB itself were deleted. Those that
still fail on the engine are listed in SE1501 with what they hit.

Some tests are not marked, on purpose: child processes that a kill test
starts through the test harness (`*_child`), tools that run through the
harness (fixture capture, fuzz-seed writers, probes), and tests that run
in process and skip one step when pointed at a server. A few live tests
also skip an optional step when its extra variable is unset (a direct
backend probe, an Elle check); the test itself still runs.
