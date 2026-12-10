<p align="center">
  <img src="brand/mascot/coralgold/png/01-waving-1024.png" width="220" alt="Sprig, the SprigDB axolotl, waving">
</p>

<h1 align="center">SprigDB</h1>

<p align="center">
  <b>One database for every data model. It runs itself.</b><br>
  An open-source, multi-model database with its own storage engine, built in Rust.
</p>

<p align="center">
  <a href="LICENSE"><img alt="Licence: Apache-2.0" src="https://img.shields.io/badge/licence-Apache--2.0-e0805a"></a>
  <img alt="Rust" src="https://img.shields.io/badge/built%20with-Rust-a5502c">
</p>

> **Not production-ready.** SprigDB is an early alpha in active development. One node and its seven protocols work today; copies and failover across nodes are built and still passing their gates. Expect changes before 1.0. See [what works today](#what-works-today), [how compatible it is](#compatibility-as-measured) and the [roadmap](docs/roadmap.md).

---

Say hello to **Sprig** 👋, the axolotl on this page. Axolotls regrow what they lose, and SprigDB aims to do the same for your data: it moves, reshapes and heals itself so you don't have to.

Your applications connect as they already do, with a MySQL or MariaDB driver, `mongosh`, `redis-cli`, a Neo4j driver, a Kafka client or an AMQP client. Behind that, every model lives in one storage engine of SprigDB's own: RocksDB underneath, multi-version transactions with row locks on top, and on a cluster each tenant's data replicated over Raft across nodes. MySQL, MariaDB and the other servers are not inside SprigDB; they are used only as reference servers in tests. SprigDB aims to take care of what normally needs a DBA:
- deciding where data lives;
- moving and replicating it as nodes come and go;
- keeping tenants apart;
- surviving a failed node.

## Why SprigDB

- **Many models, one store.** Tables, documents, key-value, vectors, full-text search, graphs, streams and queues in one engine, with transactions that span them.
- **Your drivers connect as they are.** SprigDB speaks the MySQL 8.4 and MariaDB 11.8 protocols, the MongoDB wire protocol, Redis (RESP2 and RESP3), Neo4j's Bolt, Kafka and AMQP 0-9-1 and 1.0, plus its own REST and gRPC APIs and its own binary protocol on port 54726. Each of the seven borrowed protocols is checked against the real server, run as a black box, and against its clients' own test suites ([numbers below](#compatibility-as-measured)).
- **Placement without a DBA.** On a cluster, each tenant's data is placed on nodes in distinct failure domains, replicated, and moved or re-replicated when a node drains or dies.
- **Indexes without a DBA.** Automatic indexing designs indexes from slow SQL queries, proves them by planning with and without them, builds them online and drops them when unused. This first form works for SQL today; documents come next.
- **Multi-tenant by design.** Tenant trees, inherited settings, grants per user and row-level security.
- **Logic next to the data.** Functions and triggers in KIRun, JavaScript or Lua, and sinks to other systems.
- **You stay in charge.** Every automatic decision can run on its own, wait for your approval, or only recommend.
- **Studio and `sprig`.** A browser workspace and a terminal shell with the same calm, coral-gold look.

## A look inside

| Studio | Editing a table |
|---|---|
| ![Studio's workspace with the explorer and the mascot](site/public/img/shots/welcome-light.png) | ![A table with staged edits: changed cells amber, new rows green, deleted rows struck through](site/public/img/shots/table-staged.png) |
| **Automatic indexing** | **`sprig`, the terminal UI** |
| ![Automatic indexing in the Performance section](site/public/img/shots/performance-light.png) | ![The sprig terminal UI with a result grid](site/public/img/shots/tui-grid.png) |

## What works today

As of 5 December 2026. "Built" means the code is in this repository and its tests pass, on one machine unless the row says otherwise. Speed and endurance gates run on cloud VMs; until a gate passes there, a feature is "in progress", however well it works on a laptop. No speed claims are made, and no benchmark numbers are published before the third alpha.

| Area | State | Notes |
|---|---|---|
| Storage engine | Built | Multi-version transactions, InnoDB-style row, gap and next-key locks, four isolation levels, savepoints, deadlock detection, one memory governor per node |
| SQL on the MySQL 8.4 and MariaDB 11.8 ports | Built | The ORM and OLTP subset each server answers in its own way: joins, subqueries, window functions, JSON, views, stored procedures, functions, triggers, events, sequences, partitions, online schema changes, planner statistics. Not yet: spatial types, system versioning, and the utf16, sjis, cp932, eucjpms, koi8r and latin7 character sets (being built) |
| Redis | Built | The Redis 7.4 data types, Lua scripts and functions, Streams, keyspace notifications. Not yet: the Redis 8 additions and `FT.AGGREGATE` |
| MongoDB documents | Built | CRUD, indexes, the common aggregation stages, transactions, change streams, `$text`, `$vectorSearch`. Not yet: collection validators (being built), `2d`/`2dsphere`, capped, time-series and clustered collections |
| Graphs over Bolt | Built | Cypher, checked against Neo4j 5.26 |
| Kafka streams, AMQP queues, sinks | Built | Including publishes inside SQL transactions, and streams and queues declared once for every tenant below a parent |
| Full-text search | Built | `MATCH ... AGAINST` scored as InnoDB scores it, MongoDB `$text`, Redis `FT.SEARCH` text queries, the search API. Not yet: `ngram` |
| Vector search | Built, being hardened | `VECTOR` columns and `VECTOR INDEX` as in MariaDB 11.8, hybrid search with full text, MongoDB `$vectorSearch`, a disk-based index for large sets. Redis and Neo4j vector queries scan exactly; their indexes are planned |
| Automatic indexing | Built, first form | For SQL: candidates from slow queries, what-if planning, online builds, drops of unused indexes, approvals. Next: document indexes, index usage measured by the executor, timed replay |
| Tenants and security | Built | A tenant tree, the MySQL grant system, row-level security, inherited data and settings, TLS on every listener |
| Logic | Built | Functions, triggers and schedules in SQL, JavaScript, KIRun and Lua |
| Backups | Built | Daily backups and point-in-time restore, on one node and on three |
| Studio and `sprig` | Built | The browser workspace and the terminal shell |
| SprigDB's own protocol | Built, off by default | Port 54726: one connection with many sessions, SDSQL for every model, `sprig --protocol native`, and drivers for Rust, TypeScript, Python, Java (JDBC) and Go (`database/sql`), checked by one recorded conformance suite |
| The single-node finish | Done | The code paths that date from SprigDB's earlier design on top of MariaDB are removed, and a CI guard keeps them out |
| Copies and failover across nodes | In progress | Replication over Raft, failover by election, routing from any node, reads from copies, placement, moving copies and adding nodes are built. Passed on cloud VMs (3–4 December): recovery from a killed node in about 2 s with no acknowledged write lost, a 24-hour soak with 850 injected faults and no acknowledged write lost, a sixth node joining, reads from copies, routing, tenant creation rate, Raft write throughput. Still open: one SQL benchmark line, large moves with a short pause, a lease fix for a frozen machine |
| One tenant across many nodes | In progress | Splitting tables into shards that are units of their own is built and passed its simulation gate. Deadlocks across nodes, schema changes across shards and backups across shards are being built; queries and every model across shards are planned |
| Several data centres | Planned | Standby data centres with automatic failover, zero-loss placement across three, rows stored in their own region |
| After that | Planned | Encryption at rest with per-tenant keys, external tables, materialized views, spatial indexes, analytic SQL on columnar storage, immutable tables, refreshable clones, a SQL firewall |

The [roadmap](docs/roadmap.md) has the stages and milestones.

## Compatibility, as measured

Compatibility is the only claim SprigDB makes today, so here is the evidence. Each line runs the same test suite, or the same commands, against SprigDB and against the real server in a container next to it, and compares. The servers are used only as black boxes. The numbers come from development builds of this repository on an arm64 build VM, on the dates given; they are not tagged releases yet.

**Drivers and ORMs, their own test suites** (pass / fail; 4 December 2026 unless noted)

| Suite | SprigDB | The real server |
|---|---|---|
| Hibernate ORM, MySQL port | 12,696 / 3 | MySQL 8.4: 12,693 / 6. The 3 failures fail on MySQL too |
| Django, full suite, MySQL port | 16,079 / 134 | MySQL 8.4: 16,103 / 110 |
| Rails Active Record, MySQL adapter | 8,385 / 34 | MySQL 8.4: 8,420 / 0 |
| SQLAlchemy, dialect and ORM tests | 1,524 / 23 and 1,472 / 5 | MySQL 8.4: 1,545 / 0 and 1,477 / 0 |
| MariaDB Connector/J | 1,969 / 39 of 2,061 run | MariaDB 11.8: 2,130 / 1 of 2,176. The gap is mostly spatial types and system versioning, refused for now |
| MySQL Connector/J, unit and simple tests | 466 / 42 | MySQL 8.4: 508 / 4. Most failures are the six character sets still being built |
| Mongoose (27 November) | 4,037 / 65 | MongoDB 8.0: 4,119 / 6 |
| MongoDB specification tests: CRUD, transactions, retryable writes, sessions, change streams (27 November) | 653 of 689 | MongoDB 8.0: 638 of 677 |

**Differential tests: the same commands, answer by answer**

| Protocol | Result | Server, date |
|---|---|---|
| Redis Lua scripts and functions | 223 of 223 commands answer the same (23 Nov); the corpus has since grown to 269 of 269 (28 Nov) | Redis 7.4.11 |
| Redis Streams | 4,097 commands, 0 differ | Redis 7.4.11, 27 Nov |
| Redis keyspace notifications | 272 of 272 commands send the same events | Redis 7.4.11 |
| MongoDB documents | 15,200 random commands, 0 mismatches | MongoDB 8.0.34, 21 Nov |
| SQL expressions | 112,500 per server: 99.94% equal on MariaDB, 99.99% on MySQL | MariaDB 11.8, MySQL 8.4, 21–22 Nov |
| SQL statements through the planner | 14,050 per server: 0 differ on MariaDB beyond 51 that depend on MariaDB's own plan; 1 differs on MySQL | MariaDB 11.8, MySQL 8.4, 21 Nov |
| Cypher | 117 of 117 statements; openCypher test kit 3,464 of 3,828 scenarios | Neo4j 5.26 |
| AMQP | 22 of 22 scenarios; pika 20 of 20 | RabbitMQ 4.1.0 |
| Kafka | the project's suite 8 of 8, kafka-python 5 of 5; no record lost over 30 leader kills | Apache Kafka 3.9 clients |

Isolation is checked with Elle (valid for SERIALIZABLE on both SQL ports, also under leader pauses and network partitions), and the replication code with simulators at 10,000 seeds each. Each suite's known failures are listed, with the reason for each, under `deploy/compose/clients*/expected`.

## Quick start

One node, every protocol, nothing else to install. Pick one:

**A container image** (any machine with Docker):

```sh
docker run --name sprigdb -v sprigdb-data:/var/lib/sprigdb \
  -p 127.0.0.1:3306:3306 -p 127.0.0.1:3307:3307 -p 127.0.0.1:27017:27017 \
  -p 127.0.0.1:6379:6379 -p 127.0.0.1:9092:9092 -p 127.0.0.1:8080:8080 \
  sprigdb:quickstart
```

**A tarball** (Linux with glibc 2.36 or newer, one per architecture):

```sh
tar xzf sprigdb-0.0.1-linux-arm64.tar.gz
cd sprigdb-0.0.1-linux-arm64
./bin/sprigdb-quickstart
```

Either way, SprigDB starts etcd, a controller, one node and a worker, creates the tenant `demo` with the user `demo.app`, and prints the password and how to connect:

```sh
mysql -h 127.0.0.1 -P 3306 -u demo.app -p'<password>'
mongosh "mongodb://demo.app:<password>@127.0.0.1:27017/shop?authSource=admin"
redis-cli -h 127.0.0.1 -p 6379 --user demo.app --pass '<password>'
```

```sql
CREATE DATABASE shop;
CREATE TABLE shop.orders (id INT PRIMARY KEY, status VARCHAR(20), total DECIMAL(10,2));
INSERT INTO shop.orders VALUES (1, 'paid', 42.50);
SELECT * FROM shop.orders;
CREATE STREAM shop.order_events PARTITIONS 1;   -- a Kafka topic, shop.order_events
```

There is no published image or tarball yet: build both with `deploy/quickstart/build.sh` on a Linux machine with Docker. The [quick start guide](docs/get-started/quick-start.md) has every step, Kafka included, and how to run from source with `tools/live/stack.sh`, which also starts three nodes that replicate each tenant over Raft.

**Studio** is served on the node's HTTP port, <http://127.0.0.1:8080/studio> (sign in as `demo.app`), when the build included it. The **`sprig`** shell is `cargo run -p sprig-shell --bin sprig -- --url http://127.0.0.1:8080 -u demo.app`.

## Documentation

- **[Concepts](docs/concepts/)**: what SprigDB is and how it works: tenants, clusters, shards, automatic indexing, approvals.
- **[Get started](docs/get-started/)** and **[Connect](docs/connect/)**: run it, then connect with MySQL, MongoDB, Redis, Bolt, Kafka, AMQP or REST.
- **[SQL](docs/sql/)**, **[Data models](docs/data-models/)**, **[Performance](docs/performance/)**, **[Security](docs/security/)**: using it.
- **[Operate](docs/operate/)**, **[Tools](docs/tools/)**, **[Troubleshooting](docs/troubleshooting/)**: running it.
- **[Reference](docs/reference/)**: every setting, error code, metric, REST route and command. These pages are generated from the code, so they always match this release.
- **[Developing SprigDB](docs/operate/development.md)**: building from source, the local environments, running a single role, the tests.

The same pages are published as a website, with search and a PDF download, from [`site/`](site/).

## Project status

SprigDB is under active development, and not yet ready for production. A single node, its protocols, Studio and `sprig` work today. Replication, failover and placement across nodes are built and still passing their gates on cloud VMs; until they pass, don't rely on them. Expect changes before 1.0. [What works today](#what-works-today) lists each area, and the [roadmap](docs/roadmap.md) the stages: a single-node alpha first, then copies and failover, then big tenants, then several data centres and 1.0. Releases and announcements will go to this repository's GitHub Releases and Discussions.

## Building from source

```sh
cargo build --workspace
cargo test --workspace          # tests that need a running stack are ignored here
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
tools/live/run.sh list          # the live suites, against a local stack
```

The checkers behind the correctness numbers (the kill loop, follower reads under faults, the SQL differential) are in [`tools/`](tools/README.md).

See [Developing SprigDB](docs/operate/development.md) for everything else.

## Licence

SprigDB is licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE).

**Clean room.** MySQL and MariaDB are under the GPL, MongoDB under the SSPL, and Redis 7.4 under the RSAL and SSPL; none of their code is in SprigDB. Its compatibility is written from public documentation, prose specifications and black-box tests against the real servers running in containers. No source code of those servers was copied, and the differential corpora are SprigDB's own, not the servers' test suites. The quick-start tarball and image also carry etcd, under Apache-2.0.

## Trademarks

MySQL, MariaDB, MongoDB, Redis, Neo4j, Apache Kafka and RabbitMQ are trademarks of their respective owners. SprigDB is not affiliated with or endorsed by any of them. It speaks their protocols and is compatible with their clients; it is not any of those products.

<p align="center">
  <img src="brand/mascot/coralgold/png/08-celebrating-1024.png" width="120" alt="Sprig celebrating">
</p>
