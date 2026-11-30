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

> **Early and not production-ready.** SprigDB is in active development. One node and its protocols work today; copies and failover across nodes are built and still passing their gates. Expect changes before 1.0. See [what works today](#what-works-today) and the [roadmap](docs/roadmap.md).

---

Say hello to **Sprig** 👋, the axolotl on this page. Axolotls regrow what they lose, and SprigDB aims to do the same for your data: it moves, reshapes and heals itself so you don't have to.

Your applications connect as they already do, with a MySQL or MariaDB driver, `mongosh`, `redis-cli`, a Neo4j driver, a Kafka client or an AMQP client. Behind that, every model lives in one storage engine of SprigDB's own: RocksDB underneath, multi-version transactions with row locks on top, and on a cluster each tenant's data replicated over Raft across nodes. MySQL, MariaDB and the other servers are not inside SprigDB; they are used only as reference servers in tests. SprigDB aims to take care of what normally needs a DBA:
- deciding where data lives;
- moving and replicating it as nodes come and go;
- keeping tenants apart;
- surviving a failed node.

## Why SprigDB

- **Many models, one store.** Tables, documents, key-value, vectors, full-text search, graphs, streams and queues in one engine, with transactions that span them.
- **Your drivers connect as they are.** SprigDB speaks the MySQL 8.4 and MariaDB 11.8 protocols, the MongoDB wire protocol, Redis (RESP2 and RESP3), Neo4j's Bolt, Kafka and AMQP 0-9-1 and 1.0, plus REST and gRPC. Each is checked against the real server in differential tests.
- **Placement without a DBA.** On a cluster, each tenant's data is placed on nodes in distinct failure domains, replicated, and moved or re-replicated when a node drains or dies.
- **Indexes without a DBA.** Automatic indexing designs indexes from slow queries, proves them by planning with and without them, builds them online and drops them when unused.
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

As of 30 November 2026. "Built" means the code is in this repository and its tests pass, on one machine unless the row says otherwise. Speed and endurance gates run on cloud VMs; until a gate passes there, a feature is "in progress", however well it works on a laptop. No benchmark numbers are published before the third alpha.

| Area | State | Notes |
|---|---|---|
| Storage engine | Built | Multi-version transactions, InnoDB-style row, gap and next-key locks, four isolation levels, savepoints, deadlock detection |
| SQL on the MySQL 8.4 and MariaDB 11.8 ports | Built | The ORM and OLTP subset each server answers in its own way: joins, subqueries, window functions, JSON, views, stored procedures, functions, triggers, events, sequences, partitions, online schema changes, planner statistics. Checked statement by statement against both servers |
| Redis | Built | Every data type, Lua scripts and functions, Streams |
| MongoDB documents | Built | CRUD, indexes, the common aggregation stages, transactions, change streams, `$vectorSearch` |
| Graphs over Bolt | Built | Cypher, checked against Neo4j |
| Kafka streams, AMQP queues, sinks | Built | Including publishes inside SQL transactions, and streams and queues declared once for every tenant below a parent |
| Full-text search | Built for SQL | `MATCH ... AGAINST` scored as InnoDB scores it, on `FULLTEXT` keys and search indexes. MongoDB `$text`, Redis `FT.*` text queries and `ngram`: planned |
| Vector search | Built, being hardened | `VECTOR` columns and `VECTOR INDEX` as in MariaDB 11.8, hybrid search with full text, MongoDB `$vectorSearch`, Redis and Neo4j vector indexes, a disk-based index for large sets |
| Automatic indexing | Built | For SQL; document indexes planned |
| Tenants and security | Built | A tenant tree, the MySQL grant system, row-level security, inherited data and settings, TLS on every listener |
| Logic | Built | Functions, validations, triggers and schedules in SQL, JavaScript, KIRun and Lua |
| Backups | Built | Daily backups and point-in-time restore, on one node and on three |
| Studio and `sprig` | Built | The browser workspace and the terminal shell |
| Copies and failover across nodes | In progress | Replication over Raft, failover by election, routing from any node, reads from copies, placement, moving copies and adding nodes are built. Passed on cloud VMs so far: recovery from a killed node with no acknowledged write lost, a sixth node joining without churn, reads from copies, routing throughput, tenant creation rate. Still open: the SQL benchmark, a 24-hour chaos soak, large moves with a short pause, Raft write throughput |
| The single-node finish | In progress | Removing the last code paths that date from SprigDB's earlier design on top of MariaDB |
| One tenant across many nodes | In progress | Splitting a table into shards that are units of their own is built; transactions, queries and every model across shards are planned |
| Several data centres | Planned | Standby data centres with automatic failover, zero-loss placement across three, rows stored in their own region |
| After that | Planned | Encryption at rest with per-tenant keys, a native SprigDB driver, external tables, materialized views, spatial indexes, analytic SQL on columnar storage, immutable tables, refreshable clones, a SQL firewall |

The [roadmap](docs/roadmap.md) has the stages and milestones.

## Quick start

You need Docker (for etcd), `jq`, and Rust: `rust-toolchain.toml` pins the version, and rustup installs it on first use.

```sh
# 1. Build the node and the command-line tool
cargo build -p sprigdb -p sprigctl

# 2. etcd in a container, a controller and one node on your machine (tools/live/README.md)
tools/live/stack.sh up 1

# 3. A tenant, acme, with the user app
tools/live/stack.sh tenant acme sprig-dev-app

# 4. Connect with any MySQL client (port 45107 is the MariaDB persona)
mysql -h 127.0.0.1 -P 45106 -u acme.app -psprig-dev-app --ssl-mode=REQUIRED
```

```sql
CREATE DATABASE shop;
CREATE TABLE shop.orders (id INT PRIMARY KEY, status VARCHAR(20), total DECIMAL(10,2));
INSERT INTO shop.orders VALUES (1, 'paid', 42.50);
SELECT * FROM shop.orders;
```

`tools/live/stack.sh up 3` starts three nodes that replicate each tenant over Raft; `tools/live/stack.sh down` stops everything.

**Studio** is served on the node's HTTP port, <http://127.0.0.1:45101/studio> (sign in as `acme.app`), from a build that includes it: `cd studio && pnpm install && pnpm build`, then build `sprigdb` again (it embeds `studio/dist`). The **`sprig`** shell is `cargo run -p sprig-shell --bin sprig -- --url http://127.0.0.1:45101 -u acme.app`.

These credentials are for local development only. Never reuse them.

## Documentation

- **[Concepts](docs/concepts/)**: what SprigDB is and how it works: tenants, clusters, shards, automatic indexing, approvals.
- **[Get started](docs/get-started/)** and **[Connect](docs/connect/)**: run it, then connect with MySQL, MongoDB, Redis, Bolt, Kafka, AMQP or REST.
- **[SQL](docs/sql/)**, **[Data models](docs/data-models/)**, **[Performance](docs/performance/)**, **[Security](docs/security/)**: using it.
- **[Operate](docs/operate/)**, **[Tools](docs/tools/)**, **[Troubleshooting](docs/troubleshooting/)**: running it.
- **[Reference](docs/reference/)**: every setting, error code, metric, REST route and command. These pages are generated from the code, so they always match this release.
- **[Developing SprigDB](docs/operate/development.md)**: building from source, the local environments, running a single role, the tests.

The same pages are published as a website, with search and a PDF download, from [`site/`](site/).

## Project status

SprigDB is under active development, and not yet ready for production. A single node, its protocols, Studio and `sprig` work today. Replication, failover and placement across nodes are built and still passing their gates on cloud VMs; until they pass, don't rely on them. Expect changes before 1.0. [What works today](#what-works-today) lists each area, and the [roadmap](docs/roadmap.md) the stages: a single-node alpha first, then copies and failover, then big tenants, then several data centres and 1.0.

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

SprigDB's compatibility with other servers is written from prose specifications and black-box tests against the real servers. No source code of those servers was copied.

## Trademarks

MySQL, MariaDB, MongoDB, Redis, Neo4j, Apache Kafka and RabbitMQ are trademarks of their respective owners. SprigDB is not affiliated with or endorsed by any of them. It speaks their protocols and is compatible with their clients; it is not any of those products.

<p align="center">
  <img src="brand/mascot/coralgold/png/08-celebrating-1024.png" width="120" alt="Sprig celebrating">
</p>
