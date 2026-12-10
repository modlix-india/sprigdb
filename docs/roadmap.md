---
title: Roadmap
audience: [user, dba, operator]
---

# Roadmap

SprigDB is announced in stages, each at a point where something real works. It is not ready for production until 1.0. This page says what each stage needs and where it stands. It gives no dates: each stage comes when its gates pass.

State as of 5 December 2026.

## How progress is measured

- **Built** means the code is in the repository and its tests pass.
- **Gate passed** means a milestone's gate was met under its own rules. Correctness gates (simulations with thousands of seeds, kill loops, isolation checkers) run on our own machines. Speed and endurance gates run on identical cloud VMs, against the named server at the same durability, from a committed build. A laptop result is recorded, never counted.
- A milestone is done only when its gate passes. If a release's gate fails, the next release waits.
- Benchmark numbers are published from the third alpha on, with their method and the build they ran on. Until then the public claim is compatibility: suites and differential tests against the real servers, with their dates.

## The stages

| Stage | What it shows | What it needs | State |
|---|---|---|---|
| 0: groundwork | An honest README and this roadmap; GitHub Releases and Discussions to follow along | These pages; nothing is announced before Alpha 1 | Drafted, waiting for review |
| Alpha 1: a single node | One node that speaks seven protocols, checked against the real servers; automatic indexing for SQL | The single-node finish, and a quick start that works on a clean machine in five minutes from one binary or one container image | In progress: the quick start works (`deploy/quickstart`) and the MariaDB-era code is gone; Studio's reads and any-data queries are still being built |
| Alpha 2: copies and failover | A node dies and the data stays up | Every gate of release N1 (M0 to M10) | In progress: most cloud gates passed; three lines open (below) |
| Alpha 3: big tenants | One tenant larger than one machine, split and rebalanced online | Every gate of release N2 (M11 to M17) | Started: M11 built, M12 to M17 being built |
| Several data centres, then 1.0 | The full scope: every protocol, sharding and several data centres, with the benchmark results and a production-readiness statement | Release N3 (M18 to M20), then the launch work | Planned |

## The single-node finish (for Alpha 1)

| Work | State |
|---|---|
| The catalog stored in the engine; every database an engine database | Done |
| New tenants created entirely on the engine | Done |
| The code paths from SprigDB's earlier design on top of MariaDB removed from the node, the controller and the worker, then their crates deleted | Done: the MariaDB-era crates and code paths are gone, and a CI guard keeps them out |
| A quick start on a clean machine in five minutes, from one container image or one tarball | Works: `deploy/quickstart` (image and tarball not published yet) |
| Studio reading every moved table through the public API | In progress |
| Any data from any connection: SQL over collections, MongoDB over tables, Redis queries, streams joined with tables | First slices built |
| SQL views | Done |

## N1: copies and failover (for Alpha 2)

Each tenant on three nodes, failover by election, tenants spread over the nodes and moved online, connections accepted on any node. Every tenant still fits on one node.

| Milestone | What it gives | State |
|---|---|---|
| M0 Units on one node | Each tenant's data a unit of its own | Built; gate met on our machines |
| M1 Change log | MongoDB change streams, sinks, triggers and change topics on engine data | Built on one node |
| M2 Backups | Daily backups and restore to a moment | Built, on one node and on three |
| M3 Atomic commit across units | A transaction across tenants commits whole | Built |
| M4 Raft | Replication over Raft, simulated before use | Built; the write-throughput line against etcd passed on cloud VMs |
| M5 Replicated units | Three copies per tenant; a dead node fails over in seconds | In progress: Redis, MongoDB, AMQP, Kafka and the kill loops passed on cloud VMs; of the SQL benchmark, two of its three workloads passed, and the read-only one, fixed since and passing on our build VM, runs again in the next cloud window |
| M6 Catalog and placement | Every node finds every tenant; new tenants on three nodes in distinct failure domains | Built; the creation-rate gate passed |
| M7 Routing | Any node accepts any connection and hands it to the leader | Built; throughput at saturation and the added latency at eight connections passed |
| M8 Follower reads | Copies answer reads, never older than what the client last wrote | Built; the read-scaling gate passed |
| M9 Operations | Re-replication, node drain and removal, rolling upgrades, clock checks, a Kubernetes chart | Built; recovery from a killed node passed (p99 2.08 s, nothing lost); the 24-hour soak passed (850 faults, 0 of 5,470,833 acknowledged writes missing). A paused (not dead) leader now hands over within seconds; a lease fix for a whole frozen machine is being built |
| M10 Placement and moves | Copies and leaders moved between nodes; a node added by starting it | Built; a sixth node joining and 50 MB moves passed; 3 GB and 50 GB moves missed their pause line, fixes landed and wait for the next cloud window |

## N2: big tenants (for Alpha 3)

One tenant across several nodes, with transactions and consistent reads across them.

| Milestone | What it gives | State |
|---|---|---|
| M11 Shards as units | Tables split and merged online, each shard a unit of its own | Built; its simulation gate passed; the large split on cloud VMs is still to run |
| M12 Global snapshot | One consistent read across shards | Being built |
| M13 SQL across shards | Queries, ids, unique and foreign keys across shards; reference tables | Started: shard placement of its own |
| M14 Deadlocks across nodes | A deadlock answered at once instead of a timeout | Built; its live gate is open |
| M15 Every model across shards | Redis slots, graph shards, sharded collections, partitions, queues | Planned |
| M16 Online schema changes across shards | Index builds and column changes over many shards | Being built |
| M17 Feed and backups across shards | One change feed and one backup point per tenant | Being built |

## N3: several data centres (then 1.0)

| Milestone | What it gives | State |
|---|---|---|
| M18 Standby data centres | A tenant's home in one data centre, standbys in others, automatic failover and planned fail-back | Planned |
| M19 Zero-loss | Voting copies in three data centres; nothing lost when one is lost | Planned |
| M20 Regional | Each row stored in its own region | Planned |

## Beside the milestones

- **The rest of SQL:** spatial indexes, analytic SQL on columnar storage, system versioning, engine cursors for prepared statements.
- **Search:** `ngram`, Redis `FT.AGGREGATE`; vector indexes for Redis keys and graph nodes; vector indexes copied to every replica.
- **Automatic indexing** for documents, index usage recorded by the executor, timed replay before a build.
- **Security:** encryption at rest with per-tenant keys, before any customer data; a SQL firewall.
- **Clients and data:** the native protocol's drivers on package registries (npm, PyPI, Maven Central, a Go module), .NET, external tables, materialized views, immutable tables, refreshable clones, data sharing.

## Following along

Releases and announcements will go to the repository's GitHub Releases and Discussions. Try the single node with the [quick start](get-started/quick-start.md).
