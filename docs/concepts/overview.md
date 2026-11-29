---
title: How SprigDB works
audience: [user, dba, operator]
sidebar:
  order: 1
---

# How SprigDB works

SprigDB is a database with its own storage engine. Applications connect to it with the clients they already use: MySQL and MariaDB drivers, MongoDB drivers, Redis clients, Neo4j drivers, Kafka and AMQP clients, or plain HTTP. Every protocol reads and writes the same data, which SprigDB keeps on its nodes' local disks. There is no other database to install.

It does jobs that otherwise need a DBA and an operations team:

- **Replication and failover.** On three or more nodes, each tenant's data is copied over Raft, and a new leader takes over within seconds when a node fails.
- **Placement.** It decides which nodes hold each tenant's data, and makes new copies when a node is lost.
- **Indexing.** It creates indexes from the queries it sees.
- **Isolation.** Every tenant's data is a separate range of keys, and every request runs as one tenant.

## The pieces

```text
  MySQL    MariaDB   MongoDB   Redis   Bolt   Kafka   AMQP   HTTP (REST, gRPC)
    │         │         │        │      │      │       │         │
┌───▼─────────▼─────────▼────────▼──────▼──────▼───────▼─────────▼──────────┐
│ one SprigDB node (one process: `sprigdb gateway`)                         │
│ Front ends   one per protocol: TLS, login, the tenant                     │
│ Logic        functions, validations, triggers (SQL, JavaScript, KIRun,   │
│              Lua), in the caller's transaction                            │
│ Execution    the SQL planner, MongoDB plans, Redis commands, Cypher,      │
│              stream and queue operations                                  │
│ Storage      MVCC and InnoDB-style locks over a RocksDB keyspace, stream  │
│ engine       segment files, full-text indexes, the commit log, the change │
│              log                                                          │
└───────────────┬───────────────────────────────────────────────────────────┘
                │ Raft, node to node (three or more nodes)
┌───────────────▼────────────────┐
│ copies on other nodes          │
└────────────────────────────────┘
 Control plane (etcd): the tenant directory, where each tenant's data lives,
 leases, settings, jobs. One per data centre, plus a small global tier.
```

**The `sprigdb` binary** runs in one role, chosen by a subcommand:

| Role | Where it runs | What it does |
|---|---|---|
| `sprigdb gateway` | Every node; one per machine | The SprigDB node: every client listener, logins, planning and execution, the logic layer, and the storage engine with its data on the machine's disk |
| `sprigdb controller` | Every data centre; one leader per data centre | Creating tenants and placing their data on nodes, node health and removal, settings, automatic indexing decisions, scheduling jobs |
| `sprigdb worker` | Every data centre, as many as you need | Work that leaves the data: sinks to outside systems, and scheduled jobs that only call out |
| `sprigdb operator` | One per Kubernetes cluster | Runs SprigDB on Kubernetes |

The binary still has an `agent` role, which installs and watches MariaDB on VMs for the earlier MariaDB-based design. Nodes on the storage engine don't use it.

`sprigctl` is the operator's command-line tool, and `sprig` is the shell for everyone. [Studio](../tools/studio.md) is the browser workspace, served by every gateway.

The only other moving part is **etcd**.

## Ports

| Port | Listener | On by default | TLS by default |
|---|---|---|---|
| 3306 | MySQL 8.4 persona | yes | required |
| 3307 | MariaDB persona | yes | required |
| 8080 | HTTP: REST, gRPC and Studio | yes | off |
| 8443 | HTTPS: the same, with TLS | yes | required |
| 27017 | MongoDB | no | required |
| 6379 | Redis | no | required |
| 7687 | Neo4j Bolt | no | required |
| 9092 | Kafka | no | required |
| 5672 | AMQP 0-9-1 | no | off |
| 5671 | AMQP 0-9-1 over TLS | no | required |
| 9180 | `/metrics`, `/healthz`, `/readyz` | yes | off |

Turn a listener on with its `listener.<name>.enabled` setting. Each listener also has its own bind address (`listener.<name>.bind`) and TLS mode (`listener.<name>.tls`: `off`, `optional` or `required`), and changes apply live, without a restart. See [Listeners and TLS](../security/tls.md).

## How data is laid out

A **tenant** owns one or more **databases**. Inside a database are objects of every model: tables, collections, Redis databases, graphs, streams and queues.

Every key the engine stores starts with the tenant, then the shard, then the object:

```text
 key  := tenant | shard | object | kind | index | your key | version

 tenant "acme"                       one placement unit: one Raft group
 ├── shard 0: the catalog and        ┐
 │   every unsharded object          │  copied to other nodes when there
 ├── shard 1: graph data             ┘  are three or more
 └── a table an operator split:      each shard its own unit
     shards 2, 3, ...
```

What follows from this layout:

- **Tenants never share rows.** One tenant's data is one contiguous range of keys, and every request is checked against the tenant of its login.
- **Your names are the real names.** You see `shop.orders`, and so does the engine. There are no physical schema names to translate.
- **Every model is in one store.** A collection, a Redis database, a stream and a table are all objects in the same engine, so SQL can read them together. See [Cross-model queries](../data-models/cross-model-queries.md).
- **A tenant is one placement unit** until an operator splits a large table into shards (`sprigctl shard split`). See [Shards and table groups](shards-and-table-groups.md).
- **Old row versions are kept for a while.** Reads see a consistent snapshot; a background pass removes versions no reader needs.

## What happens to a request

1. The client connects to any gateway, on its protocol's port.
2. The gateway logs the user in. The login names the tenant: `acme.app` is user `app` of tenant `acme`. See [Tenants and databases](tenants-and-databases.md).
3. If another node leads the tenant's data, the gateway hands the connection to that node, which serves it from then on.
4. The front end compiles the request (a SQL statement, a MongoDB `find`, a Redis `HGET`, a Cypher pattern, a Kafka produce, a REST call) into a plan.
5. Functions, validations and triggers run in the same process, in the caller's transaction.
6. Reads run at a snapshot. Writes take InnoDB-style locks and commit as one entry in the tenant's log; on three or more nodes, a majority of the copies has the entry before the client gets its answer.
7. The commit reaches the change log, which feeds after-commit triggers, sinks and change streams.

A client can ask to read from a copy instead of the leader. See [Read routing](../performance/read-routing.md).

## What runs in the background

| Loop | Watches | Does |
|---|---|---|
| [Automatic indexing](automatic-indexing.md) | Repeated slow queries | Designs indexes, proves them by planning with and without them, builds them online, and drops them if they stop helping |
| Failover | Raft heartbeats, node registrations | Elects a new leader for each tenant's data when its leader stops; a node gone for `replication.dead_node_minutes` is declared dead and its copies are made again on other nodes |
| Placement and balancing | Nodes and their units | With placement on (`SPRIGDB_ENGINE_PLACEMENT=on`), places each new tenant's data on three nodes in distinct failure domains, and evens out copies and leaders as nodes come and go. With it off, the default, every node holds a copy of every tenant |
| Compaction and version cleanup | The engine's files | Merges the sorted store's files and removes old row versions |
| Logic | Schedules, the change log | Runs after-commit triggers and scheduled code |

Every decision of automatic indexing can be set to act on its own, wait for approval, only recommend, or stay off. See [Approvals](approvals.md). `sprigctl explain` says why a decision was made.

## Where to go next

- [Tenants and databases](tenants-and-databases.md): who owns what, and how logins work.
- [Clusters and data centres](clusters-and-data-centres.md): where data lives physically.
- [Quick start](../get-started/quick-start.md): run it on your machine.
