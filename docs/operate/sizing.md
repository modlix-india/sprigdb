---
title: Sizing
audience: [operator]
sidebar:
  order: 11
---

# Sizing

How to size SprigDB's storage-engine nodes, controllers and workers. SprigDB doesn't publish fixed capacity numbers: they depend on your statements, your data and your hardware. This page gives the limits SprigDB enforces, the defaults its deployments ship with, and the rules for working out the rest. Measure with your own workload, using the metrics in [Monitoring](monitoring.md), before you commit to a size.

## Storage-engine nodes

A node (`sprigdb gateway`) runs every client listener and holds the data of the units placed on it, so its CPU grows with statements per second and its disk with the data.

- **Run one node, or three and more.** With three or more, each tenant's data has three voters, and a node can stop without an outage.
- **Give it local NVMe.** The engine directory (`SPRIGDB_ENGINE_DIR`) holds RocksDB, the commit log, stream segments and the change log (seven days of it, at most 1 GiB per unit by default), plus the backups when `backup.location` is left empty.
- **Give the node a memory limit** (a container or cgroup limit). The engine's caches and buffers start at 40% of that limit (or `SPRIGDB_ENGINE_MB`, in MiB; 1,024 MiB where there is no limit), and from then on the node's memory governor sizes them from its load: it keeps `memory.reserve_pct` (15%) of the limit free, at least `memory.reserve_min_mb` (512 MB) and at most a quarter of the limit, grows the engine's share up to `memory.max_pct` (75%) while the node has room, and shrinks caches before anything fails. While the node is short of memory, a statement's first write waits, and after `memory.write_wait_ms` (30 s) is refused with 39003, which is safe to retry; `sprig_memory_writes_refused_total` counts these refusals and `sprig_memory_moves_total` shows memory moving between caches. Above half its limit the node logs a memory report every 5 s. The gateway's own work, sessions and catalogs, is budgeted separately by `gateway.memory_limit_mb` (below).
- **Size large changes to the node.** A transaction's commit holds, for a moment, about four times the bytes it writes plus about 250 bytes for each row or index entry it changes: the log entry, raft-engine's compressed copy of it, and the versions readers see until the change is applied (a large change goes into the store in parts). A transaction is charged that much as it writes, and one the node can't make room for is refused with 39003 before its commit; the message says how much memory it needs, how much the node's transactions can hold now, and a part size that fits. On a node with a 1,280 MB limit, one transaction can change about 150,000 sysbench rows (a join `UPDATE` writing 30 MiB and locking the 150,000 rows it reads in the other table too), and a 400,000-row `UPDATE` (83 MiB written, 400,000 row locks) is refused; commit larger changes in parts (`UPDATE ... WHERE id BETWEEN a AND b` over key ranges, or `LIMIT n` repeated).
- **A large commit waits for its memory while holding its locks.** A commit whose copies take 32 MiB or more first waits until the node has them free, at most `memory.commit_wait_ms` (10 s), then it is refused with 39003 and rolled back. Other sessions that change its rows wait for its locks meanwhile, as they waited for the statement itself. A statement's first write waits longer, `memory.write_wait_ms` (30 s), because it holds fewer locks then.
- **glibc's arenas.** RocksDB allocates with the platform's `malloc`; glibc gives busy threads arenas of their own (up to eight per core), and memory they free stays in them until a trim. An idle 3-node leader with 2 million sysbench rows held 260 to 290 MB outside the memory governor: 120 to 145 MB of Rust heap, 100 to 150 MB in about 150 glibc arenas, the rest thread stacks. `MALLOC_ARENA_MAX=4` in the service's environment brought that to about 190 MB and changed nothing for large statements at a 1,280 MB limit; SprigDB's units don't set it. Set it if a node's resident memory stays well above what `sprig_memory_class_used_bytes` adds up to.
- **Spread failure domains.** With `SPRIGDB_ENGINE_PLACEMENT=on`, a unit's three voters sit in distinct domains (`SPRIGDB_ENGINE_FAILURE_DOMAIN`), so you need at least three.
- **Leave cores for statements while the embedding model runs.** The bundled embedding model (bge-small) is the limit for embedded columns, retrieval indexes and docs search, and it uses every core it is given. At start, `sprigdb` sets `RAYON_NUM_THREADS` and `CANDLE_NUM_THREADS` to half the machine's cores (at least 1), each only when you haven't set it yourself, and logs the values as `embedding model threads` (with `var`, `value` and `defaulted`). Measured on 8 cores, half the cores kept the same embedding speed (22 to 36 rows a second for rows of about 50 words) with a third less CPU, and point reads stayed at their idle latency during a backfill. Set either variable to give the model more or fewer cores.

The Helm chart's engine nodes default to 5 nodes of 8 CPUs and 64 GiB, with `node.engineMb` 4096 and a 1 TiB `local-nvme` volume each. See [Deploy on Kubernetes](deploy-kubernetes.md#storage-engine-nodes).

The sections on MariaDB further down apply only to SprigDB's earlier MariaDB-based layout.

## Gateways

Each gateway runs every client listener, logs users in, plans and runs statements. Its CPU work grows with statements per second.

- **Run at least two per data centre**, behind a load balancer that checks `/readyz`, so one can restart or drain without an outage. The Helm chart starts with three.
- **Scale on CPU.** Statement handling is CPU-bound. The chart's autoscaler targets 60% CPU, leaving room for a gateway's share when another drains.

Per-gateway limits:

| Setting | Default | What it limits |
|---|---|---|
| `gateway.max_connections` | `20000` | Client connections per gateway |
| `gateway.memory_limit_mb` | `0` (75% of the container's memory limit) | The gateway's memory budget |
| `catalog.cache_max_mb` | `512` | Memory for cached tenant catalogs |
| `catalog.cache_max_tenants` | `20000` | Tenants whose catalogs are cached |
| `limits.tenant_connections` | `2000` | Connections per tenant |
| `limits.tenant_active_statements` | `256` | Statements one tenant runs at once |
| `limits.tenant_memory_mb` | `1024` | Session memory per tenant |
| `limits.user_active_statements` | `64` | Statements one user runs at once |

A statement that waits longer than `limits.queue_timeout_ms` (5 seconds) for admission is refused. When many tenants are active on each gateway, raise `catalog.cache_max_tenants` and `catalog.cache_max_mb` together, and give the gateway the memory for them. See [Limits and timeouts](../performance/limits-and-timeouts.md).

### Connections to MariaDB

In the earlier layout, each gateway keeps its own pools of connections to each MariaDB node: at most `backend.max_conns_per_account_node` (32) per backend account and node, and at most as many again for the extra branches of distributed transactions, and at most `backend.max_conns_per_node` (256) per node across all its pools. In the default `transaction` pool mode, a client connection holds a backend connection only for the duration of a transaction, so thousands of client connections share a few hundred backend ones.

Size each MariaDB node's `max_connections` for the worst case:

```text
max_connections >= gateways x backend.max_conns_per_node + controllers + workers + headroom
```

For example, 6 gateways at the default 256 need at least 1,536, plus a few dozen for controllers, workers, replication and your own sessions. If that is more than the node can hold, lower `backend.max_conns_per_node` at cluster scope rather than leaving the pools to fail with backend errors.

## Controllers

Each data centre has one leading controller. It runs the DC's loops: tenant creation and placement, node health, the balancer and the job scheduler. The other controllers stand by, take over within the leader lease, and serve write permits to gateways and agents.

- **Run three per data centre.** Two survive one failure; three survive one failure during an upgrade. Adding more doesn't add throughput, because only the leader does the work.
- **Give each 1 GB** to start. Memory grows with the number of tenants and clusters in the DC.
- **Keep them close to etcd.** Every lease and permit renewal is an etcd round trip.

With a single controller, restarting it fences writes for a few seconds (39501), because nothing else renews the gateways' permits.

## Workers

Workers run work that leaves the data: sinks to outside systems, scheduled jobs that only call out, and the jobs that ask a node to run after-commit triggers. On the storage engine, automatic indexes, embedded columns and retrieval indexes are built inside the node that leads the tenant's data, not on workers.

- **Run at least two per data centre**, so jobs continue while one restarts.
- **Add workers** when jobs queue (`sprig_controller_jobs` with `state="queued"` stays high).
- In the earlier MariaDB layout, data movement is bounded by settings, not by worker count: `balancer.max_concurrent_moves_per_dc` (4 moves at once per DC), `mover.max_copies_per_cluster` (2 copies reading or writing one cluster) and `mover.copy_max_rows_per_sec` (50,000 rows per second per job). The mover also pauses copying when a cluster is busy (`mover.throttle_threads_running`, 64), its p99 rises 20% over its baseline, or a replica lags 2 seconds.

## etcd

etcd holds SprigDB's metadata: node records, unit descriptors, leases, settings and jobs, but no tenant data. It stays small, but it is on the path of every lease renewal.

- **Three members per data centre** (five for more failure tolerance), on SSDs, in different zones. Writes continue while a majority is up.
- **512 MB of memory** per member is enough for the layouts SprigDB ships.
- **Compact and defragment.** Keep one hour of revisions (`--auto-compaction-mode=periodic --auto-compaction-retention=1h`) and defragment daily; every deployment SprigDB ships does both. Without them the database grows with every write. The `EtcdDbLarge` alert fires above 512 MiB.

## MariaDB

This section and the next are about the earlier MariaDB layout.

### Memory

On clusters SprigDB creates, a node starts with:

| Setting | Value |
|---|---|
| `innodb_buffer_pool_size` | 60% of the node's memory |
| `innodb_log_file_size` | a quarter of the buffer pool, at least 1 GB |
| `max_allowed_packet` | 65 MiB (the gateway's 64 MiB limit plus 1 MiB for its rewrites) |

The remaining memory goes to connections (each busy connection can use a few megabytes for sort buffers and temporary tables), the table caches below, and the operating system. If MariaDB is killed for running out of memory, lower `max_connections` or the buffer pool before you raise anything else. Turning down caches you don't use helps: SprigDB stores everything in InnoDB, so `key_buffer_size` can be 16 MB and `aria_pagecache_buffer_size` 32 to 64 MB.

### Disk

Plan for the data, its indexes, and seven days of binlog (`binlog_expire_logs_seconds = 604800`), which the change feed and the mover read from. Leave room for a full copy of the data when a replica is rebuilt or a backup is staged. The balancer treats a cluster above `balancer.storage_hard_pct` (90%) of its registered storage as full, and moves shards to keep clusters at or below `balancer.target_pct` (70%).

Register each cluster with its real capacity (`--memory-gb` and `--storage-gb` on `sprigctl cluster register`), because placement and the balancer compare clusters by it. See [Clusters](clusters.md).

### Table caches

Every shard is a MariaDB schema, and every tenant also has a catalog schema of its own, so a cluster with many tenants holds many tables. MariaDB's defaults for its table caches are far too small for that, and a cache that is too small makes queries reopen tables, which shows as a rising `Opened_tables` and `table_open_cache_misses`.

Size them from what the cluster holds:

| Variable | Rule |
|---|---|
| `table_definition_cache` | 1.1 x all tables on the server, + 400 (at least 400, at most 2,097,152) |
| `table_open_cache` | 1.2 x the tables used in the last day, + 8 x peak `Threads_running` (at least 2,000, at most 1,048,576) |
| `innodb_open_files` | the same as `table_open_cache`, at least 400 |
| `open_files_limit` | `table_open_cache` + `innodb_open_files` + 2 x `max_connections` + 1,000 |
| `stored_program_cache` | twice the most routines in one schema, rounded up to a power of two (256 to 4,096) |

Budget about 12 KiB per table definition and 8 KiB per open table: 20 KiB per table that is both defined and open. 100,000 tables therefore need about 2 GB for the caches alone. Keep the caches within about a tenth of the server's memory; if they don't fit, the cluster holds too many tables, and new tenants belong on another cluster.

`table_definition_cache`, `table_open_cache` and `stored_program_cache` change live with `SET GLOBAL`. Setting `table_open_cache` closes every open table, so change it rarely and only by a worthwhile amount (20% or more). `innodb_open_files` and `open_files_limit` are read-only on 11.8 and 12.3: set them in the server's configuration file and restart. SprigDB's own nodes start with `open_files_limit = 524288` and `table_open_cache_instances = 8`.

## Tenants per MariaDB cluster

This section is about the earlier MariaDB layout. There is no fixed number of tenants per cluster. What fills a cluster first is usually its table count, then its storage, then its load. Each tenant brings:

- a catalog schema, with a few dozen tables of its own;
- one schema per shard of each table group, holding its tables, collections, key-value namespaces and the side tables of its queues, streams and sinks.

So a tenant with one database and a handful of tables starts with well under a hundred MariaDB tables, and a large tenant split across many shards has many more.

The cluster balancer's caps on tables, shard schemas, schema creation and storage per cluster (`placement.max_tables_per_cluster`, `balancer.high_pct` and the rest) went with the cluster balancer. On the storage engine, the engine balancer spreads a tenant's units over nodes (`balancer.mode`, `balancer.max_concurrent_moves_per_dc`; see [Settings](../reference/settings.md)).

## Data centres

Each data centre runs its own etcd, controllers, gateways and workers, sized as above for the traffic it serves. The global etcd tier needs one member per data centre, three or more. Inter-DC latency adds to anything that crosses DCs: a client reading a tenant whose home is in another DC, a DC move, and the global tier's writes. See [Data centres](data-centres.md).

## Related

- [Monitoring](monitoring.md)
- [Clusters](clusters.md)
- [Limits and timeouts](../performance/limits-and-timeouts.md)
- [Deploy with Docker Compose](deploy-compose.md)
- [Deploy on Kubernetes](deploy-kubernetes.md)
