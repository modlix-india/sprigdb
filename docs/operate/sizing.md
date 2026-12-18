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
- **Compactions are paced to the volume.** At start a node measures its engine volume's sequential write rate (32 MiB in 1 MiB writes, at most 0.75 s; only block-device volumes of 8 GiB or more on Linux) and caps RocksDB's flushes and compactions at 60% of it, so a compaction after a bulk load doesn't take a bandwidth-capped cloud volume from the commit log. On a 120 MB/s volume a 3 GB load took no longer than without the cap and its longest commit-log sync wait fell from 1.6 to 2.5 s to under 0.5 s. The log line `engine: compactions paced to a share of the engine volume's measured write rate` gives the rate (`mb_per_s`). `SPRIGDB_ENGINE_COMPACTION_MBPS` overrides it: `N` (a fixed cap in MB/s, for example 60% of your cloud volume's limit; one far below your load's write rate makes RocksDB stop writes during bulk loads), `auto:N` (RocksDB's auto-tuned limiter up to N MB/s; it slows to N/20 while the node idles, flushes included, so the first burst after a quiet spell can stall writes), or `off`. A tmpfs, small or unmeasurable volume, and macOS, run without a cap (the log line `engine: compactions not paced` says why).
- **Three write-back switches for bandwidth-capped volumes, off by default.** All three are being measured on cloud volumes and change nothing unless set in the node's environment. `SPRIGDB_ENGINE_STRICT_WRITEBACK=on` makes RocksDB's flushes, compactions and a restore's staged files wait for each 1 MiB to reach the volume before writing the next, so the commit log's syncs never queue behind more than about 1 MiB per file; it can slow compactions on a slow volume. The log line `engine: strict write-back on` confirms it. `SPRIGDB_MOVE_HANDOFF_SETTLE_MS=N` (at most 5000) makes a unit move wait, before it hands the leadership to the new node, until that node has acknowledged the leader's entries within 30 ms for half a second, or N ms have passed, whichever comes first; writes carry on meanwhile. `sprig_move_handoff_waits_total` counts these waits by `outcome` (`ready` or `timeout`), and the move's log line `move: the leaving node handed the unit's leadership over` gives the wait as `settle_ms`. `SPRIGDB_ENGINE_COMPACTION_IO_IDLE=on` puts RocksDB's compaction threads in the idle I/O class, so on a volume whose I/O scheduler honours priorities (`mq-deadline` or `bfq` in `/sys/block/<dev>/queue/scheduler`) the commit log's syncs go ahead of compaction writes; compactions may fall behind under steady writes. The log line `engine: compaction I/O at idle priority` confirms it.
- **Unit moves are paced by settings, not by node count.** The controller's balancer (`balancer.mode`, `auto` by default) evens out units and homes per node, with at most `balancer.max_concurrent_moves_per_dc` (4) moves pending at once and `balancer.shard_cooldown_hours` (24) between moves of one unit.
- **Spread failure domains.** With placement on (`SPRIGDB_ENGINE_PLACEMENT`, the default), a unit's three voters sit in distinct domains (`SPRIGDB_ENGINE_FAILURE_DOMAIN`), so you need at least three.
- **Leave cores for statements while the embedding model runs.** The bundled embedding model (bge-small) is the limit for embedded columns, retrieval indexes and docs search, and it uses every core it is given. At start, `sprigdb` sets `RAYON_NUM_THREADS` and `CANDLE_NUM_THREADS` to half the machine's cores (at least 1), each only when you haven't set it yourself, and logs the values as `embedding model threads` (with `var`, `value` and `defaulted`). Measured on 8 cores, half the cores kept the same embedding speed (22 to 36 rows a second for rows of about 50 words) with a third less CPU, and point reads stayed at their idle latency during a backfill. Set either variable to give the model more or fewer cores.

The Helm chart's engine nodes default to 5 nodes of 8 CPUs and 64 GiB, with `node.engineMb` 4096 and a 1 TiB `local-nvme` volume each. See [Deploy on Kubernetes](deploy-kubernetes.md#storage-engine-nodes).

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

## Controllers

Each data centre has one leading controller. It runs the DC's loops: tenant creation and placement, node health, the balancer and the job scheduler. The other controllers stand by, take over within the leader lease, and serve write permits to gateways and workers.

- **Run three per data centre.** Two survive one failure; three survive one failure during an upgrade. Adding more doesn't add throughput, because only the leader does the work.
- **Give each 1 GB** to start. Memory grows with the number of tenants and nodes in the DC.
- **Keep them close to etcd.** Every lease and permit renewal is an etcd round trip.

With a single controller, restarting it fences writes for a few seconds (39501), because nothing else renews the gateways' permits.

## Workers

Workers run work that leaves the data: sinks to outside systems, scheduled jobs that only call out, and the jobs that ask a node to run after-commit triggers. On the storage engine, automatic indexes, embedded columns and retrieval indexes are built inside the node that leads the tenant's data, not on workers.

- **Run at least two per data centre**, so jobs continue while one restarts.
- **Add workers** when jobs queue (`sprig_controller_jobs` with `state="queued"` stays high).

## etcd

etcd holds SprigDB's metadata: node records, unit descriptors, leases, settings and jobs, but no tenant data. It stays small, but it is on the path of every lease renewal.

- **Three members per data centre** (five for more failure tolerance), on SSDs, in different zones. Writes continue while a majority is up.
- **512 MB of memory** per member is enough for the layouts SprigDB ships.
- **Compact and defragment.** Keep one hour of revisions (`--auto-compaction-mode=periodic --auto-compaction-retention=1h`) and defragment daily; every deployment SprigDB ships does both. Without them the database grows with every write. The `EtcdDbLarge` alert fires above 512 MiB.

## Data centres

Each data centre runs its own etcd, controllers, gateways and workers, sized as above for the traffic it serves. The global etcd tier needs one member per data centre, three or more. Inter-DC latency adds to anything that crosses DCs: a client reading a tenant whose home is in another DC, and the global tier's writes. See [Data centres](data-centres.md).

## Related

- [Monitoring](monitoring.md)
- [Clusters](clusters.md)
- [Limits and timeouts](../performance/limits-and-timeouts.md)
- [Deploy on VMs](deploy-vms.md)
- [Deploy on Kubernetes](deploy-kubernetes.md)
