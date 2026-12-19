---
title: Reference tables
audience: [user, dba]
sidebar:
  order: 14
---

# Reference tables

A **reference table** is a small table that is read often and written rarely, such as currencies, countries, tax rates or product types, with a copy on every node that runs the tenant's statements. A join of a split table with a reference table then reads the reference rows on the node it runs on, not on another node. Writes still go to one place, and every copy follows them.

Reference tables help on a cluster where a tenant's statements run on more than one node: split tables whose shards are led on several nodes, sessions on several nodes (see [Sharding in SQL](sharding.md#sessions-on-several-nodes)), or reader sessions on copies (see [Read routing](../performance/read-routing.md)). They need a cluster: on a single node the option fails with 39960.

## Making a table a reference table

```sql
CREATE TABLE currencies (
  code CHAR(3) PRIMARY KEY,
  name VARCHAR(64) NOT NULL,
  rate DECIMAL(18,8) NOT NULL
) REFERENCE;

ALTER TABLE countries REFERENCE = ON;    -- an existing table becomes one
ALTER TABLE countries REFERENCE = OFF;   -- and goes back to an ordinary table
```

- `REFERENCE` is SprigDB's own table option, on 3306 and 3307. It also takes `= ON`, `= OFF`, `= 1` or `= 0`.
- Change `REFERENCE` in an `ALTER TABLE` of its own. Together with other changes in one statement it fails with 39960 `ER_SPRIG_NOT_ON_ENGINE`.
- Every other `ALTER TABLE` keeps a reference table one.
- `SHOW CREATE TABLE` doesn't show the option, as it doesn't show `SHARDS`, and `CREATE TABLE ... LIKE` doesn't copy it. A dump of the table loses it too: after loading a dump, run `ALTER TABLE ... REFERENCE = ON` again.

A tenant's reference tables all live together in one **reference unit**, apart from the tenant's own unit and its shards (see [Shards and table groups](../concepts/shards-and-table-groups.md#units)). The tenant's first reference table makes that unit, and later ones join it.

### While a table moves

`CREATE TABLE ... REFERENCE` and `ALTER TABLE ... REFERENCE = ON` move the table's rows into the reference unit, and `REFERENCE = OFF` moves them back, while the cluster keeps running:

- Reads of the table go on during the move.
- Writes to the table wait for the move, up to 10 seconds, then fail with 39110 `ER_SPRIG_SHARD_MOVED`. It is retryable, and no row is written in the wrong place.
- The statement answers once the table is in place, or after 30 seconds; then the move finishes in the background.
- Older versions of the rows don't move with them. A transaction whose snapshot was taken before the move, and that reads the table after it, fails with 39424 `ER_SPRIG_SHARD_MAP_CHANGED`. Run it again.
- A move that can't finish now, for example because a commit across units holds the table's rows for more than 10 seconds, or a leader changes, starts again by itself a few seconds later.

### What a reference table can't be

These fail with 39471 `ER_SPRIG_SPLIT_NOT_ALLOWED`, and the message says why:

| A reference table can't | Checked at |
|---|---|
| Be split: `SHARDS` above 1 together with `REFERENCE`, or a table already split into shards (merge its shards first) | `CREATE TABLE`, `REFERENCE = ON` |
| Have a search index (`CREATE SEARCH INDEX`) or a `VECTOR` index, whose index files stay with the tenant's unit. `FULLTEXT` keys are fine | `CREATE TABLE`, `REFERENCE = ON`, and when a reference table would get one |
| Be partitioned (`PARTITION BY`) | `CREATE TABLE`, `REFERENCE = ON`, and when a reference table would be partitioned |
| Be temporary | `CREATE TEMPORARY TABLE` |
| Have a foreign key to a table that isn't a reference table: make the parent one first | `CREATE TABLE`, `REFERENCE = ON`, and when a reference table gets a foreign key |
| Be larger than `sharding.reference_max_mb` (64 MB of data and indexes, as the node estimates them) | `REFERENCE = ON` only. A new table is empty, and a table isn't checked again as it grows |

`REFERENCE = OFF` also fails with 39471 while another reference table has a foreign key to this one: take that table out first. An ordinary table may have a foreign key to a reference table.

`sprigctl shard split` refuses a reference table, and `--object largest` passes it by.

### When the cluster can't make one yet

These fail with 39960 `ER_SPRIG_NOT_ON_ENGINE`, and the message says why:

- On a node that isn't part of a cluster.
- During a rolling upgrade, until every node runs the new build and `sprigctl node finalize` raises the data centre's cluster version to it (see [Upgrades](../operate/upgrades.md#storage-engine-nodes)). The message names the version.

## Where the copies are

Every node that holds a copy of the tenant's unit, its read copies (`placement.read_copies`) included, also holds a copy of the tenant's reference unit.

- A new copy fills from a snapshot, paced by `replication.snapshot_mb_per_second`, and serves reads once it has caught up. Until then the node reads reference tables on the reference unit's leader.
- When a node stops holding a copy of the tenant's unit, it keeps its reference copy for 20 seconds more, so a brief change of the tenant's copies doesn't refill it.
- A node that needs a copy beyond the reference unit's own voters gets a non-voting one, so it doesn't slow writes to reference tables.

## Reads

A statement that reads a reference table on a node holding a copy of the reference unit reads that copy, at the statement's own snapshot:

- The copy first waits until it holds every change up to the statement's snapshot, for up to `sharding.reference_max_lag_ms` (2,000 ms). So a statement that starts after a write to a reference table has committed sees the write, on every node.
- A join of a split table and a reference table reads both at one snapshot. Reads at one snapshot across nodes need `replication.global_snapshot`, which is on by default.
- When the copy can't serve in time, because it is still filling, the wait ran out, or its last catch-up took longer than the lag, the statement reads on the reference unit's leader instead, never on old rows. A copy that fell behind is checked every second and serves again once it is within the lag.
- On the node that leads the reference unit, statements read it there, as any other table, reader sessions included.
- `sharding.reference_reads = primary` sends every read of the tenant's reference tables to the reference unit's leader.

```sql
SPRIG SET sharding.reference_reads = 'primary';   -- the tenant's reference tables, read on the leader
SPRIG SET sharding.reference_max_lag_ms = 500;    -- wait at most 0.5 s for a copy
```

`EXPLAIN` shows a reference table as it shows a table that isn't split: no partitions (on 3306, `NULL` in the `partitions` column) and no remote read.

## Writes

Every write to a reference table goes to the reference unit's leader, and every copy then receives it. A transaction can write reference tables and other tables together: it commits as one, across the units, as a transaction across shards does.

Nothing limits how often a reference table is written. Keep reference tables for data that changes rarely: each write is copied to every node that holds the tenant.

## Settings

| Setting | Type | Default | Scopes | Meaning |
|---|---|---|---|---|
| `sharding.reference_max_mb` | int | 64 | tenant, global | The largest table, in MB of data and indexes, that `ALTER TABLE ... REFERENCE = ON` takes |
| `sharding.reference_max_lag_ms` | int | 2000 | tenant, data centre, global | How long a copy may take to catch up before the read goes to the leader; a copy whose catch-up took longer serves no reads until it is within it again |
| `sharding.reference_reads` | text | `local` | table, database, tenant, global | `local` reads reference tables on this node's copy; `primary` reads them on the reference unit's leader |

See [Settings in SQL](settings.md) for how to set them, and the [settings reference](../reference/settings.md#sharding).

## Metrics

| Metric | What it counts |
|---|---|
| `sprig_reference_reads_total{served}` | Statements that read a tenant's reference unit on a node that holds a copy but doesn't lead it, by where they were served: `copy`, `primary` (the setting), or on the leader because the copy couldn't serve: `not_ready`, `stale`, `behind`, `refused` |
| `sprig_reference_copy_wait_seconds` | How long the copy waited before it served a read |

A steady rate of `stale` or `behind` means the copies can't keep up within `sharding.reference_max_lag_ms`: the reads are still correct, but they cross the network. See the [metrics reference](../reference/metrics.md).

## Errors

| Code | Name | When |
|---|---|---|
| 39471 | `ER_SPRIG_SPLIT_NOT_ALLOWED` | A table that can't be a reference table (see [above](#what-a-reference-table-cant-be)) |
| 39960 | `ER_SPRIG_NOT_ON_ENGINE` | A node outside a cluster, a cluster version below the build, or `REFERENCE` changed together with other changes |
| 39110 | `ER_SPRIG_SHARD_MOVED` | A write to a table still moving waited 10 seconds; retry |
| 39424 | `ER_SPRIG_SHARD_MAP_CHANGED` | A transaction's snapshot is older than the table's move; retry the transaction |

## Not available yet

- The sharding advisor doesn't suggest or make reference tables: you choose them.
- `sharding.reference_reads` set on a database or a table is accepted, but reads follow the tenant's value (or the data centre's, or the global one), because all of a tenant's reference tables share one unit.
- Reference tables work in the tenant's home data centre. Copies and reads in other data centres come with the cross-DC release, N3 (see [Data centres](../operate/data-centres.md)). Until then a statement outside the home DC never reads a reference table: its login fails with a retryable error.

## Related

- [Sharding in SQL](sharding.md)
- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Read routing](../performance/read-routing.md)
- [Settings reference](../reference/settings.md#sharding)
