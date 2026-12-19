---
title: Sharding in SQL
audience: [dba]
sidebar:
  order: 4
---

# Sharding in SQL

A tenant's data is one placement unit, and an operator splits a large table into shards with `sprigctl shard split`, by its whole primary key or by a distribution key, alone or with the other tables of a table group, while SQL keeps working unchanged; see [Shards and table groups](../concepts/shards-and-table-groups.md#splitting-a-table).

The only sharding SQL is `CREATE TABLE ... SHARDS = n` (1 to 4): it splits a new, empty table by its whole primary key right after it is made. `SHOW CREATE TABLE` doesn't show the option, and `ALTER TABLE ... SHARDS = n` fails with 1210. The `REFERENCE` table option (`CREATE TABLE ... REFERENCE`, `ALTER TABLE ... REFERENCE = ON|OFF`) keeps a copy of a small table on every node that runs the tenant's statements; see [Reference tables](reference-tables.md). There is no `SHARD KEY`, `DISTRIBUTED BY` or table-group clause, and no SQL statement splits, merges or moves a shard. A statement reads and writes a split table as it does any other, in one engine transaction, whichever shards hold its rows. A table with a `FULLTEXT` key can be split, and a split table can get one: `MATCH ... AGAINST` gives the same rows and scores as on the whole table, though it is slower for now, and `WITH QUERY EXPANSION` on a split table fails with 39420. A table with a search or `VECTOR` index can't be split yet, and a split table can't get one (39471).

## Sessions on several nodes

With `replication.sessions_anywhere` on (off by default; operator only, and it needs `replication.remote_participant` on), a MySQL, MariaDB or native session of a tenant whose shards are led on more than one node stays on the node it reached, if that node holds a copy of the tenant, and that node coordinates the session's transactions. `AUTO_INCREMENT` ids then come in blocks of 1,000 per node: unique, and increasing on each node, but interleaved with gaps across nodes, as with `innodb_autoinc_lock_mode = 2`. With the setting off, every session goes to the node leading the tenant.

## Pins, advice and lookup indexes

`SPRIG PIN`, `SPRIG UNPIN`, `SPRIG SHOW PINS` and `SPRIG SHOW ADVICE` answer 39960 `ER_SPRIG_NOT_ON_ENGINE`: the storage engine has no sharding advisor yet. Table groups and distribution keys are given to `sprigctl shard split` instead. No separate lookup index is needed: every index entry is placed by its own key, so a unique check or a lookup by an index is a point read on one shard.

## Errors

| Code | Name | When |
|---|---|---|
| 39960 | `ER_SPRIG_NOT_ON_ENGINE` | `SPRIG PIN`, `SPRIG UNPIN`, `SPRIG SHOW PINS`, `SPRIG SHOW ADVICE`; `REFERENCE` where the cluster can't make reference tables yet |
| 39110 | `ER_SPRIG_SHARD_MOVED` | A write met a split's cut-over; retry |
| 39470 | `ER_SPRIG_SHARD_BUSY` | A split or merge holds the shard |
| 39471 | `ER_SPRIG_SPLIT_NOT_ALLOWED` | A split or merge that can't run, a distribution key that doesn't fit the table, a search or `VECTOR` index on a table to split or already split, or a table that can't be a reference table |
| 39420 | `ER_SPRIG_STATEMENT_NOT_DISTRIBUTABLE` | `MATCH ... WITH QUERY EXPANSION` on a split table |
| 39424 | `ER_SPRIG_SHARD_MAP_CHANGED` | A split or merge cut over while the transaction held rows of the table, or a table moved into or out of the reference unit after the transaction's snapshot; it was rolled back, retry it |
| 1210 | `ER_WRONG_ARGUMENTS` | `ALTER TABLE ... SHARDS = n` |

## Related

- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Reference tables](reference-tables.md)
- [Sharding advisor](../performance/sharding-advisor.md)
- [MySQL compatibility](overview.md)
- [Sharding and moves troubleshooting](../troubleshooting/sharding-and-moves.md)
- [sprigctl](../tools/sprigctl.md)
