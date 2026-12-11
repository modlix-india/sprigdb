---
title: Sharding in SQL
audience: [dba]
sidebar:
  order: 4
---

# Sharding in SQL

A tenant's data is one placement unit, and an operator splits a large table into shards with `sprigctl shard split`, by its whole primary key or by a distribution key, alone or with the other tables of a table group, while SQL keeps working unchanged; see [Shards and table groups](../concepts/shards-and-table-groups.md#splitting-a-table).

The only sharding SQL is `CREATE TABLE ... SHARDS = n` (1 to 4): it splits a new, empty table by its whole primary key right after it is made. `SHOW CREATE TABLE` doesn't show the option, and `ALTER TABLE ... SHARDS = n` fails with 1210. There is no `SHARD KEY`, `DISTRIBUTED BY`, table-group or reference-table clause, and no SQL statement splits, merges or moves a shard. A statement reads and writes a split table as it does any other, in one engine transaction, whichever shards hold its rows.

## Pins, advice and lookup indexes

`SPRIG PIN`, `SPRIG UNPIN`, `SPRIG SHOW PINS` and `SPRIG SHOW ADVICE` answer 39960 `ER_SPRIG_NOT_ON_ENGINE`: the storage engine has no sharding advisor yet. Table groups and distribution keys are given to `sprigctl shard split` instead. No separate lookup index is needed: every index entry is placed by its own key, so a unique check or a lookup by an index is a point read on one shard.

## Errors

| Code | Name | When |
|---|---|---|
| 39960 | `ER_SPRIG_NOT_ON_ENGINE` | `SPRIG PIN`, `SPRIG UNPIN`, `SPRIG SHOW PINS`, `SPRIG SHOW ADVICE` |
| 39110 | `ER_SPRIG_SHARD_MOVED` | A write met a split's cut-over; retry |
| 39470 | `ER_SPRIG_SHARD_BUSY` | A split or merge holds the shard |
| 39471 | `ER_SPRIG_SPLIT_NOT_ALLOWED` | A split or merge that can't run, or a distribution key that doesn't fit the table |
| 1210 | `ER_WRONG_ARGUMENTS` | `ALTER TABLE ... SHARDS = n` |

## Related

- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Sharding advisor](../performance/sharding-advisor.md)
- [MySQL compatibility](overview.md)
- [Sharding and moves troubleshooting](../troubleshooting/sharding-and-moves.md)
- [sprigctl](../tools/sprigctl.md)
