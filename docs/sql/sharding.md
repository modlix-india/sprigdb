---
title: Sharding in SQL
audience: [dba]
sidebar:
  order: 4
---

# Sharding in SQL

On SprigDB's storage engine, there is no SQL for sharding. A tenant's data is one placement unit, and an operator can split a large table into shards with `sprigctl shard split`, while SQL keeps working unchanged; see [Shards and table groups](../concepts/shards-and-table-groups.md#splitting-a-table).

You don't declare sharding in `CREATE TABLE`: there is no `SHARD KEY`, `DISTRIBUTED BY`, table-group or reference-table clause in DDL, and no SQL statement splits, merges or moves a shard. A statement reads and writes a split table as it does any other, in one engine transaction, whichever shards hold its rows.

## Pins, advice and lookup indexes

`SPRIG PIN`, `SPRIG UNPIN`, `SPRIG SHOW PINS` and `SPRIG SHOW ADVICE` answer 39960 `ER_SPRIG_NOT_ON_ENGINE`: the storage engine has no table groups, distribution keys or sharding advisor yet. Global lookup indexes aren't available either.

## Errors

| Code | Name | When |
|---|---|---|
| 39960 | `ER_SPRIG_NOT_ON_ENGINE` | `SPRIG PIN`, `SPRIG UNPIN`, `SPRIG SHOW PINS`, `SPRIG SHOW ADVICE` |
| 39110 | `ER_SPRIG_SHARD_MOVED` | A write met a split's cut-over; retry |
| 39470 | `ER_SPRIG_SHARD_BUSY` | A split or merge holds the shard |
| 39471 | `ER_SPRIG_SPLIT_NOT_ALLOWED` | A split or merge that can't run |

## Related

- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Sharding advisor](../performance/sharding-advisor.md)
- [MySQL compatibility](overview.md)
- [Sharding and moves troubleshooting](../troubleshooting/sharding-and-moves.md)
- [sprigctl](../tools/sprigctl.md)
