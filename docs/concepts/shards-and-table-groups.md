---
title: Shards and table groups
audience: [user, dba, operator]
sidebar:
  order: 4
---

# Shards and table groups

A tenant's data is one **placement unit**: one Raft group, copied to other nodes when there are three or more. An operator can split a large table out of that unit into **shards**, each a unit of its own, while clients keep reading and writing. Read this page to understand units and shards on SprigDB's storage engine, and what is not built on it yet.

## The short version

- You write ordinary MySQL DDL. There is no `SHARD KEY` clause in `CREATE TABLE`.
- Every tenant starts as one unit: its catalog and every object are in it.
- An operator splits one table into 2 to 4 shards with `sprigctl shard split`, splits a shard again, and merges two neighbouring shards.
- A split copies nothing between nodes. Each copy of the unit copies the table into its new shards from its own data, and the switch-over is one small entry in the unit's log.
- SQL doesn't change: a split table answers every statement as before.
- SprigDB doesn't split tables by itself yet, and there are no table groups or distribution keys on the storage engine.

## Units

Every key the engine stores starts with the tenant and the shard:

```text
 key  := tenant | shard | object | kind | index | your key | version

 shard 0   the catalog and every unsplit object   ┐ the tenant's own unit
 shard 1   graph data                             ┘
 shard 2+  shards of split tables, each a unit of its own
```

So one tenant's data is one contiguous range of keys, and a unit is a range too. A unit is what Raft replicates, what a backup copies, and what moves between nodes. The node that leads a unit takes its writes; see [Clusters and data centres](clusters-and-data-centres.md).

## Splitting a table

Split runs against the gateway that leads the tenant's unit, and takes the tenant's numeric id (`sprigctl tenant show` prints it):

```sh
sprigctl --endpoint https://node1.example.com:8443 shard split 42 --object largest --ways 2
sprigctl --endpoint https://node1.example.com:8443 shard list 42
```

| Command | Does |
|---|---|
| `shard split <tenant> --object <id>` | Splits the table with that object id out of the tenant's unit; `--object largest` picks the largest table not split yet |
| `shard split <tenant> --shard <n>` | Splits a shard of a split table again |
| `--ways <n>` | New shards per split, 2 to 4 (default 2) |
| `shard merge <tenant> <a> <b>` | Merges two neighbouring shards of one table |
| `shard list <tenant>` | The tenant's split and merge jobs and its tables' shard maps |

Only tables split. A split that can't run fails with 39471 `ER_SPRIG_SPLIT_NOT_ALLOWED`, and the message says why: the object isn't a table, the table is already split (split one of its shards instead), or the shards to merge aren't neighbours.

### How a split stays online

Each row, and each index entry, goes to the shard whose range holds the hash of its own key. A split job:

1. starts building: from then on, every write to the table is also made in the shard its hash routes to;
2. copies the table's existing versions into the new shards in small slices, paced so writes keep their latency;
3. cuts over with one small log entry: writes into the old range wait for that entry's commit, then go to the new shards, so the pause is one commit.

Every step is an entry in the source unit's own log, so every copy does the same work at the same point, and a new leader carries on a job its predecessor started. The new shards' units follow the tenant's placement and are led on its home node.

A write that meets the cut-over fails with the retryable error 39110 `ER_SPRIG_SHARD_MOVED`, naming the new shards; retry it. Starting a split or merge on a shard that another job holds fails with 39470 `ER_SPRIG_SHARD_BUSY`.

### Dropping a database

`DROP DATABASE` drops every object of the database, split tables included, with their shards.

## Not on the storage engine yet

SprigDB's earlier design spread tenants over MariaDB clusters. These parts of it aren't built on the storage engine:

- table groups and distribution keys, and keeping related rows of several tables on one shard;
- the sharding advisor, `SPRIG PIN`, `SPRIG SHOW ADVICE` and global lookup indexes (see [Sharding in SQL](../sql/sharding.md));
- splitting tables automatically as they grow, and moving shards between clusters with the mover;
- placing a split table's shards on different nodes from the rest of the tenant: today they are led on the tenant's home node.

## Related

- [How SprigDB works](overview.md)
- [Clusters and data centres](clusters-and-data-centres.md)
- [Sharding in SQL](../sql/sharding.md)
- [Clusters](../operate/clusters.md)
