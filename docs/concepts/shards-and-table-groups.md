---
title: Shards and table groups
audience: [user, dba, operator]
sidebar:
  order: 4
---

# Shards and table groups

A tenant's data is one **placement unit**: one Raft group, copied to other nodes when there are three or more. An operator can split a large table out of that unit into **shards**, each a unit of its own, while clients keep reading and writing. Read this page to understand units and shards, and what isn't available yet.

## The short version

- You write ordinary MySQL DDL. There is no `SHARD KEY` clause in `CREATE TABLE`.
- Every tenant starts as one unit: its catalog and every object are in it.
- An operator splits one table into 2 to 4 shards with `sprigctl shard split`, splits a shard again, and merges two neighbouring shards.
- A split copies nothing between nodes. Each copy of the unit copies the table into its new shards from its own data, and the switch-over is one small entry in the unit's log.
- SQL doesn't change: a split table answers every statement as before.
- A **distribution key** keeps related rows together: rows with equal values in the leading primary-key columns you name land in one shard, and a **table group** splits several tables by the same key, so one customer's orders and order lines share a shard.
- `CREATE TABLE ... SHARDS = n` splits a new table as soon as it is made.
- A **reference table** (`CREATE TABLE ... REFERENCE`) lives in a unit of its own with a copy on every node that holds the tenant, so joins read it where they run; see [Reference tables](../sql/reference-tables.md).
- A Redis database splits by hash slot, as Redis Cluster does.
- A MongoDB collection splits by a hash of `_id` through MongoDB's `shardCollection`, a graph splits by graph slot, and a tenant's queues split by queue slot.
- A table with a `FULLTEXT`, search or `VECTOR` index stays whole for now.
- SprigDB doesn't split tables by itself as they grow yet.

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
| `shard split <tenant> --object <id> --by <columns>` | Splits the table by a distribution key: leading primary-key columns, comma-separated |
| `shard split <tenant> --object <id> --with <ids> --by <id>=<columns> ...` | Splits a table group: the tables in `--with` together with `--object`, each by its own key columns |
| `shard split <tenant> --object redis:<n>` | Splits Redis database `n` by hash slot (see [Redis](../connect/redis.md#sharded-redis-databases)) |
| `shard split <tenant> --object <graph id>` | Splits a graph by graph slot; the id is the graph's catalog id, which `shard list` shows as `graph_id` (see [Graphs](#graphs)) |
| `shard split <tenant> --object queues` | Splits every queue of the tenant, in every virtual host, by queue slot (see [Queues](#queues)) |
| `shard split <tenant> --shard <n>` | Splits a shard of a split table again |
| `--ways <n>` | New shards per split, 2 to 4 (default 2) |
| `shard merge <tenant> <a> <b>` | Merges two neighbouring shards of one table |
| `shard list <tenant>` | The tenant's split and merge jobs and its tables' shard maps |

Only tables, Redis databases, graphs and queues split through `sprigctl`; MongoDB collections split through `shardCollection` (see [MongoDB](../connect/mongodb.md#sharded-collections)). A split that can't run fails with 39471 `ER_SPRIG_SPLIT_NOT_ALLOWED`, and the message says why: the object isn't a table, the table has a `FULLTEXT`, search or `VECTOR` index (the message names which; see [Tables with search or vector indexes](#tables-with-search-or-vector-indexes)), the table is already split (split one of its shards instead), the shards to merge aren't neighbours, or a distribution key that doesn't fit (a column that isn't the primary key's next one, a table with no declared primary key, keys of a table group with different column types).

### Distribution keys and table groups

Without a distribution key, a row goes to the shard that the hash of its whole primary key picks, so two tables' related rows usually end up on different shards. With one, the hash of the key's leading columns picks the shard:

```sh
# orders (object 12) and order_lines (object 13), both keyed by warehouse first
sprigctl --endpoint https://node1.example.com:8443 shard split 42 \
    --object 12 --with 13 --by 12=o_w_id --by 13=ol_w_id --ways 4
```

- The key is a leading part of the table's primary key, named column by column in order.
- Every table of a group needs a key, and the keys must have the same column types, so equal values hash alike and the group shares one set of shards.
- Secondary and unique indexes keep their own placement, so lookups by them don't change.
- The key is kept with the table: a later split of one of its shards, writes after the cut-over and a restore into another tenant all use it.
- Finish a rolling upgrade before the first split with `--by`: an older node can't read the new split records.

### Splitting a new table at once

`CREATE TABLE ... SHARDS = n` (1 to 4) splits a new, empty table by its whole primary key right after it is made. `CREATE TABLE` waits up to 30 seconds for the cut-over, then answers anyway. `SHARDS` is SprigDB's own option: `SHOW CREATE TABLE` doesn't show it, and `ALTER TABLE ... SHARDS = n` fails with 1210. The tenant setting `placement.presplit` (0 to 4, default 0) gives every new table, and every new graph, that many shards without the option, which is handy for running a test suite over shards.

### How a split stays online

Each row, and each index entry, goes to the shard whose range holds the hash of its own key. A split job:

1. starts building: from then on, every write to the table is also made in the shard its hash routes to;
2. copies the table's existing versions into the new shards in small slices, paced so writes keep their latency;
3. cuts over with one small log entry: writes into the old range wait for that entry's commit, then go to the new shards, so the pause is one commit.

Every step is an entry in the source unit's own log, so every copy does the same work at the same point, and a new leader carries on a job its predecessor started. The new shards' units follow the tenant's placement and are led on its home node.

A write that meets the cut-over fails with the retryable error 39110 `ER_SPRIG_SHARD_MOVED`, naming the new shards; retry it. Starting a split or merge on a shard that another job holds fails with 39470 `ER_SPRIG_SHARD_BUSY`.

### Graphs

A graph's nodes and relationships split out of the tenant's unit by graph slot: the low 10 bits of each element's id, 1,024 slots in all. Each node's record, labels and adjacency stay with the node, and a relationship's record with its source node, so a hop reads each node's neighbours from one shard. The graph's names, id counters, unique entries and statistics stay in the tenant's unit.

- Split a graph with `sprigctl shard split <tenant> --object <graph id> --ways <n>`; split one of its shards again with `--shard`, and merge neighbours with `shard merge`.
- `shard list` shows each split graph with `graph_id`, its size and the range of graph slots each shard holds (`graph_slots`).
- Cypher, Bolt and `GRAPH_TABLE` work as before through any gateway. A relationship between nodes in two shards is written in one transaction across them.
- After a split, new relationship ids are spaced about 1,024 apart, because each carries its source node's slot. Older relationships keep their ids.

### Queues

A tenant's queues, in every virtual host, split out of the tenant's unit by queue slot: the top 10 bits of a hash of the queue's id, 1,024 slots in all. Each queue's messages, acknowledgement state and delivery order move with it; dead letters on their way and delayed messages stay in the tenant's unit.

- Split them with `sprigctl shard split <tenant> --object queues --ways <n>`; split one of their shards again with `--shard`, and merge neighbours with `shard merge`.
- `shard list` shows the queues' shard map, with the range of queue slots each shard holds (`queue_slots`).
- AMQP clients see no change: any gateway serves any queue, and a queue's owner runs on the node that leads its shard. A publish that meets the cut-over may be refused once; with publisher confirms, publish again.
- `placement.presplit` doesn't split queues.

### Tables with search or vector indexes

A table with a `FULLTEXT` key, a search index (`CREATE SEARCH INDEX`) or a `VECTOR` key stays in the tenant's unit, because its index files follow the tenant's unit and would stop following the rows of a split table.

- `sprigctl shard split` of such a table fails with 39471, and the message names the index kind; `--object largest` passes it by.
- On a split table, `ALTER TABLE ... ADD FULLTEXT`, `CREATE FULLTEXT INDEX`, `ADD VECTOR INDEX` and `CREATE SEARCH INDEX` fail with 39471.
- `CREATE TABLE ... SHARDS = n` with such a key fails with 39471, and `placement.presplit` leaves the table whole.
- MongoDB collections follow the same rule through `shardCollection` (20). Redis search (`FT.*`) keeps no index files, so it works on a split Redis database.

### Dropping a database

`DROP DATABASE` drops every object of the database, split tables included, with their shards.

## Not available yet

- The sharding advisor, `SPRIG PIN` and `SPRIG SHOW ADVICE` (see [Sharding in SQL](../sql/sharding.md)).
- Sharding streams: they stay on the tenant's partition groups (39471).
- Splitting tables with `FULLTEXT`, search or `VECTOR` indexes (39471).
- Collections with `text`, search or vector indexes: they can't be sharded yet (20).
- Splitting tables automatically as they grow.
- Placing a split table's shards on different nodes from the rest of the tenant: today they are led on the tenant's home node. `sprigctl unit move` moves one copy of a tenant's unit to another node (see [Clusters](../operate/clusters.md#units)).

## Related

- [How SprigDB works](overview.md)
- [Clusters and data centres](clusters-and-data-centres.md)
- [Sharding in SQL](../sql/sharding.md)
- [Reference tables](../sql/reference-tables.md)
- [Clusters](../operate/clusters.md)
