---
title: Read routing
audience: [user, dba, operator]
sidebar:
  order: 5
---

# Read routing

Every tenant's data has one leader node, and by default every read goes there. Where a tenant's data is replicated on three or more nodes, a client can ask to read from a copy instead, so the leader keeps its capacity for writes. A read from a copy is never older than the session's own writes. This page explains how to ask for copies, how fresh their answers are, and the settings.

## Where reads go

| How a session reads | Asked for by | Served by |
|---|---|---|
| `leader` (the default) | nothing | The node leading the tenant's unit: an exact read |
| `follower` | the connection attribute `sprig_read_from = follower` | A node holding a copy. Exact: as fresh as the leader, through a read barrier per read view |
| `nearest` | the connection attribute `sprig_read_from = nearest`, or a database named `<db>@replica` | A node holding a copy. Bounded: at most `sprig_max_lag_ms` (connection attribute) or `reads.nearest_max_lag_ms` (5,000 ms) behind the leader |

A session that asks for copies at login is a **reader session**. It's read-only: its statements run as in a `READ ONLY` transaction, so a write fails with the server's read-only error.

A session on the leader can send its reads to a copy too, one at a time:

```sql
-- One statement:
SELECT /*+ READ_FROM(follower) */ status, COUNT(*) FROM orders GROUP BY status;
SELECT /*+ READ_FROM(nearest, MAX_LAG = 2000) */ * FROM products WHERE id = 7;

-- Every later read of this session:
SET sprig.read_from = nearest;
```

The tenant's `reads.read_from` (`leader`, `follower` or `nearest`) sets the default for its SQL sessions. The leader session keeps one connection to a copy for these reads. If no copy can be reached, the read runs on the leader, which is never older than a copy.

On a reader session, `/*+ READ_FROM(leader) */` gives the answer the leader would give, without moving the session.

## Other protocols

| Protocol | How to read from a copy |
|---|---|
| MongoDB | The read preference `secondary` or `secondaryPreferred` on `find`, `aggregate` (without `$out` or `$merge`), `count` and `distinct`, outside transactions; `maxStalenessSeconds` bounds the lag. `primary`, `primaryPreferred` and `nearest` read the leader |
| Bolt | A `neo4j://` driver's read transactions, sent to the readers its routing table names |
| Redis | `READONLY` before `AUTH`: reads at most `reads.nearest_max_lag_ms` old, never older than the connection's token (`SPRIG.TOKEN`) |

## Read-your-writes

Every session carries a **token**: the hybrid-clock timestamp of its last commit. A read on a copy waits until the copy holds the token, so you always read your own writes.

- The token is the user variable `@sprig_read_token`. Read it on the session that wrote, and `SET @sprig_read_token = '<n>'` on a reader session on another connection: its later reads are at least that fresh.
- MongoDB's causally consistent sessions do the same with `afterClusterTime`, and Bolt drivers with bookmarks.

A bounded read is served from what the copy holds when the copy has the token and is within the bound. Otherwise it waits up to `reads.follower_wait_ms` (100 ms) for the copy to catch up, and then asks the leader for a read barrier.

## Extra read copies

A tenant can have read-only copies beyond its voters: non-voting learners that receive every change and serve reader sessions, without slowing commits.

```sh
sprigctl unit read-copies acme 2
```

This sets the tenant's `placement.read_copies` (0 to 16). The unit's leader adds or removes learners to match. On an engine cluster across data centres (experimental, `SPRIGDB_ENGINE_MULTI_DC`), `placement.read_copy_dcs` names the data centres the copies go in, comma-separated and filled in turn; empty means the home DC, and a data centre the tenant's residency doesn't allow gets none.

A read copy holds all of the tenant's data: its split tables' shards and its streams' partition groups too, so reader sessions there read split tables and streams. A new read copy takes reader logins only once it holds all of them and has caught up. Kafka clients may connect to a read copy's node; it serves them once the copy has caught up. Read copies count as units held on their node when units are placed and balanced.

A reader session on a read copy's node reads a split table's shards on that node's own copies, with no hop to the shards' leaders, while the copies keep up with their leaders (each read barrier within about 20 ms). A copy further behind, in another region or still catching up, sends those reads to the leaders at once and is checked again every second. Either way the answer is the one the leaders would give at the session's snapshot. This needs `replication.global_snapshot`, which is on by default.

On a split table, a read of rows by primary key (a key range or the whole table) whose shards are led on other nodes sends its `WHERE` with each page it asks a shard's leader for, and the leader answers only the rows that may match: a filter that keeps 1% of the rows moves about 1% of them between nodes. The node running the statement still filters every row, so answers don't change. Each batch stops where the first shard filled it, and the other shards read no further, so a selective filter doesn't make a leader read the rest of its shard for every batch. Batches are cut this way with no filter too (with push-down off, or a `WHERE` that can't be sent), so paging through a split table by primary key reads each row of the shards led elsewhere about once on their leaders. The table reads of statements the planner runs (joins, aggregates, `GROUP BY`, `DISTINCT`, `LIKE`) are cut the same way, and so are the passes that collect a table's statistics (`ANALYZE TABLE` and the automatic refresh). `replication.scan_pushdown` (on by default) turns this off. Joins, aggregates, `LIKE`, JSON and other functions, index scans and locking reads still filter on the node running the statement. `sprig_snapshot_scan_filters_sent_total` counts the statements that sent a filter; on the leaders, `sprig_unit_peer_scan_rows_scanned_total` and `sprig_unit_peer_scan_rows_returned_total` count the rows read for other nodes and the rows sent back.

## Settings

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `reads.read_from` | text | `leader` | Where the tenant's SQL sessions read unless they ask otherwise: `leader`, `follower` or `nearest` |
| `reads.nearest_max_lag_ms` | int | 5000 | The bound of `nearest` reads that name none, and of MongoDB secondary reads without `maxStalenessSeconds` |
| `reads.follower_wait_ms` | int | 100 | How long a bounded read on a copy waits for the copy to catch up before it asks the leader |
| `placement.read_copies` | int | 0 | Extra read-only copies of each of the tenant's units |
| `replication.scan_pushdown` | bool | `true` | A split table's primary-key reads send their filter to the leaders of its shards elsewhere (operators only) |

The other `reads.*` settings in the [settings reference](../reference/settings.md) (`reads.routing`, `reads.causal_scope`, `reads.max_replica_lag_ms`, `reads.gtid_wait_timeout_ms` and the Galera ones) were for MariaDB replicas, which SprigDB no longer has: they change nothing.

## Reads during failover

A leader serves reads only while its lease holds. When a leader stops, the unit's new leader serves the next reads; sessions on the old leader close at a safe point with 39502 and reconnect.

## Related

- [Clusters and data centres](../concepts/clusters-and-data-centres.md)
- [Limits and timeouts](limits-and-timeouts.md)
- [Failover](../operate/failover.md)
- [Settings reference](../reference/settings.md)
