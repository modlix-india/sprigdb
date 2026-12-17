---
title: Performance problems
audience: [user, dba, operator]
sidebar:
  order: 3
---

# Performance problems

This page covers statements that are slow, indexes that don't appear, reads from copies that are slow or stale, and statements stopped by a timeout or cap. Start by finding out where the time goes: in planning and running the statement, or waiting for a turn.

## Where the time goes

| Metric | Measures |
|---|---|
| `sprig_gateway_query_duration_seconds` | The whole statement as the client sees it, admission included |
| `sprig_gateway_admission_wait_seconds` | Time statements queued for a slot under `limits.tenant_active_statements` or `limits.user_active_statements` |
| `sprig_node_replication_lag_entries` | On a replicated tenant, how far the slowest voter is behind the leader: a write waits for a majority |

For one slow statement, find its trace at `/debug/traces` on the gateway's telemetry port. Statements slower than `telemetry.trace_slow_ms` (500 ms) are always kept.

## Slow queries

### Find them

SprigDB records every statement shape (a *fingerprint*: the statement with its literals removed) per tenant, with runs, latency percentiles and rows examined.

- **REST:** `GET /v1/workload/fingerprints?hours=24&limit=20` lists your tenant's top fingerprints by total time; `GET /v1/workload/fingerprints/{id}/series?days=7` shows one over time.
- **Studio:** the Indexing page shows slow fingerprints and what automatic indexing decided about them.

A fingerprint whose p95 is above `workload.watch_p95_ms` (50 ms) is *watched*: SprigDB samples its parameter values (`workload.sample_rate`) so the index advisor can replay it.

### Read the plan

`EXPLAIN` shows the storage engine's plan in each port's own shape: one row per table access, in the order the tables are read, with the index used (`key`) and the rows it expects to read (`rows`). `EXPLAIN FORMAT=JSON` gives the same as each server's JSON document, and `ANALYZE` (on 3307; `EXPLAIN ANALYZE` on 3306) runs the statement and shows what it measured.

```sql
EXPLAIN SELECT o.id, o.total FROM orders o WHERE o.customer_id = 42 ORDER BY o.created_at DESC LIMIT 20;
```

### Fix

- When the plan reads the whole table (`type` `ALL`, or `index` with `rows` near the table's size) for a selective condition, add an index, or let [automatic indexing](#automatic-indexing-doesnt-act) add one.
- Keep the table's statistics fresh: the node refreshes them after 10% of a table's rows are updated or deleted, or once the table has doubled in size, and `ANALYZE TABLE` refreshes them now.
- When the time is in admission, see [Timeouts and caps](#timeouts-and-caps).

## Missing indexes

**Symptom.** A query is slow, its plan reads the whole table, and `sprigctl index list` shows no automatic index for the table.

**Fix now.** Create the index yourself. It is built online:

```sql
CREATE INDEX ix_orders_status ON orders (customer_id, status, created_at);
```

## Automatic indexing doesn't act

Automatic indexing builds an index only when a query shape is slow or heavy enough, for long enough, and when the what-if plans show the index helps. When nothing happens, look at its records:

```sh
sprigctl index list --all       # including rejected and dropped
sprigctl index events           # candidates, builds, drops and deferrals of the last 30 days
sprigctl recommendations list   # waiting for approval
```

Over REST: `GET /v1/indexing/queries/{fingerprint}` and `GET /v1/indexing/recommendations`. In Studio, the Indexing page shows the same.

### Common reasons

| Reason | Cause | Fix |
|---|---|---|
| Turned off | `auto_index.enabled` is `false` for the table, database or tenant | `ALTER TABLE orders SPRIG SET (auto_index.enabled = true);` |
| Recommendations wait | `auto_index.mode` is `recommend`: indexes are proposed, not built | Approve with `sprigctl recommendations approve <id>`, or in Studio's inbox |
| Below the thresholds | The shape isn't slow enough or frequent enough. It qualifies when it ran at least `auto_index.min_runs` (50) times in `auto_index.window_hours` (24) with p95 above `auto_index.p95_threshold_ms` (100 ms); or is among the top `auto_index.top_n` (10) by total time while examining more than `auto_index.min_examined_per_returned` (100) rows per row returned; or repeatedly scans a large table | Wait for more traffic, or lower the thresholds for the table |
| Studio runs ignored | Statements run from Studio don't count unless `auto_index.include_studio` is on | Run the workload from the application, or turn the setting on |
| Cooling down | The pattern was judged within `auto_index.cooldown_hours` (24) | Wait |
| No usable index | Every predicate is one an index can't serve: a function of the column, a leading wildcard `LIKE '%x'` | Rewrite the predicate so the column stands alone |
| Rejected | The what-if plans didn't read the index, or it didn't cut the rows examined by `auto_index.min_improvement_pct` (30%), or a statement got worse by more than `auto_index.max_regression_pct` | Nothing to do; the index wouldn't help |
| Not worth it | The time saved, net of the write cost, is below `auto_index.min_net_ms_per_hour` | Nothing to do |
| Limits reached | `auto_index.max_per_table` (5) indexes on the table, or `auto_index.max_new_per_day` (5) for the tenant | Drop unused indexes, or raise the limit for the table |
| Waiting for a leader | The tenant's data has no known leader (an election or failover is running) | Wait; see [Failover problems](failover.md#a-unit-has-no-leader) |

## Reads from copies

A session reads from a copy only when it asked to (see [Read routing](../performance/read-routing.md)).

| Symptom | Cause | Fix |
|---|---|---|
| Reads on a copy are slow by up to 100 ms | The copy is behind the session's token or its bound, so it waits up to `reads.follower_wait_ms` (100 ms), then asks the leader for a read barrier | Find why the copy lags (`sprig_node_replication_lag_entries` on the leader); raise `sprig_max_lag_ms` or `reads.nearest_max_lag_ms` if your readers tolerate older data |
| A `follower` read costs the leader anyway | Exact reads take a read barrier per read view | Use `nearest` with a bound where the data allows |
| Reads run on the leader although the session asked for copies | No copy could be reached, or the tenant isn't replicated | Check `sprigctl unit list` on the nodes; `sprig_unit_shipped_reads_total` and `sprig_unit_follower_reads_total` count reads served on copies |

## A node's Raft log keeps growing

Each node trims a unit's Raft log below what it applied, but no further than the lowest observer floor on the unit: the backup archive, the change log, the stream log and apply-time indexes each keep the entries they still need. A large log costs disk and makes a restart slower, because the node reads it back.

| Symptom | Cause | Fix |
|---|---|---|
| `sprig_node_log_bytes` grows with writes and doesn't fall | One floor stays behind; `sprig_node_log_held_bytes` names its family (`holder`) | `sprigctl --endpoint <node> -o json unit list`: each unit's `log` shows its trim point, its bytes, every floor and the one holding it (`held_by`) |
| `holder="backup"` on nodes that don't lead the unit | A copy keeps the log until the archive's head moves past it, and it reads the head from the backup location | Set `SPRIGDB_BACKUP_LOCATION` to storage every node reaches, with the same key file. Without it, a copy keeps at most 1 GiB, or one hour, of log for the archive, then lets it go |
| `holder="backup"` on the unit's leader, and `unit list` shows `archive stalled N s` | The leader can't upload to the backup location; the gateway's log says why (`archive stalled`) | Make the location reachable and writable from that node, with the same key file as the others. Past 1 GiB of log, or one hour, the leader lets the log go: the archive gets a gap (alert `BackupArchiveGap`) and a new backup is taken once the location answers |
| `holder="changes"` | The change log on that node stopped after a failed write | Look for `change log: a write failed` in the node's log and restart the node; past 1 GiB of log the change log lets it go, and readers before the gap get history lost |

## Timeouts and caps

These limits stop a statement rather than let it hurt everyone else. Each fails with its own error.

| Limit | Default | Error when passed | What to do |
|---|---|---|---|
| `limits.queue_timeout_ms` | 5,000 ms | `ER_SPRIG_ADMISSION_TIMEOUT` (39002), retryable | Find what holds the slots; raise `limits.tenant_active_statements` (256) or `limits.user_active_statements` (64) |
| `limits.tenant_memory_mb`, `gateway.memory_limit_mb` | 1,024 MB per tenant per gateway; the gateway's total is 75% of its memory limit | `ER_SPRIG_MEMORY_LIMIT` (39003), retryable | Add `LIMIT`, or raise the limit |
| `studio.statement_timeout_ms` | 30,000 ms | the Studio statement is cancelled | Applies to Studio only |
| `graph.max_time_ms`, `graph.max_rows` | 30,000 ms, 1,000,000 rows | `ER_SPRIG_GRAPH_BUDGET_EXCEEDED` | Bound the traversal with fewer hops |

Every value is a setting you can read with `SHOW SPRIG SETTINGS LIKE 'limits.%';` and change at the scopes the [settings reference](../reference/settings.md) lists. See [Limits and timeouts](../performance/limits-and-timeouts.md) for the full list.

## Related

- [Query plans](../performance/query-plans.md)
- [Automatic indexing](../performance/automatic-indexing.md)
- [Workload](../performance/workload.md)
- [Read routing](../performance/read-routing.md)
- [Limits and timeouts](../performance/limits-and-timeouts.md)
