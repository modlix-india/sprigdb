---
title: Query plans
audience: [user, dba]
sidebar:
  order: 2
---

# Query plans

Before a statement runs, SprigDB's planner chooses how to read each table: which index, in which order, and how to join. This page shows how to read that choice with `EXPLAIN`, how statistics feed it, and what to do when a plan reads more than it should.

## EXPLAIN

| Statement | Shows |
|---|---|
| `EXPLAIN <statement>` | The plan in the port's server's tabular shape: one row per table access, in the order the tables are read, with the access `type`, the index used (`key`), the rows it expects to read (`rows`) and `Extra` |
| `EXPLAIN FORMAT=JSON <statement>` | The same plan as the server's JSON document |
| `ANALYZE <statement>` (3307), `EXPLAIN ANALYZE <statement>` (3306) | Runs the statement and shows the plan with what it measured |

On the MySQL persona, `EXPLAIN FORMAT=TREE` draws MySQL's tree from the same plan ([`@sprig_explain_remote`](../sql/explain-and-workload.md#sprig_explain_remote) adds which shards are read on which node). `EXPLAIN` runs through the same path as the statement: row-level security policies are added first, so the plan you see is the plan of what really runs.

```sql test
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, status VARCHAR(20), total DECIMAL(10,2), KEY (customer_id));
EXPLAIN SELECT id, total FROM orders WHERE customer_id = 42 AND status = 'open';
```

What to look for:

- **`type` `ALL`** (or `index` with `rows` near the table's size) for a selective condition: the table is read whole. Add an index, or let [automatic indexing](automatic-indexing.md) add one.
- **`rows`** far above what the statement returns: the index is too broad. A composite index with the equality columns first, then one range column, usually fixes it.

## Statistics

The planner costs each plan with the table's statistics: row counts, distinct values per index prefix, and histograms. `ANALYZE TABLE` in each port's forms refreshes them now, histograms included, and the node refreshes a table's statistics by itself after 10% of its rows are updated or deleted, or once the table has doubled in size. Between refreshes the planner adds the rows inserted since to the table's count. The statistics are kept with the table, so they survive a restart.

## What the planner runs

Joins, subqueries of any shape (correlated or not, including semi-joins), derived tables, CTEs (including recursive ones), set operations, window functions, `GROUP BY` with `WITH ROLLUP`, `JSON_TABLE`, and `LATERAL` derived tables all run on the storage engine, on both ports, for tables, collections, Redis databases, streams and queues alike (see [Cross-model queries](../data-models/cross-model-queries.md)).

A statement of a shape the engine can't run yet fails with 39960 `ER_SPRIG_NOT_ON_ENGINE`; the message names what it can't run, and nothing ran. Rewrite the statement into a form the engine runs.

## Prepared statements

The gateway holds prepared statements and keeps their plans in a plan cache.

## Limits on one statement

| Setting | Default | What it limits |
|---|---|---|
| `limits.tenant_memory_mb` | `1024` | Session memory per tenant on one gateway |
| `gateway.memory_limit_mb` | `0` (75% of the container's memory limit) | The gateway's memory budget |

A statement past its memory limit fails with 39003 `ER_SPRIG_MEMORY_LIMIT`. See [Limits and timeouts](limits-and-timeouts.md).

## Related

- [Automatic indexing](automatic-indexing.md)
- [Workload](workload.md)
- [EXPLAIN and workload](../sql/explain-and-workload.md)
- [Performance problems](../troubleshooting/performance.md)
