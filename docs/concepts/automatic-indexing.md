---
title: Automatic indexing
audience: [user, dba]
sidebar:
  order: 5
---

# Automatic indexing

SprigDB creates secondary indexes from the statements it sees, proves each one by planning the statements with and without it, builds it online, and drops it again if it stops helping. Read this page to understand how it decides, what the indexes look like, and how to keep control. The day-to-day work is in [Working with automatic indexes](../performance/automatic-indexing.md).

## What it does, in one picture

```text
workload ─► qualify ─► design ─► what-if plans ─► cost rule ─► dampers ─► build ─► observe ─► active
                                                                  │                    │
                                            mode recommend stops here: approvals   drop if unused or no gain
```

The node that leads a tenant's data runs one evaluation of that tenant every `auto_index.eval_interval_minutes` (60), one tenant at a time, so a node builds one index at a time. While the tenant's data has no leader (an election is running), its evaluation waits.

## How it decides

Every gateway records each statement's **fingerprint** (its shape with the literal values removed), how often it runs, its latency, and how many rows it examined and returned. See [Workload](../performance/workload.md).

An evaluation reads the last `auto_index.window_hours` (24) of that workload. Only SQL `SELECT`, `UPDATE` and `DELETE` patterns count. A pattern qualifies when one of three triggers holds:

| Trigger | Condition (defaults) |
|---|---|
| Slow | At least `auto_index.min_runs` (50) runs with a p95 above `auto_index.p95_threshold_ms` (100 ms) |
| Heavy | Among the tenant's `auto_index.top_n` (10) patterns by total time, examining more than `auto_index.min_examined_per_returned` (100) rows per row returned |
| Large scan | At least 5 runs that scanned a large table, from at least two sessions |

Statements you run from Studio don't count, unless `auto_index.include_studio` is on, so exploring data doesn't build indexes. Once a pattern has been judged, it waits `auto_index.cooldown_hours` (24) before it is judged again.

## How an index is designed

For each qualifying pattern and each table it reads, SprigDB builds candidate indexes from the statement's conditions and the number of distinct values in each column, estimated from a sample of the table:

1. **Equality columns first**, most distinct values first: `=`, `IS NULL`, short `IN` lists, and the table's side of each join.
2. **Then one range column**, the one with the most distinct values: `<`, `BETWEEN`, `LIKE 'abc%'`, `IS NOT NULL`, longer `IN` lists.
3. **Then the `ORDER BY` or `GROUP BY` columns**, when every one of them is the table's, so a sort or grouping needs no extra pass. A uniformly descending `ORDER BY` gets an ascending index: a backward scan serves it.
4. **A covering variant** with up to three more of the selected columns, so the statement can skip the row lookup.

A candidate is skipped when an existing index already starts with its columns, when it starts with the primary key's columns, or when it would need a `BLOB`, `TEXT`, `JSON` or geometry column as a key part.

A predicate that wraps its column in a function, such as `WHERE LOWER(email) = …`, or a `LIKE '%text'`, can't use such an index, and SprigDB doesn't try.

## Proving it

Each candidate is checked with **what-if plans**: up to `auto_index.replay_samples` (20) recent statements of the pattern, with their own parameter values where workload capture kept samples, are planned without the candidate and with it as a hypothetical index. An `UPDATE` or `DELETE` is planned as the `SELECT` of the rows it would touch. Nothing runs against your data.

The candidate is accepted only if:

- the plans with it actually read it;
- no statement's rows examined grows by more than `auto_index.max_regression_pct` (10 %);
- the median rows examined falls by at least `auto_index.min_improvement_pct` (30 %).

The best accepted candidate of each pattern is kept, and a shorter one is merged into a longer one on the same table.

## The cost rule and dampers

An accepted candidate is built only if the time it saves per hour, less the cost of keeping it up to date on writes (`auto_index.maintenance_cost_ms` per index entry change), is at least `auto_index.min_net_ms_per_hour` (100 ms per hour).

Then the dampers apply: at most `auto_index.max_per_table` (5) automatic indexes on a table, and at most `auto_index.max_new_per_day` (5) new indexes per tenant a day. A definition that was dropped or rejected isn't proposed again for `auto_index.recreate_block_days` (14), so SprigDB never builds and drops the same index in a loop.

## Building

The index is built online, through the same DDL path as your own `ALTER TABLE`:

1. it is added as an `IGNORED` index with no entries: from then on every write keeps it, but no plan reads it;
2. a backfill fills it from the existing rows, `auto_index.build_batch_rows` (1,024) rows per transaction, with `auto_index.build_pause_ms` (5 ms) between batches, so the table is never held;
3. it is made visible with `ALTER INDEX ... NOT IGNORED`, a change of metadata only.

A build cut short, by a crash or a definition change, leaves an `IGNORED` index that writes keep; the next evaluation finds it and runs the backfill again.

## Observation and dropping

After the build, the index is watched for `auto_index.observe_days` (7). At the end of that period it is dropped if no plan has read it, or if none of the patterns it was built for got at least `auto_index.min_improvement_pct` faster at p95. Otherwise it becomes `active`. An active index that no plan reads for `auto_index.observe_days` is dropped as unused. A pinned index is never dropped.

Usage is counted by the plans that read the index, and saved every minute, so a restart forgets at most a minute of it.

## The hidden `sprig_auto_*` indexes

Every automatic index is named `sprig_auto_` followed by eight hex digits, such as `sprig_auto_3f9a01c2`. They are ordinary secondary indexes of the table, but they are **hidden** from `SHOW INDEX`, `SHOW CREATE TABLE` and `information_schema.STATISTICS`, so your schema tools and migrations never see indexes they didn't create. To see them in a session:

```sql test
CREATE TABLE orders (
  id BIGINT PRIMARY KEY,
  customer_id BIGINT NOT NULL,
  status VARCHAR(20) NOT NULL,
  placed_at DATETIME NOT NULL
);
SET @sprig_show_auto_indexes = 1;
SHOW INDEX FROM orders;
```

The name prefix is reserved. Creating or renaming an index to a `sprig_auto_` name fails with 39050 `ER_SPRIG_RESERVED_NAME`:

```sql test-error
CREATE INDEX sprig_auto_0000abcd ON orders (status);
```

An automatic index on a table that no live record explains is dropped by the next evaluation.

## Modes

`auto_index.enabled` (`true`) turns evaluation on or off, and `auto_index.mode` chooses what happens to an accepted index. Set them for the tenant, a database or a single table:

| Setting | Does |
|---|---|
| `auto_index.mode = 'auto'` (default) | Builds accepted indexes on its own, one at a time |
| `auto_index.mode = 'recommend'` | Sends each accepted index to the approvals inbox as an `index.create` item, and builds it once approved. A recommendation unanswered for `auto_index.recommend_ttl_days` (14) is rejected |
| `auto_index.enabled = false` | Proposes nothing new; existing automatic indexes stay |

```sql test
ALTER TABLE orders SPRIG SET (auto_index.mode = 'recommend');
SELECT SETTING_NAME, VALUE, SOURCE_SCOPE
FROM information_schema.SPRIG_SETTINGS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'orders'
  AND SETTING_NAME = 'auto_index.mode';
```

```text output
SETTING_NAME	VALUE	SOURCE_SCOPE
auto_index.mode	recommend	object
```

See [Approvals](approvals.md) for the inbox, and [Settings and scopes](settings-and-scopes.md) for how a table's value overrides its database's.

## Where to see what it did

| Where | What |
|---|---|
| Studio, **Performance › Automatic indexing** | Indexes with their state; recommendations; "explain a query" |
| `sprigctl index` | `list`, `events` (candidates, builds, drops and deferrals of the last 30 days), and an operator's `drop`, `pin`, `unpin` and `restore` |
| `sprigctl recommendations` | The approvals inbox: `list`, `show`, `approve`, `ignore` and the rest |
| REST | `GET /v1/indexing/indexes`, `GET /v1/indexing/recommendations`, `GET /v1/indexing/queries/{fingerprint}` |
| Metrics | `sprig_advisor_autoindex_runs_total`, `_candidates_total`, `_build_seconds`, `_drops_total` (by `reason`) |

Every decision is recorded with its evidence: the fingerprints, the plans' rows examined (never values from your data) and the cost estimate.

## Related

- [Working with automatic indexes](../performance/automatic-indexing.md)
- [Workload](../performance/workload.md)
- [Query plans](../performance/query-plans.md)
- [Approvals](approvals.md)
- [Settings reference](../reference/settings.md#auto_index)
