---
title: Working with automatic indexes
audience: [dba, operator]
sidebar:
  order: 1
---

# Working with automatic indexes

This page covers the day-to-day work with automatic indexing on SprigDB's storage engine: seeing what it built, approving recommendations, pinning, dropping and restoring indexes, finding out why an index wasn't built, and the settings. For how it decides, see [Automatic indexing](../concepts/automatic-indexing.md).

## The life of an automatic index

```text
recommended ──approve──► building ──► observing ──► active
     │                       │            │            │
  rejected                failed       dropped      dropped (unused)
```

| State | Meaning |
|---|---|
| `recommended` | With `auto_index.mode = 'recommend'`: waiting in the approvals inbox |
| `building` | Being built online: added `IGNORED`, then filled, then made visible |
| `observing` | Built; watched for `auto_index.observe_days` (7) |
| `active` | Watched and kept; still dropped when no plan reads it for `auto_index.observe_days` |
| `dropped` | Dropped: unused, no gain, superseded, or by an operator |
| `rejected` | The approval was refused, or it waited longer than `auto_index.recommend_ttl_days` (14) |
| `failed` | The build failed |

A build that a crash or a definition change cut short leaves an `IGNORED` index that writes keep up to date; the next evaluation runs its fill again.

## See automatic indexes

### In SQL

Automatic indexes are hidden from `SHOW INDEX`, `SHOW CREATE TABLE` and `information_schema.STATISTICS`. Show them for your session:

```sql test
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, status VARCHAR(20) NOT NULL);
SET @sprig_show_auto_indexes = 1;
SHOW INDEX FROM orders;
SET @sprig_show_auto_indexes = 0;
```

Their names start with `sprig_auto_`, a reserved prefix.

### In Studio

**Performance › Automatic indexing** lists the indexes with their state, the recommendations, and "explain a query" for a fingerprint.

### With sprigctl

```sh
sprigctl index list --tenant acme            # automatic indexes; --all adds dropped, rejected and failed ones
sprigctl index events --tenant acme          # candidates, builds, drops and deferrals of the last 30 days
sprigctl index events --tenant acme --kind dropped
```

### With the REST API

| Call | Returns |
|---|---|
| `GET /v1/indexing/indexes` | The caller's tenant's automatic indexes |
| `GET /v1/indexing/indexes/{index}` | One index with its evidence and history |
| `GET /v1/indexing/recommendations` | Recommendations waiting for approval |
| `GET /v1/indexing/queries/{fingerprint}` | Why a fingerprint got, or didn't get, an index |
| `GET /v1/indexing/decisions/{id}` | One entry of the decision log |
| `POST /v1/indexing/indexes/{index}` | An action on the index, for users who could create it: approve, reject, dismiss, pin, unpin, drop |

See the [REST API reference](../reference/api.md).

## Approve or dismiss a recommendation

With `auto_index.mode = 'recommend'` on a table, database or tenant, every accepted index waits as an `index.create` item in the approvals inbox. Approve it, and the next evaluation builds it:

```sh
sprigctl recommendations list
sprigctl recommendations approve <id>
sprigctl recommendations ignore <id>
```

In SQL, `SHOW SPRIG RECOMMENDATIONS` and `SPRIG APPROVE RECOMMENDATION` do the same; see [EXPLAIN and workload](../sql/explain-and-workload.md#recommendations). In Studio, use the approvals inbox. See [Approvals](../concepts/approvals.md).

## Pin, unpin, drop and restore

An operator can act on one automatic index with `sprigctl index`:

| Command | Does |
|---|---|
| `sprigctl index pin <index> --tenant acme` (or `freeze`) | Keep the index whatever the watch finds |
| `sprigctl index unpin <index> --tenant acme` (or `unfreeze`) | Let the watch judge it again |
| `sprigctl index drop <index> --tenant acme` | Drop it now; its definition is then blocked for `auto_index.recreate_block_days` |
| `sprigctl index restore <index> --tenant acme` | Build a dropped or failed index again, pinned |

`<index>` is `sprig_auto_<hex>`, `table.name` or `db.table.name`. Each takes `--reason` (kept in the events) and `--no-wait` (return once the request is recorded). The node that leads the tenant's data applies the request within about a minute.

## Find out why an index wasn't built

```sh
sprigctl index events --tenant acme --kind deferred
sprigctl index list --tenant acme --all
```

Over REST, `GET /v1/indexing/queries/{fingerprint}` explains one fingerprint. The common reasons:

| Reason | What to do |
|---|---|
| The pattern doesn't qualify (too few runs, fast enough, or not heavy enough) | Wait for more traffic, or lower the thresholds for the table |
| It runs from Studio | Statements run from Studio count only with `auto_index.include_studio` on |
| The plans didn't read the candidate, or it didn't cut the rows examined by `auto_index.min_improvement_pct` | Nothing; the index wouldn't help |
| A statement got worse by more than `auto_index.max_regression_pct` | Nothing; the index would hurt another statement |
| Net time saved below `auto_index.min_net_ms_per_hour` | Nothing; the writes would cost more than it saves |
| `auto_index.max_per_table` or `auto_index.max_new_per_day` reached | Drop unused indexes, or raise the limit |
| The definition was dropped or rejected recently | Wait `auto_index.recreate_block_days`, or `sprigctl index restore` it |
| The tenant's data has no leader | Wait for the election to finish |

## What makes a statement qualify

Only SQL `SELECT`, `UPDATE` and `DELETE` patterns qualify, over the last `auto_index.window_hours` (24) of workload:

- **Slow:** at least `auto_index.min_runs` (50) runs with a p95 above `auto_index.p95_threshold_ms` (100 ms);
- **Heavy:** among the tenant's `auto_index.top_n` (10) patterns by total time, examining more than `auto_index.min_examined_per_returned` (100) rows per row returned;
- **Large scan:** at least 5 runs that scanned a large table, from at least two sessions.

MongoDB, Redis and Cypher statements don't qualify on the storage engine yet.

## Choose a mode

| Setting | Effect |
|---|---|
| `auto_index.mode = 'auto'` (default) | Build accepted indexes on their own |
| `auto_index.mode = 'recommend'` | Ask in the approvals inbox first |
| `auto_index.enabled = false` | Propose nothing new; existing automatic indexes stay |

Set them for the tenant, a database or a table:

```sql test
ALTER TABLE orders SPRIG SET (auto_index.mode = 'recommend', auto_index.max_per_table = 3);
ALTER TABLE orders SPRIG RESET (auto_index.mode, auto_index.max_per_table);
```

## Settings

Every `auto_index.*` setting can be set at the object, database, tenant, cluster, data-centre and global scopes, except `auto_index.max_builds_per_cluster`, which is operator-only. The full list, with bounds, is in the [settings reference](../reference/settings.md#auto_index).

| Setting | Default | Meaning |
|---|---|---|
| `auto_index.enabled` | `true` | Evaluate the workload at all |
| `auto_index.mode` | `auto` | `auto` or `recommend` |
| `auto_index.eval_interval_minutes` | `60` | Minutes between a tenant's evaluations |
| `auto_index.window_hours` | `24` | Workload window an evaluation reads |
| `auto_index.min_runs`, `auto_index.p95_threshold_ms` | `50`, `100` | The slow trigger |
| `auto_index.top_n`, `auto_index.min_examined_per_returned` | `10`, `100` | The heavy trigger |
| `auto_index.include_studio` | `false` | Count statements run from Studio |
| `auto_index.cooldown_hours` | `24` | Wait before a pattern is judged again |
| `auto_index.replay_samples` | `20` | Recent statements planned with and without a candidate |
| `auto_index.min_improvement_pct`, `auto_index.max_regression_pct` | `30`, `10` | What the what-if plans must show |
| `auto_index.min_net_ms_per_hour`, `auto_index.maintenance_cost_ms` | `100`, `0.05` | The cost rule |
| `auto_index.max_per_table`, `auto_index.max_new_per_day` | `5`, `5` | The dampers |
| `auto_index.recreate_block_days` | `14` | A dropped or rejected definition's block |
| `auto_index.recommend_ttl_days` | `14` | Days a recommendation waits |
| `auto_index.build_batch_rows`, `auto_index.build_pause_ms` | `1024`, `5` | The online build's pace |
| `auto_index.observe_days` | `7` | Watch period, and the unused period that drops an index |

## Watch it with metrics

| Metric | Meaning |
|---|---|
| `sprig_advisor_autoindex_runs_total` | Evaluations, one per tenant pass |
| `sprig_advisor_autoindex_candidates_total` | Candidates considered |
| `sprig_advisor_autoindex_build_seconds` | Time to build one index |
| `sprig_advisor_autoindex_drops_total` | Indexes dropped, by `reason` |

See [Monitoring](../operate/monitoring.md).

## Related

- [Automatic indexing](../concepts/automatic-indexing.md)
- [Workload](workload.md)
- [Query plans](query-plans.md)
- [Approvals](../concepts/approvals.md)
