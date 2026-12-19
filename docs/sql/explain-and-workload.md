---
title: EXPLAIN and workload
audience: [user, dba]
sidebar:
  order: 11
---

# EXPLAIN and workload

This page covers how to see what SprigDB does with a statement and how it learns from your workload: `EXPLAIN` in each persona's format, the workload fingerprints SprigDB records for every statement, and the recommendations it makes from them. For tuning, see [Query plans](../performance/query-plans.md) and [Workload](../performance/workload.md).

## EXPLAIN

```sql
{EXPLAIN | DESCRIBE | DESC} [FORMAT = {TRADITIONAL | JSON | TREE}] statement
EXPLAIN ANALYZE [FORMAT = TREE] statement
ANALYZE [FORMAT = JSON] statement            -- MariaDB persona
EXPLAIN table_name                           -- same as DESCRIBE table_name
```

The plans are SprigDB's own planner's. SprigDB shapes them like the persona's server, and runs `EXPLAIN` of a statement through the same path as the statement: row-level security policies are added first, so the plan you see is the plan of what really runs.

| Form | MySQL persona (3306) | MariaDB persona (3307) |
|---|---|---|
| `EXPLAIN` (traditional) | MySQL 8.4's columns: one row per table access, in the order the tables are read | MariaDB's columns |
| `EXPLAIN FORMAT=JSON` | The plan as MySQL's JSON document | The plan as MariaDB's JSON document |
| `EXPLAIN ANALYZE` | Runs the statement and shows the plan with what it measured | Use `ANALYZE` |
| `EXPLAIN FORMAT=TREE` | MySQL 8.4's tree, drawn from the same plan as `FORMAT=JSON` (so a write fails with 39960, as there) | Not available, as in MariaDB |
| Any other `FORMAT` name, such as `SPRIG` | 1791, `Unknown EXPLAIN format name` | 1791, `Unknown EXPLAIN/ANALYZE format name` |
| `EXPLAIN UPDATE`, `DELETE`, `INSERT`, `REPLACE` of one table | The plan of what the statement reads, its row labelled as MySQL labels it (`UPDATE`, `DELETE`) | The same plan, labelled as MariaDB labels it (`SIMPLE`) |

```sql test
CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR(100), country CHAR(2));
CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, total DECIMAL(10,2), KEY (customer_id));
INSERT INTO customers VALUES (1, 'Ada', 'GB'), (2, 'Lin', 'SG');
INSERT INTO orders VALUES (10, 1, 25.00), (11, 1, 40.00), (12, 2, 15.00);

EXPLAIN SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.total > 20;
EXPLAIN FORMAT=JSON SELECT * FROM orders WHERE customer_id = 1;
```

```sql test
EXPLAIN ANALYZE SELECT COUNT(*) FROM orders WHERE total > 20;
```

`EXPLAIN ANALYZE` and `ANALYZE` run the statement, so they read and write as the statement would. `EXPLAIN` of a multi-table `UPDATE` or `DELETE`, and `FORMAT=JSON`, `EXPLAIN ANALYZE` or `ANALYZE` of any write, fail with 39960 `ER_SPRIG_NOT_ON_ENGINE`.

### @sprig_explain_remote

```sql
SET @sprig_explain_remote = {1 | 0 | ON | OFF | TRUE | FALSE}
```

Adds SprigDB's remote-read note to the MySQL persona's tree forms, `EXPLAIN FORMAT=TREE` and `EXPLAIN ANALYZE`, for this session. Under each table read that reads shards on their leaders on other nodes (see [EXPLAIN of split tables](#explain-of-split-tables)), the tree gets one line per node, from the `remote` member of the `FORMAT=JSON` plan:

```text
-> Filter: (big.k = 7)  (cost=0.0028 rows=3)
    -> Table scan on big  (cost=0.0028 rows=3)
        -> Remote read on node 2: shard3, shard5 (pushed: condition)
```

`pushed` is what travels with those reads, as `pushed_down` lists it (`none` when nothing does). A read of one row by its whole primary key or another unique key on another node shows its line under `Rows fetched before execution`. While it is off, the default, both forms are MySQL 8.4's text, unchanged.

SprigDB keeps the variable itself, as it does `@sprig_show_auto_indexes`: it must be set on its own, not together with other variables in one `SET`, and to one of the values shown; otherwise the statement fails with 39051. A `SET` that only reads it (`SET @saved = @sprig_explain_remote`) is an ordinary `SET`, and reads `NULL`. It goes back to off when the connection is reset (`COM_RESET_CONNECTION`, which connection pools send) or its user is changed (`COM_CHANGE_USER`), and a new connection starts with it off. On the MariaDB persona (3307) it is accepted and does nothing: MariaDB has no tree form, and its `FORMAT=JSON` and `ANALYZE FORMAT=JSON` already carry `remote`.

```sql
SET @sprig_explain_remote = ON;
EXPLAIN FORMAT=TREE SELECT id FROM big WHERE k = 7;
SET @sprig_explain_remote = OFF;
```

### EXPLAIN of full-text searches

`EXPLAIN` of a statement with `MATCH … AGAINST` on a table's `FULLTEXT` key or search index shows its plan, with access type `fulltext` and the key's name. `EXPLAIN` of `sprig_search()` adds its `SEARCH` row.

### EXPLAIN of split tables

A table split into shards (see [Shards and table groups](../concepts/shards-and-table-groups.md)) shows its shards the way the servers show a partitioned table's partitions. Each shard is named `shard<n>`, where `n` is the number `sprigctl shard list` shows and `sprigctl shard split --shard` takes.

- **Which shards a step reads.** A read of one whole primary-key value reads only its own shard. Any other step, such as a scan, a range, a read by a secondary key or a join's lookups, lists every shard.
- **MySQL persona, traditional form:** the `partitions` column lists them, comma-separated. It stays `NULL` for a table that isn't split.
- **Both personas, `FORMAT=JSON`:** each table entry has `partitions` right after `table_name`. When some of those shards are read on their leaders on other nodes, the entry also has a `remote` member, which is SprigDB's own:
  - `reads`: one item per node, with `node` (the node's id) and the `partitions` read there;
  - `pushed_down`: what travels with those reads. `condition` means the parts of `WHERE` SprigDB can send go with each page, so the other node leaves out rows they refuse. `limit` means a `LIMIT` is shared out, so each node is asked for about its share of the rows. An empty list means the rows come back unfiltered, as for aggregates and joins, locking reads, or with `replication.scan_pushdown` off.
- **MariaDB persona, traditional form:** unchanged, as MariaDB's plain `EXPLAIN` has no `partitions` column.

A table that isn't split shows exactly what it showed before. Shards are read on other nodes only with `replication.global_snapshot` on and shard leaders on more than one node. Otherwise every shard is read on the node that runs the statement, and there is no `remote` member.

```json
"table": {
  "table_name": "big",
  "partitions": ["shard2", "shard3", "shard4", "shard5"],
  "access_type": "ALL",
  ...
  "remote": {
    "reads": [
      {"node": 2, "partitions": ["shard3", "shard5"]}
    ],
    "pushed_down": ["condition"]
  }
}
```


## Workload fingerprints

SprigDB records every statement it runs, per tenant, as a **fingerprint**: the statement's normalized text and an id. Automatic indexing and the recommendations learn from these.

Normalization:

- comments are dropped; executable comments the persona runs are kept, normalized; optimizer hints are kept;
- literals and placeholders become `?`, and a sign before a number is folded into it;
- keywords and function names are upper case; columns lower case; table names are qualified with the logical database (`shop.orders`);
- `IN (?, ?, …)` becomes `IN (...)`, and `VALUES (…), (…)` becomes `VALUES (...)`;
- the text is cut at `workload.max_text_bytes` (4096).

The id hashes the normalized text with the database of the first table the statement names, so a statement that qualifies its tables (`shop.orders`) has one fingerprint whatever the session's default database is.

For each fingerprint SprigDB keeps hourly statistics (`workload.bucket_minutes`) for `workload.retention_days` (30): executions, errors, a latency histogram, rows sent and, for sampled executions, rows examined. Fingerprints whose p95 latency passes `workload.watch_p95_ms` are **watched**: SprigDB probes some of their executions (`workload.examined_sample_rate`) and keeps sealed parameter samples (`workload.sample_rate`, `workload.capture_samples`). A tenant keeps at most `workload.max_fingerprints_per_tenant` (10,000); the rest count as "other". See the [settings reference](../reference/settings.md#workload).

### Reading fingerprints in SQL

On the MySQL persona, `performance_schema.events_statements_summary_by_digest` holds one row per fingerprint of your tenant, with MySQL 8.4's columns:

| Column | Value |
|---|---|
| `DIGEST` | The fingerprint's id, 16 hex digits (MySQL's is 64) |
| `DIGEST_TEXT` | The normalized text |
| `COUNT_STAR`, `SUM_ERRORS`, `FIRST_SEEN`, `LAST_SEEN` | Counts and times |
| `SUM_TIMER_WAIT`, `MIN_`, `AVG_`, `MAX_TIMER_WAIT`, `QUANTILE_95`, `QUANTILE_99`, `QUANTILE_999` | Latency in picoseconds, measured by the gateway from sending the statement to the end of the result (so they include the network to MariaDB). Quantiles are the upper bounds of histogram buckets |
| `SUM_ROWS_SENT` | Rows returned |
| `SUM_ROWS_EXAMINED` | Only of the probed executions |
| `QUERY_SAMPLE_TEXT` | Always `NULL`: SprigDB keeps no plain statement text |
| Lock time, temporary tables, sorts, index use, memory, warnings | `0`: not counted per statement |

As in MySQL, the table holds at most 10,000 rows (the most recently seen fingerprints), and `DIGEST_TEXT` is cut at 1,024 bytes. The totals run from when this gateway first counted the fingerprint, or from your last `TRUNCATE` of the table. The `sys` views `statement_analysis` and `statements_with_errors_or_warnings` (and their `x$` forms) read the same rows.

```sql test
SELECT DIGEST, COUNT_STAR, DIGEST_TEXT
FROM performance_schema.events_statements_summary_by_digest
WHERE DIGEST_TEXT LIKE '%orders%'
ORDER BY SUM_TIMER_WAIT DESC
LIMIT 5;

SELECT query, exec_count, total_latency FROM sys.statement_analysis LIMIT 5;
```

```sql
TRUNCATE TABLE performance_schema.events_statements_summary_by_digest;
```

Fingerprints are also in Studio's workload views and the REST API; see [Workload](../performance/workload.md).

### Why SprigDB did something

| Command | Explains |
|---|---|
| `GET /v1/indexing/queries/{fingerprint}` | Why an index was or wasn't built for a query shape |
| `sprigctl explain decision` | A recorded decision |

See [sprigctl](../tools/sprigctl.md).

## Recommendations

Automatic indexing can act on its own or only recommend, depending on `auto_index.mode`; recommendations wait in the approvals inbox. Items waiting for a person are **recommendations**. In SQL you list them and decide. See [Approvals](../concepts/approvals.md).

### SHOW SPRIG RECOMMENDATIONS

```sql
SHOW SPRIG RECOMMENDATIONS [ALL] [FOR DATABASE db_name | FOR TABLE [db_name.]table_name]
```

Lists the tenant's open recommendations (with `ALL`, closed ones too) that you may see.

| Column | Meaning |
|---|---|
| `ID` | The tenant's number for the item, used in the statements below |
| `KIND` | `index.create`, `index.drop`, `vector.ann`, `shard.split`, `shard.merge`, `shard.move`, `advisor.design`, `advisor.rekey`, `advisor.reference`, `advisor.lookup`, `balancer.move`, `dc.move`, `standby.create`, `standby.drop`, `failover.cluster`, `failover.dc` or `graph.partition` |
| `LEVEL` | Where it sits: `table`, `database`, `tenant`, `dc` or `platform` |
| `STATE` | `open`, `approved`, `applying`, `applied`, `failed`, `ignored`, `snoozed`, `superseded` or `expired` |
| `TARGET` | What it changes |
| `SUMMARY` | What and why |
| `ACTION` | What approving does |
| `AGE_HOURS` | How long it has been open |
| `NOTIFIES` | Who is told about it |
| `AUTO_APPLY_AT` | When it applies on its own, if its mode has a timer |
| `FULL_ID` | The item's global id (`t<tenant>.<n>`), for `sprigctl recommendations` and the API |

```sql test
SHOW SPRIG RECOMMENDATIONS;
SHOW SPRIG RECOMMENDATIONS ALL FOR TABLE orders;
```

### SPRIG APPROVE RECOMMENDATION

```sql
SPRIG APPROVE RECOMMENDATION id [REASON 'text']
```

Approves an open item; the deciding loop applies it on its next cycle. **Privileges:** `ALTER` on the item's table or database (for index items, `INDEX` is enough), or `SPRIG_TENANT_ADMIN` for tenant-level items.

### SPRIG IGNORE RECOMMENDATION

```sql
SPRIG IGNORE RECOMMENDATION id [FOR n DAYS | FOREVER] [REASON 'text']
```

Says no. The advice is suppressed for `n` days, or with `FOREVER` for good; either way, an ignored item comes back early only when its score grows past `approvals.reraise_factor` (2) times the score it had when ignored.

### SPRIG SNOOZE RECOMMENDATION

```sql
SPRIG SNOOZE RECOMMENDATION id FOR n HOURS
```

Takes the item out of the inbox for `n` hours.

```sql
SPRIG APPROVE RECOMMENDATION 17 REASON 'checked the write cost';
SPRIG IGNORE RECOMMENDATION 18 FOR 30 DAYS REASON 'seasonal traffic';
SPRIG SNOOZE RECOMMENDATION 19 FOR 48 HOURS;
```

```sql test-error
-- no such item: 39972 ER_SPRIG_RECOMMENDATION_NOT_FOUND
SPRIG APPROVE RECOMMENDATION 999999999;
```

Each statement answers OK with one row affected. `sprigctl recommendations list | show | approve | ignore | snooze | reopen | comment` and Studio do the same, and more.

## Errors

| Code | Name | When |
|---|---|---|
| 1064 | (`42000`) | Syntax error |
| 1791 | (`HY000`) | A `FORMAT` name the port's server doesn't have |
| 39972 | `ER_SPRIG_RECOMMENDATION_NOT_FOUND` | No such recommendation, or one you may not see |
| 39973 | `ER_SPRIG_RECOMMENDATION_STATE` | The item's state doesn't allow the action, such as approving an applied item |
| 39974 | `ER_SPRIG_APPROVAL_DENIED` | You may not act at the item's level |
| 39975 | `ER_SPRIG_RECOMMENDATION_STALE` | Re-validation failed before applying; the item expired |
| 39976 | `ER_SPRIG_APPROVAL_WINDOW_INVALID` | An approval window that is empty, past or longer than 30 days |

## Related

- [Query plans](../performance/query-plans.md)
- [Workload](../performance/workload.md)
- [Automatic indexing](../performance/automatic-indexing.md)
- [Approvals](../concepts/approvals.md)
- [sprigctl](../tools/sprigctl.md)
