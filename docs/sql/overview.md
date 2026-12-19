---
title: SQL overview and MySQL compatibility
audience: [user, dba]
sidebar:
  order: 1
---

# SQL overview and MySQL compatibility

SprigDB speaks MySQL 8.4 on port 3306 and MariaDB on port 3307, and runs your SQL with its own planner on its own storage engine. Most applications, drivers, ORMs and tools work unchanged. This page says what works as on MySQL or MariaDB, what differs and why, and lists every statement SprigDB adds, with a link to its reference page.

## Two personas

| Port | Persona | Use it for |
|---|---|---|
| 3306 | MySQL 8.4 | MySQL drivers, ORMs and tools. SprigDB answers as MySQL 8.4 does |
| 3307 | MariaDB | MariaDB drivers and tools; MariaDB's own SQL and answers |

Both see the same data. Each port follows its server where MySQL and MariaDB differ:

- **Server identity.** `VERSION()`, `@@version` and `@@version_comment` name MySQL on 3306 and MariaDB on 3307, so ORMs pick the right dialect. See [System variables](information-schema.md#system-variables).
- **`sql_mode`.** MySQL 8.4's default and its modes, including `ONLY_FULL_GROUP_BY` with MySQL's rules for `GROUP BY` and `ORDER BY`.
- **Queries.** `WITH ROLLUP` with `ORDER BY` and `GROUPING()`, `LATERAL` derived tables, MySQL-only functions, `CAST(… AS JSON)`, MySQL-only executable comments, and `max_execution_time`.
- **DDL.** Functional key parts typed from the table's columns, MySQL's answers about long names and descending index parts, and `SHOW CREATE TABLE` in MySQL's spelling.
- **Metadata.** `information_schema` with MySQL 8.4's columns, `performance_schema` and `sys` for your tenant, and `EXPLAIN` with each server's columns, and `FORMAT=JSON`. See [information_schema and SHOW](information-schema.md) and [EXPLAIN and workload](explain-and-workload.md).
- **Errors.** MySQL's error numbers and wording where they differ from MariaDB's, such as a duplicate key naming `table.PRIMARY`.
- **`DECIMAL` scale.** On 3306 a scale above 30, in a column or a `CAST`, fails with MySQL's 1425; on 3307 the limit is MariaDB's 38, also in a `CAST`. A table created on 3307 with a scale of 31 to 38 still works from 3306.

The plans are SprigDB's own planner's: a cost-based planner with each table's statistics, which `ANALYZE TABLE` refreshes and the node refreshes by itself after 10% of a table's rows are updated or deleted, or once the table has doubled in size.

## What works unchanged

Within one tenant, these behave as on a single MySQL or MariaDB server:

- `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `REPLACE`, upserts, joins, subqueries, CTEs (including recursive ones), window functions, set operations and JSON functions;
- transactions, savepoints, `SELECT … FOR UPDATE`, `NOWAIT`, `SKIP LOCKED`, the four isolation levels, and InnoDB-style row, gap and next-key locks;
- prepared statements: the binary protocol's, and SQL-level `PREPARE`, `EXECUTE`, `EXECUTE IMMEDIATE` and `DEALLOCATE PREPARE` (see [SQL-level prepared statements](#sql-level-prepared-statements)); cursors, multi-statements, `LOAD DATA LOCAL INFILE` (when the client allows it and `sql.local_infile` is on), long data, bulk execute on 3307;
- `CREATE`, `ALTER`, `DROP` and `RENAME` of databases, tables, views, indexes, sequences, procedures, functions, triggers and events; `TRUNCATE`; temporary tables;
- users, roles and grants, with MySQL's statements (see [Tenants and accounts](tenants-and-accounts.md));
- `GET_LOCK()` and the other user-level locks, scoped to your tenant (`LOCK TABLES` on a table isn't: it fails with 39960; use a transaction);
- `FLUSH TABLES` and `FLUSH PRIVILEGES` (accepted; there is nothing to flush).

A statement the storage engine can't run yet fails with 39960 `ER_SPRIG_NOT_ON_ENGINE`; the message names what it can't run, and nothing ran (an open transaction stays open). That includes SQL the port's server takes that the engine doesn't run, such as `HELP`, `HANDLER`, `SIGNAL` or `SELECT ... INTO OUTFILE`. Text that isn't SQL gets the server's own syntax error, 1064 (SQLSTATE `42000`), quoting the text from where it stops: `near 'FROM nowhere' at line 1`, or `near ''` when the statement ends too soon. Each port judges by its own server: `a == 1` and `LEFT JOIN t` without `ON` are 1064 on both, `CAST(x AS INT)` on 3306, `CAST(x AS JSON)`, `TABLE t` and `x MEMBER OF (...)` on 3307; a call with an argument count its grammar refuses (`NOW(1, 2)`, `CURDATE(1)`, `DAY()`), a reserved word as an alias (`SELECT 1 AS select`, by each server's list) and a `?` outside a prepared statement are 1064 on both; and a call of a function neither server has (`SELECT nosuch()`) is 1305 `FUNCTION db.nosuch does not exist`, not 39960.

## What differs

### Names are yours

You name databases and tables as usual (`shop.orders`), and the storage engine keeps them under those names, inside your tenant's own range of keys. `DATABASE()` returns `shop`, `CURRENT_USER()` returns your own account, and you never see another tenant's names.

### Reserved names

| Name | Reserved for | Error when you create one |
|---|---|---|
| Objects starting with `__sprig_` | SprigDB's internal tables, views, routines and triggers | 39050 `ER_SPRIG_RESERVED_NAME` |
| Columns starting with `_sprig_` | SprigDB's internal columns | 39050 |
| Indexes starting with `sprig_auto_` | Automatic indexes | 39050 |
| Databases `t<digits>_…`, `information_schema`, `performance_schema`, `sys`, `mysql` | Physical and system schemas | 39050 |
| User variables starting with `@sprig_` | Session controls the gateway keeps | 39050 or 39051 |
| The `sprig.` routine prefix | SprigDB's calls, such as `sprig.mq_publish` | |

Internal objects are hidden from metadata and fail as missing (1146, 1054) if you name them. See [information_schema and SHOW](information-schema.md#what-is-hidden).

### Transactions

A transaction commits as one entry in the tenant's log: on one node at once, and on three or more nodes once a majority of the tenant's copies have it. A transaction that writes the data of several tenants (for example a parent and a child tenant) commits atomically across their units. If the outcome of a commit can't be known, because the leader stopped during it, the client gets 39441 `ER_SPRIG_COMMIT_OUTCOME_UNKNOWN` and the connection closes.

**Isolation.** Reads run at a consistent snapshot, with each port's isolation rules (`REPEATABLE READ` by default) and locking.

**Reads after writes.** Reads go to the node that leads the tenant's data unless the session asks for a copy, and a read on a copy is never older than the session's own writes; see [Read routing](../performance/read-routing.md).

### DDL

Schema changes go through SprigDB's catalog, so every gateway sees a new definition at the same moment:

- `ALTER TABLE` makes a new schema version of the table. Adding an index or a unique index and changes that copy the table are built online, with only a short hold at the end, and an unfinished build resumes after a restart. On a table split over shards each shard's leader builds its part, paced by `ddl.backfill_mb_per_second` (16) and `ddl.backfill_parallel` (4); a change that converts a column's values (`MODIFY` to a narrower type or another type family, `NULL` to `NOT NULL`) in a strict-mode session keeps the table open to writes the whole time. `information_schema.SPRIG_DDL_JOBS` shows the changes in flight, and an `ALTER` no longer waits for automatic statistics to finish.
- On a cluster, a change to a table's definition also waits for the statements and transactions on every other gateway that use the table's older definition, up to `ddl.definition_drain_ms` (2000; tenant, data centre or global) on each gateway. A transaction still open past that wait, which used the table and wrote anything, fails at `COMMIT` with 1412 (`Table definition has changed, please retry transaction`) and commits nothing. Run it again from the start. A read-only transaction commits as usual. `sprig_ddl_definition_drain_left_total` counts the statements and transactions a gateway stopped waiting for.
- DDL inside a transaction commits it first, as in MySQL.
- A DDL statement that names a table another DDL statement is still changing waits up to `catalog.ddl_wait_ms` (10000; tenant, data centre or global) for it, then fails with 39071 `ER_SPRIG_CATALOG_CONFLICT`, which is safe to retry.
- Views and stored programs get your own account as `DEFINER` unless you name another account, which needs `SET_ANY_DEFINER`; see [Definers](tenants-and-accounts.md#definers).
- A DDL statement of a shape the catalog can't handle fails with 39051.

### Partitioned tables

A statement that states a partitioning (`CREATE TABLE ... PARTITION BY` or `ALTER TABLE ... PARTITION BY`) gets the answer the port's server gives. The expression may use only arithmetic (`+`, `-`, `*`, `DIV`, `MOD`, `%` and unary minus), `ABS`, `CEILING`, `FLOOR`, `MOD` and the servers' date and time functions, on the row's own columns, and must give an integer. Otherwise the statement fails with the server's error:

- 1064 for a comparison or logical operator, a variable, or a function that can give another value for the same row (`RAND()`, `NOW()`, `UUID()`);
- 1564 for any other operator or function;
- 1486 for an expression that reads no column, or a date or time function of a column of another type;
- 1491 for a result that isn't an integer. The ports differ here, as their servers do: `HASH (id + x'01')` is taken on 3306, where MySQL reads `x'01'` as a number, and is 1491 on 3307, where MariaDB reads it as a string.

A table keeps the partitioning it was created with, and the rules above aren't applied to it again. Every other statement works on it from either port: `ALTER TABLE` without `PARTITION BY`, `RENAME TABLE`, `CREATE TABLE ... LIKE`, `SHOW CREATE TABLE`, `information_schema` and `REMOVE PARTITIONING`. So the `x'01'` table created on 3306 works from 3307 too, and only a statement on 3307 that states that partitioning again gets 1491. The same holds for a table created before 18 December 2026 with an expression these rules now refuse. One exception: an `ALTER TABLE` that changes the type of a column the expression reads has the expression's result type checked again, on the `ALTER`'s port. `MODIFY id DECIMAL(10,2)` on a table partitioned by `HASH (id + 1)` fails with 1491.

**Unsigned values above 9223372036854775807.** On a `BIGINT UNSIGNED` column, or an unsigned expression of one (`u - 1`, `u DIV 2`, `ABS(u)`, `MOD(u, 7)`, unary `+`), `RANGE` bounds and `LIST` values go up to 18446744073709551615, and each row goes to the partition the port's server puts it in. A negative bound or value on such an expression fails with 1563, and a value with no partition for it with 1526, as on the servers.

A table created before 19 December 2026 with an unsigned partitioning expression and no `MAXVALUE` partition may hold rows above 9223372036854775807: the older build placed them by their value wrapped to a negative number, where the servers answer 1526. Those rows stay where that build put them, and `SELECT`, `UPDATE` and `DELETE ... PARTITION (p)`, `DROP PARTITION`, `TRUNCATE PARTITION` and `information_schema.PARTITIONS` find them there. An `UPDATE` that leaves the partitioning value as it is keeps such a row in place; any other write of such a value fails with 1526. To place them by value, add a `MAXVALUE` partition (`ALTER TABLE ... REORGANIZE PARTITION <last> INTO (..., PARTITION pmax VALUES LESS THAN MAXVALUE)`), or delete them (`DELETE ... WHERE u > 9223372036854775807`).

Known differences: a function neither server has is 1564 here (the servers answer 1064), `DATE '...'` and `INTERVAL` literals in the expression are 1064, and `TO_SECONDS` fails with 39960. A `LIST` of unsigned values above 9223372036854775807 is taken and placed by value on both ports, as MariaDB does (MySQL refuses some such lists with 1495 and answers 1526 for a listed value). A `RANGE COLUMNS` bound above 9223372036854775807 on an unsigned column is served on both ports, where both servers take the table and then answer 1654 to every statement on it.

### Storage engines

Every table is stored in SprigDB's storage engine, and metadata shows it as `InnoDB`, the engine MySQL tools expect. A statement that asks for another engine is answered the way MySQL and MariaDB answer when that engine is turned off:

| Engine asked for | `compat.engine_substitution = innodb` (default) | `= reject` |
|---|---|---|
| `MyISAM`, `MEMORY` (`HEAP`), `Aria`, `CSV`, `ARCHIVE` | `CREATE TABLE` makes an InnoDB table. On 3306: warnings 3161 (`Storage engine MyISAM is disabled (Table creation is disallowed).`) and 1266 (`Using storage engine InnoDB for table 't'`), as MySQL 8.4 does. On 3307: note 1266, as MariaDB does with `enforce_storage_engine=InnoDB` | The statement fails: 3161 on 3306, 1290 on 3307 |
| `MRG_MYISAM`, `BLACKHOLE`, `FEDERATED`, `Columnstore`, `SPIDER`, `CONNECT`, `S3`, `SEQUENCE` and other engines that don't keep their rows in InnoDB | Always fails: 3161 on 3306, 1286 on 3307 | The same |
| `InnoDB`, or a name neither server knows | Answered as the servers answer (1286 for an unknown engine) | The same |

On 3306:

```sql test
CREATE TABLE legacy_log (id INT PRIMARY KEY, line TEXT) ENGINE=MyISAM;
SHOW WARNINGS;
```

```text output
Level	Code	Message
Warning	3161	Storage engine MyISAM is disabled (Table creation is disallowed).
Warning	1266	Using storage engine InnoDB for table 'legacy_log'
```

- `ALTER TABLE ... ENGINE=MyISAM` on 3306 leaves the table as it is, with MySQL's warning 1286 (`Unknown storage engine 'MyISAM'`); on 3307 it becomes `ENGINE=InnoDB` with note 1266.
- A `CREATE TABLE` without `ENGINE` uses the session's `default_storage_engine`, with the same rules.
- A partition's engine becomes InnoDB without a warning of its own.
- `SHOW CREATE TABLE` and the catalog's DDL history show `ENGINE=InnoDB`.

The session's `sql_mode` doesn't change this: substitution happens even with `NO_ENGINE_SUBSTITUTION`, which MySQL's default `sql_mode` includes. Set `compat.engine_substitution` (tenant or global) to `reject` when an application must not silently get InnoDB.

### SQL-level prepared statements

`PREPARE`, `EXECUTE`, `EXECUTE IMMEDIATE` and `DEALLOCATE PREPARE` (or `DROP PREPARE`) work on every tenant. The gateway holds the statements itself:

```sql test
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, total DECIMAL(10,2));
CREATE TABLE order_items (order_id INT, sku VARCHAR(20));
INSERT INTO orders VALUES (1, 42, 10.00), (2, 43, 20.50);
INSERT INTO order_items VALUES (1001, 'A-1'), (1001, 'B-7');

PREPARE orders_of FROM 'SELECT id, total FROM orders WHERE customer_id = ?';
SET @c = 42;
EXECUTE orders_of USING @c;
EXECUTE orders_of USING 43;
DEALLOCATE PREPARE orders_of;

EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM order_items WHERE order_id = ?' USING 1001;
```

```text output
id	total
1	10.00
id	total
2	20.50
COUNT(*)
2
```

How the gateway runs them:

- **`PREPARE name FROM source`.** The source is a string literal, a user variable or any expression that gives the statement's text. The text is checked as a binary-protocol prepare would check it: names, privileges and the tables' metadata. So a mistake fails at `PREPARE`, as in MariaDB, and nothing is kept. Preparing a name that is in use first drops the old statement, even when the new one fails. Names aren't case-sensitive. Names bind in the database that is current at `PREPARE`, as in MariaDB, even if you `USE` another one before `EXECUTE`.
- **`EXECUTE name [USING value, ...]`.** Each value can be a literal, a user variable or an expression. The gateway writes the values into the text and runs it as your own statement: it is planned again at each execution, so a schema change never leaves it stale. Privileges are checked again at each execution. The wrong number of values fails with 1210 (`Incorrect arguments to EXECUTE`).
- **`EXECUTE IMMEDIATE source [USING value, ...]`.** Prepares and runs the text once, with the same checks.
- **`DEALLOCATE PREPARE name`.** Forgets the statement.
- A name the session doesn't hold fails with 1243 (`Unknown prepared statement handler (name) given to EXECUTE`, or `... to DEALLOCATE PREPARE`).

Text that names a table with row-level security is refused in `PREPARE` and `EXECUTE`, as on every tenant; see [Row-level security](row-level-security.md).

When the gateway holds the statements, two results differ from MariaDB's: a select-list expression with a parameter is named after its value (`5+1`, not `?+1`; a bare `?` is still named `?`), and a parameter's result column has the type of the literal it became.

### Accounts

Accounts belong to your tenant and are named without the tenant prefix inside SQL; you log in as `tenant.user`. Server-wide privileges (`SUPER`, `FILE`, replication) are dropped with a warning, and server-wide `SHOW` statements (`SHOW BINARY LOGS`, replica status, `SHOW ENGINE` other than `SHOW ENGINE INNODB STATUS`, which shows your tenant's last deadlocks) fail with 1227. See [Tenants and accounts](tenants-and-accounts.md).

### SET GLOBAL sets the tenant's defaults

On one MySQL or MariaDB server, `SET GLOBAL` changes the server for everyone. A SprigDB node serves many tenants, so `SET GLOBAL` never changes the node. Instead, a user with `SYSTEM_VARIABLES_ADMIN` can set the tenant's defaults for five variables:

| Variable | Tenant setting | Values |
|---|---|---|
| `sql_mode` | `compat.global.sql_mode` | Modes of the port's persona, checked as `SET` checks them |
| `time_zone` | `compat.global.time_zone` | A time zone the server accepts, such as `'+01:00'` |
| `transaction_isolation` | `compat.global.transaction_isolation` | `READ-UNCOMMITTED`, `READ-COMMITTED`, `REPEATABLE-READ` or `SERIALIZABLE`, or `SET GLOBAL TRANSACTION ISOLATION LEVEL ...` |
| `max_execution_time` | `compat.global.max_execution_time` | Milliseconds, 0 to 4294967295. 3306 only: on 3307 it fails with 1193, as MariaDB has no such variable |
| `wait_timeout` | `compat.global.wait_timeout` | Seconds, 1 to 31536000 |

```sql test
SET GLOBAL time_zone = '+01:00';
SET GLOBAL sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION';
SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET @@global.wait_timeout = 600;
SELECT @@global.time_zone;         -- the tenant's default, or the server's
-- remove the tenant's defaults, so new sessions get the server's again
SET GLOBAL time_zone = DEFAULT, sql_mode = DEFAULT,
    transaction_isolation = DEFAULT, wait_timeout = DEFAULT;
```

```text output
@@global.time_zone
+01:00
```

As on MySQL, a global value changes the sessions that start afterwards, not the session that set it or other open sessions. New SQL sessions of the tenant on every gateway, on 3306, on 3307 and over HTTP, start with the defaults before their first statement; a session that runs `COM_RESET_CONNECTION` gets them again. A default the other port can't take, such as a MariaDB-only `sql_mode` name in a 3306 session, is left out of that session and logged by the gateway. `@@global.<variable>` reads the tenant's value. `SET PERSIST` and `SET PERSIST_ONLY` do the same as `SET GLOBAL`, since the defaults are stored in the tenant's catalog anyway. `DEFAULT` removes the tenant's value, so new sessions get the server's again.

The rules:

- Without `SYSTEM_VARIABLES_ADMIN`, `SET GLOBAL`, `SET PERSIST` and `@@global.` assignments fail with 1227 (`you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s)`).
- Any other variable fails with 1227 even with the privilege, because it would change the node for every tenant on it. The message lists the five variables a tenant can set.
- A value is checked before anything is stored: an unknown time zone fails with 1298, an unknown `sql_mode` or isolation level with 1231, a number out of range with 1231, and text for a number with 1232. An expression, such as `CONCAT('+0', '4:00')`, is evaluated first. If one assignment of a statement fails, none is stored.
- Session assignments in the same statement (`SET GLOBAL time_zone = '+01:00', SESSION wait_timeout = 30`) still apply to your own session.
- The defaults are the tenant's settings, so `SHOW SPRIG SETTINGS LIKE 'compat.global.%'` shows them, and every change is recorded with its user and the reason `SET GLOBAL`. They don't apply to other tenants.

## Statements SprigDB adds

| Statement | Purpose | Reference |
|---|---|---|
| **Settings** | | |
| `ALTER TABLE … SPRIG SET \| RESET (…)` | Table settings | [Settings](settings.md#alter-table--sprig-set) |
| `ALTER DATABASE … SPRIG SET \| RESET (…)` | Database settings | [Settings](settings.md#alter-database--sprig-set) |
| `ALTER TENANT [name] SPRIG SET \| RESET (…)`, `SPRIG SET`, `SPRIG RESET` | Tenant and descendant settings | [Settings](settings.md#alter-tenant--sprig-set) |
| `ALTER … SPRIG SET \| RESET BOUNDS (…)` | Bounds and locks | [Settings](settings.md#bounds) |
| `SHOW SPRIG SETTINGS` | Effective settings and their sources | [Settings](settings.md#show-sprig-settings) |
| **Accounts** | | |
| `GRANT \| REVOKE SPRIG_TENANT_ADMIN, SPRIG_SETTINGS_ADMIN, SPRIG_SINK_ADMIN, SPRIG_FAN_IN, BYPASS RLS, WATCH` | SprigDB's privileges | [Tenants and accounts](tenants-and-accounts.md#sprigdb-privileges) |
| `GRANT \| REVOKE … ON GRAPH g NODES \| RELATIONSHIPS …` | Graph privileges | [Tenants and accounts](tenants-and-accounts.md#graph-privileges) |
| `GRANT \| REVOKE USAGE ON [PLATFORM] CONNECTION` | Use of a sink connection | [Streams, queues and sinks](streams-queues-sinks.md#grant-and-revoke-usage-on-connection) |
| **Row-level security** | | |
| `CREATE \| ALTER \| DROP POLICY` | Row policies | [Row-level security](row-level-security.md#create-policy) |
| `ALTER TABLE … ENABLE \| DISABLE \| FORCE \| NO FORCE ROW LEVEL SECURITY`, `… SPRIG ROW LEVEL SECURITY ON \| OFF` | Switch row-level security | [Row-level security](row-level-security.md#enable-disable-and-force-row-level-security) |
| `SHOW POLICIES`, `SHOW CREATE POLICY` | List policies | [Row-level security](row-level-security.md#show-policies) |
| **Search and vectors** | | |
| `CREATE \| ALTER \| DROP SEARCH INDEX` | Full-text search indexes | [Search and vectors](search-and-vectors.md#create-search-index) |
| `CREATE \| DROP SEARCH ANALYZER` | Custom analyzers | [Search and vectors](search-and-vectors.md#create-and-drop-search-analyzer) |
| `SHOW SEARCH INDEXES` | List search indexes | [Search and vectors](search-and-vectors.md#show-search-indexes) |
| `MATCH … AGAINST` on search indexes, `sprig_search()` | Full-text queries | [Search and vectors](search-and-vectors.md#full-text-queries) |
| `… VECTOR(n) GENERATED BY EMBEDDING(…) USING MODEL '…'` in `CREATE TABLE` and `ALTER TABLE` | Embedded columns, filled by SprigDB | [Search and vectors](search-and-vectors.md#embedded-columns) |
| **Logic** | | |
| `CREATE [OR REPLACE] FUNCTION \| PROCEDURE … LANGUAGE kirun \| javascript \| lua` | Code in SprigDB's runtimes | [Logic](logic.md#create-function-and-create-procedure) |
| `CREATE VALIDATION` | Row checks before writes | [Logic](logic.md#create-validation) |
| `CREATE TRIGGER … AFTER COMMIT ON` | Code after commit | [Logic](logic.md#create-trigger--after-commit) |
| `CREATE TRIGGER … ON STREAM \| ON QUEUE` | Code per record or message | [Logic](logic.md#create-trigger--on-stream-and-on-queue) |
| `CREATE SCHEDULE` | Cron schedules | [Logic](logic.md#create-schedule) |
| `ALTER TABLE … ADD c type AS (f(…))` | Computed columns from logic functions | [Logic](logic.md#computed-columns) |
| `TEST FUNCTION \| PROCEDURE \| TRIGGER \| VALIDATION` | Sandboxed test runs | [Logic](logic.md#test) |
| `ALTER FUNCTION \| PROCEDURE \| TRIGGER … ROLLOUT TO \| PROMOTE \| ABORT` | Staged rollouts | [Logic](logic.md#staged-rollouts) |
| `ALTER FUNCTION \| PROCEDURE … ROLLBACK [TO VERSION n]` | Earlier versions | [Logic](logic.md#alter--rollback) |
| `DROP FUNCTION \| PROCEDURE \| VALIDATION \| TRIGGER \| SCHEDULE … [CASCADE]` | Remove code | [Logic](logic.md#drop) |
| `SHOW DEPENDENTS OF FUNCTION \| PROCEDURE` | What a drop would affect | [Logic](logic.md#show-dependents) |
| **Streams, queues and sinks** | | |
| `CREATE \| ALTER \| DROP STREAM`, `SHOW STREAMS` | Event streams | [Streams, queues and sinks](streams-queues-sinks.md#streams) |
| `INSERT INTO stream`, `SELECT … FROM stream` | Publish and read | [Streams, queues and sinks](streams-queues-sinks.md#publishing-with-insert) |
| `CALL sprig.commit_offset(…)` | Commit a consumer offset in your transaction | [Streams, queues and sinks](streams-queues-sinks.md#consumer-groups-and-offsets) |
| `CALL sprig.mq_publish \| mq_get \| mq_ack \| mq_nack \| mq_info \| mq_browse \| mq_purge \| mq_republish \| mq_release` | Queues | [Streams, queues and sinks](streams-queues-sinks.md#queues-and-exchanges) |
| `CREATE \| ALTER \| DROP CONNECTION`, `SHOW CONNECTIONS`, `SHOW CREATE CONNECTION`, `SHOW PLATFORM CONNECTIONS`, `TEST [CREATE] CONNECTION` | Sink destinations | [Streams, queues and sinks](streams-queues-sinks.md#connections) |
| `CREATE \| ALTER \| DROP SINK`, `ALTER SINK … PAUSE \| RESUME`, `SHOW SINKS`, `SHOW CREATE SINK`, `SHOW SINK STATUS`, `TEST [CREATE] SINK` | Sinks | [Streams, queues and sinks](streams-queues-sinks.md#sinks) |
| `… FOR EACH TENANT`, `INSERT … FOR TENANT \| FOR ALL TENANTS \| IN TENANT`, `CREATE EXCHANGE \| QUEUE … FOR EACH TENANT`, `BIND \| UNBIND`, `ALTER INHERITED …`, `SHOW INHERITED …` | Messaging objects for every member tenant | [Streams, queues and sinks](streams-queues-sinks.md#for-each-tenant) |
| **Inheritance** | | |
| `CREATE \| DROP SPACE`, `ALTER SPACE … SET HOME`, `USE SPACE`, `SHOW SPACES` | Spaces | [Inheritance](inheritance.md#spaces-and-layers) |
| `ALTER TABLE … SPRIG INHERITABLE KEY (…)`, `… DROP SPRIG INHERITABLE`, `SHOW INHERITABLE TABLES`, `SHOW INHERITABLE LAYERS` | Inheritable tables | [Inheritance](inheritance.md#alter-table--sprig-inheritable) |
| `CREATE \| ALTER \| DROP SHARE`, `SHOW SHARES`, `SHOW CREATE SHARE` | Shares | [Inheritance](inheritance.md#create-share) |
| `SPRIG RESET`, `SPRIG CHECK IDS`, `SPRIG CHECK REFERENCES`, `SPRIG_ORIGIN()` | Overrides and checks | [Inheritance](inheritance.md#sprig-reset) |
| `CREATE TABLE … INHERITS (…)`, `ONLY`, `@sprig_inheritance`, `ADD \| DROP DISCRIMINATOR` | Typed tables | [Inheritance](inheritance.md#typed-tables) |
| `ALTER TABLE … ADD \| DROP HIERARCHY`, `SPRIG_SUBTREE()` and the other hierarchy functions | Record hierarchies | [Inheritance](inheritance.md#record-hierarchies) |
| **Graphs** | | |
| `CREATE \| DROP GRAPH`, `CREATE [OR REPLACE] PROPERTY GRAPH`, `GRAPH_TABLE (…)` | Graphs in SQL | [Graphs in SQL](#graphs-in-sql) below |
| **Metadata, plans and workload** | | |
| `SET @sprig_show_auto_indexes`, `SET @sprig_show_internal` | Show hidden indexes and objects | [information_schema and SHOW](information-schema.md#what-is-hidden) |
| `information_schema.SPRIG_SETTINGS`, `information_schema.SPRIG_ROW_POLICIES` | SprigDB's views | [information_schema and SHOW](information-schema.md#sprigdbs-information_schema-views) |
| `SHOW SPRIG RECOMMENDATIONS`, `SPRIG APPROVE \| IGNORE \| SNOOZE RECOMMENDATION` | Decide on recommendations | [EXPLAIN and workload](explain-and-workload.md#recommendations) |
| **AI assistants** | | |
| `ASK 'question' [IN DATABASE db] [ROLE data \| dba]` | A proposed query and its explanation, never run | [AI assistants](../tools/assistants.md#ask-in-sql) |

## Graphs in SQL

Graphs are queried with Cypher over Bolt, or with GQL over HTTP; see [Graphs](../data-models/graphs.md). In SQL you can create and drop them, map existing tables as a graph, and query a graph inside a `SELECT`.

### CREATE GRAPH and DROP GRAPH

```sql
CREATE GRAPH [IF NOT EXISTS] [db_name.]graph_name
DROP GRAPH [IF EXISTS] [db_name.]graph_name
```

`CREATE GRAPH` makes a native graph, whose nodes and relationships SprigDB stores. **Privileges:** `CREATE` on the database to create; `DROP` on the graph or its database to drop. `ALTER GRAPH` isn't supported (39901).

```sql test
CREATE GRAPH IF NOT EXISTS social;
DROP GRAPH social;
```

### CREATE PROPERTY GRAPH

```sql
CREATE [OR REPLACE] PROPERTY GRAPH [IF NOT EXISTS] [db_name.]graph_name
    VERTEX TABLES (
        table_name [AS alias] KEY (column)
            [LABEL label]
            [PROPERTIES (expression [AS name], ...) | PROPERTIES ARE ALL COLUMNS | NO PROPERTIES]
        [, ...]
    )
    [EDGE TABLES (
        table_name [AS alias] KEY (column)
            SOURCE KEY (column) REFERENCES vertex (column)
            DESTINATION KEY (column) REFERENCES vertex (column)
            [LABEL label]
            [PROPERTIES (...) | PROPERTIES ARE ALL COLUMNS | NO PROPERTIES]
        [, ...]
    )]
```

A **mapped graph**: SQL/PGQ's way to read existing tables as a graph, without copying. Each vertex and edge table needs one integer key (below 2^48); labels default to the table name and are unique in the graph. The tables must be unsharded (39908). A mapped graph is read-only: writes through it fail with 39904. **Privileges:** `CREATE` on the database and `SELECT` on every table it maps.

```sql test
CREATE TABLE people (id BIGINT PRIMARY KEY, name VARCHAR(100));
CREATE TABLE follows (id BIGINT PRIMARY KEY, src BIGINT NOT NULL, dst BIGINT NOT NULL);
INSERT INTO people VALUES (1, 'Ada'), (2, 'Lin'), (3, 'Sam');
INSERT INTO follows VALUES (10, 1, 2), (11, 2, 3);

CREATE PROPERTY GRAPH net
  VERTEX TABLES (people KEY (id) LABEL Person PROPERTIES ARE ALL COLUMNS)
  EDGE TABLES (follows KEY (id)
               SOURCE KEY (src) REFERENCES people (id)
               DESTINATION KEY (dst) REFERENCES people (id)
               LABEL FOLLOWS NO PROPERTIES);
```

### GRAPH_TABLE

```sql
SELECT ... FROM GRAPH_TABLE (graph_name
    MATCH pattern
    [WHERE condition]
    COLUMNS (expression AS name [, ...])
) [AS alias] ...
```

Runs a graph pattern and returns its matches as a table you can join, filter and aggregate. SprigDB runs the graph read first, with the conditions it can push into the pattern, and the rest of the statement reads the matches as a derived table, which `EXPLAIN` shows as `<derivedN>`. Privileges on the graph's labels and relationship types apply.

```sql test
SELECT g.follower, g.followed
FROM GRAPH_TABLE (net
  MATCH (a:Person)-[:FOLLOWS]->(b:Person)
  COLUMNS (a.name AS follower, b.name AS followed)
) AS g
ORDER BY g.follower;
```

```text output
follower	followed
Ada	Lin
Lin	Sam
```

Graph errors are 39900 to 39909: `ER_SPRIG_GRAPH_SYNTAX`, `…_UNSUPPORTED`, `…_NOT_FOUND`, `…_BUDGET_EXCEEDED`, `…_READ_ONLY_SOURCE`, `…_ID_NOT_ROUTABLE`, `…_NODE_HAS_RELATIONSHIPS`, `…_DETACH_TOO_LARGE`, `…_DEFINITION_INVALID` and `…_PROPERTY_TYPE`. See the [error reference](../reference/errors.md).

## Not supported in SQL

- Creating, dropping, listing or switching tenants (`CREATE TENANT`, `SHOW TENANTS`, `USE TENANT`): use [sprigctl](../tools/sprigctl.md), the Admin API or Studio.
- Declaring shard keys or table groups in `CREATE TABLE`, and `SHOW SHARDS`: an operator splits a table with `sprigctl shard split`. See [Shards and table groups](../concepts/shards-and-table-groups.md).
- `LOCK TABLES` on tables (39960): use a transaction.
- `RENAME USER`, `GRANT PROXY`, password hashes in `IDENTIFIED BY PASSWORD`, resource limits on accounts (1235).
- `CREATE TYPE` (39710).
- Cluster, data-centre and global settings in SQL: `sprigctl settings`.

## Related

- [How SprigDB works](../concepts/overview.md)
- [MySQL and MariaDB clients](../connect/mysql-and-mariadb.md)
- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Tenants and databases](../concepts/tenants-and-databases.md)
- [Error codes](../reference/errors.md)
