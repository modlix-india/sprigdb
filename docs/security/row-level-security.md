---
title: Row-level security
audience: [dba]
sidebar:
  order: 4
---

# Row-level security

Row-level security limits which rows of a table each user can read and write. You attach policies to a table; the gateway adds them to every statement that touches the table, and the storage engine checks them again on every write. Use it when users of one tenant share tables but must see only their own rows: each customer's orders, each region's accounts, each sub-tenant's data.

This page explains how policies work and gives recipes. For the full statement grammar, see [Row-level security in SQL](../sql/row-level-security.md).

## How it works

A table is **protected** once row-level security is enabled on it. Then, for every user it binds:

- a read sees only rows that pass the `USING` expressions of the policies that apply;
- an `UPDATE` or `DELETE` can only touch rows that pass;
- an `INSERT`, or the new version of an updated row, must pass the `WITH CHECK` expressions (or `USING` where a policy has no `WITH CHECK`), else the statement fails with `ER_SPRIG_RLS_CHECK_FAILED` (39363).

Policies combine as in PostgreSQL:

```text
visible = (any permissive policy passes) AND (every restrictive policy passes)
```

With no permissive policy for a command, nothing is visible. A `NULL` result fails, as in PostgreSQL.

### Who a policy binds

A protected table binds a session unless:

- the user holds `BYPASS RLS` on the table, its database or `*.*`; or
- the user holds `ALTER` on the table (a **manager**, like PostgreSQL's table owner), and the table isn't `FORCE`d.

`FORCE ROW LEVEL SECURITY` binds managers too. A policy applies to the users and roles it names in `TO`, or to everyone (`PUBLIC`) when it names none. Roles count only while active in the session.

### Enforced twice

1. **In the gateway.** Every reference to a protected table in a `SELECT`, `WITH`, `UPDATE`, `DELETE`, `INSERT ... SELECT`, `SET` or `DO` gets the policies' predicate, before any join, so the statement can't see past it. The predicate is placed first and your own condition stays in parentheses, so nothing in your statement can change what it means. A statement that reads a protected table the rewrite didn't cover is refused.
2. **In the storage engine.** Every write to a protected table checks the policies' `WITH CHECK` on the new row version, and fails with 39363 `ER_SPRIG_RLS_CHECK_FAILED` when it fails them. The session's policies come with the statement; clients can never set the policy context themselves (a statement naming `@sprig_rls` fails with 39050). MongoDB collections apply their policies in the document store the same way.

## A first policy

This example keeps a `FORCE`d table to rows of one region, so it binds even an administrator:

```sql test
CREATE TABLE orders (
  id BIGINT PRIMARY KEY,
  customer_id BIGINT NOT NULL,
  region VARCHAR(10) NOT NULL,
  total DECIMAL(10,2) NOT NULL
);
INSERT INTO orders VALUES (1, 42, 'eu', 25.00), (2, 43, 'us', 40.00), (3, 44, 'eu', 12.50);

CREATE POLICY eu_only ON orders FOR ALL TO PUBLIC USING (region = 'eu');
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE orders FORCE ROW LEVEL SECURITY;

SELECT id, region FROM orders ORDER BY id;
```

```text output
id	region
1	eu
3	eu
```

A row outside the policy can't be written:

```sql test-error
INSERT INTO orders VALUES (4, 45, 'us', 9.99);
```

List the table's policies:

```sql test
SHOW POLICIES ON orders;
```

Release managers again, and the administrator sees every row:

```sql test
ALTER TABLE orders NO FORCE ROW LEVEL SECURITY;
SELECT COUNT(*) FROM orders;
```

```text output
COUNT(*)
3
```

The statements:

| Statement | Does |
|---|---|
| `CREATE POLICY name ON t [AS PERMISSIVE \| RESTRICTIVE] [FOR cmd, ...] [TO grantee, ...] [USING (expr)] [WITH CHECK (expr)]` | Adds a policy; `cmd` is `ALL`, `SELECT`, `INSERT`, `UPDATE` or `DELETE`; `grantee` is `PUBLIC`, `CURRENT_USER`, a user or a role |
| `ALTER POLICY name ON t [TO ...] [USING (...)] [WITH CHECK (...)]`, `ALTER POLICY name ON t RENAME TO new` | Changes a policy |
| `DROP POLICY [IF EXISTS] name ON t` | Removes one |
| `ALTER TABLE t ENABLE \| DISABLE ROW LEVEL SECURITY` | Turns protection on or off (`SPRIG ROW LEVEL SECURITY ON \| OFF` is the same) |
| `ALTER TABLE t FORCE \| NO FORCE ROW LEVEL SECURITY` | Binds managers too, or not |
| `SHOW POLICIES [FROM db \| ON t]`, `SHOW CREATE POLICY name ON t` | Lists policies |

Policy statements need `ALTER` on the table. A policy change takes effect for every session on every gateway from its next statement, like a `REVOKE`.

## What a policy may use

A policy expression is one SQL expression over the table's columns. It may use:

- deterministic built-in functions (`COALESCE`, `LOWER`, `JSON_VALUE`, and the like);
- subqueries over other tables of the tenant (refer to the protected table's own columns inside them as `table.column`);
- the session functions below.

It may not use placeholders (`?`), user or system variables, stored functions, non-deterministic functions (`NOW()`, `RAND()`, `UUID()`, `USER()`, `CURRENT_TIMESTAMP`, `CURRENT_ROLE`), `INTO` or `FOR UPDATE`, SprigDB's internal names, or system schemas. An invalid policy fails with `ER_SPRIG_RLS_POLICY_INVALID` (39364). Policies whose subqueries read each other's tables in a cycle fail with `ER_SPRIG_RLS_POLICY_CYCLE` (39365).

### Session functions

| Function | Value |
|---|---|
| `CURRENT_USER` | The account, as `'user@host'` |
| `SPRIG_USER_ID()` | The user's numeric id |
| `SPRIG_TENANT_ID()` | The session's tenant id |
| `SPRIG_HOME_TENANT_ID()` | The user's home tenant id |
| `SPRIG_TENANT_IN_SUBTREE(expr)` | True when `expr` is the session's tenant or one of its descendants |
| `SPRIG_TENANT_MANAGED(expr)` | True when `expr` is a tenant the user administers |
| `SPRIG_USER_ATTR('key')` | An attribute stored on the user account (`CREATE USER ... ATTRIBUTE '{json}'`) |
| `SPRIG_CLAIM('key')` | A claim of the token the session logged in with: an identity provider's token (any of its claims, on MySQL, MariaDB, Redis, MongoDB, REST and gRPC), or SprigDB's own session token (REST, gRPC, Studio: `sub`, `ten`, `amr`, ...); `NULL` without one |
| `SPRIG_SESSION_SPACE()` | The session's space, for [data inheritance](../data-models/inheritance.md) |

The values are bound into the statement as literals by the gateway, so they cost nothing at run time. `SPRIG_TENANT_IN_SUBTREE` and `SPRIG_TENANT_MANAGED` become `IN` lists of tenant ids up to `rls.inline_subtree_max` (1000) tenants; above that, the statement is refused with 39366: raise `rls.inline_subtree_max` (up to 100,000).

## Recipes

### Each user sees their own rows

```sql
CREATE POLICY own_rows ON shop.notes FOR ALL TO PUBLIC
  USING (owner = CURRENT_USER);
ALTER TABLE shop.notes ENABLE ROW LEVEL SECURITY;
```

`owner` holds values such as `'app@%'`, written by your application; the policy's check makes sure nobody writes a row as someone else. Don't fill it with a column default of `CURRENT_USER()`: a default is evaluated inside MariaDB, which sees SprigDB's backend account rather than your login.

Or key rows by user id: `USING (user_id = SPRIG_USER_ID())`.

### A role sees a subset

Give the `support` role read access to open tickets only, while other users see everything:

```sql
CREATE POLICY everyone ON shop.tickets FOR SELECT TO PUBLIC USING (TRUE);
CREATE POLICY support_open ON shop.tickets AS RESTRICTIVE FOR SELECT TO 'support'
  USING (status = 'open');
ALTER TABLE shop.tickets ENABLE ROW LEVEL SECURITY;
```

The restrictive policy narrows what the permissive one allows, for sessions with `support` active.

### By a column value

Limit a sales team to its region, read from a mapping table:

```sql
CREATE POLICY by_region ON shop.accounts FOR ALL TO 'sales'
  USING (region IN (SELECT r.region FROM shop.rep_regions r WHERE r.rep = CURRENT_USER));
```

### Writes may only create your own rows

Let anyone read published posts, but write only their own:

```sql
CREATE POLICY read_published ON shop.posts FOR SELECT USING (published = 1 OR author = CURRENT_USER);
CREATE POLICY write_own ON shop.posts FOR INSERT WITH CHECK (author = CURRENT_USER);
CREATE POLICY change_own ON shop.posts FOR UPDATE USING (author = CURRENT_USER) WITH CHECK (author = CURRENT_USER);
CREATE POLICY delete_own ON shop.posts FOR DELETE USING (author = CURRENT_USER);
ALTER TABLE shop.posts ENABLE ROW LEVEL SECURITY;
```

### Per tenant, in shared tables

A platform tenant keeps rows for many customer tenants in one table, with a `tenant_id` column. Each user sees their own tenant's and its descendants' rows, and administrators see every tenant they manage:

```sql
CREATE POLICY tenant_rows ON shop.invoices FOR ALL
  USING (SPRIG_TENANT_IN_SUBTREE(tenant_id) OR SPRIG_TENANT_MANAGED(tenant_id));
ALTER TABLE shop.invoices ENABLE ROW LEVEL SECURITY;
```

## Across protocols

Policies are table policies, so they apply wherever the table's rows go:

| Path | How policies apply |
|---|---|
| MySQL and MariaDB listeners, REST `sql:query` and `sql:execute`, Studio | The gateway's rewrite, then the engine's write checks |
| MongoDB drivers | Collections are tables: reads and writes go through the same rewrite and checks. MongoDB commands create policies in filter form (below) |
| Change streams, Kafka change topics, stream triggers, sinks | Each change record is filtered by the reader's `SELECT` policies, over its before and after images: an update whose row becomes visible arrives as an insert, one that becomes hidden as a delete |
| Redis commands on the storage engine | Policies go on `redis.db<n>`, the key table of Redis database `n`; each command of a user they bind is checked per key. See [Redis databases](#redis-databases) below |
| Redis keyspace notifications | Filtered the same way, per key |
| Redis hashes, sets, lists and sorted sets | Their elements follow the policies of the key-value table, so a user sees only the elements of keys they may read |
| Key-value API namespaces on the storage engine (REST and gRPC `Get`, `Put`, `Delete`, `Scan`, `Exec`) | Policies go on the namespace's key table `db.<ns>`; each call checks its keys against the caller's policies (through the key filter when they compile, else the caller's SQL session; see [Redis databases](#redis-databases)), so hidden keys read as absent and writes outside the policies answer 39363; scripts and commands whose keys can't be told answer 39366; the element relations (`<ns>__hash` and the rest) follow the key table, and a policy on one answers 39364. See [Key-value](../data-models/key-value.md#api-namespaces-on-the-storage-engine) |
| `LOAD DATA` into a protected table | The engine's write checks |

Change records carry some columns in another form than the table, and the filter reads them back as the table types them: binary strings (such as a key-value table's key) as their bytes, `TIMESTAMP` values in the reader's time zone, and `ENUM` and `SET` values as their members' text when the policy compares them with string literals. A policy that uses an `ENUM` or `SET` column any other way, or reads a bit, spatial or vector column, hides every change record of the table from the users it binds; the table itself is filtered as usual.

### Redis databases

On the storage engine, Redis database `n` takes policies as the table `redis.db<n>`: its rows are the keys (`k`, `type`, `v`, `expires_at`), in the SQL database named by `redis.logical_database` (`redis`). That database must exist (`CREATE DATABASE redis`), as for reading Redis keys from SQL.

```sql
CREATE POLICY own_keys ON redis.db0 FOR ALL TO PUBLIC
  USING (k LIKE CONCAT('user:', SPRIG_USER_ID(), ':%'))
  WITH CHECK (k LIKE CONCAT('user:', SPRIG_USER_ID(), ':%'));
ALTER TABLE redis.db0 ENABLE ROW LEVEL SECURITY;
```

- **The first statement makes the table.** The first `GRANT` or policy statement that names `redis.db<n>` (`CREATE`, `ALTER`, `DROP` or `SHOW POLICY`, `ALTER TABLE ... ROW LEVEL SECURITY`) gives it catalog objects: `db<n>` and its element tables `db<n>__hash`, `__list`, `__set` and `__zset`. From then on, `CREATE TABLE` of one of these names answers 1050, and `DROP TABLE`, other `ALTER TABLE` changes or `TRUNCATE` of one answer 1347. Your Redis keys need no upgrade step.
- **One set of policies.** The policies on `db<n>` bind the user's Redis commands on database `n`, the SQL tables and keyspace notifications. The element tables follow `db<n>`'s policies; a policy on one of them answers 39364.
- **Who is exempt.** As for tables, the owner (a user with `ALTER` on `db<n>`) and `BYPASS RLS` users are exempt unless the security is `FORCE`d. A user no policy binds, and every tenant without such policies, runs Redis commands exactly as before.
- **`DROP DATABASE redis`** drops the objects and their policies, but keeps the Redis keys. The next statement that names `redis.db<n>` makes it again, with no policy.

For a user the policies bind, each command on database `n` is checked per key:

| Command | Under a binding policy |
|---|---|
| Reads (`GET`, `EXISTS`, `HGETALL`, `SMEMBERS`, `ZRANGE`, `LRANGE`, `MGET`, `TYPE`, `TTL`, ...) | A hidden key reads as absent: nil, empty, 0, or `none` for `TYPE` |
| `KEYS`, `SCAN` | Hidden keys are left out |
| `DBSIZE` | Counts only the keys the user can see |
| Writes (`SET`, `HSET`, `APPEND`, `EXPIRE`, `RENAME`, `MSET`, `LPUSH`, `ZADD`, `INCR`, ...) | Every key the command names, its sources included, must be one the user may write; otherwise the command answers `SPRIG RLS_CHECK_FAILED 39363` and changes nothing |
| `DEL`, `UNLINK`, `GETDEL` | A hidden key reads as absent (0 or nil) and stays |
| A pipeline | When no check needs to read a key (a policy on `k` alone), the commands are checked first and run as one batch, as without a policy; otherwise they run one at a time, each as if sent alone, each seeing the one before |
| `MULTI`/`EXEC` | Each command is checked before the transaction, in the database it runs in (a `SELECT` inside moves the rest). A refused command's error takes its place in `EXEC`'s reply and the others run, as Redis treats a command that fails at run time. A key an earlier command of the transaction wrote counts as the user's own |
| `WATCH` | A hidden key is watched as a key that never changes, so another user's change to it never aborts the transaction (or reveals itself) |
| Keyspace notifications, `PUBSUB CHANNELS` | A key's name reaches the user only when the row `(k, NULL, NULL, NULL)` passes their `SELECT` policies, or the key is visible to them |

These commands answer `SPRIG RLS_UNSUPPORTED 39366`:

- `SORT` with `BY` or `GET`, `RANDOMKEY` and `FLUSHDB`, on a database whose policies bind the user;
- `FT.CREATE`, `FT.DROPINDEX` and any command whose keys can't be told from its arguments, on such a database;
- scripts (`EVAL`, `EVALSHA`, `FCALL`, and an `EXEC` that holds one) while any Redis database of the tenant has policies that bind the user, since a script may `SELECT` any database;
- `FLUSHALL`, `SWAPDB`, `MOVE` and `COPY ... DB` when a database they reach has policies that bind the user, even when they are sent from a database without policies.

Run these as a user the policies don't bind.

**Search.** `FT.SEARCH`, `FT.AGGREGATE`, `FT.TAGVALS`, `FT.INFO`, `FT._LIST` and `FT.EXPLAIN` run for a bound user with database 0's documents limited to the hashes the user's policies show (the row `(k, 'hash', NULL, expires_at)`): matches, totals, pages, sort order, tag values and full-text scores (their term statistics) come from those alone, and `FT.INFO` shows no counts. A command that would read more than `search.max_window` matching documents in all answers 39827 without the number, as other counts under a policy do. The policies must compile into the key filter; otherwise these answer 39366.

**What it costs.** Without a policy that binds the user, nothing: with policies on other databases, or a policy that doesn't bind the user, commands run as fast as without any. For a user a policy binds, the policies are compiled once (per login and database, again after any policy, grant or user change) into an in-memory key filter, and each command is checked against it:

| The policy reads | Cost per command | In our tests (one gateway, 100,000 keys, share of an unbound user's speed) |
|---|---|---|
| `k` only (`k LIKE CONCAT(SUBSTRING_INDEX(CURRENT_USER(), '@', 1), ':%')`, `LEFT(k, 4) = 'pub:'`) | none: decided from the key's name | `GET` and `SET` about 1.0x, pipelines about 0.95x, `SCAN` no slower |
| `type` or `expires_at` | one read of the keys' metadata | `GET` about 0.95x, `SET` about 1.0x, `SCAN` about 0.9x |
| `v` (a string's value) | the metadata and the string | `GET` about 0.95x, `SET` about 0.95x, `SCAN` about 0.7x |
| another table (a subquery, such as an access-list table), more tenants than `rls.inline_subtree_max`, or a function that reads the session or the clock | one to three SQL statements per command, and a pipeline loses its one-commit batch | about 300-2,100 operations a second |

The answers are the same either way: the filter evaluates the policies' own SQL with the same expression engine as `SELECT ... FROM redis.db<n>`. `sprig_rls_key_filter_total` counts the checks by how they were answered, and setting `rls.key_filter` to `false` sends every check to SQL statements.

**Limits.** As for key-value API namespaces, the check and the command are separate steps: a change to a key between them, by a session the policies let write it, isn't checked again. A policy that reads SQL session variables sees the check's own session, not one a client set through `SPRIG.QUERY`.

### Policies from MongoDB drivers

```js
db.runCommand({
  sprigCreatePolicy: "orders", name: "own",
  mode: "permissive", commands: ["find", "update", "remove"],
  using: { owner: "$$USER" }
});
db.runCommand({ sprigRowSecurity: "orders", enable: true, force: false });
db.runCommand({ sprigDropPolicy: "orders", name: "own", ifExists: true });
```

A filter may use equality, `$in`, `$gt`, `$gte`, `$lt`, `$lte`, `$ne`, `$nin`, `$exists: true`, `$and` and `$or`, and the session values `$$USER`, `$$USER_ID`, `$$TENANT_ID`, `$$HOME_TENANT_ID`, `$$SESSION_SPACE`, `$$CLAIM.<key>` and `$$ATTR.<key>`. Other operators are refused with 39364. Where MongoDB's matching needs more than the translation can express, the document stays hidden: a policy filter is never wider than MongoDB's own match. A policy written in SQL on a collection (`CREATE POLICY ... ON db.coll USING (...)`) binds MongoDB commands too: its condition is evaluated on each document as the collection's row in SQL (`_id`, `doc`, `_types`), with the same expression engine as a `SELECT` of the collection, for reads, the targets of updates and deletes, new documents and change streams. A condition the engine can't evaluate there (a subquery, a function it doesn't have) shows no document. The SQL a MongoDB filter becomes is compiled again by each new release from the stored filter, so a translation fix also applies to policies created before it.

## Statements a protected table refuses

Some statements can't be rewritten safely. Naming a protected table that binds the session in them fails with `ER_SPRIG_RLS_UNSUPPORTED` (39366):

- `CALL`, `PREPARE`, `EXECUTE`, `HANDLER`, `CHECKSUM`, `LOAD DATA ... REPLACE`;
- `CREATE VIEW` or `CREATE TABLE ... SELECT` over a protected table, a query of such a view, and stored code that runs dynamic SQL (`PREPARE`, `EXECUTE IMMEDIATE`). Procedures, functions, triggers and events over a protected table work: each statement of their body applies the policies of whoever the code runs as (see [Row-level security in SQL](../sql/row-level-security.md#other-protocols-and-statements));
- a statement the gateway's parser can't read;
- a change topic of a protected table read whole by a principal the policies bind (it is read record by record instead where possible);
- `SHOW INDEX` of a protected table, and `SHOW TABLE STATUS` of a database that holds one, because their row counts and cardinalities include hidden rows. With `LIKE`, `SHOW TABLE STATUS` is refused only when the pattern matches a protected table; with `WHERE`, whenever the database holds one. Other tables and databases answer as usual. `information_schema.TABLES` and `STATISTICS` work everywhere, with `NULL` row counts for protected tables;
- `ALTER TABLE`, `RENAME TABLE`, `CREATE INDEX` and `DROP INDEX` of a protected table, since a failed change can reveal a hidden row (a duplicate key, a value that doesn't convert). Make schema changes as an account the table's policies don't bind: a manager while the table isn't forced, or a holder of `BYPASS RLS`.

`DROP TABLE` and `TRUNCATE` work on a protected table for anyone with the `DROP` privilege on it, bound or not: they take the table whole and reveal no row. A new table of the same name starts without the dropped table's policies.

`DESCRIBE`, `SHOW CREATE TABLE`, other `SHOW` statements, other DDL and transaction statements are not affected.

## Test as a user

Tenant administrators can run one read-only statement as another user to see exactly what that user's policies allow. In Studio, open **Access control**, **Roles and policies**, then **View as a user**. Over HTTP:

```sh
curl -s https://gw.example.com:8443/v1/policies:testAs \
  -H 'Authorization: Bearer <admin-session-token>' -H 'Content-Type: application/json' \
  -d '{"user": "app", "host": "%", "database": "shop",
       "sql": "SELECT id, region FROM orders",
       "claims": {"cli": "api"}, "attributes": {"region": "eu"}}'
```

The rules:

- The caller holds `SPRIG_TENANT_ADMIN` over the user's tenant (their own or a descendant), the user doesn't administer the caller's tenant, `studio.view_as` is `on` at the user's tenant, and the caller isn't impersonating. Else `ER_SPRIG_STUDIO_VIEW_AS_DENIED` (39930).
- The statement is one read-only statement: `SELECT`, `WITH`, `TABLE`, `VALUES` or `SHOW`, without `INTO` or locking clauses. Else `ER_SPRIG_STUDIO_VIEW_AS_NOT_READ_ONLY` (39931).
- It runs as the user, with their privileges, policies and session values, capped by `studio.max_result_rows` and `studio.statement_timeout_ms`.
- Optional `claims` and `attributes` stand in for `SPRIG_CLAIM` and `SPRIG_USER_ATTR` values, so you can test policies that use them. Real sessions carry the claims of the token they logged in with: every claim of an identity provider's token, or the fixed claims of a SprigDB session token.
- The reply lists every policy the rewrite applied, with its predicate as bound for this run.
- Every test is audited as `studio.view_as`, with the caller, the user and a hash of the statement.

## Security caveats

- **Managers are exempt by default.** Anyone with `ALTER` on a table bypasses its policies until you `FORCE` it. Grant `ALTER` sparingly on protected tables, or force them.
- **`BYPASS RLS` and `SPRIG_TENANT_ADMIN`.** `BYPASS RLS` skips every policy it covers. A tenant's first administrator holds `ALL` on `*.*`, which includes `ALTER`, so they are a manager of every table and see all rows of unforced tables.
- **Claims and attributes.** `SPRIG_USER_ATTR('key')` reads the account's attributes, which an administrator sets with `CREATE USER` or `ALTER USER ... ATTRIBUTE '{json}'` (or `COMMENT 'text'`, read as `SPRIG_USER_ATTR('comment')`); see [Accounts and logins](accounts-and-logins.md#users-and-passwords). `SPRIG_CLAIM('key')` reads a top-level claim of the token the session logged in with. For a token from an identity provider the tenant registered, that is any of the token's verified claims, unchanged, on MySQL, MariaDB, Redis, MongoDB, REST and gRPC; see [Logins with identity provider tokens](external-tokens.md#claims-in-row-level-security). For SprigDB's own session token (REST, gRPC, Studio) it is one of its fixed claims: `sub` (`<tenant id>:<user id>`), `ten` (the tenant's name), `sid` (the session id), `amr` (the login methods, an array), `cli` (`studio`, `api` or `cli`), `iat` and `exp` (Unix seconds), `act` while an administrator impersonates the user, and `iss` and `aud` (always `sprigdb`). Sessions without a token (password logins on any protocol, HTTP Basic, API keys) have no claims, so `SPRIG_CLAIM` returns `NULL` there, and a policy that relies on a claim hides rows from them. Claims come from whoever issued the token: trust only issuers whose claims you would let decide what a user sees.
- **Constraint errors.** A plain `INSERT` whose key collides with a hidden row fails with the duplicate-key error, which tells the user that a row with that key exists. Don't rely on row-level security to keep the existence of keys secret; use keys that reveal nothing.
- **Stored code.** `SQL SECURITY DEFINER` routines over protected tables switch to their definer's policies while they run, and back to the caller's afterwards.
- **Full-text indexes** hold every row of their table; queries filter matches through your session's policies, but treat index storage as containing every row.

## Settings

| Setting | Type | Default | Scopes | Meaning |
|---|---|---|---|---|
| `rls.key_filter` | bool | `true` | tenant, dc, global | Check Redis commands and key-value API calls of bound users with the policies compiled into an in-memory key filter (see [What it costs](#redis-databases)). Off, every check runs as an SQL statement, as before: a switch to compare the two or to rule the filter out |
| `rls.inline_subtree_max` | int | 1000 | tenant, dc, global | Tenant ids inlined for `SPRIG_TENANT_IN_SUBTREE` and `SPRIG_TENANT_MANAGED`. Above it, a session's statement that uses them is refused (39366). After-commit triggers and schedules get their definer's subtree and managed tenants inline at any size, up to 100,000 tenants; beyond that the sets are empty for them, so such a policy hides every row from that code (it fails closed) |
| `studio.view_as` | text | `on` | tenant, dc, global | Allow the row-level security tester |

## Not supported yet

- **Claims without a token.** Password logins (HTTP Basic with a password among them) and API keys carry no token, so `SPRIG_CLAIM` returns `NULL` there; put per-user values in account attributes and read them with `SPRIG_USER_ATTR`.

## Related

- [Row-level security in SQL](../sql/row-level-security.md)
- [Grants and roles](grants-and-roles.md)
- [Tenant administration](tenant-administration.md)
- [Change feed](../concepts/change-feed.md)
- [Audit](audit.md)
