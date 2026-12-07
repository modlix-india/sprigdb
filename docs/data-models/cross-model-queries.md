---
title: Cross-model queries
audience: [user, dba]
sidebar:
  order: 14
---

# Cross-model queries

Because every model in SprigDB is stored in one storage engine, in the tenant's own placement unit, one SQL statement can join tables with collections, key-value data, vectors, search results, graph patterns and stream records, and one transaction can change a table, publish an event and acknowledge a queue message together. This page shows how, how such statements run when data is spread across shards, and how values look when they cross from one model to another.

## What can meet in one SQL statement

| Model | How it appears in SQL | Example |
|---|---|---|
| [Tables](../sql/overview.md) | Itself | `orders` |
| [Documents](documents.md) | A table with `_id`, `doc` (JSON) and an invisible `_types`; read fields with `JSON_VALUE` | `JSON_VALUE(e.doc, '$.type')` |
| [Key-value](key-value.md) | Read-only tables per Redis database: `db<n>`, and `db<n>__hash`, `__list`, `__set`, `__zset` | `redis.db0`, `redis.db0__hash` |
| [Vectors](vectors.md) | `VECTOR(n)` columns, `VECTOR INDEX` and the `VEC_DISTANCE_*` functions | `ORDER BY VEC_DISTANCE_COSINE(embedding, ...)` |
| [Full-text search](search.md) | `MATCH ... AGAINST` on a table's `FULLTEXT` key or search index; `sprig_search()` | `WHERE MATCH(body) AGAINST ('running shoe')` |
| [Graphs](graphs.md) | `GRAPH_TABLE (...)`, a derived table of a graph pattern's rows | `FROM GRAPH_TABLE (shop_graph MATCH ... COLUMNS (...)) AS g` |
| [Geospatial](geospatial.md) | Geometry columns; spatial functions aren't on the engine yet | |
| [Event streams](streams.md) | A stream reads like a table with `partition_no`, `offset_no`, `ts`, `key`, `value` and `headers` | `FROM order_events` |
| [Queues](queues.md) | A queue reads like a table of its messages (`lane`, `priority_class`, `seq`, `published`, `routing_key`, `body`, ...); `CALL sprig.mq_*` publishes and settles | `FROM billing`, `CALL sprig.mq_publish(...)` |

[Analytic models](analytics.md) are queried through the Analytics API rather than in SQL, and [sinks](sinks.md) and [logic](logic.md) are definitions rather than data, so they don't appear in this table.

## Tables with collections

A collection is a table, so SQL joins it to your tables like any other. Read a document's fields with `JSON_VALUE` and compare them with your columns:

```sql
SELECT c.name,
       JSON_VALUE(e.doc, '$.type') AS event,
       JSON_VALUE(e.doc, '$.at')   AS at
FROM customers c
JOIN events e ON JSON_VALUE(e.doc, '$.customer_id') = c.id
WHERE c.id = 42
ORDER BY at;
```

The `events` collection is created and written by a MongoDB client; SQL reads it. The rules:

- **SQL rules apply.** A SQL statement compares with SQL's semantics, not MongoDB's. `JSON_VALUE` returns text, and SQL converts it when you compare it with a number. `JSON_VALUE` on an array or an object returns `NULL`.
- **Types come from JSON.** A date written by a MongoDB driver is an ISO 8601 string in `doc`, and a Decimal128 is a JSON number with its exact digits. When the BSON type matters, read it from `_types`: `JSON_VALUE(e._types, '$.at')` is `'date'`. See [Types and the type map](documents.md#types-and-the-type-map).
- **Writes keep MongoDB's rules.** SQL `INSERT`, `UPDATE`, `REPLACE` and `DELETE` on a collection run through the document store's write path: `_id`, the type map, validation, indexes, change events and row policies are the same as for a MongoDB write. See [Write documents from SQL](documents.md#write-documents-from-sql).
- **Privileges and row-level security** are the table's: a [row policy](../security/row-level-security.md) on the collection filters SQL reads too.

### `$lookup` from MongoDB

In the other direction, MongoDB's `$lookup`, `$graphLookup` and `$unionWith` read collections only. `from` names a collection of the same database; a SQL table is not a collection, so a pipeline can't join one. To combine a collection with a table, write the join in SQL, as above, or call a [logic function](logic.md) from MongoDB with `sprigCall` and let it run the SQL.

`$lookup` with `localField` and `foreignField` reads the foreign collection in batches of 500 local documents with an `$in` list and joins them by hash. Its output counts against `doc.agg_stage_memory_bytes`; past it, the stage fails with MongoDB's error 292 `QueryExceededMemoryLimitNoDiskUseAllowed` unless the command allows disk use. See [Documents](documents.md#aggregate).

## Tables with key-value data

A key-value namespace is a key table plus element tables. Redis databases are namespaces in the tenant's database `redis`, which the tenant's first Redis login or first `CALL sprig.kv_*` on `redis.db<n>` makes. Join a key's value, or a hash's fields, with your tables:

```sql
-- The customer named by each session, from Redis string keys holding JSON
SELECT s.k AS session_key, c.name
FROM redis.db0 s
JOIN shop.customers c ON c.id = JSON_VALUE(CAST(s.v AS CHAR), '$.customer_id')
WHERE s.k LIKE 'session:%'
  AND (s.expires_at IS NULL OR s.expires_at > UTC_TIMESTAMP(3));

-- Every field of one hash, beside the customer's orders
SELECT h.field, h.value, o.order_id, o.status
FROM redis.db0__hash h
JOIN shop.orders o ON o.customer_id = 7
WHERE h.k = 'customer:7';
```

- Keys and values are binary (`VARBINARY` and `LONGBLOB`). Use `CAST(v AS CHAR)` to read a value as text, and `JSON_VALUE(CAST(v AS CHAR), '$.path')` when it holds JSON.
- Keys whose expiry has passed are hidden from every table, as Redis hides them.
- Write through Redis, the `KeyValue` API or the `CALL sprig.kv_*` procedures (see [Key-value: write it from SQL](key-value.md#write-it-from-sql)); each runs Redis's own command code, so versions, element counts and expiry stay consistent. `INSERT`, `UPDATE` and `DELETE` on the tables are refused (39729).

See [Key-value](key-value.md#read-it-from-sql) for the columns. Automatic indexing doesn't index Redis keys yet: a filter on a hash field or a JSON value reads every key of the database.

## Tables with vectors

A vector is a column, so similarity search and ordinary filters and joins go in one statement. The examples on the rest of this page run in order in one database.

```sql test
CREATE TABLE customers (
  id     INT PRIMARY KEY,
  name   VARCHAR(40) NOT NULL,
  region CHAR(2) NOT NULL
);

CREATE TABLE products (
  id        INT PRIMARY KEY,
  name      VARCHAR(60) NOT NULL,
  embedding VECTOR(3) NOT NULL,
  VECTOR INDEX (embedding) DISTANCE=cosine
);

CREATE TABLE orders (
  order_id    BIGINT PRIMARY KEY,
  customer_id INT NOT NULL,
  product_id  INT NOT NULL,
  status      VARCHAR(16) NOT NULL
);

INSERT INTO customers VALUES (1, 'Asha', 'IN'), (2, 'Ben', 'GB'), (3, 'Chen', 'SG');

INSERT INTO products VALUES
  (1, 'Trail running shoe', VEC_FromText('[1, 0, 0]')),
  (2, 'Road running shoe',  VEC_FromText('[0.6, 0.8, 0]')),
  (3, 'Rain jacket',        VEC_FromText('[0, 0, 1]'));

INSERT INTO orders VALUES
  (101, 1, 1, 'paid'),
  (102, 2, 3, 'paid'),
  (103, 3, 2, 'open');
```

The customers who ordered something close to the trail shoe, with their orders:

```sql test
SELECT c.name, p.name AS product, o.status
FROM orders o
JOIN customers c ON c.id = o.customer_id
JOIN products p  ON p.id = o.product_id
WHERE VEC_DISTANCE_COSINE(p.embedding, VEC_FromText('[1, 0, 0]')) < 0.5
ORDER BY o.order_id;
```

```text output
name	product	status
Asha	Trail running shoe	paid
Chen	Road running shoe	open
```

A distance used as a filter, or a sort with a second key, is computed exactly for every candidate row. Only `ORDER BY VEC_DISTANCE_<metric>(column, constant) LIMIT n` uses the HNSW index. See [Vectors](vectors.md#sql-tables).

From MongoDB, `$vectorSearch` searches a collection's vectors and returns documents, which later pipeline stages can filter, project and `$lookup` into other collections. The REST `Vectors` API searches standalone vector indexes. See [Vectors](vectors.md).

## Tables with search results

On the storage engine, `MATCH ... AGAINST` on a table's `FULLTEXT` key or search index filters and ranks its rows inside any statement, so its rows join with anything. The table function `sprig_search()` gives a search index's hits, scores and highlights as rows to join; its words and scores are InnoDB's, as `MATCH` gives them, not BM25, and every search sees every commit up to its start. Collections are searched with MongoDB's `$text` and `$search`, and Redis databases with `FT.SEARCH`, from their own protocols. See [Search](search.md).

## Tables with graphs

`GRAPH_TABLE` runs a graph pattern inside a SQL statement and returns its rows as a derived table. The graph can be a native graph written over Bolt, or a graph mapped over your own tables:

```sql
SELECT g.name, c.region
FROM GRAPH_TABLE (shop_graph
       MATCH (a IS Person)-[IS BOUGHT]->(p IS Product)
       WHERE p.name = 'Pen'
       COLUMNS (a.id AS id, a.name AS name)) AS g
JOIN customers c ON c.id = g.id;
```

The graph calls run first; then the statement, with their rows as derived tables, is planned like any other. Filters on the derived table are pushed into the Cypher where they can be. See [Graphs](graphs.md#query-a-graph-from-sql-with-graph_table).

## Tables with stream records

A stream reads like a table, so its records can be joined with the rows they describe. Create a stream next to the orders:

```sql test
CREATE STREAM order_events KEY (order_id) ATTACHED TO GROUP OF orders PARTITIONS 4;
```

Read the stream's records beside the orders they name:

```sql test
SELECT e.partition_no, e.offset_no, o.order_id, o.status
FROM order_events e
JOIN orders o ON o.order_id = JSON_VALUE(CAST(e.value AS CHAR), '$.order_id')
ORDER BY e.partition_no, e.offset_no
LIMIT 100;
```

A SQL read of a stream is a snapshot of the records sequenced so far. Records appear a few tens of milliseconds after the transaction that published them commits. `key` and `value` are binary; `CAST(value AS CHAR)` reads a value as text. See [Event streams](streams.md#read-with-sql).

## Transactions across models

A SQL transaction can change tables, publish to streams and queues, commit consumer offsets and settle queue messages, and all of it commits or rolls back together:

```sql test
START TRANSACTION;
UPDATE orders SET status = 'paid' WHERE order_id = 103;
INSERT INTO order_events (key, value)
  VALUES (103, JSON_OBJECT('type', 'order.paid', 'order_id', 103));
CALL sprig.mq_publish('', 'billing', JSON_OBJECT('order_id', 103), NULL, 0, DATABASE());
COMMIT;
```

```text output
routed
0
```

Here the queue call reaches no queue (`routed` is 0), because no queue `billing` has been declared; with one, the message would be delivered once the transaction commits. What each model contributes to a transaction:

| Model | In a SQL transaction | How |
|---|---|---|
| Tables | Yes | Ordinary writes |
| Event streams | Yes | `INSERT INTO stream ...` writes the stream's outbox in your transaction; a rollback publishes nothing |
| Consumer offsets | Yes | `CALL sprig.commit_offset(group, stream, partition, offset)` commits a group's offset with your writes |
| Queues | Yes | `CALL sprig.mq_publish(...)` writes the virtual host's outbox; `CALL sprig.mq_ack(token)` deletes the message in your transaction |
| Logic | Yes | A function or procedure called inside a transaction joins it; its `db` calls run in the same transaction |
| Documents | Yes | `INSERT`, `UPDATE` and `DELETE` on a collection run through the document store in your transaction |
| Graphs | Yes | `INSERT INTO GRAPH`, `MERGE INTO GRAPH`, `UPDATE GRAPH` and `DELETE ... FROM GRAPH` write a native graph in your transaction, and `GRAPH_TABLE` reads in it see them. See [Graphs](graphs.md#write-a-graph-from-sql) |
| Key-value | Yes | `CALL sprig.kv_set(...)`, `kv_hset`, `kv_lpush` and the other `kv_*` procedures join your transaction: their keys stay locked until it ends, and a rollback undoes them. See [Key-value](key-value.md#write-it-from-sql) |

The same applies to a REST transaction (`POST /v1/databases/{database}/transactions`, then each statement with its handle) and to [logic](logic.md) code, whose `db.exec`, `db.publish`, `db.commitOffset` and `db.mq.*` calls run in the caller's transaction.

Each other protocol has its own transactions over its own model:

- **MongoDB** multi-document transactions cover collections. See [Documents](documents.md#transactions).
- **Redis** `MULTI` and `EXEC` cover keys. See [Key-value](key-value.md#transactions).
- **Bolt** transactions cover a graph's nodes and relationships. See [Graphs](graphs.md#transactions-and-isolation).
- **AMQP** channel transactions (`tx.select`) aren't one atomic transaction across queues. Use SQL for atomic publish and acknowledge. See [Queues](queues.md#transactions-on-a-channel).

No single transaction spans two protocols: a MongoDB transaction can't include a SQL statement, and a SQL transaction can't include a MongoDB write.

## How a cross-model statement runs

The planner reads every object a statement names, tables, collections, Redis databases, streams and queues alike, in the same engine transaction, so a join of a table with a collection and a stream reads one snapshot. A statement whose shape the engine can't run yet fails with 39960 `ER_SPRIG_NOT_ON_ENGINE`, naming what it can't run. `EXPLAIN` shows the plan.

## Values across models

Each model keeps its values in its own types. When a value crosses into another model or protocol, it changes form as follows.

### Documents

| BSON | In `doc` (what SQL reads) | `_types` entry |
|---|---|---|
| string, int32, boolean, null, object, array | Itself | none |
| int64 | An integer | `long` when it fits in 32 bits |
| double | A number with a fraction or exponent | `double` for NaN and ±Infinity only |
| Decimal128 | A number with its exact digits (`59.90`) | `decimal` |
| ObjectId | 24 lower-case hex digits | `objectId` |
| date | `"2026-11-07T10:15:00.000Z"` | `date` |
| UUID (binary subtype 4) | The UUID's text | `uuid` |
| other binary | Base64 | `binData:<subtype>` |

The full list, including timestamps, regular expressions and MinKey and MaxKey, is in [Documents](documents.md#types-and-the-type-map). Over REST, MongoDB commands return documents as relaxed Extended JSON, or canonical Extended JSON with `"output": "canonical_ejson"`, which keeps int32, int64 and double apart.

### Key-value

Redis values are bytes, stored as they are. SQL reads keys and values as binary; JSON values written through the `KeyValue` API are readable with `JSON_VALUE`. Sorted-set scores are `DOUBLE`, and the `__zset` view gives `-inf` and `+inf` as a `NULL` score with `score_class` `-1` or `1`.

### Vectors

A vector is an array of 32-bit floats. In SQL it is MariaDB's `VECTOR(n)`: `VEC_FromText('[...]')` writes one and `VEC_ToText(v)` reads it as text. On the MySQL persona (port 3306), which has no vector type, a `VECTOR` column travels as binary: `4 × n` bytes, one little-endian float per dimension. In a document, a vector is an array of numbers.

### Stream records

`key` and `value` are binary and `headers` is a JSON object. A SQL publish stores the value expression's bytes, so `JSON_OBJECT(...)` publishes JSON text. In change topics, each row is a JSON envelope in which:

- `DECIMAL` values are JSON numbers, so trailing zeros are lost (`49.90` becomes `49.9`);
- binary and spatial values are base64;
- dates and times are MariaDB's text.

See [Event streams](streams.md#streams-fed-from-table-changes).

### Logic

Inside logic code, `db` calls return `JSON` columns parsed, `DECIMAL` values as numbers and dates as text. See [Logic](logic.md#what-code-can-use).

## Not supported

- **`$lookup` into SQL tables.** MongoDB pipelines read collections only; join collections with tables in SQL.
- **Transactions spanning protocols.** A MongoDB, Redis or Bolt transaction can't include a SQL statement, and the reverse.
- **Analytic models in SQL.** Models are queried through the Analytics API. Plain SQL aggregates work without a model.
- **Inheritable collections and namespaces.** Only SQL tables can be inheritable. See [Data inheritance](inheritance.md).

## Related

- [Data models](overview.md)
- [Documents](documents.md)
- [Key-value](key-value.md)
- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Query plans](../performance/query-plans.md)
