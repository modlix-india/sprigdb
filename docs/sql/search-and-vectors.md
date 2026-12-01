---
title: Search and vectors in SQL
audience: [user, dba]
sidebar:
  order: 6
---

# Search and vectors in SQL

This page is the SQL reference for full-text search and vectors; for the models, see [Search](../data-models/search.md) and [Vectors](../data-models/vectors.md).

**On SprigDB's storage engine today:** full-text search is a table's `FULLTEXT` key with `MATCH … AGAINST`, answered as InnoDB answers it (see [Full-text search on the storage engine](../data-models/search.md#full-text-search-on-the-storage-engine)). A search index (`CREATE SEARCH INDEX`) is an index of the same kind: it answers `MATCH` over exactly its `TEXT` columns, `sprig_search()` and the search API, with InnoDB's words and relevance, not BM25, and no field analyzers (see [Search indexes on the storage engine](../data-models/search.md#search-indexes-on-the-storage-engine)). Vectors: `VECTOR(n)` columns, `VECTOR INDEX` and the `VEC_*` functions work as in MariaDB 11.8 (see [Vectors](../data-models/vectors.md#sql-tables)), plus [embedded columns](#embedded-columns). The sections below that describe search-index copies, analyzers and BM25 describe SprigDB's earlier MariaDB-based layout.

## Search indexes

In the earlier layout, a search index lives outside MariaDB, in partitions that SprigDB's workers keep up to date from the change feed. It can always be rebuilt from the table. Searches return keys, which SprigDB turns back into SQL over the table, so privileges, row-level security and sharding apply to the rows you get.

### CREATE SEARCH INDEX

```sql
CREATE SEARCH INDEX [IF NOT EXISTS] index_name ON [db_name.]object_name (
    field_spec [, field_spec] ...
) [WITH (index_option = value [, index_option = value] ...)]

field_spec:
    column_name kind [WITH (field_option = value [, ...])]       -- a table
  | '$.path' kind [WITH (field_option = value [, ...])]          -- a collection's documents
  | VALUE ['$.path'] kind [WITH (field_option = value [, ...])]  -- a key-value namespace's string values
  | VALUE FIELD 'name' [AS alias] kind [WITH (field_option = value [, ...])]  -- its hash fields

kind:
    TEXT | STRING | KEYWORD | TOKEN | NUMBER | NUMERIC | DATE
  | BOOL | BOOLEAN | AUTOCOMPLETE | SUBSTRING | FACET
```

| Kind | Indexes | Use for |
|---|---|---|
| `TEXT` (`STRING`) | Analysed text with positions; on the storage engine InnoDB's words and relevance, in the MariaDB layout BM25 | Words and phrases |
| `KEYWORD` (`TOKEN`) | The exact value | Filters, sorts, facets on codes and tags |
| `NUMBER` (`NUMERIC`) | A number | Ranges, sorts |
| `DATE` | A date | Ranges, sorts |
| `BOOL` (`BOOLEAN`) | True or false | Filters |
| `AUTOCOMPLETE` | Edge n-grams of 2 to 15 characters | Type-ahead |
| `SUBSTRING` | Trigrams | Substring matches |
| `FACET` | Hierarchical paths | Facet counts |

| Field option | Default | Meaning |
|---|---|---|
| `analyzer` | the index's | Index-time analyzer of a text field |
| `query_analyzer` (or `search_analyzer`) | `analyzer` | Analyzer applied to the query text |
| `boost` | `1.0` | Score multiplier |
| `filter` | `false` | Keep the value for fast filtering |
| `sort` | `false` | Keep the value for sorting |
| `facet` | `false` | Count the field in facets |
| `separator` | none | `KEYWORD` hash fields: split values at this one character |
| `case_sensitive` | `false` | Fields with a `separator`: keep the values' case instead of lowercasing them |

| Index option | Default | Meaning |
|---|---|---|
| `analyzer` | `standard` | Analyzer of text fields that name none |
| `partitions` | 2 | Key-hash partitions per copy (1 to 64) |
| `dynamic` | `false` | Collections: index every string in the document |
| `prefixes` | none | Key-value namespaces: index only keys that start with one of these texts, as `prefixes = ('product:', 'item:')` |

An object may have at most `search.max_indexes_per_object` search indexes (default 4). Each partition has `search.copies` copies (default 2) on different workers.

**Privileges:** `INDEX` on the object. The index is built with its creator's privileges.

```sql test
CREATE TABLE products (
  id INT PRIMARY KEY,
  name VARCHAR(200),
  description TEXT,
  category VARCHAR(40),
  price DECIMAL(10,2)
);
INSERT INTO products VALUES
  (1, 'Red running shoe', 'Light shoe for road running', 'shoes', 89.00),
  (2, 'Blue trail shoe', 'Grippy shoe for mountain trails', 'shoes', 120.00),
  (3, 'Wool socks', 'Warm socks for winter running', 'socks', 15.00);

CREATE SEARCH INDEX products_text ON products (
  name TEXT WITH (analyzer = 'english', boost = 2.0),
  description TEXT WITH (analyzer = 'english'),
  category KEYWORD WITH (filter = true, facet = true),
  price NUMBER WITH (filter = true, sort = true)
);
```

For a collection, name document paths: `CREATE SEARCH INDEX events_text ON events ('$.title' TEXT, '$.tags' KEYWORD)`. For a key-value namespace, name the value: `CREATE SEARCH INDEX notes_text ON notes (VALUE TEXT)` or `VALUE '$.body' TEXT` for JSON values. For hashes, name their fields: `VALUE FIELD 'title' TEXT, VALUE FIELD 'tags' KEYWORD WITH (separator = ',')` (see [Hash fields](../data-models/search.md#hash-fields)).

A new index fills from the table's existing rows in the background, then follows changes, typically within about a second (see [Search](../data-models/search.md#freshness-and-lag)).

### ALTER SEARCH INDEX

```sql
ALTER SEARCH INDEX index_name [ON [db_name.]object_name] ADD FIELD field_spec
ALTER SEARCH INDEX index_name [ON [db_name.]object_name] DROP FIELD field_name
ALTER SEARCH INDEX index_name [ON [db_name.]object_name] REBUILD
```

`ADD FIELD` and `DROP FIELD` change the index's schema and raise its generation; `REBUILD` rebuilds every partition from the table. **Privileges:** `INDEX` on the object.

```sql test
ALTER SEARCH INDEX products_text DROP FIELD price;
ALTER SEARCH INDEX products_text ADD FIELD price NUMBER WITH (filter = true, sort = true);
```

### DROP SEARCH INDEX

```sql
DROP SEARCH INDEX [IF EXISTS] index_name [ON [db_name.]object_name]
```

**Privileges:** `INDEX` on the object. Dropping the table drops its search indexes.

### SHOW SEARCH INDEXES

```sql
SHOW SEARCH INDEXES [{FROM | IN} [db_name.]object_name]
```

One row per field of every search index in the current database (or on one object) that you hold `SELECT` on:

| Column | Meaning |
|---|---|
| `Index` | The index |
| `Object` | The table, collection or namespace |
| `Model` | `table`, `collection` or `kv` |
| `Flavor` | How it was created: `sql`, `fulltext_compat` (converted from `FULLTEXT`), `mongo_text` or `mongo_search` |
| `Field` | The field: a column or a dotted path |
| `Kind` | `text`, `keyword`, `number`, `date`, `bool`, `autocomplete`, `substring` or `facet` |
| `Analyzer` | The index-time analyzer |
| `Boost` | The score multiplier |
| `Filter`, `Sort`, `Facet` | `1` or `0` |
| `Generation` | Raised by each schema change |
| `State` | The index's state on this gateway, such as building or ready |

```sql test
SHOW SEARCH INDEXES FROM products;
```

### CREATE and DROP SEARCH ANALYZER

```sql
CREATE SEARCH ANALYZER [IF NOT EXISTS] analyzer_name WITH (
    tokenizer = 'name'
    [, min_gram = n, max_gram = n]
    [, filters = ('filter' [, 'filter'] ...)]
    [, synonyms = '[["word", "word", ...], ...]']
)
DROP SEARCH ANALYZER [IF EXISTS] analyzer_name
```

A custom analyzer belongs to the tenant and can be named in any of its indexes.

| Option | Values |
|---|---|
| `tokenizer` | `standard` (default), `whitespace`, `keyword` (or `raw`, the whole value), `ngram` |
| `min_gram`, `max_gram` | For `ngram`: gram lengths (default 3) |
| `filters` | Applied in order: `lowercase`, `ascii_folding`, `stop:<language>`, `stem:<language>`, `min_length:<n>`, `max_length:<n>`, `edge_ngram` |
| `synonyms` | A JSON array of synonym sets, as a string. Applied at query time, so changing them needs no rebuild |

Built-in analyzers:

| Analyzer | Chain |
|---|---|
| `standard` | Simple tokenizer, tokens over 255 bytes removed, lower case |
| `english`, `french`, … | Standard, the language's stop words and stemmer |
| `keyword` | The whole value |
| `whitespace` | Whitespace tokenizer |
| `autocomplete` | Standard, then edge n-grams of 2 to 15 characters |
| `trigram` | N-grams of 3, lower case, ASCII folding |
| `mysql_compat` | Standard, English stop words, tokens of 3 characters or more (used for converted `FULLTEXT` indexes) |

Languages: Arabic, Danish, Dutch, English, Finnish, French, German, Greek, Hungarian, Italian, Norwegian, Portuguese, Romanian, Russian, Spanish, Swedish, Tamil and Turkish, by name or two-letter code (`english` or `en`).

**Privileges:** `CREATE` (for `CREATE SEARCH ANALYZER`) or `DROP` at the tenant level (`ON *.*`); otherwise 1227.

```sql test
CREATE SEARCH ANALYZER IF NOT EXISTS product_names WITH (
  tokenizer = 'standard',
  filters = ('lowercase', 'ascii_folding', 'stem:english'),
  synonyms = '[["tv", "television"], ["sneaker", "trainer", "shoe"]]'
);
DROP SEARCH ANALYZER IF EXISTS product_names;
```

### MySQL FULLTEXT DDL

`CREATE FULLTEXT INDEX`, `ALTER TABLE … ADD FULLTEXT [INDEX | KEY]` and `FULLTEXT` keys inside `CREATE TABLE` (as in MySQL dumps) are handled by `search.fulltext_ddl`:

| Value | Effect |
|---|---|
| `convert` (default) | The table is created without the key, and each `FULLTEXT` key becomes a search index of `TEXT` fields with the `mysql_compat` analyzer (flavor `fulltext_compat`) |
| `mariadb` | MariaDB's own `FULLTEXT` index is created, and `MATCH` runs in MariaDB |
| `reject` | The statement fails with 39823 |

```sql test
CREATE TABLE articles (
  id INT PRIMARY KEY,
  title VARCHAR(200),
  body TEXT,
  FULLTEXT KEY ft_articles (title, body)
);
SHOW SEARCH INDEXES FROM articles;
```

## Full-text queries

### MATCH … AGAINST

```sql
MATCH (column [, column] ...) AGAINST ('text' [search_modifier])

search_modifier:
    IN NATURAL LANGUAGE MODE
  | IN BOOLEAN MODE
```

When the table has a search index whose fields cover the columns, SprigDB searches the index (the one with the fewest extra fields) and replaces the call:

- in `WHERE`, by a condition on the table's key (`id IN (…)`);
- in the select list or `ORDER BY`, by the score of each row.

The statement then runs as usual. A table without any search index keeps MariaDB's `FULLTEXT` behaviour.

| Mode | Query text |
|---|---|
| Natural language (default) | Words, any of which may match, ranked by relevance (InnoDB's on the storage engine, BM25 in the MariaDB layout) |
| Boolean | MySQL's operators: `+word` (required), `-word` (excluded), `"phrase"`, `word*` (prefix), `( )`, and `>word`, `<word`, `~word`, which become boosts of 1.5, 0.67 and 0.5 |

`WITH QUERY EXPANSION` fails with 39823. A placeholder (`?`) in `AGAINST` works in a statement your driver prepares, and in one prepared in SQL with `PREPARE ... FROM` or run with `EXECUTE IMMEDIATE ... USING`. A table with search indexes none of which covers the columns fails with 39821 `ER_SPRIG_SEARCH_NO_INDEX_FOR_MATCH`.

```sql
SELECT id, name, MATCH (name, description) AGAINST ('running shoe') AS score
FROM products
WHERE MATCH (name, description) AGAINST ('running shoe')
ORDER BY score DESC;

SELECT id FROM products
WHERE MATCH (name, description) AGAINST ('+shoe -trail' IN BOOLEAN MODE)
  AND price < 100;
```

On the storage engine the scores are InnoDB's relevance values, whichever index serves `MATCH`, and `WITH QUERY EXPANSION` works as on the servers. In the earlier MariaDB layout they are BM25 scores, so compare them only with each other there.

As a condition, `MATCH` reads every hit, up to `search.max_window` (default 10,000); more fails with 39827 `ER_SPRIG_SEARCH_WINDOW_EXCEEDED`. A `SELECT` on one table that asks for the best rows of one search (`ORDER BY` the `MATCH` or its alias `DESC`, with a literal `LIMIT`) reads the search a page at a time instead: it is faster on common words and doesn't fail because a word matches too many rows. See [Top results](../data-models/search.md#top-results) for the exact rules.

### LIKE and SUBSTRING fields

With `search.like_acceleration` on (an operator setting, off by default), `column LIKE '%text%'` reads only the rows that a search index's `SUBSTRING` field on the column finds, instead of scanning the table. MariaDB still checks the pattern on those rows. Check the column's collation before turning it on; see [`LIKE` with `SUBSTRING` fields](../data-models/search.md#like-with-substring-fields).

### sprig_search()

```sql
sprig_search('[db_name.]index_name', 'query' [, options_json])
```

A table function: use it in `FROM` with an alias. It returns one row per hit:

| Column | Meaning |
|---|---|
| The object's key columns | Such as `id`; `_id` for a collection, `k` for a namespace |
| `score` | The hit's score: on the storage engine InnoDB's relevance of the query's words, what `MATCH` gives the row |
| `highlights` | Highlighted fragments of the requested fields, or `NULL` |
| `_shard` | Always `0` |

The query string syntax:

| Syntax | Meaning |
|---|---|
| `word word` | Any of the words (OR) |
| `"a phrase"`, `"a phrase"~2` | A phrase, with optional slop |
| `+word`, `-word` | Required, excluded |
| `field:word` | In one field |
| `word~1` | Fuzzy, within edit distance 1 |
| `pre*` | Prefix |
| `word^2` | Boost (no effect on the score on the storage engine) |
| `AND`, `OR`, `NOT`, `( )` | Boolean structure |

On the storage engine every search sees every commit up to its start, whatever `consistency` it asks for, and a query with no words (filters only) scores 1.

`options_json` is a JSON object, usually built with `JSON_OBJECT`:

| Option | Default | Meaning |
|---|---|---|
| `limit` | 10 | Hits returned, at most `search.max_window` (default 10,000) |
| `consistency` | `search.default_consistency` (`stale_ok`) | `stale_ok`: answer from the index as it is; `own_writes`: wait until the index has this session's writes; `latest`: wait until it has every commit so far. The wait is at most `search.wait_timeout_ms` (default 2000 ms), then 39826 |
| `highlight` | none | A JSON array of field names to highlight, fragments of `search.highlight_chars` characters |

**Privileges:** `SELECT` on the indexed object.

```sql
SELECT p.id, p.name, s.score
FROM sprig_search('products_text', 'name:shoe^2 running -kids',
                  JSON_OBJECT('limit', 20, 'consistency', 'own_writes',
                              'highlight', JSON_ARRAY('description'))) AS s
JOIN products p ON p.id = s.id
ORDER BY s.score DESC;
```

### EXPLAIN of searches

`EXPLAIN` of a statement with `MATCH` or `sprig_search()` returns MariaDB's plan of the rewritten statement, then one `SEARCH` row per search with the index, partitions, consistency, the parsed query, and the hit count and time. With `FORMAT=JSON` or `FORMAT=TREE`, the searches are in one `{"sprig_search_scans": [...]}` row. The hit count and time are left out when a row-level security policy binds you on the object, because they would count hidden rows. See [EXPLAIN and workload](explain-and-workload.md).

## Vectors

In the earlier layout, vector columns, indexes and functions are MariaDB's, on both ports: SprigDB passes them to MariaDB and makes nearest-neighbour queries work across shards. On the storage engine, SprigDB can fill a vector column itself ([embedded columns](#embedded-columns)), and the distance functions run as exact scans.

### Vector columns and indexes

```sql
CREATE TABLE table_name (
    ...,
    column_name VECTOR(dimensions) NOT NULL,
    VECTOR INDEX [index_name] (column_name) [M = m] [DISTANCE = {euclidean | cosine}]
)

CREATE VECTOR INDEX index_name ON table_name (column_name) [M = m] [DISTANCE = ...]
ALTER TABLE table_name ADD VECTOR INDEX [index_name] (column_name) [M = m] [DISTANCE = ...]
```

| Part | Meaning |
|---|---|
| `VECTOR(n)` | A vector of `n` 32-bit floats. A column in a vector index must be `NOT NULL` |
| `VECTOR INDEX` | MariaDB's HNSW index for approximate nearest neighbours |
| `M` | Graph connections per node; larger is more accurate and bigger |
| `DISTANCE` | `euclidean` or `cosine`: the distance the index serves |

Over the wire, a `VECTOR` column travels as a binary string (`VAR_STRING`, binary character set).

### Embedded columns

```sql
column_name VECTOR(dimensions)
    GENERATED BY EMBEDDING(source_expression)
    USING MODEL 'model_alias'
    [ON CHANGE ASYNC]
    [WITH (max_input_tokens = n)]
```

The clause goes in a column definition of `CREATE TABLE` and in `ALTER TABLE ... ADD [COLUMN]`. SprigDB fills the column with the embedding of `source_expression` after each write, backfills existing rows, and embeds again when the source changes; see [Embedded columns](../data-models/vectors.md#embedded-columns).

| Part | Meaning |
|---|---|
| `VECTOR(dimensions)` | Must be the model's dimensions: 384 for `local:bge-small`. The column is `NULL` until filled; `NOT NULL` and `DEFAULT` aren't allowed. |
| `source_expression` | An expression over the row's own columns that a generated column accepts, for example `CONCAT_WS(' ', name, description)`. Functions whose value isn't the row's (`RAND()`, `NOW()`, `UUID()`, `USER()`, …), variables and subqueries are refused (39997). A `NULL` or blank value makes the vector `NULL`. |
| `USING MODEL` | An alias from `ai.embedding_models`. `local:bge-small` is the bundled model; it runs in SprigDB, so no row leaves it. |
| `ON CHANGE ASYNC` | The default: the column is filled after the write commits. `SYNC` isn't available yet. |
| `max_input_tokens` | Embed at most this many tokens of the source (1 to 512 for the bundled model). |

```sql
ALTER TABLE products ADD COLUMN embedding VECTOR(384)
  GENERATED BY EMBEDDING(CONCAT_WS(' ', name, description))
  USING MODEL 'local:bge-small';

-- another source or model: drop the column and add it again (a backfill)
ALTER TABLE products DROP COLUMN embedding;
```

Rules:

- **Privileges:** `CREATE` or `ALTER` on the table, as for any column. No AI setting needs to be on for the bundled model.
- The table needs a primary key, and the column name at most 40 characters of letters, digits, `_` and `$`.
- `MODIFY COLUMN ... GENERATED BY EMBEDDING`, alone in its statement, with a new model, source or token cap starts a new generation: it is filled beside the current one, which readers see until the switch, then replaces it in one step. A failed generation never replaces the current one. `ALTER` on the table is needed. See [Vectors](../data-models/vectors.md#changing-the-model-or-the-source).
- `SHOW EMBEDDED COLUMNS [FROM db] [LIKE 'table pattern']` lists each embedded column's generations: `Table`, `Column`, `Generation`, `Current`, `Model`, `Source`, `State` (`backfilling`, `ready`, `failed`), `Rows_embedded`, `Rows_failed` and `Error`, for the tables you may `SELECT`; `information_schema.SPRIG_EMBEDDED_COLUMNS` has the same rows for every database, with `TABLE_SCHEMA`. State `declaring` means its `ALTER TABLE` is still running; declaring the same column again meanwhile (a driver retrying after a timeout) is refused with 39997 until that statement has ended, so try again then.
- Filling an embedded column (or a new generation of it) sends no change-feed, Kafka change-topic, sink or change-trigger event; a client's change of the row still does, without the hidden columns.
- The table's primary key can't be a floating-point, `JSON` or `BIT` column.
- A column the source uses can't be dropped while the embedded column exists (1054 `in 'GENERATED ALWAYS AS'` on port 3307, 3837 on port 3306).
- `SHOW CREATE TABLE` prints the clause. The column's bookkeeping lives in hidden columns that clients don't see. On the storage engine the column is `VECTOR(n) NULL`, shown as `vector(n)` by `DESCRIBE` and `information_schema`, and it can carry a `VECTOR INDEX` although it is `NULL` until filled. A column declared before the engine had the `VECTOR` type is `varbinary(4n)` (the same bytes) until it is switched: by SprigDB on tables of up to 50,000 rows, by `ALTER TABLE t MODIFY COLUMN c VECTOR(n)` on any table, or by the column's next generation. See [Vectors](../data-models/vectors.md#embedded-columns).
- The column is filled as the user who declared it: that user needs `SELECT` and `UPDATE` on the table for as long as the column exists. On a table with row-level security, the declarer must not be limited by its policies (39997). Filling fires no trigger or validation and doesn't move `ON UPDATE CURRENT_TIMESTAMP` columns.

Errors: 39997 `ER_SPRIG_EMBEDDING_FAILED` for a source that isn't a function of the row, an unknown model alias, a dimension that isn't the model's, `ON CHANGE SYNC`, a provider's model (not available yet), a missing primary key, a column name that is too long, or a change the column refuses; 39050 for a statement declaring an embedded column that also names a reserved (`_sprig_`) column.

### Retrieval indexes

`CREATE RETRIEVAL INDEX` keeps a table's text cut into chunks, each chunk embedded and full-text indexed, in step with the table; `RETRIEVE(index, 'query', limit [, 'filter'])` searches it by meaning and keywords at once, in a `FROM` list, with the caller's privileges and row-level security applied. The full reference, with the REST route, is [Retrieval indexes](retrieval-indexes.md).

### Distance functions

| Function | Returns |
|---|---|
| `VEC_FromText('[x, y, …]')` | A vector from its JSON-array text |
| `VEC_ToText(v)` | The text of a vector |
| `VEC_DISTANCE_EUCLIDEAN(a, b)` | Euclidean distance |
| `VEC_DISTANCE_COSINE(a, b)` | 1 − cosine similarity |
| `VEC_DISTANCE(a, b)` | The distance of the index on the column, if any |

### Nearest-neighbour queries

```sql
SELECT ... FROM table_name
[WHERE condition]
ORDER BY VEC_DISTANCE_EUCLIDEAN(column_name, query_vector)   -- or _COSINE, or VEC_DISTANCE
LIMIT k
```

On a sharded table, the query runs on every shard and the gateway merges the rows by distance, so you get the `k` nearest overall. A vector index makes each shard's search approximate (HNSW); without one, the search is exact.

```sql test
CREATE TABLE product_embeddings (
  id INT PRIMARY KEY,
  embedding VECTOR(3) NOT NULL,
  VECTOR INDEX (embedding) M=8 DISTANCE=euclidean
);
INSERT INTO product_embeddings VALUES
  (1, VEC_FromText('[1, 0, 0]')),
  (2, VEC_FromText('[0, 1, 0]')),
  (3, VEC_FromText('[0.9, 0.1, 0]'));

SELECT id
FROM product_embeddings
ORDER BY VEC_DISTANCE_EUCLIDEAN(embedding, VEC_FromText('[1, 0, 0]'))
LIMIT 2;
```

```text output
id
1
3
```

### Automatic vector indexes

SprigDB's automatic indexing also watches nearest-neighbour queries. `vector.auto_ann` (`on`, `approve`, `recommend` or `off`) decides whether it builds HNSW graphs for them, once a table has `vector.ann_min_rows` rows (default 20,000) and the graph reaches `vector.min_recall` (default 0.95) against exact results. Indexes SprigDB creates use `M = vector.default_m` (default 16). See [Automatic indexing](../performance/automatic-indexing.md).

Standalone vector indexes managed through the Vectors API, and MongoDB's `$vectorSearch`, are described in [Vectors](../data-models/vectors.md). Their errors (39735 to 39740) don't arise from SQL.

## Geospatial nearest neighbours

On the MySQL persona (port 3306), `SELECT … FROM t [WHERE …] ORDER BY ST_Distance(col, point) LIMIT k` over one table, with an SRID 4326 point, runs with a growing radius: starting at 1 km and multiplying by four, SprigDB counts rows within the radius using the column's `SPATIAL INDEX`, and runs the statement with the first radius that holds `k` rows. The result is the same as the full sort. See [Geospatial](../data-models/geospatial.md).

## Errors

| Code | Name | When |
|---|---|---|
| 1142 | (`42000`) | Missing `INDEX` (DDL) or `SELECT` (queries) on the object |
| 1227 | (`42000`) | `CREATE` or `DROP SEARCH ANALYZER` without the tenant-level privilege |
| 1046, 1049 | | No database selected; unknown database |
| 39820 | `ER_SPRIG_SEARCH_INDEX_NOT_FOUND` | The search index doesn't exist |
| 39821 | `ER_SPRIG_SEARCH_NO_INDEX_FOR_MATCH` | No search index on the table covers the `MATCH` columns |
| 39822 | `ER_SPRIG_SEARCH_QUERY_SYNTAX` | A query string, DDL option or analyzer definition can't be parsed |
| 39823 | `ER_SPRIG_SEARCH_UNSUPPORTED` | `WITH QUERY EXPANSION`, a placeholder in `AGAINST`, `FULLTEXT` DDL with `search.fulltext_ddl = reject`, or another unsupported form |
| 39824 | `ER_SPRIG_SEARCH_INDEX_NOT_READY` | The index is still building |
| 39825 | `ER_SPRIG_SEARCH_UNAVAILABLE` | No copy of a partition answered; retry |
| 39826 | `ER_SPRIG_SEARCH_WAIT_TIMEOUT` | The consistency wait passed `search.wait_timeout_ms` |
| 39827 | `ER_SPRIG_SEARCH_WINDOW_EXCEEDED` | More hits needed than `search.max_window` |
| 39828 | `ER_SPRIG_SEARCH_ANALYZER_UNKNOWN` | An analyzer, tokenizer or filter that doesn't exist |
| 39829 | `ER_SPRIG_SEARCH_FIELD_TYPE` | A field kind that doesn't fit the column or value |
| 39830 | `ER_SPRIG_SEARCH_INDEX_LIMIT` | The object already has `search.max_indexes_per_object` indexes |
| 39831 | `ER_SPRIG_SEARCH_NO_PLACEMENT` | No place may hold the index's copies |
| 39832 (warning) | `ER_SPRIG_SEARCH_STALE_IN_TXN` | A search inside a transaction that wrote the object reads committed data only, without the transaction's own writes |
| 39420 | `ER_SPRIG_STATEMENT_NOT_DISTRIBUTABLE` | MariaDB `FULLTEXT` relevance compared across shards (`fulltext_relevance`) |
| 39997 | `ER_SPRIG_EMBEDDING_FAILED` | An embedded column's declaration or change refused (see [Embedded columns](#embedded-columns)) |

## Related

- [Search](../data-models/search.md)
- [Vectors](../data-models/vectors.md)
- [Retrieval indexes](retrieval-indexes.md)
- [Automatic indexing](../performance/automatic-indexing.md)
- [EXPLAIN and workload](explain-and-workload.md)
