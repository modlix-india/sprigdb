---
title: Vectors
audience: [user, dba]
sidebar:
  order: 4
---

# Vectors

This page covers embeddings: storing them, computing distances, and finding the nearest ones.

> **On SprigDB's own storage engine** (every database created since the engine replaced MariaDB), `VECTOR(n)` columns and `VECTOR INDEX`, [embedded columns](#embedded-columns) and `AI_EMBED`, `$vectorSearch` on MongoDB collections, and the Vectors API all work. The functions `VEC_DISTANCE_COSINE(a, b)`, `VEC_DISTANCE_EUCLIDEAN(a, b)`, `VEC_FromText('[...]')` and `VEC_ToText(v)` also take binary strings of little-endian 32-bit floats. Two vectors of different lengths give `NULL`, and so does the cosine distance of a zero vector; a binary string that isn't a whole number of floats is error 4206, and text that isn't a JSON array of numbers error 4205.

Some sections also describe SprigDB's earlier MariaDB-based layout, where vectors are MariaDB rows with MariaDB's vector index (an HNSW graph); they say so. Sections marked "on the storage engine" say what differs there, and `$vectorSearch` on engine collections is described [below](#on-the-storage-engine).

Your application can create embeddings with the model of its choice and store them as arrays of 32-bit floats. Or a SQL table can declare an [embedded column](#embedded-columns), which SprigDB fills itself with its bundled embedding model.

## How vectors are stored

In the earlier layout, every form of vector is MariaDB rows:

| Where the vector lives | What MariaDB holds | Index |
|---|---|---|
| A column of a SQL table | Your table, with a `VECTOR(n)` column | MariaDB's `VECTOR INDEX` on the column, if you create one |
| A field of a MongoDB document | The collection's table; the vector is a numeric array inside the document's JSON | A hidden side table with a `VECTOR INDEX`, once the collection holds 1,000 vectors |
| A standalone vector index (Vectors API) | One table per index, named after the index: `id`, `v VECTOR(n)`, and the item's metadata stored as a document | MariaDB's `VECTOR INDEX`, built at creation, automatically once the index is large enough, or never |

Vectors are 32-bit floats. MariaDB computes two distances:

| Distance | MariaDB function | Value |
|---|---|---|
| Euclidean | `VEC_DISTANCE_EUCLIDEAN` | The straight-line distance |
| Cosine | `VEC_DISTANCE_COSINE` | 1 − cosine similarity, from 0 (same direction) to 2 (opposite) |

The MongoDB and Vectors API forms also accept **`dotProduct`**, as MongoDB Atlas does. A dot product of unit vectors orders results the same way as cosine, so SprigDB searches a `dotProduct` index with the cosine distance. The Vectors API stores each vector scaled to length 1, and refuses a zero vector, which has no direction.

### Approximate and exact search

An **exact** search computes the distance to every candidate row and returns the true nearest neighbours. An **approximate** search walks the HNSW graph and reads only a bounded set of candidates, so it is much faster on large data but can miss a neighbour. The share of the true top k that an approximate search finds is its *recall*.

SprigDB never returns a wrong result from an approximate search: candidates read from a graph are re-ranked by their exact distance, and filters are rechecked on the stored data. What an approximate search can do is miss a row, which lowers recall.

The graph has two parameters:

| Parameter | Where you set it | Meaning |
|---|---|---|
| `M` | `VECTOR INDEX ... M=16`, or `m` in the Vectors API | Links per node in the graph, 3 to 200. Larger values give better recall and a larger graph. |
| `ef` | MariaDB's `mhnsw_ef_search` session variable, or `numCandidates` and `num_candidates` | Candidates read per search. Larger values give better recall and slower searches. |

## SQL tables

`VECTOR(n)`, `VECTOR INDEX`, the `VEC_*` functions and `IGNORE INDEX` pass through both SQL personas unchanged, on port 3306 and port 3307. You write MariaDB's vector SQL as you would against MariaDB.


```sql test
CREATE TABLE products (
  id        BIGINT PRIMARY KEY,
  title     VARCHAR(200) NOT NULL,
  category  VARCHAR(40)  NOT NULL,
  embedding VECTOR(4)    NOT NULL,
  VECTOR INDEX (embedding) M=16 DISTANCE=cosine
);

INSERT INTO products VALUES
  (1, 'Trail running shoe', 'shoes', VEC_FromText('[0.12, 0.80, 0.05, 0.31]')),
  (2, 'Road running shoe',  'shoes', VEC_FromText('[0.10, 0.75, 0.10, 0.40]')),
  (3, 'Rain jacket',        'coats', VEC_FromText('[0.90, 0.05, 0.40, 0.02]'));

SELECT id, title
FROM products
WHERE category = 'shoes'
ORDER BY VEC_DISTANCE_COSINE(embedding, VEC_FromText('[0.11, 0.78, 0.07, 0.35]'))
LIMIT 10;
```

```text output
id	title
1	Trail running shoe
2	Road running shoe
```

A second sort key turns the graph off, so this search is exact:

```sql test
SELECT id
FROM products
ORDER BY VEC_DISTANCE_EUCLIDEAN(embedding, VEC_FromText('[0.90, 0.05, 0.40, 0.02]')), id
LIMIT 1;
```

```text output
id
3
```

MariaDB's own rules apply:

- A `VECTOR` column holds up to 16,383 dimensions.
- A table has at most one `VECTOR INDEX`, and its column must be `NOT NULL`.
- `DISTANCE` is `euclidean` (the default) or `cosine`.
- The index serves only `ORDER BY VEC_DISTANCE_<metric>(column, constant) LIMIT n`, ascending, with the index's own metric. A second sort key, or the other metric, makes MariaDB compute exact distances instead.
- `SET SESSION mhnsw_ef_search = 200` raises the candidates read per search for your session.
- To force an exact search on an indexed table, add `IGNORE INDEX (<index name>)` after the table name. On the storage engine a `USE INDEX` or `FORCE INDEX` list that leaves the vector index out does the same (other than `FOR GROUP BY`).

On the MySQL persona (port 3306), MySQL 8.4 has no vector type, so a `VECTOR(n)` column travels in result sets as a binary `VARBINARY` value without a type name: `4 × n` bytes, one little-endian 32-bit float per dimension. Use `VEC_ToText(embedding)` when you want the text form.

### Row-level security

A [row policy](../security/row-level-security.md) on a vector-indexed table is part of the search's `WHERE`, so it filters rows before the ranking. `LIMIT 5` returns the five nearest rows the user may see, not five rows of which some are then hidden.

### Hybrid search in SQL

To rank rows by a full-text search and a vector search together, order by `SPRIG_HYBRID`. It takes a `MATCH ... AGAINST` on a `FULLTEXT` key of the table, a `VEC_DISTANCE_COSINE` or `VEC_DISTANCE_EUCLIDEAN` of a vector column to a constant, and optional settings as a JSON string. This is a SprigDB extension: MariaDB and MySQL have no hybrid search.

```sql
CREATE TABLE articles (
  id        BIGINT PRIMARY KEY,
  category  VARCHAR(40) NOT NULL,
  body      TEXT        NOT NULL,
  embedding VECTOR(4)   NOT NULL,
  FULLTEXT KEY ft (body),
  VECTOR INDEX (embedding) DISTANCE=cosine
);

SELECT id,
       SPRIG_HYBRID(MATCH (body) AGAINST ('late delivery refund'),
                    VEC_DISTANCE_COSINE(embedding, VEC_FromText('[0.11, 0.78, 0.07, 0.35]'))) AS score
FROM articles
WHERE category = 'support'
ORDER BY score DESC
LIMIT 10;
```

How it ranks:

- Each search makes a list of up to 100 rows (`candidates`, or `LIMIT` + `OFFSET` if larger): the text list holds rows whose `MATCH` value is above 0, best first; the vector list holds the nearest rows by exact distance. Ties go by primary key.
- Both lists hold only rows your `WHERE` keeps, read at your statement's snapshot. A [row policy](../security/row-level-security.md) is part of the `WHERE`, so a user bound by one gets ranks and scores from the rows they may see.
- By default the lists are fused by reciprocal rank: a row scores `1 / (60 + rank)` for each list it's in. With `"fusion": "score"` the score is the average of the vector score (cosine `(1 + cos) / 2`, Euclidean `1 / (1 + d)`) and the sigmoid of the text score.
- Only rows from at least one list come back. Ties in the fused score go by primary key.

The settings string can hold `fusion` (`"rrf"` or `"score"`), `vector_weight` and `text_weight` (0 to 1,000,000, default 1 each), `candidates` (1 to 10,000, default 100), `rrf_k` (default 60) and `exact` (`true` reads every row for the vector list instead of the vector index):

```sql
ORDER BY SPRIG_HYBRID(MATCH (body) AGAINST ('late delivery'),
                      VEC_DISTANCE_COSINE(embedding, VEC_FromText('[0.11, 0.78, 0.07, 0.35]')),
                      '{"fusion": "score", "vector_weight": 2}') DESC
LIMIT 10
```

The vector list comes from the table's `VECTOR INDEX` when its graph is ready. Every row is read instead when the graph isn't ready or gives fewer rows than asked, inside a transaction that has changed rows, or when the `WHERE` keeps too few of the nearest rows. Only the rows returned are read again for the result, by primary key. `SPRIG_HYBRID` must be the only `ORDER BY` key, descending, with a `LIMIT`, on one table (it may also appear in the select list). Ties are broken by primary key, so another sort key after it isn't accepted. `LIMIT 0` returns no rows without searching. Anywhere else, with a join, with another `ORDER BY` key, with `SQL_CALC_FOUND_ROWS` (the statement holds only the fused rows, so `FOUND_ROWS()` couldn't count the rest), with `FOR UPDATE` or `LOCK IN SHARE MODE` or inside a `SERIALIZABLE` transaction (the searches would lock every candidate they read, not just the rows returned), or with a `WHERE` that calls `RAND()` or assigns a variable, the statement fails with error 39960 ("This statement can't run on the storage engine yet", naming the reason). A prepared statement fails the same way at `PREPARE`, except inside a `SERIALIZABLE` transaction, which is known only at each `EXECUTE`. A `LIMIT` + `OFFSET` or `candidates` above 10,000 fails with 39738, and malformed settings with 1210.

Both indexes follow the latest commits. Under `REPEATABLE READ`, a row deleted or changed after your transaction's snapshot was taken can be missing from both lists, though your snapshot still sees its old version. The search may then miss it, but it never returns a row your snapshot doesn't hold.

### Automatic vector indexes

[Automatic indexing](../performance/automatic-indexing.md) watches for repeated `ORDER BY VEC_DISTANCE_*(column, ...) LIMIT n` queries on a `NOT NULL` vector column without an index. It then proposes a `VECTOR INDEX` with the queries' metric and `M=8` (or `M=16` on tables of a million rows or more). An HNSW index turns exact answers into approximate ones, so this is governed separately from B-tree indexes:

| Setting | Default | Meaning |
|---|---|---|
| `auto_index.vector_ann` | `recommend` | `on`, `approve`, `recommend` or `off` for vector indexes on SQL tables |
| `auto_index.vector_min_recall` | `0.95` | Recall at k a candidate index must reach, measured against exact answers, before it is accepted |

Neither setting is registered in this release: automatic vector indexes aren't built on the storage engine yet.

### Sharded tables

Each statement runs through your session and the router. When a table is split across shards, each shard keeps its own slice of rows and its own graph, answers `ORDER BY distance LIMIT n` on its own, and the gateway merges the results by distance. Every shard is asked for the full `n`, because the nearest rows may all sit on one shard. With exact search on every shard the merged answer is exact; with approximate search, recall across shards is about the recall of each shard's graph.

## Embedded columns

An embedded column is a `VECTOR(n)` column declared as the embedding of an expression over its row. SprigDB fills it after every insert and update, fills the rows that were there before it was declared, and embeds everything again when you change the model or the expression. Your application writes only the text.

```sql test
CREATE TABLE items (
  id          BIGINT PRIMARY KEY,
  name        VARCHAR(200),
  description TEXT,
  embedding   VECTOR(384)
    GENERATED BY EMBEDDING(CONCAT_WS(' ', name, description))
    USING MODEL 'local:bge-small'
);

INSERT INTO items (id, name, description) VALUES
  (1, 'Trail runner', 'Light red running shoes with a grippy sole'),
  (2, 'Road racer', 'Fast running shoes for the road'),
  (3, 'Cast iron pan', 'A heavy frying pan for the stove');
```

A moment later every row has its vector:

```sql test
SELECT SLEEP(10) INTO @waited;
SELECT id, embedding IS NOT NULL AS filled FROM items ORDER BY id;
```

```text output
id	filled
1	1
2	1
3	1
```

On a table that exists, add the column with `ALTER TABLE`:

```sql
ALTER TABLE items ADD COLUMN embedding VECTOR(384)
  GENERATED BY EMBEDDING(CONCAT_WS(' ', name, description))
  USING MODEL 'local:bge-small';
```

The model `local:bge-small` is bundled with SprigDB: BAAI's bge-small-en-v1.5, 384 dimensions, English. It runs inside SprigDB's own processes, so your rows never leave SprigDB. An operator may add other local aliases in `ai.embedding_models`, but each one runs the same bundled model, so it must say `"dimensions": 384`; while the setting has a local alias of other dimensions, declarations are refused (39997) until it is fixed. The full syntax and its rules are in [Search and vectors in SQL](../sql/search-and-vectors.md#embedded-columns).

### How the column is filled

- **After the write.** The node that holds the table follows its change log and embeds each new or changed source, usually within a second or two. Until then the column is `NULL`, so a search should skip unfilled rows: `WHERE embedding IS NOT NULL`. Your statement never waits for the model.
- **Only when the source changes.** SprigDB keeps a hash of the text it embedded with each row. An update that leaves the source as it was costs nothing. A source that becomes `NULL` or blank makes the vector `NULL`. A deleted row's vector goes with the row.
- **Existing rows.** Declaring the column on a table with rows starts a backfill that embeds them in key order, at most `ai.embedding.backfill_rows_per_s` rows a second (500 by default), while new changes are embedded as they come.
- **How fast, in practice.** The bundled model runs on the node's CPU, and it is usually the limit, not the setting: about 0.13–0.17 CPU-seconds for a row of about 50 words, so roughly 30 rows a second on an 8-core node (measured on Arm server cores). A backfill of 100,000 such rows takes about an hour, a million rows most of a working day; shorter values go faster. The node keeps serving statements meanwhile.
- **Keeping the model's CPU in check.** The model uses every core it sees. To leave cores for statements, start the node with `RAYON_NUM_THREADS` and `CANDLE_NUM_THREADS` set (half the cores, say): on 8 cores, `4` and `4` kept the same backfill speed with a third less CPU, and point reads stayed at their idle latency during the backfill. Both are read when the process starts.
- **Existing rows.** Declaring the column on a table with rows starts a backfill that embeds them in key order, at most `ai.embedding.backfill_rows_per_s` rows a second (500 by default), while new changes are embedded as they come.
- **Exactly once, across restarts.** SprigDB records how far it has read the change log, and how far the backfill got, only after its writes commit, and writes a vector only if the row's source is still the one it embedded. After a restart (or a `kill -9`) it reads the last changes again and passes over the rows it had already written; a row changed again meanwhile gets the vector of its newest source.
- **A background check.** Once the column is filled, SprigDB also rereads its rows slowly (at a tenth of `ai.embedding.backfill_rows_per_s`, resting a minute after each pass) and embeds any row whose vector isn't its current source's, so a change that was missed is embedded late rather than never.
- **Whose rights.** The column is filled as the user who declared it, with that user's privileges on the table (`SELECT` and `UPDATE`), and every row is filled whatever row-level security policies say; readers' own policies apply when they read it. So on a table with row-level security, only a user its policies don't limit (`BYPASS RLS`, an administrator, or exempt from the table's policies) can declare one (39997). If the declarer is dropped, loses the privileges or becomes limited by a policy, the column stops until that is fixed.
- **Not a change of the row.** Filling the vector fires none of the table's triggers or validations and doesn't move `ON UPDATE CURRENT_TIMESTAMP` columns. `CHECK`, `NOT NULL`, foreign keys and unique keys still apply.
- **A row that can't be filled** (a constraint refuses it, say) is passed over and tried again later; the other rows are filled.
- **Long inputs.** A source is cut to `ai.embedding.max_input_bytes` (64 KiB) and to the model's 512 tokens, or fewer with `WITH (max_input_tokens = n)`.

On the storage engine the column is a `VECTOR(n) NULL` column (`n` little-endian 32-bit floats), and `SHOW CREATE TABLE`, `DESCRIBE` and `information_schema` show it as `vector(n)`. Beside it are two hidden columns, `_sprig_emb_<column>_src` and `_sprig_emb_<column>_hash`, that `SELECT *`, `DESCRIBE`, `information_schema` and change feeds leave out.

A column declared before the engine had the `VECTOR` type is stored as `VARBINARY(4n)`, with the same bytes. SprigDB switches it to `VECTOR(n)` in place by itself on a table of up to 50,000 rows, soon after the upgrade. On a larger table it switches when you run the statement yourself, or when the column's next generation (below) replaces it:

```sql
ALTER TABLE items MODIFY COLUMN embedding VECTOR(384);
```

The switch checks every row and holds the table's other statements while it runs, so choose a quiet moment for a large table. A row whose stored bytes aren't a vector of `n` finite floats is set to `NULL` and embedded again, unless a client changed it meanwhile. If more than a tenth of the stored values aren't vectors, SprigDB changes none of them: the column stays `VARBINARY`, and `SHOW EMBEDDED COLUMNS` shows it as `failed`, with the count in its error. Fix or clear those values, or declare the column again (below), and the switch is tried again within 30 minutes.

SprigDB doesn't switch a column by itself in two more cases, and the column keeps working as before: when row-level security limits its declarer on the table (the switch would read past the policies), and when its model alias is a local one declared with other dimensions than the bundled model's 384 (earlier builds accepted that; the vectors are the bundled model's all the same). `SHOW EMBEDDED COLUMNS` says why in the second case; declare the column again with `local:bge-small` and `VECTOR(384)` to fix it.

Open change feeds on the table get one `ddl` event for the switch, like any definition change, and go on. The switch sends no row events.

### Searching

The column is an ordinary `VECTOR` column. Embed the query with the same model and order by distance:

```sql
SELECT id, name
FROM items
WHERE embedding IS NOT NULL
ORDER BY VEC_DISTANCE_COSINE(embedding, VEC_FromText(?))
LIMIT 10;
```

`AI_EMBED('text')` gives a query's embedding from the same model inside SQL (see [AI functions](../sql/ai-functions.md)). Any row's vector works as a query too, here to find the items nearest the trail runner:

```sql test
SET @q = (SELECT embedding FROM items WHERE id = 1);
SELECT id, name
FROM items
WHERE embedding IS NOT NULL AND id <> 1
ORDER BY VEC_DISTANCE_COSINE(embedding, @q)
LIMIT 2;
```

```text output
id	name
2	Road racer
3	Cast iron pan
```

The model's vectors have length 1, so cosine distance is the one to use. On the storage engine an embedded column can carry a `VECTOR INDEX`, although it is `NULL` until filled (other vector columns in an index must be `NOT NULL`):

```sql
ALTER TABLE items ADD VECTOR INDEX items_embedding (embedding) DISTANCE=cosine;

SELECT id, name FROM items
WHERE embedding IS NOT NULL
ORDER BY VEC_DISTANCE(embedding, VEC_FromText(?))
LIMIT 10;
```

`VEC_DISTANCE` takes the index's distance, and `ORDER BY ... LIMIT` reads the index's graph (`EXPLAIN` shows the index). Rows not filled yet aren't in the graph, so the graph's answers leave them out; an exact search (no index, or another distance) puts their `NULL` distances first unless you filter them out as above. A new generation's switch keeps the index (its name, `M`, `DISTANCE` and `IGNORED`, not a comment on it), and the graph is built again over the new vectors. On a sharded table of the earlier layout each shard answers and the gateway merges the results, as for any vector column.

### Changing the model or the source

Declare the column again with `MODIFY COLUMN`, alone in its statement. A new source, model or token cap starts a new generation of the column:

```sql
ALTER TABLE items MODIFY COLUMN embedding VECTOR(384)
  GENERATED BY EMBEDDING(CONCAT_WS(' ', name, description))
  USING MODEL 'local:bge-small';
```

- **While it fills,** readers keep seeing the current vectors, and changes to the rows are followed in both generations. When every row has its new vector, SprigDB switches the column over in one step: a query sees all old vectors or all new ones, never a mix. `SHOW CREATE TABLE` prints the new clause from then on.
- **If the new generation fails** (for example, the user who declared it can't `UPDATE` the table), the current one stays as it is and is still kept up to date. The new one is tried again every minute, or at once when you declare it again.
- **To give it up,** declare the current clause again. Declaring the same clause as the new generation's changes nothing.
- **Privileges:** `ALTER` on the table. The new generation is filled as the user who declared it, who then becomes the column's declarer.

### Seeing a column's state

```sql
SHOW EMBEDDED COLUMNS [FROM db] [LIKE 'table pattern'];
```

One row per generation of each embedded column of the tables you may `SELECT`:

| Column | Meaning |
|---|---|
| `Table`, `Column` | The embedded column |
| `Generation` | 1 at the declaration; each new model or source raises it |
| `Current` | `YES` for the generation readers see, `NO` for a new one being filled |
| `Model`, `Source` | The declaration |
| `State` | `declaring` (its `ALTER TABLE` is still adding the column; declaring the column again meanwhile is refused with 39997 until that statement has ended), `backfilling` (rows are being filled), `ready` (every row filled; changes are followed) or `failed` |
| `Rows_embedded`, `Rows_failed` | Rows filled, and rows passed over because filling them failed (tried again later) |
| `Error` | Why the generation failed, or why a row was last passed over |

The same rows, for every database you can see, are in `information_schema.SPRIG_EMBEDDED_COLUMNS` (`TABLE_SCHEMA`, `TABLE_NAME`, `COLUMN_NAME`, `GENERATION`, `IS_CURRENT`, `MODEL`, `SOURCE`, `STATE`, `ROWS_EMBEDDED`, `ROWS_FAILED`, `ERROR`). Read it in a statement of its own, not in a view, routine or prepared statement.

- **A long `ALTER TABLE ... ADD COLUMN`.** On a large table the `ALTER` can take minutes. If your client goes away meanwhile, the column is still filled once the `ALTER` finishes. If the `ALTER` was stopped (`KILL`, a restart) and never finished, the column isn't there; run the statement again.
- **A column listed as `failed` with "its declaration didn't finish"** has its hidden columns but no record, for example from an older version. Declare it again with `MODIFY COLUMN ... GENERATED BY EMBEDDING` and the model it shows, and it is filled.
- **Change feeds.** Filling the column, or a new generation of it, isn't a change of your rows: change feeds, Kafka change topics, sinks and change triggers get no event for it. A change you make still has its event, with the vector column as it was and none of the hidden columns.

### What you can't do

- Change the column with `CHANGE`, `RENAME COLUMN`, `ALTER COLUMN`, or `MODIFY` without the embedding clause (39997). Change its model or source with `MODIFY COLUMN ... GENERATED BY EMBEDDING`.
- Declare an embedded column on a table without a primary key, or whose primary key is a floating-point, `JSON` or `BIT` column (39997).
- Make a `TEMPORARY` copy of such a table with `CREATE TEMPORARY TABLE ... LIKE` (39997). A plain `CREATE TABLE ... LIKE` copy gets embedded columns of its own, filled like a new table.
- Embed something that isn't a function of the row, such as `RAND()`, `NOW()`, `USER()`, a variable or a subquery (39997).
- Use a provider's embedding model or `ON CHANGE SYNC`: neither is available yet (39997).

Writing to the column yourself is allowed, but SprigDB replaces what you wrote with the model's vector of the row's source within seconds.

The column is a visible column like any other, so an `INSERT` without a column list must give it a value: name your columns, or give `NULL` for it.

### Settings and metrics

| Setting | Default | Scopes | Meaning |
|---|---|---|---|
| `ai.embedding_models` | the bundled model | global | Model aliases offered to `USING MODEL`, a JSON object of alias to `{provider, model, dimensions}`. `provider` `local` is the bundled model. |
| `ai.embedding.backfill_rows_per_s` | `500` | tenant, global | Existing rows a column's backfill embeds per second at most |
| `ai.embedding.rows_per_s` | `2000` | tenant, global | Rows one column embeds per second at most, changes and backfill together |
| `ai.embedding.batch_rows` | `64` | global | Inputs sent to the model at once |
| `ai.embedding.max_input_bytes` | `65536` | global | Source bytes embedded at most |

SprigDB finds the model in `docs.model_dir`, the same directory the docs search uses.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `sprig_ai_embedding_rows_total` | counter | `model`, `result` | Rows handled: `embedded`, `cleared`, `skipped` (already current), `superseded` (changed again first) |
| `sprig_ai_embedding_seconds` | histogram | `model` | Time of one model batch |
| `sprig_ai_embedding_backlog` | gauge | none | Changed rows read and not yet written, in this process |

## Retrieval indexes

When the text to search is long (articles, tickets, manuals), one vector per row isn't enough: a retrieval index cuts each row's text into chunks, embeds every chunk with the bundled model, indexes the chunks for full-text search too, and keeps them in step with the table. `RETRIEVE()` then searches by meaning and by keywords at once and returns the best chunks with their rows' keys, only from rows the caller may read:

```sql
CREATE RETRIEVAL INDEX kb ON articles (body) TITLE title FILTERS (product);

SELECT id, chunk, score
FROM RETRIEVE(kb, 'how do I reset my password', 5, 'product = ''app''')
ORDER BY `rank`;
```

The same search is `POST /v1/databases/{database}/retrieval/{index}:search` over REST. See [Retrieval indexes](../sql/retrieval-indexes.md).

## MongoDB collections

MongoDB clients search vectors the way MongoDB Atlas does: create a search index of type `vectorSearch`, then use the `$vectorSearch` aggregation stage. See [MongoDB](../connect/mongodb.md) for connecting, and [Documents](documents.md) for how documents are stored.

### On the storage engine

Collections stored on SprigDB's storage engine take the same commands and stage, with these differences from the rest of this section, which describes the earlier MariaDB layout:

- **Definitions.** An index may have up to 16 `vector` fields and any number of `filter` fields, and a collection up to 4 `vectorSearch` indexes (39740 past that). `indexingMethod: "flat"` makes a field exact-only. `hnswOptions` (`maxEdges` 16 to 64, `numEdgeCandidates` 100 to 3200) shape the graph. `quantization` is checked and kept, but the graph holds 32-bit floats and results are ranked exactly. `nestedRoot`, automated-embedding fields and full-text `search` indexes fail with 39662. The definition is kept with the collection, together with its checked form, so a later SprigDB version reads an existing index the way it was accepted.
- **Index commands.** `updateSearchIndex` and `dropSearchIndex` take `name`, `id`, or both. Given both, they must name the same index: otherwise `updateSearchIndex` fails with 27 `IndexNotFound` and `dropSearchIndex` drops nothing. `updateSearchIndex` keeps the index's `id` and builds its graph again from the documents.
- **Exact and approximate search.** A search is exact (every document the filter and your row policies pass, ranked by exact distance) with `exact: true`, for a `flat` field or a `dotProduct` field under `sprigDotProduct: "raw"`, inside a transaction or a `snapshot` read, and while the index has no graph ready on the node. Otherwise the graph gives `numCandidates` candidates (20 x `limit` when you leave it out, at most 10,000). They are read back in the query's own snapshot, checked against the filter and your row policies, and ranked by the exact distance of their stored vectors. When too few pass, it asks for four times as many, up to 10,000, then finishes exactly. A graph that is behind your writes can cost recall, never a wrong document or score.
- **Where graphs live.** A collection's graphs are kept on the node that leads its tenant's data. Another node answers the same searches exactly. After the lead moves, the new node answers exactly at once and from its own graph once that is built. A graph the node had to drop to save memory comes back from its file when memory frees up; searches are exact until then. Each node checks its graphs against the collections once a minute and drops those whose index was dropped or changed, wherever that command ran.
- **Listings.** `$listSearchIndexes` reports `BUILDING` while a graph is built (searches still answer, exactly) and `READY` after. When this node searches the index exactly, `message` says why, in a fixed text: this node doesn't lead the collection, the graph was paged out to save memory, or its build failed. The cause of a failure is in the node's log, never in the listing.
- **Stages.** `$vectorSearch` must be the first stage (40602). It works inside `$unionWith`, but not in a `$lookup` sub-pipeline (51047) or a `$facet` branch (40600). Creating, changing and dropping search indexes are not change-stream events.

### Create a vector index

```js
db.runCommand({
  createSearchIndexes: "events",
  indexes: [{
    name: "vx",
    type: "vectorSearch",
    definition: {
      fields: [
        { type: "vector", path: "embedding", numDimensions: 8, similarity: "cosine" },
        { type: "filter", path: "cat" }
      ]
    }
  }]
})
```

| Field | Meaning |
|---|---|
| `name` | The index name, unique per collection. Defaults to `default`. |
| `type` | `vectorSearch`. (`search` creates a [full-text index](search.md).) |
| `definition.fields` | Exactly one field of `type: "vector"`, and any number of `type: "filter"` fields |
| `path` | A dotted path in the document |
| `numDimensions` | A whole number from 1 to 8192 |
| `similarity` | `euclidean`, `cosine` or `dotProduct` |

A document is searchable when its `path` holds an array of numbers of exactly `numDimensions` elements. Other documents, including those without the field, are left out of vector searches.

The other index commands work as in Atlas:

| Command | Behaviour |
|---|---|
| `listSearchIndexes`, `$listSearchIndexes` | Lists vector and full-text indexes. A new vector index reports `status: "BUILDING"` and `queryable: false` while it is built in the background; meanwhile `$vectorSearch` on it still answers, by an exact search. It then reports `"READY"` and `queryable: true`. |
| `updateSearchIndex` | Replaces the definition. Fails with 27 `IndexNotFound` when the index doesn't exist. |
| `dropSearchIndex` | Drops the index. Dropping an index that doesn't exist succeeds. Dropping the collection drops its search indexes too, so an index of the same name can be created again after `drop()`. |

Creating an index whose name exists with the same definition succeeds and does nothing. With a different definition it fails with 68 `IndexKeySpecsConflict`. A malformed definition fails with 2 `BadValue`.

### Search with `$vectorSearch`

```js
db.events.aggregate([
  { $vectorSearch: {
      index: "vx",
      path: "embedding",
      queryVector: [0.12, -0.40, 0.88, 0.05, 0.31, -0.27, 0.66, 0.10],
      numCandidates: 100,
      limit: 10,
      filter: { cat: { $eq: 2 } }
  } },
  { $project: { _id: 1, score: { $meta: "vectorSearchScore" } } }
])
```

| Field | Required | Meaning |
|---|---|---|
| `index` | yes | The `vectorSearch` index. An index that doesn't exist returns no documents, as in Atlas. |
| `path` | yes | Must be the index's vector field. |
| `queryVector` | yes | An array of numbers, or a BSON vector (`BinData` subtype 9) of `float32` or `int8` values, with the index's dimensions. Packed-bit vectors are refused. |
| `limit` | yes | Documents to return; a positive whole number. |
| `numCandidates` | unless `exact` is true | Candidates read from the graph: at least `limit` and at most 10,000. |
| `exact` | no | `true` for an exact search. `numCandidates` isn't allowed with it. |
| `filter` | no | A MongoDB query on fields declared as `filter` fields in the index |

`$vectorSearch` must be the first stage of the pipeline. The rest of the pipeline runs as usual on the documents it returns.

`{ $meta: "vectorSearchScore" }` gives Atlas's score, from 0 to 1, higher is nearer:

| Similarity | Score from the distance `d` |
|---|---|
| `euclidean` | `1 / (1 + d)` |
| `cosine`, `dotProduct` | `1 − d / 2`, which equals `(1 + cosine similarity) / 2` |

### Exact and approximate search on collections

- **Exact** searches run inside MariaDB: the distance of every document whose path holds a valid vector, ordered and cut by `limit`. A collection with fewer than 1,000 vectors, or a search with `exact: true`, is always searched this way. When the filter translates exactly to SQL it is pushed into the statement; otherwise documents are read in pages and the filter is checked on each.
- **Approximate** searches start once the index covers 1,000 vectors. SprigDB keeps a hidden side table per vector index with MariaDB's HNSW index (`M=16`, cosine for `cosine` and `dotProduct`, euclidean for `euclidean`). The search reads `numCandidates` nearest ids from the graph, reads those documents, checks the filter, and ranks them by their exact distance. When the filter leaves fewer than `limit` documents, it reads four times as many candidates, up to 10,000.

The side table is brought up to date when it is searched, not on each write: before an approximate search, documents written since the last update are copied in, at most once a second per gateway, and once a minute rows of deleted documents are removed. Approximate results can therefore be about a second behind your writes, as Atlas Vector Search is eventually consistent. A stale row can only cost recall; it never returns a document that doesn't match, because each candidate is read again from the collection.

`updateSearchIndex` and `dropSearchIndex` remove the side table; the next search builds it again from the documents. Side tables move with their database when a tenant moves.

Documents whose encoded `_id` is longer than 254 bytes don't enter the graph (MariaDB limits a vector index's primary key), so only exact searches find them.

### Hybrid search with `$rankFusion` and `$scoreFusion`

To combine a vector search with a full-text search, use MongoDB 8's `$rankFusion` (reciprocal rank fusion) or `$scoreFusion`. Each input pipeline runs on its own, and the results are fused by `_id`:

```js
db.events.aggregate([
  { $rankFusion: {
      input: { pipelines: {
        semantic: [ { $vectorSearch: { index: "vx", path: "embedding",
                        queryVector: queryVec, numCandidates: 100, limit: 20 } } ],
        keywords: [ { $search: { index: "default",
                        text: { query: "late delivery", path: "notes" } } }, { $limit: 20 } ]
      } },
      combination: { weights: { semantic: 2, keywords: 1 } },
      scoreDetails: true
  } },
  { $project: { notes: 1, score: { $meta: "score" }, details: { $meta: "scoreDetails" } } }
])
```

`$rankFusion` scores each document as the sum of `weight / (60 + rank)` over the pipelines that return it. `$scoreFusion` normalises each pipeline's scores (`input.normalization`: `none`, `sigmoid` or `minMaxScaler`) and combines them with `combination.method` `avg` or an `expression`. See [Full-text search](search.md) for `$search`.

## Standalone vector indexes (Vectors API)

A standalone vector index holds items that aren't rows of one of your tables: each item has an id, a vector, optional metadata (a JSON document you can filter on) and, optionally, a location. You manage it over REST or gRPC with the `sprig.v1.Vectors` service. Every call runs in your own session, so your privileges apply. See [REST and gRPC](../connect/rest-and-grpc.md) for logins and tokens.

| Method | Path | Operation |
|---|---|---|
| POST | `/v1/databases/{database}/vectorIndexes` | `Vectors.CreateIndex` |
| GET | `/v1/databases/{database}/vectorIndexes/{index}` | `Vectors.GetIndex` |
| DELETE | `/v1/databases/{database}/vectorIndexes/{index}` | `Vectors.DropIndex` |
| POST | `/v1/databases/{database}/vectorIndexes/{index}:upsert` | `Vectors.Upsert` |
| POST | `/v1/databases/{database}/vectorIndexes/{index}:delete` | `Vectors.Delete` |
| POST | `/v1/databases/{database}/vectorIndexes/{index}:search` | `Vectors.Search` |

gRPC clients call the same operations on the same port; the messages have the same fields as the JSON bodies below.

**On the storage engine** the Vectors API works as described here: the index is an engine table with a `VECTOR(n)` column, and its graph (`ann_mode` `on`, or an accepted `auto` graph) is the table's `VECTOR INDEX`, which SprigDB keeps in step with every write and replicates with the table. A search with `exact: true` never reads the graph.

**Who may call what.** The index's table privileges decide: `GetIndex` and `Search` need `SELECT` on it, `Upsert` needs `INSERT` and `UPDATE`, `Delete` needs `DELETE`, `CreateIndex` needs `CREATE`, and `DropIndex` needs `DROP`. A user who can't see the table, and every other tenant, gets 39735 (no such index). Row-level security policies on the table apply to searches.

### Create an index

```sh
curl -u 'acme.app:<password>' -H 'Content-Type: application/json' \
  -X POST http://localhost:8080/v1/databases/shop/vectorIndexes \
  -d '{"index": "product_embeddings", "dimensions": 4, "similarity": "cosine", "ann_mode": "auto", "geo": true}'
```

```json
{"database": "shop", "index": "product_embeddings", "dimensions": 4, "similarity": "cosine",
 "m": 16, "ann_mode": "auto", "ann_state": "none", "geo": true, "recall": 0.0, "rows": "0"}
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `index` | string | required | 1 to 64 letters, digits or underscores, not starting with `__sprig` |
| `dimensions` | integer | required | 1 to 16,383 |
| `similarity` | string | `euclidean` | `euclidean`, `cosine` or `dotProduct` |
| `m` | integer | `vector.default_m` (16) | The graph's `M`, kept between 3 and 200 |
| `ann_mode` | string | `auto` | When the graph exists: `auto`, `on` or `off` (see below) |
| `geo` | boolean | `false` | Items carry a location you can filter on |

The index is a table `<database>.<index>`. The database is created if it doesn't exist. A name already in use fails with MariaDB's error 1050. `GetIndex` returns the same fields, with `rows` counting the items and `recall` the recall measured when the graph was last validated.

### Add, replace and delete items

```sh
curl -u 'acme.app:<password>' -H 'Content-Type: application/json' \
  -X POST http://localhost:8080/v1/databases/shop/vectorIndexes/product_embeddings:upsert \
  -d '{"items": [
        {"id": "cDAwMQ==", "vector": [0.3, -0.2, 0.9, 0.1],
         "metadata": {"cat": 1, "name": "p1"},
         "location": {"latitude": 19.07, "longitude": 72.87}}
      ]}'
```

```json
{"upserted": "1"}
```

| Item field | Meaning |
|---|---|
| `id` | The item's id, base64-encoded bytes (1 to 254 bytes). An existing id is replaced. |
| `vector` | The vector, with the index's dimensions. NaN and infinities are refused. |
| `metadata` | A JSON object (MongoDB Extended JSON accepted), or the same as a JSON string. Stored as a document, so filters use MongoDB's rules. |
| `location` | `{"latitude": ..., "longitude": ...}` in degrees, for `geo` indexes |

Items are written 200 rows per statement. One call takes at most 10,000 items, and a `Delete` at most 10,000 ids; a longer list fails with 39738 and writes nothing, so send it as several calls. The request body is also limited by `api.max_request_bytes` (16 MiB). To delete items, send their ids:

```sh
curl -u 'acme.app:<password>' -H 'Content-Type: application/json' \
  -X POST http://localhost:8080/v1/databases/shop/vectorIndexes/product_embeddings:delete \
  -d '{"ids": ["cDAwMQ=="]}'
```

```json
{"deleted": "1"}
```

### Search

```sh
curl -u 'acme.app:<password>' -H 'Content-Type: application/json' \
  -X POST http://localhost:8080/v1/databases/shop/vectorIndexes/product_embeddings:search \
  -d '{"query": [0.3, -0.2, 0.9, 0.1], "k": 5, "filter": "{\"cat\": 1}",
       "geo": {"center": {"latitude": 19.07, "longitude": 72.87}, "radius_m": 10000}}'
```

```json
{"hits": [{"id": "cDAwMQ==", "distance": 0.0, "score": 1.0, "metadata": "{\"cat\":1,\"name\":\"p1\"}",
           "location": {"latitude": 19.07, "longitude": 72.87}}],
 "plan": "prefilter_exact"}
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `query` | array of numbers | required | The query vector |
| `k` | integer | required | Results wanted, 1 to `vector.max_k` (10,000) |
| `num_candidates` | integer | `vector.default_ef_search` (64) | The graph's `ef`: at least `k`, at most 10,000 |
| `exact` | boolean | `false` | Force an exact search |
| `filter` | string | none | A MongoDB query on the metadata, as a JSON string |
| `geo` | object | none | A circle (`center`, `radius_m`), a box (`south_west`, `north_east`) or a `polygon` (a list of points), each point `{"latitude", "longitude"}`. Only for `geo` indexes. |

Each hit has its `id` (base64), `distance`, `score` (the same formulas as `vectorSearchScore`), `metadata` as a JSON string, and `location` for `geo` indexes. `plan` says how the search ran.

### How a search is planned

| Plan | When | What runs |
|---|---|---|
| `exact` | No graph, or `exact: true`, and no filter | Exact distances over every item |
| `prefilter_exact` | No graph or `exact: true` with a filter; or a filter that leaves at most `vector.prefilter_max_rows` items | Exact distances over the items the filter selects |
| `ann` | A graph, no filter left to check | The graph with `ef = max(num_candidates, k)`, then the candidates re-ranked by exact distance |
| `ann_overfetch` | A graph and a filter that SQL can't check exactly | The graph, asking for more than `k` rows, then the filter checked on each |

The metadata filter is translated to SQL where it can be. Paths that might hold arrays make the SQL condition wider than the filter, so every row is checked against the filter again in the gateway. For `ann_overfetch`, SprigDB measures the share of rows that pass the filter on a sample of up to 1,000 rows and asks for `k × ceil(1.2 / share)` rows, at most `k × vector.max_overfetch`. If fewer than `k` rows survive, it doubles the limit and `ef` and asks again, up to the same cap, then returns what it has. Each retry counts in `sprig_vector_overfetch_retries_total`.

### When the graph is built

| `ann_mode` | Graph |
|---|---|
| `on` | Built when the index is created. |
| `off` | Never. Every search is exact. |
| `auto` | Built in the background once the index holds `vector.ann_min_rows` items, then validated: 20 of the index's own vectors are searched with and without the graph, and the graph is kept only if recall at 10 reaches `vector.min_recall`. Otherwise it is dropped and searches stay exact. |

On the earlier MariaDB-based layout, building or dropping a graph copies the table, because MariaDB can't add a vector index in place. While an `auto` graph is being built, searches stay exact. The check runs after upserts and searches on the gateway that served them.

`vector.auto_ann` controls the `auto` mode: `on` (the default) builds as described, `off` never builds, and `approve` or `recommend` send the build through [approvals](../concepts/approvals.md) first. While an approval is pending, the gateway asks again at most once a minute.

## Settings

The `vector.*` settings apply to the Vectors API. They are read on every call, so a change applies to the next search.

| Setting | Type | Default | Scopes | Meaning |
|---|---|---|---|---|
| `vector.default_m` | int | `16` | database, tenant, dc, global | `M` for new indexes that name none (3 to 200) |
| `vector.default_ef_search` | int | `64` | database, tenant, dc, global | `ef` when a search gives no `num_candidates` |
| `vector.max_k` | int | `10000` | tenant, dc, global | Largest `k` |
| `vector.prefilter_max_rows` | int | `10000` | database, tenant, dc, global | Items a filter may select and still be searched exactly |
| `vector.max_overfetch` | int | `16` | database, tenant, dc, global | Largest over-fetch multiple of `k` |
| `vector.ann_min_rows` | int | `20000` | database, tenant, dc, global | Items before an `auto` index gets its graph |
| `vector.min_recall` | float | `0.95` | database, tenant, dc, global | Recall at k to accept and keep an automatic graph |
| `vector.auto_ann` | text | `on` | object, database, tenant, cluster, dc, global | `on`, `approve`, `recommend` or `off` for automatic graphs |

A tenant or database value of `vector.max_k`, `vector.max_overfetch` or `vector.prefilter_max_rows` can't exceed the value at dc and global scope. For example, setting `vector.max_k` to 5 for tenant `acme` makes that tenant's next search with `k = 10` fail with 39738. See [Settings](../sql/settings.md) for how to set a value at each scope.

## Metrics

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `sprig_vector_searches_total` | counter | `plan` | Vectors API searches, by plan |
| `sprig_vector_search_duration_seconds` | histogram | `plan` | Their duration |
| `sprig_vector_overfetch_retries_total` | counter | none | Re-queries after a filter left fewer than `k` results |

## Errors

| Code | Name | When |
|---|---|---|
| 39735 | `ER_SPRIG_VECTOR_INDEX_NOT_FOUND` | No such standalone index (HTTP 404) |
| 39736 | `ER_SPRIG_VECTOR_DIMENSION_MISMATCH` | A vector or query vector of the wrong length, NaN or an infinity, or `dimensions` outside 1 to 16,383 |
| 39737 | `ER_SPRIG_VECTOR_METRIC_MISMATCH` | An unknown similarity, or a zero vector under `dotProduct` |
| 39738 | `ER_SPRIG_VECTOR_LIMIT_INVALID` | `k` or `limit` out of range, `numCandidates` below the limit or over 10,000, or `numCandidates` missing without `exact` |
| 39739 | `ER_SPRIG_VECTOR_FILTER_NOT_INDEXED` | A filter on a path not declared as a `filter` field (`$vectorSearch`), a filter that isn't a valid JSON object, a `geo` filter on an index without locations, or a request field that isn't offered (`type`, `text`) |
| 39765 | `ER_SPRIG_GEO_INVALID` | A location or region out of range or malformed |
| 39768 | `ER_SPRIG_GEO_TOO_COMPLEX` | A polygon over the vertex limit |
| 39792 | `ER_SPRIG_ADMIN_REQUEST_INVALID` | A bad name, id, metadata or `ann_mode` |
| 39997 | `ER_SPRIG_EMBEDDING_FAILED` | An embedded column's declaration or change refused: an unknown model, a dimension that isn't the model's, `ON CHANGE SYNC`, a provider model, no primary key, or a change the column doesn't allow |

Over HTTP these return 400 unless stated, with the code in the body. MongoDB clients get the same numbers, and 40602 when `$vectorSearch` isn't the first stage. See [Errors](../reference/errors.md).

## Not supported

- Hybrid search through the Vectors API (`text` in a search request) and type filters (`type`): both fail with 39739. Use `$rankFusion` or `$scoreFusion` from MongoDB for hybrid search.
- More than one `vector` field in a MongoDB `vectorSearch` index.
- `vector` and `knnVector` fields inside a full-text (`search`) index: use a `vectorSearch` index.
- Packed-bit (`int1`) query vectors.
- A session switch that forces exact search for SQL; use `IGNORE INDEX` instead.
- Vector index types other than MariaDB's HNSW, and quantised storage.

## Related

- [Full-text search](search.md)
- [Documents](documents.md)
- [Cross-model queries](cross-model-queries.md)
- [Search and vectors in SQL](../sql/search-and-vectors.md)
- [Retrieval indexes](../sql/retrieval-indexes.md)
- [Automatic indexing](../performance/automatic-indexing.md)
