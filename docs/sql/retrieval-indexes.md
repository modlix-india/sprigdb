---
title: Retrieval indexes
audience: [user, dba]
sidebar:
  order: 13
---

# Retrieval indexes

A retrieval index makes a table's text searchable by meaning and by keywords at once. SprigDB cuts each row's text into chunks, embeds every chunk with a model, indexes the chunks for full-text search, and keeps all of it in step with the table as rows are inserted, changed and deleted. You search with the `RETRIEVE()` table function in SQL or with one REST call, and you get back the best chunks with the keys of their rows. Use it to answer questions from your own documents, tickets or articles (retrieval-augmented generation), or for a search box that understands what people mean.

Every search applies the caller's privileges and [row-level security](row-level-security.md): a user only ever gets chunks of rows they could `SELECT`.

```sql test
CREATE TABLE articles (
  id      BIGINT PRIMARY KEY,
  title   VARCHAR(200),
  body    MEDIUMTEXT,
  product VARCHAR(20),
  lang    CHAR(2)
);

INSERT INTO articles VALUES
  (1, 'Reset your password', 'Open Settings, choose Account, then Reset password. We email you a link that works for one hour.', 'app', 'en'),
  (2, 'Change your plan', 'Plans can be changed at any time from Billing. The new price applies from the next invoice.', 'app', 'en'),
  (3, 'Export your data', 'Admins can export every table as CSV from the Data page.', 'web', 'en');

CREATE RETRIEVAL INDEX kb ON articles (body)
  TITLE title
  FILTERS (product, lang);
```

SprigDB indexes the rows in the background, within a few seconds:

```sql test
SELECT SLEEP(15) INTO @waited;
SHOW RETRIEVAL INDEXES;
```

```text output
Index	Table	Column	Model	State	Rows	Shards	Error
kb	articles	body	local:bge-small	ready	3	1	NULL
```

```sql test
SELECT id, title, `rank`
FROM RETRIEVE(kb, 'how do I reset my password', 2, 'product = ''app''')
ORDER BY `rank`;
```

```text output
id	title	rank
1	Reset your password	1
2	Change your plan	2
```

## CREATE RETRIEVAL INDEX

```sql
CREATE RETRIEVAL INDEX [IF NOT EXISTS] index_name
  ON [database.]table (text_column)
  [TITLE title_column]
  [FILTERS (column [, column] ...)]
  [CHUNK BY HEADINGS | CHUNK BY TOKENS n]
  [EMBED WITH MODEL 'model_alias'];
```

| Part | Meaning |
|---|---|
| `index_name` | Up to 64 characters. The index belongs to the table's database; names are unique within a database. |
| `text_column` | The text to search: a `CHAR`, `VARCHAR` or `TEXT` column. A row whose text is `NULL` or blank has no chunks. |
| `TITLE` | A string column embedded and searched with every chunk of its row, and returned with each hit. |
| `FILTERS` | Up to 16 columns you can filter searches on: numbers, dates, short strings, `ENUM` and `SET` (not `TEXT`, `BLOB`, `JSON`, binary, spatial or vector columns). |
| `CHUNK BY TOKENS n` | The default, with `n` = 400: cut the text into pieces of at most about `n` tokens (32 to 480), between paragraphs, then sentences, then words. |
| `CHUNK BY HEADINGS` | For Markdown: cut at `#`, `##` and `###` headings, long sections again between paragraphs; code blocks and table rows stay whole. Each chunk's title is the row's title followed by the headings above it, such as `Account help > Reset`. |
| `EMBED WITH MODEL` | An alias from `ai.embedding_models`; the default is `local:bge-small`, the bundled model (BAAI's bge-small-en-v1.5, English, 384 dimensions). It runs inside SprigDB, so no row leaves it. A provider's model is refused for now (39997). |

Rules:

- **Privileges:** `INDEX` on the table.
- The table needs a primary key: hits are returned with it, and searches check each hit's row through it. A key with a `FLOAT` or `DOUBLE` column is refused (39997), because an approximate number can't name its row exactly.
- The statement returns at once. The index starts in state `building`: the node that leads the tenant's data cuts and embeds the existing rows, at most `ai.embedding.backfill_rows_per_s` rows a second (500 by default), and follows new changes meanwhile. The bundled model is usually the real limit: about 0.15 CPU-seconds a chunk, so a few tens of chunks a second on an 8-core node (see [How fast, in practice](../data-models/vectors.md#how-the-column-is-filled)). Searches during the build find the rows indexed so far. `SHOW RETRIEVAL INDEXES` shows the progress.
- The index is kept up to date as the user who created it, so `CREATE RETRIEVAL INDEX` needs a login of a tenant user.
- A row keeps at most `ai.retrieval.max_chunks_per_row` chunks (64); the rest of a longer text isn't indexed. Each chunk is embedded with its title, cut to the model's 512 tokens.

## Keeping in step

The node that leads the tenant's data follows the table's changes in its change log:

- **Inserts and updates** are indexed within a second or two. An update that doesn't change the text, the title, a filter column or the key costs nothing: the row's hash still matches its chunks.
- **Deletes** remove the row's chunks. A deleted row never shows up in a search even before that, because every hit is checked against the table.
- **Exactly once.** How far the changes have been read is recorded only after the chunks are written, and each changed row is read again as it is now. A change read twice, after a restart or a change of leader, changes nothing.
- **Storage.** The chunks live in a hidden table beside the source table, in the same database. It is never listed and can't be named in a statement. Its full-text index is kept as rows commit. Its vectors are searched exactly, by a scan, which takes about 10 milliseconds per thousand chunks (measured, 8 Arm cores). An index with more than `ai.retrieval.max_scan_chunks` chunks (50,000) answers from its full-text list alone and says so with warning 39827; an approximate vector index for large tables is planned. Raising the setting keeps the vector list for larger indexes at that cost per search.
- **History.** When the change log no longer holds the place where the index stopped reading (it was down longer than the log keeps changes), the index is filled again from the start, in state `rebuilding`.

| State | Meaning |
|---|---|
| `building` | Existing rows are being indexed |
| `ready` | Every row is indexed; changes are followed |
| `rebuilding` | The index is being filled again from the start, because the changes it hadn't read were no longer kept |

An error (for example, a column the index reads was dropped, or the model isn't available) is shown in the `Error` column of `SHOW RETRIEVAL INDEXES`, and the index is tried again about every second until it goes away. A successful step clears it.

## RETRIEVE()

```sql
SELECT ... FROM RETRIEVE([database.]index_name, 'query', limit [, 'filter']) [AS alias] ...
```

A table function: write it where a table goes in `FROM`, alone or joined to other tables. It returns up to `limit` rows, best first:

| Column | Meaning |
|---|---|
| the key columns | The row's primary key, named as in the table |
| `chunk_no` | The chunk's place in its row, from 0 |
| `title` | The row's title (with `CHUNK BY HEADINGS`, and the headings above the chunk) |
| `chunk` | The chunk's text |
| `score` | The fused score: higher is better |
| `rank` | 1 for the best hit, then 2, … |
| `bm25_rank` | The chunk's rank among the full-text matches, or `NULL` |
| `vector_rank` | The chunk's rank among the nearest embeddings, or `NULL` |

```sql
-- The best chunks, with columns of their rows
SELECT a.id, a.title, r.chunk, r.score
FROM RETRIEVE(kb, 'refund for a cancelled order', 8) AS r
JOIN articles AS a ON a.id = r.id
ORDER BY r.`rank`;

-- Only English articles of one product
SELECT id, chunk
FROM RETRIEVE(support.kb, 'two-factor login', 5, 'product = ''app'' AND lang = ''en''')
ORDER BY `rank`;
```

Order by `rank` (or `score`) when the order matters: like any derived table, the rows come in no guaranteed order otherwise.

How a search works:

1. The query is embedded with the index's model, in the gateway.
2. The index finds its 40 best chunks by full-text relevance (`MATCH ... AGAINST` on its chunks) and its 40 nearest chunks by cosine distance (an exact scan of its vectors), with the filter applied (`ai.retrieval.candidates`).
3. The candidates' rows are read through your session: rows you can't `SELECT`, rows a row-level security policy hides from you, and rows that no longer exist are dropped. You also need `SELECT` on the text column (and the title column).
4. The two lists are fused as [docs search](../tools/docs-search.md) fuses them. A query that names an exact identifier (an error code or name, a SQLSTATE, a dotted setting-style key) is led by the two best full-text matches whose text or title names it, and weighs the full-text list three times, since the model doesn't know such names. The rest is reciprocal-rank fusion (each chunk scores `1 / (60 + rank)` in each list it is in), keeping at most two chunks of a row; then the best chunk of each list takes the last place when its row has no hit yet, so a row one method ranks first is always there. Hits come best first by `score`, except the identifier leads, which come first whatever their score.
5. When a policy hid so many candidates that fewer than `limit` hits are left, the search runs again with four times the candidates, up to 1,000 per list.

**Ranking for a user that row-level security restricts.** Full-text relevance weighs each word by how many chunks of the whole index contain it, so a plain full-text ranking would depend on rows you can't see. When a row-level security policy on the table applies to you, the full-text list is ranked over the rows you may see alone:

- Every chunk that contains a word of the query is a candidate, at most 1,000.
- The candidates whose rows you can read are ranked by BM25, with word counts and lengths taken from those chunks only. Equal scores go to the lower key.
- Both lists are cut at the same depth (40), counted in chunks you can see, so how many hidden rows there are changes nothing.

Your hits and ranks are then the same whether or not the hidden rows exist. Users no policy restricts keep the full-text relevance of the whole index. The nearest-chunk search is exact, so its ranks never depend on hidden rows either.

A query whose words match more than 1,000 chunks gets no full-text list for you: its hits come from the vector list alone, and their `bm25_rank` is `NULL`. The statement then carries warning 39827 (`ER_SPRIG_SEARCH_WINDOW_EXCEEDED`), once for each index it searched this way, naming the index. Rarer or more specific words, or a filter, bring the full-text list back.

Arguments:

- **The index:** its name, or `database.name`.
- **The query:** a string literal of at most 2,000 characters.
- **The limit:** a number from 1 to 100.
- **The filter:** a string literal with a condition on the index's `FILTERS` columns: comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`, `<=>`), `IN`, `BETWEEN`, `LIKE`, `IS [NOT] NULL`, `AND`, `OR`, `NOT`, parentheses and literals. Another column, a function, a subquery or a variable is refused (1054). `NULL` or `''` means no filter.

The arguments must be literals, so `RETRIEVE()` can't be used in a prepared statement (39051), and a call anywhere but a `FROM` list isn't the table function (a stored function named `retrieve` keeps working there).

## REST

```http
POST /v1/databases/{database}/retrieval/{index}:search
Content-Type: application/json

{"query": "how do I reset my password", "limit": 5, "filter": "product = 'app'"}
```

`limit` is 8 when absent. Any signed-in user or API key may call it; the search runs as that caller, exactly as `RETRIEVE()` does. The answer, best first:

```json
{
  "database": "support",
  "index": "kb",
  "hits": [
    {"key": {"id": 42}, "chunk_no": 0, "title": "Account help",
     "text": "To reset your password, open Settings ...", "score": 0.0325,
     "bm25_rank": 1, "vector_rank": 2}
  ],
  "warnings": []
}
```

`key` holds the row's primary key columns; binary key columns are given in hexadecimal. `warnings` lists what `SHOW WARNINGS` would show after the same `RETRIEVE()`, as `{"level", "code", "message"}` objects, and is empty when there are none. Today that is warning 39827 when the full-text list was left out for a user that row-level security restricts:

```json
"warnings": [
  {"level": "Warning", "code": 39827,
   "message": "RETRIEVE(support.kb): no keyword list: its shard has more than 1000 chunks with a query word, more than a search under row-level security ranks; the hits come from the vector list alone"}
]
```

## DROP, SHOW CREATE and SHOW

```sql
DROP RETRIEVAL INDEX [IF EXISTS] [database.]index_name;
SHOW CREATE RETRIEVAL INDEX [database.]index_name;
SHOW RETRIEVAL INDEXES [FROM database];
```

- `DROP RETRIEVAL INDEX` needs `INDEX` on the table. Searches stop at once, and the chunks are removed with it. Dropping the table or its database drops its indexes too.
- `SHOW CREATE RETRIEVAL INDEX` prints the index's statement with every clause, defaults included, so it can be run again elsewhere.
- `SHOW RETRIEVAL INDEXES` lists the database's indexes over tables you can read: `Index`, `Table`, `Column`, `Model`, `State`, `Rows`, `Shards` and `Error`. `Rows` is the number of the table's rows indexed so far: rows that have their chunks. Rows without text have no chunks and aren't counted. During a build it grows as rows are indexed. `Shards` is 1. Embeddings are counted by the metric `sprig_retrieval_rows_total{result="indexed"}`.

Changing an index means dropping it and creating it again. A column the index reads can be dropped from the table, but the index then fails until it is dropped.

## Settings

| Setting | Default | Scopes | Meaning |
|---|---|---|---|
| `ai.retrieval.candidates` | `40` | global | Hits a search takes from its full-text list and its vector list before fusing them |
| `ai.retrieval.max_chunks_per_row` | `64` | global | Chunks an index keeps of one row at most |
| `ai.retrieval.max_scan_chunks` | `50000` | global | Chunks a search compares with the query's vector at most; a larger index answers from its full-text list alone, with warning 39827 |
| `ai.embedding_models` | the bundled model | global | Model aliases offered to `EMBED WITH MODEL` |
| `ai.embedding.backfill_rows_per_s` | `500` | tenant, global | Existing rows an index's build reads per second at most |
| `ai.embedding.rows_per_s` | `2000` | tenant, global | Rows one index handles per second at most, changes and build together |
| `ai.embedding.batch_rows` | `64` | global | Chunks sent to the model at once |
| `ai.embedding.max_input_bytes` | `65536` | global | Text bytes of a row indexed at most |

The model is found in `docs.model_dir`, as for [embedded columns](../data-models/vectors.md#embedded-columns) and the docs search.

## Metrics

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `sprig_retrieval_searches_total` | counter | `result` | Searches: `ok`, `empty` or `error` |
| `sprig_retrieval_search_seconds` | histogram | `mode` | Time of one search: `hybrid`, or `keyword` when the query couldn't be embedded |
| `sprig_retrieval_rows_total` | counter | `result` | Rows the indexes' job handled: `indexed` (embedded and written; a row embedded again counts again), `cleared` (chunks removed), `skipped` (already current) |
| `sprig_retrieval_chunks_total` | counter | none | Chunks written |
| `sprig_retrieval_backlog` | gauge | none | Changed rows the job has read and not yet indexed |
| `sprig_ai_embedding_seconds` | histogram | `model` | Time of one model batch, shared with embedded columns |

## Errors

| Code | Name | When |
|---|---|---|
| 39997 | `ER_SPRIG_EMBEDDING_FAILED` | The index's declaration refused (a provider's model, an unknown alias, a text or filter column of the wrong type, no primary key), or the model failed |
| 1061 | | The database has a retrieval index of that name |
| 1146 | | No such table, or no such retrieval index |
| 1054 | | An unknown column in the statement, or a filter naming something else than a `FILTERS` column |
| 1142 | | No `INDEX` on the table (create, drop), or no `SELECT` on it or its text column (search) |
| 1210, 1582 | | `RETRIEVE()` with arguments of the wrong kind or number |
| 39051 | `ER_SPRIG_NAME_REWRITE_UNSUPPORTED` | `RETRIEVE()` in a prepared statement |
| 39827 | `ER_SPRIG_SEARCH_WINDOW_EXCEEDED` | A warning, not an error: for a user that row-level security restricts, the query's words matched more than 1,000 chunks, so the hits come from the vector list alone; or the index has more chunks than `ai.retrieval.max_scan_chunks`, so the hits come from the full-text list alone |

## Related

- [Vectors](../data-models/vectors.md)
- [Search and vectors in SQL](search-and-vectors.md)
- [AI functions in SQL](ai-functions.md)
- [Row-level security](row-level-security.md)
- [Docs search](../tools/docs-search.md): the same search, over SprigDB's own documentation
