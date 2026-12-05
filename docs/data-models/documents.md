---
title: Documents
audience: [user, dba]
sidebar:
  order: 2
---

# Documents

SprigDB stores MongoDB collections in its own storage engine and serves them to MongoDB drivers, `mongosh` and Compass on port 27017. Use documents when your data has a flexible shape, or when you already have code written against MongoDB. The same collections are readable from SQL and over HTTP.

## How documents are stored

A MongoDB database is a SprigDB database: `shop` in a MongoDB connection string is the same `shop` you see from SQL. Each document is stored in the storage engine as the BSON the client sent, under an order-preserving key of its `_id`, so documents sort by `_id` in MongoDB's order. Secondary indexes are entries the engine keeps in the same transaction as the document, one entry per array element for a multikey field. Collections are numbered and their numbers are never reused, so a dropped and re-created collection never sees old data.

From SQL, a collection reads as a table of three columns: `_id` (the `_id` as text), `doc` (the whole document as `JSON`) and `_types`, an invisible column with the BSON types JSON can't show. See [Use documents from SQL](#use-documents-from-sql).

### Types and the type map

The document is stored as JSON, and the type map records what JSON loses, so MongoDB clients read back exactly the BSON types they wrote:

| BSON type | In `doc` | Entry in `_types` |
|---|---|---|
| string, object, array, boolean, null, int32 | itself | none |
| int64 | integer | `long` when the value fits in int32 |
| double | number with a fraction or exponent (`5.0`); NaN and ±Infinity as strings | `double` for NaN and ±Infinity only |
| Decimal128 | number with its exact digits (`59.90`); non-finite or out-of-range values as strings | `decimal` |
| ObjectId | 24 lower-case hex digits | `objectId` |
| date | `"2026-11-07T10:15:00.000Z"` for years 1000 to 9999, otherwise integer milliseconds | `date` |
| binary | canonical UUID text for subtype 4, otherwise base64 | `uuid`, or `binData:<subtype>` |
| Timestamp | `"<seconds>.<increment>"`, each zero-padded to 10 digits | `timestamp` |
| regular expression | `"/<pattern>/<flags>"` | `regex` |
| DBPointer | `"<namespace>:<24 hex>"` | `dbPointer` |
| symbol, JavaScript | the string | `symbol`, `javascript` |
| JavaScript with scope | `{"$code": ..., "$scope": ...}` | `javascriptWithScope` |
| undefined, MinKey, MaxKey | `null`, `"MinKey"`, `"MaxKey"` | `undefined`, `minKey`, `maxKey` |

Without an entry, an integer that fits in 32 bits reads back as int32, a larger one as int64, and a number with a fraction or exponent as a double. Type map keys are dotted paths with array positions, such as `{"_id": "objectId", "at": "date", "items.0.price": "decimal"}`. A `.` or `\` inside a field name is escaped with `\`.

For example, this document:

```js
db.events.insertOne({
  _id: ObjectId("6730b2f0c1a4e5d6f7a8b9c0"),
  customer_id: 42,
  type: "checkout",
  at: ISODate("2026-11-07T10:15:00Z"),
  total: NumberDecimal("59.90")
})
```

is stored as:

```text
doc     {"_id": "6730b2f0c1a4e5d6f7a8b9c0", "customer_id": 42, "type": "checkout",
         "at": "2026-11-07T10:15:00.000Z", "total": 59.90}
_types  {"_id": "objectId", "at": "date", "total": "decimal"}
```

Numbers are read back with their exact digits, never through a binary double, so `NumberDecimal("59.90")` stays `59.90`.

## Use documents from MongoDB clients

Turn on the MongoDB listener first. It is off by default and requires TLS by default:

| Setting | Default | Meaning |
|---|---|---|
| `listener.mongo.enabled` | `false` | Serve the MongoDB listener |
| `listener.mongo.bind` | `0.0.0.0:27017` | Address and port |
| `listener.mongo.tls` | `required` | `required`, `optional` or `off` |

Then connect as a tenant user. The login names the tenant: `acme.app` is user `app` of tenant `acme`.

```sh
mongosh "mongodb://acme.app:<password>@db.example.com:27017/shop?authSource=admin&tls=true"
```

The gateway answers as MongoDB 8.0 (`maxWireVersion` 25) and as a `mongos`. Drivers, retryable writes, sessions, compression (`zstd`, `snappy`, `zlib`) and SCRAM logins work as they do against MongoDB. See [MongoDB](../connect/mongodb.md) for connection options and driver examples.

### Create collections

Collections and databases are created on the first insert, as in MongoDB. Create one explicitly when you want options such as a validator or a cap:

```js
db.createCollection("events")
db.events.insertMany([
  { _id: 1, customer_id: 42, type: "view",     tags: ["web"] },
  { _id: 2, customer_id: 42, type: "checkout", tags: ["web", "promo"] },
  { _id: 3, customer_id: 7,  type: "view",     tags: [] }
])
```

A document without an `_id` gets a new ObjectId. `_id` can be any type except an array, a regular expression or undefined (53 `InvalidIdField`), and an `_id` that is a document can't contain `$`-prefixed fields (53). Once written, `_id` can't change: an update that changes it fails with 66 `ImmutableField`.

The collection commands that work: `create`, `drop`, `dropDatabase`, `renameCollection` (within one database), `listCollections`, `listDatabases`, `collMod`, `convertToCapped`, `cloneCollectionAsCapped`, `dbStats` and `collStats`.

### Read

`find`, `count`, `distinct`, `aggregate` and `getMore` work with sort, skip, limit, projection (including `$slice` and `$elemMatch`), `hint`, `collation`, `batchSize` and `maxTimeMS`:

```js
db.events.find({ type: "checkout", customer_id: { $gte: 40 } })
         .sort({ customer_id: -1 }).skip(0).limit(5)
         .projection({ _id: 0, customer_id: 1 })

db.events.countDocuments({ tags: "web" })     // 2
db.events.distinct("type")                    // [ "checkout", "view" ]
```

Query operators:

| Kind | Operators |
|---|---|
| Comparison | `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin` |
| Logical | `$and`, `$or`, `$nor`, `$not` |
| Element | `$exists`, `$type` |
| Evaluation | `$expr`, `$jsonSchema`, `$mod`, `$regex` (with `$options`), `$text`, `$where` |
| Array | `$all`, `$elemMatch`, `$size` |
| Bitwise | `$bitsAllClear`, `$bitsAllSet`, `$bitsAnyClear`, `$bitsAnySet` |
| Geospatial | `$geoWithin`, `$geoIntersects`, `$near`, `$nearSphere`, with `$geometry`, `$box`, `$polygon`, `$center`, `$centerSphere`, `$maxDistance`, `$minDistance` |
| Other | `$comment` |

Filters follow MongoDB's rules: a condition on a field that holds an array matches any element or the array as a whole, comparisons stay within a type (a number never matches a string), and `1`, `NumberLong(1)`, `1.0` and `NumberDecimal("1.00")` are equal.

SprigDB turns the filter into SQL where it can, and then checks every candidate document with MongoDB's own rules in the gateway, so results are exact whatever the SQL selects. Regular expressions use an engine without look-around or back-references; a pattern that needs them fails with 2 `BadValue`.

`$text` is covered in [Search](search.md), and the geospatial operators in [Geospatial](geospatial.md).

### Write

`insert`, `update`, `delete`, `findAndModify` and MongoDB 8.0's `bulkWrite` work, ordered and unordered, with upserts:

```js
db.events.updateOne({ _id: 1 }, { $inc: { views: 1 }, $set: { seen: true } })
db.events.updateMany({ type: "view" }, { $set: { checked: 1 } })
db.events.updateOne({ _id: 1000 }, { $set: { type: "view" } }, { upsert: true })
db.events.replaceOne({ _id: 1000 }, { replaced: true })
db.events.findOneAndUpdate({ _id: 2 }, { $set: { total: -2 } }, { returnDocument: "after" })
db.events.deleteMany({ customer_id: { $lt: 10 } })
```

Update operators:

| Kind | Operators |
|---|---|
| Fields | `$set`, `$unset`, `$inc`, `$mul`, `$min`, `$max`, `$rename`, `$currentDate`, `$setOnInsert` |
| Arrays | `$push` (with `$each`, `$slice`, `$sort`, `$position`), `$addToSet` (with `$each`), `$pop`, `$pull`, `$pullAll` |
| Bitwise | `$bit` |
| Positional | `$`, `$[]`, `$[<identifier>]` with `arrayFilters` |

An update can also be a pipeline of `$addFields`, `$set`, `$project`, `$unset`, `$replaceRoot` and `$replaceWith`; any other stage fails with 2 `BadValue`. Operations apply in MongoDB 5.0's order, by field path, so new fields appear in the same order as in MongoDB.

```js
db.events.updateOne(
  { _id: 2 },
  { $set: { "items.$[e].qty": 0 } },
  { arrayFilters: [ { "e.sku": "S0" } ] }
)
```

Each document write is one transaction of the storage engine. Updates run MongoDB's update operators under the document's lock. Outside transactions, a command that hits a deadlock or write conflict is run again up to `mongo.write_conflict_retries` times (default 5). After that the client gets 112 `WriteConflict`.

A duplicate `_id` or unique-index value fails with 11000 `DuplicateKey`, with `keyPattern` and `keyValue` as MongoDB gives them.

### Aggregate

`aggregate` runs these stages. The leading `$match`, `$sort`, `$skip` and `$limit` become SQL on the collection; every other stage runs in the gateway.

| Kind | Stages |
|---|---|
| Filter and shape | `$match`, `$project`, `$addFields`, `$set`, `$unset`, `$replaceRoot`, `$replaceWith`, `$redact` |
| Order and page | `$sort`, `$skip`, `$limit`, `$sample` |
| Group and count | `$group`, `$count`, `$sortByCount`, `$bucket`, `$bucketAuto`, `$facet` |
| Arrays | `$unwind` |
| Windows and gaps | `$setWindowFields`, `$densify`, `$fill` |
| Joins | `$lookup`, `$graphLookup`, `$unionWith` |
| Output | `$out`, `$merge` |

These must be the first stage of the pipeline (40602 otherwise):

| Stage | Purpose |
|---|---|
| `$documents` | Literal documents, in `db.aggregate([...])` without a collection |
| `$changeStream` | A change stream (what `watch()` sends); see [Change streams](#change-streams) |
| `$geoNear` | Nearest documents; see [Geospatial](geospatial.md) |
| `$search`, `$searchMeta`, `$rankFusion`, `$scoreFusion`, `$listSearchIndexes` | Full-text and hybrid search; see [Search](search.md) |
| `$vectorSearch` | Nearest vectors; see [Vectors](vectors.md) |
| `$collStats`, `$indexStats`, `$planCacheStats`, `$listClusterCatalog` | Collection and index statistics |
| `$currentOp`, `$listSessions`, `$listLocalSessions` | Running operations and sessions, on the gateway you are connected to. `$currentOp` with `allUsers: true` needs `PROCESS` on the tenant (13 `Unauthorized` otherwise) |
| `$querySettings`, `$queryStats` | Query settings and query statistics |

```js
db.events.aggregate([
  { $match: { customer_id: { $lt: 200 } } },
  { $group: { _id: "$type", count: { $sum: 1 } } },
  { $sort: { _id: 1 } }
])
```

Points to know:

- `$sample` returns the first `size` documents of its input, not a random choice.
- `$lookup` takes `from`, `localField`, `foreignField`, `as` and `pipeline`, and reads collections of the same database. It works in batches of 500 input documents, each one query with `$in` on the foreign field.
- `$graphLookup` searches breadth first, one read of the `from` collection per level, within `doc.graph_lookup_max_bytes` per input document.
- `$merge` matches on `_id` only. `whenMatched` takes `merge` (the default), `replace`, `keepExisting` or `fail`; `whenNotMatched` takes `insert` (the default), `discard` or `fail`.
- `$out` and `$merge` write outside transactions. `$out` re-creates its target with the target's old options, validator included.

**Accumulators** (`$group`, `$bucket`, `$bucketAuto` and windows): `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$addToSet`, `$count`, `$mergeObjects`, `$concatArrays`, `$setUnion`, `$top`, `$topN`, `$bottom`, `$bottomN`, `$firstN`, `$lastN`, `$maxN`, `$minN`, `$median`, `$percentile`, `$stdDevPop`, `$stdDevSamp` and `$accumulator`.

**Window functions** (`$setWindowFields`, document and range windows, with time units): the accumulators above plus `$rank`, `$denseRank`, `$documentNumber`, `$shift`, `$derivative`, `$integral`, `$expMovingAvg`, `$covariancePop`, `$covarianceSamp`, `$linearFill` and `$locf`.

**Expressions** run in the gateway with MongoDB's null handling, numeric promotion and error codes:

| Kind | Expressions |
|---|---|
| Arithmetic | `$abs`, `$add`, `$ceil`, `$divide`, `$exp`, `$floor`, `$ln`, `$log`, `$log10`, `$mod`, `$multiply`, `$pow`, `$round`, `$sqrt`, `$subtract`, `$trunc` |
| Trigonometry | `$sin`, `$cos`, `$tan`, `$asin`, `$acos`, `$atan`, `$atan2`, `$sinh`, `$cosh`, `$tanh`, `$asinh`, `$acosh`, `$atanh`, `$degreesToRadians`, `$radiansToDegrees` |
| Bitwise | `$bitAnd`, `$bitOr`, `$bitXor`, `$bitNot` |
| Comparison and logic | `$cmp`, `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$and`, `$or`, `$not` |
| Conditional | `$cond`, `$ifNull`, `$switch` |
| Arrays | `$arrayElemAt`, `$arrayToObject`, `$concatArrays`, `$filter`, `$first`, `$last`, `$firstN`, `$lastN`, `$maxN`, `$minN`, `$in`, `$indexOfArray`, `$isArray`, `$map`, `$objectToArray`, `$range`, `$reduce`, `$reverseArray`, `$size`, `$sortArray`, `$zip` |
| Sets | `$allElementsTrue`, `$anyElementTrue`, `$setDifference`, `$setEquals`, `$setIntersection`, `$setIsSubset`, `$setUnion` |
| Strings | `$concat`, `$indexOfBytes`, `$indexOfCP`, `$ltrim`, `$rtrim`, `$trim`, `$regexFind`, `$regexFindAll`, `$regexMatch`, `$replaceAll`, `$replaceOne`, `$split`, `$strcasecmp`, `$strLenBytes`, `$strLenCP`, `$substr`, `$substrBytes`, `$substrCP`, `$toLower`, `$toUpper` |
| Dates | `$dateAdd`, `$dateDiff`, `$dateFromParts`, `$dateFromString`, `$dateSubtract`, `$dateToParts`, `$dateToString`, `$dateTrunc`, `$dayOfMonth`, `$dayOfWeek`, `$dayOfYear`, `$hour`, `$isoDayOfWeek`, `$isoWeek`, `$isoWeekYear`, `$millisecond`, `$minute`, `$month`, `$second`, `$week`, `$year` |
| Types | `$convert`, `$isNumber`, `$type`, `$toBool`, `$toDate`, `$toDecimal`, `$toDouble`, `$toInt`, `$toLong`, `$toObjectId`, `$toString`, `$toUUID`, `$toArray`, `$toObject`, `$bsonSize`, `$binarySize`, `$subtype`, `$tsIncrement`, `$tsSecond` |
| Objects | `$getField`, `$setField`, `$unsetField`, `$mergeObjects` |
| Group values | `$sum`, `$avg`, `$min`, `$max` over an array |
| Other | `$literal`, `$let`, `$rand`, `$meta`, `$function`, `$hash`, `$hexHash`, `$serializeEJSON`, `$deserializeEJSON`, `$createObjectId`, `$currentDate` |

Time zones are Olson names or UTC offsets. Variables `$$ROOT`, `$$CURRENT` and `$$NOW` work, and `$map` takes `arrayIndexAs` (`$$IDX`). Some MongoDB 8.1 to 8.3 forms are on as well, such as `$toString` of any type and `$convert` with `base` and `byteOrder`.

### AI operators

SprigDB adds five aggregation operators that call a language model or an embedding model. They are the [AI functions in SQL](../sql/ai-functions.md) under other names, with the same rules: `ai.functions.enabled` turns them on (39991 otherwise), a provider model needs `ai.share_data` on the collection's database (39995), the daily token budgets and `ai.functions.on_budget` apply (39992), and answers from a provider are cached.

| Operator | Takes | Gives |
|---|---|---|
| `$aiEmbed` | `<expression>` or `{input, model?}` | An array of 384 doubles with the bundled model (`local:bge-small`), computed inside SprigDB; needs no `ai.share_data` |
| `$aiClassify` | `{input, labels: [...], model?}` | One of the labels |
| `$aiExtract` | `{input, schema, model?}`; `schema` is a JSON schema, as a document or a string | A value that fits the schema |
| `$aiSummarize` | `<expression>` or `{input, maxWords?, model?}` | A string of at most `maxWords` words (100) |
| `$aiComplete` | `<expression>` or `{prompt, model?}` | A string |

```js
db.tickets.aggregate([
  { $match: { status: "new" } },
  { $set: {
      kind: { $aiClassify: { input: "$body", labels: ["bug", "feature request", "question"] } },
      gist: { $aiSummarize: { input: "$body", maxWords: 25 } }
  } },
  { $project: { kind: 1, gist: 1 } }
])

db.products.aggregate([
  { $vectorSearch: { index: "by_embedding", path: "embedding",
                     queryVector: { $aiEmbed: "red running shoes" }, limit: 10 } }
])
```

- They work in the stages of the pipeline itself (`$project`, `$addFields`, `$set`, `$group`, `$match` with `$expr`, `$replaceWith`, and the others), anywhere an expression goes, also inside other expressions (`{$toUpper: {$aiSummarize: "$body"}}`). Inside `$facet`, `$lookup` or `$unionWith` pipelines, in `find` projections and in update pipelines they aren't answered.
- The input is evaluated for each document. A `null` or missing input gives `null`; another value that isn't a string fails with 14 `TypeMismatch`. Equal inputs are answered once.
- The other arguments are fixed values. Operators don't nest (9 `FailedToParse`); `$aiClassify` and `$aiExtract` without their document form fail with 9 as well.
- `$vectorSearch` takes `queryVector: {$aiEmbed: "<text>"}`, a fixed text.
- A `model` must be one the operators allow (`ai.functions.model`, `ai.functions.models`). For `$aiClassify`, a model that isn't allowed is taken as one more label, as in SQL.
- Errors from the arguments (a bad schema, too few labels) are 2 `BadValue`; the AI errors keep their SprigDB codes (39990 to 39997).

### Server-side JavaScript

`$where`, `$function` and `$accumulator` run in SprigDB's embedded JavaScript engine while `mongo.server_js` is on (the default; scope tenant, data centre or global). All the code of one command shares `logic.function_budget_ms` of JavaScript time and a heap of `logic.memory_limit_mb`. Past the time, `$where` fails with 50 `MaxTimeMSExpired` and the others with 11601 `Interrupted`. A command's own `maxTimeMS`, when it ends first, stops the code too, and every kind then fails with 50. With `mongo.server_js` off, they fail with MongoDB's errors for disabled JavaScript.

### Collation

A command's `collation` option applies to its filters, sorts, `distinct`, `$in` and ranges, and to `getMore` on its cursor. Strength 1 to 5, `caseLevel`, `caseFirst` and `numericOrdering` work; every locale compares as the root locale. A collection created with `collation` uses it as the default for `find`, `aggregate`, `count`, `distinct`, updates, deletes, `findAndModify` and `bulkWrite`, unless the command names its own; `{locale: "simple"}` turns it off. An invalid default collation fails at `create` with 2. While a collation is active, string conditions aren't pushed into SQL, so the query reads more rows.

## Indexes

Create, list and drop indexes as in MongoDB:

```js
db.events.createIndex({ customer_id: 1, at: -1 })
db.events.createIndex({ type: 1 }, { unique: true, name: "type_unique" })
db.events.getIndexes()
db.events.dropIndex("customer_id_1_at_-1")
```

Each index is a set of engine entries kept in the same transaction as each write. A read plans an index range from the filter, then checks every candidate document with the full filter, so an index never changes the answer. `listIndexes` shows the MongoDB name and options.

| Key | What you get |
|---|---|
| `1`, `-1`, compound | An index over the fields, in key order and direction |
| `"hashed"` | An index of a field's hash; at most one hashed field per index |
| Wildcard (`"$**"` or `"path.$**"`) | An index of every field below the path; a compound wildcard index fails with 39662 |
| `"text"` | One per collection, kept current with every write; `$text` uses MongoDB's words and `textScore`. See [Search](search.md#text-indexes-and-text) |
| `"2dsphere"`, `"2d"`, `"geoHaystack"` | Not on the storage engine yet: 39662 `SprigDocFeatureUnsupported` |
| `createSearchIndexes` | `vectorSearch` indexes: see [Vectors](vectors.md#on-the-storage-engine). Full-text `search` indexes for `$search` and `$searchMeta`: see [Search](search.md#search-indexes-search-and-searchmeta) |

Rules and limits:

- `unique: true` makes a unique index. If existing documents break it, the build fails with 11000 `DuplicateKey`.
- A unique index with `partialFilterExpression` is unique only over the documents the filter matches, and a `sparse` unique index only over the documents that have one of its fields. The filter may use equality, `$in`, `$gt`, `$gte`, `$lt`, `$lte`, `$exists: true`, `$type`, `$and` and `$or`. What MongoDB refuses in a partial filter (`$ne`, `$nin`, `$not`, `$exists: false`, `$regex`, `$nor`, or `sparse` together with a filter) fails with 67; on a unique index, a filter value of `null`, an ObjectId or a date fails with 39662. Where the filter's path crosses an array, fewer documents count as inside the index than on MongoDB, so a duplicate can get in. On a non-unique index too, the index holds only the documents `sparse` or the filter include.
- `collMod` with `index: {name, hidden: true | false}` hides an index from plans (not `_id`), and answers `hidden_old` and `hidden_new`; writes keep it current. `hidden: true` in `createIndexes` is recorded but doesn't hide the index.
- An index created without a collation takes the collection's default collation.
- `expireAfterSeconds` makes a TTL index: see [TTL indexes](#ttl-indexes).
- Index paths can't start with `$` or contain a numeric part such as `items.0` (67 `CannotCreateIndex`).
- A second index with the same name and a different key gives 86 `IndexKeySpecsConflict`; the same key under another name gives 85 `IndexOptionsConflict`.

### TTL indexes

A TTL index deletes documents a set time after the date in one field, as in MongoDB. Use it for sessions, events and other data that should age out:

```js
db.events.createIndex({ at: 1 }, { expireAfterSeconds: 86400 })   // delete a day after `at`
db.runCommand({ collMod: "events", index: { keyPattern: { at: 1 }, expireAfterSeconds: 3600 } })
```

```text
{ expireAfterSeconds_old: 86400, expireAfterSeconds_new: 3600, ok: 1 }
```

Which documents expire:

- A document expires once the indexed field holds a date earlier than now minus `expireAfterSeconds`. If the field is an array, the earliest date in it counts.
- Other values never expire: strings, numbers, timestamps, `null`, a missing field and nested arrays.
- With a `partialFilterExpression`, only the documents the filter matches expire.
- Capped collections take TTL indexes too, and expire their documents the same way.

The rules for the index:

- One field, not `_id`. A compound key fails with 67 `CannotCreateIndex` ("TTL indexes are single-field indexes"), and `_id` with 197 `InvalidIndexSpecificationOption`.
- `expireAfterSeconds` is a number from 0 to 2,147,483,647, truncated to whole seconds. In `createIndexes`, a negative, `NaN`, out-of-range or non-numeric value fails with 67; in `collMod`, with 72 `InvalidOptions` or 14 `TypeMismatch`.
- `collMod` with `index: {name | keyPattern, expireAfterSeconds}` changes the seconds of an existing index, or turns a single-field index into a TTL index. The reply carries `expireAfterSeconds_old` (when there was one) and `expireAfterSeconds_new`. An unknown index fails with 27 `IndexNotFound`; `unique` and `prepareUnique` in `collMod`'s `index` fail with 39662.

How expiry runs:

- A sweeper on each node reads each TTL index's date entries older than its `expireAfterSeconds` and deletes their documents, every 60 seconds, as MongoDB's TTL monitor does. A document can therefore outlive its expiry by up to a minute, plus the time the pass takes.
- Each document is checked again under its lock before it is deleted, so refreshing the date keeps it.
- Deletes are ordinary deletes: change streams show them as `delete` events.

The `doc.ttl_interval_seconds`, `doc.ttl_tenant_deletes_per_second` and `doc.multi_write_batch` settings and the `sprig_doc_ttl_*` metrics belonged to the TTL job of SprigDB's earlier MariaDB-based layout, and were removed with it.

### Arrays and multikey queries

An index on a field that holds arrays has one entry per element (a multikey index), so a query on an element value reads only the matching documents. Every candidate is checked with the full filter.

### Automatic indexes

On the storage engine, [automatic indexing](../concepts/automatic-indexing.md) works from SQL statements only, so it builds no indexes for collections yet. In the earlier MariaDB layout it did, naming them `sprig_auto_<hex>`; `listIndexes` hides such indexes unless you pass `showAutoIndexes: true`.

## Validation

Collections take MongoDB's validators: query operators and `$jsonSchema` (MongoDB's full dialect, except the encryption keywords, which give 39662).

```js
db.createCollection("orders_log", {
  validator: { $jsonSchema: {
    required: ["x"],
    properties: { x: { bsonType: "int", minimum: 0 } }
  } }
})
db.runCommand({ collMod: "orders_log", validationLevel: "moderate", validationAction: "warn" })
```

| Option | Values |
|---|---|
| `validationLevel` | `strict` (default), `moderate` (only updates of documents that were valid), `off` |
| `validationAction` | `error` (default), `warn` (logs and writes) |

The gateway checks each document before an insert and after an update is applied, so inserts, updates, replacements, upserts, `findAndModify`, `bulkWrite`, `$merge` and `$out` are all covered. A refused document fails with 121 `DocumentValidationFailure` and MongoDB's `errInfo`: `failingDocumentId`, and `details` clause by clause. In an unordered insert, the valid documents are kept. Inside `findAndModify` the message reads `Plan executor error during findAndModify :: caused by :: Document failed validation`, and inside `$merge` or `$out` `PlanExecutor error during aggregation :: caused by :: …`, as MongoDB words them.

`bypassDocumentValidation: true` on a command, `aggregate` with `$out` or `$merge` included, skips the rules. Once `collMod` sets a validator, a level or an action, `listCollections` shows both `validationLevel` and `validationAction`; `validator: {}` removes the validator.

MongoDB 9.0's level `constraint` (with `collMod`'s `prepareConstraintValidationLevel`) and 8.1's action `errorAndLog` are taken only when the gateway reports at least that version (`mongo.server_version`, a DC or global setting). With the default, 8.0.0, they are refused as MongoDB 8.0 and 7.0 refuse them: 2 `BadValue` for the enumeration value, 40415 `IDLUnknownField` for `prepareConstraintValidationLevel`. On the storage engine `prepareConstraintValidationLevel` isn't built yet (72 `InvalidOptions`).

To check documents with your own code (JavaScript, KIRun or Lua, with reads of other data), declare a validation on the collection with SQL: `CREATE VALIDATION v ON <collection>`. See [Validations on collections](logic.md#validations-on-collections).

A malformed `$jsonSchema` fails at `create` with 9 `FailedToParse`, `$where` or `$text` in a validator with 2 `BadValue`, `$near` with 5626500, and an unknown operator inside `$expr` with 168 `InvalidPipelineOperator`. `collMod` puts `Parsing of collection validator failed :: caused by ::` before the same messages. `$jsonSchema` also works as a query operator in `find` and `$match`.

## Transactions

Multi-document transactions work through the drivers' session API:

```js
const s = db.getMongo().startSession()
s.startTransaction()
s.getDatabase("shop").events.insertOne({ _id: "t2" })
s.getDatabase("shop").events.updateOne({ _id: 20 }, { $set: { t: 1 } })
s.commitTransaction()
```

A transaction is one transaction of the storage engine, kept by the store by its `lsid`. Its outcome is written with its last writes, so a driver that retries `commitTransaction` on another gateway, after a network failure or a gateway restart, gets the true outcome: `ok` if it committed, 251 `NoSuchTransaction` with `TransientTransactionError` if it didn't.

| Setting | Default | Meaning |
|---|---|---|
| `mongo.txn_lifetime_seconds` | `60` | How long a transaction may stay open |
| `mongo.max_open_transactions` | `10000` | Open transactions per gateway; past it, 509 `TooManyOpenTransactions` |
| `mongo.session_timeout_minutes` | `30` | `logicalSessionTimeoutMinutes` |

Inside a transaction, `count`, `listCollections`, `listIndexes`, `drop`, `dropDatabase`, `createIndexes`, `dropIndexes`, `renameCollection`, `listDatabases`, `convertToCapped` and `cloneCollectionAsCapped` fail with 263 `OperationNotSupportedInTransaction`, as do writes to capped collections. `create` is allowed.

`readConcern: {level: "snapshot"}` works inside transactions, and outside them for `find`, `aggregate` (without `$out` or `$merge`), `distinct` and `count`. Other commands with it fail with 72 `InvalidOptions`. A tenant spread over several clusters gets a consistent snapshot per cluster, not one across them.

Retryable writes are on, as in MongoDB: the gateway records each retryable write's result for `mongo.session_record_retention_minutes` (default 35), so a retry returns the first result instead of writing twice.

## Change streams

`watch()` on a collection, a database or the whole deployment (`allChangesForCluster`) opens a change stream over SprigDB's [change feed](../concepts/change-feed.md):

```js
const cs = db.events.watch([ { $match: { operationType: "insert" } } ])
```

- Events: `insert`, `update` (with `updateDescription`), `replace`, `delete`, `drop`, `rename` and `invalidate`. With `showExpandedEvents: true`, also `create`, `createIndexes`, `dropIndexes` and `modify`.
- Documents in events carry the BSON types the client wrote.
- `fullDocument: "updateLookup"`, `"whenAvailable"` or `"required"` give updates the document as that update left it, taken from the change itself; MongoDB gives the current document instead.
- `fullDocumentBeforeChange` needs pre- and post-images on the collection: `db.runCommand({collMod: "events", changeStreamPreAndPostImages: {enabled: true}})`.
- `resumeAfter` and `startAfter` work, also across a move of the tenant to another cluster. `startAtOperationTime` starts the stream at a time: events stamped before it are left out. A time older than the feed's time index reaches back, or than the tenant's last move to another cluster, fails with 286 `ChangeStreamHistoryLost`; a cluster with no time index yet fails with 39802. See [Change feed](../concepts/change-feed.md#starting-at-a-point-in-time).
- The change feed doesn't keep the rows of a single transaction larger than 64 MiB (a bulk load, for example). A change stream reading when such a transaction commits ends with 286 `ChangeStreamHistoryLost`, whichever collections it watches, because it can't be given every row of that transaction. Resuming from before that transaction meets it again, so open a new stream from now and reread what you need from the collections.
- Stages after `$changeStream` may be `$match`, `$project`, `$addFields`, `$set`, `$unset`, `$replaceRoot` and `$replaceWith`.

Row-level security applies to streams: a user sees only events for documents a policy lets them read.

A stream needs `SELECT` and `WATCH` (MongoDB's `find` and `changeStream`) on what it watches. On a single collection without `WATCH`, `watch()` fails with 13 `Unauthorized`; a database or deployment stream leaves such collections out. See [Grants and roles](../security/grants-and-roles.md#change-streams-need-watch).

Documents deleted by a [TTL index](#ttl-indexes) appear as `delete` events.

### Large events

An event can be larger than the document it describes: an update event with `fullDocument` holds the update and the whole document. An event over 16,793,600 bytes (MongoDB's limit, 16 MiB plus 16 KiB) ends its stream with 10334 `BSONObjectTooLarge`, as in MongoDB:

```text
MongoServerError[BSONObjectTooLarge]: Executor error during getMore :: caused by :: BSONObj size: 24000441 (0x16E37B9) is invalid. Size must be between 0 and 16793600(16MB)
```

To avoid it, leave out the large fields with a `$project` stage, or stop asking for `fullDocument`. `$changeStreamSplitLargeEvent`, which splits such events into fragments, isn't supported yet.

### Change-stream counters

`serverStatus` counts change-stream activity on the gateway you're connected to, since it started, under `metrics.changeStreams`:

| Field | Counts |
|---|---|
| `cursor.open.total`, `cursor.totalOpened`, `cursor.lifespan` | Open streams, streams opened, and how long closed ones lived |
| `cursor.batchesReturned` | Batches sent to clients: each first batch and each `getMore` |
| `cursor.docsReturned`, `cursor.bytesReturned` | Events sent to clients, and their BSON bytes |
| `cursor.docsExamined`, `cursor.bytesRead` | Events streams read, and their bytes, before the streams' own pipeline stages |
| `largeEventsFailed` | Streams ended by an event over the limit |
| `largeEventsSplit` | Always `0`: events aren't split |
| `error.nonRetriable.bsonObjectTooLarge` and the other `error.*` fields | Errors that ended streams, by kind |
| `option.*` | Streams opened with each option, such as `fullDocument.updateLookup` |

```js
db.adminCommand({ serverStatus: 1 }).metrics.changeStreams.cursor
```

Events that row-level security hides from a user never reach that user's stream, so they aren't counted.

## Capped collections

```js
db.createCollection("log", { capped: true, size: 1048576, max: 1000 })
```

A capped collection keeps insertion order and deletes its oldest documents when it passes `size` bytes or `max` documents, in the same transaction as the insert. Reads without a sort, or with `{$natural: 1}` or `{$natural: -1}`, follow insertion order, and tailable cursors work. A tailable cursor whose position was deleted fails with 136 `CappedPositionLost`. `collMod` changes `cappedSize` and `cappedMax`, and `convertToCapped` and `cloneCollectionAsCapped` work.

## Use documents from SQL

From a MySQL or MariaDB client, a collection is a table of `_id`, `doc` and an invisible `_types` (see [How documents are stored](#how-documents-are-stored)). Read it with the JSON functions:

```sql
USE shop;

SELECT JSON_VALUE(doc, '$.type') AS type, COUNT(*) AS n
FROM events
GROUP BY 1;

SELECT JSON_VALUE(doc, '$._id')  AS id,
       JSON_VALUE(doc, '$.at')   AS at,
       JSON_VALUE(_types, '$.at') AS at_type     -- 'date'
FROM events
WHERE JSON_VALUE(doc, '$.customer_id') = 42;
```

SQL reads run with SQL's semantics, not MongoDB's: `JSON_VALUE` on an array returns `NULL`, and types come from JSON, so read `_types` when the BSON type matters. An equality on `_id` reads only the matching documents; other conditions read the collection. A collection has no SQL grants of its own: the session needs `SELECT` on the database. Row-level security policies on a collection apply to SQL reads as well. A MongoDB database is visible from SQL once the tenant has an SQL database of that name.

### Write documents from SQL

SQL `INSERT`, `INSERT ... SELECT`, `REPLACE`, `UPDATE`, `DELETE` and `INSERT ... ON DUPLICATE KEY UPDATE` on a collection run through the document store's own write path, the one MongoDB's `insert`, `update` and `delete` use. This works on every SQL port and on the native port (54726), where SQL is the only language. A document written from SQL is the same BSON a MongoDB client would have written, with the same index entries, validation and change events:

```sql
USE shop;

INSERT INTO events (doc, _types) VALUES (
  '{"_id": "6730b2f0c1a4e5d6f7a8b9c0", "customer_id": 42, "type": "checkout",
    "at": "2026-11-07T10:15:00.000Z", "total": 59.90}',
  '{"_id": "objectId", "at": "date", "total": "decimal"}');

UPDATE events SET doc = JSON_SET(doc, '$.status', 'paid', '$.items', 3)
WHERE _id = '6730b2f0c1a4e5d6f7a8b9c0';                        -- like $set

UPDATE events SET doc = JSON_REMOVE(doc, '$.status') WHERE _id = '6730b2f0c1a4e5d6f7a8b9c0';  -- like $unset

REPLACE INTO events (doc) VALUES ('{"_id": 7, "type": "refund"}');      -- like replaceOne with upsert

DELETE FROM events WHERE JSON_VALUE(doc, '$.type') = 'refund';
```

- **`_id`.** It comes from `doc`, or from the `_id` column as a string, or else a new ObjectId is made, as a driver would. `_id` and `doc._id` must agree, and an `UPDATE` can't change `_id`: both fail with 39667 and 39668. Give an ObjectId `_id` its `_types` entry (`{"_id": "objectId"}`), or it is stored as a string.
- **Types.** An `INSERT` reads `doc` with the `_types` you give, by the [type map](#types-and-the-type-map): `{"qty": "long", "at": "date", "price": "decimal"}` stores an int64, a date and a Decimal128. Without an entry, an integer that fits in 32 bits is an int32, a larger one an int64, and a number with a fraction a double. An `UPDATE` keeps each field's BSON type while its new text still fits that type, so `JSON_SET(doc, '$.qty', 8)` keeps an int64 an int64.
- **An `UPDATE` changes fields, as `$set` does.** The fields the new `doc` still has keep their places, `_id` first, and new fields are added at the end in the order MongoDB's `$set` adds them (by field name, numeric names numerically), at every level. A field the new `doc` leaves out is removed. On the MySQL and native ports, SQL's JSON functions print an object's keys sorted and decimals as doubles; the write undoes that, so a Decimal128 keeps its digits unless its value changed. To write a document exactly as given, field order included, use `REPLACE`.
- **Field order on insert** is the order in the JSON text. On the MySQL and native ports, `JSON_OBJECT` and other JSON functions sort an object's keys (shorter first); write the JSON as a string to keep your order.
- **Validation.** The collection's [validator](#validation) and its validations (`CREATE VALIDATION ... ON` the collection) check each new document, as they do for MongoDB writers. A document the validator refuses fails with 39667 and the text `Document failed validation: ` followed by MongoDB's `errInfo` as relaxed Extended JSON, the same details a MongoDB client gets with error 121. A validation's refusal fails with 39863 and its message.
- **Indexes and unique keys.** Every index entry is written with the document. A duplicate `_id` or unique key fails with 1062 (`Duplicate entry '<value>' for key '<index>'`); `INSERT IGNORE` skips the row with a warning instead.
- **Change events.** Change streams see an `insert` for an `INSERT`, an `update` with its `updateDescription` for an `UPDATE` or `ON DUPLICATE KEY UPDATE`, a `replace` for a `REPLACE` of an existing document and a `delete` for a `DELETE`, the same events as for the MongoDB writes they stand for. A rolled-back transaction sends none.
- **Answers.** Affected rows count the documents changed, as for tables: an `UPDATE` that leaves a document as it was doesn't count it, and `REPLACE` and an `ON DUPLICATE KEY UPDATE` that changes a document count 2. The native port counts the documents an `UPDATE` found, changed or not, as it does for table rows.
- **Transactions.** The writes join the SQL transaction, so a table and a collection written in one transaction commit or roll back together, and a failed statement undoes only its own writes. Documents an open transaction wrote are locked: a MongoDB write of one waits for the `COMMIT`. One `UPDATE` or `DELETE` may write a table and one collection; two collections in one statement fail with 39960.
- **Privileges and row-level security.** A write needs `INSERT`, `UPDATE` or `DELETE` on the collection's database (`REPLACE` needs `INSERT` and `DELETE`), else 1142. [Row policies](../security/row-level-security.md) on the collection bind SQL writes as they bind MongoDB's, whether they were made with `sprigCreatePolicy` or written in SQL: an `UPDATE` or `DELETE` skips documents outside the `USING` condition, and a new document outside `WITH CHECK` fails with 39363.
- **Read-only.** `doc.sql_writes = 'off'` (on the collection, its database or the tenant) makes a collection read-only to SQL: writes fail with 39661.

## Use documents over REST

The SQL endpoint takes MongoDB commands with `"language": "mongo"`. The `sql` field holds one command document as Extended JSON:

```sh
curl -s https://db.example.com:8443/v1/databases/shop/sql:execute \
  -H 'Authorization: Bearer <api-key>' \
  -H 'Content-Type: application/json' \
  -d '{"language": "mongo",
       "sql": "{\"find\": \"events\", \"filter\": {\"customer_id\": {\"$gte\": 10}}, \"sort\": {\"_id\": 1}}"}'
```

The command runs as the caller, with the same privileges as on the MongoDB port. A cursor is drained for you: each document is one row in a single `document` column, in relaxed Extended JSON, or canonical Extended JSON (which keeps int32, int64 and double apart) with `"output": "canonical_ejson"`. Any other reply, such as an insert's, is one row. `sql:query` streams the same result as NDJSON, and `max_rows`, `max_bytes` and `timeout_ms` cap it as for SQL.

Over REST:

- `$where` is refused, and so are authentication and fail-point commands (39794 `ER_SPRIG_QUERY_LANGUAGE_INVALID`). Shell syntax such as `db.events.find()` gets 39794 too: send the command document.
- There are no transactions (39794).
- Errors keep SprigDB's and MySQL's numbers where they exist: a duplicate key is 1062 with HTTP 409. Others are 39795 `ER_SPRIG_LANGUAGE_STATEMENT_FAILED`, with MongoDB's code in the message.

See [REST and gRPC](../connect/rest-and-grpc.md) and the [REST API reference](../reference/api.md).

## Other commands

| Command | What it does |
|---|---|
| `explain` | For `find`, `aggregate`, `count`, `distinct`, `update`, `delete` and `findAndModify`: MongoDB's `queryPlanner` and `executionStats`. That is every command MongoDB explains, except `mapReduce`, which SprigDB doesn't offer. Other commands give 39662. See [Explain `findAndModify`](#explain-findandmodify) |
| `sprigCreatePolicy`, `sprigDropPolicy`, `sprigRowSecurity` | Row-level security policies on a collection, with MongoDB filters; see [Row-level security](../security/row-level-security.md) |
| `sprigCall` | Calls a logic function exposed to MongoDB: `db.runCommand({sprigCall: "quote", args: [7, 3]})`. Inside a transaction the call joins it; a failed validation answers 121. See [Logic](logic.md) |
| `setQuerySettings`, `removeQuerySettings` | MongoDB's query settings, such as `reject` and `indexHints` |
| `shardCollection`, `enableSharding` | Answer `ok` and change nothing; collections aren't split into shards on the storage engine yet. The reply's `note` ("SprigDB shards collections itself") is left over from the earlier MariaDB layout and isn't true on the engine |

### Explain `findAndModify`

`explain` of `findAndModify` covers updates, removes and upserts. It never writes:

```js
db.runCommand({
  explain: { findAndModify: "events", query: { _id: 2 }, update: { $set: { seen: true } } },
  verbosity: "executionStats"
})
```

- **The plan.** `winningPlan` is an `UPDATE` or `DELETE` stage over a `LIMIT` (`limitAmount: 1`) over the stages that find the document by `query` and `sort`. On a collection that doesn't exist, it is `EOF`.
- **The counts.** With `executionStats`, the read runs: `nReturned` is the document found, and `nMatched` and `nWouldUpsert` (for an update) or `nWouldDelete` (for a remove) say what the command would do. The write it would send is listed in `queryPlanner.sprig.statements` with MariaDB's plan, marked `write (not sent)`, but isn't run.
- **Not reported:** `nWouldModify`, whether the update would change the document. This is the same as for `explain` of `update`.
- **Row policies apply.** The read runs in your session, so a user bound by a row policy matches only documents that user may see.

## Limits

| Limit | Value | Error |
|---|---|---|
| Document size | 16 MiB of BSON | 10334 `BSONObjectTooLarge` |
| Change-stream event | 16,793,600 bytes of BSON | 10334 `BSONObjectTooLarge`; the stream ends |
| Nesting depth | 32 levels | 39665 `SprigDocTooDeep` |
| Encoded `_id` | 1,024 bytes | 39660 `SprigDocIdTooLong` |
| Duplicate field names, invalid UTF-8 | refused | 2 `BadValue` |
| Collection name | 1 to 255 characters; no `$` or NUL; not `system.*` | 73 `InvalidNamespace` |
| Database name | 1 to 64 characters; none of `/ \ . " $`, space or NUL | 73 `InvalidNamespace` |
| Memory per blocking stage or sort | `doc.agg_stage_memory_bytes`, `doc.max_sort_bytes` (100 MiB each) | spills to disk, or 292 without `allowDiskUse` |
| Memory per command | `mongo.max_operation_memory_bytes` (1 GiB) | 146 `ExceededMemoryLimit` |
| Open cursors | `mongo.max_cursors_per_tenant` (10,000 per tenant per gateway) | 39630 `SprigCursorLimit` |
| Idle cursor lifetime | `mongo.cursor_timeout_ms` (10 minutes) | 43 `CursorNotFound` |

`allowDiskUse` is true by default (`doc.allow_disk_use_by_default`); spill files go to `doc.spill_dir`, within `doc.spill_max_bytes` per gateway and `doc.spill_tenant_max_bytes` per tenant. See [Settings](../reference/settings.md) and [Error codes](../reference/errors.md).

## Not supported

| Feature | What happens |
|---|---|
| Views (`create` with `viewOn` or `pipeline`) | 39662 `SprigDocFeatureUnsupported` |
| Time-series collections, clustered collections, Queryable Encryption (`timeseries`, `clusteredIndex`, `encryptedFields`) | 39662 |
| `mapReduce`, `eval`, the `geoNear` command | 115 `CommandNotSupported` |
| `renameCollection` across databases | 39662 |
| Multikey and wildcard (`$**`) indexes | No multikey indexes; `{"$**": 1}` gives 67 |
| `sparse` and partial semantics on non-unique indexes | Recorded only |
| Locale tailoring in collations | Root collation only |
| `$lookup` with `let`, `$lookup` into SQL tables | Use `pipeline`, or SQL for tables |
| The `$slice` aggregation expression | `$slice` works in projections and `$push` only |
| `$merge` on fields other than `_id`, or with a pipeline in `whenMatched` | 39662 |
| Typed collections and type inheritance | Inheritance works on SQL tables; see [Inheritance](inheritance.md) |
| `$changeStreamSplitLargeEvent` | 9 `FailedToParse`; see [Large events](#large-events) |

## Related

- [MongoDB](../connect/mongodb.md)
- [Search](search.md)
- [Vectors](vectors.md)
- [Cross-model queries](cross-model-queries.md)
- [Change feed](../concepts/change-feed.md)
