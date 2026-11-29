---
title: Change feed
audience: [user, dba, operator]
sidebar:
  order: 8
---

# Change feed

The change feed is SprigDB's ordered record of every committed change to a tenant's data, kept by every node in its change log. Read this page to understand what the feed is, which SprigDB features are built on it, and how your applications can subscribe to changes.

## What it is

Every node writes each committed change of the units it holds to its **change log**, beside the storage engine (`<engine dir>/changes`). The commit log is the change log's write-ahead log, so after a crash the change log is rebuilt to match exactly. Every copy of a replicated tenant writes the same change log from the same entries, so a new leader carries on where the old one stopped.

A **change event** names what you see:

- the tenant, the database and the table;
- the operation: `insert`, `update`, `delete`, or a schema change (`ddl`, `truncate`);
- the row's key, and the row images: the row after an insert or update, and the row before an update or delete, read from the engine's older row version.

SprigDB's internal tables and hidden internal columns never appear, and rows a table rewrite copies are not changes.

Each tenant has its own feed. A feed reads only the tenant's own unit, so one tenant's feed never contains another's changes.

### Order and transactions

Changes arrive in commit order, a whole transaction at a time.

### Resume tokens

Every event carries a **resume token**: an opaque hex string that names a point in the tenant's change log. A consumer that stores the last token it processed can reconnect and continue just after it, with nothing lost and nothing repeated. A token holds a position, never data.

### How far back it reaches

A node keeps seven days of change log, dropping whole segment files older than that. The seven days are fixed: no setting changes them yet. Each unit's change log is also capped at 1 GiB, oldest segments first; set `SPRIGDB_ENGINE_CHANGELOG_MB` on the node to change the cap (0 for none). A resume token older than the oldest change kept fails with 39800 `ER_SPRIG_FEED_HISTORY_LOST` (MongoDB clients see 286 `ChangeStreamHistoryLost`), and the consumer must start again from now.

A stream can also start at a point in time, within the same history; see [Starting at a point in time](#starting-at-a-point-in-time).

### Turning it off

`SPRIGDB_ENGINE_CHANGELOG=off` starts a node without its change log. Every feature below then refuses: change streams, change topics, sinks reading `CHANGES OF` a table, after-commit triggers and Redis keyspace notifications.

## What SprigDB builds on it

| Feature | How it uses the feed |
|---|---|
| [Logic](../data-models/logic.md) | After-commit triggers (`CREATE TRIGGER ... AFTER COMMIT`) run for each matching change, from the trigger's own position |
| [Streams](../data-models/streams.md) | A table's change topic publishes its changes as a Kafka-compatible stream |
| [Sinks](../data-models/sinks.md) | A sink reading `CHANGES OF` a table delivers its changes to an external system |
| [Inheritance](../data-models/inheritance.md) | Keeps materialized copies in member tenants in step with their sources |
| [Redis](../connect/redis.md) | Keyspace notifications (`__keyspace@<db>__:<key>` and `__keyevent@<db>__:<event>` channels, as set by `redis.notify_keyspace_events`) |
| Embedded columns and retrieval indexes | The node that leads the tenant fills them as rows change; see [Retrieval indexes](../sql/retrieval-indexes.md) |

## Subscribing to changes

Applications can watch the feed in three ways. Each needs `SELECT` and `WATCH` on what it watches, and shows only the tables the caller may read and watch, with row-level security applied to each row image (see [Row-level security](../security/row-level-security.md)). Permissions are checked again with every batch, so a revoked grant applies from the next one.

```sql
GRANT SELECT, WATCH ON shop.* TO 'feed_reader'@'%';
```

`ALL PRIVILEGES` and MongoDB's read roles include `WATCH`. See [Grants and roles](../security/grants-and-roles.md#change-streams-need-watch).

### MongoDB change streams

A MongoDB driver's `watch()` works on collections and databases:

```js
const stream = db.collection('events').watch([{ $match: { operationType: 'insert' } }]);
for await (const change of stream) {
  console.log(change.fullDocument);
  saveToken(change._id);   // resume later with { resumeAfter: token }
}
```

Supported:

- `insert`, `update` (with `updateDescription`), `replace` and `delete` events, and `drop`, `rename` and `invalidate` when a watched collection is dropped or renamed;
- `fullDocument: 'updateLookup'`, `'whenAvailable'` and `'required'`, and `fullDocumentBeforeChange` when the collection has `changeStreamPreAndPostImages` on;
- `resumeAfter` and `startAfter` with the event's `_id` (the feed's resume token);
- pipeline stages that work on one event at a time: `$match`, `$project`, `$addFields`, `$set`, `$unset`, `$replaceRoot`, `$replaceWith`;
- `showExpandedEvents` for `create`, `createIndexes`, `dropIndexes` and `modify`.

`startAtOperationTime` starts a stream at a time, as `start_at_hlc` does below. `watch()` on a collection without `WATCH` fails with 13 `Unauthorized`; a database stream leaves such collections out. Documents a TTL index deletes appear as `delete` events. An event over 16,793,600 bytes ends the stream with 10334 `BSONObjectTooLarge`, as in MongoDB, and `serverStatus` counts streams' batches, events and bytes; see [Documents](../data-models/documents.md#large-events). See [MongoDB](../connect/mongodb.md).

### Server-Sent Events, WebSocket and NDJSON

Over HTTP, watch a database's tables at `GET /v1/databases/{database}/changes`. The `Accept` header picks the framing:

| Request | Framing |
|---|---|
| `Accept: text/event-stream` | Server-Sent Events: `id: <token>`, `event: <op>`, `data: <JSON>` |
| `Upgrade: websocket` (HTTP/1.1) | One JSON text frame per event |
| Anything else | NDJSON: one JSON object per line |

| Query parameter | Meaning |
|---|---|
| `objects` | Tables to watch, comma-separated or repeated. Default: every table of the database you may read and watch. A named table without `SELECT` or `WATCH` fails with 1142 |
| `start_after` | Resume just after this token. SSE clients can send `Last-Event-ID` instead |

```sh
curl -N https://db.example.com:8443/v1/databases/shop/changes?objects=orders \
  -H 'Accept: text/event-stream' \
  -H 'Authorization: Bearer <api-key>'
```

```text
id: 01000000000000002a...
event: insert
data: {"resume_token":"01000000000000002a...","object":"orders","model":"table","op":"insert","key":"{\"id\":1}","after":"{\"id\":1,\"status\":\"paid\",\"total\":42.50}","commit_hlc":"..."}
```

| Field | Meaning |
|---|---|
| `resume_token` | Resume after this event |
| `object` | The table |
| `op` | `insert`, `update`, `delete`, `ddl`, `truncate` or `heartbeat` |
| `key` | The row's key, as a JSON string |
| `after` | The row after the change, as a JSON string |
| `update` | For an update, the changed columns, as a JSON string |
| `ddl` | For `ddl`, the statement, with logical names |
| `commit_hlc` | The commit's timestamp in SprigDB's hybrid logical clock |

When nothing changes for `api.stream.heartbeat_seconds` (15), the stream sends a `heartbeat` event carrying the latest token, so a quiet stream still moves its resume point on. Changes to rows you may not see also move the token on, without showing you the row.

### Starting at a point in time

Instead of a resume token, a stream can start at a time: `start_at_hlc`, a hybrid logical clock value (the `commit_hlc` of an event, for example), as a query parameter (`?start_at_hlc=...`) or the `Changes.Watch` field. The stream sends the tenant's changes committed at or after it. A MongoDB change stream does the same with `startAtOperationTime`.

- Give either `start_after` (or `Last-Event-ID`) or `start_at_hlc`, not both: 39801.
- SprigDB starts reading a segment or two before the time, and leaves out the earlier events.
- A time older than the change log keeps fails with 39800.

### gRPC

The same stream is the `Changes.Watch` server-streaming call of the `sprig.v1` API, one `ChangeEvent` message per event, on the gateway's HTTP ports. See [REST and gRPC](../connect/rest-and-grpc.md).

### Limits

| Setting | Default | Meaning |
|---|---|---|
| `api.stream.max_per_tenant` | 1000 | Open change streams per tenant per gateway; past it, 39780 `ER_SPRIG_RATE_LIMITED` |
| `api.stream.max_buffered_events` | 10000 | A client further behind gets 39790 `ER_SPRIG_STREAM_SLOW_CONSUMER`, and the stream ends; resume from the last token |
| `api.stream.heartbeat_seconds` | 15 | Heartbeat interval on a quiet stream |

The three settings can be set for a tenant or globally. A `Sprig-Space` header (gRPC metadata `sprig-space`) makes the subscriber's session act in that space, as `USE SPACE` does.

## Errors

| Code | Name | When |
|---|---|---|
| 1142 | `ER_TABLEACCESS_DENIED_ERROR` | A named table you can't read (`SELECT command denied`) or watch (`WATCH command denied`) |
| 13 | `Unauthorized` (MongoDB) | `watch()` on a collection without `WATCH` |
| 39800 | `ER_SPRIG_FEED_HISTORY_LOST` | The start point is older than the history the change log keeps |
| 39801 | `ER_SPRIG_FEED_BAD_RESUME_TOKEN` | The token is malformed or belongs to another tenant, or both a token and `start_at_hlc` were given |
| 39780 | `ER_SPRIG_RATE_LIMITED` | Too many open streams for the tenant on this gateway |
| 39790 | `ER_SPRIG_STREAM_SLOW_CONSUMER` | The client fell too far behind; resume from the last token |

## Not supported yet

- A SQL statement for subscribing to changes. Use one of the transports above, a change topic or a sink.
- MongoDB's `$changeStreamSplitLargeEvent`. An event over 16,793,600 bytes ends a MongoDB change stream with 10334.

## Related

- [Streams](../data-models/streams.md)
- [Sinks](../data-models/sinks.md)
- [REST and gRPC](../connect/rest-and-grpc.md)
- [MongoDB](../connect/mongodb.md)
