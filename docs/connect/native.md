---
title: SprigDB native protocol
audience: [user, dba, operator]
sidebar:
  order: 9
---

# SprigDB native protocol

SprigDB has its own binary protocol on port 54726. One connection carries many sessions side by side, pipelined requests, row batches with flow control, and cancellation by request. It runs the same SQL, with the same accounts, privileges, row-level security and error numbers, as the MySQL protocol on 3306.

Its language is SDSQL, SprigDB's SQL, for every data model: tables, collections, key-value data, graphs, streams and queues, in one session and one transaction (see [SDSQL for each model](#sdsql-for-each-model)). Connect with `sprig --protocol native`, or from code with a SprigDB driver: Rust (`sprig-driver`), TypeScript and JavaScript (a promise API like `mysql2`'s), Python (DB-API 2.0), Java (JDBC 4.2) and Go (`database/sql`). They are in the repository's `drivers/` folder and are not on package registries yet. The listener is on by default, with TLS required. Driver authors: see the [native protocol reference](native-protocol.md).

## The listener

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `listener.native.enabled` | bool | `true` | Serve the native protocol |
| `listener.native.bind` | text | `0.0.0.0:54726` | Address and port |
| `listener.native.tls` | text | `required` | `required`, `optional` or `off` |
| `listener.native.cert` | text | `default` | Certificate bundle |
| `listener.native.client_cert` | text | `off` | Client certificates: `off`, `optional` or `required` (see [Client certificates](../security/tls.md#client-certificates)) |

To turn it off (no native clients, or the port is needed for something else):

```sh
sprigctl settings set listener.native.enabled false --scope global --reason "no native clients"
```

With TLS, the connection is TLS from its first byte, with ALPN `sprig/1`. If port 54726 is taken when the listener starts, the gateway tries again 5 times, a second apart, and then reports the error. Port 54726 is in the range Linux hands out for outgoing connections, so reserve it on the host (`sysctl -w net.ipv4.ip_local_reserved_ports=54726`) to keep it free.

Native-protocol settings, at the `dc` and `global` scopes. A connection takes them when it opens:

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `native.max_frame_mb` | int | `16` | Largest frame body, both ways, 1 to 256 MiB |
| `native.max_channels` | int | `64` | Channels (sessions) one connection may have open |
| `native.max_pipelined` | int | `128` | Requests in flight per channel; more are refused one by one |
| `native.initial_window_kb` | int | `1024` | Bytes of a result sent before the client's first `Credit` |
| `native.batch_rows` | int | `500` | Rows per `RowBatch` frame; a batch also ends at 1 MiB |
| `native.compression` | text | `lz4,zstd` | Frame compression accepted: `lz4,zstd`, `lz4`, `zstd` or `none`; the client picks |
| `native.idle_timeout_seconds` | int | `28800` | A connection with nothing in flight closes after this long without a frame (4031) |

## Connect with sprig

Give the profile the native endpoint and the CA your gateway's certificate chains to, then use `--protocol native`:

```toml
[profiles.prod]
url = "https://db.example.com:8443"
user = "acme.app"
native = "db.example.com:54726"
ca_file = "/etc/sprig/ca.pem"
```

```sh
sprig -p prod --protocol native -d shop
sprig -p prod --protocol native -d shop -e 'SELECT COUNT(*) FROM orders'
```

`sprig` logs in with SCRAM-SHA-256, so the password never crosses the wire, and checks the server's certificate. `native_tls = false` turns TLS off, for a listener with `listener.native.tls = off`. Ctrl-C cancels the running statement on the same connection, and the session keeps its database, variables and transaction. See [sprig](../tools/sprig.md#native-protocols).

## SDSQL for each model

| Model | Read | Write |
|---|---|---|
| Tables | SQL | SQL |
| [Collections](../data-models/documents.md) | A table with `_id` and `doc` (JSON): `SELECT JSON_VALUE(doc, '$.name') FROM shop.users` | `INSERT`, `REPLACE`, `UPDATE`, `DELETE` and `INSERT ... ON DUPLICATE KEY UPDATE` on the collection (below) |
| [Key-value](../data-models/key-value.md) | Tables `redis.db<n>`, `redis.db<n>__hash`, `__list`, `__set`, `__zset` | The `CALL sprig.kv_*` procedures (below) |
| [Graphs](../data-models/graphs.md) | `GRAPH_TABLE (graph MATCH ... COLUMNS (...))` | `INSERT INTO GRAPH`, `MERGE INTO GRAPH`, `UPDATE GRAPH ... FROM`, `[DETACH] DELETE ... FROM GRAPH`, each with `RETURNING` (below) |
| [Streams](../data-models/streams.md) | A stream reads like a table: `SELECT ... FROM order_events` | `INSERT INTO order_events (key, value, headers) VALUES (...)` |
| [Queues](../data-models/queues.md) | A queue reads like a table of its messages | `CALL sprig.mq_publish(exchange, routing_key, body, properties)`, `CALL sprig.mq_ack(token)` |
| [Vectors](../data-models/vectors.md), [search](../data-models/search.md) | `VEC_DISTANCE_COSINE(...)`, `MATCH ... AGAINST` | SQL on the table's columns |

A collection is written with plain SQL on its table. Each statement goes through the document store's own write path, so the document is the same BSON a MongoDB client would have written, with the same index entries, validation and change events:

```sql
INSERT INTO events (doc, _types) VALUES (
  '{"_id": "6730b2f0c1a4e5d6f7a8b9c0", "customer_id": 42, "at": "2026-11-07T10:15:00.000Z", "total": 59.90}',
  '{"_id": "objectId", "at": "date", "total": "decimal"}');
UPDATE events SET doc = JSON_SET(doc, '$.status', 'paid') WHERE _id = '6730b2f0c1a4e5d6f7a8b9c0';   -- like $set
REPLACE INTO events (doc) VALUES ('{"_id": 7, "type": "refund"}');                                  -- like replaceOne with upsert
DELETE FROM events WHERE JSON_VALUE(doc, '$.type') = 'refund';
```

`_types` gives the BSON types JSON can't show (ObjectId, date, Decimal128, int64). An `UPDATE` keeps each field's type and position, as `$set` does. On this port, an `UPDATE`'s affected rows count the documents it matched, changed or not, as for table rows. See [Documents: write documents from SQL](../data-models/documents.md#write-documents-from-sql) for `_id`, validation (39667), unique keys (1062) and transactions.

Key-value data is written with the `CALL sprig.kv_*` procedures. Each runs one Redis command through the same code as port 6379, so a key written this way reads back over Redis as if a Redis client had written it, with the same type, expiry and version. Prepared statements take `?` for any argument.

```sql
CALL sprig.kv_set('redis.db0', 'session:42', '{"user": 7}', 1800000);   -- SET ... PX 1800000
CALL sprig.kv_hset('redis.db0', 'customer:7', 'name', 'Asha', 'city', 'Pune');
CALL sprig.kv_zincr('redis.db0', 'leaderboard', 10, 'asha');
CALL sprig.kv_lpush('shop.jobs', 'queue', CONCAT('order:', 991));         -- an API namespace
```

The procedures:
- **Strings:** `kv_set`, `kv_incr`, `kv_incrbyfloat`, `kv_append`.
- **Keys:** `kv_del`, `kv_expire`, `kv_expireat`, `kv_persist`.
- **Hashes:** `kv_hset`, `kv_hdel`, `kv_hincr`.
- **Lists:** `kv_lpush`, `kv_rpush`, `kv_lpop`, `kv_rpop`.
- **Sets:** `kv_sadd`, `kv_srem`.
- **Sorted sets:** `kv_zadd`, `kv_zrem`, `kv_zincr`.

Each returns the Redis reply as a row. Their arguments are in [Key-value: write it from SQL](../data-models/key-value.md#write-it-from-sql). On a new tenant the first call on `redis.db<n>` (or the first Redis login) makes the `redis` database the tables read in; before that, `SELECT ... FROM redis.db0` answers 1049.

A native graph is written with graph statements that use `GRAPH_TABLE`'s `MATCH ... WHERE` for the nodes they work on:

```sql
INSERT INTO GRAPH social (:Person {name: 'Ann', age: 31}), (:Person {name: 'Bob', age: 40});
INSERT INTO GRAPH social (a)-[:KNOWS {since: 2020}]->(b)
  FROM MATCH (a IS Person), (b IS Person) WHERE a.name = 'Ann' AND b.name = 'Bob';
MERGE INTO GRAPH social (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1;
UPDATE GRAPH social SET p.age = p.age + 1 FROM MATCH (p IS Person) WHERE p.age >= 40 RETURNING p.name, p.age;
DETACH DELETE p FROM GRAPH social MATCH (p:Person {name: 'Cat'});
```

A source can also be an SQL query, which loads a graph from your tables. See [Graphs: write a graph from SQL](../data-models/graphs.md#write-a-graph-from-sql) for the forms and what they refuse (39900). A statement can join any of these models, and one transaction can write several of them (see [Cross-model queries](../data-models/cross-model-queries.md)).

## How a connection runs

```text
client                                         server
TLS (ALPN sprig/1), unless listener.native.tls = off
preface "SPRIG\0" 01 00, Hello          ->
                                        <-     Welcome: version, codec, logins, limits
AuthStart (AuthChallenge/AuthResponse)  <->    AuthOk | Error, then close
Request{open_channel n} on 0            ->     Done | Error on 0
Request{sql} on n (pipelined)           ->     ResultHeader, RowBatch*, Done | Error
Credit, Cancel on n; Ping               ->     more rows; Done{cancelled}; Pong
Request{close_channel n} on 0           ->     Done on 0
```

Every frame has a 12-byte header (length, kind, flags, channel, request id) and a protobuf body. Row batches use a compact binary row format. `Welcome` states the server's limits, which come from the settings above.

## Logins

`Welcome` lists the login mechanisms the connection may use:

| Mechanism | Offered | What it checks |
|---|---|---|
| `SCRAM-SHA-256` | always | The account's password, as on MongoDB's port; the password never crosses the wire |
| `BEARER` | over TLS, or from a loopback address | An API key or an identity provider's token, as on HTTP |
| `EXTERNAL` | over TLS with a verified client certificate | The certificate, for an account created `REQUIRE X509`, `SUBJECT` or `ISSUER` |

The login name names the tenant: `acme.app` is user `app` of tenant `acme`. Every login runs the same checks as on the other ports: host patterns, locked accounts, failed-login throttling, `REQUIRE SSL`, and residency. See [Accounts and logins](../security/accounts-and-logins.md).

## Channels are sessions

A channel is a gateway session, with its own current database, variables, transaction and prepared statements. Open one on channel 0 with `open_channel`, naming a database if you like. A connection can hold up to `native.max_channels` channels, and their statements run side by side.

- `SHOW PROCESSLIST` lists each channel as a session with protocol `native`.
- `performance_schema.session_connect_attrs` lists the driver's name and version (`_client_name`, `_client_version`) and the attributes it sent, such as the Rust driver's `application`.
- `KILL QUERY id` stops a channel's running statement. `KILL id` ends the channel (1927), and the rest of the connection carries on.
- A drain, or a listener made stricter, sends `Goaway` (39000). Running statements finish, and each channel closes at its next point outside a transaction.
- A session closed for a reason that holds for the whole connection ends the connection with `Goaway` and that error, after each channel's own error. Such reasons are the tenant served by another node (39502), a drain, a revoked account and a retired listener. A transaction still open finishes first. A `COMMIT` of unknown outcome (39441) ends only its own channel.

## On several nodes

Connect to any node. When another node leads the login's tenant, the node you reached hands the connection to it at `AuthStart`, as on the other ports. The serving node goes on with the compression, connection id and limits that `Welcome` gave, so a client sees no difference.

- If no node takes the connection, `AuthStart` gets 39788 instead of an answer. The error is retryable.
- When the tenant moves to another node, the connection ends with `Goaway` 39502 once its channels are outside a transaction. Reconnect, through any node, and you reach the new leader. A statement running at the time ends as a lost connection.

The login name is how the tenant is found. A `BEARER` login with no tenant in its name (and no tenant SNI) is served by the node it reached.

### When a node stops answering

A node can stop answering without closing its connections: a frozen process, a host that lost power, or a network cut. The operating system can take many minutes to notice, so the SprigDB drivers check each socket themselves, with a **liveness timeout** of 2 s by default:

- While a request waits on a socket and nothing has arrived for half the timeout, the driver sends a `Ping`. The gateway answers it even while a statement runs, so a long statement isn't cut.
- When nothing at all has arrived for the whole timeout, the driver closes the socket. The requests waiting on it fail as on a broken connection, with error 2013 `NO_ANSWER` (SQLSTATE `08S01`; in Java an `SQLException` with SQLSTATE `08S01`). Such a request may or may not have run. In the smart driver (below), the sessions on the socket reopen at their next call, on the node that leads the tenant then.
- A socket with nothing waiting sends nothing, so `native.idle_timeout_seconds` still closes idle connections.
- A pause of the client itself, such as a garbage-collection pause or a suspended VM, doesn't close the connection. A check that runs late sends a `Ping` and leaves the decision to the next check, but only once per silence: a client that runs late on every check (a starved runtime, a busy JVM, a throttled container) still closes a frozen node's socket, within the liveness timeout plus two checks.

| Driver | Option | Turn it off |
|---|---|---|
| Rust (`sprig-driver`) | `Config::liveness_timeout` | `Duration::ZERO` |
| Go | DSN `livenessTimeout=` (a duration), or `Config.LivenessTimeout` | `0` |
| Java | URL parameter or property `livenessTimeoutMs=` | `0` |
| TypeScript, Python | Not settable: always 2 s | |

The check works on a single connection and in the smart driver (the drivers' multi-node mode, given several node addresses). The smart driver also stops using a node that doesn't answer, for 5 s:

- When the liveness check closes one of a node's sockets, the driver closes the node's other sockets too and opens no new session there, so all of the node's sessions move to the new leader together. With the defaults, sessions leave a frozen leader in a little over 2 s.
- When a connect or login to a node times out, the driver doesn't dial the node or follow a redirect to it, but it keeps using the sockets already open to it. A node that is slow to accept logins keeps the sessions it already serves.
- The 5 s count from the moment the socket closed or the connect timed out, and a later login to the node that succeeds ends them early. A node is still tried when every node is skipped.

Each driver's README in `drivers/` lists its other smart-driver options.

## Requests and results

On a channel, requests answer in the order they were sent, and up to `native.max_pipelined` may be in flight. A request is one of:

- a query, with or without parameters;
- a prepare, which answers with the statement's columns and parameters and an id;
- an execute of that id, with parameters;
- a close of that id.

Results stream as `RowBatch` frames, then a `Done` with the affected rows, last insert id and warnings. Each request has a byte window, `native.initial_window_kb` at first, which the client widens with `Credit`. Rows wait at the server while the window is full, so a slow reader doesn't fill the gateway's memory.

A request may set a deadline, a row cap or a byte cap:

- past the deadline the statement stops with 3024;
- at a cap the result ends with `Done{truncated}`, and the statement stops (1317).

`Cancel` stops a running request, which answers `Done{cancelled}`. A cancelled request that hadn't started answers the same way at once.

### Read your writes

Each `Done` carries the session's read-your-writes token, and a request that committed also gets the commit's timestamp. Hand the token to another session, on any connection or node, and its reads see those writes, also when they run on a copy (see [Read routing](../performance/read-routing.md)). In the Rust driver:

```rust
let w = writer.query("INSERT INTO orders VALUES (1, 'new')").await?;
reader.read_after(&w.ryw_token);
let r = reader.query("SELECT status FROM orders WHERE id = 1").await?;
```

The token is the session's `@sprig_read_token`. Reads at a past timestamp (`as_of`) aren't served yet.

## Errors you may see

Errors carry the same numbers and SQLSTATEs as on 3306, plus a name and whether a retry may help. A retryable error says how long to wait first, and 39502 names the node to reconnect to when the server knows it (see the [reference](native-protocol.md#statements)).

| Code | When |
|---|---|
| 39150 `ER_SPRIG_NATIVE_PROTOCOL` | A protocol violation: a bad preface or frame, an unknown request, a request id reused while in flight. A violation on channel 0 ends the connection with `Goaway` |
| 1045 | A refused login |
| 3159 | `BEARER` over plain TCP from a non-loopback address |
| 1043 | The login didn't finish within the listener's handshake timeout |
| 4031 | The connection was idle past `native.idle_timeout_seconds` |
| 39000 | The gateway is draining; reconnect |
| 39502 | The tenant is served by another node now; reconnect |
| 39788 | The connection couldn't be handed to the node serving the tenant; retry |
| 1927 | The channel's session was killed |
| 1317 | The statement was cancelled, killed, or stopped at a cap |
| 3024 | The request's deadline passed |
| 1243, 1210 | An unknown statement id, or the wrong number of parameters |

## Monitoring

The `sprig_native_*` metrics count connections, channels, logins (by mechanism and result), requests (by operation and result), bytes and `Goaway` reasons. See the [metrics reference](../reference/metrics.md).

## Related

- [Connect to SprigDB](overview.md)
- [Native protocol reference](native-protocol.md)
- [sprig](../tools/sprig.md)
- [MySQL and MariaDB](mysql-and-mariadb.md)
- [Accounts and logins](../security/accounts-and-logins.md)
- [Row-level security](../security/row-level-security.md)
- [TLS](../security/tls.md)
- [Monitoring](../operate/monitoring.md)
