---
title: Key-value
audience: [user, dba]
sidebar:
  order: 3
---

# Key-value

SprigDB stores keys and their values and serves them over the Redis protocol, a REST and gRPC key-value API, and SQL. Use it for sessions, caches, counters, leaderboards and queues of work that your application already writes with a Redis client, without running a separate Redis server.

## Redis databases on the storage engine

On SprigDB's storage engine, each Redis database (`SELECT n`) is stored by the engine's own Redis store, in the tenant's range of keys: each key has a metadata entry (its type, and a small hash or list inline), element entries, and an expiry entry.

- **A batch, one commit.** The commands a client pipelines run as one engine transaction with one commit, and each reply goes out only once that commit is durable. A command that fails its own check (`WRONGTYPE`, a value that isn't an integer) changes nothing, and the rest of the batch still applies, as in Redis.
- **Hot keys.** Batches that all write one key queue on it and run in turn as one transaction, so many clients on one counter share a lock hand-off and a log sync.
- **Linearizable per key.** Writes of a key run one after another; reads take no lock and see the latest version queued for commit.
- **Expiry** is lazy, as in Redis: a key whose time has passed reads as absent at once, and the next write of it removes it. A sweeper deletes the keys nobody touches, to give their space back.
- **Transactions and scripts.** `MULTI`/`EXEC` and Lua scripts commit once, whatever keys they touch: a tenant's Redis databases are all in its own unit.
- **From SQL**, Redis database `n` reads as read-only tables of the database named by `redis.logical_database` (`redis`): `db<n>` (`k`, `type`, `v`, `expires_at`) and `db<n>__hash`, `__list`, `__set` and `__zset` for the elements, at the statement's snapshot, with expired keys hidden. SQL writes them with the `CALL sprig.kv_*` procedures (see [Write it from SQL](#write-it-from-sql)); `INSERT`, `UPDATE` or `DELETE` on one fails with 39729. They need `SELECT` on the table's name or on the database. A tenant's `redis` database is made, empty, the first time it uses Redis: at its first Redis login, or its first `CALL sprig.kv_*` on `redis.db<n>`, whoever logs in (no `CREATE` needed). Until then `SELECT ... FROM redis.db0` answers 1049 (unknown database). If you drop it, the next Redis login or call makes it again; the keys are never in it, so dropping it deletes none.
- **Search** (`FT.CREATE`, `FT.SEARCH` with full-text terms, `KNN`, tags and numbers) works on database 0; see [Search](search.md#query-from-redis). `FT.AGGREGATE` isn't on the storage engine yet.
- **Row-level security per key.** Policies on `redis.db<n>` bind the Redis commands on database `n` as they bind SQL reads of it: for a user they bind, hidden keys read as absent, writes outside the policies answer 39363, and scripts, `SORT` with `BY` or `GET`, `RANDOMKEY`, `FLUSHDB`, `FT.*` and commands that reach another database with policies answer 39366. The first `GRANT` or policy statement naming `redis.db<n>` makes its catalog objects. A bound user's commands cost one to three SQL statements each; others run as before. See [Row-level security](../security/row-level-security.md#redis-databases).
- **Not on the storage engine yet:** sharding.

## API namespaces on the storage engine

On a database stored on the engine, each namespace you use through the REST and gRPC key-value API is an engine object of its own, with the same layout as a Redis database.

- **One transaction per call.** `Get`, `Put`, `Delete`, `Scan` and `Exec` each run as one engine transaction on the namespace.
- **Versions** (`version`, `if_version`, and `Delete`'s `if_version`) are opaque 63-bit numbers. Every write renews a key's version, a Redis command through `Exec` that changes the key included.
- **Moving in.** A namespace made by the API before this change is copied in the first time a gateway uses it: every live key, element, expiry and version is kept, and then its old tables are dropped. While a large namespace is being copied, other calls get 39131, which is safe to retry.
- **`Exec`** runs on database 0 of the namespace only (`SELECT` of another database is out of range) and `FT.*` commands are refused.
- **Rights:** `Get` and `Scan` need `SELECT`, `Put` needs `INSERT` and `Delete` needs `DELETE`, on the namespace's name or its database (1142 otherwise); the first write, which makes the namespace, needs `CREATE`. `Exec` checks each command as port 6379 does. gRPC calls are sent to the node that leads the tenant's data, as REST calls are.
- **From SQL**, a namespace reads as five read-only tables under its own name, in the namespace's database: `carts` (`k`, `type`, `v`, `expires_at`) and `carts__hash`, `carts__list`, `carts__set` and `carts__zset`, at the statement's snapshot. SQL writes a namespace with `CALL sprig.kv_*`; `INSERT`, `UPDATE` or `DELETE` on one of its tables fails with 39729.
- **Its names are reserved.** The five names are catalog objects of the namespace. `CREATE TABLE`, `CREATE VIEW`, `CREATE SEQUENCE` or `RENAME TABLE ... TO` one of them answers 1050; `DROP TABLE`, `ALTER TABLE` or `TRUNCATE` of one answers 1347 ("it is a key-value namespace"). Making a namespace under a name that a table, view or other relation already holds answers 1050. A namespace made before this change gets its objects the next time it is used.
- **Grants.** `GRANT SELECT ON shop.carts TO ...` (and the other privileges) attach to the namespace, and the API and SQL both honour them.
- **`DROP DATABASE`** deletes the keys of the database's namespaces, after the drop. If that clean-up is cut short (a restart), the next `DROP DATABASE` in the tenant finishes it.
- **Row-level security per key.** Policies go on the namespace's key table, `db.<ns>`, as on any table:

  ```sql
  CREATE POLICY own_carts ON shop.carts FOR ALL TO PUBLIC
    USING (k LIKE CONCAT('/users/', SPRIG_USER_ID(), '/%'))
    WITH CHECK (k LIKE CONCAT('/users/', SPRIG_USER_ID(), '/%'));
  ALTER TABLE shop.carts ENABLE ROW LEVEL SECURITY;
  ```

  While a policy binds the caller, every API call asks the caller's own SQL session about the keys it touches, so the rules are exactly SQL's. A key the policies hide reads as absent: `Get` answers not found, `Scan`, `KEYS` and `SCAN` leave it out, `DBSIZE` counts only visible keys, and a command run through `Exec` sees it as missing. A delete removes a key only when it is visible and the `DELETE` policies allow it, and otherwise reads as absent. Any other write (a `Put`, or a write command through `Exec`, for every key it names) answers 39363 when the key exists but is hidden, or the new row fails the `UPDATE` or `INSERT` policy's `WITH CHECK`; the new row is `(k, type, v, expires_at)` with the value and type being written. Under a binding policy, scripts (`EVAL`, `FCALL`, `SCRIPT`, `FUNCTION`), `SORT` with `BY` or `GET`, `RANDOMKEY`, `FLUSHDB`, `FLUSHALL`, `SWAPDB`, `MOVE`, `MIGRATE`, pub/sub, `MEMORY` and any command whose keys can't be told from its arguments answer 39366. The element tables (`carts__hash` and the rest) follow the key table's policies; a policy on an element table itself answers 39364. As for tables, the namespace's owner (a user who can `ALTER` it) is exempt unless the security is `FORCE`d, and `BYPASS RLS` users are too. The check and the command are separate steps, and a call costs one to three extra SQL statements while a policy binds (none otherwise).
- **Not on the storage engine yet:** key locations and `GeoSearch` (39960), and search indexes on a namespace (39823).

## Namespaces and Redis databases

A **namespace** is a set of keys inside one of your databases, kept as one object of the storage engine and made the first time you write it. SQL reads it as five read-only tables (see [Read it from SQL](#read-it-from-sql)).

**Redis databases are namespaces.** The Redis database that `SELECT n` chooses is the namespace `db<n>` in your tenant's database `redis`. So `SELECT 0` writes the keys SQL reads as `redis.db0`, and `SELECT 3` those of `redis.db3`.

| Setting | Default | Meaning |
|---|---|---|
| `redis.logical_database` | `redis` | The database that holds the Redis databases' namespaces |
| `redis.databases` | `16` | The highest `SELECT` index plus one (1 to 1024) |

Each tenant has its own `redis` database, so two tenants writing the key `session:42` never see each other's value.

**API namespaces** are the ones you name in a REST or gRPC call: `POST /v1/databases/shop/namespaces/cache:put` creates and uses the namespace `cache` in the database `shop`. A namespace name is 1 to 40 letters, digits or underscores.

## Data types

| Type | Stored as | Redis commands |
|---|---|---|
| String | the key row's `v` column (`LONGBLOB`) | strings, bit operations, `BITFIELD` |
| Hash | one element row per field | `H*` |
| List | one element row per item, with a position | `L*`, `R*`, `B*POP` |
| Set | one element row per member | `S*` |
| Sorted set | one row per member, with a `DOUBLE` score | `Z*`, and the geo commands |

Values are binary-safe. `TYPE` answers `string`, `hash`, `list`, `set` or `zset`. A command on a key of the wrong type fails with Redis's `WRONGTYPE Operation against a key holding the wrong kind of value` (39730 `ER_SPRIG_KV_WRONG_TYPE` on the REST API).

Streams (`X*` commands) and HyperLogLog (`PF*` commands) aren't supported. See [What's not supported](#whats-not-supported).

## Use it from Redis

Turn on the Redis listener with `listener.redis.enabled` (port 6379, TLS required by default), then log in with your SprigDB account. A dotted user name names the tenant:

```sh
redis-cli -p 6379 --tls --user acme.app --pass '<password>'
```

The tenant can also come from `listener.redis.tenant`. One-argument `AUTH <password>` logs in as `redis.default_user`; while that setting is empty, it fails with `ERR AUTH <password> called without any password configured`. See [Redis](../connect/redis.md) for clients and TLS.

SprigDB answers as Redis 7.2 (`redis.server_version`), in RESP2 and RESP3 (`HELLO 3`). Commands keep Redis's arguments, options and reply texts:

```text
SET session:42 '{"user":7}' EX 1800
GET session:42
HSET customer:7 name Asha city Pune
HGETALL customer:7
ZADD leaderboard 1500 asha 1200 ravi
ZRANGE leaderboard 0 -1 REV WITHSCORES
LPUSH jobs:email job-1 job-2
BRPOP jobs:email 5
```

Every command runs as SQL statements through your own session, so your grants and row-level security apply to it. A policy on the key-value table also covers the elements of its hashes, sets, lists and sorted sets, even when it reads the value or the type; a bound user can't read the element tables directly (1142). A command the account isn't allowed to run on that table answers `NOPERM this user has no permissions to run this command on this data: ...`.

### Commands by type

These commands are built. Each takes Redis 7.2's options.

| Group | Commands |
|---|---|
| Strings | `GET`, `SET` (`NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`), `SETNX`, `SETEX`, `PSETEX`, `GETSET`, `GETDEL`, `GETEX`, `MGET`, `MSET`, `MSETNX`, `APPEND`, `STRLEN`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `INCRBYFLOAT`, `GETRANGE`, `SUBSTR`, `SETRANGE`, `LCS` |
| Bits | `SETBIT`, `GETBIT`, `BITCOUNT`, `BITPOS`, `BITOP`, `BITFIELD`, `BITFIELD_RO` |
| Keys | `DEL`, `UNLINK`, `EXISTS`, `TOUCH`, `TYPE`, `RENAME`, `RENAMENX`, `COPY` (with `DB` and `REPLACE`), `MOVE`, `KEYS`, `SCAN` (`MATCH`, `COUNT`, `TYPE`), `RANDOMKEY`, `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `OBJECT`, `SORT`, `SORT_RO` |
| Expiry | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` (each with `NX`, `XX`, `GT`, `LT`), `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST` |
| Hashes | `HSET`, `HMSET`, `HSETNX`, `HGET`, `HMGET`, `HGETALL`, `HKEYS`, `HVALS`, `HLEN`, `HEXISTS`, `HDEL`, `HINCRBY`, `HINCRBYFLOAT`, `HSTRLEN`, `HRANDFIELD`, `HSCAN` |
| Lists | `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LINSERT`, `LREM`, `LTRIM`, `LPOS`, `LMOVE`, `RPOPLPUSH`, `LMPOP` |
| Sets | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SMISMEMBER`, `SCARD`, `SPOP`, `SRANDMEMBER`, `SMOVE`, `SINTER`, `SUNION`, `SDIFF`, `SINTERSTORE`, `SUNIONSTORE`, `SDIFFSTORE`, `SINTERCARD`, `SSCAN` |
| Sorted sets | `ZADD`, `ZINCRBY`, `ZREM`, `ZSCORE`, `ZMSCORE`, `ZCARD`, `ZCOUNT`, `ZLEXCOUNT`, `ZRANGE`, `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX`, `ZREVRANGEBYLEX`, `ZRANGESTORE`, `ZRANK`, `ZREVRANK`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREMRANGEBYLEX`, `ZPOPMIN`, `ZPOPMAX`, `ZMPOP`, `ZRANDMEMBER`, `ZUNION`, `ZINTER`, `ZDIFF`, `ZUNIONSTORE`, `ZINTERSTORE`, `ZDIFFSTORE`, `ZINTERCARD`, `ZSCAN` |
| Geo | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOHASH`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GEORADIUS`, `GEORADIUS_RO`, `GEORADIUSBYMEMBER`, `GEORADIUSBYMEMBER_RO`; see [Geospatial](geospatial.md) |
| Blocking | `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP` |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Scripting | `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, `SCRIPT` (`LOAD`, `EXISTS`, `FLUSH`, `KILL`), `FUNCTION` (`LOAD`, `DELETE`, `FLUSH`, `LIST`, `STATS`, `KILL`), `FCALL`, `FCALL_RO` |
| Search | `FT.CREATE`, `FT.ALTER`, `FT.DROPINDEX`, `FT.SEARCH`, `FT.AGGREGATE`, `FT.CURSOR`, `FT.INFO`, `FT._LIST`, `FT.EXPLAIN`, `FT.EXPLAINCLI`, `FT.TAGVALS`, on hashes; see [Search (`FT.*`)](../connect/redis.md#search-ft) |
| Pub/sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `SSUBSCRIBE`, `SUNSUBSCRIBE`, `PUBLISH`, `SPUBLISH`, `PUBSUB` (`CHANNELS`, `NUMSUB`, `NUMPAT`, `SHARDCHANNELS`, `SHARDNUMSUB`) |
| Connection | `PING`, `ECHO`, `QUIT`, `RESET`, `SELECT`, `HELLO`, `AUTH`, `CLIENT` (`ID`, `SETNAME`, `GETNAME`, `INFO`, `LIST`, `SETINFO`, `NO-EVICT`, `NO-TOUCH`, `REPLY ON`, `UNBLOCK`, `GETREDIR`, `TRACKINGINFO`) |
| Server | `INFO`, `TIME`, `COMMAND`, `CONFIG`, `ACL`, `ROLE`, `CLUSTER`, `SLOWLOG`, `LATENCY`, `MEMORY`, `LASTSAVE`, `LOLWUT`, `READONLY`, `READWRITE`, `ASKING`, `WAIT`, `WAITAOF`; `SAVE`, `BGSAVE` and `BGREWRITEAOF` succeed and do nothing |

A few behave differently from a single Redis server:

- `WAIT` answers `0` and `WAITAOF` answers `0 0`. Durability comes from the commit: a reply goes out only once its write is durable.
- `CLIENT LIST` shows only your own connection.
- A `CLIENT SETNAME` name ending in `~<dc>`, such as `orders~fra1`, names the client's data centre, which counts its traffic for tenant placement; see [Redis](../connect/redis.md#naming-the-clients-data-centre).
- `FLUSHDB` and `FLUSHALL` empty the tables statement by statement. They aren't atomic across Redis databases or shards, as on a Redis Cluster.
- `SCAN`'s cursor is a position in routing-hash order, not a Redis slot cursor. Iterate until it returns `0`, as with Redis.

### How a command runs

The commands a client pipelines run as one engine transaction with one commit, and each reply goes out only once that commit is durable, so every acknowledged write is durable. A single command is a batch of one.

- **A pipeline is still not atomic, as in Redis.** A command that fails its own check, such as `WRONGTYPE`, a value that isn't an integer, or an `NX` that doesn't apply, gets its error in place and changes nothing. The commands before and after it still apply.
- **Hot keys.** Batches that all write one key queue on it and run in turn as one transaction.
- Keyspace notifications and wake-ups of blocked clients go out after the commit.

## Expiry

Set a time to live with `SET ... EX`, `EXPIRE`, `PEXPIREAT` and the rest, or with `ttl_ms` on the REST API. The expiry instant is stored with the key, in milliseconds; from SQL it reads as the `expires_at` column (`DATETIME(3)`, UTC).

Expiry works in two steps:

1. **Reads hide expired keys at once.** Every read compares a key's expiry with the clock of the node serving it, to the millisecond. Keep the nodes' clocks in sync: SprigDB warns when a node's clock drifts from its peers (see [Monitoring](../operate/monitoring.md)). A write to an expired key replaces it.
2. **Active expiry deletes the rows.** In the background, the storage engine deletes keys whose expiry passed and that nobody read or wrote since, as Redis's own expiry cycle does, and gives their space back.

Keys are never evicted to free memory: they stay until they are deleted or expire, and the `evicted` keyspace event never occurs.

## Transactions

`MULTI` queues commands and `EXEC` runs them in one engine transaction. `WATCH` records each watched key's version; `EXEC` locks the watched keys and returns a null reply, running nothing, if any of them changed.

```text
WATCH balance:7
MULTI
DECRBY balance:7 100
INCRBY balance:9 100
EXEC
```

As in Redis:

- A command with a syntax or arity error while queuing makes `EXEC` fail with `EXECABORT Transaction discarded because of previous errors.`
- A command that fails at run time (for example `INCR` on a hash) returns its error in `EXEC`'s reply, and the others still apply.

If the transaction meets a conflict, SprigDB reruns the whole queue up to `redis.write_retries` times, then answers `TRYAGAIN` (39846). At most `redis.max_multi_commands` commands (default 10,000) may be queued; one more fails with `SPRIG REDIS_MULTI_TOO_LARGE 39844`.

A tenant's Redis databases are all in its own unit, so `EXEC` commits once, whatever keys it touches.

## Lua scripts and functions

`EVAL`, `EVALSHA`, `SCRIPT LOAD`, `FUNCTION LOAD` and `FCALL` run Lua 5.1 with Redis's `redis.*` library: `call`, `pcall`, `error_reply`, `status_reply`, `sha1hex`, `log`, `setresp`, `set_repl`, `replicate_commands`, `register_function`, `acl_check_cmd` and the `LOG_*` and `REPL_*` constants. `cjson` is available.

```text
EVAL "return redis.call('INCR', KEYS[1])" 1 counter:visits
```

A script runs in one engine transaction. Before it starts, SprigDB locks the keys in `KEYS`, in order. If the script fails or runs out of budget, everything it wrote is rolled back.

| Setting | Default | Meaning |
|---|---|---|
| `redis.lua_time_limit_ms` | `5000` | Wall-time budget of one run |
| `redis.lua_memory_limit_mb` | `32` | Lua heap of one run |
| `redis.lua_kill_after_ms` | `1000` | `SCRIPT KILL` and `FUNCTION KILL` stop only runs older than this |
| `redis.lua_undeclared_keys` | `refuse` | Keys a script may touch outside `KEYS`: `refuse`, or `same_shard` |

A script over budget is rolled back with `SPRIG REDIS_LUA_BUDGET_EXCEEDED 39850`, naming the setting it exceeded. A script that touches a key not in `KEYS` fails with `SPRIG REDIS_LUA_UNDECLARED_KEY 39851`, unless `redis.lua_undeclared_keys` is `same_shard` and the key shares its hash tag's routing with a declared key.

Scripts loaded with `EVAL` or `SCRIPT LOAD`, and libraries loaded with `FUNCTION LOAD`, are stored in a table of your `redis` database. Every gateway sees them, and they survive restarts, so `EVALSHA` doesn't need a reload after a failover.

`FCALL` also calls SprigDB's own logic functions when no Lua library function has that name. `KEYS` bind the function's leading parameters and `ARGV` the rest, as text; `db.name` names a function in another database. See [Logic](logic.md).

## Pub/sub and keyspace notifications

`PUBLISH` reaches every subscriber of the channel on every gateway in the data centre, and its reply counts them. Channels belong to the tenant: another tenant's `PUBLISH` to a channel of the same name reaches none of your subscribers. Sharded channels (`SSUBSCRIBE`, `SPUBLISH`) are spread over `redis.sharded_pubsub_hubs` hubs (default 8). The gateways read that count when they start, so a change applies only after you restart them, and every gateway in the data centre must use the same count. If no hub can be reached, `PUBLISH` fails with `SPRIG REDIS_PUBSUB_UNAVAILABLE 39848`.

Blocking commands such as `BLPOP` wake as soon as another client, on any gateway, pushes to the key. A safety poll rereads the key every `redis.block_poll_ms` (default 1000). At most `redis.max_blocked_per_tenant` clients (default 10,000) may block per tenant on each gateway; one more fails with `SPRIG REDIS_TOO_MANY_BLOCKED 39845`.

**Keyspace notifications** are off by default. Turn them on for every tenant with the setting `redis.notify_keyspace_events`, or for your tenant on one gateway with `CONFIG SET`:

```text
CONFIG SET notify-keyspace-events KEA
PSUBSCRIBE __keyspace@0__:session:*
```

The flags are Redis's (`K`, `E`, `g`, `$`, `l`, `s`, `h`, `z`, `x`, `t`, `d`, `n`, `m`, `A`). Notifications cover writes from Redis commands and also changes made by SQL, the REST API, scripts, and the expiry sweeper (`expired`). A subscriber receives a notification only for keys its own account may read, checked against its grants and row-level security.

## Use it from REST and gRPC

The `sprig.v1.KeyValue` service works on API namespaces. Every call is a `POST` with a JSON body, and the key goes in the body:

| Path | Operation | Body |
|---|---|---|
| `/v1/databases/{database}/namespaces/{namespace}:get` | `KeyValue.Get` | `key` |
| `/v1/databases/{database}/namespaces/{namespace}:put` | `KeyValue.Put` | `key`, `text` or `value`, preconditions, `ttl_ms`, `location` |
| `/v1/databases/{database}/namespaces/{namespace}:delete` | `KeyValue.Delete` | `key`, `if_version` |
| `/v1/databases/{database}/namespaces/{namespace}:scan` | `KeyValue.Scan` | `prefix`, `page_token`, `limit` |
| `/v1/databases/{database}/namespaces/{namespace}:exec` | `KeyValue.Exec` | `command`: one Redis command as an array |
| `/v1/databases/{database}/namespaces/{namespace}:geoSearch` | `KeyValue.GeoSearch` | see [Geospatial](geospatial.md) |

The `Put` fields:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `key` | string | - | 1 to 1024 bytes |
| `text` | string | - | The value as text |
| `value` | string | - | The value as base64; used instead of `text` when set |
| `if_version` | string | - | Write only if the key's version is this; `"0"` means the key must be absent |
| `if_absent` | bool | `false` | Write only if the key doesn't exist |
| `if_exists` | bool | `false` | Write only if the key exists |
| `ttl_ms` | int | none | Time to live in milliseconds |
| `location` | object | none | `{"latitude": ..., "longitude": ...}`, for geo search |

```sh
curl -u acme.app:'<password>' -X POST \
  https://sprig.example.com:8443/v1/databases/shop/namespaces/cache:put \
  -d '{"key": "user:7", "text": "Asha"}'
```

```json
{"version": "4093862571294310712"}
```

`Get` returns the entry with its value in base64 (`value`), as text when it is valid UTF-8 (`text`), its `version` and `expires_at_ms` (`"0"` when it has none):

```json
{"found": true, "entry": {"key": "user:7", "type": "string", "value": "QXNoYQ==", "text": "Asha", "version": "4093862571294310712", "expires_at_ms": "0"}}
```

**Compare-and-set.** Pass the version you read as `if_version`. If another writer changed the key first, the `Put` fails with 39721 `ER_SPRIG_KV_VERSION_MISMATCH` (HTTP 409), and the message carries the current version. `if_absent` on an existing key fails with 39722 `ER_SPRIG_KV_KEY_EXISTS` (HTTP 409). Versions are random 63-bit numbers that never repeat for a key; compare them for equality only.

**Scan** returns keys in key order, `limit` per page (default 100, at most 1000), with `next_page_token` empty on the last page:

```json
{"prefix": "/users/", "limit": 3}
```

**Exec** runs one Redis command on the namespace and returns the reply as JSON: a map for `HGETALL`, numbers for integers, `{"error": "..."}` for an error reply.

```json
{"command": ["HSET", "h1", "name", "Asha", "city", "Pune"]}
```

```json
{"reply": 2}
```

`Get` reads string keys only; a hash, list, set or sorted set fails with 39730. Use `Exec` for those. An invalid namespace name fails with 39720 `ER_SPRIG_KV_NAMESPACE_NOT_FOUND` (HTTP 404).

The same operations are on gRPC as `sprig.v1.KeyValue`. See [REST and gRPC](../connect/rest-and-grpc.md) and the [API reference](../reference/api.md).

## Read it from SQL

A namespace's key table reads like a table of its database. From any SQL port you can read Redis keys directly:

```sql
SELECT v FROM redis.db0 WHERE k = 'session:42';
SELECT COUNT(*) FROM shop.cache WHERE k LIKE '/users/%';
```

| Column | Type | Meaning |
|---|---|---|
| `k` | `VARBINARY(1024)` | The key |
| `type` | `VARCHAR(6)` | `string`, `hash`, `list`, `set` or `zset` |
| `v` | `LONGBLOB` | A string key's value |
| `expires_at` | `DATETIME(3)` | Expiry in UTC, or `NULL` |

Keys whose expiry has passed are hidden, as Redis hides them.

Each namespace also has four read-only tables for its elements:

| View | Columns |
|---|---|
| `<ns>__hash` | `k`, `field`, `value` |
| `<ns>__list` | `k`, `idx` (0 is the head), `item` |
| `<ns>__set` | `k`, `member` |
| `<ns>__zset` | `k`, `member`, `score`, `score_class` |

```sql
SELECT field, value FROM redis.db0__hash WHERE k = 'customer:7' ORDER BY field;
SELECT member, score, score_class FROM redis.db0__zset
WHERE k = 'leaderboard' ORDER BY score_class, score;
```

`score` is `NULL` for the scores `-inf` and `+inf`; `score_class` is `-1`, `0` or `1` for `-inf`, a finite score and `+inf`.

Because values are rows, you can join them with your tables: for example, a customer's session with `customers` and `orders`, or a JSON value with `JSON_VALUE(v, '$.user')`. See [Cross-model queries](cross-model-queries.md). To change keys from SQL, use the `CALL sprig.kv_*` procedures below rather than `UPDATE`: they keep versions, element counts and expiry as Redis and the API keep them.

### Indexes

Keys are found by the key table's primary key, `k`, so a lookup by key or key prefix needs no index. [Automatic indexing](../concepts/automatic-indexing.md) doesn't index Redis databases or namespaces yet.

To find keys by the words in their values, or hashes by their fields, use `FT.CREATE` and `FT.SEARCH` on Redis database 0 (see [Search (`FT.*`)](../connect/redis.md#search-ft)). `CREATE SEARCH INDEX` on a namespace is accepted, but its searches fail with 39823.

## Write it from SQL

The `CALL sprig.kv_*` procedures write Redis databases and API namespaces from SQL, on every SQL port and on the native port (54726), where SQL is the only language. Each procedure runs one Redis command through the same code as port 6379, so a key written from SQL reads back over Redis exactly as if a Redis client had written it: its type, encoding, element counts, expiry, version and keyspace notifications are the same.

```sql
CALL sprig.kv_set('redis.db0', 'session:42', '{"user": 7}', 1800000);  -- SET ... PX 1800000
CALL sprig.kv_hset('redis.db0', 'customer:7', 'name', 'Asha', 'city', 'Pune');
CALL sprig.kv_zincr('redis.db0', 'leaderboard', 10, 'asha');
CALL sprig.kv_lpush('shop.jobs', 'queue', CONCAT('order:', 991));        -- an API namespace
```

| Procedure | Redis command | Reply |
|---|---|---|
| `kv_set(target, key, value [, ttl_ms [, 'nx' \| 'xx']])` | `SET key value [PX ttl_ms] [NX\|XX]` | `OK`, or `NULL` when the condition kept it from writing |
| `kv_del(target, key [, key ...])` | `DEL` | keys deleted |
| `kv_expire(target, key, ttl_ms [, 'nx' \| 'xx' \| 'gt' \| 'lt'])` | `PEXPIRE` | 1 or 0 |
| `kv_expireat(target, key, unix_ms [, condition])` | `PEXPIREAT` | 1 or 0 |
| `kv_persist(target, key)` | `PERSIST` | 1 or 0 |
| `kv_incr(target, key [, by])` | `INCRBY` (by 1 by default) | the new value |
| `kv_incrbyfloat(target, key, by)` | `INCRBYFLOAT` | the new value |
| `kv_append(target, key, value)` | `APPEND` | the new length |
| `kv_hset(target, key, field, value [, field, value ...])` | `HSET` | fields added |
| `kv_hdel(target, key, field [, field ...])` | `HDEL` | fields removed |
| `kv_hincr(target, key, field [, by])` | `HINCRBY` | the new value |
| `kv_lpush`, `kv_rpush(target, key, item [, item ...])` | `LPUSH`, `RPUSH` | the list's length |
| `kv_lpop`, `kv_rpop(target, key [, count])` | `LPOP`, `RPOP` | the items, one row each (`NULL` when empty) |
| `kv_sadd`, `kv_srem(target, key, member [, member ...])` | `SADD`, `SREM` | members added or removed |
| `kv_zadd(target, key, score, member [, score, member ...])` | `ZADD` | members added |
| `kv_zrem(target, key, member [, member ...])` | `ZREM` | members removed |
| `kv_zincr(target, key, by, member)` | `ZINCRBY` | the new score |

- **The target** is the name SQL reads the data under, as a string: `'redis.db3'` for Redis database 3 (or `'db3'` while the current database is `redis`), `'shop.carts'` for a namespace (or `'carts'` in database `shop`). On a new tenant the first call on `redis.db<n>` makes the `redis` database, so the next `SELECT ... FROM redis.db<n>` reads. A namespace nobody has written yet is made, as the API's `Put` makes it; that needs `CREATE`.
- **Arguments** are expressions: literals, `?` in a prepared statement, functions, columns of a subquery. Values are bytes. A key, value, field or member can't be `NULL` (1318); an optional argument that is `NULL` is left out.
- **The answer** is a result set with one column, `reply`: the Redis reply as rows.
- **Errors** are SQL errors: a key of the wrong type is 39730, a value that isn't a number (and Redis's other argument errors) 39724 with Redis's message, wrong arguments 1318.
- **Rights:** what the command needs on port 6379 (a write needs `INSERT`, `UPDATE` and `DELETE`), on the target's table or its database; else 1142. Row-level security per key binds the procedures as it binds Redis commands: outside the policies a write fails with 39363, and a hidden key reads as absent (deleting it deletes nothing).
- **Transactions.** Inside a transaction a call joins it: its keys stay locked until the transaction ends, the transaction's own `SELECT ... FROM redis.db<n>` sees the change, nobody else does until `COMMIT`, and `ROLLBACK` undoes it with the transaction's other writes. Keyspace notifications go out at the commit. Under `autocommit = 0` a call starts the transaction. Outside a transaction a call commits at once, as a Redis command does.
- `INSERT`, `UPDATE` and `DELETE` on the tables stay refused (39729).

## Limits

| Limit | Value | Error |
|---|---|---|
| Key length | 1024 bytes | 39723 `ER_SPRIG_KV_INVALID_KEY` (`SPRIG KV_INVALID_KEY 39723` on Redis) |
| Hash field, set member or sorted-set member | 2024 bytes | 39731 `ER_SPRIG_KV_ELEMENT_TOO_LONG` |
| String value or list item, Redis databases | 16 MiB | 39724 `ER_SPRIG_KV_VALUE_INVALID` |
| String value, API namespaces | 1 MiB | 39724 `ER_SPRIG_KV_VALUE_INVALID` |
| Bulk string on the wire | `redis.max_bulk_bytes`, 16 MiB | `ERR Protocol error: ...`, and the connection closes |
| One command | `redis.max_command_bytes`, 64 MiB | `ERR Protocol error: ...`, and the connection closes |
| Commands queued in `MULTI` | `redis.max_multi_commands`, 10,000 | 39844 |
| Blocked clients per tenant per gateway | `redis.max_blocked_per_tenant`, 10,000 | 39845 |

SprigDB's own Redis errors have the form `-SPRIG <NAME> <number> <message>`; Redis clients raise them like any other error reply.

## Sharding

Redis databases and namespaces aren't split into shards yet: they live in the tenant's unit, so every command, `MULTI`/`EXEC` and script commits inside it.

SprigDB presents itself as one standalone server (`HELLO` reports `mode` `standalone`), so connect without cluster mode: sharding happens behind the gateway. `CLUSTER KEYSLOT` answers Redis Cluster's slot for a key, for information only.

## What's not supported

| Feature | What you get |
|---|---|
| Streams: `XADD`, `XREAD`, `XRANGE` and the other `X*` commands | `SPRIG REDIS_UNSUPPORTED 39840`. Use [Streams](streams.md) |
| HyperLogLog: `PFADD`, `PFCOUNT`, `PFMERGE` | `SPRIG REDIS_UNSUPPORTED 39840` |
| `SWAPDB`, `MONITOR`, `CLIENT REPLY OFF` | `SPRIG REDIS_UNSUPPORTED 39840` |
| `SCRIPT DEBUG` | `SPRIG REDIS_LUA_UNSUPPORTED 39841` |
| `DUMP`, `RESTORE`, `MIGRATE`, `FUNCTION DUMP`, `FUNCTION RESTORE`, `DEBUG`, `SHUTDOWN`, `REPLICAOF`, `SLAVEOF`, `SYNC`, `PSYNC`, `FAILOVER`, `MODULE`, `CLIENT KILL`, `CLIENT PAUSE`, `CLIENT TRACKING` | `SPRIG REDIS_RESTRICTED 39842`: manage SprigDB through SQL, the API or `sprigctl` |
| `FT.PROFILE`, `FT.CURSOR`, `FT.CONFIG`, and the alias, spelling, dictionary, synonym and suggestion `FT.*` commands | `SPRIG REDIS_RESTRICTED 39842`. Unsupported options of the other `FT.*` commands answer `SPRIG SEARCH_UNSUPPORTED 39823`; see [Search (`FT.*`)](../connect/redis.md#search-ft) |
| `JSON.*` (RedisJSON) | Unknown command |
| Lua libraries `cmsgpack`, `bit`, `struct` | not loaded |
| Eviction of keys to free memory | not offered |
| Key-value API: transactions over several keys, value filters in `Scan` | use `Exec` with a script, or SQL |

## Related

- [Redis](../connect/redis.md)
- [Geospatial](geospatial.md)
- [Cross-model queries](cross-model-queries.md)
- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Row-level security](../security/row-level-security.md)
