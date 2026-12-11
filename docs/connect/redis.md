---
title: Redis
audience: [user, dba]
sidebar:
  order: 4
---

# Redis

SprigDB answers the Redis protocol, so `redis-cli` and ordinary Redis clients can read and write keys that SprigDB stores in its own storage engine. Use it when your application already speaks Redis and you want its keys durable, replicated, protected by your grants and readable from SQL.

This page covers connecting. For how keys are stored, expiry, transactions, scripts and pub/sub in depth, see [Key-value](../data-models/key-value.md).

## Enable the listener

The Redis listener is off by default.

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `listener.redis.enabled` | bool | `false` | Serve Redis |
| `listener.redis.bind` | text | `0.0.0.0:6379` | Address and port |
| `listener.redis.tls` | text | `required` | `required`, `optional` or `off` |
| `listener.redis.cert` | text | `default` | Certificate bundle |
| `listener.redis.client_cert` | text | `off` | Client certificates: `off`, `optional` or `required` (see [Client certificates](../security/tls.md#client-certificates)) |
| `listener.redis.tenant` | text | empty | Tenant of user names without a dot |

An operator turns it on with `sprigctl`; the listener starts without a restart:

```sh
sprigctl settings set listener.redis.enabled true --scope global --reason "Redis clients"
```

Keep TLS on. `AUTH` sends the password itself, so without TLS it crosses the network in clear text.

## Log in

Log in with your SprigDB account. The user name names the tenant: `acme.app` is user `app` of tenant `acme`.

```sh
redis-cli -h db.example.com -p 6379 --tls --cacert ca.pem --user acme.app --pass '<password>'
```

```text
db.example.com:6379> SET session:42 '{"user":7}' EX 1800
OK
db.example.com:6379> GET session:42
"{\"user\":7}"
```

The forms of login:

| Command | Logs in as |
|---|---|
| `AUTH acme.app <password>` | User `app` of tenant `acme` |
| `AUTH app <password>` | `<listener.redis.tenant>.app`, when that setting names a tenant; or user `app` of tenant `acme` when you connected over TLS to a tenant endpoint such as `acme.db.example.com` (see [Tenant endpoints by server name](../security/tls.md#tenant-endpoints-by-server-name)) |
| `AUTH <password>` | `redis.default_user`; while that setting is empty (the default) this fails with `ERR AUTH <password> called without any password configured for the default user. ...` |
| `HELLO 3 AUTH acme.app <password>` | Logs in and switches to RESP3 in one step |

Every command except `AUTH`, `HELLO`, `QUIT` and `RESET` needs a login first, and answers `NOAUTH Authentication required.` before it. A wrong user, password or tenant answers:

```text
WRONGPASS invalid username-password pair or user is disabled.
```

The login runs the same checks as on the other protocols: account locks, expired passwords, `REQUIRE SSL`, `auth.require_tls`, failure delays and the per-address limit. Accounts with `REQUIRE X509`, `REQUIRE SUBJECT` or `REQUIRE ISSUER` need a matching client certificate on the connection (`redis-cli --tls --cert client.pem --key client-key.pem`) and `listener.redis.client_cert` set. A Redis login gives no reason for a refusal; every refusal is `WRONGPASS`. `AUTH` again on the same connection switches to the new user, after ending the old user's subscriptions.

An account with the `token` login method can send a token from the tenant's identity provider as the password: `AUTH acme.billing <token>`. See [Logins with identity provider tokens](../security/external-tokens.md#redis).

Redis `ACL` users don't exist separately: `ACL WHOAMI`, `ACL LIST`, `ACL USERS`, `ACL GETUSER` and `ACL CAT` answer, but `ACL SETUSER`, `ACL DELUSER` and the other changes fail with 39842. Manage users with SQL instead. See [Accounts and logins](../security/accounts-and-logins.md).

### Naming the client's data centre

If your application runs in several data centres, give each connection a name that ends with `~` and the data centre's id:

```text
CLIENT SETNAME orders~fra1
```

`HELLO 3 AUTH acme.app <password> SETNAME orders~fra1` does the same at login. The text after the last `~` names the data centre, whether you set the name before or after `AUTH`. When it is a registered data centre, the connection's commands count as traffic from it (see [Clusters and data centres](../concepts/clusters-and-data-centres.md#naming-the-clients-dc)). An unknown id is ignored. The hint never chooses which copy serves a read, and never grants access.

## Protocol

| Feature | Support |
|---|---|
| RESP2 | yes, the default |
| RESP3 (`HELLO 3`) | yes, with maps, sets, doubles, pushes and verbatim strings |
| `HELLO` answer | `server: redis`, `version: 7.2.0` (`redis.server_version`), `mode: standalone`, `role: master`, no modules |
| Inline commands (a plain line, as `telnet` sends) | yes |
| Pipelining | yes; the commands of a pipeline commit together, and each reply goes out once its commit is durable (see [Key-value](../data-models/key-value.md#how-a-command-runs)) |
| Largest bulk string | `redis.max_bulk_bytes`, 16 MiB |
| Largest command | `redis.max_command_bytes`, 64 MiB |
| Cluster mode | Off by default: connect as a standalone client, and `INFO` reports `cluster_enabled:0`. With `redis.cluster_mode` on for the tenant, Redis Cluster clients work (see [Sharded Redis databases](#sharded-redis-databases)) |
| Replication, `MONITOR`, `DEBUG`, `SHUTDOWN`, `MODULE` | no |

Any gateway accepts the connection and passes it to the node that leads the tenant's data, so one connection to any gateway reaches every key of the tenant. Don't configure a Redis Cluster client.

## Databases and namespaces

`SELECT n` chooses Redis database `n`, from 0 to `redis.databases` minus one (16 databases by default). Each Redis database is a key-value namespace named `db<n>` in your tenant's database `redis`:

| Redis | SprigDB namespace | Key table in SQL |
|---|---|---|
| `SELECT 0` | `db0` in database `redis` | `redis.db0` |
| `SELECT 3` | `db3` in database `redis` | `redis.db3` |

The database `redis` and the namespace's tables are created the first time a database is used, so the account needs privileges to create and write tables in `redis`. Each tenant has its own `redis` database: two tenants' `session:42` are different keys. `redis.logical_database` changes the name of that database for every tenant.

Because a Redis database is an ordinary SprigDB namespace, you can read it from SQL on the MySQL port:

```sql
SELECT v FROM redis.db0 WHERE k = 'session:42';
```

`SELECT` beyond the limit answers `ERR DB index is out of range`. `MOVE` and `COPY ... DB` work between databases. `SWAPDB` isn't supported.

### Sharded Redis databases

An operator can spread one Redis database over 2 to 4 shards, each holding a range of hash slots, while clients keep working:

```sh
sprigctl --endpoint https://node1.example.com:8443 shard split 42 --object redis:0 --ways 4
sprigctl --endpoint https://node1.example.com:8443 shard list 42     # each shard's slots: [first, last]
```

- A key's slot is Redis Cluster's (`CLUSTER KEYSLOT` gives the same number), so keys with one hash tag (`{user1}.a`, `{user1}.b`) stay on one shard.
- Every command keeps working through any gateway. A command whose keys are on several shards (`MSET`, `MGET`, a `DEL` of several keys, `SUNIONSTORE`, `RENAME`, `MULTI`/`EXEC`) commits on all of them at once, where Redis Cluster would refuse it with `CROSSSLOT`.
- `DBSIZE`, `SCAN`, `KEYS` and `FLUSHDB` cover the whole database, and a `SCAN` cursor stays valid across a split.
- A collection made before the split may sit on another shard than its key and so commit across shards until it is rewritten.

**Redis Cluster clients.** Turn on `redis.cluster_mode` for the tenant (`ALTER TENANT SPRIG SET (redis.cluster_mode = true)`, or the settings API with scope `tenant:<name>`). Then `CLUSTER SLOTS`, `CLUSTER SHARDS` and `CLUSTER NODES` show each slot range and the gateway that leads its shard, by that gateway's Redis address, and a command whose first key is served by another gateway is answered `MOVED <slot> <host>:<port>`, so the client sends it there. Connections stay on the gateway they reached. Unlike Redis Cluster: there is no `ASK` (a slot changes shards only at a split's cut-over), replicas aren't listed, `SELECT` of another database still works, and multi-key commands across slots run. Without cluster mode, any connection is served for any key.

## What works

| Family | Support | Notes |
|---|---|---|
| Strings and bit operations | yes | Every Redis 7.2 command, including `SET` options, `LCS`, `BITFIELD` |
| Keys and expiry | yes | `SCAN` cursors are positions in SprigDB's routing order; iterate until `0`. `DUMP`, `RESTORE` and `MIGRATE` aren't supported |
| Hashes | yes | Including Redis 7.4's field expiry: `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST` |
| Lists, including blocking pops | yes | `BLPOP` and the others wake when any gateway pushes to the key |
| Sets | yes | |
| Sorted sets | yes | Including `BZPOPMIN`, `BZMPOP`, `ZRANGESTORE` |
| Geo | yes | Stored as sorted sets; see [Geospatial](../data-models/geospatial.md) |
| `SORT`, `SORT_RO` | yes | |
| Transactions: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | yes | One commit per `EXEC` |
| Lua: `EVAL`, `EVALSHA`, `SCRIPT`, `FUNCTION`, `FCALL` and the `_RO` forms | yes | Lua 5.1 with `cjson`; every key must be in `KEYS`. `SCRIPT DEBUG` and `FUNCTION DUMP`/`RESTORE` aren't supported |
| Pub/sub, sharded pub/sub, `PUBSUB` | yes | Across every gateway of the data centre; channels belong to the tenant |
| Keyspace notifications | yes | Off by default; `CONFIG SET notify-keyspace-events` or `redis.notify_keyspace_events` |
| `CLIENT` | partly | `ID`, `SETNAME`, `GETNAME`, `INFO`, `LIST`, `SETINFO`, `NO-EVICT`, `NO-TOUCH`, `REPLY ON`, `UNBLOCK`, `GETREDIR`, `TRACKINGINFO`. `CLIENT LIST` shows only your own connection. A name given to `SETNAME` (or `HELLO ... SETNAME`) that ends in `~<dc>`, such as `orders~fra1`, also names the client's data centre; see [Naming the client's data centre](#naming-the-clients-data-centre). `CLIENT KILL`, `PAUSE`, `TRACKING` and `CACHING` fail with 39842 |
| `CONFIG` | partly | `CONFIG GET` answers fixed values; `CONFIG SET` accepts only `notify-keyspace-events` |
| `INFO`, `TIME`, `COMMAND`, `ROLE`, `SLOWLOG`, `LATENCY`, `MEMORY`, `LASTSAVE` | yes | |
| `WAIT`, `WAITAOF` | yes | Answer `0` and `1 0`: every write is already durable when it is acknowledged |
| `SAVE`, `BGSAVE`, `BGREWRITEAOF` | no-op | Succeed and do nothing |
| `CLUSTER` | partly | Answers as a single node with every slot, unless the tenant is in `redis.cluster_mode`; then `CLUSTER SLOTS`, `SHARDS`, `NODES`, `MYID` and `INFO` describe each slot range's node |
| Streams: `XADD`, `XRANGE`, `XREVRANGE`, `XLEN`, `XDEL`, `XTRIM`, `XSETID`, `XREAD`, `XREADGROUP`, `XGROUP`, `XACK`, `XPENDING`, `XCLAIM`, `XAUTOCLAIM`, `XINFO` | yes | Redis streams with consumer groups, stored as Redis keys. SprigDB's own [streams](../data-models/streams.md), for Kafka clients, are separate |
| HyperLogLog (`PFADD`, `PFCOUNT`, `PFMERGE`) | yes | |
| `SWAPDB`, `MONITOR` | no | 39840 |
| `REPLICAOF`, `SLAVEOF`, `SYNC`, `PSYNC`, `FAILOVER`, `DEBUG`, `SHUTDOWN`, `MODULE` | no | 39842 |
| Search: `FT.*` | partly | `FT.CREATE`, `FT.SEARCH` with full-text terms and `KNN`, `FT.INFO`, `FT.DROPINDEX`, `FT._LIST`; no `FT.AGGREGATE` yet. See [Search (`FT.*`)](#search-ft) |
| RedisJSON (`JSON.*`) | no | Unknown command |

The full command list, with every option, is in [Key-value](../data-models/key-value.md#commands-by-type).

## Search (`FT.*`)

On SprigDB's storage engine, Redis's query engine is available over hashes for **full-text search** and **vector search**: full-text terms and nearest-neighbour (`KNN`) queries, filtered by tag and number fields.

```text
FT.CREATE products ON HASH PREFIX 1 p: SCHEMA title TEXT tags TAG price NUMERIC
HSET p:1 title "Trail running shoe" tags sale price 59
FT.SEARCH products "running @tags:{sale} @price:[20 80]" WITHSCORES
```

```text
FT.CREATE docs ON HASH PREFIX 1 doc: SCHEMA
    embedding VECTOR HNSW 6 TYPE FLOAT32 DIM 384 DISTANCE_METRIC COSINE
    category TAG  price NUMERIC SORTABLE  title TEXT
HSET doc:1 embedding <384 little-endian float32 values> category shoes price 59 title "Trail runner"
FT.SEARCH docs "(@category:{shoes} @price:[0 100])=>[KNN 10 @embedding $q AS score]"
    PARAMS 2 q <query vector> SORTBY score RETURN 2 title score DIALECT 2
```

| Command | What works |
|---|---|
| `FT.CREATE` | `ON HASH`, `PREFIX`; fields `VECTOR` (`FLAT` or `HNSW`; `TYPE FLOAT32` or `FLOAT64`; `DIM`; `DISTANCE_METRIC L2`, `COSINE` or `IP`; `M`, `EF_CONSTRUCTION`, `EF_RUNTIME` and the other options are accepted), `TAG` (`SEPARATOR`, `CASESENSITIVE`), `NUMERIC`, `SORTABLE`, `TEXT` (searched as English, weight 1). `GEO` fields are stored and returned but can't be searched yet |
| `FT.SEARCH` | `<filter>=>[KNN k @field $vec [EF_RUNTIME n] [AS name]]` with `PARAMS` and `DIALECT 2`; filters `*`, `@tag:{a\|b}`, `@num:[lo hi]` (`(` for exclusive bounds, `-inf`, `+inf`, parameters), `-` for not, `\|` for or, juxtaposition for and, parentheses. Full-text terms: words, `"phrases"`, `prefix*`, `%fuzzy%`, `~` (optional), `@field:` scopes, beside tag and number filters. Also `SORTBY`, `RETURN [AS]`, `LIMIT`, `NOCONTENT`, `WITHSCORES`, RESP3 replies, and filter-only queries without `KNN` |
| `FT.INFO`, `FT._LIST`, `FT.DROPINDEX [DD]` | Yes. `DD` deletes the indexed hashes with ordinary `DEL`s after the index goes |

How it behaves:

- **Indexes belong to database 0**, as in Redis 8: `FT.CREATE` in another database answers `Cannot create index on db != 0`, and a search from any database searches database 0. `FLUSHDB` in database 0, and `FLUSHALL`, drop the indexes too.
- **Vector scores** are Redis's: `L2` is the squared distance, `COSINE` is `1 - cos`, `IP` is `1 - dot`, printed as Redis prints them. Without `SORTBY`, the `k` nearest come back nearest first (Redis returns them in its internal order).
- **Full-text words** are lowercased, Redis's default English stop words are left out, and words are stemmed in English, so `run` finds `running`; a quoted phrase must also appear word for word. **Text scores** are BM25 over the documents the search read, close to Redis's `BM25STD` but not equal to the last digit; hits come best first (`WITHSCORES` prints the score), or in `SORTBY` order. On a test corpus the keys and totals of 17 queries were equal to Redis 8's.
- **A hash is a document** when its vector has the declared size and its `NUMERIC` fields are numbers; others are counted in `FT.INFO`'s `hash_indexing_failures` and left alone by `DD`. A write is found by the very next search.
- **Search reads every document.** Every search reads the hashes under the index's prefixes and checks each one (its words, or its vector), so it costs time in proportion to the documents. A full-text search holds every match until the scan ends, since scores need the whole index's statistics. For vectors: about a third of a second for 5,000 vectors of 128 values on a test build. Memory stays small: one document at a time, plus the key and score of each of the `k` candidates (or of `LIMIT`'s offset + count). Keep exact indexes to tens of thousands of documents until the approximate graph serves Redis keys.
- **Query limits:** a query text of at most 64 KiB, and at most 64 nested levels of parentheses and `-`. Past either, `FT.SEARCH` answers `SEARCH_QUERY_BAD Query is too long` or `SEARCH_QUERY_BAD Query is nested too deeply`.
- **Not available yet**, answering `SEARCH_UNSUPPORTED`: `NOSTEM`, `LANGUAGE` and `WEIGHT` on `TEXT` fields, full-text terms together with `KNN`, geo filters, `VECTOR_RANGE`, `ON JSON`, `FLOAT16`/`BFLOAT16`/`INT8`/`UINT8` vectors, `FILTER`, `INKEYS`, `INFIELDS`, `HIGHLIGHT`, `SUMMARIZE`, and `FT.AGGREGATE`'s `WITHCURSOR`. `FT.ALTER`, `FT.CURSOR` and the other `FT.*` commands aren't available on the engine yet. `FT.*` commands don't run inside `MULTI` or scripts.
- **`FT.TAGVALS`** gives a `TAG` field's distinct values over the documents, lower case unless the field is `CASESENSITIVE`, in byte order.
- **`FT.AGGREGATE`** runs `LOAD`, `GROUPBY` with its reducers, `SORTBY`, `APPLY`, `FILTER` and `LIMIT` over every document the query matches. It reads them all, so a query matching more than `search.max_window` (10,000) documents answers `SEARCH_WINDOW_EXCEEDED 39827`; narrow the query.

See also [Search](../data-models/search.md#query-from-redis).

## How it differs from a Redis server

- **Every write is durable.** A write command commits in SprigDB's storage engine before you get the reply; where the tenant is replicated, on a majority of its copies. There's no snapshot or append-only file to configure, and nothing is evicted to free memory.
- **A tenant's keys live together.** Every Redis database of a tenant is in the tenant's own placement unit until an operator splits it by hash slot, and a `MULTI` or a script commits at once, whatever keys it touches, split or not. Hash tags keep keys on one shard of a split database.
- **Your grants apply.** A user who isn't a tenant administrator needs SQL grants on the Redis logical database (`redis` by default) to read or write its keys. A refused command answers `NOPERM this user has no permissions to run this command on this data: ...`.
- **Commands on one key are linearizable.** Writes of a key run one after another; reads see the latest committed version.
- **Row-level security applies per key.** Policies on `redis.db<n>` (see [Row-level security](../security/row-level-security.md#redis-databases)) limit a user they bind to the keys the policies allow: hidden keys read as absent, `KEYS`, `SCAN` and `DBSIZE` leave them out, and a write to a key outside the policies answers 39363. For such a user these answer `SPRIG RLS_UNSUPPORTED 39366`:
  - `SORT` with `BY` or `GET`, `RANDOMKEY`, `FLUSHDB`, `FT.CREATE`, `FT.DROPINDEX`, and any command whose keys can't be told from its arguments, on a database whose policies bind the user;
  - scripts (`EVAL`, `EVALSHA`, `FCALL`, and an `EXEC` that holds one) while any Redis database of the tenant has policies that bind the user;
  - `FLUSHALL`, `SWAPDB`, `MOVE` and `COPY ... DB` when a database they reach has policies that bind the user.

  `FT.SEARCH`, `FT.AGGREGATE`, `FT.TAGVALS`, `FT.INFO`, `FT._LIST` and `FT.EXPLAIN` work for a bound user: a document is a hash the user's policies show, so matches, totals, pages, sort order, tag values and full-text scores come from those alone, and `FT.INFO` shows no counts. Since a total counts only visible documents, a search, `FT.AGGREGATE` or `FT.TAGVALS` that would read more than `search.max_window` documents in all answers `SEARCH_WINDOW_EXCEEDED 39827` without the number. They need the policies to compile into the key filter (`rls.key_filter` on); otherwise they answer 39366.

  A bound user's pipeline runs one command at a time, and each command costs one to three SQL statements, so in our test that user ran about 500 to 2,000 `SET` or `GET` a second on one gateway, against 16,000 to 66,000 for users no policy binds. Those users, and tenants without such policies, pay nothing.

### Settings

| Setting | Default | Meaning |
|---|---|---|
| `redis.databases` | `16` | Highest `SELECT` index plus one |
| `redis.logical_database` | `redis` | Database that holds the Redis databases |
| `redis.default_user` | empty | User for one-argument `AUTH`; empty refuses it |
| `redis.server_version` | `7.2.0` | Version in `HELLO` and `INFO` |
| `redis.max_bulk_bytes` | `16777216` | Largest bulk string |
| `redis.max_command_bytes` | `67108864` | Largest command |
| `redis.max_multi_commands` | `10000` | Commands queued in one `MULTI` |
| `redis.max_blocked_per_tenant` | `10000` | Blocked clients per tenant per gateway |
| `redis.block_poll_ms` | `1000` | Safety poll of blocked clients |
| `redis.write_retries` | `10` | Reruns on write conflicts |
| `redis.guarded_batches` | `true` | Run the busiest writes as one round trip |
| `redis.lua_time_limit_ms` | `5000` | Wall time of one script |
| `redis.lua_memory_limit_mb` | `32` | Lua heap of one script |
| `redis.lua_kill_after_ms` | `1000` | `SCRIPT KILL` stops only runs older than this |
| `redis.lua_undeclared_keys` | `refuse` | `refuse`, or `same_shard` to allow keys that route with a declared key |
| `redis.notify_keyspace_events` | empty | Keyspace notification classes |
| `redis.sharded_pubsub_hubs` | `8` | Hubs for sharded channels. Read when a gateway starts: a change applies after you restart the gateways, and every gateway in the data centre must use the same count |
| `redis.scan_small_key_elements` | `128` | `HSCAN`, `SSCAN` and `ZSCAN` return keys this small whole |
| `redis.cluster_mode` | `false` | Per tenant: present the tenant's Redis databases as a Redis Cluster (`CLUSTER SLOTS` per shard leader, `MOVED`) |

## Client examples

Python, with redis-py:

```python
import os, redis

r = redis.Redis(host="db.example.com", port=6379, ssl=True, ssl_ca_certs="ca.pem",
                username="acme.app", password=os.environ["REDIS_PASSWORD"], db=0)
r.set("session:42", '{"user":7}', ex=1800)
print(r.get("session:42"))
```

Node.js, with node-redis:

```js
import { createClient } from 'redis';

const client = createClient({
  url: 'rediss://db.example.com:6379/0',
  username: 'acme.app',
  password: process.env.REDIS_PASSWORD,
  socket: { ca: fs.readFileSync('ca.pem') },
});
await client.connect();
await client.hSet('customer:7', { name: 'Asha', city: 'Pune' });
```

Go, with go-redis:

```go
rdb := redis.NewClient(&redis.Options{
    Addr:      "db.example.com:6379",
    Username:  "acme.app",
    Password:  os.Getenv("REDIS_PASSWORD"),
    DB:        0,
    TLSConfig: &tls.Config{ServerName: "db.example.com", RootCAs: pool},
})
err := rdb.Set(ctx, "session:42", `{"user":7}`, 30*time.Minute).Err()
```

Use a client in standalone mode. A connection URL with a user name is `rediss://acme.app:<password>@db.example.com:6379/0`; URL-encode the password if it has special characters.

## Errors you may see

Redis's own errors keep Redis 7.2's texts: `WRONGTYPE`, `ERR syntax error`, `ERR wrong number of arguments for '...' command`, `ERR unknown command`, `EXECABORT`, `NOSCRIPT`, `NOTBUSY`. SprigDB's own errors start with `SPRIG`, then a name and the number:

```text
SPRIG REDIS_UNSUPPORTED 39840 XADD is ...
```

| Reply | When | What to do |
|---|---|---|
| `NOAUTH Authentication required.` | A command before `AUTH` | Log in first |
| `WRONGPASS invalid username-password pair or user is disabled.` | Wrong credentials, unknown tenant, locked account or any other refused login | Check the `tenant.user` name |
| `NOPERM this user has no permissions ...` | Your grants don't cover the table | Ask for privileges on the `redis` database |
| `TRYAGAIN SPRIG REDIS_SHARD_BUSY 39846 ...` | Conflicting writes after every retry | Retry |
| `SPRIG REDIS_UNSUPPORTED 39840` | A Redis 7.2 command SprigDB doesn't offer | See the table above |
| `SPRIG REDIS_LUA_UNSUPPORTED 39841` | `SCRIPT DEBUG` | |
| `SPRIG REDIS_RESTRICTED 39842` | An administrative command; manage SprigDB through SQL, the API or `sprigctl` | |
| `SPRIG REDIS_MULTI_TOO_LARGE 39844` | More than `redis.max_multi_commands` queued | Split the transaction |
| `SPRIG REDIS_TOO_MANY_BLOCKED 39845` | Too many blocked clients for the tenant on this gateway | |
| `SPRIG REDIS_PUBSUB_UNAVAILABLE 39848` | No pub/sub hub reachable | Retry |
| `SPRIG REDIS_LUA_BUDGET_EXCEEDED 39850` | A script ran over its time or memory budget; its writes are rolled back | Shorten the script or raise the limit |
| `SPRIG REDIS_LUA_UNDECLARED_KEY 39851` | A script used a key not in `KEYS` | Pass every key in `KEYS` |
| `SPRIG RLS_CHECK_FAILED 39363` | A write to a key that row-level security doesn't let you write | Write only keys your policies allow |
| `SPRIG RLS_UNSUPPORTED 39366` | A command row-level security can't check for you (the list is under [How it differs from a Redis server](#how-it-differs-from-a-redis-server)) | Run it as a user the policies don't bind |
| `SPRIG KV_INVALID_KEY 39723` | A key over 1,024 bytes | |
| `SPRIG KV_VALUE_INVALID 39724` | A value over 16 MiB | |
| `SPRIG KV_ELEMENT_TOO_LONG 39731` | A hash field or member over 2,024 bytes | |
| `NOPROTO unsupported protocol version` | `HELLO` with a version other than 2 or 3 | |

## Related

- [Key-value](../data-models/key-value.md)
- [Connect to SprigDB](overview.md)
- [Accounts and logins](../security/accounts-and-logins.md)
- [TLS](../security/tls.md)
- [Connection problems](../troubleshooting/connections.md)
