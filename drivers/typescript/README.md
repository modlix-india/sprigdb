# @sprigdb/driver (TypeScript and JavaScript)

SprigDB's driver for Node.js, on the native protocol (port 54726). It wraps the Rust driver (`crates/sprig-driver`) through napi-rs, and offers a promise API like `mysql2`'s.

```js
const sprig = require('@sprigdb/driver')

const conn = await sprig.connect({ host: 'db.example.com', user: 'acme.app', password: process.env.SPRIG_PASSWORD, database: 'shop' })
const [rows] = await conn.query('SELECT id, name FROM customers WHERE id = ?', [42])
const [header] = await conn.execute('UPDATE customers SET name = ? WHERE id = ?', ['Ann', 42])
console.log(rows, header.affectedRows)
await conn.end()

const pool = sprig.createPool({ host: 'db.example.com', user: 'acme.app', password: '...', database: 'shop' }, { maxConnections: 4, maxSessions: 64 })
const [r] = await pool.query('SELECT COUNT(*) AS n FROM orders')
await pool.end()
```

- `query` runs text; `execute` prepares a statement once per session and runs it. Both return `[rows, columns]`, or `[header]` for a statement without rows (`affectedRows`, `insertId`, `commitTs`, `rywToken`).
- `{ sql, rowsAsArray: true }` gives rows as arrays.
- Values: numbers (integers past 2^53 as `bigint`), strings for DECIMAL, dates and times (exact, as the server writes them), `Buffer` for binary, arrays for VECTOR, `null`.
- `conn.session(db)` opens another session on the same connection: sessions run side by side.
- `session.rywToken()` and `other.readAfter(token)`: read your writes on another session or connection.
- Errors are `SprigError` with `errno`, `sqlState`, `retryable`, `retryAfterMs` and `leader`.
- TLS is required unless `tls: 'off'`; `caFile` adds a CA.

## The smart driver (several nodes)

`createCluster` takes several seed addresses, reads where the tenant's data is served, and opens each session as a channel on a few sockets to the node leading the tenant's unit: no hop between nodes, and after a node failure or a leader move a session reopens on the new leader at its next call.

```js
const cluster = sprig.createCluster({ seeds: ['h1:54726', 'h2:54726', 'h3:54726'], user: 'acme.app', password: '...', database: 'shop' })
const [rows] = await cluster.query('SELECT COUNT(*) AS n FROM orders')   // a session per call, as a pool
const s = await cluster.getSession()                                    // a session of your own
await s.beginTransaction(); /* ... */ await s.commit(); await s.release()
const r = await cluster.reader('shop', 'follower')                       // read-only, on a copy
await cluster.end()
```

- Options beside the login: `readFrom` (`'follower'` or `'nearest'`, with `maxLagMs`) makes `getSession` hand out reader sessions; the second argument sets `maxSocketsPerNode` (4), `sessionsPerSocket` (16), `socketRequestsPerS`, `failoverTimeoutMs` (10,000) and `retries` (3). A socket that answers nothing, not even a ping, for 2 s while a statement waits is closed and its sessions reopen elsewhere (a frozen node or a network cut; the Rust core's `liveness_timeout`).
- A request the server answered `retryable` outside a transaction runs again. A request whose socket broke while it waited may have run: its error goes to you (`retryable` says you may run it again). A transaction lost with its node refuses every statement until `BEGIN` or `ROLLBACK` (`session.transactionLost()`).
- `session.node()`, `cluster.layout()` and `cluster.sockets()` say where things run. `end()` stops new sessions; the sockets close when the open sessions end.

## Build and test

```sh
. /build/drivers-tools/env.sh          # see ../README.md
npm install && npx napi build --platform --release
SPRIG_CONFORMANCE_SERVER=<path to the conformance_server example> node --test test/
# the smart driver on a 3-node live stack (stack.sh env exported, SPRIG_LIVE_PORT, SPRIG_LIVE_BIN, SPRIG_OPS_STACK):
SPRIG_SMART_LIVE=1 node --test test/smart_live.test.js
```
