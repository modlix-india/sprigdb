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

## Build and test

```sh
. /build/drivers-tools/env.sh          # see ../README.md
npm install && npx napi build --platform --release
SPRIG_CONFORMANCE_SERVER=<path to the conformance_server example> node --test test/
```
