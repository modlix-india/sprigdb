'use strict'
// SprigDB's driver for Node.js: a promise API like mysql2's over the Rust
// driver (sprig-driver), on the native protocol (port 54726).
//
//   const sprig = require('@sprigdb/driver')
//   const conn = await sprig.connect({ host: 'db.example.com', user: 'acme.app', password: '...' })
//   const [rows] = await conn.query('SELECT id, name FROM shop.customers WHERE id = ?', [42])
//   await conn.end()
//
// The smart driver (several seed addresses, sessions as channels on a few
// sockets to the node that serves the tenant, failover inside the driver):
//
//   const cluster = sprig.createCluster({ seeds: ['h1:54726', 'h2:54726'], user: 'acme.app', password: '...' })
//   const [rows] = await cluster.query('SELECT 1 AS one')
//   const s = await cluster.getSession()   // a session on the tenant's leader; release() ends it
//   await cluster.end()

const native = require('./index.js')

class SprigError extends Error {
  constructor(info) {
    super(info.message)
    this.name = 'SprigError'
    // mysql2's names, so code written for it reads these as it does there.
    this.errno = info.code || 0
    this.sqlState = info.sqlstate || ''
    this.retryable = Boolean(info.retryable)
    this.retryAfterMs = info.retry_after_ms || 0
    this.leader = info.leader || ''
    this.kind = info.kind || 'driver'
  }
}

function wrapError(e) {
  const m = /^SPRIG(\{.*\})$/s.exec(e && e.message)
  if (!m) return e
  try {
    return new SprigError(JSON.parse(m[1]))
  } catch {
    return e
  }
}

async function call(fn) {
  try {
    return await fn()
  } catch (e) {
    throw wrapError(e)
  }
}

// mysql2's shapes: rows as objects (or arrays with rowsAsArray), or a
// ResultSetHeader for a statement without rows.
function shape(raw, opts) {
  if (raw.columns.length === 0) {
    return [
      {
        affectedRows: raw.affectedRows,
        insertId: raw.lastInsertId,
        warningStatus: raw.warnings,
        inTransaction: raw.inTransaction,
        commitTs: raw.commitTs,
        rywToken: raw.rywToken,
      },
      undefined,
    ]
  }
  if (opts && opts.rowsAsArray) return [raw.rows, raw.columns]
  const names = raw.columns.map((c) => c.name)
  const rows = raw.rows.map((r) => {
    const o = {}
    for (let i = 0; i < names.length; i++) o[names[i]] = r[i]
    return o
  })
  return [rows, raw.columns]
}

function sqlOf(q) {
  return typeof q === 'string' ? [q, undefined] : [q.sql, q]
}

/** One session: its own database, variables, transaction and prepared statements. */
class Session {
  constructor(n) {
    this._n = n
    this._stmts = new Map()
  }

  /** Runs `sql` (with `values` for its `?`): `[rows, columns]` or `[header]`. */
  async query(q, values) {
    const [sql, opts] = sqlOf(q)
    const raw = await call(() => this._n.query(sql, values && values.length ? values : null))
    return shape(raw, opts)
  }

  /** Prepares `sql` once per session, then runs it with `values`. */
  async execute(q, values) {
    const [sql, opts] = sqlOf(q)
    let st = this._stmts.get(sql)
    if (!st) {
      st = await call(() => this._n.prepare(sql))
      this._stmts.set(sql, st)
    }
    return shape(await call(() => this._n.execute(st, values || [])), opts)
  }

  /** Prepares `sql`: `{ statement, columns, paramCount, execute(values), close() }`. */
  async prepare(sql) {
    const st = await call(() => this._n.prepare(sql))
    return {
      statement: st,
      columns: st.columns,
      paramCount: st.paramCount,
      execute: async (values) => shape(await call(() => this._n.execute(st, values || []))),
      close: () => call(() => this._n.closeStatement(st)),
    }
  }

  beginTransaction() {
    return this.query('BEGIN')
  }

  commit() {
    return this.query('COMMIT')
  }

  rollback() {
    return this.query('ROLLBACK')
  }

  /** The session's read-your-writes token (a Buffer). */
  rywToken() {
    return call(() => this._n.rywToken())
  }

  /** Later reads see at least the writes `token` names. */
  readAfter(token) {
    return call(() => this._n.readAfter(token))
  }

  /** The node a cluster's session runs on now (null for other sessions). */
  node() {
    return call(() => this._n.node())
  }

  /** Whether a cluster's session lost its transaction with its node (until BEGIN or ROLLBACK). */
  transactionLost() {
    return call(() => this._n.transactionLost())
  }

  /** Ends the session; a pooled one goes back to its pool. */
  close() {
    return call(() => this._n.close())
  }

  release() {
    return this.close()
  }
}

/** A connection; sessions run side by side over it. `query` uses a first session. */
class Connection {
  constructor(n) {
    this._n = n
    this._default = null
  }

  /** A new session, in `database` when given. */
  async session(database) {
    return new Session(await call(() => this._n.session(database || null)))
  }

  async _first() {
    if (!this._default) this._default = this.session(this._database)
    return this._default
  }

  async query(q, values) {
    return (await this._first()).query(q, values)
  }

  async execute(q, values) {
    return (await this._first()).execute(q, values)
  }

  async beginTransaction() {
    return (await this._first()).beginTransaction()
  }

  async commit() {
    return (await this._first()).commit()
  }

  async rollback() {
    return (await this._first()).rollback()
  }

  /** Where the tenant's data is served (null from a server that doesn't say). */
  layout() {
    return call(() => this._n.layout())
  }

  connectionId() {
    return call(() => this._n.connectionId())
  }

  end() {
    return call(() => this._n.close())
  }
}

function options(o) {
  const seeds = Array.isArray(o.seeds) ? o.seeds.join(',') : o.seeds
  return {
    host: seeds || o.host || '127.0.0.1',
    port: o.port,
    user: o.user,
    password: o.password,
    token: o.token,
    tls: o.tls,
    caFile: o.caFile,
    serverName: o.serverName,
    application: o.application,
    compression: o.compression,
    connectTimeoutMs: o.connectTimeout,
    attributes: o.attributes,
  }
}

/** Connects and logs in. `database` sets the first session's database. */
async function connect(o) {
  const c = new Connection(await call(() => native.NativeConnection.connect(options(o))))
  c._database = o.database
  return c
}

/** Sessions over a few connections. */
class Pool {
  constructor(o, p) {
    p = p || {}
    this._n = new native.NativePool(options(o), {
      maxConnections: p.maxConnections,
      maxSessions: p.maxSessions || o.connectionLimit,
      maxIdle: p.maxIdle,
      database: o.database,
    })
  }

  /** A session; `release()` gives it back. */
  async getSession() {
    return new Session(await call(() => this._n.get()))
  }

  getConnection() {
    return this.getSession()
  }

  async query(q, values) {
    const s = await this.getSession()
    try {
      return await s.query(q, values)
    } finally {
      await s.release()
    }
  }

  async execute(q, values) {
    const s = await this.getSession()
    try {
      return await s.execute(q, values)
    } finally {
      await s.release()
    }
  }

  end() {
    this._n.close()
    return Promise.resolve()
  }
}

function createPool(o, p) {
  return new Pool(o, p)
}

/**
 * The smart driver (SE2495): logs in through the first seed that answers
 * (`seeds`, or `host` with several addresses separated by commas), reads
 * the tenant's layout and opens sessions as channels on a few sockets to
 * the node leading the tenant's unit; after a node failure or a leader
 * move a session reopens on the new leader at its next call. `readFrom`
 * ('follower' or 'nearest', with `maxLagMs`) makes `getSession` hand out
 * read-only sessions on copies.
 */
class Cluster {
  constructor(o, c) {
    c = c || {}
    this._database = o.database || null
    this._readFrom = o.readFrom || null
    this._maxLagMs = o.maxLagMs
    this._n = call(() =>
      native.NativeCluster.connect(options(o), {
        maxSocketsPerNode: c.maxSocketsPerNode,
        sessionsPerSocket: c.sessionsPerSocket,
        socketRequestsPerS: c.socketRequestsPerS,
        failoverTimeoutMs: c.failoverTimeoutMs,
        retries: c.retries,
      }),
    )
    // An unhandled rejection here would end the process before the first call awaits it.
    this._n.catch(() => {})
  }

  /** Resolves once logged in and the layout is read (rejects with the login's error). */
  async ready() {
    await this._n
    return this
  }

  /** A session (a channel); `release()` or `close()` ends it. */
  async getSession(database) {
    const n = await this._n
    const db = database || this._database
    if (this._readFrom) return new Session(await call(() => n.reader(db, this._readFrom, this._maxLagMs)))
    return new Session(await call(() => n.session(db)))
  }

  getConnection() {
    return this.getSession()
  }

  /** A read-only session on a copy: `readFrom` 'follower' (as fresh as the leader) or 'nearest'. */
  async reader(database, readFrom, maxLagMs) {
    const n = await this._n
    return new Session(await call(() => n.reader(database || this._database, readFrom || 'follower', maxLagMs)))
  }

  async query(q, values) {
    const s = await this.getSession()
    try {
      return await s.query(q, values)
    } finally {
      await s.release()
    }
  }

  async execute(q, values) {
    const s = await this.getSession()
    try {
      return await s.execute(q, values)
    } finally {
      await s.release()
    }
  }

  /** The layout as the driver knows it now: `{ leader, leaderName, voters, learners, placed, relayed }`. */
  async layout() {
    const n = await this._n
    return call(() => n.layout())
  }

  /** The open sockets: `[{ addr, readFrom, sessions }]`. */
  async sockets() {
    const n = await this._n
    return call(() => n.sockets())
  }

  /** Reads the layout again (the driver does so by itself after failures). */
  async refreshLayout() {
    const n = await this._n
    return call(() => n.refreshLayout())
  }

  /** No new sessions; the sockets close when the sessions open now end. */
  async end() {
    try {
      ;(await this._n).close()
    } catch {
      // never connected
    }
  }
}

function createCluster(o, c) {
  return new Cluster(o, c)
}

module.exports = {
  connect,
  createConnection: connect,
  createPool,
  createCluster,
  Pool,
  Cluster,
  Connection,
  Session,
  SprigError,
  native,
}
