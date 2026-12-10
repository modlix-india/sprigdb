'use strict'
// A smoke test against a live stack (SPRIG_LIVE_GW1_NATIVE, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD), skipped without one.
const test = require('node:test')
const assert = require('node:assert')
const sprig = require('../driver.js')

const addr = process.env.SPRIG_LIVE_GW1_NATIVE
const opts = () => {
  const i = addr.lastIndexOf(':')
  return { host: addr.slice(0, i), port: Number(addr.slice(i + 1)), user: process.env.SPRIG_LIVE_USER, password: process.env.SPRIG_LIVE_PASSWORD, tls: 'off', application: 'ts-live' }
}

test('queries, a transaction, read-your-writes and a pool on a live stack', { skip: !addr && 'no live stack' }, async () => {
  const conn = await sprig.connect(opts())
  await conn.query('CREATE DATABASE IF NOT EXISTS drv_ts')
  await conn.query('CREATE TABLE IF NOT EXISTS drv_ts.t (id BIGINT PRIMARY KEY, v VARCHAR(20), d DECIMAL(10,2), at DATETIME(3))')
  await conn.query('DELETE FROM drv_ts.t')
  const [h] = await conn.execute('INSERT INTO drv_ts.t VALUES (?, ?, ?, ?)', [1, 'a', '1.50', '2024-02-29 13:45:01.250'])
  assert.strictEqual(h.affectedRows, 1)
  assert.ok(h.commitTs > 0n)
  const [rows] = await conn.query('SELECT id, v, d, at FROM drv_ts.t WHERE id = ?', [1])
  assert.deepStrictEqual(rows, [{ id: 1, v: 'a', d: '1.50', at: '2024-02-29 13:45:01.250' }])
  await conn.beginTransaction()
  await conn.query("INSERT INTO drv_ts.t (id, v) VALUES (2, 'b')")
  await conn.rollback()
  const [[n]] = await conn.query('SELECT COUNT(*) AS n FROM drv_ts.t')
  assert.strictEqual(n.n, 1)
  // Another connection reads after this one's token.
  const s = await conn.session()
  await s.query("INSERT INTO drv_ts.t (id, v) VALUES (3, 'c')")
  const token = await s.rywToken()
  const other = await sprig.connect(opts())
  const o = await other.session('drv_ts')
  await o.readAfter(token)
  const [[m]] = await o.query('SELECT COUNT(*) AS n FROM t')
  assert.strictEqual(m.n, 2)
  await other.end()
  const pool = sprig.createPool({ ...opts(), database: 'drv_ts' }, { maxConnections: 2, maxSessions: 4 })
  const results = await Promise.all([...Array(16).keys()].map((i) => pool.query('SELECT ? AS i', [i])))
  assert.strictEqual(results.length, 16)
  await pool.end()
  const err = await conn.query('SELECT * FROM drv_ts.no_such_table').catch((e) => e)
  assert.strictEqual(err.errno, 1146)
  await conn.query('DROP DATABASE drv_ts')
  await conn.end()
})
