'use strict'
// The conformance suite (drivers/conformance) for this driver: each recorded
// case runs against the replay server (SPRIG_CONFORMANCE_SERVER, the
// conformance_server example's binary), which checks the frames this
// driver sends; the results must equal the recorded ones.

const test = require('node:test')
const assert = require('node:assert')
const fs = require('node:fs')
const path = require('node:path')
const { spawn } = require('node:child_process')
const readline = require('node:readline')
const { native } = require('../driver.js')

const CASES = path.join(__dirname, '../../conformance/cases')

function bits32(n) {
  const b = Buffer.alloc(4)
  b.writeFloatBE(n)
  return 'f32:' + b.toString('hex')
}

function bits64(n) {
  const b = Buffer.alloc(8)
  b.writeDoubleBE(n)
  return 'f64:' + b.toString('hex')
}

// A value as the suite writes it (README, "Values").
function canon(v, c) {
  if (v === null || v === undefined) return null
  switch (c.wireType) {
    case 'Float32':
      return bits32(v)
    case 'Float64':
      return bits64(v)
    case 'Year':
      return String(v).padStart(4, '0')
    case 'Vector':
      return v.map(bits32)
    case 'Bytes':
    case 'Bit':
    case 'Geometry':
    case 'Document':
      return '0x' + Buffer.from(v).toString('hex')
    default:
      return String(v)
  }
}

function result(r) {
  return {
    columns: r.columns.map((c) => ({ name: c.name, type: c.wireType, sql_type: c.sqlType })),
    rows: r.rows.map((row) => row.map((v, i) => canon(v, r.columns[i]))),
    affected_rows: r.affectedRows,
    last_insert_id: r.lastInsertId,
    warnings: r.warnings,
    in_transaction: r.inTransaction,
    truncated: r.truncated,
    committed: r.commitTs > 0n,
  }
}

function error(e) {
  const m = /^SPRIG(\{.*\})$/s.exec(e.message)
  if (!m) return { error: { driver: e.message } }
  const j = JSON.parse(m[1])
  if (j.kind === 'driver') return { error: { driver: j.message } }
  const out = { code: j.code, sqlstate: j.sqlstate, message: j.message, retryable: j.retryable }
  // `leader` only when the server named one (39110, 39502).
  if (j.leader) out.leader = j.leader
  return { error: out }
}

// The layout step's result (SE2496).
function layoutJson(l) {
  if (!l) return { layout: null }
  return { layout: { node: l.node, units: l.units.map((u) => ({ unit: u.unit, leader: u.leader, voters: u.voters, learners: u.learners })) } }
}

function param(p) {
  switch (p.type) {
    case 'null':
      return null
    case 'int':
    case 'uint': {
      const b = BigInt(p.value)
      return b >= BigInt(Number.MIN_SAFE_INTEGER) && b <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(b) : b
    }
    case 'f64':
      return Number(p.value)
    case 'text':
      return p.value
    case 'bytes':
      return Buffer.from(p.value.replace(/^0x/, ''), 'hex')
    default:
      throw new Error('no parameter type ' + p.type)
  }
}

async function attempt(f) {
  try {
    return await f()
  } catch (e) {
    return error(e)
  }
}

async function runSteps(conn, steps) {
  const sessions = new Map()
  const stmts = new Map()
  const out = []
  for (const s of steps) {
    const name = s.session || 'a'
    const sess = sessions.get(name)
    const params = (s.params || []).map(param)
    switch (s.op) {
      case 'open':
        out.push(await attempt(async () => {
          sessions.set(name, await conn.session(s.database || null))
          return { ok: true }
        }))
        break
      case 'close':
        out.push(await attempt(async () => {
          sessions.delete(name)
          await sess.close()
          return { ok: true }
        }))
        break
      case 'login':
        // The login already succeeded (a redirect case's login step).
        out.push({ ok: true })
        break
      case 'layout':
        out.push(await attempt(async () => layoutJson(await conn.layout())))
        break
      case 'limits':
        await sess.setLimits(s.max_rows || 0, s.max_bytes || 0)
        out.push({ ok: true })
        break
      case 'query':
        out.push(await attempt(async () => result(await sess.query(s.sql, null))))
        break
      case 'query_params':
        out.push(await attempt(async () => result(await sess.query(s.sql, params))))
        break
      case 'prepare':
        out.push(await attempt(async () => {
          const st = await sess.prepare(s.sql)
          stmts.set(s.statement || 's', st)
          return { params: st.paramCount, columns: st.columns.map((c) => c.name) }
        }))
        break
      case 'execute':
        out.push(await attempt(async () => result(await sess.execute(stmts.get(s.statement || 's'), params))))
        break
      case 'close_statement':
        out.push(await attempt(async () => {
          const st = stmts.get(s.statement || 's')
          stmts.delete(s.statement || 's')
          await sess.closeStatement(st)
          return { ok: true }
        }))
        break
      default:
        throw new Error('no step ' + s.op)
    }
  }
  assert.strictEqual(sessions.size, 0, 'a case closes its sessions')
  return out
}

function replayServer(file) {
  return new Promise((resolve, reject) => {
    const p = spawn(process.env.SPRIG_CONFORMANCE_SERVER, [file], { stdio: ['ignore', 'pipe', 'inherit'] })
    const lines = []
    const rl = readline.createInterface({ input: p.stdout })
    let addr = null
    rl.on('line', (l) => {
      lines.push(l)
      const m = /^listening (.+)$/.exec(l)
      if (m && !addr) {
        addr = m[1]
        resolve({ addr, done: new Promise((r) => p.on('exit', (code) => r({ code, lines }))) })
      }
    })
    p.on('error', reject)
  })
}

const files = fs.readdirSync(CASES).filter((f) => f.endsWith('.json')).sort()

for (const f of files) {
  const file = path.join(CASES, f)
  const c = JSON.parse(fs.readFileSync(file, 'utf8'))
  const skip = c.frames.length === 0 && 'not recorded'
  test(`conformance ${c.name}`, { skip }, async () => {
    const server = await replayServer(file)
    const [host, port] = [server.addr.slice(0, server.addr.lastIndexOf(':')), Number(server.addr.slice(server.addr.lastIndexOf(':') + 1))]
    const o = { host, port, user: c.login.user, password: c.login.password, tls: 'off' }
    // A login that asks to be told where the tenant is served (SE2497).
    if (c.login.redirect) o.attributes = { sprig_redirect: '1' }
    let conn = null
    let results
    try {
      conn = await native.NativeConnection.connect(o)
    } catch (e) {
      // A refused login is the login step's result.
      if (!c.login.redirect) throw e
      results = [error(e)]
    }
    if (conn) {
      results = await runSteps(conn, c.steps)
      await conn.close()
    }
    const { code, lines } = await server.done
    assert.strictEqual(code, 0, lines.join('\n'))
    assert.strictEqual(results.length, c.results.length)
    for (let i = 0; i < results.length; i++) {
      assert.deepStrictEqual(results[i], c.results[i], `${c.name} step ${i}: ${JSON.stringify(c.steps[i])}`)
    }
  })
}
