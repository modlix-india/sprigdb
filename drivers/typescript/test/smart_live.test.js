'use strict'
// The smart driver (SE2495) through createCluster on a three-node live
// stack (SPRIG_SMART_LIVE=1, with `stack.sh env` exported plus
// SPRIG_LIVE_PORT, SPRIG_LIVE_BIN and SPRIG_OPS_STACK, as
// drivers/go/smart_live_test.go):
//
//   - D1: seeded with every node (a non-leader first), 16 sessions run
//     50 x (INSERT + SELECT) each and no login or request crosses a
//     node-to-node hop; a follower reader session reads on a copy. The
//     control: today's connect() through the same non-leader is forwarded.
//   - D2: 16 sessions run bank transfers while the unit's leader is killed
//     (kill -9), 3 times: every session commits a transfer begun after the
//     kill within the election + 0.3 s, the balances add up, and no
//     acknowledged transfer is missing (SE2503).

const test = require('node:test')
const assert = require('node:assert')
const http = require('node:http')
const { execFile } = require('node:child_process')
const { promisify } = require('node:util')
const sprig = require('../driver.js')

const run = promisify(execFile)
const live = process.env.SPRIG_SMART_LIVE === '1'
const DB = 'smarttp_ts'

function v(name) {
  const x = process.env[name]
  if (!x) throw new Error(`${name} is not set: run against a live stack`)
  return x
}

const gw = (n) => v(`SPRIG_LIVE_GW${n}_NATIVE`)
const base = () => Number(v('SPRIG_LIVE_PORT'))
const seedsAll = () => [gw(1), gw(2), gw(3)]
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const now = () => performance.now()

function login(extra) {
  return { user: v('SPRIG_LIVE_USER'), password: v('SPRIG_LIVE_PASSWORD'), tls: 'off', connectTimeout: 5000, ...extra }
}

function hostPort(addr) {
  const i = addr.lastIndexOf(':')
  return { host: addr.slice(0, i), port: Number(addr.slice(i + 1)) }
}

// A plain GET: the body, '' when nothing answers.
function get(port, path) {
  return new Promise((resolve) => {
    const req = http.get({ host: '127.0.0.1', port, path, timeout: 5000 }, (res) => {
      let b = ''
      res.setEncoding('utf8')
      res.on('data', (d) => (b += d))
      res.on('end', () => resolve(b))
      res.on('error', () => resolve(''))
    })
    req.on('timeout', () => req.destroy())
    req.on('error', () => resolve(''))
  })
}

// metric sums `name` on node n (/metrics at B+90+n, stack.sh's rule for
// gateways 1-5) over the label sets holding every one of `labels`. A node
// that doesn't answer fails the test.
async function metric(n, name, ...labels) {
  let body = ''
  for (let i = 0; i < 20 && body === ''; i++) {
    body = await get(base() + 90 + n, '/metrics')
    if (body === '') await sleep(500)
  }
  if (body === '') throw new Error(`node ${n}'s /metrics doesn't answer`)
  let sum = 0
  for (const l of body.split('\n')) {
    const i = l.lastIndexOf(' ')
    if (i < 0) continue
    const k = l.slice(0, i)
    if (k !== name && !k.startsWith(name + '{')) continue
    if (labels.every((x) => k.includes(x))) sum += Number(l.slice(i + 1))
  }
  return sum
}

async function hopCounts() {
  let logins = 0
  let conns = 0
  for (let n = 1; n <= 3; n++) {
    logins += await metric(n, 'sprig_native_logins_total', 'result="forwarded"')
    conns += await metric(n, 'sprig_node_forwarded_connections_total', 'protocol="native"')
  }
  return [logins, conns]
}

function gwOf(addr) {
  for (let n = 1; n <= 3; n++) if (gw(n) === addr) return n
  throw new Error(`${addr} is none of the 3 gateways`)
}

async function stack(...args) {
  await run('bash', [v('SPRIG_OPS_STACK'), ...args])
}

// The unit's leader (a Raft id) as node n knows it; 0 when none or n doesn't answer.
async function leaderOf(n, unit) {
  try {
    const j = JSON.parse(await get(base() + 100 * n + 1, '/admin/v1/engine/units'))
    const u = (j.units || []).find((x) => Number(x.unit) === unit)
    return u ? Number(u.leader) : 0
  } catch {
    return 0
  }
}

// The gateway leading the unit as the nodes report it (its Raft id is its number), 0 when none answers.
async function raftLeader(unit) {
  for (let n = 1; n <= 3; n++) {
    const x = await leaderOf(n, unit)
    if (x >= 1 && x <= 3) return x
  }
  return 0
}

async function tenantUnit() {
  const { stdout } = await run(v('SPRIG_LIVE_BIN') + '/sprigctl', ['--endpoint', v('SPRIG_LIVE_ADMIN'), '-o', 'json', 'tenant', 'show', v('SPRIG_LIVE_TENANT')])
  const j = JSON.parse(stdout)
  const id = j.tenant_id ?? j.id
  if (typeof id !== 'number') throw new Error(`no tenant id in ${stdout}`)
  return id
}

// Creates the database and runs `ddl` through a cluster; the leader's address.
async function setup(...ddl) {
  const cl = sprig.createCluster({ seeds: seedsAll(), ...login({ application: 'ts-setup' }) })
  const s = await cl.getSession()
  for (const q of [`CREATE DATABASE IF NOT EXISTS ${DB}`, ...ddl]) await s.query(q)
  await s.release()
  const l = await cl.layout()
  console.log('layout', JSON.stringify(l))
  await cl.end()
  return l.leader
}

test('D1: no request crosses a node-to-node hop', { skip: !live && 'SPRIG_SMART_LIVE is not 1' }, async () => {
  const leader = await setup(`DROP TABLE IF EXISTS ${DB}.d1`, `CREATE TABLE ${DB}.d1 (id BIGINT PRIMARY KEY, v VARCHAR(20))`)
  const l = gwOf(leader)
  let other = 1
  while (other === l) other++

  // The control: today's driver, one connection through a node that doesn't lead.
  let [h0, f0] = await hopCounts()
  const old = await sprig.connect({ ...hostPort(gw(other)), ...login({ application: 'ts-d1-control', database: DB }) })
  for (let i = 0; i < 100; i++) await old.query("INSERT INTO d1 VALUES (?, 'old')", [i])
  await old.end()
  let [h1, f1] = await hopCounts()
  console.log(`D1 control (connect() via gw${other}, leader gw${l}): logins forwarded ${h0} -> ${h1}, native connections forwarded ${f0} -> ${f1}`)
  assert.ok(h1 - h0 >= 1, "the control's login wasn't handed on")

  // The smart driver, seeded with the non-leader first.
  const seeds = [gw(other), ...[1, 2, 3].filter((n) => n !== other).map(gw)]
  ;[h0, f0] = await hopCounts()
  const cl = sprig.createCluster({ seeds, database: DB, ...login({ application: 'ts-d1' }) })
  const nodes = await Promise.all(
    [...Array(16).keys()].map(async (w) => {
      const s = await cl.getSession()
      for (let i = 0; i < 50; i++) {
        const id = 1000 + w * 1000 + i
        await s.query("INSERT INTO d1 VALUES (?, 'new')", [id])
        const [rows] = await s.query('SELECT v FROM d1 WHERE id = ?', [id])
        assert.deepStrictEqual(rows, [{ v: 'new' }])
      }
      const n = await s.node()
      await s.release()
      return n
    }),
  )
  nodes.forEach((n, w) => assert.strictEqual(n, leader, `session ${w} ran on ${n}, the leader is ${leader}`))
  // Follower reads: a reader session on a copy reads a row written just before, through its token.
  const w = await cl.getSession()
  await w.query("INSERT INTO d1 VALUES (99999, 'fresh')")
  const token = await w.rywToken()
  await w.release()
  const r = await cl.reader(DB, 'follower')
  await r.readAfter(token)
  const [rows] = await r.query('SELECT v FROM d1 WHERE id = 99999')
  assert.deepStrictEqual(rows, [{ v: 'fresh' }])
  const rn = await r.node()
  console.log(`reader session on ${rn} (leader ${leader})`)
  assert.notStrictEqual(rn, leader, 'the reader reads on the leader')
  const werr = await r.query("INSERT INTO d1 VALUES (99998, 'no')").then(() => null, (e) => e)
  assert.ok(werr, 'a reader session wrote')
  console.log(`reader write refused: ${werr.errno} ${werr.message}`)
  await r.release()
  console.log('sockets', JSON.stringify(await cl.sockets()))
  await cl.end()
  ;[h1, f1] = await hopCounts()
  console.log(`D1 smart driver (seeds ${seeds}): logins forwarded ${h0} -> ${h1}, native connections forwarded ${f0} -> ${f1}`)
  assert.ok(h1 === h0 && f1 === f0, 'D1: a hop')
  console.log(`D1 PASS: smart driver logins forwarded +${h1 - h0}, native connections forwarded +${f1 - f0}`)
})

async function transfer(s, uid, a, b, x) {
  let [lo, hi, dlo, dhi] = [a, b, -x, x]
  if (a > b) [lo, hi, dlo, dhi] = [b, a, x, -x]
  await s.query('BEGIN')
  try {
    await s.query('UPDATE bank SET bal = bal + ? WHERE id = ?', [dlo, lo])
    await s.query('UPDATE bank SET bal = bal + ? WHERE id = ?', [dhi, hi])
    await s.query('INSERT INTO ledger VALUES (?)', [uid])
    await s.query('COMMIT')
  } catch (e) {
    await s.query('ROLLBACK').catch(() => {})
    throw e
  }
}

async function bankLoop(s, w, stop, rec) {
  let seq = 0
  let r = BigInt.asUintN(64, 0x9e3779b97f4a7c15n ^ BigInt(w + 1))
  while (!stop.done) {
    r = BigInt.asUintN(64, r ^ (r << 13n))
    r ^= r >> 7n
    r = BigInt.asUintN(64, r ^ (r << 17n))
    const a = Number(r % 100n) + 1
    const b = Number((r >> 20n) % 100n) + 1
    if (a === b) continue
    seq++
    const uid = w * 100_000_000 + seq
    const began = now()
    try {
      await transfer(s, uid, a, b, 1 + Number(r % 7n))
      rec.acked.push(uid)
      rec.commits.push(now())
      rec.starts.push(began)
    } catch (e) {
      if (rec.errs.length < 3) rec.errs.push(`${new Date().toISOString().slice(11, 23)} ${e.errno || ''} ${e.message}`)
      // A refused node: don't spin while the driver looks for the leader.
      await sleep(1)
    }
  }
}

test('D2: sessions serve again after a leader kill', { skip: !live && 'SPRIG_SMART_LIVE is not 1' }, async () => {
  const unit = await tenantUnit()
  const rows = [...Array(100).keys()].map((i) => `(${i + 1}, 1000)`)
  await setup(
    `DROP TABLE IF EXISTS ${DB}.bank`,
    `DROP TABLE IF EXISTS ${DB}.ledger`,
    `CREATE TABLE ${DB}.bank (id INT PRIMARY KEY, bal BIGINT NOT NULL)`,
    `CREATE TABLE ${DB}.ledger (id BIGINT PRIMARY KEY)`,
    `INSERT INTO ${DB}.bank VALUES ${rows.join(',')}`,
  )
  const cl = sprig.createCluster({ seeds: seedsAll(), database: DB, ...login({ application: 'ts-d2' }) })
  const report = []
  try {
    for (let round = 1; round <= 3; round++) {
      const sessions = []
      let leader = ''
      for (let i = 0; i < 16; i++) {
        const s = await cl.getSession()
        await s.query('SELECT 1')
        const n = await s.node()
        if (leader === '') leader = n
        else assert.strictEqual(n, leader, `sessions on ${leader} and ${n}`)
        sessions.push(s)
      }
      let l = gwOf(leader)
      const stop = { done: false }
      const recs = sessions.map(() => ({ acked: [], commits: [], starts: [], errs: [] }))
      const loops = sessions.map((s, i) => bankLoop(s, i + round * 100, stop, recs[i]))
      await sleep(3000)
      // Kill the unit's leader now (it may have moved since the sessions
      // opened: a restarted node takes its preferred leadership back).
      const cur = await raftLeader(unit)
      if (cur !== 0 && cur !== l) {
        console.log(`round ${round}: the leader moved from gw${l} to gw${cur} since the sessions opened`)
        l = cur
      }
      await stack('kill', `gw${l}`)
      const killed = now()
      let elected = 0
      while (now() - killed < 10000 && elected === 0) {
        for (let n = 1; n <= 3; n++) {
          if (n === l) continue
          const x = await leaderOf(n, unit)
          if (x !== 0 && x !== l && elected === 0) elected = now() - killed
        }
        await sleep(20)
      }
      // Today's driver's path: connect again to the same address.
      const oldErr = await sprig.connect({ ...hostPort(gw(l)), ...login({ connectTimeout: 2000 }) }).then((c) => c.end().then(() => null), (e) => e)
      console.log(`round ${round}: today's driver through the killed address: ${oldErr && oldErr.message}`)
      await sleep(8000)
      stop.done = true
      await Promise.all(loops)
      let back = 0
      const acked = []
      recs.forEach((r, i) => {
        let took = Infinity
        // Back: the first transfer begun after the kill commits (an answer already on its way at the kill doesn't count).
        for (let k = 0; k < r.commits.length; k++) {
          if (r.starts[k] > killed) {
            took = r.commits[k] - killed
            break
          }
        }
        back = Math.max(back, took)
        acked.push(...r.acked)
        console.log(`round ${round} worker ${i}: ${r.acked.length} commits, back after ${took.toFixed(0)} ms, first errors ${JSON.stringify(r.errs)}`)
      })
      const share = back - elected
      let line = `D2 round ${round}: killed gw${l}; new leader named after ${elected.toFixed(0)} ms; every session committing again after ${back.toFixed(0)} ms (driver share ${share.toFixed(0)} ms); ${acked.length} acknowledged`
      // Nothing acknowledged is lost, and the money adds up.
      const [[sum]] = await cl.query('SELECT CAST(SUM(bal) AS SIGNED) AS s FROM bank')
      assert.strictEqual(Number(sum.s), 100000, `round ${round}: the balances add up to ${sum.s}`)
      const present = new Set()
      for (let i = 0; i < acked.length; i += 500) {
        const [got] = await cl.query(`SELECT id FROM ledger WHERE id IN (${acked.slice(i, i + 500).join(',')})`)
        for (const g of got) present.add(Number(g.id))
      }
      const missing = acked.filter((u) => !present.has(u)).length
      line += `, ${missing} missing`
      console.log(line)
      report.push(line)
      assert.strictEqual(missing, 0, `round ${round}: ${missing} acknowledged writes lost`)
      assert.ok(elected > 0, `round ${round}: no new leader named within 10 s`)
      assert.ok(share <= 300, `round ${round}: D2 driver share ${share.toFixed(0)} ms over 0.3 s`)
      for (const s of sessions) await s.release().catch(() => {})
      await stack('start', `gw${l}`)
      const deadline = now() + 120000
      while ((await leaderOf(l, unit)) === 0) {
        assert.ok(now() < deadline, `gw${l} didn't rejoin`)
        await sleep(500)
      }
      await sleep(5000)
    }
  } finally {
    await cl.end()
  }
  for (const l of report) console.log(l)
})

test('the cluster API: queries, prepared statements, a transaction, a pool-like query', { skip: !live && 'SPRIG_SMART_LIVE is not 1' }, async () => {
  const cl = sprig.createCluster({ host: seedsAll().join(','), ...login({ application: 'ts-cluster-smoke' }) })
  await cl.ready()
  await cl.query(`CREATE DATABASE IF NOT EXISTS ${DB}`)
  await cl.query(`DROP TABLE IF EXISTS ${DB}.smoke`)
  await cl.query(`CREATE TABLE ${DB}.smoke (id BIGINT PRIMARY KEY, v VARCHAR(20))`)
  const s = await cl.getSession(DB)
  const [h] = await s.execute('INSERT INTO smoke VALUES (?, ?)', [1, 'a'])
  assert.strictEqual(h.affectedRows, 1)
  const st = await s.prepare('SELECT v FROM smoke WHERE id = ?')
  assert.strictEqual(st.paramCount, 1)
  assert.deepStrictEqual((await st.execute([1]))[0], [{ v: 'a' }])
  await st.close()
  await s.beginTransaction()
  await s.query("INSERT INTO smoke VALUES (2, 'b')")
  await s.rollback()
  assert.strictEqual(await s.transactionLost(), false)
  const [[n]] = await s.query('SELECT COUNT(*) AS n FROM smoke')
  assert.strictEqual(n.n, 1)
  await s.release()
  const all = await Promise.all([...Array(32).keys()].map((i) => cl.query('SELECT ? AS i', [i])))
  assert.strictEqual(all.length, 32)
  const socks = await cl.sockets()
  assert.ok(socks.length >= 1, JSON.stringify(socks))
  const l = await cl.layout()
  assert.ok(l.leader && l.voters.length >= 1, JSON.stringify(l))
  await cl.refreshLayout()
  const err = await cl.query(`SELECT * FROM ${DB}.no_such_table`).catch((e) => e)
  assert.strictEqual(err.errno, 1146)
  await cl.query(`DROP TABLE ${DB}.smoke`)
  await cl.end()
  // A login refused: the cluster's promise rejects with the server's answer.
  const bad = await sprig
    .createCluster({ seeds: seedsAll(), user: v('SPRIG_LIVE_USER'), password: 'wrong', tls: 'off' })
    .ready()
    .then(() => null, (e) => e)
  assert.ok(bad && bad.errno > 0, String(bad))
})
