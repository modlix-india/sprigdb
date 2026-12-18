"""The smart driver (SE2495) through DB-API on a three-node live stack.

Runs with SPRIG_SMART_LIVE=1 and `stack.sh env` exported plus SPRIG_LIVE_PORT,
SPRIG_LIVE_BIN and SPRIG_OPS_STACK (as drivers/go/smart_live_test.go):

- D1: seeded with every node (a non-leader first), 16 connections on 16
  threads run 50 x (INSERT + SELECT) each and no login or request crosses a
  node-to-node hop; a read_from="follower" connection reads on a copy. The
  control: connect() without seeds through the same non-leader is forwarded.
- D2: 16 connections run bank transfers while the unit's leader is killed
  (kill -9), 3 times: every connection commits a transfer begun after the
  kill within the election + 0.3 s, the balances add up, and no
  acknowledged transfer is missing (SE2503).
"""

import json
import os
import subprocess
import threading
import time
import unittest
import urllib.request

import sprigdb

LIVE = os.environ.get("SPRIG_SMART_LIVE") == "1"
DB = "smarttp_py"


def v(name):
    x = os.environ.get(name)
    if not x:
        raise RuntimeError(f"{name} is not set: run against a live stack")
    return x


def gw(n):
    return v(f"SPRIG_LIVE_GW{n}_NATIVE")


def base():
    return int(v("SPRIG_LIVE_PORT"))


def seeds_all():
    return [gw(1), gw(2), gw(3)]


def login(**extra):
    d = dict(user=v("SPRIG_LIVE_USER"), password=v("SPRIG_LIVE_PASSWORD"), tls="off", connect_timeout=5.0)
    d.update(extra)
    return d


def host_port(addr):
    h, p = addr.rsplit(":", 1)
    return dict(host=h, port=int(p))


def get(port, path):
    """A plain GET: the body, "" when nothing answers."""
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as r:
            return r.read().decode()
    except Exception:  # noqa: BLE001 - nothing answering is an answer here
        return ""


def metric(n, name, *labels):
    """`name` summed on node n (/metrics at B+90+n, stack.sh's rule for gateways 1-5) over the label sets holding
    every one of `labels`. A node that doesn't answer fails the test."""
    body = ""
    for _ in range(20):
        body = get(base() + 90 + n, "/metrics")
        if body:
            break
        time.sleep(0.5)
    if not body:
        raise AssertionError(f"node {n}'s /metrics doesn't answer")
    total = 0.0
    for line in body.split("\n"):
        k, sep, val = line.rpartition(" ")
        if not sep or (k != name and not k.startswith(name + "{")):
            continue
        if all(x in k for x in labels):
            total += float(val)
    return total


def hop_counts():
    logins = conns = 0.0
    for n in (1, 2, 3):
        logins += metric(n, "sprig_native_logins_total", 'result="forwarded"')
        conns += metric(n, "sprig_node_forwarded_connections_total", 'protocol="native"')
    return logins, conns


def gw_of(addr):
    for n in (1, 2, 3):
        if gw(n) == addr:
            return n
    raise AssertionError(f"{addr} is none of the 3 gateways")


def stack(*args):
    subprocess.run(["bash", v("SPRIG_OPS_STACK"), *args], check=True, capture_output=True)


def leader_of(n, unit):
    """The unit's leader (a Raft id) as node n knows it; 0 when none or n doesn't answer."""
    try:
        j = json.loads(get(base() + 100 * n + 1, "/admin/v1/engine/units"))
    except ValueError:
        return 0
    for u in j.get("units", []):
        if int(u.get("unit", 0)) == unit:
            return int(u.get("leader") or 0)
    return 0


def raft_leader(unit):
    """The gateway leading the unit as the nodes report it (its Raft id is its number), 0 when none answers."""
    for n in (1, 2, 3):
        x = leader_of(n, unit)
        if 1 <= x <= 3:
            return x
    return 0


def tenant_unit():
    out = subprocess.run([v("SPRIG_LIVE_BIN") + "/sprigctl", "--endpoint", v("SPRIG_LIVE_ADMIN"), "-o", "json", "tenant",
                          "show", v("SPRIG_LIVE_TENANT")], check=True, capture_output=True, text=True).stdout
    j = json.loads(out)
    for k in ("tenant_id", "id"):
        if isinstance(j.get(k), (int, float)):
            return int(j[k])
    raise AssertionError(f"no tenant id in {out}")


def setup(*ddl):
    """Creates the database and runs `ddl` through a cluster: the leader's address."""
    cl = sprigdb.Cluster(seeds=seeds_all(), autocommit=True, **login(application="py-setup"))
    with cl.connection() as c:
        cur = c.cursor()
        for q in (f"CREATE DATABASE IF NOT EXISTS {DB}", *ddl):
            cur.execute(q)
    layout = cl.layout()
    print("layout", layout, flush=True)
    cl.close()
    return layout["leader"]


@unittest.skipUnless(LIVE, "SPRIG_SMART_LIVE isn't 1")
class SmartD1(unittest.TestCase):
    def test_d1_no_request_crosses_a_node_to_node_hop(self):
        leader = setup(f"DROP TABLE IF EXISTS {DB}.d1", f"CREATE TABLE {DB}.d1 (id BIGINT PRIMARY KEY, v VARCHAR(20))")
        lead = gw_of(leader)
        other = next(n for n in (1, 2, 3) if n != lead)

        # The control: today's driver (no seeds), one connection through a node that doesn't lead.
        h0, f0 = hop_counts()
        old = sprigdb.connect(database=DB, autocommit=True, **host_port(gw(other)), **login(application="py-d1-control"))
        cur = old.cursor()
        for i in range(100):
            cur.execute("INSERT INTO d1 VALUES (?, 'old')", (i,))
        old.close()
        h1, f1 = hop_counts()
        print(f"D1 control (connect() via gw{other}, leader gw{lead}): logins forwarded {h0} -> {h1}, "
              f"native connections forwarded {f0} -> {f1}", flush=True)
        self.assertGreaterEqual(h1 - h0, 1, "the control's login wasn't handed on")

        # The smart driver, seeded with the non-leader first.
        seeds = [gw(other)] + [gw(n) for n in (1, 2, 3) if n != other]
        h0, f0 = hop_counts()
        nodes, errors = [None] * 16, []

        def worker(w):
            try:
                c = sprigdb.connect(seeds=seeds, database=DB, autocommit=True, **login(application="py-d1"))
                k = c.cursor()
                for i in range(50):
                    rid = 1000 + w * 1000 + i
                    k.execute("INSERT INTO d1 VALUES (?, 'new')", (rid,))
                    k.execute("SELECT v FROM d1 WHERE id = ?", (rid,))
                    got = k.fetchall()
                    if got != [("new",)]:
                        raise AssertionError(f"read {got}")
                nodes[w] = c.node()
                c.close()
            except Exception as e:  # noqa: BLE001 - reported below
                errors.append(f"worker {w}: {e!r}")

        ts = [threading.Thread(target=worker, args=(w,)) for w in range(16)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertEqual(errors, [])
        for w, n in enumerate(nodes):
            self.assertEqual(n, leader, f"connection {w} ran on {n}, the leader is {leader}")
        # Follower reads: a reader connection on a copy reads a row written just before, through its token.
        w = sprigdb.connect(seeds=seeds, database=DB, autocommit=True, **login(application="py-d1"))
        k = w.cursor()
        k.execute("INSERT INTO d1 VALUES (99999, 'fresh')")
        token = w.ryw_token()
        w.close()
        r = sprigdb.connect(seeds=seeds, database=DB, autocommit=True, read_from="follower", **login(application="py-d1"))
        r.read_after(token)
        k = r.cursor()
        k.execute("SELECT v FROM d1 WHERE id = 99999")
        self.assertEqual(k.fetchall(), [("fresh",)])
        rn = r.node()
        print(f"reader connection on {rn} (leader {leader})", flush=True)
        self.assertNotEqual(rn, leader, "the reader reads on the leader")
        with self.assertRaises(sprigdb.Error) as e:
            k.execute("INSERT INTO d1 VALUES (99998, 'no')")
        print(f"reader write refused: {e.exception.errno} {e.exception}", flush=True)
        r.close()
        with sprigdb._clusters_lock:
            cl = next(iter(c for key, c in sprigdb._clusters.items() if key[0] == ",".join(seeds)))
        print("sockets", cl.sockets(), flush=True)
        sprigdb.close_clusters()
        h1, f1 = hop_counts()
        print(f"D1 smart driver (seeds {seeds}): logins forwarded {h0} -> {h1}, native connections forwarded {f0} -> {f1}",
              flush=True)
        self.assertTrue(h1 == h0 and f1 == f0, "D1: a hop")
        print(f"D1 PASS: smart driver logins forwarded +{h1 - h0}, native connections forwarded +{f1 - f0}", flush=True)


class _Rec:
    def __init__(self):
        self.acked, self.commits, self.starts, self.errs = [], [], [], []


def transfer(c, uid, a, b, x):
    lo, hi, dlo, dhi = (a, b, -x, x) if a < b else (b, a, x, -x)
    k = c.cursor()
    try:
        k.execute("UPDATE bank SET bal = bal + ? WHERE id = ?", (dlo, lo))
        k.execute("UPDATE bank SET bal = bal + ? WHERE id = ?", (dhi, hi))
        k.execute("INSERT INTO ledger VALUES (?)", (uid,))
        c.commit()
    except Exception:
        try:
            c.rollback()
        except sprigdb.Error:
            pass
        raise


def bank_loop(c, w, stop, rec):
    mask = (1 << 64) - 1
    r = 0x9E3779B97F4A7C15 ^ (w + 1)
    seq = 0
    while not stop.is_set():
        r = (r ^ (r << 13)) & mask
        r ^= r >> 7
        r = (r ^ (r << 17)) & mask
        a, b = r % 100 + 1, (r >> 20) % 100 + 1
        if a == b:
            continue
        seq += 1
        uid = w * 100_000_000 + seq
        began = time.monotonic()
        try:
            transfer(c, uid, a, b, 1 + r % 7)
            rec.acked.append(uid)
            rec.commits.append(time.monotonic())
            rec.starts.append(began)
        except sprigdb.Error as e:
            if len(rec.errs) < 3:
                rec.errs.append(f"{time.strftime('%H:%M:%S')} {e.errno} {e}")


@unittest.skipUnless(LIVE, "SPRIG_SMART_LIVE isn't 1")
class SmartD2(unittest.TestCase):
    def test_d2_connections_serve_again_after_a_leader_kill(self):
        unit = tenant_unit()
        rows = ",".join(f"({i + 1}, 1000)" for i in range(100))
        setup(f"DROP TABLE IF EXISTS {DB}.bank", f"DROP TABLE IF EXISTS {DB}.ledger",
              f"CREATE TABLE {DB}.bank (id INT PRIMARY KEY, bal BIGINT NOT NULL)",
              f"CREATE TABLE {DB}.ledger (id BIGINT PRIMARY KEY)", f"INSERT INTO {DB}.bank VALUES {rows}")
        opts = dict(seeds=seeds_all(), database=DB, **login(application="py-d2"))
        report = []
        try:
            for rnd in (1, 2, 3):
                conns, leader = [], ""
                for _ in range(16):
                    c = sprigdb.connect(**opts)
                    c.cursor().execute("SELECT 1")
                    c.rollback()
                    n = c.node()
                    if not leader:
                        leader = n
                    self.assertEqual(n, leader, f"connections on {leader} and {n}")
                    conns.append(c)
                lead = gw_of(leader)
                stop = threading.Event()
                recs = [_Rec() for _ in conns]
                ts = [threading.Thread(target=bank_loop, args=(c, i + rnd * 100, stop, recs[i])) for i, c in enumerate(conns)]
                for t in ts:
                    t.start()
                time.sleep(3)
                # Kill the unit's leader now (it may have moved since the connections opened: a restarted node takes
                # its preferred leadership back).
                cur = raft_leader(unit)
                if cur not in (0, lead):
                    print(f"round {rnd}: the leader moved from gw{lead} to gw{cur} since the connections opened", flush=True)
                    lead = cur
                stack("kill", f"gw{lead}")
                killed = time.monotonic()
                elected = 0.0
                while time.monotonic() - killed < 10 and not elected:
                    for n in (1, 2, 3):
                        if n == lead:
                            continue
                        x = leader_of(n, unit)
                        if x not in (0, lead) and not elected:
                            elected = time.monotonic() - killed
                    time.sleep(0.02)
                # Today's driver's path: connect again to the same address.
                try:
                    sprigdb.connect(**host_port(gw(lead)), **login(connect_timeout=2.0)).close()
                    old = "connected"
                except sprigdb.Error as e:
                    old = str(e)
                print(f"round {rnd}: today's driver through the killed address: {old}", flush=True)
                time.sleep(8)
                stop.set()
                for t in ts:
                    t.join()
                back, acked = 0.0, []
                for i, r in enumerate(recs):
                    took = float("inf")
                    # Back: the first transfer begun after the kill commits (an answer already on its way at the
                    # kill doesn't count).
                    for k, cm in enumerate(r.commits):
                        if r.starts[k] > killed:
                            took = cm - killed
                            break
                    back = max(back, took)
                    acked += r.acked
                    print(f"round {rnd} worker {i}: {len(r.acked)} commits, back after {took * 1000:.0f} ms, "
                          f"first errors {r.errs}", flush=True)
                share = back - elected
                line = (f"D2 round {rnd}: killed gw{lead}; new leader named after {elected * 1000:.0f} ms; every "
                        f"connection committing again after {back * 1000:.0f} ms (driver share {share * 1000:.0f} ms); "
                        f"{len(acked)} acknowledged")
                # Nothing acknowledged is lost, and the money adds up.
                chk = sprigdb.connect(autocommit=True, **opts)
                k = chk.cursor()
                k.execute("SELECT CAST(SUM(bal) AS SIGNED) FROM bank")
                total = k.fetchone()[0]
                self.assertEqual(total, 100_000, f"round {rnd}: the balances add up to {total}")
                present = set()
                for i in range(0, len(acked), 500):
                    k.execute("SELECT id FROM ledger WHERE id IN (" + ",".join(map(str, acked[i:i + 500])) + ")")
                    present.update(x[0] for x in k.fetchall())
                chk.close()
                missing = sum(1 for u in acked if u not in present)
                line += f", {missing} missing"
                print(line, flush=True)
                report.append(line)
                self.assertEqual(missing, 0, f"round {rnd}: {missing} acknowledged writes lost")
                self.assertGreater(elected, 0, f"round {rnd}: no new leader named within 10 s")
                self.assertLessEqual(share, 0.3, f"round {rnd}: D2 driver share {share * 1000:.0f} ms over 0.3 s")
                for c in conns:
                    try:
                        c.rollback()
                        c.close()
                    except sprigdb.Error:
                        pass
                stack("start", f"gw{lead}")
                deadline = time.monotonic() + 120
                while leader_of(lead, unit) == 0:
                    self.assertLess(time.monotonic(), deadline, f"gw{lead} didn't rejoin")
                    time.sleep(0.5)
                time.sleep(5)
        finally:
            sprigdb.close_clusters()
        for line in report:
            print(line, flush=True)


@unittest.skipUnless(LIVE, "SPRIG_SMART_LIVE isn't 1")
class SmartApi(unittest.TestCase):
    def test_cluster_api_and_a_lost_transaction_guard(self):
        cl = sprigdb.Cluster(host=",".join(seeds_all()), autocommit=True, **login(application="py-cluster-smoke"))
        with cl.connection() as c:
            k = c.cursor()
            k.execute(f"CREATE DATABASE IF NOT EXISTS {DB}")
            k.execute(f"DROP TABLE IF EXISTS {DB}.smoke")
            k.execute(f"CREATE TABLE {DB}.smoke (id BIGINT PRIMARY KEY, v VARCHAR(20))")
        c = cl.connection(DB, autocommit=False)
        k = c.cursor()
        k.executemany("INSERT INTO smoke VALUES (?, ?)", [(1, "a"), (2, "b")])
        c.commit()
        k.execute("INSERT INTO smoke VALUES (3, 'c')")
        c.rollback()
        k.execute("SELECT COUNT(*) FROM smoke")
        self.assertEqual(k.fetchone(), (2,))
        c.rollback()
        with self.assertRaises(sprigdb.ProgrammingError) as e:
            k.execute("SELECT * FROM no_such_table")
        self.assertEqual(e.exception.errno, 1146)
        c.rollback()
        c.close()
        layout = cl.layout()
        self.assertTrue(layout["leader"] and layout["voters"], layout)
        cl.refresh_layout()
        self.assertGreaterEqual(len(cl.sockets()), 1)
        with cl.connection(DB) as c:
            c.cursor().execute(f"DROP TABLE {DB}.smoke")
        cl.close()
        with self.assertRaises(sprigdb.Error):
            sprigdb.Cluster(seeds=seeds_all(), user=v("SPRIG_LIVE_USER"), password="wrong", tls="off")


if __name__ == "__main__":
    unittest.main()
