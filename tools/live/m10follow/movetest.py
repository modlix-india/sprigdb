#!/usr/bin/env python3
"""p10-move copy of n-move's movetest.py for a tools/live/stack.sh stack on the build VM (ports from
SPRIG_LIVE_PORT, binaries from SPRIG_LIVE_BIN); the read-back reconnects (the OCI run crashed there).
Planned replica move under load (M10 gate).

  movetest.py setup                    tenant nmw + user, Redis on
  movetest.py load <MB> [value KB]     fill nmw's unit with big Redis values
  movetest.py move [--to N] [--from N] [--secs-before 10]
      writers run through a gateway that is neither source nor target;
      the move goes from the unit's home (its leader) by default to a node
      holding no copy; reports the move time, the longest gap between
      acknowledged writes (the write pause), latency p50/p99 before and
      during the move, errors, and checks every acknowledged write is there
      exactly once.
"""
import base64, json, os, socket, statistics, subprocess, sys, threading, time
import urllib.request

B = int(os.environ["SPRIG_LIVE_PORT"])
BIN = os.environ["SPRIG_LIVE_BIN"]
ETCD = f"http://127.0.0.1:{B + 79}"
ADMIN = f"http://127.0.0.1:{B + 80}"
MOVE_LIMIT = int(os.environ.get("P10_MOVE_LIMIT", "1800"))
T = os.environ.get("NM_TENANT", "nmw")
PW = os.environ.get("NM_PW", "nmove-app-1")


def say(*a):
    print(time.strftime("%H:%M:%S ") + " ".join(str(x) for x in a), flush=True)


def sh(*args, check=True, timeout=120):
    r = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"{args}: {r.stdout} {r.stderr}")
    return r.stdout


def ctl(*args, check=True):
    return sh(BIN + "/sprigctl", "--endpoint", ADMIN, *args, check=check)


def b64(s):
    return base64.b64encode(s if isinstance(s, bytes) else s.encode()).decode()


def etcd_prefix(prefix):
    end = prefix[:-1] + chr(ord(prefix[-1]) + 1)
    req = urllib.request.Request(ETCD + "/v3/kv/range", method="POST",
                                 data=json.dumps({"key": b64(prefix), "range_end": b64(end)}).encode())
    with urllib.request.urlopen(req, timeout=5) as r:
        out = json.load(r)
    return [json.loads(base64.b64decode(kv["value"])) for kv in out.get("kvs", [])]


def tenant_id(name):
    v = json.loads(ctl("-o", "json", "tenant", "show", name))
    return int(v.get("id") or v.get("tenant_id") or v["tenant"]["id"])


def desc(tid):
    for d in etcd_prefix(f"/sprig/dc/dc-a/units/{tid}/"):
        if d.get("unit") == tid:
            return d.get("body", d)
    return None


def body(d):
    return d.get("body", d) if d else d


def enc(args):
    b = b"*%d\r\n" % len(args)
    for a in args:
        a = a.encode() if isinstance(a, str) else a
        b += b"$%d\r\n%s\r\n" % (len(a), a)
    return b


def rd(f):
    line = f.readline()
    if not line:
        raise ConnectionError("closed")
    t, rest = line[:1], line[1:-2]
    if t in (b"+", b"-", b":"):
        return (t + rest).decode()
    if t == b"$":
        n = int(rest)
        if n < 0:
            return None
        return f.read(n + 2)[:-2].decode(errors="replace")
    if t == b"*":
        n = int(rest)
        return [rd(f) for _ in range(n)] if n >= 0 else None
    return line.decode()


def redis_conn(node):
    s = socket.create_connection(("127.0.0.1", B + 100 * node + 9), timeout=15)
    f = s.makefile("rb")
    s.sendall(enc(["AUTH", f"{T}.app", PW]))
    r = rd(f)
    if not str(r).startswith("+OK"):
        s.close()
        raise ConnectionError("auth: " + str(r))
    return s, f


def setup():
    r = subprocess.run([BIN + "/sprigctl", "--endpoint", ADMIN, "tenant", "create", T],
                       capture_output=True, text=True)
    say("create", r.returncode, r.stdout.strip()[:200], r.stderr.strip()[:200])
    for _ in range(30):
        r = subprocess.run([BIN + "/sprigctl", "--endpoint", ADMIN, "tenant", "user", "add", T, "app",
                            "--password", PW], capture_output=True, text=True)
        if r.returncode == 0 or "exists" in r.stdout + r.stderr:
            break
        time.sleep(1)
    tid = tenant_id(T)
    say("tenant", T, tid, "descriptor", body(desc(tid)))


def load(mb, kb=256):
    tid = tenant_id(T)
    d = body(desc(tid))
    node = d["home"]
    val = os.urandom(kb * 1024 // 2).hex()
    n = mb * 1024 // kb
    s, f = redis_conn(node)
    t0 = time.time()
    batch = 16
    done = 0
    i = 0
    while i < n:
        k = min(batch, n - i)
        try:
            s.sendall(b"".join(enc(["SET", f"big:{i + j}", val]) for j in range(k)))
            ok = all(rd(f) == "+OK" for _ in range(k))
        except (OSError, ConnectionError) as e:
            say("load: reconnecting after", type(e).__name__)
            time.sleep(0.5)
            s, f = redis_conn(node)
            continue
        if not ok:
            time.sleep(0.2)
            continue
        i += k
        done += k
        if done % 1024 < batch:
            el = time.time() - t0
            say(f"loaded {done * kb // 1024} MB in {el:.0f} s ({done * kb / 1024 / max(el, 0.001):.0f} MB/s)")
    say(f"load done: {mb} MB in {time.time() - t0:.0f} s")



# ---------- a minimal MySQL client (no dependencies beyond the stdlib + cryptography for RSA) ----------
import hashlib, struct
PROTO = os.environ.get("MT_PROTO", "redis")
SQL_DB = "m10"


class MyErr(Exception):
    pass


class My:
    def __init__(self, node, db=None):
        port = B + 100 * node + 6
        self.s = socket.create_connection(("127.0.0.1", port), timeout=15)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.f = self.s.makefile("rb")
        seq, p = self.read()
        assert p[0] == 10, p[:20]
        i = p.index(b"\0", 1) + 1
        i += 4
        salt = p[i:i + 8]
        i += 9
        caps = struct.unpack("<H", p[i:i + 2])[0]
        i += 2 + 1 + 2
        caps |= struct.unpack("<H", p[i:i + 2])[0] << 16
        i += 2
        alen = p[i]
        i += 11
        part2 = p[i:i + max(13, alen - 8)]
        i += max(13, alen - 8)
        salt += part2.rstrip(b"\0")
        plugin = p[i:p.index(b"\0", i)].decode() if i < len(p) else "mysql_native_password"
        self.salt = salt
        if os.environ.get("MT_SQL_AUTH") == "native":
            plugin = "mysql_native_password"
        user = f"{T}.app".encode()
        cl = 1 | 0x200 | 0x8000 | 0x80000 | 0x2000 | 0x20000 | (8 if db else 0)
        auth = self.scramble(plugin, salt)
        pkt = struct.pack("<IIB", cl, 1 << 24, 45) + b"\0" * 23 + user + b"\0" + bytes([len(auth)]) + auth
        if db:
            pkt += db.encode() + b"\0"
        pkt += plugin.encode() + b"\0"
        self.write(seq + 1, pkt)
        while True:
            seq, p = self.read()
            if p[0] == 0:
                return
            if p[0] == 0xFF:
                raise MyErr(p[3:].decode(errors="replace"))
            if p[0] == 0xFE:
                j = p.index(b"\0", 1)
                plugin = p[1:j].decode()
                self.salt = p[j + 1:].rstrip(b"\0")
                self.write(seq + 1, self.scramble(plugin, self.salt))
            elif p[0] == 1 and p[1:2] == b"\x03":
                continue
            elif p[0] == 1 and p[1:2] == b"\x04":
                self.write(seq + 1, b"\x02")
                seq, p = self.read()
                from cryptography.hazmat.primitives import serialization, hashes
                from cryptography.hazmat.primitives.asymmetric import padding
                key = serialization.load_pem_public_key(p[1:])
                pw = PW.encode() + b"\0"
                x = bytes(c ^ self.salt[k % len(self.salt)] for k, c in enumerate(pw))
                enc_ = key.encrypt(x, padding.OAEP(mgf=padding.MGF1(hashes.SHA1()), algorithm=hashes.SHA1(), label=None))
                self.write(seq + 1, enc_)
            else:
                raise MyErr("auth: unexpected " + repr(p[:40]))

    def scramble(self, plugin, salt):
        pw = PW.encode()
        if plugin == "caching_sha2_password":
            a = hashlib.sha256(pw).digest()
            b = hashlib.sha256(hashlib.sha256(a).digest() + salt[:20]).digest()
            return bytes(x ^ y for x, y in zip(a, b))
        a = hashlib.sha1(pw).digest()
        b = hashlib.sha1(salt[:20] + hashlib.sha1(a).digest()).digest()
        return bytes(x ^ y for x, y in zip(a, b))

    def read(self):
        h = self.f.read(4)
        if len(h) < 4:
            raise ConnectionError("closed")
        n = h[0] | h[1] << 8 | h[2] << 16
        p = self.f.read(n)
        if len(p) < n:
            raise ConnectionError("closed")
        return h[3], p

    def write(self, seq, p):
        self.s.sendall(struct.pack("<I", len(p))[:3] + bytes([seq & 255]) + p)

    def query(self, sql):
        """Runs a statement; returns rows (text) for a result set, else None. Raises MyErr on an error packet."""
        self.write(0, b"\x03" + sql.encode())
        _, p = self.read()
        if p[0] == 0:
            return None
        if p[0] == 0xFF:
            raise MyErr(p[3:].decode(errors="replace"))
        ncol = p[0]
        for _ in range(ncol):
            self.read()
        _, p = self.read()  # EOF after columns
        rows = []
        while True:
            _, p = self.read()
            if p[0] == 0xFE and len(p) < 9:
                return rows
            if p[0] == 0xFF:
                raise MyErr(p[3:].decode(errors="replace"))
            row, i = [], 0
            while i < len(p):
                if p[i] == 0xFB:
                    row.append(None)
                    i += 1
                    continue
                n = p[i]
                i += 1
                if n == 0xFC:
                    n = struct.unpack("<H", p[i:i + 2])[0]
                    i += 2
                elif n == 0xFD:
                    n = int.from_bytes(p[i:i + 3], "little")
                    i += 3
                row.append(p[i:i + n].decode())
                i += n
            rows.append(row)

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass


def sql_setup(node):
    for _ in range(30):
        try:
            c = My(node)
            c.query(f"CREATE DATABASE IF NOT EXISTS {SQL_DB}")
            c.query(f"CREATE TABLE IF NOT EXISTS {SQL_DB}.w (run BIGINT NOT NULL, wr INT NOT NULL, i BIGINT NOT NULL, "
                    "PRIMARY KEY (run, wr, i))")
            c.close()
            return
        except (OSError, ConnectionError, MyErr) as e:
            say("sql setup: retry after", e)
            time.sleep(1)
    raise RuntimeError("sql setup failed")

# ---------- writers ----------
lock = threading.Lock()
stop = threading.Event()
acks = []  # (t_ack, latency_s, writer, i)
errors = {}
events = []  # (t, writer, what)
unknown = {"n": 0}
RUN = str(int(time.time()))


def note_err(cls):
    with lock:
        errors[cls] = errors.get(cls, 0) + 1


def writer(w, node):
    i = 0
    while not stop.is_set():
        try:
            t0 = time.time()
            s, f = redis_conn(node)
            with lock:
                events.append((t0, w, "connect"))
                events.append((time.time(), w, "authed"))
            while not stop.is_set():
                t = time.time()
                s.sendall(enc(["MULTI"]) + enc(["SET", f"w{RUN}:{w}:{i}", str(i)]) + enc(["INCR", f"cnt{RUN}:{w}"]) + enc(["EXEC"]))
                rs = [rd(f) for _ in range(4)]
                ex = rs[3]
                if isinstance(ex, list) and len(ex) == 2 and ex[0] == "+OK":
                    now = time.time()
                    with lock:
                        acks.append((now, now - t, w, i))
                    i += 1
                else:
                    with lock:
                        events.append((time.time(), w, "err " + str(rs)[-60:]))
                    note_err(str(rs)[:60])
                    with lock:
                        unknown["n"] += 1
                    i += 1  # the outcome is unknown: never reuse the key
                    time.sleep(0.002)
        except Exception as e:
            with lock:
                events.append((time.time(), w, "conn " + type(e).__name__))
            note_err("conn " + type(e).__name__)
            with lock:
                unknown["n"] += 1
            i += 1
            time.sleep(0.005)


def sql_writer(w, node):
    i = 0
    while not stop.is_set():
        try:
            t0 = time.time()
            c = My(node, SQL_DB)
            with lock:
                events.append((t0, w, "connect"))
                events.append((time.time(), w, "authed"))
            while not stop.is_set():
                t = time.time()
                try:
                    c.query(f"INSERT INTO w (run, wr, i) VALUES ({RUN}, {w}, {i})")
                    now = time.time()
                    with lock:
                        acks.append((now, now - t, w, i))
                    i += 1
                except MyErr as e:
                    with lock:
                        events.append((time.time(), w, "err " + str(e)[:80]))
                    note_err(str(e)[:60])
                    with lock:
                        unknown["n"] += 1
                    i += 1
                    time.sleep(0.002)
        except Exception as e:
            with lock:
                events.append((time.time(), w, "conn " + type(e).__name__ + " " + str(e)[:60]))
            note_err("conn " + type(e).__name__)
            with lock:
                unknown["n"] += 1
            i += 1
            time.sleep(0.005)


def bulk(node, kbps):
    """m10follow: a steady stream of 64 KB values (MT_BULK_KBPS KB a second) through `node` while the move runs, so the
    unit's log grows past snapshot_pin_bytes during a long restore (SE1520). Not counted in the writers' acks."""
    val = os.urandom(32 * 1024).hex()
    i = 0
    t0 = time.time()
    s = f = None
    while not stop.is_set():
        try:
            if s is None:
                s, f = redis_conn(node)
            s.sendall(enc(["SET", f"bulk{RUN}:{i % 20000}", val]))
            rd(f)
            i += 1
        except Exception:
            s = None
            time.sleep(0.2)
            continue
        due = t0 + i * 64 / kbps
        if due > time.time():
            time.sleep(due - time.time())
    say(f"bulk writer: {i} values of 64 KB")


def probe(name, node):
    """Liveness probes: PING (answered before any login, on the node itself) to `node` every 5 ms over one
    connection; node 0 = this process's own sleep overshoot. Any round trip over 15 ms is an event."""
    s = f = None
    while not stop.is_set():
        t = time.time()
        try:
            if node == -1:
                # 4 KiB written and fsynced: on the leaving leader's own volume when MT_PROBE_DIR (a template with
                # {n}, the leader's gateway number) is set (par2, 12 Dec), else the stack dir's disk
                fd = os.open(os.path.join(PROBE_DIR, "fsync-probe"), os.O_WRONLY | os.O_CREAT, 0o644)
                os.write(fd, b"x" * 4096)
                os.fsync(fd)
                os.close(fd)
                d = time.time() - t
                time.sleep(0.01)
            elif node == 0:
                time.sleep(0.005)
                d = time.time() - t - 0.005
            else:
                if s is None:
                    s = socket.create_connection(("127.0.0.1", B + 100 * node + 9), timeout=15)
                    f = s.makefile("rb")
                s.sendall(enc(["PING"]))
                rd(f)
                d = time.time() - t
                time.sleep(0.005)
        except Exception as e:
            s = None
            with lock:
                events.append((time.time(), name, "probe error " + type(e).__name__))
            time.sleep(0.05)
            continue
        if d > 0.015:
            with lock:
                events.append((t, name, f"probe slow {d * 1000:.0f} ms"))


def pct(xs, p):
    if not xs:
        return 0.0
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))]


def move(to=None, frm=None, secs_before=10, writers=4):
    tid = tenant_id(T)
    d = body(desc(tid))
    voters = d["voters"]
    frm = frm or d["home"]
    nodes = [n["id"] for n in json.loads(ctl("-o", "json", "node", "list")) if n.get("ready")]
    to = to or next(n for n in nodes if n not in voters)
    entry = next(n for n in nodes if n not in (frm, to))
    say(f"unit {tid}: voters {voters} home {d['home']}; move {frm} -> {to}; writers via gw{entry}")
    if PROTO == "sql":
        sql_setup(entry)
    fn = sql_writer if PROTO == "sql" else writer
    ths = [threading.Thread(target=fn, args=(w, entry), daemon=True) for w in range(writers)]
    for t in ths:
        t.start()
    global PROBE_DIR
    PROBE_DIR = os.environ.get("MT_PROBE_DIR", "").replace("{n}", str(frm)) or os.environ["SPRIG_LIVE_STATE"]
    say(f"fsync probe on {PROBE_DIR}")
    for nm, nd in (("disk", -1), ("self", 0), (f"gw{entry}", entry), (f"gw{frm}", frm), (f"gw{to}", to)):
        threading.Thread(target=probe, args=(nm, nd), daemon=True).start()
    bulk_kbps = int(os.environ.get("MT_BULK_KBPS", "0"))
    if bulk_kbps > 0:
        threading.Thread(target=bulk, args=(entry, bulk_kbps), daemon=True).start()
    time.sleep(secs_before)
    t_move = time.time()
    say("move:", ctl("-o", "json", "unit", "move", str(tid), "--from", str(frm), "--to", str(to)).strip()[:300])
    while True:
        cur = body(desc(tid))
        if not cur.get("moving"):
            break
        if time.time() - t_move > MOVE_LIMIT:
            say(f"move did not finish in {MOVE_LIMIT} s")
            break
        time.sleep(0.2)
    t_done = time.time()
    say(f"move finished in {t_done - t_move:.1f} s: {cur}")
    # Leadership settles on the new home (the prefer thread).
    time.sleep(10)
    stop.set()
    for t in ths:
        t.join(timeout=20)
    with lock:
        a = sorted(acks)
    before = [x[1] for x in a if x[0] < t_move]
    during = [x[1] for x in a if t_move <= x[0] <= t_done + 10]
    gaps = []
    for prev, nxt in zip(a, a[1:]):
        gaps.append((nxt[0] - prev[0], prev[0]))
    big = sorted(gaps, reverse=True)[:5]
    max_gap_during = max((g for g, t in gaps if t_move - 1 <= t <= t_done + 10), default=0)
    say(f"acks {len(a)}; before p50 {pct(before, .5) * 1000:.1f} ms p99 {pct(before, .99) * 1000:.1f} ms;"
        f" during p50 {pct(during, .5) * 1000:.1f} ms p99 {pct(during, .99) * 1000:.1f} ms;"
        f" longest gap between acks during the move {max_gap_during * 1000:.0f} ms")
    say("five longest gaps (ms, at +s from move, at UTC):", [(round(g * 1000), round(t - t_move, 1), time.strftime("%H:%M:%S", time.gmtime(t)) + f".{int(t % 1 * 1000):03d}") for g, t in big])
    say("errors", errors, "unknown outcomes", unknown["n"])
    if big:
        g, t = big[0]
        with lock:
            ev = sorted(e for e in events if t - 0.5 <= e[0] <= t + g + 0.5)
        firsts = {}
        for (ta, _, w, _) in a:
            if ta > t and w not in firsts:
                firsts[w] = ta
        for e in ev:
            say(f"  {time.strftime('%H:%M:%S', time.gmtime(e[0]))}.{int(e[0] % 1 * 1000):03d} w{e[1]} {e[2]}")
        for w, ta in sorted(firsts.items()):
            say(f"  first ack after the gap: w{w} {time.strftime('%H:%M:%S', time.gmtime(ta))}.{int(ta % 1 * 1000):03d}")
    out = os.environ.get("MT_OUT")
    if out:
        with lock:
            ev = sorted(events)
        with open(out, "w") as fh:
            json.dump({"t_move": t_move, "t_done": t_done, "proto": PROTO, "entry": entry, "from": frm, "to": to,
                       "acks": [[round(x[0], 6), round(x[1], 6), x[2]] for x in a],
                       "events": [[round(e[0], 6), e[1], e[2]] for e in ev]}, fh)
    if PROTO == "sql":
        for attempt in range(30):
            try:
                c = My(entry, SQL_DB)
                rows = c.query(f"SELECT wr, i FROM w WHERE run = {RUN}")
                break
            except (OSError, ConnectionError, MyErr) as e:
                say("read-back: retry after", e)
                time.sleep(1)
        have = {(int(r[0]), int(r[1])) for r in rows}
        missing = sum(1 for (_, _, w, i) in a if (w, i) not in have)
        say(f"missing {missing} of {len(a)}; rows {len(have)} (acks + unknown outcomes at most {len(a) + unknown['n']})")
        print(json.dumps({"tenant": tid, "proto": "sql", "from": frm, "to": to, "move_s": round(t_done - t_move, 2),
                          "max_gap_ms": round(max_gap_during * 1000), "acks": len(a),
                          "p50_before_ms": round(pct(before, .5) * 1000, 2), "p99_before_ms": round(pct(before, .99) * 1000, 2),
                          "p50_during_ms": round(pct(during, .5) * 1000, 2), "p99_during_ms": round(pct(during, .99) * 1000, 2),
                          "missing": missing, "rows": len(have), "unknown": unknown["n"], "errors": errors}))
        return
    # Every acknowledged write is there, and each counter = acks + unknowns at most.
    conn = {"c": redis_conn(entry)}

    def get(key):
        for attempt in range(20):
            try:
                s, f = conn["c"]
                s.sendall(enc(["GET", key]))
                return rd(f)
            except (OSError, ConnectionError) as e:
                say(f"read-back: {type(e).__name__} {e} on {key}; reconnecting (attempt {attempt + 1})")
                time.sleep(0.5)
                try:
                    conn["c"] = redis_conn(entry)
                except (OSError, ConnectionError) as e2:
                    say("read-back: reconnect failed:", e2)
        raise ConnectionError("read-back gave up")
    missing = 0
    for (_, _, w, i) in a:
        if get(f"w{RUN}:{w}:{i}") != str(i):
            missing += 1
    per = {}
    for (_, _, w, _) in a:
        per[w] = per.get(w, 0) + 1
    cnt = {}
    for w in range(writers):
        cnt[w] = int(get(f"cnt{RUN}:{w}") or 0)
    over = {w: cnt[w] - per.get(w, 0) for w in cnt}
    say(f"missing {missing} of {len(a)}; counter minus acks per writer {over} (<= unknown outcomes {unknown['n']})")
    print(json.dumps({"tenant": tid, "proto": "redis", "from": frm, "to": to, "move_s": round(t_done - t_move, 2),
                      "max_gap_ms": round(max_gap_during * 1000), "acks": len(a),
                      "p50_before_ms": round(pct(before, .5) * 1000, 2), "p99_before_ms": round(pct(before, .99) * 1000, 2),
                      "p50_during_ms": round(pct(during, .5) * 1000, 2), "p99_during_ms": round(pct(during, .99) * 1000, 2),
                      "missing": missing, "over": over, "unknown": unknown["n"], "errors": errors}))


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    args = sys.argv[2:]
    if cmd == "setup":
        setup()
    elif cmd == "load":
        load(int(args[0]), int(args[1]) if len(args) > 1 else 256)
    elif cmd == "move":
        opts = dict(zip(args[::2], args[1::2]))
        move(int(opts["--to"]) if "--to" in opts else None, int(opts["--from"]) if "--from" in opts else None,
             int(opts.get("--secs-before", 10)))
    elif cmd == "home":   # (m10e) the unit's home (its leader), as movetest_next.py's
        print(body(desc(tenant_id(T)))["home"])
    else:
        print(__doc__)
