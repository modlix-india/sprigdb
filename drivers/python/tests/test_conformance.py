"""The conformance suite (drivers/conformance) for this driver.

Each recorded case runs against the replay server (the conformance_server
example's binary, in SPRIG_CONFORMANCE_SERVER), which checks the frames this
driver sends; the results must equal the recorded ones.

    SPRIG_CONFORMANCE_SERVER=.../conformance_server python -m unittest discover -s tests
"""

import json
import os
import pathlib
import struct
import subprocess
import unittest

from sprigdb import _native

CASES = pathlib.Path(__file__).resolve().parent.parent.parent / "conformance" / "cases"


def bits32(f):
    return "f32:" + struct.pack(">f", f).hex()


def bits64(f):
    return "f64:" + struct.pack(">d", f).hex()


def fraction(micros, scale):
    return "" if scale == 0 else "." + f"{micros:06d}"[: min(scale, 6)]


def canon(v, col):
    """A value as the suite writes it (README, "Values")."""
    name, wire, _sql, scale, _nullable = col
    if v is None:
        return None
    if wire == "Float32":
        return bits32(v)
    if wire == "Float64":
        return bits64(v)
    if wire == "Year":
        return f"{v:04d}"
    if wire == "Vector":
        return [bits32(x) for x in v]
    if wire in ("Bytes", "Bit", "Geometry", "Document"):
        return "0x" + bytes(v).hex()
    if wire == "Date":
        return v.isoformat()
    if wire in ("DateTime", "Timestamp"):
        return v.strftime("%Y-%m-%d %H:%M:%S") + fraction(v.microsecond, scale)
    if wire == "Time":
        micros = v.days * 86_400_000_000 + v.seconds * 1_000_000 + v.microseconds
        sign = "-" if micros < 0 else ""
        micros = abs(micros)
        secs, us = divmod(micros, 1_000_000)
        return f"{sign}{secs // 3600:02d}:{secs % 3600 // 60:02d}:{secs % 60:02d}" + fraction(us, scale)
    return str(v)


def result(r):
    cols, rows, affected, last_id, warnings, in_txn, truncated, commit_ts, _token = r
    return {
        "columns": [{"name": c[0], "type": c[1], "sql_type": c[2]} for c in cols],
        "rows": [[canon(v, cols[i]) for i, v in enumerate(row)] for row in rows],
        "affected_rows": affected,
        "last_insert_id": last_id,
        "warnings": warnings,
        "in_transaction": in_txn,
        "truncated": truncated,
        "committed": commit_ts > 0,
    }


def error(e):
    a = e.args[0] if len(e.args) == 1 else e.args
    if not (isinstance(a, tuple) and len(a) == 7) or a[0] in ("driver", "config"):
        return {"error": {"driver": str(a[3] if isinstance(a, tuple) else e)}}
    kind, code, sqlstate, message, retryable, _after, leader = a
    out = {"code": code, "sqlstate": sqlstate, "message": message, "retryable": retryable}
    # `leader` only when the server named one (39110, 39502).
    if leader:
        out["leader"] = leader
    return {"error": out}


def param(p):
    t, v = p["type"], p.get("value")
    if t == "null":
        return None
    if t in ("int", "uint"):
        return int(v)
    if t == "f64":
        return float(v)
    if t == "text":
        return v
    if t == "bytes":
        return bytes.fromhex(v[2:] if v.startswith("0x") else v)
    raise ValueError(f"no parameter type {t}")


def attempt(f):
    try:
        return f()
    except RuntimeError as e:
        return error(e)


def run_steps(conn, steps):
    sessions, stmts, out = {}, {}, []
    for s in steps:
        name = s.get("session", "a")
        sess = sessions.get(name)
        params = [param(p) for p in s.get("params", [])]
        op = s["op"]
        if op == "open":
            def f():
                sessions[name] = conn.session(s.get("database"))
                return {"ok": True}
            out.append(attempt(f))
        elif op == "close":
            def f():
                del sessions[name]
                sess.close()
                return {"ok": True}
            out.append(attempt(f))
        elif op == "login":
            # The login already succeeded (a redirect case's login step).
            out.append({"ok": True})
        elif op == "layout":
            out.append(attempt(lambda: {"layout": conn.layout()}))
        elif op == "limits":
            sess.set_limits(s.get("max_rows", 0), s.get("max_bytes", 0))
            out.append({"ok": True})
        elif op == "query":
            out.append(attempt(lambda: result(sess.query(s["sql"]))))
        elif op == "query_params":
            out.append(attempt(lambda: result(sess.query(s["sql"], params))))
        elif op == "prepare":
            def f():
                st = sess.prepare(s["sql"])
                stmts[s.get("statement", "s")] = st
                return {"params": st.param_count, "columns": st.columns}
            out.append(attempt(f))
        elif op == "execute":
            out.append(attempt(lambda: result(sess.execute(stmts[s.get("statement", "s")], params))))
        elif op == "close_statement":
            def f():
                sess.close_statement(stmts.pop(s.get("statement", "s")))
                return {"ok": True}
            out.append(attempt(f))
        else:
            raise ValueError(f"no step {op}")
    assert not sessions, "a case closes its sessions"
    return out


class Conformance(unittest.TestCase):
    def test_every_recorded_case(self):
        server = os.environ["SPRIG_CONFORMANCE_SERVER"]
        ran = 0
        for path in sorted(CASES.glob("*.json")):
            case = json.loads(path.read_text())
            if not case["frames"]:
                continue
            with self.subTest(case=case["name"]):
                p = subprocess.Popen([server, str(path)], stdout=subprocess.PIPE, text=True)
                line = p.stdout.readline().strip()
                self.assertTrue(line.startswith("listening "), line)
                host, port = line.split(" ", 1)[1].rsplit(":", 1)
                login = case["login"]
                # A login that asks to be told where the tenant is served (SE2497).
                redirect = bool(login.get("redirect"))
                attributes = [("sprig_redirect", "1")] if redirect else None
                try:
                    conn = _native.Connection(host, int(port), login["user"], login["password"], tls="off",
                                              attributes=attributes)
                except RuntimeError as e:
                    # A refused login is the login step's result.
                    if not redirect:
                        raise
                    conn, results = None, [error(e)]
                if conn is not None:
                    results = run_steps(conn, case["steps"])
                    conn.close()
                rest = p.stdout.read()
                self.assertEqual(p.wait(timeout=10), 0, rest)
                self.assertEqual(len(results), len(case["results"]))
                for i, (got, want) in enumerate(zip(results, case["results"])):
                    self.assertEqual(got, want, f"{case['name']} step {i}: {case['steps'][i]}")
                ran += 1
        print(f"{ran} cases", flush=True)
        self.assertGreater(ran, 0, "no recorded cases")


if __name__ == "__main__":
    unittest.main()
