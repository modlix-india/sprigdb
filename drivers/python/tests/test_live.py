"""A smoke test against a live stack (SPRIG_LIVE_GW1_NATIVE, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD)."""

import datetime
import decimal
import os
import unittest

import sprigdb

ADDR = os.environ.get("SPRIG_LIVE_GW1_NATIVE")


def opts():
    host, port = ADDR.rsplit(":", 1)
    return dict(host=host, port=int(port), user=os.environ["SPRIG_LIVE_USER"], password=os.environ["SPRIG_LIVE_PASSWORD"], tls="off", application="py-live")


@unittest.skipUnless(ADDR, "no live stack")
class Live(unittest.TestCase):
    def test_dbapi_on_a_live_stack(self):
        conn = sprigdb.connect(autocommit=True, **opts())
        cur = conn.cursor()
        cur.execute("CREATE DATABASE IF NOT EXISTS drv_py")
        cur.execute("CREATE TABLE IF NOT EXISTS drv_py.t (id BIGINT PRIMARY KEY, v VARCHAR(20), d DECIMAL(10,2), at DATETIME(3))")
        cur.execute("DELETE FROM drv_py.t")
        cur.execute("INSERT INTO drv_py.t VALUES (?, ?, ?, ?)", (1, "a", decimal.Decimal("1.50"), datetime.datetime(2024, 2, 29, 13, 45, 1, 250000)))
        self.assertEqual(cur.rowcount, 1)
        self.assertGreater(cur.commit_ts, 0)
        token = cur.ryw_token
        cur.execute("SELECT id, v, d, at FROM drv_py.t WHERE id = ?", (1,))
        self.assertEqual(cur.fetchall(), [(1, "a", decimal.Decimal("1.50"), datetime.datetime(2024, 2, 29, 13, 45, 1, 250000))])
        self.assertEqual([d[0] for d in cur.description], ["id", "v", "d", "at"])
        conn.close()
        # PEP 249's transactions: nothing is kept without commit().
        with sprigdb.connect(database="drv_py", **opts()) as c2:
            c2.read_after(token)
            k = c2.cursor()
            k.execute("INSERT INTO t (id, v) VALUES (2, 'b')")
            c2.rollback()
            k.execute("SELECT COUNT(*) FROM t")
            self.assertEqual(k.fetchone(), (1,))
            with self.assertRaises(sprigdb.ProgrammingError) as e:
                k.execute("SELECT * FROM no_such_table")
            self.assertEqual(e.exception.errno, 1146)
        pool = sprigdb.Pool(database="drv_py", max_connections=2, max_sessions=4, autocommit=True, **opts())
        for i in range(8):
            with pool.connection() as c:
                c.cursor().execute("SELECT ?", (i,))
        pool.close()
        with sprigdb.connect(autocommit=True, **opts()) as c3:
            c3.cursor().execute("DROP DATABASE drv_py")


if __name__ == "__main__":
    unittest.main()
