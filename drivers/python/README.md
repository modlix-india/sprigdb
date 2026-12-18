# sprigdb (Python)

SprigDB's driver for Python, on the native protocol (port 54726): DB-API 2.0 (PEP 249) over the Rust driver (`crates/sprig-driver`) through PyO3.

```python
import sprigdb

with sprigdb.connect(host="db.example.com", user="acme.app", password="...", database="shop") as conn:
    cur = conn.cursor()
    cur.execute("SELECT id, name FROM customers WHERE id = ?", (42,))
    print(cur.fetchone())
    cur.execute("UPDATE customers SET name = ? WHERE id = ?", ("Ann", 42))
# leaving the block commits (or rolls back on an exception) and closes

pool = sprigdb.Pool(host="db.example.com", user="acme.app", password="...", database="shop", max_connections=4)
with pool.connection() as conn:
    conn.cursor().execute("INSERT INTO orders (id) VALUES (?)", (7,))
pool.close()
```

- `paramstyle` is `qmark` (`?`).
- As PEP 249 asks, a connection starts a transaction before its first statement; `commit()` ends it. `autocommit=True` gives one transaction per statement.
- Values: `int`, `float`, `decimal.Decimal`, `datetime.date`, `datetime.datetime`, `datetime.timedelta` (TIME), `str`, `bytes`, a list of floats (VECTOR), `None`.
- `cursor.ryw_token` (after a statement) and `conn.read_after(token)`: read your writes on another connection.
- Errors map to PEP 249's classes by SQLSTATE; each has `errno`, `sqlstate`, `retryable`, `retry_after_ms` and `leader`.
- TLS is required unless `tls="off"`; `ca_file` adds a CA.

## The smart driver (several nodes)

Give several seed addresses and each connection becomes a channel on a few sockets to the node leading the tenant's unit: no hop between nodes, and after a node failure or a leader move it reopens on the new leader at its next call.

```python
conn = sprigdb.connect(seeds=["h1:54726", "h2:54726", "h3:54726"], user="acme.app", password="...", database="shop")
reader = sprigdb.connect(seeds=[...], user="acme.app", password="...", read_from="follower")   # read-only, on a copy

cluster = sprigdb.Cluster(seeds=["h1:54726", "h2:54726"], user="acme.app", password="...", database="shop")
with cluster.connection() as c:
    c.cursor().execute("SELECT 1")
cluster.close()
```

- `connect(seeds=...)` (or `smart=True`) connections with the same seeds, login and options share one cluster in the process; `close_clusters()` closes them. `connect()` without seeds is today's single connection.
- Options: `read_from` (`"follower"` or `"nearest"`, with `max_lag_ms`), `max_sockets_per_node` (4), `sessions_per_socket` (16), `failover_timeout` (10 s). A socket that answers nothing, not even a ping, for 2 s while a statement waits is closed and its connections reopen elsewhere (a frozen node or a network cut; the Rust core's `liveness_timeout`).
- A request the server answered `retryable` outside a transaction runs again. A statement whose socket broke while it waited may have run: its error goes to you. A transaction lost with its node is not begun again by itself: its statements and `commit()` raise `OperationalError` (39502) until `rollback()`.
- `conn.node()`, `cluster.layout()` and `cluster.sockets()` say where things run.

## Build and test

```sh
. /build/drivers-tools/env.sh          # see ../README.md
maturin build --release -o dist && pip install dist/*.whl
SPRIG_CONFORMANCE_SERVER=<path to the conformance_server example> python -m unittest discover -s tests
# the smart driver on a 3-node live stack (stack.sh env exported, SPRIG_LIVE_PORT, SPRIG_LIVE_BIN, SPRIG_OPS_STACK):
SPRIG_SMART_LIVE=1 python -m unittest -v tests.test_smart_live
```
