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

## Build and test

```sh
. /build/drivers-tools/env.sh          # see ../README.md
maturin build --release -o dist && pip install dist/*.whl
SPRIG_CONFORMANCE_SERVER=<path to the conformance_server example> python -m unittest discover -s tests
```
