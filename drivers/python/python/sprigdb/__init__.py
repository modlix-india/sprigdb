"""SprigDB's driver for Python: DB-API 2.0 (PEP 249) on the native protocol.

    import sprigdb
    conn = sprigdb.connect(host="db.example.com", user="acme.app", password="...", database="shop")
    cur = conn.cursor()
    cur.execute("SELECT id, name FROM customers WHERE id = ?", (42,))
    print(cur.fetchone())
    conn.commit()
    conn.close()

Each connection runs one session (a channel) on the native protocol. As
DB-API asks, a connection starts outside autocommit: statements run in a
transaction until ``commit()`` or ``rollback()``. Pass ``autocommit=True``
for one transaction per statement. ``Pool`` lends sessions over a few
connections.
"""

import datetime as _dt

from . import _native

apilevel = "2.0"
threadsafety = 1
paramstyle = "qmark"

__version__ = _native.DRIVER_VERSION


class Warning(Exception):  # noqa: A001 - PEP 249's name
    pass


class Error(Exception):
    """A SprigDB error: ``errno``, ``sqlstate``, ``retryable``, ``retry_after_ms``, ``leader``."""

    def __init__(self, message, errno=0, sqlstate="", retryable=False, retry_after_ms=0, leader=""):
        super().__init__(message)
        self.errno = errno
        self.sqlstate = sqlstate
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
        self.leader = leader


class InterfaceError(Error):
    pass


class DatabaseError(Error):
    pass


class DataError(DatabaseError):
    pass


class OperationalError(DatabaseError):
    pass


class IntegrityError(DatabaseError):
    pass


class InternalError(DatabaseError):
    pass


class ProgrammingError(DatabaseError):
    pass


class NotSupportedError(DatabaseError):
    pass


def _class_for(kind, code, sqlstate):
    if kind in ("closed", "session_ended", "driver"):
        return OperationalError
    if kind == "config":
        return InterfaceError
    if sqlstate.startswith("23"):
        return IntegrityError
    if sqlstate.startswith("22"):
        return DataError
    if sqlstate.startswith("42") or code in (1064, 1146, 1054, 1049):
        return ProgrammingError
    if code in (1235,) or sqlstate.startswith("0A"):
        return NotSupportedError
    if sqlstate.startswith(("08", "40", "HY")) or code in (1205, 1213, 1317, 3024):
        return OperationalError
    return DatabaseError


def _call(f, *args, **kw):
    try:
        return f(*args, **kw)
    except RuntimeError as e:
        a = e.args[0] if len(e.args) == 1 else e.args
        if isinstance(a, tuple) and len(a) == 7:
            kind, code, sqlstate, message, retryable, after, leader = a
            raise _class_for(kind, code, sqlstate)(message, code, sqlstate, retryable, after, leader) from None
        raise


# PEP 249's type objects and constructors.
Date = _dt.date
Time = _dt.time
Timestamp = _dt.datetime
Binary = bytes


def DateFromTicks(t):  # noqa: N802 - PEP 249's name
    return _dt.date.fromtimestamp(t)


def TimeFromTicks(t):  # noqa: N802
    return _dt.datetime.fromtimestamp(t).time()


def TimestampFromTicks(t):  # noqa: N802
    return _dt.datetime.fromtimestamp(t)


class _Type(frozenset):
    def __eq__(self, other):
        return other in self if isinstance(other, str) else frozenset.__eq__(self, other)

    __hash__ = frozenset.__hash__


STRING = _Type({"String", "Json"})
BINARY = _Type({"Bytes", "Bit", "Geometry", "Document"})
NUMBER = _Type({"Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64", "Float32", "Float64", "Decimal", "Year"})
DATETIME = _Type({"Date", "Time", "DateTime", "Timestamp"})
ROWID = _Type()


def _param(v):
    # Dates and times travel as their SQL text; the server converts.
    if isinstance(v, _dt.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, (_dt.date, _dt.time)):
        return v.isoformat()
    if isinstance(v, _dt.timedelta):
        total = int(v.total_seconds())
        sign = "-" if total < 0 else ""
        total = abs(total)
        return f"{sign}{total // 3600:02d}:{total % 3600 // 60:02d}:{total % 60:02d}"
    return v


def _params(p):
    if p is None:
        return None
    if isinstance(p, dict):
        raise NotSupportedError("named parameters: sprigdb's paramstyle is qmark (?)")
    return [_param(v) for v in p]


class Cursor:
    """PEP 249's cursor over its connection's session."""

    arraysize = 1

    def __init__(self, conn):
        self.connection = conn
        self.description = None
        self.rowcount = -1
        self.lastrowid = None
        self._rows = []
        self._pos = 0
        self.ryw_token = b""
        self.commit_ts = 0

    def _take(self, r):
        cols, rows, affected, last_id, _warnings, _in_txn, _truncated, commit_ts, token = r
        if cols:
            self.description = [(name, wire, None, None, None, scale, nullable) for (name, wire, _sql, scale, nullable) in cols]
            self._rows = rows
            self.rowcount = len(rows)
        else:
            self.description = None
            self._rows = []
            self.rowcount = affected
        self._pos = 0
        self.lastrowid = last_id or None
        self.commit_ts = commit_ts
        self.ryw_token = token

    def execute(self, operation, parameters=None):
        self.connection._begin()
        p = _params(parameters)
        self._take(_call(self.connection._session().query, operation, p if p else None))
        return self

    def executemany(self, operation, seq_of_parameters):
        self.connection._begin()
        s = self.connection._session()
        stmt = _call(s.prepare, operation)
        total = 0
        try:
            for p in seq_of_parameters:
                r = _call(s.execute, stmt, _params(p))
                total += r[2]
        finally:
            _call(s.close_statement, stmt)
        self.description = None
        self.rowcount = total
        return self

    def fetchone(self):
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size=None):
        n = self.arraysize if size is None else size
        out = self._rows[self._pos : self._pos + n]
        self._pos += len(out)
        return out

    def fetchall(self):
        out = self._rows[self._pos :]
        self._pos = len(self._rows)
        return out

    def __iter__(self):
        return iter(self.fetchone, None)

    def setinputsizes(self, sizes):
        pass

    def setoutputsize(self, size, column=None):
        pass

    def close(self):
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class Connection:
    """PEP 249's connection: one native connection with one session."""

    def __init__(self, native_conn, session, autocommit=False, pool_session=False):
        self._conn = native_conn
        self._s = session
        self._autocommit = autocommit
        self._pooled = pool_session
        for e in (Warning, Error, InterfaceError, DatabaseError, DataError, OperationalError, IntegrityError, InternalError, ProgrammingError, NotSupportedError):
            setattr(self, e.__name__, e)

    def _session(self):
        if self._s is None:
            raise InterfaceError("the connection is closed")
        return self._s

    def _begin(self):
        if not self._autocommit and not _call(self._session().in_transaction):
            _call(self._session().query, "BEGIN", None)

    @property
    def autocommit(self):
        return self._autocommit

    @autocommit.setter
    def autocommit(self, on):
        if on and not self._autocommit and _call(self._session().in_transaction):
            _call(self._session().query, "COMMIT", None)
        self._autocommit = bool(on)

    def cursor(self):
        return Cursor(self)

    def commit(self):
        if _call(self._session().in_transaction):
            _call(self._session().query, "COMMIT", None)

    def rollback(self):
        if _call(self._session().in_transaction):
            _call(self._session().query, "ROLLBACK", None)

    def ryw_token(self):
        """The session's read-your-writes token."""
        return _call(self._session().ryw_token)

    def read_after(self, token):
        """Later reads see at least the writes ``token`` names (from any connection)."""
        _call(self._session().read_after, token)

    def close(self):
        if self._s is None:
            return
        s, self._s = self._s, None
        # A session handed back inside a transaction rolls back (the pool
        # closes it); a plain one closes with its connection.
        _call(s.close)
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, *_):
        if self._s is not None:
            if exc_type is None:
                self.commit()
            else:
                self.rollback()
        self.close()


def connect(host="127.0.0.1", port=None, user=None, password=None, database=None, token=None, tls=None,
            ca_file=None, server_name=None, application=None, compression=None, connect_timeout=None, autocommit=False):
    """Connects and logs in: a PEP 249 connection with one session, in ``database`` when given."""
    c = _call(_native.Connection, host, port, user, password, token, tls, ca_file, server_name, application, compression, connect_timeout)
    try:
        s = _call(c.session, database)
    except Error:
        c.close()
        raise
    return Connection(c, s, autocommit)


class Pool:
    """Sessions over a few connections; ``connection()`` lends one as a PEP 249 connection."""

    def __init__(self, host="127.0.0.1", port=None, user=None, password=None, database=None, token=None, tls=None,
                 ca_file=None, server_name=None, application=None, max_connections=None, max_sessions=None, max_idle=None,
                 autocommit=False):
        self._p = _call(_native.Pool, host, port, user, password, token, tls, ca_file, server_name, application,
                        max_connections, max_sessions, max_idle, database)
        self._autocommit = autocommit

    def connection(self):
        """A pooled session; ``close()`` (or leaving a ``with`` block) gives it back."""
        return Connection(None, _call(self._p.get), self._autocommit, pool_session=True)

    def close(self):
        self._p.close()


__all__ = [
    "apilevel", "threadsafety", "paramstyle", "connect", "Pool", "Connection", "Cursor",
    "Warning", "Error", "InterfaceError", "DatabaseError", "DataError", "OperationalError", "IntegrityError",
    "InternalError", "ProgrammingError", "NotSupportedError", "Date", "Time", "Timestamp", "Binary",
    "DateFromTicks", "TimeFromTicks", "TimestampFromTicks", "STRING", "BINARY", "NUMBER", "DATETIME", "ROWID",
]
