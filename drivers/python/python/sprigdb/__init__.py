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

The smart driver (SE2495): give several seed addresses and every connection
becomes a channel on a few sockets to the node that serves the tenant, with
no hop between nodes; after a node failure or a leader move it reopens on
the new leader at its next call::

    conn = sprigdb.connect(seeds=["h1:54726", "h2:54726", "h3:54726"], user="acme.app", password="...")

Connections with the same seeds, login and options share one ``Cluster``
in the process (``close_clusters()`` closes them). ``read_from="follower"``
(or ``"nearest"`` with ``max_lag_ms``) opens a read-only connection on a
copy. A transaction lost with its node is not begun again by itself: its
statements and ``commit()`` raise ``OperationalError`` (39502) until
``rollback()``.
"""

import datetime as _dt
import threading as _threading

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

    def __init__(self, native_conn, session, autocommit=False, pool_session=False, smart=False):
        self._conn = native_conn
        self._s = session
        self._autocommit = autocommit
        self._pooled = pool_session
        self._smart = smart
        for e in (Warning, Error, InterfaceError, DatabaseError, DataError, OperationalError, IntegrityError, InternalError, ProgrammingError, NotSupportedError):
            setattr(self, e.__name__, e)

    def _session(self):
        if self._s is None:
            raise InterfaceError("the connection is closed")
        return self._s

    def _lost(self):
        # A cluster's session that lost its transaction with its node.
        return self._smart and _call(self._session().transaction_lost)

    def _begin(self):
        # After a lost transaction no BEGIN is sent by itself: the statement
        # is refused (39502) until rollback(), so nothing meant for the lost
        # transaction commits on its own.
        if not self._autocommit and not self._lost() and not _call(self._session().in_transaction):
            _call(self._session().query, "BEGIN", None)

    @property
    def autocommit(self):
        return self._autocommit

    @autocommit.setter
    def autocommit(self, on):
        if on and not self._autocommit and (self._lost() or _call(self._session().in_transaction)):
            _call(self._session().query, "COMMIT", None)
        self._autocommit = bool(on)

    def cursor(self):
        return Cursor(self)

    def commit(self):
        # A lost transaction's COMMIT is refused (39502) rather than
        # committing nothing in silence.
        if self._lost() or _call(self._session().in_transaction):
            _call(self._session().query, "COMMIT", None)

    def rollback(self):
        if self._lost() or _call(self._session().in_transaction):
            _call(self._session().query, "ROLLBACK", None)

    def node(self):
        """The node a smart connection's session runs on now (None otherwise)."""
        return _call(self._session().node)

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


def _seeds(host, seeds):
    if seeds is None:
        return host
    return seeds if isinstance(seeds, str) else ",".join(seeds)


class Cluster:
    """The smart driver (SE2495): seed addresses, the tenant's layout, sessions as channels on a few sockets per
    node, failover inside the driver. ``connection()`` hands out a PEP 249 connection on the tenant's leader,
    ``reader()`` one on a copy."""

    def __init__(self, seeds=None, host="127.0.0.1", port=None, user=None, password=None, database=None, token=None,
                 tls=None, ca_file=None, server_name=None, application=None, compression=None, connect_timeout=None,
                 max_sockets_per_node=None, sessions_per_socket=None, socket_requests_per_s=None, failover_timeout=None,
                 retries=None, autocommit=False):
        self._c = _call(_native.Cluster, _seeds(host, seeds), port, user, password, token, tls, ca_file, server_name,
                        application, compression, connect_timeout, max_sockets_per_node, sessions_per_socket,
                        socket_requests_per_s, failover_timeout, retries)
        self._database = database
        self._autocommit = autocommit

    def connection(self, database=None, autocommit=None):
        """A connection (a channel on the tenant's leader); ``close()`` ends it."""
        s = _call(self._c.session, database or self._database)
        return Connection(None, s, self._autocommit if autocommit is None else autocommit, smart=True)

    def reader(self, database=None, read_from="follower", max_lag_ms=None, autocommit=None):
        """A read-only connection on a copy: ``follower`` (as fresh as the leader) or ``nearest``."""
        s = _call(self._c.reader, database or self._database, read_from, max_lag_ms)
        return Connection(None, s, self._autocommit if autocommit is None else autocommit, smart=True)

    def layout(self):
        """The layout as the driver knows it now (``leader``, ``voters``, ``learners``, ...)."""
        return self._c.layout()

    def sockets(self):
        """The open sockets: ``(addr, read_from, sessions)`` each."""
        return self._c.sockets()

    def refresh_layout(self):
        _call(self._c.refresh_layout)

    def close(self):
        """No new connections; the sockets close when the connections open now end."""
        self._c.close()


_clusters = {}
_clusters_lock = _threading.Lock()
# One lock per cluster key while its cluster connects, so a slow connect (up to the failover timeout) holds up only
# connections with the same key, not every other key or close_clusters() (review18 smarttp 1).
_key_locks = {}
# close_clusters() calls so far (under _clusters_lock): a cluster that connected across one isn't kept (review19 L11).
_closes = [0]


def close_clusters():
    """Closes the clusters ``connect(seeds=...)`` opened (their sockets close when their connections end)."""
    with _clusters_lock:
        _closes[0] += 1
        cs = list(_clusters.values())
        _clusters.clear()
    for c in cs:
        c.close()


def connect(host="127.0.0.1", port=None, user=None, password=None, database=None, token=None, tls=None,
            ca_file=None, server_name=None, application=None, compression=None, connect_timeout=None, autocommit=False,
            seeds=None, smart=None, read_from=None, max_lag_ms=None, max_sockets_per_node=None,
            sessions_per_socket=None, failover_timeout=None):
    """Connects and logs in: a PEP 249 connection with one session, in ``database`` when given.

    With ``seeds`` (or ``smart=True``) the connection is a channel of the process's cluster for these seeds, login
    and options (the smart driver, SE2495); ``read_from`` makes it a read-only connection on a copy."""
    if smart is None:
        smart = seeds is not None
    if smart:
        key = (_seeds(host, seeds), port, user, password, token, tls, ca_file, server_name, application,
               tuple(compression) if compression is not None else None, connect_timeout, max_sockets_per_node,
               sessions_per_socket, failover_timeout)
        with _clusters_lock:
            cl = _clusters.get(key)
            kl = _key_locks.setdefault(key, _threading.Lock()) if cl is None else None
        if cl is None:
            with kl:
                with _clusters_lock:
                    cl = _clusters.get(key)
                    seen = _closes[0]
                if cl is None:
                    cl = Cluster(seeds, host, port, user, password, None, token, tls, ca_file, server_name,
                                 application, compression, connect_timeout, max_sockets_per_node,
                                 sessions_per_socket, None, failover_timeout)
                    with _clusters_lock:
                        kept = _closes[0] == seen
                        if kept:
                            _clusters[key] = cl
                    if not kept:
                        # close_clusters() ran while it connected: not kept, and its sockets close.
                        cl.close()
                        raise OperationalError("the cluster was closed (close_clusters()) while this connection was made")
        if read_from:
            return cl.reader(database, read_from, max_lag_ms, autocommit)
        return cl.connection(database, autocommit)
    c = _call(_native.Connection, _seeds(host, seeds), port, user, password, token, tls, ca_file, server_name,
              application, compression, connect_timeout)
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
    "apilevel", "threadsafety", "paramstyle", "connect", "Pool", "Cluster", "close_clusters", "Connection", "Cursor",
    "Warning", "Error", "InterfaceError", "DatabaseError", "DataError", "OperationalError", "IntegrityError",
    "InternalError", "ProgrammingError", "NotSupportedError", "Date", "Time", "Timestamp", "Binary",
    "DateFromTicks", "TimeFromTicks", "TimestampFromTicks", "STRING", "BINARY", "NUMBER", "DATETIME", "ROWID",
]
