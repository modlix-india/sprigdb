//! Python bindings of the Rust driver (`sprig-driver`) for SprigDB's
//! native protocol. The `sprigdb` package wraps them in DB-API 2.0
//! (PEP 249); this layer runs each call on a runtime of its own, without
//! the GIL. `Cluster` is the smart driver (seed addresses, the tenant's
//! layout, sessions as channels on a few sockets per node, failover inside
//! the driver).

use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use sprig_driver::{
    Cluster as DCluster, ClusterOptions, ClusterSession, ClusterStatement, Column as DColumn,
    Config, Login, Pool as DPool, PoolConfig, PooledSession, ReadFrom, ResultSet,
    Session as DSession, Statement as DStatement, Tls, Value,
};

fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("sprigdb")
            .build()
            .unwrap_or_else(|e| panic!("sprigdb: no runtime: {e}"))
    })
}

/// Runs `f` on the driver's runtime with the GIL released.
fn block<T: Send>(py: Python<'_>, f: impl std::future::Future<Output = T> + Send) -> T {
    py.detach(|| runtime().block_on(f))
}

/// The error Python gets: `sprigdb` maps it to its DB-API classes by
/// `kind` and `code`.
fn err(e: sprig_driver::Error) -> PyErr {
    let retryable = e.is_retryable();
    let (kind, code, sqlstate, message, after, leader) = match &e {
        sprig_driver::Error::Server(s) => ("server", s.code, s.sqlstate.clone(), s.message.clone(), s.retry_after_ms, s.leader.clone()),
        sprig_driver::Error::SessionEnded(s) => ("session_ended", s.code, s.sqlstate.clone(), s.message.clone(), s.retry_after_ms, s.leader.clone()),
        sprig_driver::Error::Closed(Some(s)) => ("closed", s.code, s.sqlstate.clone(), s.message.clone(), s.retry_after_ms, s.leader.clone()),
        sprig_driver::Error::Closed(None) => ("closed", 0, String::new(), e.to_string(), 0, String::new()),
        sprig_driver::Error::Config(_) => ("config", 0, String::new(), e.to_string(), 0, String::new()),
        _ => ("driver", 0, String::new(), e.to_string(), 0, String::new()),
    };
    PyRuntimeError::new_err((kind, code, sqlstate, message, retryable, after, leader))
}

fn closed() -> PyErr {
    err(sprig_driver::Error::Closed(None))
}

fn frac(micros: u32, scale: u32) -> u32 {
    let keep = 10u32.pow(6 - scale.min(6));
    micros / keep * keep
}

/// A value as a Python object: int, float, decimal.Decimal, datetime.date,
/// datetime.datetime, datetime.timedelta (TIME), str, bytes, a list of
/// floats (VECTOR) or None.
fn py_value(py: Python<'_>, v: &Value, c: &DColumn) -> PyResult<Py<PyAny>> {
    let dt = || py.import("datetime");
    Ok(match v {
        Value::Null => py.None(),
        Value::Int(i) => i.into_pyobject(py)?.into_any().unbind(),
        Value::UInt(u) => u.into_pyobject(py)?.into_any().unbind(),
        Value::Year(y) => y.into_pyobject(py)?.into_any().unbind(),
        Value::Float32(f) => f64::from(*f).into_pyobject(py)?.into_any().unbind(),
        Value::Float64(f) => f.into_pyobject(py)?.into_any().unbind(),
        Value::Decimal(d) => py
            .import("decimal")?
            .getattr("Decimal")?
            .call1((d.to_text(u8::try_from(c.scale).unwrap_or(0)),))?
            .unbind(),
        Value::Date(d) => dt()?
            .getattr("date")?
            .call1((d.year, d.month, d.day))?
            .unbind(),
        Value::DateTime(t) => dt()?
            .getattr("datetime")?
            .call1((
                t.date.year,
                t.date.month,
                t.date.day,
                t.hour,
                t.minute,
                t.second,
                frac(t.micros, c.scale),
            ))?
            .unbind(),
        Value::Time(t) => {
            let secs = i64::from(t.days) * 86_400
                + i64::from(t.hour) * 3600
                + i64::from(t.minute) * 60
                + i64::from(t.second);
            let micros = i64::from(frac(t.micros, c.scale));
            let sign = if t.negative { -1 } else { 1 };
            dt()?
                .getattr("timedelta")?
                .call1((0, sign * secs, sign * micros))?
                .unbind()
        }
        Value::Text(s) => s.into_pyobject(py)?.into_any().unbind(),
        Value::Bytes(b) => PyBytes::new(py, b).into_any().unbind(),
        Value::Vector(v) => PyList::new(py, v.iter().map(|f| f64::from(*f)))?
            .into_any()
            .unbind(),
    })
}

/// A parameter from Python: None, bool, int, float, str, bytes, or
/// anything else as its `str()` (decimal.Decimal, dates).
fn param(o: &Bound<'_, PyAny>) -> PyResult<Value> {
    if o.is_none() {
        return Ok(Value::Null);
    }
    if let Ok(b) = o.cast::<pyo3::types::PyBool>() {
        return Ok(Value::Int(i64::from(b.is_true())));
    }
    if o.is_instance_of::<pyo3::types::PyInt>() {
        if let Ok(i) = o.extract::<i64>() {
            return Ok(Value::Int(i));
        }
        if let Ok(u) = o.extract::<u64>() {
            return Ok(Value::UInt(u));
        }
        return Ok(Value::Text(o.str()?.to_string()));
    }
    if o.is_instance_of::<pyo3::types::PyFloat>() {
        return Ok(Value::Float64(o.extract()?));
    }
    if let Ok(s) = o.cast::<pyo3::types::PyString>() {
        return Ok(Value::Text(s.to_string()));
    }
    if let Ok(b) = o.cast::<PyBytes>() {
        return Ok(Value::Bytes(b.as_bytes().to_vec().into()));
    }
    if let Ok(b) = o.extract::<Vec<u8>>()
        && o.is_instance_of::<pyo3::types::PyByteArray>()
    {
        return Ok(Value::Bytes(b.into()));
    }
    // datetime.datetime's str() has a T-less form MySQL reads.
    Ok(Value::Text(o.str()?.to_string()))
}

fn params(p: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<Value>> {
    match p {
        None => Ok(Vec::new()),
        Some(p) if p.is_none() => Ok(Vec::new()),
        Some(p) => p.try_iter()?.map(|o| param(&o?)).collect(),
    }
}

/// A result: `(columns, rows, affected_rows, last_insert_id, warnings,
/// in_transaction, truncated, commit_ts, ryw_token)`; each column is
/// `(name, wire_type, sql_type, scale, nullable)`.
fn result(py: Python<'_>, r: &ResultSet) -> PyResult<Py<PyTuple>> {
    let cols: Vec<Py<PyAny>> = r
        .columns
        .iter()
        .map(|c| {
            (
                c.name.clone(),
                format!("{:?}", c.wire),
                c.sql_type.clone(),
                c.scale,
                c.nullable,
            )
                .into_pyobject(py)
                .map(|t| t.into_any().unbind())
        })
        .collect::<PyResult<_>>()?;
    let rows: Vec<Py<PyAny>> = r
        .rows
        .iter()
        .map(|row| {
            let vals = row
                .iter()
                .zip(&r.columns)
                .map(|(v, c)| py_value(py, v, c))
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyTuple::new(py, vals)?.into_any().unbind())
        })
        .collect::<PyResult<_>>()?;
    Ok(PyTuple::new(
        py,
        [
            PyList::new(py, cols)?.into_any().unbind(),
            PyList::new(py, rows)?.into_any().unbind(),
            r.affected_rows.into_pyobject(py)?.into_any().unbind(),
            r.last_insert_id.into_pyobject(py)?.into_any().unbind(),
            r.warnings.into_pyobject(py)?.into_any().unbind(),
            pyo3::types::PyBool::new(py, r.in_transaction).to_owned().into_any().unbind(),
            pyo3::types::PyBool::new(py, r.truncated).to_owned().into_any().unbind(),
            r.commit_ts.into_pyobject(py)?.into_any().unbind(),
            PyBytes::new(py, &r.ryw_token).into_any().unbind(),
        ],
    )?
    .unbind())
}

/// A statement of a plain or pooled session, or of a cluster's session.
#[derive(Clone)]
enum Stmt {
    Plain(DStatement),
    Cluster(ClusterStatement),
}

/// A prepared statement.
#[pyclass(module = "sprigdb._native", frozen)]
struct Statement {
    inner: Stmt,
}

#[pymethods]
impl Statement {
    #[getter]
    fn param_count(&self) -> usize {
        match &self.inner {
            Stmt::Plain(s) => s.params.len(),
            Stmt::Cluster(s) => s.params.len(),
        }
    }

    #[getter]
    fn columns(&self) -> Vec<String> {
        match &self.inner {
            Stmt::Plain(s) => s.columns.iter().map(|c| c.name.clone()).collect(),
            Stmt::Cluster(s) => s.columns.iter().map(|c| c.name.clone()).collect(),
        }
    }
}

/// What a session, a pooled session and a cluster's session all are.
enum Holder {
    Plain(DSession),
    Pooled(PooledSession),
    Cluster(ClusterSession),
}

fn other_session() -> sprig_driver::Error {
    sprig_driver::Error::Config("a statement of another kind of session".into())
}

impl Holder {
    fn plain(&self) -> Option<&DSession> {
        match self {
            Holder::Plain(s) => Some(s),
            Holder::Pooled(p) => Some(p),
            Holder::Cluster(_) => None,
        }
    }

    async fn query(&self, sql: &str, p: &[Value]) -> sprig_driver::Result<ResultSet> {
        match (self, self.plain()) {
            (_, Some(s)) if p.is_empty() => s.query(sql).await,
            (_, Some(s)) => s.query_params(sql, p).await,
            (Holder::Cluster(c), _) if p.is_empty() => c.query(sql).await,
            (Holder::Cluster(c), _) => c.query_params(sql, p).await,
            _ => Err(other_session()),
        }
    }

    async fn prepare(&self, sql: &str) -> sprig_driver::Result<Stmt> {
        match (self, self.plain()) {
            (_, Some(s)) => s.prepare(sql).await.map(Stmt::Plain),
            (Holder::Cluster(c), _) => c.prepare(sql).await.map(Stmt::Cluster),
            _ => Err(other_session()),
        }
    }

    async fn execute(&self, st: &Stmt, p: &[Value]) -> sprig_driver::Result<ResultSet> {
        match (self, self.plain(), st) {
            (_, Some(s), Stmt::Plain(st)) => s.execute(st, p).await,
            (Holder::Cluster(c), _, Stmt::Cluster(st)) => c.execute(st, p).await,
            _ => Err(other_session()),
        }
    }

    async fn close_statement(&self, st: &Stmt) -> sprig_driver::Result<()> {
        match (self, self.plain(), st) {
            (_, Some(s), Stmt::Plain(st)) => s.close_statement(st).await,
            (Holder::Cluster(c), _, Stmt::Cluster(st)) => c.close_statement(st).await,
            _ => Err(other_session()),
        }
    }

    fn ryw_token(&self) -> Vec<u8> {
        match (self, self.plain()) {
            (_, Some(s)) => s.ryw_token(),
            (Holder::Cluster(c), _) => c.ryw_token(),
            _ => Vec::new(),
        }
    }

    fn read_after(&self, token: &[u8]) {
        match (self, self.plain()) {
            (_, Some(s)) => s.read_after(token),
            (Holder::Cluster(c), _) => c.read_after(token),
            _ => {}
        }
    }

    fn in_transaction(&self) -> bool {
        match (self, self.plain()) {
            (_, Some(s)) => s.in_transaction(),
            (Holder::Cluster(c), _) => c.in_transaction(),
            _ => false,
        }
    }
}

/// One session (a channel).
#[pyclass(module = "sprigdb._native", frozen)]
struct Session {
    inner: Arc<tokio::sync::Mutex<Option<Holder>>>,
}

macro_rules! with {
    ($py:ident, $self:ident, $s:ident => $body:expr) => {{
        let inner = Arc::clone(&$self.inner);
        block($py, async move {
            let g = inner.lock().await;
            let $s = g.as_ref().ok_or_else(|| sprig_driver::Error::Closed(None))?;
            $body
        })
    }};
}

#[pymethods]
impl Session {
    /// Runs `sql`, with `params` bound to its `?` when given.
    #[pyo3(signature = (sql, params=None))]
    fn query(&self, py: Python<'_>, sql: String, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyTuple>> {
        let p = self::params(params)?;
        let r = with!(py, self, s => s.query(&sql, &p).await);
        result(py, &r.map_err(err)?)
    }

    fn prepare(&self, py: Python<'_>, sql: String) -> PyResult<Statement> {
        let r = with!(py, self, s => s.prepare(&sql).await);
        Ok(Statement { inner: r.map_err(err)? })
    }

    #[pyo3(signature = (stmt, params=None))]
    fn execute(&self, py: Python<'_>, stmt: &Statement, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyTuple>> {
        let p = self::params(params)?;
        let st = stmt.inner.clone();
        let r = with!(py, self, s => s.execute(&st, &p).await);
        result(py, &r.map_err(err)?)
    }

    fn close_statement(&self, py: Python<'_>, stmt: &Statement) -> PyResult<()> {
        let st = stmt.inner.clone();
        with!(py, self, s => s.close_statement(&st).await).map_err(err)
    }

    #[pyo3(signature = (max_rows=0, max_bytes=0))]
    fn set_limits(&self, py: Python<'_>, max_rows: u64, max_bytes: u64) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        block(py, async move {
            let mut g = inner.lock().await;
            match g.as_mut() {
                Some(Holder::Plain(s)) => {
                    s.set_limits(sprig_driver::Limits {
                        max_rows,
                        max_bytes,
                        deadline: None,
                    });
                    Ok(())
                }
                Some(Holder::Cluster(c)) => {
                    c.set_limits(sprig_driver::Limits {
                        max_rows,
                        max_bytes,
                        deadline: None,
                    });
                    Ok(())
                }
                Some(Holder::Pooled(_)) => Err(sprig_driver::Error::Config(
                    "a pooled session keeps the pool's limits".into(),
                )),
                None => Err(sprig_driver::Error::Closed(None)),
            }
        })
        .map_err(err)
    }

    fn ryw_token<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let t = with!(py, self, s => Ok::<_, sprig_driver::Error>(s.ryw_token())).map_err(err)?;
        Ok(PyBytes::new(py, &t))
    }

    fn read_after(&self, py: Python<'_>, token: Vec<u8>) -> PyResult<()> {
        with!(py, self, s => { s.read_after(&token); Ok::<_, sprig_driver::Error>(()) }).map_err(err)
    }

    fn in_transaction(&self, py: Python<'_>) -> PyResult<bool> {
        with!(py, self, s => Ok::<_, sprig_driver::Error>(s.in_transaction())).map_err(err)
    }

    /// The node a cluster's session runs on now (None for other sessions,
    /// and between a failure and the next call).
    fn node(&self, py: Python<'_>) -> PyResult<Option<String>> {
        with!(py, self, s => Ok::<_, sprig_driver::Error>(match s {
            Holder::Cluster(c) => c.node(),
            _ => None,
        }))
        .map_err(err)
    }

    /// Whether a cluster's session lost a transaction with its node: every
    /// statement is refused until BEGIN, START TRANSACTION, ROLLBACK or SET
    /// autocommit.
    fn transaction_lost(&self, py: Python<'_>) -> PyResult<bool> {
        with!(py, self, s => Ok::<_, sprig_driver::Error>(matches!(s, Holder::Cluster(c) if c.transaction_lost()))).map_err(err)
    }

    /// Ends the session; a pooled one goes back to its pool.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        block(py, async move {
            match inner.lock().await.take() {
                Some(Holder::Plain(s)) => s.close().await,
                Some(Holder::Pooled(p)) => {
                    drop(p);
                    Ok(())
                }
                Some(Holder::Cluster(c)) => c.close().await,
                None => Ok(()),
            }
        })
        .map_err(err)
    }
}

/// Connection settings, from keyword arguments.
#[allow(clippy::too_many_arguments)]
fn config(
    host: &str,
    port: Option<u16>,
    user: Option<String>,
    password: Option<String>,
    token: Option<String>,
    tls: Option<&str>,
    ca_file: Option<String>,
    server_name: Option<String>,
    application: Option<String>,
    compression: Option<Vec<String>>,
    connect_timeout: Option<f64>,
    attributes: Option<Vec<(String, String)>>,
) -> PyResult<Config> {
    let addr = match port {
        Some(p) => format!("{host}:{p}"),
        None => host.to_owned(),
    };
    let login = match (token, password) {
        (Some(t), _) => Login::Token {
            login: user.unwrap_or_default(),
            token: t,
        },
        (None, Some(p)) => Login::Password {
            user: user.unwrap_or_default(),
            password: p,
        },
        (None, None) => return Err(err(sprig_driver::Error::Config("give a password or a token".into()))),
    };
    let mut cfg = Config::new(&addr, login);
    cfg.tls = match tls {
        Some("off") => Tls::Off,
        None | Some("required") => Tls::Required {
            server_name,
            ca_file: ca_file.map(Into::into),
            client_cert: None,
        },
        Some(t) => return Err(err(sprig_driver::Error::Config(format!("tls {t}")))),
    };
    cfg.application = application;
    if let Some(c) = compression {
        cfg.compression = c
            .iter()
            .filter_map(|n| sprig_driver::Compression::from_name(n))
            .collect();
    }
    if let Some(t) = connect_timeout {
        cfg.connect_timeout = Duration::from_secs_f64(t);
    }
    if let Some(mut a) = attributes {
        a.sort();
        cfg.attributes = a;
    }
    Ok(cfg)
}

/// A connection: sessions run side by side over it.
#[pyclass(module = "sprigdb._native", frozen)]
struct Connection {
    inner: Mutex<Option<Arc<sprig_driver::Connection>>>,
}

#[pymethods]
impl Connection {
    #[new]
    #[pyo3(signature = (host, port=None, user=None, password=None, token=None, tls=None, ca_file=None, server_name=None, application=None, compression=None, connect_timeout=None, attributes=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        host: &str,
        port: Option<u16>,
        user: Option<String>,
        password: Option<String>,
        token: Option<String>,
        tls: Option<&str>,
        ca_file: Option<String>,
        server_name: Option<String>,
        application: Option<String>,
        compression: Option<Vec<String>>,
        connect_timeout: Option<f64>,
        attributes: Option<Vec<(String, String)>>,
    ) -> PyResult<Self> {
        let cfg = config(host, port, user, password, token, tls, ca_file, server_name, application, compression, connect_timeout, attributes)?;
        let c = block(py, async move { sprig_driver::Connection::connect(&cfg).await }).map_err(err)?;
        Ok(Self {
            inner: Mutex::new(Some(Arc::new(c))),
        })
    }

    #[pyo3(signature = (database=None))]
    fn session(&self, py: Python<'_>, database: Option<String>) -> PyResult<Session> {
        let c = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(closed)?;
        let s = block(py, async move { c.session(database.as_deref()).await }).map_err(err)?;
        Ok(Session {
            inner: Arc::new(tokio::sync::Mutex::new(Some(Holder::Plain(s)))),
        })
    }

    /// Where the tenant's data is served (the layout request, SE2496):
    /// `{"node": ..., "units": [{"unit", "leader", "voters", "learners"}]}`,
    /// or None from a server that doesn't answer it.
    fn layout(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        let c = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(closed)?;
        let l = block(py, async move { c.layout().await }).map_err(err)?;
        let Some(l) = l else {
            return Ok(None);
        };
        let d = PyDict::new(py);
        d.set_item("node", l.node)?;
        let units = PyList::empty(py);
        for u in l.units {
            let x = PyDict::new(py);
            x.set_item("unit", u.unit)?;
            x.set_item("leader", u.leader)?;
            x.set_item("voters", u.voters)?;
            x.set_item("learners", u.learners)?;
            units.append(x)?;
        }
        d.set_item("units", units)?;
        Ok(Some(d.unbind()))
    }

    fn connection_id(&self) -> PyResult<u64> {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(g.as_ref().ok_or_else(closed)?.server().connection_id)
    }

    fn close(&self, py: Python<'_>) {
        let c = self.inner.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(c) = c {
            match Arc::try_unwrap(c) {
                Ok(c) => block(py, async move { c.close().await }),
                Err(shared) => drop(shared),
            }
        }
    }
}

/// Sessions over a few connections.
#[pyclass(module = "sprigdb._native", frozen)]
struct Pool {
    inner: DPool,
}

#[pymethods]
impl Pool {
    #[new]
    #[pyo3(signature = (host, port=None, user=None, password=None, token=None, tls=None, ca_file=None, server_name=None, application=None, max_connections=None, max_sessions=None, max_idle=None, database=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        host: &str,
        port: Option<u16>,
        user: Option<String>,
        password: Option<String>,
        token: Option<String>,
        tls: Option<&str>,
        ca_file: Option<String>,
        server_name: Option<String>,
        application: Option<String>,
        max_connections: Option<usize>,
        max_sessions: Option<usize>,
        max_idle: Option<usize>,
        database: Option<String>,
    ) -> PyResult<Self> {
        let cfg = config(host, port, user, password, token, tls, ca_file, server_name, application, None, None, None)?;
        let d = PoolConfig::default();
        let pc = PoolConfig {
            max_connections: max_connections.unwrap_or(d.max_connections),
            max_sessions: max_sessions.unwrap_or(d.max_sessions),
            max_idle: max_idle.unwrap_or(d.max_idle),
            database,
        };
        Ok(Self {
            inner: DPool::new(cfg, pc).map_err(err)?,
        })
    }

    fn get(&self, py: Python<'_>) -> PyResult<Session> {
        let pool = self.inner.clone();
        let p = block(py, async move { pool.get().await }).map_err(err)?;
        Ok(Session {
            inner: Arc::new(tokio::sync::Mutex::new(Some(Holder::Pooled(p)))),
        })
    }

    fn close(&self) {
        self.inner.close();
    }
}

/// The smart driver (SE2495): the tenant's data on a few sockets per node,
/// sessions as channels on them, failover inside the driver.
#[pyclass(module = "sprigdb._native", frozen)]
struct Cluster {
    inner: Mutex<Option<DCluster>>,
}

impl Cluster {
    fn get(&self) -> PyResult<DCluster> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(closed)
    }
}

fn cluster_session(s: ClusterSession) -> Session {
    Session {
        inner: Arc::new(tokio::sync::Mutex::new(Some(Holder::Cluster(s)))),
    }
}

fn read_from(name: &str, max_lag_ms: Option<u64>) -> PyResult<ReadFrom> {
    match name {
        "follower" => Ok(ReadFrom::Follower),
        "nearest" => Ok(ReadFrom::Nearest(max_lag_ms.map(Duration::from_millis))),
        other => Err(err(sprig_driver::Error::Config(format!(
            "read_from {other}: follower or nearest"
        )))),
    }
}

#[pymethods]
impl Cluster {
    /// Logs in through the first seed that answers (`host`: one address or
    /// several separated by commas) and reads the tenant's layout.
    #[new]
    #[pyo3(signature = (host, port=None, user=None, password=None, token=None, tls=None, ca_file=None, server_name=None, application=None, compression=None, connect_timeout=None, max_sockets_per_node=None, sessions_per_socket=None, socket_requests_per_s=None, failover_timeout=None, retries=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        host: &str,
        port: Option<u16>,
        user: Option<String>,
        password: Option<String>,
        token: Option<String>,
        tls: Option<&str>,
        ca_file: Option<String>,
        server_name: Option<String>,
        application: Option<String>,
        compression: Option<Vec<String>>,
        connect_timeout: Option<f64>,
        max_sockets_per_node: Option<usize>,
        sessions_per_socket: Option<usize>,
        socket_requests_per_s: Option<u64>,
        failover_timeout: Option<f64>,
        retries: Option<u32>,
    ) -> PyResult<Self> {
        let cfg = config(host, port, user, password, token, tls, ca_file, server_name, application, compression, connect_timeout, None)?;
        let d = ClusterOptions::default();
        let o = ClusterOptions {
            max_sockets_per_node: max_sockets_per_node.map_or(d.max_sockets_per_node, |n| n.max(1)),
            sessions_per_socket: sessions_per_socket.map_or(d.sessions_per_socket, |n| n.max(1)),
            socket_requests_per_s: socket_requests_per_s.unwrap_or(d.socket_requests_per_s),
            failover_timeout: failover_timeout.map_or(d.failover_timeout, Duration::from_secs_f64),
            retries: retries.unwrap_or(d.retries),
        };
        let c = block(py, async move { DCluster::connect(&cfg, o).await }).map_err(err)?;
        Ok(Self {
            inner: Mutex::new(Some(c)),
        })
    }

    /// A session on the node leading the tenant's unit.
    #[pyo3(signature = (database=None))]
    fn session(&self, py: Python<'_>, database: Option<String>) -> PyResult<Session> {
        let c = self.get()?;
        let s = block(py, async move { c.session(database.as_deref()).await }).map_err(err)?;
        Ok(cluster_session(s))
    }

    /// A read-only session on a copy (`follower`: as fresh as the leader;
    /// `nearest`: at most `max_lag_ms` behind).
    #[pyo3(signature = (database=None, read_from="follower", max_lag_ms=None))]
    fn reader(&self, py: Python<'_>, database: Option<String>, read_from: &str, max_lag_ms: Option<u64>) -> PyResult<Session> {
        let from = self::read_from(read_from, max_lag_ms)?;
        let c = self.get()?;
        let s = block(py, async move { c.reader(database.as_deref(), from).await }).map_err(err)?;
        Ok(cluster_session(s))
    }

    /// The layout as the driver knows it now: a dict with `leader`,
    /// `leader_name`, `voters`, `learners`, `placed`, `relayed`.
    fn layout(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let l = self.get()?.layout();
        let d = PyDict::new(py);
        d.set_item("leader", l.leader)?;
        d.set_item("leader_name", l.leader_name)?;
        d.set_item("voters", l.voters)?;
        d.set_item("learners", l.learners)?;
        d.set_item("placed", l.placed)?;
        d.set_item("relayed", l.relayed)?;
        Ok(d.unbind())
    }

    /// The open sockets: `(addr, read_from or None, sessions)` each.
    fn sockets(&self) -> PyResult<Vec<(String, Option<&'static str>, usize)>> {
        Ok(self
            .get()?
            .sockets()
            .into_iter()
            .map(|s| {
                let r = s.read_from.map(|r| match r {
                    ReadFrom::Follower => "follower",
                    ReadFrom::Nearest(_) => "nearest",
                });
                (s.addr, r, s.sessions)
            })
            .collect())
    }

    /// Reads the layout again (the driver does so by itself after failures).
    fn refresh_layout(&self, py: Python<'_>) -> PyResult<()> {
        let c = self.get()?;
        block(py, async move { c.refresh_layout().await }).map_err(err)
    }

    /// No new sessions; the sockets close when the sessions open now end.
    fn close(&self) {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner).take();
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Connection>()?;
    m.add_class::<Cluster>()?;
    m.add_class::<Session>()?;
    m.add_class::<Statement>()?;
    m.add_class::<Pool>()?;
    m.add("DRIVER_VERSION", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
