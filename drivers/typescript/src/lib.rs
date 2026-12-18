//! Node.js bindings of the Rust driver (`sprig-driver`) for SprigDB's
//! native protocol. `driver.js` wraps them in a promise API like
//! `mysql2`'s; this layer moves results as arrays. `NativeCluster` is the
//! smart driver (seed addresses, the tenant's layout, sessions as channels
//! on a few sockets per node, failover inside the driver).

#![deny(clippy::all)]

use std::collections::HashMap;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use napi::bindgen_prelude::{BigInt, Buffer, Either5, FromNapiValue, Null, ToNapiValue};
use napi::{Error, Result, Status, sys};
use napi_derive::napi;
use sprig_driver::{
    Cluster as DCluster, ClusterOptions as DClusterOptions, ClusterSession, ClusterStatement,
    Column as DColumn, Config, Login, Pool as DPool, PoolConfig, PooledSession, ReadFrom,
    ResultSet, Session as DSession, Statement as DStatement, Tls, Value,
};

fn json_str(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    o.push('"');
    for ch in s.chars() {
        match ch {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            c if u32::from(c) < 0x20 => o.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => o.push(c),
        }
    }
    o.push('"');
    o
}

/// The error JavaScript gets: its message is `SPRIG` and a JSON object
/// (`code`, `sqlstate`, `message`, `retryable`, `retry_after_ms`,
/// `leader`, `kind`), which `driver.js` turns into a `SprigError`.
fn err(e: sprig_driver::Error) -> Error {
    let retryable = e.is_retryable();
    let body = match &e {
        sprig_driver::Error::Server(s)
        | sprig_driver::Error::SessionEnded(s)
        | sprig_driver::Error::Closed(Some(s)) => format!(
            "{{\"code\":{},\"sqlstate\":{},\"message\":{},\"retryable\":{},\"retry_after_ms\":{},\"leader\":{},\"kind\":{}}}",
            s.code,
            json_str(&s.sqlstate),
            json_str(&s.message),
            s.retryable,
            s.retry_after_ms,
            json_str(&s.leader),
            json_str(match &e {
                sprig_driver::Error::Server(_) => "server",
                sprig_driver::Error::SessionEnded(_) => "session_ended",
                _ => "closed",
            })
        ),
        other => format!(
            "{{\"code\":0,\"message\":{},\"retryable\":{retryable},\"kind\":\"driver\"}}",
            json_str(&other.to_string())
        ),
    };
    Error::new(Status::GenericFailure, format!("SPRIG{body}"))
}

/// How to connect.
#[napi(object)]
#[derive(Clone)]
pub struct ConnectOptions {
    /// `host` or `host:port` (port 54726 by default).
    pub host: String,
    pub port: Option<u32>,
    /// `tenant.user`, for a password login.
    pub user: Option<String>,
    pub password: Option<String>,
    /// An API key or token (`BEARER`), with the tenant in `user` when the
    /// token doesn't name it.
    pub token: Option<String>,
    /// `required` (the default) or `off`.
    pub tls: Option<String>,
    /// More CAs to trust (a PEM file), and the name the certificate carries.
    pub ca_file: Option<String>,
    pub server_name: Option<String>,
    /// The application's name, in the session's connection attributes.
    pub application: Option<String>,
    /// Body codecs to offer: `lz4`, `zstd`; `[]` for none.
    pub compression: Option<Vec<String>>,
    pub connect_timeout_ms: Option<u32>,
    /// More connection attributes for `Hello` (`sprig_redirect`,
    /// `sprig_read_from`, ...).
    pub attributes: Option<HashMap<String, String>>,
}

fn config(o: &ConnectOptions) -> Result<Config> {
    let addr = match o.port {
        Some(p) => format!("{}:{p}", o.host),
        None => o.host.clone(),
    };
    let login = match (&o.token, &o.password) {
        (Some(t), _) => Login::Token {
            login: o.user.clone().unwrap_or_default(),
            token: t.clone(),
        },
        (None, Some(p)) => Login::Password {
            user: o.user.clone().unwrap_or_default(),
            password: p.clone(),
        },
        (None, None) => {
            return Err(Error::new(
                Status::InvalidArg,
                "give a password or a token",
            ));
        }
    };
    let mut cfg = Config::new(&addr, login);
    cfg.tls = match o.tls.as_deref() {
        Some("off") => Tls::Off,
        None | Some("required") => Tls::Required {
            server_name: o.server_name.clone(),
            ca_file: o.ca_file.clone().map(Into::into),
            client_cert: None,
        },
        Some(t) => return Err(Error::new(Status::InvalidArg, format!("tls {t}"))),
    };
    cfg.application.clone_from(&o.application);
    if let Some(c) = &o.compression {
        cfg.compression = c
            .iter()
            .filter_map(|n| sprig_driver::Compression::from_name(n))
            .collect();
    }
    if let Some(ms) = o.connect_timeout_ms {
        cfg.connect_timeout = Duration::from_millis(u64::from(ms));
    }
    if let Some(a) = &o.attributes {
        let mut a: Vec<(String, String)> = a.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        a.sort();
        cfg.attributes = a;
    }
    Ok(cfg)
}

/// A result column.
#[napi(object)]
pub struct Column {
    pub name: String,
    pub original_name: String,
    pub table: String,
    pub database: String,
    /// The SQL type: `bigint`, `varchar`, `decimal`, ...
    pub sql_type: String,
    /// The wire type: `Int64`, `String`, `Decimal`, `DateTime`, ...
    pub wire_type: String,
    pub scale: u32,
    pub nullable: bool,
    pub primary_key: bool,
    pub auto_increment: bool,
}

fn column(c: &DColumn) -> Column {
    Column {
        name: c.name.clone(),
        original_name: c.original_name.clone(),
        table: c.table.clone(),
        database: c.database.clone(),
        sql_type: c.sql_type.clone(),
        wire_type: format!("{:?}", c.wire),
        scale: c.scale,
        nullable: c.nullable,
        primary_key: c.primary_key,
        auto_increment: c.auto_increment,
    }
}

/// One value, as JavaScript gets it.
pub enum Cell {
    Null,
    Number(f64),
    Big(i128),
    Text(String),
    Bytes(Vec<u8>),
    Vector(Vec<f64>),
}

impl ToNapiValue for Cell {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> Result<sys::napi_value> {
        // SAFETY: each arm hands `env` to napi's own conversion.
        unsafe {
            match val {
                Cell::Null => Null::to_napi_value(env, Null),
                Cell::Number(n) => f64::to_napi_value(env, n),
                Cell::Big(i) => {
                    let b = if i < 0 {
                        BigInt {
                            sign_bit: true,
                            words: vec![u64::try_from(-i).unwrap_or(u64::MAX)],
                        }
                    } else {
                        BigInt {
                            sign_bit: false,
                            words: vec![u64::try_from(i).unwrap_or(u64::MAX)],
                        }
                    };
                    BigInt::to_napi_value(env, b)
                }
                Cell::Text(s) => String::to_napi_value(env, s),
                Cell::Bytes(b) => Buffer::to_napi_value(env, b.into()),
                Cell::Vector(v) => Vec::<f64>::to_napi_value(env, v),
            }
        }
    }
}

const SAFE: i128 = (1 << 53) - 1;

fn frac(micros: u32, scale: u32) -> String {
    if scale == 0 {
        return String::new();
    }
    let s = format!("{micros:06}");
    format!(".{}", &s[..usize::try_from(scale.min(6)).unwrap_or(6)])
}

fn cell(v: &Value, c: &DColumn) -> Cell {
    let date = |d: &sprig_driver::Date| format!("{:04}-{:02}-{:02}", d.year, d.month, d.day);
    match v {
        Value::Null => Cell::Null,
        Value::Int(i) if i128::from(*i).abs() <= SAFE => Cell::Number(*i as f64),
        Value::Int(i) => Cell::Big(i128::from(*i)),
        Value::UInt(u) if i128::from(*u) <= SAFE => Cell::Number(*u as f64),
        Value::UInt(u) => Cell::Big(i128::from(*u)),
        Value::Float32(f) => Cell::Number(f64::from(*f)),
        Value::Float64(f) => Cell::Number(*f),
        Value::Year(y) => Cell::Number(f64::from(*y)),
        Value::Decimal(d) => Cell::Text(d.to_text(u8::try_from(c.scale).unwrap_or(0))),
        Value::Date(d) => Cell::Text(date(d)),
        Value::DateTime(t) => Cell::Text(format!(
            "{} {:02}:{:02}:{:02}{}",
            date(&t.date),
            t.hour,
            t.minute,
            t.second,
            frac(t.micros, c.scale)
        )),
        Value::Time(t) => Cell::Text(format!(
            "{}{:02}:{:02}:{:02}{}",
            if t.negative { "-" } else { "" },
            u64::from(t.days) * 24 + u64::from(t.hour),
            t.minute,
            t.second,
            frac(t.micros, c.scale)
        )),
        Value::Text(s) => Cell::Text(s.clone()),
        Value::Bytes(b) => Cell::Bytes(b.to_vec()),
        Value::Vector(v) => Cell::Vector(v.iter().map(|f| f64::from(*f)).collect()),
    }
}

/// A statement's result: rows as arrays, in column order.
#[napi(object, object_from_js = false)]
pub struct RawResult {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Cell>>,
    pub affected_rows: i64,
    pub last_insert_id: i64,
    pub warnings: u32,
    pub in_transaction: bool,
    pub truncated: bool,
    /// The commit's timestamp, `0n` when nothing committed.
    pub commit_ts: BigInt,
    /// The session's read-your-writes token after the statement.
    pub ryw_token: Buffer,
}

fn raw(r: ResultSet) -> RawResult {
    let rows = r
        .rows
        .iter()
        .map(|row| row.iter().zip(&r.columns).map(|(v, c)| cell(v, c)).collect())
        .collect();
    RawResult {
        columns: r.columns.iter().map(column).collect(),
        rows,
        affected_rows: i64::try_from(r.affected_rows).unwrap_or(i64::MAX),
        last_insert_id: i64::try_from(r.last_insert_id).unwrap_or(i64::MAX),
        warnings: r.warnings,
        in_transaction: r.in_transaction,
        truncated: r.truncated,
        commit_ts: BigInt::from(r.commit_ts),
        ryw_token: r.ryw_token.into(),
    }
}

/// A parameter from JavaScript: a number, a bigint, a string, a Buffer, a
/// boolean, or null/undefined.
pub type Param = Option<Either5<f64, BigInt, String, Buffer, bool>>;

fn param(p: Param) -> Value {
    match p {
        None => Value::Null,
        Some(Either5::A(n)) if n.fract() == 0.0 && n.abs() <= SAFE as f64 => Value::Int(n as i64),
        Some(Either5::A(n)) => Value::Float64(n),
        Some(Either5::B(b)) => {
            let (v, lossless) = b.get_i128();
            if !lossless {
                Value::Text(format!("{v}"))
            } else if let Ok(i) = i64::try_from(v) {
                Value::Int(i)
            } else if let Ok(u) = u64::try_from(v) {
                Value::UInt(u)
            } else {
                Value::Text(v.to_string())
            }
        }
        Some(Either5::C(s)) => Value::Text(s),
        Some(Either5::D(b)) => Value::Bytes(b.to_vec().into()),
        Some(Either5::E(t)) => Value::Int(i64::from(t)),
    }
}

/// A statement of a plain or pooled session, or of a cluster's session.
#[derive(Clone)]
enum Stmt {
    Plain(DStatement),
    Cluster(ClusterStatement),
}

/// A prepared statement.
#[napi]
pub struct PreparedStatement {
    inner: Stmt,
}

#[napi]
impl PreparedStatement {
    /// Its parameters' count.
    #[napi(getter)]
    pub fn param_count(&self) -> u32 {
        let n = match &self.inner {
            Stmt::Plain(s) => s.params.len(),
            Stmt::Cluster(s) => s.params.len(),
        };
        u32::try_from(n).unwrap_or(u32::MAX)
    }

    /// Its result's columns.
    #[napi(getter)]
    pub fn columns(&self) -> Vec<Column> {
        match &self.inner {
            Stmt::Plain(s) => s.columns.iter().map(column).collect(),
            Stmt::Cluster(s) => s.columns.iter().map(column).collect(),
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

/// A session: its own database, variables, transaction and prepared
/// statements. Statements run in order.
#[napi]
pub struct NativeSession {
    inner: Arc<tokio::sync::Mutex<Option<Holder>>>,
}

fn closed() -> Error {
    err(sprig_driver::Error::Closed(None))
}

macro_rules! with {
    ($self:ident, $s:ident => $body:expr) => {{
        let g = $self.inner.lock().await;
        let $s = g.as_ref().ok_or_else(closed)?;
        $body
    }};
}

#[napi]
impl NativeSession {
    /// Runs `sql`, with `params` bound to its `?` markers when given.
    #[napi]
    pub async fn query(&self, sql: String, params: Option<Vec<Param>>) -> Result<RawResult> {
        let p: Vec<Value> = params.unwrap_or_default().into_iter().map(param).collect();
        with!(self, s => s.query(&sql, &p).await.map(raw).map_err(err))
    }

    /// Prepares `sql`.
    #[napi]
    pub async fn prepare(&self, sql: String) -> Result<PreparedStatement> {
        with!(self, s => s.prepare(&sql).await.map(|inner| PreparedStatement { inner }).map_err(err))
    }

    /// Runs `stmt` with `params`.
    #[napi]
    pub async fn execute(&self, stmt: &PreparedStatement, params: Vec<Param>) -> Result<RawResult> {
        let st = stmt.inner.clone();
        let p: Vec<Value> = params.into_iter().map(param).collect();
        with!(self, s => s.execute(&st, &p).await.map(raw).map_err(err))
    }

    /// Drops `stmt`.
    #[napi]
    pub async fn close_statement(&self, stmt: &PreparedStatement) -> Result<()> {
        let st = stmt.inner.clone();
        with!(self, s => s.close_statement(&st).await.map_err(err))
    }

    /// Row and byte caps for later statements (0: the server's default).
    #[napi]
    pub async fn set_limits(&self, max_rows: Option<i64>, max_bytes: Option<i64>) -> Result<()> {
        let mut g = self.inner.lock().await;
        let limits = sprig_driver::Limits {
            max_rows: max_rows.map_or(0, |n| u64::try_from(n).unwrap_or(0)),
            max_bytes: max_bytes.map_or(0, |n| u64::try_from(n).unwrap_or(0)),
            deadline: None,
        };
        match g.as_mut().ok_or_else(closed)? {
            Holder::Plain(s) => s.set_limits(limits),
            Holder::Cluster(c) => c.set_limits(limits),
            Holder::Pooled(_) => {
                return Err(Error::new(
                    Status::InvalidArg,
                    "a pooled session keeps the pool's limits",
                ));
            }
        }
        Ok(())
    }

    /// The session's read-your-writes token.
    #[napi]
    pub async fn ryw_token(&self) -> Result<Buffer> {
        with!(self, s => Ok(s.ryw_token().into()))
    }

    /// Makes later reads see at least the writes `token` names.
    #[napi]
    pub async fn read_after(&self, token: Buffer) -> Result<()> {
        with!(self, s => { s.read_after(&token); Ok(()) })
    }

    /// Whether the session is inside a transaction.
    #[napi]
    pub async fn in_transaction(&self) -> Result<bool> {
        with!(self, s => Ok(s.in_transaction()))
    }

    /// The node a cluster's session runs on now (`null` for other
    /// sessions, and between a failure and the next call).
    #[napi]
    pub async fn node(&self) -> Result<Option<String>> {
        with!(self, s => Ok(match s {
            Holder::Cluster(c) => c.node(),
            _ => None,
        }))
    }

    /// Whether a cluster's session lost a transaction with its node: every
    /// statement is refused until `BEGIN`, `START TRANSACTION`, `ROLLBACK`
    /// or `SET autocommit`.
    #[napi]
    pub async fn transaction_lost(&self) -> Result<bool> {
        with!(self, s => Ok(matches!(s, Holder::Cluster(c) if c.transaction_lost())))
    }

    /// Ends the session (a pooled one goes back to its pool).
    #[napi]
    pub async fn close(&self) -> Result<()> {
        let h = self.inner.lock().await.take();
        match h {
            Some(Holder::Plain(s)) => s.close().await.map_err(err),
            Some(Holder::Pooled(p)) => {
                drop(p);
                Ok(())
            }
            Some(Holder::Cluster(c)) => c.close().await.map_err(err),
            None => Ok(()),
        }
    }
}

/// One unit of a tenant's layout (SE2496).
#[napi(object)]
pub struct UnitLayout {
    pub unit: i64,
    /// The node leading it (`host:port` of its native listener); empty
    /// during an election.
    pub leader: String,
    pub voters: Vec<String>,
    pub learners: Vec<String>,
}

/// Where the tenant's data is served, as the answering node knows it.
#[napi(object)]
pub struct Layout {
    /// The answering node.
    pub node: String,
    /// The tenant's unit first; empty: any node serves the tenant.
    pub units: Vec<UnitLayout>,
}

fn layout(l: sprig_driver::Layout) -> Layout {
    Layout {
        node: l.node,
        units: l
            .units
            .into_iter()
            .map(|u| UnitLayout {
                unit: i64::try_from(u.unit).unwrap_or(i64::MAX),
                leader: u.leader,
                voters: u.voters,
                learners: u.learners,
            })
            .collect(),
    }
}

/// A connection: sessions run side by side over it.
#[napi]
pub struct NativeConnection {
    inner: Arc<tokio::sync::Mutex<Option<sprig_driver::Connection>>>,
}

#[napi]
impl NativeConnection {
    /// Connects and logs in.
    #[napi(factory)]
    pub async fn connect(options: ConnectOptions) -> Result<NativeConnection> {
        let cfg = config(&options)?;
        let c = sprig_driver::Connection::connect(&cfg).await.map_err(err)?;
        Ok(NativeConnection {
            inner: Arc::new(tokio::sync::Mutex::new(Some(c))),
        })
    }

    /// Opens a session, in `database` when given.
    #[napi]
    pub async fn session(&self, database: Option<String>) -> Result<NativeSession> {
        let g = self.inner.lock().await;
        let c = g.as_ref().ok_or_else(closed)?;
        let s = c.session(database.as_deref()).await.map_err(err)?;
        Ok(NativeSession {
            inner: Arc::new(tokio::sync::Mutex::new(Some(Holder::Plain(s)))),
        })
    }

    /// Where the tenant's data is served (the layout request, SE2496);
    /// `null` from a server that doesn't answer it.
    #[napi]
    pub async fn layout(&self) -> Result<Option<Layout>> {
        let g = self.inner.lock().await;
        let c = g.as_ref().ok_or_else(closed)?;
        Ok(c.layout().await.map_err(err)?.map(layout))
    }

    /// The server's connection id.
    #[napi]
    pub async fn connection_id(&self) -> Result<BigInt> {
        let g = self.inner.lock().await;
        Ok(BigInt::from(g.as_ref().ok_or_else(closed)?.server().connection_id))
    }

    /// Says goodbye and closes.
    #[napi]
    pub async fn close(&self) -> Result<()> {
        if let Some(c) = self.inner.lock().await.take() {
            c.close().await;
        }
        Ok(())
    }
}

/// Pool sizes.
#[napi(object)]
pub struct PoolOptions {
    pub max_connections: Option<u32>,
    pub max_sessions: Option<u32>,
    pub max_idle: Option<u32>,
    pub database: Option<String>,
}

/// Sessions over a few connections.
#[napi]
pub struct NativePool {
    inner: DPool,
}

#[napi]
impl NativePool {
    #[napi(constructor)]
    pub fn new(options: ConnectOptions, pool: Option<PoolOptions>) -> Result<Self> {
        let cfg = config(&options)?;
        let d = PoolConfig::default();
        let pc = match pool {
            Some(p) => PoolConfig {
                max_connections: p.max_connections.map_or(d.max_connections, |n| n as usize),
                max_sessions: p.max_sessions.map_or(d.max_sessions, |n| n as usize),
                max_idle: p.max_idle.map_or(d.max_idle, |n| n as usize),
                database: p.database,
            },
            None => d,
        };
        Ok(Self {
            inner: DPool::new(cfg, pc).map_err(err)?,
        })
    }

    /// A session from the pool; `close()` gives it back.
    #[napi]
    pub async fn get(&self) -> Result<NativeSession> {
        let p = self.inner.get().await.map_err(err)?;
        Ok(NativeSession {
            inner: Arc::new(tokio::sync::Mutex::new(Some(Holder::Pooled(p)))),
        })
    }

    /// Closes the pool.
    #[napi]
    pub fn close(&self) {
        self.inner.close();
    }
}

/// How a cluster uses its sockets (the Rust driver's defaults when unset).
#[napi(object)]
pub struct ClusterOptions {
    /// Sockets to one node, at most, per kind (4).
    pub max_sockets_per_node: Option<u32>,
    /// Sessions a socket takes before the next opens another (16).
    pub sessions_per_socket: Option<u32>,
    /// A socket past this many requests a second is busy (100,000).
    pub socket_requests_per_s: Option<u32>,
    /// How long finding the leader again may take after a failure (10 s).
    pub failover_timeout_ms: Option<u32>,
    /// Runs of a request answered `retryable` outside a transaction (3).
    pub retries: Option<u32>,
}

/// The tenant's layout as a cluster last read it.
#[napi(object)]
pub struct ClusterLayout {
    /// The address sessions open on: the node leading the tenant's unit.
    pub leader: String,
    /// The server's name for that node.
    pub leader_name: String,
    pub voters: Vec<String>,
    pub learners: Vec<String>,
    /// `false`: any node serves the tenant; sessions stay where they logged in.
    pub placed: bool,
    /// The leader is reached through a seed that relays.
    pub relayed: bool,
}

/// One socket a cluster holds.
#[napi(object)]
pub struct SocketStatus {
    pub addr: String,
    /// `follower` or `nearest` for reader sessions' sockets, else `null`.
    pub read_from: Option<String>,
    pub sessions: u32,
}

fn read_from(name: &str, max_lag_ms: Option<u32>) -> Result<ReadFrom> {
    match name {
        "follower" => Ok(ReadFrom::Follower),
        "nearest" => Ok(ReadFrom::Nearest(
            max_lag_ms.map(|ms| Duration::from_millis(u64::from(ms))),
        )),
        other => Err(Error::new(
            Status::InvalidArg,
            format!("readFrom {other}: follower or nearest"),
        )),
    }
}

/// The smart driver (SE2495): the tenant's data on a few sockets per node,
/// sessions as channels on them, failover inside the driver.
#[napi]
pub struct NativeCluster {
    inner: std::sync::Mutex<Option<DCluster>>,
}

impl NativeCluster {
    fn get(&self) -> Result<DCluster> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(closed)
    }
}

fn session_of(c: ClusterSession) -> NativeSession {
    NativeSession {
        inner: Arc::new(tokio::sync::Mutex::new(Some(Holder::Cluster(c)))),
    }
}

#[napi]
impl NativeCluster {
    /// Logs in through the first seed that answers (`host`: one address or
    /// several separated by commas) and reads the tenant's layout.
    #[napi(factory)]
    pub async fn connect(
        options: ConnectOptions,
        cluster: Option<ClusterOptions>,
    ) -> Result<NativeCluster> {
        let cfg = config(&options)?;
        let d = DClusterOptions::default();
        let o = match cluster {
            Some(c) => DClusterOptions {
                max_sockets_per_node: c
                    .max_sockets_per_node
                    .map_or(d.max_sockets_per_node, |n| n.max(1) as usize),
                sessions_per_socket: c
                    .sessions_per_socket
                    .map_or(d.sessions_per_socket, |n| n.max(1) as usize),
                socket_requests_per_s: c
                    .socket_requests_per_s
                    .map_or(d.socket_requests_per_s, u64::from),
                failover_timeout: c.failover_timeout_ms.map_or(d.failover_timeout, |ms| {
                    Duration::from_millis(u64::from(ms))
                }),
                retries: c.retries.unwrap_or(d.retries),
            },
            None => d,
        };
        let c = DCluster::connect(&cfg, o).await.map_err(err)?;
        Ok(NativeCluster {
            inner: std::sync::Mutex::new(Some(c)),
        })
    }

    /// A session on the node leading the tenant's unit.
    #[napi]
    pub async fn session(&self, database: Option<String>) -> Result<NativeSession> {
        let c = self.get()?;
        let s = c.session(database.as_deref()).await.map_err(err)?;
        Ok(session_of(s))
    }

    /// A read-only session on a copy (`follower`: as fresh as the leader;
    /// `nearest`: at most `maxLagMs` behind).
    #[napi]
    pub async fn reader(
        &self,
        database: Option<String>,
        read_from_name: String,
        max_lag_ms: Option<u32>,
    ) -> Result<NativeSession> {
        let from = read_from(&read_from_name, max_lag_ms)?;
        let c = self.get()?;
        let s = c.reader(database.as_deref(), from).await.map_err(err)?;
        Ok(session_of(s))
    }

    /// The layout as the driver knows it now.
    #[napi]
    pub fn layout(&self) -> Result<ClusterLayout> {
        let l = self.get()?.layout();
        Ok(ClusterLayout {
            leader: l.leader,
            leader_name: l.leader_name,
            voters: l.voters,
            learners: l.learners,
            placed: l.placed,
            relayed: l.relayed,
        })
    }

    /// The open sockets.
    #[napi]
    pub fn sockets(&self) -> Result<Vec<SocketStatus>> {
        Ok(self
            .get()?
            .sockets()
            .into_iter()
            .map(|s| SocketStatus {
                addr: s.addr,
                read_from: s.read_from.map(|r| {
                    match r {
                        ReadFrom::Follower => "follower",
                        ReadFrom::Nearest(_) => "nearest",
                    }
                    .to_owned()
                }),
                sessions: u32::try_from(s.sessions).unwrap_or(u32::MAX),
            })
            .collect())
    }

    /// Reads the layout again (the driver does so by itself after failures).
    #[napi]
    pub async fn refresh_layout(&self) -> Result<()> {
        self.get()?.refresh_layout().await.map_err(err)
    }

    /// No new sessions; the sockets close when the sessions open now end.
    #[napi]
    pub fn close(&self) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }
}

// `FromNapiValue` is needed for `Param`'s parts.
#[allow(dead_code)]
fn _assert_from<T: FromNapiValue>() {}
