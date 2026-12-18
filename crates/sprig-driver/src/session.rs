//! Sessions: one channel of a connection, with its own current database,
//! variables, transaction and prepared statements.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_proto_native::frame::{Frame, Kind};
use sprig_proto_native::messages::{
    CloseChannel, ColumnType, Credit, Done, OpenChannel, ReadOptions, Request, ResultHeader,
    SqlRequest, request, sql_request,
};
use sprig_proto_native::rows::{RowEncoder, Value, WireType, decode_batch};
use tokio::sync::mpsc;

use crate::connection::Shared;
use crate::error::{Error, Result, ServerError};

/// A result column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// The name as the statement wrote it (alias or column name).
    pub name: String,
    /// The column's own name, empty for an expression.
    pub original_name: String,
    /// Its table, empty for an expression.
    pub table: String,
    /// Its database, empty for an expression.
    pub database: String,
    /// The SQL type's name (`bigint`, `varchar`, `decimal`).
    pub sql_type: String,
    /// The type its values travel as.
    pub wire: WireType,
    /// DECIMAL scale, or fractional-second digits.
    pub scale: u32,
    /// The collation of a string column.
    pub collation: String,
    /// Whether it may be NULL.
    pub nullable: bool,
    /// Part of the primary key.
    pub primary_key: bool,
    /// `AUTO_INCREMENT`.
    pub auto_increment: bool,
}

impl TryFrom<sprig_proto_native::messages::Column> for Column {
    type Error = Error;

    fn try_from(c: sprig_proto_native::messages::Column) -> Result<Self> {
        let wire = ColumnType::try_from(c.r#type)
            .map_err(|_| Error::Protocol(format!("unknown column type {}", c.r#type)))?
            .wire()?;
        Ok(Self {
            name: c.name,
            original_name: c.original_name,
            table: c.table,
            database: c.database,
            sql_type: c.sql_type,
            wire,
            scale: c.scale,
            collation: c.collation,
            nullable: c.nullable,
            primary_key: c.primary_key,
            auto_increment: c.auto_increment,
        })
    }
}

/// One statement's result: rows, or what it changed.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResultSet {
    /// The columns; empty for a statement without rows.
    pub columns: Vec<Column>,
    /// The rows.
    pub rows: Vec<Vec<Value>>,
    /// Rows changed.
    pub affected_rows: u64,
    /// The last `AUTO_INCREMENT` value generated.
    pub last_insert_id: u64,
    /// Warnings (`SHOW WARNINGS` lists them).
    pub warnings: u32,
    /// The session is inside a transaction after the statement.
    pub in_transaction: bool,
    /// The result reached the session's row or byte cap: the rest was
    /// left out and the statement stopped.
    pub truncated: bool,
    /// The statement was cancelled.
    pub cancelled: bool,
    /// The commit timestamp of a statement that committed; 0 otherwise.
    pub commit_ts: u64,
    /// The session's read-your-writes token after the statement (empty
    /// when it has none): pass it to [`Session::read_after`] on another
    /// session or connection to read these writes there.
    pub ryw_token: Vec<u8>,
}

impl ResultSet {
    fn finish(&mut self, d: &Done) {
        self.affected_rows = d.affected_rows;
        self.last_insert_id = d.last_insert_id;
        self.warnings = d.warnings;
        self.in_transaction = d.in_transaction;
        self.truncated = d.truncated;
        self.cancelled = d.cancelled;
        self.commit_ts = d.commit_ts;
        self.ryw_token.clone_from(&d.ryw_token);
    }

    /// The position of the column named `name` (the name as the statement
    /// wrote it).
    #[must_use]
    pub fn column(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }
}

/// A prepared statement of one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    /// The server's id for it.
    pub id: u32,
    /// Its result's columns.
    pub columns: Vec<Column>,
    /// Its parameters (`?`), in order.
    pub params: Vec<Column>,
}

/// Limits for each request of a session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Limits {
    /// Rows at most (0: the server's default).
    pub max_rows: u64,
    /// Bytes at most (0: the server's default).
    pub max_bytes: u64,
    /// How long a request may run (3024 after it).
    pub deadline: Option<Duration>,
}

/// A session on a connection: SDSQL statements run in order, one result
/// each. Sessions of one connection run side by side; a session's requests
/// may be pipelined from several tasks.
pub struct Session {
    shared: Arc<Shared>,
    channel: u16,
    limits: Mutex<Limits>,
    running: Arc<Mutex<HashSet<u32>>>,
    closed: bool,
    /// The newest read-your-writes token the server sent, and one to send
    /// with the next request.
    tokens: Mutex<Tokens>,
    /// The session was inside a transaction after its last answer.
    in_txn: AtomicBool,
}

#[derive(Debug, Default)]
struct Tokens {
    last: Vec<u8>,
    next: Option<Vec<u8>>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("channel", &self.channel)
            .finish_non_exhaustive()
    }
}

/// Removes a request from the session's running set when it ends.
struct Running(Arc<Mutex<HashSet<u32>>>, u32);

impl Drop for Running {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.1);
    }
}

/// The parameter types the server reads `values` as, for an unprepared
/// statement.
fn infer_types(values: &[Value]) -> Vec<WireType> {
    values
        .iter()
        .map(|v| match v {
            Value::Int(_) => WireType::Int64,
            Value::UInt(_) => WireType::UInt64,
            Value::Float32(_) => WireType::Float32,
            Value::Float64(_) => WireType::Float64,
            Value::Decimal(_) => WireType::Decimal,
            Value::Date(_) => WireType::Date,
            Value::Time(_) => WireType::Time,
            Value::DateTime(_) => WireType::DateTime,
            Value::Year(_) => WireType::Year,
            Value::Bytes(_) => WireType::Bytes,
            Value::Vector(_) => WireType::Vector,
            Value::Null | Value::Text(_) => WireType::String,
        })
        .collect()
}

impl Session {
    pub(crate) async fn open(shared: Arc<Shared>, database: Option<&str>) -> Result<Self> {
        let channel = shared.take_channel()?;
        let open = Request {
            body: Some(request::Body::OpenChannel(OpenChannel {
                channel: u32::from(channel),
                database: database.unwrap_or_default().to_owned(),
                ..OpenChannel::default()
            })),
            ..Request::default()
        };
        // Until the open's answer is read, a caller that stops waiting (the
        // future dropped) leaves the server opening the channel: the guard
        // then closes it behind the open and frees the number (review18 #1).
        let mut guard = OpenGuard {
            shared: &shared,
            channel,
            sent: false,
        };
        let answer = async {
            let (_, mut rx) = shared.request(0, Kind::Request, &open)?;
            guard.sent = true;
            let f = rx.recv().await.ok_or_else(|| shared.why_gone(0))?;
            match f.kind {
                Kind::Done => Ok(()),
                Kind::Error => Err(Error::Server(
                    f.decode::<sprig_proto_native::messages::Error>()?.into(),
                )),
                k => Err(Error::Protocol(format!(
                    "open_channel answered {}",
                    k.name()
                ))),
            }
        }
        .await;
        guard.sent = false;
        drop(guard);
        if let Err(e) = answer {
            shared.free_channel(channel);
            return Err(e);
        }
        Ok(Self {
            shared,
            channel,
            limits: Mutex::new(Limits::default()),
            running: Arc::new(Mutex::new(HashSet::new())),
            closed: false,
            tokens: Mutex::default(),
            in_txn: AtomicBool::new(false),
        })
    }

    /// Whether the session was inside a transaction after its last answer.
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        self.in_txn.load(Ordering::Acquire)
    }

    /// Whether the session can't run requests any more: it ended (killed,
    /// or its tenant moved) or its connection closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.is_closed() || self.shared.channel_ended(self.channel)
    }

    /// Whether a request of this session still waits for its answer (also
    /// one whose caller stopped waiting).
    pub(crate) fn busy(&self) -> bool {
        self.shared.pending(self.channel)
    }

    /// The session's read-your-writes token: the newest one the server
    /// sent (its last commit, or a token it was given), empty before the
    /// first. Opaque bytes.
    #[must_use]
    pub fn ryw_token(&self) -> Vec<u8> {
        self.tokens
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last
            .clone()
    }

    /// Makes this session's later reads see at least the writes `token`
    /// names (a [`ResultSet::ryw_token`] or [`Session::ryw_token`] from
    /// any session, on any node). It goes with the next request; the
    /// session keeps it from then on.
    pub fn read_after(&self, token: &[u8]) {
        if !token.is_empty() {
            self.tokens
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .next = Some(token.to_vec());
        }
    }

    fn take_read(&self) -> Option<ReadOptions> {
        let t = self
            .tokens
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .next
            .take()?;
        Some(ReadOptions {
            ryw_token: t,
            ..ReadOptions::default()
        })
    }

    fn saw_token(&self, token: &[u8]) {
        if !token.is_empty() {
            token.clone_into(
                &mut self
                    .tokens
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .last,
            );
        }
    }

    /// The channel number.
    #[must_use]
    pub fn channel(&self) -> u16 {
        self.channel
    }

    /// Sets the row and byte caps and the deadline of later requests.
    pub fn set_limits(&mut self, limits: Limits) {
        self.apply_limits(limits);
    }

    /// [`Session::set_limits`] for a session shared between tasks.
    pub(crate) fn apply_limits(&self, limits: Limits) {
        *self.limits.lock().unwrap_or_else(PoisonError::into_inner) = limits;
    }

    fn request(
        &self,
        op: sql_request::Op,
        types: &[WireType],
        scales: Vec<u32>,
        params: &[Value],
    ) -> Result<(u32, mpsc::UnboundedReceiver<Frame>, Running)> {
        let mut sql = SqlRequest {
            op: Some(op),
            ..SqlRequest::default()
        };
        if !types.is_empty() {
            let mut enc = RowEncoder::new(types.to_vec());
            enc.push(params)?;
            sql.param_types = types
                .iter()
                .map(|t| i32::from(ColumnType::from_wire(*t)))
                .collect();
            sql.params = enc.finish().to_vec();
            sql.param_scales = scales;
        }
        let limits = *self.limits.lock().unwrap_or_else(PoisonError::into_inner);
        let deadline_ms = limits.deadline.map_or(0, |d| {
            u32::try_from(d.as_millis()).unwrap_or(u32::MAX).max(1)
        });
        let req = Request {
            body: Some(request::Body::Sql(sql)),
            read: self.take_read(),
            max_rows: limits.max_rows,
            max_bytes: limits.max_bytes,
            deadline_ms,
            ..Request::default()
        };
        let (id, rx) = self.shared.request(self.channel, Kind::Request, &req)?;
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id);
        Ok((id, rx, Running(Arc::clone(&self.running), id)))
    }

    /// Reads one request's answer: its result sets, in order.
    async fn collect(
        &self,
        id: u32,
        mut rx: mpsc::UnboundedReceiver<Frame>,
    ) -> Result<(Vec<ResultSet>, ResultHeader, u32)> {
        let mut sets = Vec::new();
        let mut cur = ResultSet::default();
        let mut types: Vec<WireType> = Vec::new();
        let mut header = ResultHeader::default();
        let window = usize::try_from(self.shared.info.initial_window_bytes).unwrap_or(1 << 20);
        let credit_at = (window / 2).max(1);
        let mut unread = 0usize;
        loop {
            let f = rx
                .recv()
                .await
                .ok_or_else(|| self.shared.why_gone(self.channel))?;
            match f.kind {
                Kind::ResultHeader => {
                    let h: ResultHeader = f.decode()?;
                    cur.columns = h
                        .columns
                        .iter()
                        .cloned()
                        .map(Column::try_from)
                        .collect::<Result<_>>()?;
                    types = cur.columns.iter().map(|c| c.wire).collect();
                    header = h;
                }
                Kind::RowBatch => {
                    cur.rows.extend(decode_batch(&types, &f.body)?);
                    // The rows are read: the server may send that much more.
                    // Credit goes out once half the window is read, so a
                    // small result costs no extra frame and a large one
                    // never waits for the window.
                    unread = unread.saturating_add(f.body.len());
                    if unread >= credit_at {
                        let bytes = u32::try_from(unread).unwrap_or(u32::MAX);
                        unread = 0;
                        let _ = self.shared.send(Frame::message(
                            Kind::Credit,
                            self.channel,
                            id,
                            &Credit { bytes },
                        ));
                    }
                }
                Kind::Done => {
                    let d: Done = f.decode()?;
                    self.saw_token(&d.ryw_token);
                    self.in_txn.store(d.in_transaction, Ordering::Release);
                    cur.finish(&d);
                    sets.push(std::mem::take(&mut cur));
                    types.clear();
                    if f.last {
                        return Ok((sets, header, d.statement_id));
                    }
                }
                Kind::Error => {
                    let e: ServerError = f.decode::<sprig_proto_native::messages::Error>()?.into();
                    return Err(Error::Server(e));
                }
                k => return Err(Error::Protocol(format!("a request answered {}", k.name()))),
            }
        }
    }

    /// Runs `sql` (one statement, or several separated by `;`): every
    /// result set, in order.
    ///
    /// # Errors
    /// The statement's error ([`Error::Server`]); [`Error::SessionEnded`]
    /// when the session was killed or its tenant moved; [`Error::Closed`].
    pub async fn query_all(&self, sql: &str) -> Result<Vec<ResultSet>> {
        let (id, rx, _running) =
            self.request(sql_request::Op::Query(sql.into()), &[], Vec::new(), &[])?;
        Ok(self.collect(id, rx).await?.0)
    }

    /// Runs `sql`: its (last) result set.
    ///
    /// # Errors
    /// As [`Session::query_all`].
    pub async fn query(&self, sql: &str) -> Result<ResultSet> {
        let mut sets = self.query_all(sql).await?;
        sets.pop()
            .ok_or_else(|| Error::Protocol("a request answered no result".into()))
    }

    /// Runs `sql` with `?` parameters bound to `params`, typed by their
    /// values (`Value::Null` and text travel as strings; a decimal's scale
    /// is 0, so pass decimals with a fraction as text or prepare the
    /// statement).
    ///
    /// # Errors
    /// As [`Session::query_all`]; 1210 for the wrong number of parameters.
    pub async fn query_params(&self, sql: &str, params: &[Value]) -> Result<ResultSet> {
        let types = infer_types(params);
        let (id, rx, _running) = self.request(
            sql_request::Op::Query(sql.into()),
            &types,
            Vec::new(),
            params,
        )?;
        let mut sets = self.collect(id, rx).await?.0;
        sets.pop()
            .ok_or_else(|| Error::Protocol("a request answered no result".into()))
    }

    /// Prepares `sql`.
    ///
    /// # Errors
    /// The statement's error (a syntax error: 1064).
    pub async fn prepare(&self, sql: &str) -> Result<Statement> {
        let (id, rx, _running) =
            self.request(sql_request::Op::Prepare(sql.into()), &[], Vec::new(), &[])?;
        let (_, header, statement) = self.collect(id, rx).await?;
        let cols = |v: Vec<sprig_proto_native::messages::Column>| {
            v.into_iter()
                .map(Column::try_from)
                .collect::<Result<Vec<_>>>()
        };
        Ok(Statement {
            id: statement,
            columns: cols(header.columns)?,
            params: cols(header.params)?,
        })
    }

    /// Runs prepared `stmt` with `params`, converted to its parameters'
    /// types.
    ///
    /// # Errors
    /// As [`Session::query_all`]; 1243 for a statement this session didn't
    /// prepare (or closed), 1210 for the wrong number of parameters.
    pub async fn execute(&self, stmt: &Statement, params: &[Value]) -> Result<ResultSet> {
        if params.len() != stmt.params.len() {
            return Err(Error::Config(format!(
                "the statement takes {} parameters, not {}",
                stmt.params.len(),
                params.len()
            )));
        }
        // Each value travels as its parameter's type when it fits that type,
        // else as its own (text for a DECIMAL or a date, say); the server
        // converts it as MySQL converts an execute's parameters.
        let inferred = infer_types(params);
        let types: Vec<WireType> = stmt
            .params
            .iter()
            .zip(params)
            .zip(inferred)
            .map(|((c, v), own)| {
                let mut one = RowEncoder::new(vec![c.wire]);
                if one.push(std::slice::from_ref(v)).is_ok() {
                    c.wire
                } else {
                    own
                }
            })
            .collect();
        let scales = stmt.params.iter().map(|c| c.scale).collect();
        let (id, rx, _running) =
            self.request(sql_request::Op::Execute(stmt.id), &types, scales, params)?;
        let mut sets = self.collect(id, rx).await?.0;
        sets.pop()
            .ok_or_else(|| Error::Protocol("a request answered no result".into()))
    }

    /// Drops prepared `stmt`.
    ///
    /// # Errors
    /// [`Error::Closed`] and the like.
    pub async fn close_statement(&self, stmt: &Statement) -> Result<()> {
        let (id, rx, _running) =
            self.request(sql_request::Op::Close(stmt.id), &[], Vec::new(), &[])?;
        self.collect(id, rx).await.map(|_| ())
    }

    /// Cancels this session's running and queued requests: each answers
    /// with `cancelled` set, or with 1317.
    ///
    /// # Errors
    /// [`Error::Closed`] once the connection is closed.
    pub fn cancel(&self) -> Result<()> {
        let ids: Vec<u32> = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .copied()
            .collect();
        for id in ids {
            self.shared.send(Frame::new(
                Kind::Cancel,
                self.channel,
                id,
                bytes::Bytes::new(),
            ))?;
        }
        Ok(())
    }

    /// Ends the session: its open transaction rolls back and its prepared
    /// statements are dropped.
    ///
    /// # Errors
    /// [`Error::Closed`] once the connection is closed.
    pub async fn close(mut self) -> Result<()> {
        self.closed = true;
        let close = Request {
            body: Some(request::Body::CloseChannel(CloseChannel {
                channel: u32::from(self.channel),
            })),
            ..Request::default()
        };
        let r = async {
            let (_, mut rx) = self.shared.request(0, Kind::Request, &close)?;
            rx.recv()
                .await
                .ok_or_else(|| self.shared.why_gone(0))
                .map(|_| ())
        }
        .await;
        self.shared.free_channel(self.channel);
        r
    }
}

/// A session open in flight: dropped before its answer was read, it sends
/// `CloseChannel` behind the `OpenChannel` (the server reads a socket's
/// frames in order, so it opens the channel, then closes it) and frees the
/// number, so a later open of that number on this socket isn't refused.
struct OpenGuard<'a> {
    shared: &'a Arc<Shared>,
    channel: u16,
    /// The open is on the socket and its answer not read yet.
    sent: bool,
}

impl Drop for OpenGuard<'_> {
    fn drop(&mut self) {
        if !self.sent {
            return;
        }
        send_close(self.shared, self.channel);
        self.shared.free_channel(self.channel);
    }
}

/// Queues `CloseChannel` for `channel`; nobody waits for its answer (a
/// frame without a route is dropped).
fn send_close(shared: &Shared, channel: u16) {
    let close = Request {
        body: Some(request::Body::CloseChannel(CloseChannel {
            channel: u32::from(channel),
        })),
        ..Request::default()
    };
    let _ = shared.send(Frame::message(
        Kind::Request,
        0,
        u32::MAX - u32::from(channel),
        &close,
    ));
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        send_close(&self.shared, self.channel);
        self.shared.free_channel(self.channel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameter_types_follow_the_values() {
        let t = infer_types(&[
            Value::Int(1),
            Value::UInt(2),
            Value::Float64(0.5),
            Value::Text("x".into()),
            Value::Null,
            Value::Bytes(bytes::Bytes::from_static(b"b")),
        ]);
        assert_eq!(
            t,
            vec![
                WireType::Int64,
                WireType::UInt64,
                WireType::Float64,
                WireType::String,
                WireType::String,
                WireType::Bytes
            ]
        );
    }
}
