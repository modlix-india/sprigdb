//! The executor's [`ResultSink`] for a native-protocol request: results
//! become `ResultHeader`, `RowBatch` and `Done` frames, errors an `Error`
//! frame.
//!
//! The executor sees a MySQL 8.4 client with `DEPRECATE_EOF`,
//! `MULTI_RESULTS` and `SESSION_TRACK` (as HTTP's sink does), so it runs
//! every statement as for a wire client. Rows are batched by
//! `native.batch_rows` or 1 MiB, whichever comes first, and each batch
//! waits for the request's window: the client grants bytes with `Credit`
//! frames, so a slow reader holds back only its own result.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::resultset::decode_text_row;
use sprig_proto_mysql::{ColumnDef, Persona, StatusFlags};
use sprig_proto_native::frame::{Frame, Kind};
use sprig_proto_native::messages::{Done, ResultHeader};
use sprig_proto_native::rows::{RowEncoder, RowWriter, WireType};
use tokio::sync::{Notify, mpsc};

use super::convert::{self, ColumnWire};
use crate::http::sink::http_caps;
use crate::pipeline::{EndOfRows, ResultSink, RowFormat, RowValues, Wire};

/// Largest row batch, in bytes of row format.
pub(super) const BATCH_BYTES: usize = 1 << 20;

/// Frames of a response a sink holds before handing them to the writer:
/// a small answer (header, rows, `Done`) goes out as one write.
const PENDING_BYTES: usize = 256 << 10;

/// A result's header as sent: the executor's columns, the encoded
/// `ResultHeader` and how each column travels. A prepared statement keeps
/// the one its execute sent, and its next execute sends it again while the
/// executor describes the same columns (SE2485 c).
#[derive(Debug)]
pub(super) struct SentHeader {
    defs: Vec<ColumnDef>,
    body: Bytes,
    cols: Vec<ColumnWire>,
}

impl SentHeader {
    fn new(columns: &[ColumnDef]) -> Self {
        let header = ResultHeader {
            columns: columns.iter().map(convert::column).collect(),
            params: Vec::new(),
        };
        Self {
            defs: columns.to_vec(),
            body: Bytes::from(prost::Message::encode_to_vec(&header)),
            cols: columns.iter().map(convert::column_wire).collect(),
        }
    }
}

/// Why a value didn't go into its row.
enum Misfit {
    /// It doesn't read as its column's type.
    Convert(String),
    /// Row format v1 refused it.
    Encode(sprig_proto_native::ProtocolError),
}

/// A text value (`None`: NULL) of column `c`, written into its row: text
/// and bytes as they are; other types through [`convert::from_text`].
fn put_text(row: &mut RowWriter<'_>, col: ColumnWire, v: Option<&[u8]>) -> Result<(), Misfit> {
    let Some(bytes) = v else {
        return row.null().map_err(Misfit::Encode);
    };
    match col.wire {
        WireType::String | WireType::Json => match std::str::from_utf8(bytes) {
            Ok(text) => row.text(text),
            Err(_) => row.text(&String::from_utf8_lossy(bytes)),
        }
        .map_err(Misfit::Encode),
        WireType::Bytes | WireType::Bit | WireType::Geometry | WireType::Document => {
            row.bytes(bytes).map_err(Misfit::Encode)
        }
        _ => {
            let value = convert::from_text(col, Some(bytes)).map_err(Misfit::Convert)?;
            row.value(&value).map_err(Misfit::Encode)
        }
    }
}

/// A binary value of column `c`, written into its row: as
/// [`convert::from_binary`] reads it.
fn put_binary(
    w: &mut RowWriter<'_>,
    c: ColumnWire,
    v: &sprig_proto_mysql::Value,
) -> Result<(), Misfit> {
    match v {
        sprig_proto_mysql::Value::Null => w.null().map_err(Misfit::Encode),
        sprig_proto_mysql::Value::Bytes(b) => put_text(w, c, Some(b)),
        _ => {
            let x = convert::from_binary(c, v).map_err(Misfit::Convert)?;
            w.value(&x).map_err(Misfit::Encode)
        }
    }
}

/// What the connection's writer task takes.
#[derive(Debug)]
pub(super) enum Outbound {
    /// A frame to send.
    Frame(Frame),
    /// Frames to send in one write, in order.
    Frames(Vec<Frame>),
    /// Body compression for the frames after this one.
    Compression(sprig_proto_native::frame::Compression),
    /// Stop: the writer sends what it holds and hands its half of the
    /// stream back, for the connection's hand-off to another node.
    Release,
}

/// The sending half of the connection's writer.
#[derive(Debug, Clone)]
pub(super) struct Out(pub(super) mpsc::Sender<Outbound>);

impl Out {
    /// Queues `frame`.
    ///
    /// # Errors
    /// 2013 when the connection is gone.
    pub(super) async fn send(&self, frame: Frame) -> Result<()> {
        self.0
            .send(Outbound::Frame(frame))
            .await
            .map_err(|_| gone())
    }

    /// Queues `frames`, to be written together.
    ///
    /// # Errors
    /// 2013 when the connection is gone.
    pub(super) async fn send_all(&self, frames: Vec<Frame>) -> Result<()> {
        self.0
            .send(Outbound::Frames(frames))
            .await
            .map_err(|_| gone())
    }

    /// Resolves when the writer is gone (the connection closed).
    pub(super) fn closed(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let tx = self.0.clone();
        async move { tx.closed().await }
    }
}

/// The connection is gone.
pub(super) fn gone() -> SprigError {
    SprigError::standard(2013, *b"HY000", "the native client went away")
}

/// The byte window of the request a channel is running.
#[derive(Debug, Default)]
pub(super) struct Window {
    /// The request it belongs to; 0 between requests.
    request: AtomicU32,
    /// Bytes the server may still send (below zero after a batch larger
    /// than what was left).
    avail: AtomicI64,
    more: Notify,
}

impl Window {
    /// Starts `request` with `bytes` of window.
    pub(super) fn start(&self, request: u32, bytes: u32) {
        self.avail.store(i64::from(bytes), Ordering::Release);
        self.request.store(request, Ordering::Release);
    }

    /// Ends the running request: later credit for it is ignored.
    pub(super) fn end(&self) {
        self.request.store(0, Ordering::Release);
    }

    /// The client's `Credit` for `request`; ignored unless it is running.
    pub(super) fn credit(&self, request: u32, bytes: u32) {
        if request != 0 && self.request.load(Ordering::Acquire) == request {
            self.avail.fetch_add(i64::from(bytes), Ordering::AcqRel);
            self.more.notify_one();
        }
    }

    /// Whether some window is left now.
    fn has_room(&self) -> bool {
        self.avail.load(Ordering::Acquire) > 0
    }

    /// Waits until some window is left, then takes `len` bytes of it (a
    /// batch may overdraw what is left). Whether it had to wait.
    async fn take(&self, len: usize) -> bool {
        let mut waited = false;
        loop {
            let notified = self.more.notified();
            if self.avail.load(Ordering::Acquire) > 0 {
                break;
            }
            waited = true;
            notified.await;
        }
        let len = i64::try_from(len).unwrap_or(i64::MAX);
        self.avail.fetch_sub(len, Ordering::AcqRel);
        waited
    }
}

/// A [`ResultSink`] writing one request's frames.
#[derive(Debug)]
pub(super) struct NativeSink {
    out: Out,
    channel: u16,
    request: u32,
    window: Arc<Window>,
    batch_rows: usize,
    /// The open result's columns and rows.
    cols: Vec<ColumnWire>,
    rows: Option<RowEncoder>,
    finished: bool,
    /// The status of the last OK or terminator.
    pub(super) last_status: Option<StatusFlags>,
    /// Caps per result (`Request.max_rows`, `max_bytes`): 0 for none.
    cap_rows: u64,
    cap_bytes: u64,
    rows_in_result: u64,
    bytes_in_result: u64,
    capped: bool,
    /// Batches that waited for the window.
    pub(super) stalls: u64,
    /// The largest frame body the connection sends.
    max_frame: usize,
    /// Frames not yet handed to the writer, and their body bytes.
    pending: Vec<Frame>,
    pending_bytes: usize,
    /// The session's read-your-writes token (its last commit, or a token
    /// it was given), and its value at the last `Done`.
    token: Option<Arc<AtomicU64>>,
    token_seen: u64,
    /// The token rises during this request without a commit (`SET
    /// @sprig_read_token`): no `commit_ts`.
    token_set: bool,
    /// The session's tenant, for the leader hint of an error.
    tenant: Option<u64>,
    /// The header the running statement sent last time, to send again
    /// while its columns are the same.
    known: Option<Arc<SentHeader>>,
    /// The header this response's first result built, for the statement
    /// to keep.
    pub(super) built: Option<Arc<SentHeader>>,
    /// Results begun in this response.
    results: u32,
    /// Headers built (not sent again from `known`).
    pub(super) headers_built: u32,
}

impl NativeSink {
    /// A sink for `request` on `channel`.
    pub(super) fn new(
        out: Out,
        channel: u16,
        request: u32,
        window: Arc<Window>,
        batch_rows: usize,
    ) -> Self {
        Self {
            out,
            channel,
            request,
            window,
            batch_rows: batch_rows.max(1),
            cols: Vec::new(),
            rows: None,
            finished: false,
            last_status: None,
            cap_rows: 0,
            cap_bytes: 0,
            rows_in_result: 0,
            bytes_in_result: 0,
            capped: false,
            stalls: 0,
            max_frame: usize::MAX,
            pending: Vec::new(),
            pending_bytes: 0,
            token: None,
            token_seen: 0,
            token_set: false,
            tenant: None,
            known: None,
            built: None,
            results: 0,
            headers_built: 0,
        }
    }

    /// The header the running prepared statement sent last time: its
    /// execute sends it again while the columns are the same.
    pub(super) fn set_header(&mut self, known: Option<Arc<SentHeader>>) {
        self.known = known;
    }

    /// With the session's tenant: an error that names the unit's leader
    /// (39110, 39502) carries where it is.
    pub(super) fn with_tenant(mut self, tenant: Option<u64>) -> Self {
        self.tenant = tenant;
        self
    }

    /// With the session's token cell: each `Done` carries the token, and
    /// the commit timestamp when the token rose with a commit. `set`: the
    /// request sets the token itself.
    pub(super) fn with_token(mut self, cell: Arc<AtomicU64>, set: bool) -> Self {
        self.token_seen = cell.load(Ordering::Acquire);
        self.token = Some(cell);
        self.token_set = set;
        self
    }

    /// With the connection's largest frame body.
    pub(super) fn with_max_frame(mut self, max_frame_bytes: u32) -> Self {
        self.max_frame = usize::try_from(max_frame_bytes).unwrap_or(usize::MAX);
        self
    }

    /// With caps per result (0: none).
    pub(super) fn with_caps(mut self, max_rows: u64, max_bytes: u64) -> Self {
        self.cap_rows = max_rows;
        self.cap_bytes = max_bytes;
        self
    }

    /// A result reached its cap: the rest was left out, and the statement
    /// should be stopped.
    pub(super) fn capped(&self) -> bool {
        self.capped
    }

    /// Holds `frame` with the response's others; the response's last frame,
    /// or enough held bytes, sends what is held.
    async fn frame(&mut self, frame: Frame) -> Result<()> {
        let last = frame.last;
        self.pending_bytes += frame.body.len();
        self.pending.push(frame);
        if last || self.pending_bytes >= PENDING_BYTES {
            self.flush_pending().await?;
        }
        Ok(())
    }

    /// Hands the held frames to the writer, as one write.
    pub(super) async fn flush_pending(&mut self) -> Result<()> {
        self.pending_bytes = 0;
        match self.pending.len() {
            0 => Ok(()),
            1 => match self.pending.pop() {
                Some(f) => self.out.send(f).await,
                None => Ok(()),
            },
            _ => self.out.send_all(std::mem::take(&mut self.pending)).await,
        }
    }

    /// Sends a `Done` for this request: the response's last frame unless
    /// `more_results`.
    pub(super) async fn done(&mut self, mut done: Done) -> Result<()> {
        if let Some(cell) = &self.token {
            let t = cell.load(Ordering::Acquire);
            if t > 0 {
                done.ryw_token = sprig_proto_native::messages::ryw_token(t);
            }
            if t > self.token_seen && !self.token_set {
                done.commit_ts = t;
            }
            self.token_seen = t;
        }
        let more = done.more_results;
        let mut f = Frame::message(Kind::Done, self.channel, self.request, &done);
        if !more {
            f = f.last();
            self.finished = true;
        }
        self.frame(f).await
    }

    /// Sends a `ResultHeader` (a prepare's parameters and columns).
    pub(super) async fn header(&mut self, header: &ResultHeader) -> Result<()> {
        self.frame(Frame::message(
            Kind::ResultHeader,
            self.channel,
            self.request,
            header,
        ))
        .await
    }

    async fn flush_batch(&mut self) -> Result<()> {
        let Some(enc) = self.rows.as_mut().filter(|e| !e.is_empty()) else {
            return Ok(());
        };
        let body = enc.finish();
        if body.len() > self.max_frame {
            return Err(SprigError::new(
                SprigCode::NativeProtocol,
                format!(
                    "a row of the result is larger than native.max_frame_bytes ({})",
                    self.max_frame
                ),
            ));
        }
        // Nothing waits for the window while frames are held.
        if !self.window.has_room() {
            self.flush_pending().await?;
        }
        if self.window.take(body.len()).await {
            self.stalls += 1;
        }
        self.frame(Frame::new(Kind::RowBatch, self.channel, self.request, body))
            .await
    }

    /// Writes one row straight into the batch, value by value (`put` writes
    /// column `i`'s value); `bytes` counts toward `Request.max_bytes`.
    async fn push_with<F>(&mut self, n: usize, bytes: usize, mut put: F) -> Result<()>
    where
        F: FnMut(&mut RowWriter<'_>, ColumnWire, usize) -> std::result::Result<(), Misfit>,
    {
        let bytes64 = bytes as u64;
        let over_cap = (self.cap_rows > 0 && self.rows_in_result >= self.cap_rows)
            || (self.cap_bytes > 0 && self.bytes_in_result + bytes64 > self.cap_bytes);
        if n > self.cols.len() {
            return Err(SprigError::internal("a row with more values than columns"));
        }
        if self.rows.is_none() {
            return Err(SprigError::internal("a row outside a result"));
        }
        // A row past the cap isn't converted: it never goes out, and a value
        // that wouldn't convert must not replace the cap's truncated `Done`
        // (review18 np2 1).
        if !over_cap {
            let Self { cols, rows, .. } = self;
            let enc = rows
                .as_mut()
                .ok_or_else(|| SprigError::internal("a row outside a result"))?;
            let mut w = enc.row();
            for (i, c) in cols.iter().take(n).enumerate() {
                put(&mut w, *c, i).map_err(|m| match m {
                    Misfit::Convert(m) => Self::misfit(i, &m),
                    Misfit::Encode(e) => Self::unencoded(&e),
                })?;
            }
            w.finish().map_err(|e| Self::unencoded(&e))?;
        }
        if over_cap {
            // The cap: what was kept goes out, then a `Done` marked
            // truncated; the caller stops the statement.
            self.flush_batch().await?;
            self.capped = true;
            self.rows = None;
            self.done(Done {
                truncated: true,
                ..Done::default()
            })
            .await?;
            return Err(SprigError::standard(
                1317,
                *b"70100",
                "the result reached its cap: the statement was stopped",
            ));
        }
        self.rows_in_result += 1;
        self.bytes_in_result += bytes64;
        let Some(enc) = self.rows.as_ref() else {
            return Ok(());
        };
        let batch_bytes = BATCH_BYTES.min(self.max_frame / 2).max(1);
        if usize::try_from(enc.rows()).unwrap_or(usize::MAX) >= self.batch_rows
            || enc.len() >= batch_bytes
        {
            self.flush_batch().await?;
        }
        Ok(())
    }

    /// A text row: as [`convert::from_text`] reads each value.
    async fn push_text(&mut self, vals: &[Option<&[u8]>], bytes: usize) -> Result<()> {
        self.push_with(vals.len(), bytes, |w, c, i| put_text(w, c, vals[i]))
            .await
    }

    fn unencoded(e: &sprig_proto_native::ProtocolError) -> SprigError {
        SprigError::new(
            SprigCode::NativeProtocol,
            format!("a row didn't encode: {e}"),
        )
    }

    fn misfit(i: usize, m: &str) -> SprigError {
        SprigError::new(
            SprigCode::NativeProtocol,
            format!("column {} of the result: {m}", i + 1),
        )
    }

    async fn end_result(&mut self, done: Done) -> Result<()> {
        self.flush_batch().await?;
        self.rows = None;
        self.cols.clear();
        self.done(done).await
    }
}

fn status_done(status: StatusFlags) -> Done {
    Done {
        in_transaction: status.contains(StatusFlags::IN_TRANS),
        more_results: status.contains(StatusFlags::MORE_RESULTS_EXISTS),
        ..Done::default()
    }
}

#[async_trait]
impl ResultSink for NativeSink {
    fn wire(&self) -> Wire {
        Wire {
            persona: Persona::MySql84,
            caps: http_caps(),
        }
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], _format: RowFormat) -> Result<()> {
        self.results += 1;
        let h = if let Some(h) = self.known.as_ref().filter(|h| h.defs.as_slice() == columns) {
            Arc::clone(h)
        } else {
            self.headers_built += 1;
            let h = Arc::new(SentHeader::new(columns));
            if self.results == 1 {
                self.built = Some(Arc::clone(&h));
            }
            h
        };
        self.cols.clear();
        self.cols.extend_from_slice(&h.cols);
        self.rows = Some(RowEncoder::new(h.cols.iter().map(|c| c.wire).collect()));
        self.rows_in_result = 0;
        self.bytes_in_result = 0;
        self.frame(Frame::new(
            Kind::ResultHeader,
            self.channel,
            self.request,
            h.body.clone(),
        ))
        .await
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        match values {
            RowValues::Text(vals) => {
                let bytes = vals.iter().map(|v| v.map_or(0, <[u8]>::len)).sum();
                self.push_text(vals, bytes).await
            }
            RowValues::Binary(vals) => {
                let bytes = vals
                    .iter()
                    .map(|v| match v {
                        sprig_proto_mysql::Value::Bytes(b) => b.len(),
                        _ => 8,
                    })
                    .sum();
                self.push_with(vals.len(), bytes, |w, c, i| put_binary(w, c, &vals[i]))
                    .await
            }
        }
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        let vals = decode_text_row(&payload, self.cols.len())
            .map_err(|e| SprigError::internal(format!("a backend row didn't decode: {e}")))?;
        self.push_text(&vals, payload.len()).await
    }

    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        self.last_status = Some(end.status);
        let done = Done {
            warnings: u32::from(end.warnings),
            ..status_done(end.status)
        };
        self.end_result(done).await
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.last_status = Some(ok.status);
        let done = Done {
            affected_rows: ok.affected_rows,
            last_insert_id: ok.last_insert_id,
            warnings: u32::from(ok.warnings),
            ..status_done(ok.status)
        };
        self.end_result(done).await
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        self.flush_batch().await?;
        self.rows = None;
        self.cols.clear();
        self.finished = true;
        let mut msg = convert::error_message(err);
        convert::hint_leader(&mut msg, self.tenant).await;
        self.frame(Frame::message(Kind::Error, self.channel, self.request, &msg).last())
            .await
    }

    async fn column_list(&mut self, _columns: &[ColumnDef], _end: EndOfRows) -> Result<()> {
        Err(SprigError::internal(
            "COM_FIELD_LIST has no native-protocol form",
        ))
    }

    async fn local_infile_request(&mut self, _file_name: &[u8]) -> Result<()> {
        Err(SprigError::standard(
            3948,
            *b"42000",
            "Loading local data is disabled; this must be enabled on both the client and server sides",
        ))
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn flush(&mut self) -> Result<()> {
        self.flush_pending().await
    }

    fn finished(&self) -> bool {
        self.finished
    }
}
