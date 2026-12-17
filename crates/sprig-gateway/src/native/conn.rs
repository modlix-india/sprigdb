//! One native-protocol connection: its handshake, its login, then its
//! frames.
//!
//! ```text
//! reader (this task)                 writer task            channel tasks
//! preface, Hello -> Welcome          frames, in the order   one per channel,
//! AuthStart ... -> AuthOk            queued, flushed when   requests in order
//! frames:                            the queue is empty
//!   Request on 0: open/close channel
//!   Request on n: into n's queue (native.max_pipelined)
//!   Cancel, Credit: to n's running request
//!   Ping -> Pong; Goaway: stop reading
//! ```
//!
//! A malformed frame, a frame kind a client doesn't send, or a request id
//! already in flight on its channel ends the connection with `Goaway`
//! (39150). Errors of single requests (a channel that isn't open, too many
//! requests in flight) answer that request only.
//!
//! The login runs within `gateway.handshake_timeout_ms` of the accept. An
//! idle connection (no frame and nothing in flight) closes after
//! `native.idle_timeout_seconds`. When the listener asks the connection to
//! close soon (a drain, a stricter listener), it sends `Goaway` (39000 or
//! 39004), takes no more requests, and closes once its channels have run
//! what they hold.
//!
//! On a node that doesn't serve the login's tenant, the connection is
//! handed at `AuthStart` to the node that does ([`crate::forward`]): that
//! node goes on from `AuthStart` with the codec, connection id and limits
//! `Welcome` gave, and this node relays the bytes. A session closed for a
//! reason that holds for the whole connection (its tenant is served
//! elsewhere now: 39502; a drain; a revoked account; a retired listener)
//! ends the connection with `Goaway` and that error, so the client
//! reconnects, through any node, to where its tenant is served.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use serde::{Deserialize, Serialize};
use sprig_common::{CancellationToken, Result, SprigCode, SprigError};
use sprig_proto_mongo::scram::ScramServer;
use sprig_proto_native::ProtocolError;
use sprig_proto_native::frame::{Compression, Frame, FrameCodec, Kind, check_preface};
use sprig_proto_native::messages::{
    AuthOk, AuthResponse, AuthStart, Credit, Goaway, Hello, OpenChannel, Ping, Request, Welcome,
    request,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::channel::{self, ChannelEnv, Ctl, Ended, Job, Refusal};
use super::convert;
use super::login::{self, BEARER, ConnFacts, EXTERNAL, SCRAM_SHA_256};
use super::sink::{Out, Outbound};
use super::{Limits, NativeFrontend, PROTOCOL_VERSION};
use crate::frontend::{ClientConn, MaybeTls, Protocol};
use crate::session::Principal;

/// Frames queued for the writer at most.
const WRITE_QUEUE: usize = 256;
/// Bytes the writer gathers before a write.
const WRITE_CHUNK: usize = 256 * 1024;
/// How often an idle connection is checked.
const IDLE_CHECK: Duration = Duration::from_secs(30);

fn protocol_error(m: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::NativeProtocol, m)
}

/// Why reading a frame failed.
enum ReadError {
    /// The bytes break the protocol.
    Protocol(ProtocolError),
    /// The connection failed or closed mid-frame.
    Io,
}

/// The connection's read half and the bytes read but not yet decoded.
struct Reader<R> {
    rd: R,
    buf: BytesMut,
    codec: FrameCodec,
    bytes_in: metrics::Counter,
}

impl<R: AsyncRead + Unpin> Reader<R> {
    /// The 8-byte preface; `None` when the client closes first.
    async fn preface(&mut self) -> std::result::Result<Option<[u8; 8]>, ReadError> {
        while self.buf.len() < 8 {
            match self.rd.read_buf(&mut self.buf).await {
                Ok(0) if self.buf.is_empty() => return Ok(None),
                Ok(0) | Err(_) => return Err(ReadError::Io),
                Ok(n) => self.bytes_in.increment(n as u64),
            }
        }
        let mut p = [0u8; 8];
        p.copy_from_slice(&self.buf.split_to(8));
        Ok(Some(p))
    }

    /// The next frame; `None` when the client closes between frames.
    async fn next(&mut self) -> std::result::Result<Option<Frame>, ReadError> {
        loop {
            if let Some(f) = self
                .codec
                .decode(&mut self.buf)
                .map_err(ReadError::Protocol)?
            {
                return Ok(Some(f));
            }
            match self.rd.read_buf(&mut self.buf).await {
                Ok(0) if self.buf.is_empty() => return Ok(None),
                Ok(0) | Err(_) => return Err(ReadError::Io),
                Ok(n) => self.bytes_in.increment(n as u64),
            }
        }
    }

    /// The next frame, which must be `kind` on channel 0.
    async fn expect(&mut self, kind: Kind) -> Result<Option<Frame>> {
        match self.next().await {
            Ok(Some(f)) if f.kind == kind && f.channel == 0 => Ok(Some(f)),
            Ok(Some(f)) => Err(protocol_error(format!(
                "expected {} on channel 0, got {} on channel {}",
                kind.name(),
                f.kind.name(),
                f.channel
            ))),
            Ok(None) | Err(ReadError::Io) => Ok(None),
            Err(ReadError::Protocol(e)) => Err(e.into()),
        }
    }
}

/// Writes queued frames until the queue's senders are gone or `stop` is
/// cancelled (then what is queued still goes out), and closes the stream.
/// At [`Outbound::Release`] it sends what it holds and returns the stream
/// open instead.
async fn write_loop<W: AsyncWrite + Unpin>(
    mut wr: W,
    mut rx: mpsc::Receiver<Outbound>,
    mut codec: FrameCodec,
    stop: CancellationToken,
) -> Option<W> {
    let mut buf = BytesMut::with_capacity(64 * 1024);
    let mut stopping = false;
    let bytes_out = metrics::counter!("sprig_native_bytes_total", "direction" => "out");
    loop {
        let first = if stopping {
            rx.try_recv().ok()
        } else {
            tokio::select! {
                biased;
                m = rx.recv() => m,
                () = stop.cancelled() => {
                    stopping = true;
                    rx.close();
                    rx.try_recv().ok()
                }
            }
        };
        let Some(m) = first else {
            break;
        };
        let mut release = false;
        let mut next = Some(m);
        while let Some(m) = next.take() {
            match m {
                Outbound::Frame(f) => {
                    if let Err(e) = codec.encode(&f, &mut buf) {
                        tracing::debug!(error = %e, "a native frame didn't encode; closing");
                        let _ = wr.shutdown().await;
                        return None;
                    }
                }
                Outbound::Frames(fs) => {
                    for f in &fs {
                        if let Err(e) = codec.encode(f, &mut buf) {
                            tracing::debug!(error = %e, "a native frame didn't encode; closing");
                            let _ = wr.shutdown().await;
                            return None;
                        }
                    }
                }
                Outbound::Compression(c) => codec.set_compression(c),
                Outbound::Release => {
                    release = true;
                    break;
                }
            }
            if buf.len() < WRITE_CHUNK {
                next = rx.try_recv().ok();
            }
        }
        if wr.write_all(&buf).await.is_err() || wr.flush().await.is_err() {
            return None;
        }
        bytes_out.increment(buf.len() as u64);
        buf.clear();
        if release {
            return Some(wr);
        }
    }
    let _ = wr.shutdown().await;
    None
}

/// The connection's write half.
type WriteHalf = tokio::io::WriteHalf<MaybeTls<TcpStream>>;
/// The connection's read half.
type ReadHalf = tokio::io::ReadHalf<MaybeTls<TcpStream>>;

/// Ends the connection's tasks when the connection's future is dropped
/// (a listener retiring it by force).
struct Tasks {
    writer: Option<tokio::task::JoinHandle<Option<WriteHalf>>>,
    channels: JoinSet<()>,
    stop: CancellationToken,
}

impl Drop for Tasks {
    fn drop(&mut self) {
        self.stop.cancel();
        self.channels.abort_all();
        if let Some(w) = self.writer.take() {
            w.abort();
        }
    }
}

/// Serves `conn` until it ends.
pub(super) async fn serve(fe: &NativeFrontend, conn: ClientConn) -> Result<()> {
    let tls = conn.tls_info();
    let facts = ConnFacts {
        peer: conn.peer,
        tls: tls.clone(),
    };
    let resume = resume_of(&conn.stream);
    let ClientConn {
        stream,
        peer,
        listener,
        generation,
        close_soon,
        ..
    } = conn;
    let handshake_timeout = listener.handshake_timeout;
    let (rd, wr) = tokio::io::split::<MaybeTls<TcpStream>>(stream);
    let (limits, connection_id) = terms(fe, resume.as_ref());
    let codec = FrameCodec::new(limits.max_frame_bytes);
    let _open = Open::connection();
    let (tx, rx) = mpsc::channel(WRITE_QUEUE);
    let out = Out(tx);
    let stop = CancellationToken::new();
    let mut tasks = Tasks {
        writer: Some(tokio::spawn(write_loop(
            wr,
            rx,
            codec.clone(),
            stop.clone(),
        ))),
        channels: JoinSet::new(),
        stop: stop.clone(),
    };
    let mut reader = Reader {
        rd,
        buf: BytesMut::with_capacity(16 * 1024),
        codec,
        bytes_in: metrics::counter!("sprig_native_bytes_total", "direction" => "in"),
    };
    let mut connect_attrs = Vec::new();
    let greeted = tokio::time::timeout(
        handshake_timeout,
        handshake(
            fe,
            &limits,
            &mut reader,
            &out,
            &facts,
            connection_id,
            resume.as_ref(),
            &mut connect_attrs,
        ),
    )
    .await;
    let principal = match greeted {
        Ok(Ok(Greeted::In(p))) => p,
        Ok(Ok(Greeted::Gone)) => return finish(tasks, out).await,
        Ok(Ok(Greeted::Elsewhere(e))) => {
            hand_over(tasks, out, reader, listener.name, facts, e).await;
            return Ok(());
        }
        Ok(Err(e)) => {
            goaway(&out, &e, 0).await;
            return finish(tasks, out).await;
        }
        Err(_) => {
            let e = SprigError::standard(1043, *b"08S01", "Bad handshake: the login timed out");
            goaway(&out, &e, 0).await;
            return finish(tasks, out).await;
        }
    };
    let (closing, closing_rx) = mpsc::unbounded_channel();
    let env = Arc::new(ChannelEnv {
        engine: Arc::clone(&fe.engine),
        out: out.clone(),
        closing,
        limits,
        principal,
        listener: listener.name,
        generation,
        peer,
        tls,
        connect_attrs,
    });
    let mut mux = Mux {
        env,
        closing: closing_rx,
        channels: HashMap::new(),
        next_generation: 0,
        ended: mpsc::unbounded_channel(),
        last_request: 0,
        last_frame: Instant::now(),
    };
    let client_gone = mux.run(&mut reader, &mut tasks.channels, &close_soon).await;
    drop(mux);
    if client_gone {
        // What is queued (a Goaway) still goes out; then running statements
        // see the client gone and stop.
        tasks.stop.cancel();
    }
    finish(tasks, out).await
}

/// What the accepting node established with the client, as JSON in the
/// hand-off ([`crate::forward::Handoff::resume`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct NativeResume {
    /// The body codec `Welcome` chose (empty: none).
    compression: String,
    /// The connection id `Welcome` gave.
    connection_id: u64,
    /// The limits `Welcome` stated, which the serving node keeps.
    max_frame_bytes: u32,
    max_channels: u16,
    max_pipelined: usize,
    initial_window_bytes: u32,
    /// The connection attributes from the client's `Hello`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    attrs: Vec<(String, String)>,
    /// A reader login (its attributes ask to read from copies): the node
    /// it is handed to serves it from a copy ([`crate::forward::service`]
    /// reads this field by name).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    reader: bool,
}

impl NativeResume {
    fn new(
        limits: &Limits,
        compression: Compression,
        connection_id: u64,
        attrs: Vec<(String, String)>,
    ) -> Self {
        Self {
            compression: compression.name().to_owned(),
            connection_id,
            max_frame_bytes: limits.max_frame_bytes,
            max_channels: limits.max_channels,
            max_pipelined: limits.max_pipelined,
            initial_window_bytes: limits.initial_window_bytes,
            attrs,
            reader: false,
        }
    }

    /// The limits the client was told, over this node's own.
    fn apply(&self, limits: &mut Limits) {
        limits.max_frame_bytes = self.max_frame_bytes;
        limits.max_channels = self.max_channels;
        limits.max_pipelined = self.max_pipelined;
        limits.initial_window_bytes = self.initial_window_bytes;
    }

    fn compression(&self) -> Compression {
        Compression::from_name(&self.compression).unwrap_or_default()
    }
}

/// The connection's limits and id: on a connection handed here, those
/// `Welcome` gave.
fn terms(fe: &NativeFrontend, resume: Option<&NativeResume>) -> (Limits, u64) {
    let mut limits = fe.limits();
    match resume {
        Some(r) => {
            r.apply(&mut limits);
            (limits, r.connection_id)
        }
        None => (limits, fe.next_connection_id()),
    }
}

/// The resume of a connection handed here, if this is one.
fn resume_of(stream: &MaybeTls<TcpStream>) -> Option<NativeResume> {
    let MaybeTls::Forwarded(f) = stream else {
        return None;
    };
    serde_json::from_str(&f.take_resume()?).ok()
}

/// The connection attributes of `hello`, as a channel's session keeps
/// them (`performance_schema.session_connect_attrs`, as on 3306): the
/// driver's name and version as `_client_name` and `_client_version`, then
/// the client's own attributes by name, within `max_bytes` in all.
fn client_attrs(hello: &Hello, max_bytes: usize) -> Vec<(String, String)> {
    let mut attrs = Vec::with_capacity(hello.attributes.len() + 2);
    if !hello.driver_name.is_empty() {
        attrs.push(("_client_name".to_owned(), hello.driver_name.clone()));
    }
    if !hello.driver_version.is_empty() {
        attrs.push(("_client_version".to_owned(), hello.driver_version.clone()));
    }
    let mut own: Vec<(String, String)> = hello
        .attributes
        .iter()
        .filter(|(k, _)| k.as_str() != "_client_name" && k.as_str() != "_client_version")
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    own.sort();
    attrs.extend(own);
    let (kept, dropped) = sprig_proto_mysql::handshake::limit_attrs(attrs, max_bytes);
    if dropped > 0 {
        tracing::debug!(
            dropped,
            "connection attributes over gateway.max_connect_attrs_bytes left out"
        );
    }
    kept
}

/// What a reader login asks for: `sprig_read_from` (`follower` or
/// `nearest`) and `sprig_max_lag_ms` among the client's attributes, read
/// as 3306 reads them ([`crate::reader::mysql_login`]). `None`: a normal
/// login.
pub(super) fn reader_login(attrs: &[(String, String)]) -> Option<crate::reader::ReadFrom> {
    crate::reader::mysql_login(None, attrs).map(|(from, _)| from)
}

/// How the handshake ended.
enum Greeted {
    /// Logged in.
    In(Principal),
    /// The client left or was refused (its error already sent).
    Gone,
    /// Another node serves the login's tenant.
    Elsewhere(Elsewhere),
}

/// A login to hand to the node serving its tenant.
struct Elsewhere {
    /// The node, by Raft id.
    to: u64,
    tenant: u64,
    /// The client's `AuthStart`, which the serving node reads first.
    auth_start: Frame,
    resume: NativeResume,
}

/// The node to hand this login to and its tenant, if not this one. A
/// reader login (`sprig_read_from` in the client's attributes, as on 3306)
/// stays on any node holding a copy of the tenant's unit.
async fn route(
    fe: &NativeFrontend,
    facts: &ConnFacts,
    start: &AuthStart,
    reader: bool,
) -> Option<(u64, u64)> {
    if !crate::forward::enabled() {
        return None;
    }
    let name = login_name(facts, start)?;
    let tenant = fe.auth.tenant_of(facts, &name).await?;
    let route = if reader {
        crate::forward::route_reader(tenant, Protocol::Native, u64::from(facts.peer.port())).await
    } else {
        crate::forward::route(tenant, Protocol::Native).await
    };
    match route {
        crate::forward::Route::Node(n) => Some((n, tenant)),
        crate::forward::Route::Here => {
            crate::forward::count_direct(Protocol::Native);
            None
        }
    }
}

/// The login name `start` names its tenant by, as the login will read it.
fn login_name(facts: &ConnFacts, start: &AuthStart) -> Option<String> {
    match start.mechanism.as_str() {
        SCRAM_SHA_256 if start.login.is_empty() => {
            ScramServer::new().client_first(&start.payload).ok()
        }
        // `tenant[.user]`; only the tenant matters here, so any user
        // completes it (a tenant endpoint's SNI names the tenant instead).
        BEARER if start.login.is_empty() => Some("token".to_owned()),
        BEARER if !start.login.contains('.') => Some(format!("{}.token", start.login)),
        EXTERNAL if start.login.is_empty() => facts
            .tls
            .as_ref()
            .and_then(|t| t.client_dn.as_ref())
            .and_then(|d| login::common_name(&d.subject)),
        SCRAM_SHA_256 | BEARER | EXTERNAL => Some(start.login.clone()),
        _ => None,
    }
}

/// Hands the connection to the node `e` names and relays it until it ends.
/// When no node takes it, the client gets the error (39788, retryable) as
/// the answer to its `AuthStart`.
async fn hand_over(
    mut tasks: Tasks,
    out: Out,
    reader: Reader<ReadHalf>,
    listener: &'static str,
    facts: ConnFacts,
    e: Elsewhere,
) {
    let _ = out.0.send(Outbound::Release).await;
    drop(out);
    let Some(writer) = tasks.writer.take() else {
        return;
    };
    let Ok(Some(wr)) = writer.await else {
        return;
    };
    let Reader { rd, buf, codec, .. } = reader;
    let mut stream = rd.unsplit(wr);
    let mut prelude = BytesMut::with_capacity(buf.len() + 256);
    if codec.encode(&e.auth_start, &mut prelude).is_err() {
        return;
    }
    prelude.extend_from_slice(&buf);
    let h = crate::forward::Handoff {
        listener,
        protocol: Protocol::Native,
        peer: facts.peer,
        tls: facts.tls,
        tenant: e.tenant,
        resume: serde_json::to_string(&e.resume).unwrap_or_default(),
        prelude: prelude.freeze(),
        to: e.to,
    };
    if let Err(err) = crate::forward::splice(&mut stream, h).await {
        tracing::debug!(error = %err, to = e.to, "native connection not handed over");
        let msg = convert::error_message(&err);
        let answer = Frame::message(Kind::Error, 0, e.auth_start.request, &msg).last();
        let mut b = BytesMut::new();
        if codec.encode(&answer, &mut b).is_ok() {
            let _ = stream.write_all(&b).await;
            let _ = stream.flush().await;
        }
        let _ = stream.shutdown().await;
    }
}

/// Waits for the channels to end, then for the writer to send what they
/// queued.
async fn finish(mut tasks: Tasks, out: Out) -> Result<()> {
    drop(out);
    while tasks.channels.join_next().await.is_some() {}
    tasks.stop.cancel();
    if let Some(w) = tasks.writer.take() {
        let _ = w.await;
    }
    Ok(())
}

/// One open connection or channel in `sprig_native_connections` or
/// `sprig_native_channels`, for as long as it lives.
pub(super) struct Open(metrics::Gauge);

impl Open {
    fn connection() -> Self {
        let g = metrics::gauge!("sprig_native_connections");
        g.increment(1.0);
        Self(g)
    }

    pub(super) fn channel() -> Self {
        let g = metrics::gauge!("sprig_native_channels");
        g.increment(1.0);
        Self(g)
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.decrement(1.0);
    }
}

/// The `reason` label of a `Goaway` with error `code`.
fn goaway_reason(code: u32) -> &'static str {
    match code {
        39000 => "drain",
        4031 => "idle",
        1043 => "handshake_timeout",
        39150 => "violation",
        _ => "error",
    }
}

/// Sends `Goaway` with `e` as its reason.
async fn goaway(out: &Out, e: &SprigError, last_request: u32) {
    send_goaway(out, convert::error_message(e), last_request).await;
}

/// Sends `Goaway` with `reason`.
async fn send_goaway(out: &Out, reason: sprig_proto_native::messages::Error, last_request: u32) {
    metrics::counter!("sprig_native_goaways_total", "reason" => goaway_reason(reason.code))
        .increment(1);
    let g = Goaway {
        reason: Some(reason),
        last_request,
    };
    let _ = out
        .send(Frame::message(Kind::Goaway, 0, 0, &g).last())
        .await;
}

/// Sends `e` as the answer to `request` on channel 0.
async fn refuse(out: &Out, request: u32, e: &SprigError) {
    let msg = convert::error_message(e);
    let _ = out
        .send(Frame::message(Kind::Error, 0, request, &msg).last())
        .await;
}

/// The preface, `Hello`/`Welcome` and the login. On a connection handed
/// here (`resume`), the accepting node did the first two: the client's
/// `AuthStart` comes first. `attrs` gets the connection attributes the
/// client's `Hello` named.
#[allow(clippy::too_many_arguments)] // the connection's facts, and what it learns
async fn handshake<R: AsyncRead + Unpin>(
    fe: &NativeFrontend,
    limits: &Limits,
    reader: &mut Reader<R>,
    out: &Out,
    facts: &ConnFacts,
    connection_id: u64,
    resume: Option<&NativeResume>,
    attrs: &mut Vec<(String, String)>,
) -> Result<Greeted> {
    let compression = if let Some(r) = resume {
        attrs.clone_from(&r.attrs);
        r.compression()
    } else {
        let Ok(Some(preface)) = reader.preface().await else {
            return Ok(Greeted::Gone);
        };
        if let Err(e) = check_preface(&preface) {
            refuse(out, 0, &SprigError::from(e)).await;
            return Ok(Greeted::Gone);
        }
        let Some(f) = reader.expect(Kind::Hello).await? else {
            return Ok(Greeted::Gone);
        };
        let hello: Hello = f.decode()?;
        *attrs = client_attrs(&hello, fe.engine.frontend.current().max_connect_attrs);
        if hello.min_version > PROTOCOL_VERSION || hello.max_version < PROTOCOL_VERSION {
            let e = protocol_error(format!(
                "no common protocol version: the client speaks {}..={}, the server {PROTOCOL_VERSION}",
                hello.min_version, hello.max_version
            ));
            refuse(out, f.request, &e).await;
            return Ok(Greeted::Gone);
        }
        let compression = Compression::negotiate(&hello.compression, &limits.compression);
        let welcome = Welcome {
            version: PROTOCOL_VERSION,
            compression: compression.name().to_owned(),
            server_version: fe.server_version.clone(),
            mechanisms: facts.mechanisms().into_iter().map(str::to_owned).collect(),
            connection_id,
            max_frame_bytes: limits.max_frame_bytes,
            max_channels: u32::from(limits.max_channels),
            max_pipelined: u32::try_from(limits.max_pipelined).unwrap_or(u32::MAX),
            initial_window_bytes: limits.initial_window_bytes,
        };
        out.send(Frame::message(Kind::Welcome, 0, f.request, &welcome))
            .await?;
        compression
    };
    out.0
        .send(Outbound::Compression(compression))
        .await
        .map_err(|_| super::sink::gone())?;
    reader.codec.set_compression(compression);
    let Some(f) = reader.expect(Kind::AuthStart).await? else {
        return Ok(Greeted::Gone);
    };
    let start: AuthStart = f.decode()?;
    let mechanism = match start.mechanism.as_str() {
        SCRAM_SHA_256 => SCRAM_SHA_256,
        BEARER => BEARER,
        EXTERNAL => EXTERNAL,
        _ => "other",
    };
    let reads_copies = reader_login(attrs).is_some();
    if resume.is_none()
        && let Some((to, tenant)) = route(fe, facts, &start, reads_copies).await
    {
        // A driver that connects straight to the serving node is told
        // where that is instead (SE2497); with no address known, the login
        // is handed over as for any client.
        if super::layout::wants_redirect(attrs) && redirect(out, mechanism, f.request, to).await {
            return Ok(Greeted::Gone);
        }
        metrics::counter!("sprig_native_logins_total", "mechanism" => mechanism, "result" => "forwarded")
            .increment(1);
        let mut resume = NativeResume::new(limits, compression, connection_id, attrs.clone());
        resume.reader = reads_copies;
        return Ok(Greeted::Elsewhere(Elsewhere {
            to,
            tenant,
            auth_start: f,
            resume,
        }));
    }
    let logged_in = login(fe, reader, out, facts, &start, f.request).await;
    let result = match &logged_in {
        Ok(Some(_)) => "ok",
        Ok(None) => "abandoned",
        Err(_) => "refused",
    };
    metrics::counter!("sprig_native_logins_total", "mechanism" => mechanism, "result" => result)
        .increment(1);
    match logged_in {
        Ok(Some(p)) => Ok(Greeted::In(p)),
        Ok(None) => Ok(Greeted::Gone),
        Err(e) => {
            tracing::debug!(peer = %facts.peer, mechanism = %start.mechanism, error = %e, "native login refused");
            refuse(out, f.request, &e).await;
            Ok(Greeted::Gone)
        }
    }
}

/// Answers `AuthStart` (`request`) with 39502 naming node `to`'s native
/// listener, for a driver that connects there itself (SE2497). `false` when
/// the registry has no address for it: the login is handed over instead.
async fn redirect(out: &Out, mechanism: &'static str, request: u32, to: u64) -> bool {
    let addr = super::layout::node_addr(to).await;
    if addr.is_empty() {
        return false;
    }
    metrics::counter!("sprig_native_logins_total", "mechanism" => mechanism, "result" => "redirected")
        .increment(1);
    let e = SprigError::new(
        SprigCode::SessionMoved,
        format!("this tenant is served on another node: connect to {addr}"),
    );
    let mut msg = convert::error_message(&e);
    msg.leader = addr;
    let _ = out
        .send(Frame::message(Kind::Error, 0, request, &msg).last())
        .await;
    true
}

/// Runs the login `start` begins; sends `AuthOk` when it succeeds.
async fn login<R: AsyncRead + Unpin>(
    fe: &NativeFrontend,
    reader: &mut Reader<R>,
    out: &Out,
    facts: &ConnFacts,
    start: &AuthStart,
    request: u32,
) -> Result<Option<Principal>> {
    let offered = facts.mechanisms();
    let mech = start.mechanism.as_str();
    if !offered.contains(&mech) {
        return Err(if mech == BEARER {
            SprigError::standard(
                3159,
                *b"HY000",
                "BEARER needs TLS: a token isn't accepted over plain TCP from a non-loopback address",
            )
        } else {
            protocol_error(format!(
                "the login mechanism {mech:?} isn't offered here (offered: {})",
                offered.join(", ")
            ))
        });
    }
    let (principal, payload) = match mech {
        SCRAM_SHA_256 => {
            let mut server = ScramServer::new();
            let user = server
                .client_first(&start.payload)
                .map_err(|_| login::access_denied(&start.login))?;
            if !start.login.is_empty() && start.login != user {
                return Err(login::access_denied(&start.login));
            }
            let pending = fe.auth.scram(facts, &user).await;
            let first = server.server_first(pending.credential());
            out.send(Frame::message(
                Kind::AuthChallenge,
                0,
                request,
                &sprig_proto_native::messages::AuthChallenge { payload: first },
            ))
            .await?;
            let Some(f) = reader.expect(Kind::AuthResponse).await? else {
                return Ok(None);
            };
            let resp: AuthResponse = f.decode()?;
            let verified = server.client_final(&resp.payload);
            let principal = pending.finish(verified.is_ok()).await?;
            (principal, verified.unwrap_or_default())
        }
        BEARER => {
            let token = std::str::from_utf8(&start.payload)
                .map_err(|_| login::access_denied(&start.login))?;
            let tenant = start.login.split('.').next().filter(|t| !t.is_empty());
            (fe.auth.bearer(facts, tenant, token).await?, Vec::new())
        }
        EXTERNAL => {
            let name = if start.login.is_empty() {
                facts
                    .tls
                    .as_ref()
                    .and_then(|t| t.client_dn.as_ref())
                    .and_then(|d| login::common_name(&d.subject))
                    .ok_or_else(|| login::access_denied(""))?
            } else {
                start.login.clone()
            };
            (fe.auth.external(facts, &name).await?, Vec::new())
        }
        _ => return Err(protocol_error(format!("unknown login mechanism {mech:?}"))),
    };
    let ok = AuthOk {
        payload,
        tenant: principal.tenant_name.clone().unwrap_or_default(),
        user: principal.user.clone(),
        host: facts.peer.ip().to_string(),
    };
    out.send(Frame::message(Kind::AuthOk, 0, request, &ok))
        .await?;
    Ok(Some(principal))
}

/// A channel the connection has open.
struct Entry {
    tx: mpsc::Sender<Job>,
    ctl: Arc<Ctl>,
    generation: u64,
}

/// The logged-in connection's frame loop.
struct Mux {
    env: Arc<ChannelEnv>,
    /// A channel's session was closed for a reason that holds for the
    /// whole connection.
    closing: mpsc::UnboundedReceiver<SprigError>,
    channels: HashMap<u16, Entry>,
    next_generation: u64,
    ended: (mpsc::UnboundedSender<Ended>, mpsc::UnboundedReceiver<Ended>),
    /// The highest request id taken, for `Goaway`.
    last_request: u32,
    last_frame: Instant,
}

/// What a frame leaves the loop to do.
enum Flow {
    Go,
    /// The client said goodbye.
    Stop,
}

impl Mux {
    fn out(&self) -> &Out {
        &self.env.out
    }

    /// Reads frames until the connection ends. Whether the client is gone
    /// (`false`: the server is closing it, and its channels may finish).
    async fn run<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut Reader<R>,
        tasks: &mut JoinSet<()>,
        close_soon: &CancellationToken,
    ) -> bool {
        let idle = self.env.limits.idle_timeout;
        let mut check = tokio::time::interval(IDLE_CHECK.min(idle));
        check.tick().await;
        loop {
            tokio::select! {
                biased;
                () = close_soon.cancelled() => {
                    let e = SprigError::new(SprigCode::GatewayDraining, "the gateway is closing this connection; reconnect");
                    goaway(self.out(), &e, self.last_request).await;
                    return false;
                }
                Some(e) = self.closing.recv() => {
                    // A move names the node the client reconnects to.
                    let mut reason = convert::error_message(&e);
                    convert::hint_leader(&mut reason, self.env.principal.tenant.map(|t| t.0)).await;
                    send_goaway(self.out(), reason, self.last_request).await;
                    return false;
                }
                Some((ch, generation)) = self.ended.1.recv() => {
                    if self.channels.get(&ch).is_some_and(|e| e.generation == generation) {
                        self.channels.remove(&ch);
                    }
                }
                _ = check.tick() => {
                    let busy = self.channels.values().any(|e| e.ctl.in_flight() > 0);
                    if !busy && self.last_frame.elapsed() >= idle {
                        let e = SprigError::standard(4031, *b"HY000", "The client was disconnected by the server because of inactivity");
                        goaway(self.out(), &e, self.last_request).await;
                        return true;
                    }
                }
                r = reader.next() => {
                    self.last_frame = Instant::now();
                    let f = match r {
                        Ok(Some(f)) => f,
                        Ok(None) | Err(ReadError::Io) => return true,
                        Err(ReadError::Protocol(e)) => {
                            goaway(self.out(), &e.into(), self.last_request).await;
                            return true;
                        }
                    };
                    match self.frame(f, tasks).await {
                        Ok(Flow::Go) => {}
                        Ok(Flow::Stop) => return true,
                        Err(e) => {
                            goaway(self.out(), &e, self.last_request).await;
                            return true;
                        }
                    }
                }
            }
        }
    }

    async fn frame(&mut self, f: Frame, tasks: &mut JoinSet<()>) -> Result<Flow> {
        match (f.kind, f.channel) {
            (Kind::Request, 0) => {
                let req: Request = f.decode()?;
                match req.body {
                    Some(request::Body::OpenChannel(o)) => self.open(o, f.request, tasks).await,
                    Some(request::Body::CloseChannel(c)) => self.close(c.channel, f.request).await,
                    Some(request::Body::Sql(_)) => {
                        let e = protocol_error(
                            "SQL runs on a channel: open one with open_channel first",
                        );
                        refuse(self.out(), f.request, &e).await;
                    }
                    Some(request::Body::Layout(_)) => {
                        let tenant = self.env.principal.tenant.map(|t| t.0);
                        let l = super::layout::layout(tenant).await;
                        self.out()
                            .send(Frame::message(Kind::LAYOUT, 0, f.request, &l).last())
                            .await?;
                    }
                    None => {
                        refuse(
                            self.out(),
                            f.request,
                            &protocol_error("a request without a body"),
                        )
                        .await;
                    }
                }
            }
            (Kind::Request, ch) => {
                let req: Request = f.decode()?;
                self.request(ch, f.request, req).await?;
            }
            (Kind::Cancel, ch) => {
                if let Some(e) = self.channels.get(&ch) {
                    e.ctl.cancel(f.request);
                }
            }
            (Kind::Credit, ch) => {
                let c: Credit = f.decode()?;
                if let Some(e) = self.channels.get(&ch) {
                    e.ctl.window.credit(f.request, c.bytes);
                }
            }
            (Kind::Ping, ch) => {
                let p: Ping = f.decode()?;
                self.out()
                    .send(Frame::message(Kind::Pong, ch, f.request, &p))
                    .await?;
            }
            (Kind::Pong | Kind::Optional(_), _) => {}
            (Kind::Goaway, _) => return Ok(Flow::Stop),
            (k, _) => {
                return Err(protocol_error(format!(
                    "a client doesn't send {} frames",
                    k.name()
                )));
            }
        }
        Ok(Flow::Go)
    }

    async fn open(&mut self, o: OpenChannel, request: u32, tasks: &mut JoinSet<()>) {
        let max = self.env.limits.max_channels;
        let ch = match u16::try_from(o.channel) {
            Ok(c) if c >= 1 && c <= max => c,
            _ => {
                let e = protocol_error(format!("channel {} isn't in 1..={max}", o.channel));
                refuse(self.out(), request, &e).await;
                return;
            }
        };
        if self.channels.contains_key(&ch) {
            let e = protocol_error(format!("channel {ch} is open already"));
            refuse(self.out(), request, &e).await;
            return;
        }
        let (tx, rx) = mpsc::channel(self.env.limits.max_pipelined.max(1));
        let ctl = Arc::new(Ctl::default());
        self.next_generation += 1;
        let generation = self.next_generation;
        self.channels.insert(
            ch,
            Entry {
                tx,
                ctl: Arc::clone(&ctl),
                generation,
            },
        );
        tasks.spawn(channel::run(
            Arc::clone(&self.env),
            ch,
            generation,
            o,
            request,
            ctl,
            rx,
            self.ended.0.clone(),
        ));
    }

    async fn close(&mut self, ch: u32, request: u32) {
        let entry = u16::try_from(ch)
            .ok()
            .and_then(|c| self.channels.remove(&c));
        // The task answers once its queue has run out.
        if let Some(e) = entry {
            e.ctl.closing(request);
        } else {
            let e = protocol_error(format!("channel {ch} isn't open"));
            refuse(self.out(), request, &e).await;
        }
    }

    async fn request(&mut self, ch: u16, id: u32, req: Request) -> Result<()> {
        let out = self.out().clone();
        let answer = |e: SprigError| {
            let out = out.clone();
            async move {
                let msg = convert::error_message(&e);
                out.send(Frame::message(Kind::Error, ch, id, &msg).last())
                    .await
            }
        };
        let Some((tx, ctl)) = self
            .channels
            .get(&ch)
            .map(|e| (e.tx.clone(), Arc::clone(&e.ctl)))
        else {
            return answer(protocol_error(format!("channel {ch} isn't open"))).await;
        };
        let max = self.env.limits.max_pipelined;
        match ctl.admit(id, max) {
            Ok(()) => {}
            Err(Refusal::Duplicate) => {
                return Err(protocol_error(format!(
                    "request {id} is already in flight on channel {ch}"
                )));
            }
            Err(Refusal::Full) => {
                return answer(protocol_error(format!(
                    "channel {ch} has {max} requests in flight already (native.max_pipelined)"
                )))
                .await;
            }
        }
        self.last_request = self.last_request.max(id);
        if tx.try_send(Job { id, req }).is_err() {
            ctl.forget(id);
            return answer(protocol_error(format!("channel {ch} is closing"))).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod handoff_tests {
    use super::*;

    #[test]
    fn the_resume_keeps_what_welcome_promised() {
        let promised = Limits {
            max_frame_bytes: 1 << 20,
            max_channels: 8,
            max_pipelined: 4,
            initial_window_bytes: 4096,
            ..Limits::default()
        };
        let attrs = vec![("_client_name".to_owned(), "t".to_owned())];
        let r = NativeResume::new(&promised, Compression::Zstd, 42, attrs);
        let back: NativeResume = serde_json::from_str(&serde_json::to_string(&r).unwrap()).unwrap();
        assert_eq!(back, r);
        assert_eq!(back.connection_id, 42);
        assert_eq!(back.compression(), Compression::Zstd);
        let mut here = Limits::default();
        back.apply(&mut here);
        assert_eq!(
            (
                here.max_frame_bytes,
                here.max_channels,
                here.max_pipelined,
                here.initial_window_bytes
            ),
            (1 << 20, 8, 4, 4096)
        );
        assert_eq!(
            here.batch_rows,
            Limits::default().batch_rows,
            "not promised: the serving node's own"
        );
        let plain = NativeResume::new(&promised, Compression::None, 1, Vec::new());
        assert_eq!(plain.compression(), Compression::None);
        // A resume from a node that sent no attributes still reads.
        let mut old = serde_json::to_value(&plain).unwrap();
        assert!(old.get("attrs").is_none());
        old.as_object_mut().unwrap().remove("attrs");
        let back: NativeResume = serde_json::from_value(old).unwrap();
        assert!(back.attrs.is_empty());
    }

    #[test]
    fn a_reader_login_says_so_in_its_resume() {
        let attrs = vec![
            ("_client_name".to_owned(), "t".to_owned()),
            ("sprig_read_from".to_owned(), "follower".to_owned()),
        ];
        assert!(reader_login(&attrs).is_some());
        assert!(reader_login(&attrs[..1]).is_none());
        let nearest = vec![("SPRIG_READ_FROM".to_owned(), "nearest".to_owned())];
        assert!(reader_login(&nearest).is_some());
        let leader = vec![("sprig_read_from".to_owned(), "leader".to_owned())];
        assert!(reader_login(&leader).is_none());
        let mut r = NativeResume::new(&Limits::default(), Compression::None, 1, attrs);
        let plain = serde_json::to_string(&r).unwrap();
        assert!(!plain.contains("\"reader\""), "{plain}");
        r.reader = true;
        // The serving node's hand-off service reads `"reader": true` by name.
        let json = serde_json::to_string(&r).unwrap();
        assert!(json.contains("\"reader\":true"), "{json}");
        let back: NativeResume = serde_json::from_str(&json).unwrap();
        assert!(back.reader);
        let old: NativeResume = serde_json::from_str(&plain).unwrap();
        assert!(!old.reader);
    }

    #[test]
    fn hello_names_the_driver_and_its_attributes() {
        let hello = Hello {
            driver_name: "sprig-driver-rust".into(),
            driver_version: "0.1.0".into(),
            attributes: [
                ("program_name".to_owned(), "billing".to_owned()),
                ("_client_name".to_owned(), "spoof".to_owned()),
                ("host".to_owned(), "app-7".to_owned()),
            ]
            .into_iter()
            .collect(),
            ..Hello::default()
        };
        let pairs = |v: &[(String, String)]| {
            v.iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        assert_eq!(
            pairs(&client_attrs(&hello, 1024)),
            "_client_name=sprig-driver-rust,_client_version=0.1.0,host=app-7,program_name=billing"
        );
        // Over the limit: the rest is left out, in order.
        assert_eq!(
            pairs(&client_attrs(&hello, 40)),
            "_client_name=sprig-driver-rust,host=app-7"
        );
        assert!(client_attrs(&Hello::default(), 1024).is_empty());
    }

    #[test]
    fn the_login_name_names_the_tenant() {
        let facts = ConnFacts {
            peer: "127.0.0.1:5000".parse().unwrap(),
            tls: None,
        };
        let start = |mechanism: &str, login: &str, payload: &[u8]| AuthStart {
            mechanism: mechanism.to_owned(),
            login: login.to_owned(),
            payload: payload.to_vec(),
        };
        let name = |s: AuthStart| login_name(&facts, &s);
        assert_eq!(
            name(start(SCRAM_SHA_256, "acme.ann", b"")).as_deref(),
            Some("acme.ann")
        );
        assert_eq!(
            name(start(SCRAM_SHA_256, "", b"n,,n=acme.ann,r=abcdef")).as_deref(),
            Some("acme.ann")
        );
        assert_eq!(
            name(start(BEARER, "acme", b"t")).as_deref(),
            Some("acme.token")
        );
        assert_eq!(
            name(start(BEARER, "acme.bob", b"t")).as_deref(),
            Some("acme.bob")
        );
        assert_eq!(name(start(BEARER, "", b"t")).as_deref(), Some("token"));
        assert_eq!(
            name(start(EXTERNAL, "acme.cert", b"")).as_deref(),
            Some("acme.cert")
        );
        assert_eq!(name(start(EXTERNAL, "", b"")), None, "no certificate");
        assert_eq!(name(start("PLAIN", "acme.ann", b"")), None);
    }
}
