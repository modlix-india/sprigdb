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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use sprig_common::{CancellationToken, Result, SprigCode, SprigError};
use sprig_proto_mongo::scram::ScramServer;
use sprig_proto_native::ProtocolError;
use sprig_proto_native::frame::{Compression, Frame, FrameCodec, Kind, check_preface};
use sprig_proto_native::messages::{
    AuthOk, AuthResponse, AuthStart, Credit, Goaway, Hello, OpenChannel, Ping, Request, Welcome,
    request,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::channel::{self, ChannelEnv, Ctl, Ended, Job, Refusal};
use super::convert;
use super::login::{self, BEARER, ConnFacts, EXTERNAL, SCRAM_SHA_256};
use super::sink::{Out, Outbound};
use super::{Limits, NativeFrontend, PROTOCOL_VERSION};
use crate::frontend::{ClientConn, MaybeTls};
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
async fn write_loop<W: AsyncWrite + Unpin>(
    mut wr: W,
    mut rx: mpsc::Receiver<Outbound>,
    mut codec: FrameCodec,
    stop: CancellationToken,
) {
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
        let mut next = Some(m);
        while let Some(m) = next.take() {
            match m {
                Outbound::Frame(f) => {
                    if let Err(e) = codec.encode(&f, &mut buf) {
                        tracing::debug!(error = %e, "a native frame didn't encode; closing");
                        let _ = wr.shutdown().await;
                        return;
                    }
                }
                Outbound::Compression(c) => codec.set_compression(c),
            }
            if buf.len() < WRITE_CHUNK {
                next = rx.try_recv().ok();
            }
        }
        if wr.write_all(&buf).await.is_err() || wr.flush().await.is_err() {
            return;
        }
        bytes_out.increment(buf.len() as u64);
        buf.clear();
    }
    let _ = wr.shutdown().await;
}

/// Ends the connection's tasks when the connection's future is dropped
/// (a listener retiring it by force).
struct Tasks {
    writer: Option<tokio::task::JoinHandle<()>>,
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
    let ClientConn {
        stream,
        peer,
        listener,
        generation,
        close_soon,
        ..
    } = conn;
    let handshake_timeout = listener.handshake_timeout;
    let (rd, wr) = tokio::io::split::<MaybeTls<tokio::net::TcpStream>>(stream);
    let limits = fe.limits();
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
    let connection_id = fe.next_connection_id();
    let logged_in = tokio::time::timeout(
        handshake_timeout,
        handshake(fe, &limits, &mut reader, &out, &facts, connection_id),
    )
    .await;
    let principal = match logged_in {
        Ok(Ok(Some(p))) => p,
        Ok(Ok(None)) => return finish(tasks, out).await,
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
    let env = Arc::new(ChannelEnv {
        engine: Arc::clone(&fe.engine),
        out: out.clone(),
        limits,
        principal,
        listener: listener.name,
        generation,
        peer,
        tls,
    });
    let mut mux = Mux {
        env,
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
    let reason = convert::error_message(e);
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

/// The preface, `Hello`/`Welcome` and the login. `Ok(None)`: the client
/// left or was refused (its error already sent).
async fn handshake<R: AsyncRead + Unpin>(
    fe: &NativeFrontend,
    limits: &Limits,
    reader: &mut Reader<R>,
    out: &Out,
    facts: &ConnFacts,
    connection_id: u64,
) -> Result<Option<Principal>> {
    let Ok(Some(preface)) = reader.preface().await else {
        return Ok(None);
    };
    if let Err(e) = check_preface(&preface) {
        refuse(out, 0, &SprigError::from(e)).await;
        return Ok(None);
    }
    let Some(f) = reader.expect(Kind::Hello).await? else {
        return Ok(None);
    };
    let hello: Hello = f.decode()?;
    if hello.min_version > PROTOCOL_VERSION || hello.max_version < PROTOCOL_VERSION {
        let e = protocol_error(format!(
            "no common protocol version: the client speaks {}..={}, the server {PROTOCOL_VERSION}",
            hello.min_version, hello.max_version
        ));
        refuse(out, f.request, &e).await;
        return Ok(None);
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
    out.0
        .send(Outbound::Compression(compression))
        .await
        .map_err(|_| super::sink::gone())?;
    reader.codec.set_compression(compression);
    let Some(f) = reader.expect(Kind::AuthStart).await? else {
        return Ok(None);
    };
    let start: AuthStart = f.decode()?;
    let mechanism = match start.mechanism.as_str() {
        SCRAM_SHA_256 => SCRAM_SHA_256,
        BEARER => BEARER,
        EXTERNAL => EXTERNAL,
        _ => "other",
    };
    let logged_in = login(fe, reader, out, facts, &start, f.request).await;
    let result = match &logged_in {
        Ok(Some(_)) => "ok",
        Ok(None) => "abandoned",
        Err(_) => "refused",
    };
    metrics::counter!("sprig_native_logins_total", "mechanism" => mechanism, "result" => result)
        .increment(1);
    match logged_in {
        Ok(Some(p)) => Ok(Some(p)),
        Ok(None) => Ok(None),
        Err(e) => {
            tracing::debug!(peer = %facts.peer, mechanism = %start.mechanism, error = %e, "native login refused");
            refuse(out, f.request, &e).await;
            Ok(None)
        }
    }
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
