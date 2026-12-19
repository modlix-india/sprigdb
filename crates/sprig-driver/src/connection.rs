//! One connection: its handshake and login, then a reader task that routes
//! each frame to the request waiting for it and a writer task that sends
//! the queued frames.
//!
//! ```text
//! caller                     writer task          reader task
//! request(ch, frame) ->      encode, write        decode a frame:
//!   route (ch, id) -> rx                            Goaway: close, fail all
//!   await rx                                        Ping: queue Pong
//!                                                   Error on (ch, 0): the
//!                                                     session ended
//!                                                   else: to route (ch, id)
//! ```
//!
//! A third task watches the socket's liveness (`Config::liveness_timeout`):
//! while a request waits and nothing has been read for half the timeout it
//! sends a `Ping`; after the whole timeout with nothing read it closes the
//! connection as silent (a frozen node, or a network cut that sends no RST).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use sprig_proto_mongo::scram::ScramClient;
use sprig_proto_native::frame::{Compression, Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{
    AuthChallenge, AuthOk, AuthResponse, AuthStart, Goaway, Hello, Layout, LayoutRequest, Ping,
    Request, Welcome, request,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::{Config, Login, Tls};
use crate::error::{Error, Result, ServerError};
use crate::halves::{ReadHalf, Stream, WriteHalf};
use crate::session::Session;

/// The protocol version this driver speaks.
const PROTOCOL_VERSION: u32 = 1;

pub(crate) trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

/// What the server said about itself in `Welcome`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerInfo {
    /// The protocol version in use.
    pub version: u32,
    /// The server's version string.
    pub server_version: String,
    /// The connection's id (`SHOW PROCESSLIST`).
    pub connection_id: u64,
    /// The body codec in use.
    pub compression: Compression,
    /// The largest frame body, both ways.
    pub max_frame_bytes: u32,
    /// Sessions (channels) this connection may have open.
    pub max_channels: u32,
    /// Requests in flight per session.
    pub max_pipelined: u32,
    /// Bytes of a result the server sends before the first `Credit`.
    pub initial_window_bytes: u32,
}

/// Who the server logged in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoggedIn {
    /// The tenant.
    pub tenant: String,
    /// The user.
    pub user: String,
    /// The client address the server saw.
    pub host: String,
}

/// A frame for the writer.
enum Out {
    Frame(Frame),
    /// Say `Goaway` and close the stream.
    Close,
}

/// The state the tasks, the connection and its sessions share.
pub(crate) struct Shared {
    out: mpsc::UnboundedSender<Out>,
    routes: Mutex<HashMap<(u16, u32), mpsc::UnboundedSender<Frame>>>,
    /// Channels whose session ended, with why.
    ended: Mutex<HashMap<u16, ServerError>>,
    /// Whether the connection closed, and why.
    closed: Mutex<State>,
    next_request: AtomicU32,
    /// Channels in use; index = channel number.
    channels: Mutex<Vec<bool>>,
    pub(crate) info: ServerInfo,
    /// When the connection was made: the clock `quiet_since` counts from.
    born: Instant,
    /// Milliseconds after `born` of the last bytes read, or of the first
    /// request sent onto a socket with nothing waiting (a quiet socket's
    /// silence starts when it is asked something).
    quiet_since: AtomicU64,
    /// Closed by the liveness check: the server answered nothing in time.
    silent: AtomicBool,
    /// Milliseconds after `born` of that close (`u64::MAX`: none), so the
    /// cluster dates the node's silence from it, not from when it looks.
    silent_ms: AtomicU64,
}

/// A connection's state.
#[derive(Debug, Clone)]
enum State {
    Open,
    /// Closed: the reason, if the server gave one.
    Closed(Option<ServerError>),
}

impl State {
    fn reason(&self) -> Option<ServerError> {
        match self {
            Self::Open => None,
            Self::Closed(r) => r.clone(),
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    fn new(out: mpsc::UnboundedSender<Out>, info: ServerInfo) -> Self {
        let slots = usize::try_from(info.max_channels).unwrap_or(64) + 1;
        let mut channels = vec![false; slots];
        channels[0] = true;
        Self {
            out,
            routes: Mutex::new(HashMap::new()),
            ended: Mutex::new(HashMap::new()),
            closed: Mutex::new(State::Open),
            next_request: AtomicU32::new(1),
            channels: Mutex::new(channels),
            info,
            born: Instant::now(),
            quiet_since: AtomicU64::new(0),
            silent: AtomicBool::new(false),
            silent_ms: AtomicU64::new(u64::MAX),
        }
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.born.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// The socket answered something (or was just asked something).
    fn heard(&self) {
        self.quiet_since.store(self.now_ms(), Ordering::Relaxed);
    }

    /// How long nothing has been read while a request waited.
    fn quiet_for(&self) -> Duration {
        Duration::from_millis(
            self.now_ms()
                .saturating_sub(self.quiet_since.load(Ordering::Relaxed)),
        )
    }

    /// Whether the liveness check closed the connection.
    pub(crate) fn is_silent(&self) -> bool {
        self.silent.load(Ordering::Acquire)
    }

    /// Closes the connection as silent (2013 `NO_ANSWER`, retryable): its
    /// waiting requests fail at once.
    fn close_silent(&self, message: String) {
        self.silent_ms.store(self.now_ms(), Ordering::Release);
        self.silent.store(true, Ordering::Release);
        self.close(Some(ServerError {
            code: 2013,
            name: "NO_ANSWER".into(),
            sqlstate: "08S01".into(),
            message,
            retryable: true,
            retry_after_ms: 0,
            leader: String::new(),
        }));
        let _ = self.out.send(Out::Close);
    }

    /// The error for a request whose route went away.
    pub(crate) fn why_gone(&self, channel: u16) -> Error {
        if let Some(e) = lock(&self.ended).get(&channel) {
            return Error::SessionEnded(e.clone());
        }
        Error::Closed(lock(&self.closed).reason())
    }

    pub(crate) fn is_closed(&self) -> bool {
        matches!(*lock(&self.closed), State::Closed(_))
    }

    /// Whether a request on `channel` still waits for its last frame (also
    /// one whose caller stopped waiting).
    pub(crate) fn pending(&self, channel: u16) -> bool {
        lock(&self.routes).keys().any(|(ch, _)| *ch == channel)
    }

    /// Whether the session on `channel` ended (killed, or its tenant
    /// moved).
    pub(crate) fn channel_ended(&self, channel: u16) -> bool {
        lock(&self.ended).contains_key(&channel)
    }

    /// Sends `frame`'s body as a new request on `channel`; frames answering
    /// it arrive on the returned receiver, which ends after the last one.
    pub(crate) fn request(
        &self,
        channel: u16,
        kind: Kind,
        body: &impl prost::Message,
    ) -> Result<(u32, mpsc::UnboundedReceiver<Frame>)> {
        let mut id = self.next_request.fetch_add(1, Ordering::Relaxed);
        if id == 0 {
            id = self.next_request.fetch_add(1, Ordering::Relaxed);
        }
        let (tx, rx) = mpsc::unbounded_channel();
        {
            let mut routes = lock(&self.routes);
            if routes.is_empty() {
                // Silence counts from now, not from the last answer.
                self.heard();
            }
            routes.insert((channel, id), tx);
        }
        if self.is_closed() || lock(&self.ended).contains_key(&channel) {
            lock(&self.routes).remove(&(channel, id));
            return Err(self.why_gone(channel));
        }
        self.send(Frame::message(kind, channel, id, body))?;
        Ok((id, rx))
    }

    /// Queues a frame that expects no answer.
    pub(crate) fn send(&self, f: Frame) -> Result<()> {
        self.out
            .send(Out::Frame(f))
            .map_err(|_| Error::Closed(lock(&self.closed).reason()))
    }

    /// The lowest free channel number, now taken.
    pub(crate) fn take_channel(&self) -> Result<u16> {
        let mut ch = lock(&self.channels);
        let free = ch.iter().position(|used| !used).ok_or_else(|| {
            Error::Config(format!(
                "all {} sessions of this connection are open",
                self.info.max_channels
            ))
        })?;
        ch[free] = true;
        u16::try_from(free).map_err(|_| Error::Protocol("channel number over 65535".into()))
    }

    pub(crate) fn free_channel(&self, channel: u16) {
        lock(&self.ended).remove(&channel);
        if let Some(slot) = lock(&self.channels).get_mut(usize::from(channel)) {
            *slot = false;
        }
    }

    fn route(&self, f: Frame) {
        let key = (f.channel, f.request);
        let mut routes = lock(&self.routes);
        let last = f.last;
        if let Some(tx) = routes.get(&key) {
            let _ = tx.send(f);
        }
        if last {
            routes.remove(&key);
        }
    }

    /// The session on `channel` ended: its waiting requests fail.
    fn end_channel(&self, channel: u16, e: ServerError) {
        lock(&self.ended).insert(channel, e);
        lock(&self.routes).retain(|(ch, _), _| *ch != channel);
    }

    /// The connection closed: every waiting request fails.
    fn close(&self, reason: Option<ServerError>) {
        let mut closed = lock(&self.closed);
        if matches!(*closed, State::Open) {
            *closed = State::Closed(reason);
        }
        drop(closed);
        lock(&self.routes).clear();
    }
}

/// A connection to a SprigDB native listener. Open sessions on it with
/// [`Connection::session`]; each runs its statements in order, and sessions
/// run side by side.
///
/// Its reader and writer tasks run on the runtime that called
/// [`Connection::connect`], which must keep running while the connection
/// is used: a connection made inside a short `block_on` (a thread's own
/// runtime, a test's) stops serving requests when that runtime stops. A
/// [`Pool`](crate::Pool) connects on the runtime it was made on instead.
/// When a task stops before the connection closes (its runtime shut down),
/// the connection closes: waiting requests fail with [`Error::Closed`].
pub struct Connection {
    shared: Arc<Shared>,
    logged_in: LoggedIn,
    /// The seed address the connection reached.
    addr: String,
    reader: JoinHandle<()>,
    writer: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("info", &self.shared.info)
            .field("logged_in", &self.logged_in)
            .finish_non_exhaustive()
    }
}

impl Connection {
    /// Connects, negotiates and logs in.
    ///
    /// # Errors
    /// [`Error::Server`] for a refused login (1045 and the policy's other
    /// errors); [`Error::Io`], [`Error::Tls`] and [`Error::Timeout`] when
    /// the listener can't be reached; [`Error::Config`] for a login the
    /// server doesn't offer on this connection.
    ///
    /// With several seed addresses (`Config::addr` separated by commas),
    /// each is tried in turn, each within `connect_timeout`, until one
    /// logs in; a refused login (a server error other than a retryable one)
    /// ends the attempt at once. The last address's error is returned.
    pub async fn connect(cfg: &Config) -> Result<Self> {
        let seeds = cfg.seeds();
        let mut last = Error::Config("no address to connect to".into());
        for addr in &seeds {
            match tokio::time::timeout(cfg.connect_timeout, Self::open(cfg, addr)).await {
                Ok(Ok(c)) => return Ok(c),
                Ok(Err(e)) => {
                    if matches!(&e, Error::Server(se) if !se.retryable)
                        || matches!(e, Error::Config(_) | Error::Protocol(_))
                    {
                        return Err(e);
                    }
                    last = e;
                }
                Err(_) => last = Error::Timeout("connecting and logging in"),
            }
        }
        Err(last)
    }

    async fn open(cfg: &Config, addr: &str) -> Result<Self> {
        let tcp = TcpStream::connect(addr).await?;
        let _ = tcp.set_nodelay(true);
        let mut stream = match &cfg.tls {
            Tls::Off => Stream::Plain(tcp),
            Tls::Required { .. } => Stream::Tls(crate::tls::connect(cfg, addr, tcp).await?),
        };
        let mut hs = Handshake {
            buf: BytesMut::with_capacity(8 * 1024),
            codec: FrameCodec::default(),
        };
        stream.write_all(&PREFACE).await?;
        let hello = Hello {
            min_version: PROTOCOL_VERSION,
            max_version: PROTOCOL_VERSION,
            compression: cfg
                .compression
                .iter()
                .map(|c| c.name().to_owned())
                .collect(),
            driver_name: "sprig-driver-rust".into(),
            driver_version: env!("CARGO_PKG_VERSION").into(),
            attributes: cfg
                .application
                .iter()
                .map(|a| ("application".to_owned(), a.clone()))
                .chain(cfg.attributes.iter().cloned())
                .collect(),
        };
        hs.send(&mut stream, &Frame::message(Kind::Hello, 0, 1, &hello))
            .await?;
        let f = hs.expect(&mut stream, Kind::Welcome).await?;
        let w: Welcome = f.decode()?;
        let compression = Compression::from_name(&w.compression).unwrap_or_default();
        let info = ServerInfo {
            version: w.version,
            server_version: w.server_version.clone(),
            connection_id: w.connection_id,
            compression,
            max_frame_bytes: w.max_frame_bytes,
            max_channels: w.max_channels,
            max_pipelined: w.max_pipelined,
            initial_window_bytes: w.initial_window_bytes,
        };
        hs.codec = FrameCodec::new(w.max_frame_bytes.max(1 << 20));
        hs.codec.set_compression(compression);
        let logged_in = login(&mut stream, &mut hs, cfg, &w.mechanisms).await?;

        let (rd, wr) = stream.split();
        let (out, rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared::new(out, info));
        let writer = tokio::spawn(write_loop(
            wr,
            rx,
            hs.codec.clone(),
            CloseOnDrop(Arc::downgrade(&shared)),
        ));
        let reader = tokio::spawn(read_loop(
            rd,
            hs.buf,
            hs.codec,
            Arc::clone(&shared),
            CloseOnDrop(Arc::downgrade(&shared)),
        ));
        if !cfg.liveness_timeout.is_zero() {
            tokio::spawn(watch(Arc::downgrade(&shared), cfg.liveness_timeout));
        }
        Ok(Self {
            shared,
            logged_in,
            addr: addr.to_owned(),
            reader,
            writer: Some(writer),
        })
    }

    /// Opens a session (a channel), with `database` as its current database
    /// (`USE`) when given.
    ///
    /// # Errors
    /// The server's refusal (an unknown database: 1049; no privilege on
    /// it: 1044), [`Error::Closed`], or [`Error::Config`] when every
    /// channel is in use.
    pub async fn session(&self, database: Option<&str>) -> Result<Session> {
        Session::open(Arc::clone(&self.shared), database).await
    }

    /// What the server said in `Welcome`.
    #[must_use]
    pub fn server(&self) -> &ServerInfo {
        &self.shared.info
    }

    /// Who the server logged in.
    #[must_use]
    pub fn logged_in(&self) -> &LoggedIn {
        &self.logged_in
    }

    /// The address the connection reached (one of the seeds).
    #[must_use]
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Sessions (channels) open on the connection now.
    #[must_use]
    pub fn open_sessions(&self) -> usize {
        lock(&self.shared.channels)
            .iter()
            .skip(1)
            .filter(|used| **used)
            .count()
    }

    /// Requests sent so far (a counter that wraps): how busy the
    /// connection's one reader is.
    pub(crate) fn requests_sent(&self) -> u32 {
        self.shared.next_request.load(Ordering::Relaxed)
    }

    /// Where the tenant's data is served, as the server knows it now
    /// (SE2496). `None` from a server that doesn't answer layout requests.
    ///
    /// # Errors
    /// [`Error::Closed`] once the connection is closed.
    pub async fn layout(&self) -> Result<Option<Layout>> {
        let req = Request {
            body: Some(request::Body::Layout(LayoutRequest {})),
            ..Request::default()
        };
        let (_, mut rx) = self.shared.request(0, Kind::Request, &req)?;
        let f = rx.recv().await.ok_or_else(|| self.shared.why_gone(0))?;
        match f.kind {
            k if k == Kind::LAYOUT => Ok(Some(f.decode()?)),
            // An older server: a request it can't read.
            Kind::Error => Ok(None),
            k => Err(Error::Protocol(format!("layout answered {}", k.name()))),
        }
    }

    /// Whether the connection is closed (by `Goaway`, the network, or
    /// [`Connection::close`]); open a new one to go on.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.is_closed()
    }

    /// Whether the connection was closed by the liveness check
    /// (`Config::liveness_timeout`): the server answered nothing, not even a
    /// `Ping`, while a request waited.
    #[must_use]
    pub fn is_silent(&self) -> bool {
        self.shared.is_silent()
    }

    /// When the connection was closed as silent, if it was.
    pub(crate) fn silent_since(&self) -> Option<Instant> {
        let ms = self.shared.silent_ms.load(Ordering::Acquire);
        (ms != u64::MAX).then(|| self.shared.born + Duration::from_millis(ms))
    }

    /// Closes the connection as silent because another socket to the same
    /// node answered nothing: the node is frozen or cut off, so the sessions
    /// here fail over now instead of after their own liveness timeout.
    pub(crate) fn abandon(&self) {
        if !self.shared.is_closed() {
            self.shared.close_silent(
                "another socket to this node answered nothing within the liveness timeout: \
                 the connection is closed"
                    .into(),
            );
        }
    }

    /// Why the connection closed, if the server said.
    #[must_use]
    pub fn close_reason(&self) -> Option<ServerError> {
        lock(&self.shared.closed).reason()
    }

    /// Round trip to the server and back.
    ///
    /// # Errors
    /// [`Error::Closed`] once the connection is closed.
    pub async fn ping(&self) -> Result<Duration> {
        let start = Instant::now();
        let (_, mut rx) = self.shared.request(0, Kind::Ping, &Ping { value: 1 })?;
        match rx.recv().await {
            Some(_) => Ok(start.elapsed()),
            None => Err(self.shared.why_gone(0)),
        }
    }

    /// Says goodbye (`Goaway`) and closes the connection. Requests still
    /// waiting fail with [`Error::Closed`].
    pub async fn close(mut self) {
        let _ = self.shared.out.send(Out::Close);
        self.shared.close(None);
        if let Some(w) = self.writer.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), w).await;
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let _ = self.shared.out.send(Out::Close);
        self.shared.close(None);
        self.reader.abort();
        // The writer sends Goaway and stops by itself.
    }
}

/// The frames before the tasks start: written and read in turn.
struct Handshake {
    buf: BytesMut,
    codec: FrameCodec,
}

impl Handshake {
    async fn send(&mut self, s: &mut Stream, f: &Frame) -> Result<()> {
        let mut b = BytesMut::new();
        self.codec.encode(f, &mut b)?;
        s.write_all(&b).await?;
        s.flush().await?;
        Ok(())
    }

    async fn frame(&mut self, s: &mut Stream) -> Result<Frame> {
        loop {
            if let Some(f) = self.codec.decode(&mut self.buf)? {
                return Ok(f);
            }
            if s.read_buf(&mut self.buf).await? == 0 {
                return Err(Error::Closed(None));
            }
        }
    }

    /// The next frame, which must be `kind` (an `Error` is the server's
    /// refusal).
    async fn expect(&mut self, s: &mut Stream, kind: Kind) -> Result<Frame> {
        let f = self.frame(s).await?;
        if f.kind == kind {
            return Ok(f);
        }
        Err(unexpected(&f, kind))
    }
}

fn unexpected(f: &Frame, wanted: Kind) -> Error {
    match f.kind {
        Kind::Error => match f.decode::<sprig_proto_native::messages::Error>() {
            Ok(e) => Error::Server(e.into()),
            Err(e) => e.into(),
        },
        Kind::Goaway => Error::Closed(
            f.decode::<Goaway>()
                .ok()
                .and_then(|g| g.reason)
                .map(ServerError::from),
        ),
        k => Error::Protocol(format!("expected {}, got {}", wanted.name(), k.name())),
    }
}

fn nonce() -> String {
    use base64::Engine as _;
    let mut b = [0u8; 18];
    let _ = getrandom::fill(&mut b);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
}

/// The login `cfg` names, over the frames after `Welcome`.
async fn login(
    s: &mut Stream,
    hs: &mut Handshake,
    cfg: &Config,
    offered: &[String],
) -> Result<LoggedIn> {
    let (mechanism, login, payload) = match &cfg.login {
        Login::Password { user, .. } => ("SCRAM-SHA-256", user.clone(), Vec::new()),
        Login::Token { login, token } => ("BEARER", login.clone(), token.as_bytes().to_vec()),
        Login::Certificate { login } => ("EXTERNAL", login.clone(), Vec::new()),
    };
    if !offered.iter().any(|m| m == mechanism) {
        return Err(Error::Config(format!(
            "the server doesn't offer {mechanism} on this connection (offered: {}){}",
            offered.join(", "),
            if mechanism == "BEARER" {
                "; a token needs TLS or a loopback address"
            } else {
                ""
            }
        )));
    }
    let ok = if let Login::Password { user, password } = &cfg.login {
        let mut scram = ScramClient::new(user, password.as_bytes(), &nonce());
        let start = AuthStart {
            mechanism: mechanism.into(),
            login,
            payload: scram.first(),
        };
        hs.send(s, &Frame::message(Kind::AuthStart, 0, 2, &start))
            .await?;
        let c = hs.expect(s, Kind::AuthChallenge).await?;
        let challenge: AuthChallenge = c.decode()?;
        let fin = scram
            .finish(&challenge.payload)
            .map_err(|e| Error::Protocol(format!("SCRAM: {e}")))?;
        hs.send(
            s,
            &Frame::message(Kind::AuthResponse, 0, 2, &AuthResponse { payload: fin }),
        )
        .await?;
        let f = hs.expect(s, Kind::AuthOk).await?;
        let ok: AuthOk = f.decode()?;
        if !scram.verify(&ok.payload) {
            return Err(Error::Protocol(
                "the server didn't prove it knows the account's password".into(),
            ));
        }
        ok
    } else {
        let start = AuthStart {
            mechanism: mechanism.into(),
            login,
            payload,
        };
        hs.send(s, &Frame::message(Kind::AuthStart, 0, 2, &start))
            .await?;
        hs.expect(s, Kind::AuthOk).await?.decode()?
    };
    Ok(LoggedIn {
        tenant: ok.tenant,
        user: ok.user,
        host: ok.host,
    })
}

/// Held by each connection task: when the task ends, however it ends (a
/// write failed, or the task was dropped unfinished because its runtime
/// shut down), the connection closes, so requests waiting for an answer
/// fail with [`Error::Closed`] instead of waiting for frames nobody reads
/// (SE2045). A connection already closed keeps its first reason.
struct CloseOnDrop(Weak<Shared>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if let Some(shared) = self.0.upgrade() {
            shared.close(None);
        }
    }
}

async fn write_loop(
    mut wr: WriteHalf,
    mut rx: mpsc::UnboundedReceiver<Out>,
    codec: FrameCodec,
    _close: CloseOnDrop,
) {
    let mut buf = BytesMut::with_capacity(64 * 1024);
    while let Some(m) = rx.recv().await {
        let mut next = Some(m);
        let mut close = false;
        while let Some(m) = next.take() {
            match m {
                Out::Frame(f) => {
                    if codec.encode(&f, &mut buf).is_err() {
                        close = true;
                    }
                }
                Out::Close => {
                    let bye = Frame::message(Kind::Goaway, 0, 0, &Goaway::default());
                    let _ = codec.encode(&bye, &mut buf);
                    close = true;
                }
            }
            if !close && buf.len() < 256 * 1024 {
                next = rx.try_recv().ok();
            }
        }
        if wr.write_all(&buf).await.is_err() || wr.flush().await.is_err() {
            return;
        }
        buf.clear();
        if close {
            break;
        }
    }
    let _ = wr.shutdown().await;
}

async fn read_loop(
    mut rd: ReadHalf,
    mut buf: BytesMut,
    codec: FrameCodec,
    shared: Arc<Shared>,
    _close: CloseOnDrop,
) {
    loop {
        let f = match codec.decode(&mut buf) {
            Ok(Some(f)) => f,
            Ok(None) => match rd.read_buf(&mut buf).await {
                Ok(n) if n > 0 => {
                    shared.heard();
                    continue;
                }
                _ => break,
            },
            Err(e) => {
                shared.close(Some(ServerError {
                    code: 0,
                    name: "PROTOCOL".into(),
                    sqlstate: String::new(),
                    message: format!("the driver couldn't read a frame: {e}"),
                    retryable: false,
                    retry_after_ms: 0,
                    leader: String::new(),
                }));
                return;
            }
        };
        match f.kind {
            Kind::Goaway => {
                let reason = f
                    .decode::<Goaway>()
                    .ok()
                    .and_then(|g| g.reason)
                    .map(ServerError::from);
                shared.close(reason);
                return;
            }
            Kind::Ping => {
                let _ = shared.send(Frame::new(Kind::Pong, f.channel, f.request, f.body));
            }
            Kind::Error if f.channel != 0 && f.request == 0 => {
                match f.decode::<sprig_proto_native::messages::Error>() {
                    Ok(e) => shared.end_channel(f.channel, e.into()),
                    Err(_) => shared.end_channel(
                        f.channel,
                        ServerError {
                            code: 0,
                            name: "PROTOCOL".into(),
                            sqlstate: String::new(),
                            message: "the session ended".into(),
                            retryable: false,
                            retry_after_ms: 0,
                            leader: String::new(),
                        },
                    ),
                }
            }
            Kind::Pong => {
                let mut f = f;
                f.last = true;
                shared.route(f);
            }
            _ => shared.route(f),
        }
    }
    shared.close(None);
}

/// The liveness check (`Config::liveness_timeout`): while a request waits,
/// a socket that has read nothing for half of `timeout` gets one `Ping`
/// (request 0: its `Pong` has no route), and one that has read nothing for
/// all of it is closed as silent. A check that wakes more than `timeout`/4
/// late (the client stalled: a pause, CPU throttling, a suspended VM) doesn't
/// close: the reader may not have read what arrived meanwhile, so it pings
/// and the next check decides. That grace is given once per silence
/// (SE2655): a client late on every check (a starved runtime) still closes
/// a frozen server's socket, within the timeout and two checks. Ends with
/// the connection.
async fn watch(shared: Weak<Shared>, timeout: Duration) {
    let tick = (timeout / 8).max(Duration::from_millis(10));
    let mut pinged = false;
    // A late check passed over a close in this silence (SE2655).
    let mut graced = false;
    let mut last = Instant::now();
    loop {
        tokio::time::sleep(tick).await;
        let late = last.elapsed() > tick + timeout / 4;
        last = Instant::now();
        let Some(s) = shared.upgrade() else { return };
        if s.is_closed() {
            return;
        }
        if lock(&s.routes).is_empty() {
            pinged = false;
            graced = false;
            continue;
        }
        let quiet = s.quiet_for();
        if quiet < timeout {
            graced = false;
        } else if late && !graced {
            graced = true;
            let _ = s.send(Frame::message(Kind::Ping, 0, 0, &Ping { value: 0 }));
            continue;
        } else {
            s.close_silent(format!(
                "the server sent nothing for {} ms while a request waited, not even a ping's \
                 answer: the connection is closed",
                quiet.as_millis()
            ));
            return;
        }
        if quiet >= timeout / 2 {
            if !pinged {
                pinged = true;
                let _ = s.send(Frame::message(Kind::Ping, 0, 0, &Ping { value: 0 }));
            }
        } else {
            pinged = false;
        }
    }
}
