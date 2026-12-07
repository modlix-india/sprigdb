//! The MySQL 8.4 (3306) and MariaDB (3307) front end.
//!
//! [`MySqlFrontend::serve`] runs one client connection inside the session
//! table's task wrapper (panic isolation, `KILL`):
//!
//! 1. **Connection phase**: a session and its
//!    connection id; the greeting with the persona's version string (read
//!    live) and a fresh nonce; `SSL` advertised per the listener snapshot's
//!    TLS mode; on an `SSLRequest` the TLS upgrade with the listener's
//!    acceptor ([`ClientConn::start_tls`]); 1043 / 3159 / 1251 refusals;
//!    capability negotiation and connection attributes; all within
//!    `gateway.handshake_timeout_ms`.
//! 2. **Login**: [`sprig_proto_mysql::auth::authenticate`] with a
//!    [`sprig_auth::MysqlLogin`] from the process's
//!    [`login::LoginService`] (tenant catalogs); the executor's session opens;
//!    `CONNECT_WITH_DB` runs `USE`; then the OK packet, after which the
//!    codec switches to zlib or zstd if agreed.
//! 3. **Command phase** ([`dispatch`]): one command at a time,
//!    statements through the [`pipeline`](crate::pipeline) executor.
//!
//! [`listener_hooks`] retires sessions of a tightened listener.

pub(crate) mod answer;
pub mod dispatch;
pub(crate) mod handoff;
pub mod listener_hooks;
pub(crate) mod local;
pub mod login;
pub mod rsa;
pub mod settings;
pub(crate) mod sink;
pub(crate) mod watch;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::auth::{AuthIo, AuthVerdict, authenticate};
use sprig_proto_mysql::handshake::{
    ClientHello, MAX_CONNECTION_PACKET, RawIo, Refusal, TlsPolicy, check_transport, greeting,
    limit_attrs, negotiate, new_nonce, parse_client_hello, read_packet, server_caps, write_packet,
};
use sprig_proto_mysql::packets::{OkPacket, SessionChange};
use sprig_proto_mysql::state::{ProtoState, TlsInfo as ProtoTlsInfo};
use sprig_proto_mysql::{Caps, ErrPacket, Persona, StatusFlags};
use tokio::net::TcpStream;

use crate::frontend::{
    ClientConn, Frontend, GatewayContext, InProtocolTls, MaybeTls, Protocol, TlsInfo,
};
use crate::pipeline::{ExecCtx, LoginInfo, SessionExec, SharedExecutor};
use crate::session::{Session, SessionState, SessionTable};

use self::listener_hooks::ListenerHooks;
use self::login::LoginService;
use self::settings::{FrontendSettings, SettingsSource};

/// What a MySQL-family front end is built from.
pub struct MySqlConfig {
    /// The persona, fixed by the listener.
    pub persona: Persona,
    /// Where the live settings come from.
    pub settings: SettingsSource,
    /// Logins: the source, the fast cache and the hashing
    /// slots, shared by both personas.
    pub login: Arc<LoginService>,
    /// The executor statements go to.
    pub executor: SharedExecutor,
    /// The registry the listener hooks retire sessions through.
    pub hooks: ListenerHooks,
    /// `@@hostname`.
    pub hostname: String,
}

impl fmt::Debug for MySqlConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MySqlConfig")
            .field("persona", &self.persona)
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

/// State shared by a front end's connections.
pub(crate) struct Shared {
    pub(crate) cfg: MySqlConfig,
    /// `COM_STATISTICS`' `Questions` (its `Uptime` is
    /// [`crate::exec::status::uptime_secs`], as in `SHOW STATUS`).
    pub(crate) questions: AtomicU64,
}

/// The MySQL or MariaDB front end.
pub struct MySqlFrontend {
    shared: Arc<Shared>,
}

impl fmt::Debug for MySqlFrontend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MySqlFrontend")
            .field("persona", &self.shared.cfg.persona)
            .finish_non_exhaustive()
    }
}

impl MySqlFrontend {
    /// A front end for `cfg.persona`.
    #[must_use]
    pub fn new(cfg: MySqlConfig) -> Self {
        crate::exec::status::mark_started();
        Self {
            shared: Arc::new(Shared {
                cfg,
                questions: AtomicU64::new(0),
            }),
        }
    }
}

/// What [`MySqlStack::start`] needs from the process.
pub struct StackConfig {
    /// Logins: catalog or the accounts file, by `[gateway]
    /// login_mode` (built in [`crate::run`]).
    pub login: Arc<LoginService>,
    /// The live settings mirror.
    pub live: sprig_settings::LiveSettings,
    /// This gateway's DC.
    pub dc: sprig_common::ids::DcId,
    /// `@@hostname`: the node id.
    pub hostname: String,
    /// The clock (fast-cache expiry).
    pub clock: Arc<dyn sprig_common::time::Clock>,
    /// Where statements go.
    pub executor: SharedExecutor,
}

impl fmt::Debug for StackConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StackConfig")
            .field("login", &self.login)
            .field("dc", &self.dc)
            .finish_non_exhaustive()
    }
}

/// Both MySQL-family front ends with what they share: the accounts (and
/// their file watcher), the fast cache, and the listener hooks' follower.
pub struct MySqlStack {
    mysql: Arc<MySqlFrontend>,
    mariadb: Arc<MySqlFrontend>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl fmt::Debug for MySqlStack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MySqlStack").finish_non_exhaustive()
    }
}

impl MySqlStack {
    /// Starts the listener hooks, until `stop` is cancelled.
    ///
    /// # Errors
    /// None today; kept for start-up checks.
    pub fn start(cfg: StackConfig, stop: sprig_common::CancellationToken) -> Result<Self> {
        let mut tasks = Vec::new();
        let login = cfg.login;
        // The RSA key for logins without TLS: the gateway's own (kept in
        // the engine directory), read or generated now, unless
        // tls.caching_sha2_rsa_key names a file.
        rsa::set_key_dir(crate::node_engine::data_dir().join("keys"));
        let fs = FrontendSettings::read(&cfg.live, &cfg.dc);
        if fs.rsa_key_path.is_empty() && fs.rsa_auto_generate {
            rsa::start_generating();
        }
        let hooks = ListenerHooks::new();
        tasks.push(hooks.spawn_follower(cfg.live.clone(), cfg.dc.clone(), stop));
        let settings = SettingsSource::Live {
            live: cfg.live,
            dc: cfg.dc,
        };
        let fe = |persona| {
            Arc::new(MySqlFrontend::new(MySqlConfig {
                persona,
                settings: settings.clone(),
                login: Arc::clone(&login),
                executor: Arc::clone(&cfg.executor),
                hooks: hooks.clone(),
                hostname: cfg.hostname.clone(),
            }))
        };
        Ok(Self {
            mysql: fe(Persona::MySql84),
            mariadb: fe(Persona::MariaDb),
            tasks,
        })
    }

    /// Adds both front ends to `frontends`.
    #[must_use]
    pub fn register(&self, frontends: crate::listener::Frontends) -> crate::listener::Frontends {
        frontends
            .with(Arc::clone(&self.mysql) as Arc<dyn Frontend>)
            .with(Arc::clone(&self.mariadb) as Arc<dyn Frontend>)
    }

    /// Waits for the background tasks after `stop` was cancelled.
    pub async fn join(self) {
        for t in self.tasks {
            let _ = t.await;
        }
    }
}

/// The front-end protocol of a persona.
#[must_use]
pub fn protocol_of(persona: Persona) -> Protocol {
    match persona {
        Persona::MySql84 => Protocol::MySql84,
        Persona::MariaDb => Protocol::MariaDb,
    }
}

#[async_trait]
impl Frontend for MySqlFrontend {
    fn protocol(&self) -> Protocol {
        protocol_of(self.shared.cfg.persona)
    }

    async fn serve(&self, mut conn: ClientConn, ctx: Arc<GatewayContext>) -> Result<()> {
        // A connection another node greeted keeps the greeting's id.
        let opened = match handoff::greeting_id(&conn) {
            Some(id) => ctx.sessions.open_as(&conn, self.protocol(), id),
            None => ctx.sessions.open(&conn, self.protocol()),
        };
        let session = match opened {
            Ok(s) => s,
            Err(e) => {
                // 1040 in place of the greeting, without a SQLSTATE: the
                // client's capabilities aren't known yet.
                let p = ErrPacket::from_error(self.shared.cfg.persona, &e);
                let mut seq = 0;
                let _ = write_packet(&mut conn.stream, &mut seq, &p.encode(Caps::empty())).await;
                return Err(e);
            }
        };
        let shared = Arc::clone(&self.shared);
        SessionTable::run_session(session, conn, move |session, conn| {
            connection(shared, ctx, session, conn)
        })
        .await
    }
}

/// A logged-in connection, ready for the command phase.
pub(crate) struct LoggedIn {
    pub(crate) stream: MaybeTls<TcpStream>,
    pub(crate) proto: ProtoState,
    pub(crate) exec: Box<dyn SessionExec>,
    pub(crate) db: Option<String>,
    pub(crate) attrs: Vec<(String, String)>,
    /// The session's place under `limits.tenant_connections`, held for the
    /// connection's life.
    pub(crate) attached: Option<crate::limits::Attached>,
}

async fn connection(
    shared: Arc<Shared>,
    ctx: Arc<GatewayContext>,
    mut session: Session,
    conn: ClientConn,
) -> Result<()> {
    let _registered = shared.cfg.hooks.register(
        session.handle(),
        &conn.listener,
        Arc::clone(&conn.transport),
    );
    let settings = shared.cfg.settings.current();
    // gateway.handshake_timeout_ms of the client's time: the gateway's own
    // waits (a failure delay, the RSA key the first plain-TCP login waits
    // for) don't count, and a refusal whose delay began still ends with its
    // ERR packet, not a dropped connection.
    let mut handoff = None;
    let phase = sprig_auth::login_waits::with_deadline(
        conn.listener.handshake_timeout,
        login_phase(&shared, &ctx, &settings, &mut session, conn, &mut handoff),
    )
    .await;
    // Served by another node: relayed there for the connection's life,
    // outside the login's deadline.
    if let Some(h) = handoff {
        handoff::hand_over(&shared, h).await;
        return Ok(());
    }
    let mut logged_in = match phase {
        None => {
            tracing::debug!(session = %session.id, "connection phase timed out");
            return Ok(());
        }
        Some(r) => match r? {
            Some(l) => l,
            None => return Ok(()),
        },
    };
    let _attached = logged_in.attached.take();
    dispatch::CommandLoop::new(shared, ctx, session, logged_in, settings)
        .run()
        .await
}

fn proto_tls(info: Option<&TlsInfo>) -> Option<ProtoTlsInfo> {
    info.map(|i| ProtoTlsInfo {
        version: i.version,
        cipher: i.cipher,
        sni: i.sni.clone(),
    })
}

fn count_refusal(persona: Persona, r: Refusal) {
    let reason = match r {
        Refusal::SecureTransportRequired => "listener_required",
        Refusal::BadHandshake => "listener_off",
        Refusal::AuthModeNotSupported => return,
    };
    metrics::counter!("sprig_mysql_plaintext_refused_total", "persona" => persona.as_str(), "reason" => reason).increment(1);
}

/// Greeting, TLS, negotiation and login, in the order the connection
/// phase's state machine runs them. `Ok(None)`: the client was refused
/// (the ERR packet is sent) or left.
#[allow(clippy::too_many_lines)] // the connection phase, step by step
async fn login_phase(
    shared: &Shared,
    ctx: &GatewayContext,
    settings: &FrontendSettings,
    session: &mut Session,
    mut conn: ClientConn,
    handoff: &mut Option<handoff::Pending>,
) -> Result<Option<LoggedIn>> {
    let persona = shared.cfg.persona;
    // A connection another node accepted and handed here: its greeting (and
    // TLS) happened there; the client's login packet comes next.
    let resumed = handoff::resume_of(&conn);
    let policy = match (&resumed, conn.in_protocol_tls) {
        (Some(r), _) => r.policy(),
        (None, InProtocolTls::NotOffered) => TlsPolicy::Off,
        (None, InProtocolTls::Allowed) => TlsPolicy::Optional,
        (None, InProtocolTls::Required) => TlsPolicy::Required,
    };
    let (nonce, server, mut seq) = if let Some(r) = &resumed {
        (r.nonce, Caps::from_bits_retain(r.server_caps), r.seq)
    } else {
        // An address refused for too many failed logins gets 39300 in place
        // of the greeting.
        if let Err(e) = shared.cfg.login.admit(conn.peer.ip()) {
            let p = ErrPacket::from_error(persona, &e);
            let mut seq = 0;
            let _ = write_packet(&mut conn.stream, &mut seq, &p.encode(Caps::empty())).await;
            return Ok(None);
        }
        let nonce = new_nonce()?;
        let server = server_caps(persona, policy.offered(), settings.compression);
        let hs = greeting(
            persona,
            settings.version(persona),
            session.id.0,
            &nonce,
            server,
        );
        let mut seq = 0u8;
        write_packet(&mut conn.stream, &mut seq, &hs.encode()).await?;
        (nonce, server, seq)
    };

    let refuse = async |stream: &mut MaybeTls<TcpStream>, seq: &mut u8, r: Refusal, caps: Caps| {
        count_refusal(persona, r);
        tracing::debug!(reason = ?r, "handshake refused");
        let _ = write_packet(stream, seq, &r.err(persona).encode(caps)).await;
    };

    // An error here: the client left (or probed the port).
    let Ok(first) = read_packet(&mut conn.stream, &mut seq, MAX_CONNECTION_PACKET).await else {
        return Ok(None);
    };
    let hello = match parse_client_hello(&first) {
        Ok(h) => h,
        Err(r) => {
            refuse(&mut conn.stream, &mut seq, r, Caps::empty()).await;
            return Ok(None);
        }
    };
    let hello_caps = match &hello {
        ClientHello::SslRequest(s) => s.caps,
        ClientHello::Response(r) => r.caps,
    } & Caps::PROTOCOL_41;
    if let Err(r) = check_transport(policy, &hello, resumed.as_ref().is_some_and(|r| r.tls)) {
        refuse(&mut conn.stream, &mut seq, r, hello_caps).await;
        return Ok(None);
    }
    // The login packet as the client sent it, for a hand-off.
    let mut resp_raw = first;
    let resp = match hello {
        ClientHello::Response(r) => r,
        ClientHello::SslRequest(_) if resumed.is_some() => {
            refuse(
                &mut conn.stream,
                &mut seq,
                Refusal::BadHandshake,
                hello_caps,
            )
            .await;
            return Ok(None);
        }
        ClientHello::SslRequest(_) => {
            conn = match conn.start_tls().await {
                Ok(c) => c,
                Err(e) => {
                    tracing::debug!(error = %e, "TLS handshake failed");
                    return Ok(None);
                }
            };
            session.tls = conn.tls_info();
            let Ok(p) = read_packet(&mut conn.stream, &mut seq, MAX_CONNECTION_PACKET).await else {
                return Ok(None);
            };
            let parsed = parse_client_hello(&p);
            resp_raw = p;
            match parsed {
                Ok(hello @ ClientHello::Response(_)) => {
                    if let Err(r) = check_transport(policy, &hello, true) {
                        refuse(&mut conn.stream, &mut seq, r, hello_caps).await;
                        return Ok(None);
                    }
                    let ClientHello::Response(r) = hello else {
                        return Ok(None);
                    };
                    r
                }
                Ok(ClientHello::SslRequest(_)) | Err(_) => {
                    refuse(
                        &mut conn.stream,
                        &mut seq,
                        Refusal::BadHandshake,
                        hello_caps,
                    )
                    .await;
                    return Ok(None);
                }
            }
        }
    };
    let negotiated = match negotiate(server, &resp, settings.max_allowed_packet) {
        Ok(n) => n,
        Err(r) => {
            refuse(&mut conn.stream, &mut seq, r, resp.caps & Caps::PROTOCOL_41).await;
            return Ok(None);
        }
    };
    let caps = negotiated.caps;
    let (attrs, dropped) = limit_attrs(resp.attrs.clone(), settings.max_connect_attrs);
    if dropped > 0 {
        metrics::counter!("sprig_mysql_connect_attrs_dropped_total", "persona" => persona.as_str())
            .increment(dropped as u64);
    }

    // A login asking to read from copies (a reader session), or a
    // leader's session's shadow connection ([`crate::ship`]).
    let reader = crate::reader::mysql_login(resp.database.as_deref(), &attrs).or_else(|| {
        resumed.as_ref().filter(|r| r.reader).map(|_| {
            (
                crate::reader::ReadFrom::Follower(None),
                resp.database
                    .as_ref()
                    .map(|d| String::from_utf8_lossy(d).into_owned()),
            )
        })
    });
    // What a shadow connection to a copy replays: the greeting and this
    // login packet.
    let ship_login = crate::forward::enabled().then(|| {
        let mut r = handoff::MysqlResume::new(nonce, server, seq, policy);
        r.tls = conn.tls_info().is_some();
        crate::ship::MysqlLogin {
            listener: conn.listener.name,
            protocol: protocol_of(persona),
            resume: r,
            packet: resp_raw.clone(),
        }
    });
    // Served by another node (the one leading the tenant's unit; for a
    // reader session, one holding a replica): the connection goes there
    // from its login packet on, before any of the tenant's credentials are
    // read here.
    if resumed.is_none()
        && crate::forward::enabled()
        && let Some(to) = handoff::target(shared, &conn, &resp.user, reader.is_some()).await
    {
        let mut resume = handoff::MysqlResume::new(nonce, server, seq, policy);
        resume.conn_id = session.id.0;
        resume.reader = reader.is_some();
        *handoff = Some(handoff::Pending {
            conn,
            to,
            resume,
            login_packet: resp_raw,
            caps,
        });
        return Ok(None);
    }
    if resumed.is_none() {
        crate::forward::count_direct(protocol_of(persona));
    }

    // Login.
    session.set_state(SessionState::Authenticating);
    let tls = conn.tls_info().is_some();
    if tls && session.tls.is_none() {
        session.tls = conn.tls_info();
    }
    // A leader's shadow connection to this copy ([`crate::ship`]) starts
    // logged in as the leader's session's principal, taken from the
    // mutually authenticated peer as a login hand-off's principal is.
    let shadow = resumed
        .as_ref()
        .filter(|r| r.reader)
        .and_then(|r| r.shadow.clone());
    let (principal, claims, nonce, mut seq) = if let Some(w) = shadow {
        let p = w.principal()?;
        // No fresh login here: an unfinished restore is checked as a login
        // checks it (SE1960).
        if let Some(t) = p.tenant {
            crate::restore_guard::check(t)?;
        }
        let claims = w
            .verified_token()
            .ok()
            .flatten()
            .map(|t| std::sync::Arc::clone(&t.claims));
        (p, claims, nonce, seq)
    } else {
        let mut login = shared
            .cfg
            .login
            .begin(login::request(
                persona,
                &resp.user,
                conn.peer,
                session.tls.as_ref(),
                resp.caps,
            ))
            .await;
        let (verdict, nonce, seq) = {
            // The RSA key only matters without TLS (the full path's
            // encrypted password).
            let rsa = if tls {
                None
            } else {
                // The first login after a start waits for the generated key:
                // the gateway's wait, not the client's.
                let _wait = sprig_auth::login_waits::begin_wait();
                rsa::key_for(&settings.rsa_key_path, settings.rsa_auto_generate).await
            };
            let mut raw = RawIo::new(&mut conn.stream, seq);
            let mut io = AuthIo {
                io: &mut raw,
                persona,
                tls,
                nonce,
                rsa,
            };
            let v = authenticate(
                &mut io,
                resp.plugin.as_deref(),
                resp.auth_response.clone(),
                false,
                &mut login,
            )
            .await?;
            let nonce = io.nonce;
            (v, nonce, raw.seq)
        };
        let mut seq = seq;
        let principal = match verdict {
            AuthVerdict::Refuse(e) => {
                let _ = write_packet(&mut conn.stream, &mut seq, &e.encode(caps)).await;
                return Ok(None);
            }
            AuthVerdict::Accept => match login.principal() {
                Some(p) => p.clone(),
                None => return Err(SprigError::internal("login accepted without a principal")),
            },
        };
        let claims = login.token().map(|t| std::sync::Arc::clone(&t.claims));
        (principal, claims, nonce, seq)
    };
    session.set_principal(principal.clone());
    // The client's DC, from the connection attribute.
    session.client_dc = crate::dc::hint(
        "mysql",
        attrs
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("sprig_dc"))
            .map(|(_, v)| v.as_str()),
    )
    .known();
    // limits.tenant_connections: 39001 after login.
    // The tenant's catalog is loaded first when this gateway doesn't
    // cache it (39301 when it can't be: never the gateway's own limits).
    let attached = match ctx.limits.as_ref() {
        Some(l) => match l.attach(principal.tenant).await {
            Ok(a) => Some(a),
            Err(e) => {
                let p = ErrPacket::from_error(persona, &e);
                let _ = write_packet(&mut conn.stream, &mut seq, &p.encode(caps)).await;
                return Ok(None);
            }
        },
        None => None,
    };

    // `gateway.max_allowed_packet_bytes`: no MariaDB cluster lowers it
    // (SE1214).
    let max_packet = negotiated.max_packet;
    let proto = ProtoState {
        persona,
        caps,
        collation: negotiated.collation,
        multi_statements: negotiated.multi_statements,
        framing: negotiated.framing,
        max_packet,
        tls: proto_tls(session.tls.as_ref()),
        nonce,
    };
    let mut exec = shared.cfg.executor.open(&LoginInfo {
        principal: principal.clone(),
        persona,
    });
    // SPRIG_CLAIM() and token roles: the claims of the issuer's token the
    // login used, here or in the DC it was handed to.
    exec.set_claims(claims);
    let db = if let Some((from, db)) = &reader {
        // `<db>@replica`: the database without its suffix.
        let r = std::sync::Arc::new(crate::reader::Reader::new(
            *from,
            principal.tenant.map_or(0, |t| t.0),
        ));
        session.handle().set_reader();
        session.reader = Some(r);
        db.clone()
    } else {
        session.ship.mysql_login = ship_login.map(std::sync::Arc::new);
        resp.database
            .as_ref()
            .map(|d| String::from_utf8_lossy(d).into_owned())
    };
    if let Some(schema) = &db {
        let mut cx = ExecCtx {
            session: &mut *session,
            proto: &proto,
            db: None,
        };
        if let Err(e) = exec.init_db(&mut cx, schema).await {
            let mapped = sprig_sql::compat::errmap::for_persona(persona, &e);
            let p = ErrPacket::from_error(persona, mapped.as_ref().unwrap_or(&e));
            let _ = write_packet(&mut conn.stream, &mut seq, &p.encode(caps)).await;
            exec.close().await;
            return Ok(None);
        }
        session.set_db(db.clone());
    }
    let ok = auth_ok(caps, db.as_deref());
    write_packet(&mut conn.stream, &mut seq, &ok).await?;
    session.set_state(SessionState::Ready);
    tracing::debug!(
        session = %session.id,
        user = %principal.user,
        tenant = principal.tenant_name.as_deref().unwrap_or(""),
        tls = tls,
        client = attrs.iter().find(|(k, _)| k == "_client_name").map(|(_, v)| v.as_str()),
        "logged in"
    );
    Ok(Some(LoggedIn {
        stream: conn.stream,
        proto,
        exec,
        db,
        attrs,
        attached,
    }))
}

/// The OK packet that ends a login, with the default schema in session
/// tracking when the client named one.
pub(crate) fn auth_ok(caps: Caps, db: Option<&str>) -> Bytes {
    let mut ok = OkPacket::new(StatusFlags::AUTOCOMMIT);
    if let Some(db) = db.filter(|_| caps.contains(Caps::SESSION_TRACK)) {
        ok.set_session_changes(&[SessionChange::Schema(Bytes::copy_from_slice(db.as_bytes()))]);
    }
    ok.encode(caps)
}

#[cfg(test)]
mod tests;
