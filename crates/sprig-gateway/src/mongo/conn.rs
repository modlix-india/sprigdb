//! One MongoDB connection: framing and compression, the handshake as a
//! `mongos`, SCRAM-SHA-256, `MONGODB-OIDC` (external identity tokens)
//! and command dispatch.

#![allow(clippy::too_many_lines)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use base64::Engine as _;
use bson::spec::BinarySubtype;
use bson::{Binary, Bson, DateTime, Document, RawDocumentBuf, doc};
use sprig_auth::ScramKind;
use sprig_auth::mysql::{LoginRequest, MysqlLogin};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mongo::Compressor;
use sprig_proto_mongo::codec::{
    self, FLAG_EXHAUST_ALLOWED, FLAG_MORE_TO_COME, Frame, OpMsg, OpReply,
};
use sprig_proto_mongo::errors::MongoError;
use sprig_proto_mongo::scram::{Credential, ScramServer};
use sprig_proto_mysql::Persona;
use sprig_proto_mysql::auth::{AuthPath, AuthVerdict, LoginFlow, Outcome};
use tokio::io::AsyncWriteExt;

use super::Shared;
use super::sql::SqlSession;
use crate::frontend::{ClientConn, TlsInfo};
use crate::session::Principal;

/// Commands that run before authentication.
const PRE_AUTH: [&str; 10] = [
    "hello",
    "isMaster",
    "ismaster",
    "ping",
    "buildInfo",
    "buildinfo",
    "saslStart",
    "saslContinue",
    "logout",
    "endSessions",
];

/// How long a quiet client's session keeps its backend connection
/// after a point read before it goes back to the pool.
const KEEP_IDLE: Duration = Duration::from_millis(100);

/// Commands whose replies are never compressed.
const NEVER_COMPRESSED: [&str; 7] = [
    "hello",
    "isMaster",
    "ismaster",
    "saslStart",
    "saslContinue",
    "createUser",
    "updateUser",
];

/// A SCRAM conversation in progress.
pub(crate) struct PendingScram {
    server: ScramServer,
    login: Option<MysqlLogin>,
    real: bool,
    admitted: bool,
    skip_empty: bool,
    /// The proof matched; waiting for the client's empty round.
    finished: Option<Principal>,
}

/// A connection's `MONGODB-OIDC` state.
#[derive(Debug, Default)]
pub(crate) struct OidcState {
    /// The human flow's first step named this tenant; the token follows
    /// in `saslContinue`.
    pending: Option<String>,
    /// The verified claims of the token the connection logged in with:
    /// its SQL session's `SPRIG_CLAIM()` values.
    claims: Option<Arc<serde_json::Value>>,
}

impl OidcState {
    /// Logged in already with a token whose verified claims are `claims`
    /// (a MongoDB command sent over HTTP with a bearer token).
    pub(crate) fn logged_in(claims: Arc<serde_json::Value>) -> Self {
        Self {
            pending: None,
            claims: Some(claims),
        }
    }

    /// Whether the connection logged in with a token's claims.
    pub(crate) fn has_claims(&self) -> bool {
        self.claims.is_some()
    }
}

/// One connection's state.
pub struct Conn {
    pub(crate) shared: Arc<Shared>,
    pub(crate) id: i32,
    pub(crate) peer: SocketAddr,
    pub(crate) listener: &'static str,
    pub(crate) generation: u64,
    pub(crate) tls: Option<TlsInfo>,
    pub(crate) principal: Option<Principal>,
    pub(crate) scram: Option<PendingScram>,
    /// `MONGODB-OIDC`: the conversation, then the token's claims.
    pub(crate) oidc: Option<OidcState>,
    pub(crate) client_meta: Option<Document>,
    pub(crate) compressors: Vec<Compressor>,
    pub(crate) sql: Option<SqlSession>,
    /// The data center named by `appName` (`orders~mum1`).
    pub(crate) dc: Option<String>,
    /// That DC when it is a known one: the connection's SQL
    /// sessions count their statements as traffic from it.
    pub(crate) client_dc: Option<sprig_common::ids::DcId>,
    /// A restore connection (`mongorestore`): indexes are `migrated`.
    pub(crate) restore: bool,
    pub(crate) hello_done: bool,
    /// A fail point closes the connection without a reply.
    pub(crate) close_now: bool,
    /// A reply a handler built as BSON bytes (`find` by `_id`), its fields
    /// before `ok`; the handler returned an empty document, and
    /// [`Conn::dispatch`] answers with these bytes.
    pub(crate) raw: Option<RawDocumentBuf>,
    /// Reads from copies ([`super::follow`]).
    pub(crate) follow: crate::ship::MongoFollow,
}

/// A command's reply: a document, or BSON bytes built directly.
#[derive(Debug)]
pub(crate) enum Reply {
    Doc(Document),
    Raw(RawDocumentBuf),
}

impl Reply {
    /// The reply as a document.
    pub(crate) fn into_document(self) -> Document {
        match self {
            Self::Doc(d) => d,
            Self::Raw(r) => r
                .to_document()
                .unwrap_or_else(|e| MongoError::new(code::INTERNAL_ERROR, e.to_string()).to_doc()),
        }
    }

    /// `ok` is 1.
    fn ok(&self) -> bool {
        match self {
            Self::Doc(d) => d.get_f64("ok") == Ok(1.0),
            Self::Raw(r) => r.get_f64("ok") == Ok(1.0),
        }
    }
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("id", &self.id)
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

fn io(e: &std::io::Error) -> SprigError {
    SprigError::new(SprigCode::BackendLost, format!("mongo client i/o: {e}"))
}

fn codec_err(e: &codec::CodecError) -> SprigError {
    SprigError::new(SprigCode::BackendProtocol, format!("mongo framing: {e}"))
}

/// Serves `conn` until it closes.
///
/// # Errors
/// Framing and I/O errors, which close the connection.
pub async fn serve(shared: Arc<Shared>, mut conn: ClientConn) -> Result<()> {
    let id = shared.conn_ids.fetch_add(1, Ordering::SeqCst);
    metrics::gauge!("sprig_mongo_connections", "dc" => "").increment(1.0);
    let mut st = Conn {
        shared,
        id,
        peer: conn.peer,
        listener: conn.listener.name,
        generation: conn.generation,
        tls: conn.tls_info(),
        principal: None,
        scram: None,
        oidc: None,
        client_meta: None,
        compressors: Vec::new(),
        sql: None,
        dc: None,
        client_dc: None,
        restore: false,
        hello_done: false,
        close_now: false,
        raw: None,
        follow: crate::ship::MongoFollow::default(),
    };
    // A connection another node accepted and handed here: what its
    // `hello`s settled there.
    super::handoff::resume(&conn, &mut st);
    let close = conn.close_soon.clone();
    // Another node leads the logged-in tenant's unit now: close between
    // messages, so the driver reconnects where the tenant is served.
    let mut moved: Option<crate::forward::watch::Watched> = None;
    let mut next_id = 1i32;
    // A streaming `hello` (exhaust): the request answered again, with
    // `moreToCome`, and the last reply's id that the next one answers.
    let mut again: Option<Vec<u8>> = None;
    let mut last_reply: Option<i32> = None;
    // Reads go through a buffer: a message's header and body
    // then come from one `recv` instead of two or three.
    let mut stream = tokio::io::BufReader::with_capacity(8 * 1024, &mut conn.stream);
    let r: Result<Option<(u64, u64, Vec<u8>)>> = async {
        loop {
            // A leader's shadow connection on a copy reads here whoever
            // leads.
            if moved.is_none()
                && crate::forward::enabled()
                && st.follow.reader.is_none()
                && let Some(t) = st.principal.as_ref().and_then(|p| p.tenant)
            {
                moved = Some(crate::forward::watch::Watched::new(t.0));
            }
            let repeat = again.is_some();
            let msg = if let Some(m) = again.take() {
                Some(m)
            } else {
                // A backend connection kept between point reads goes back
                // to its pool once the client has been quiet for
                // `KEEP_IDLE`.
                let read = codec::read_message(&mut stream);
                tokio::pin!(read);
                let mut kept = st.sql.as_ref().is_some_and(SqlSession::holds_idle);
                loop {
                    tokio::select! {
                        m = &mut read => break m.map_err(|e| codec_err(&e))?,
                        () = close.cancelled() => return Ok(None),
                        () = async {
                            match &moved {
                                Some(w) => w.moved().await,
                                None => std::future::pending().await,
                            }
                        } => return Ok(None),
                        () = tokio::time::sleep(KEEP_IDLE), if kept => {
                            kept = false;
                            if let Some(s) = st.sql.as_mut() {
                                s.release_idle();
                            }
                        }
                    }
                }
            };
            let Some(msg) = msg else { return Ok(None) };
            let (h, frame, comp) = codec::decode(&msg).map_err(|e| codec_err(&e))?;
            // A login for a tenant served by another node: the connection
            // goes there from this message on, before it is answered.
            if st.principal.is_none()
                && !repeat
                && crate::forward::enabled()
                && let Some(user) = super::handoff::login_user(&frame)
                && let Some((to, tenant)) = super::handoff::target(
                    &Arc::clone(&st.shared),
                    st.tls.as_ref().and_then(|t| t.sni.clone()).as_deref(),
                    &user,
                )
                .await
            {
                let mut prelude = msg.clone();
                prelude.extend_from_slice(stream.buffer());
                return Ok(Some((to, tenant, prelude)));
            }
            let (reply, used) = match frame {
                Frame::Query(q) => {
                    depth_ok(&q.query)
                        .map_err(|e| codec_err(&codec::CodecError::Malformed(e.message)))?;
                    let cmd = q
                        .query
                        .to_document()
                        .map_err(|e| codec_err(&codec::CodecError::Malformed(e.to_string())))?;
                    let name = cmd.keys().next().cloned().unwrap_or_default();
                    // The handshake, and what drivers from before MongoDB
                    // 6.0 (Java 3.x, as in YCSB) send this way before they
                    // switch to OP_MSG: `buildinfo`, `getlasterror`,
                    // `saslStart` and `saslContinue`.
                    if !q.full_collection_name.ends_with(".$cmd")
                        || !matches!(
                            name.as_str(),
                            "hello"
                                | "isMaster"
                                | "ismaster"
                                | "buildinfo"
                                | "buildInfo"
                                | "getlasterror"
                                | "getLastError"
                                | "saslStart"
                                | "saslContinue"
                        )
                    {
                        return Err(SprigError::new(
                            SprigCode::BackendProtocol,
                            "OP_QUERY is accepted only for the handshake",
                        ));
                    }
                    let mut cmd = cmd;
                    if !cmd.contains_key("$db") {
                        let db = q.full_collection_name.trim_end_matches(".$cmd").to_owned();
                        cmd.insert("$db", db);
                    }
                    let r = match name.as_str() {
                        "saslStart" => st.sasl_start(&cmd).await,
                        "saslContinue" => st.sasl_continue(&cmd).await,
                        "buildinfo" | "buildInfo" => {
                            Box::pin(super::commands::run(&mut st, &name, &cmd)).await
                        }
                        // Java 3.x reads its connection id this way.
                        "getlasterror" | "getLastError" => {
                            Ok(doc! {"connectionId": st.id, "n": 0, "err": Bson::Null, "ok": 1.0})
                        }
                        _ => st.hello(&cmd, true).await,
                    };
                    let body = match r {
                        Ok(mut d) => {
                            if !d.contains_key("ok") {
                                d.insert("ok", 1.0);
                            }
                            d
                        }
                        Err(e) => e.to_doc(),
                    };
                    let raw = RawDocumentBuf::from_document(&body)
                        .map_err(|e| SprigError::internal(e.to_string()))?;
                    (
                        Some(Frame::Reply(OpReply {
                            flags: 8,
                            cursor_id: 0,
                            starting_from: 0,
                            docs: vec![raw],
                        })),
                        None,
                    )
                }
                Frame::Msg(m) => {
                    let more = m.flags & FLAG_MORE_TO_COME != 0;
                    // Drivers' monitors stream `hello` when the server
                    // reports a `topologyVersion`: with `exhaustAllowed`,
                    // an awaitable `hello` is answered with `moreToCome`
                    // and again after each wait, until the client hangs
                    // up. (Answering once made the Node driver clear its
                    // pool: "Server ended moreToCome unexpectedly".)
                    let streaming = m.flags & FLAG_EXHAUST_ALLOWED != 0
                        && matches!(
                            m.body
                                .iter()
                                .next()
                                .and_then(std::result::Result::ok)
                                .map(|(k, _)| k),
                            Some("hello" | "isMaster" | "ismaster")
                        )
                        && m.body.get("topologyVersion").ok().flatten().is_some()
                        && m.body.get("maxAwaitTimeMS").ok().flatten().is_some();
                    let (name, body) = Box::pin(st.guarded_reply(m, msg.len())).await;
                    if st.close_now {
                        return Ok(None);
                    }
                    let comp = comp.filter(|_| !NEVER_COMPRESSED.contains(&name.as_str()));
                    if more {
                        (None, None)
                    } else {
                        let stream_on = streaming && body.ok();
                        let raw = match body {
                            Reply::Raw(r) => r,
                            Reply::Doc(body) => RawDocumentBuf::from_document(&body)
                                .unwrap_or_else(|e| {
                                    RawDocumentBuf::from_document(
                                        &MongoError::new(code::INTERNAL_ERROR, e.to_string())
                                            .to_doc(),
                                    )
                                    .unwrap_or_default()
                                }),
                        };
                        if stream_on {
                            again = Some(msg.clone());
                        }
                        (
                            Some(Frame::Msg(OpMsg {
                                flags: if stream_on { FLAG_MORE_TO_COME } else { 0 },
                                body: raw,
                                sequences: Vec::new(),
                            })),
                            comp,
                        )
                    }
                }
                Frame::Reply(_) => {
                    return Err(SprigError::new(
                        SprigCode::BackendProtocol,
                        "OP_REPLY from a client",
                    ));
                }
            };
            if let Some(f) = reply {
                let to = match (repeat, last_reply) {
                    (true, Some(prev)) => prev,
                    _ => h.request_id,
                };
                let bytes = codec::encode(next_id, to, &f, used).map_err(|e| codec_err(&e))?;
                last_reply = Some(next_id);
                next_id = next_id.wrapping_add(1);
                stream.write_all(&bytes).await.map_err(|e| io(&e))?;
                stream.flush().await.map_err(|e| io(&e))?;
            }
        }
    }
    .await;
    drop(stream);
    drop(moved);
    if let Some(s) = st.sql.take() {
        s.close().await;
    }
    metrics::gauge!("sprig_mongo_connections", "dc" => "").decrement(1.0);
    let Some((to, tenant, prelude)) = r? else {
        return Ok(());
    };
    let h = crate::forward::Handoff {
        listener: conn.listener.name,
        protocol: crate::frontend::Protocol::Mongo,
        peer: conn.peer,
        tls: conn.tls_info(),
        tenant,
        resume: super::handoff::resume_json(&st),
        prelude: prelude.into(),
        to,
    };
    if let Err(e) = crate::forward::splice(&mut conn.stream, h).await {
        // The driver sees the connection close and retries elsewhere.
        tracing::debug!(peer = %conn.peer, error = %e, "MongoDB connection not handed over");
    }
    Ok(())
}

impl Conn {
    /// `hello` / `isMaster` (legacy when `legacy`).
    pub(crate) async fn hello(
        &mut self,
        cmd: &Document,
        legacy: bool,
    ) -> std::result::Result<Document, MongoError> {
        let cfg = self.shared.settings();
        if self.shared.d.draining.load(Ordering::SeqCst) {
            return Err(MongoError::new(
                code::SHUTDOWN_IN_PROGRESS,
                "The gateway is draining; connect to another gateway",
            )
            .label("RetryableWriteError"));
        }
        // Awaitable hello: wait until the topology changes (a drain) or the
        // time passes.
        if cmd.contains_key("topologyVersion")
            && let Some(ms) = cmd
                .get("maxAwaitTimeMS")
                .and_then(sprig_doc::filter::as_i64)
        {
            let wait = Duration::from_millis(u64::try_from(ms.clamp(0, 10_000)).unwrap_or(0));
            let deadline = tokio::time::Instant::now() + wait;
            while tokio::time::Instant::now() < deadline {
                if self.shared.d.draining.load(Ordering::SeqCst) {
                    return Err(MongoError::new(
                        code::SHUTDOWN_IN_PROGRESS,
                        "The gateway is draining",
                    )
                    .label("RetryableWriteError"));
                }
                tokio::time::sleep(
                    Duration::from_millis(250).min(deadline - tokio::time::Instant::now()),
                )
                .await;
            }
        }
        if let Ok(client) = cmd.get_document("client") {
            if self.client_meta.is_some() && self.hello_done {
                return Err(MongoError::new(
                    code::CLIENT_METADATA_CANNOT_BE_MUTATED,
                    "The client metadata document may only be sent in the first hello",
                ));
            }
            let app = client
                .get_document("application")
                .ok()
                .and_then(|a| a.get_str("name").ok())
                .unwrap_or("");
            if let Some((_, dc)) = app.rsplit_once('~') {
                self.dc = Some(dc.to_owned());
            }
            // The hint votes in the tenant's traffic, counted
            // like MySQL's `sprig_dc` (an unknown id as none).
            self.client_dc = crate::dc::hint("mongodb", self.dc.as_deref()).known();
            if app.eq_ignore_ascii_case("mongorestore") {
                self.restore = true;
            }
            self.client_meta = Some(client.clone());
        }
        if !self.hello_done
            && let Ok(offered) = cmd.get_array("compression")
        {
            {
                let names: Vec<&str> = offered.iter().filter_map(Bson::as_str).collect();
                self.compressors = cfg
                    .compressors
                    .iter()
                    .copied()
                    .filter(|c| names.contains(&c.name()))
                    .collect();
            }
        }
        self.hello_done = true;
        let mut d = Document::new();
        if legacy || !cmd.contains_key("hello") {
            d.insert("ismaster", true);
            if cmd.get_bool("helloOk").unwrap_or(false) {
                d.insert("helloOk", true);
            }
        } else {
            d.insert("isWritablePrimary", true);
        }
        d.insert("msg", "isdbgrid");
        d.insert(
            "topologyVersion",
            doc! {"processId": self.shared.process_id, "counter": 0i64},
        );
        d.insert("maxBsonObjectSize", 16_777_216);
        d.insert("maxMessageSizeBytes", 48_000_000);
        d.insert("maxWriteBatchSize", 100_000);
        d.insert("localTime", DateTime::now());
        d.insert("logicalSessionTimeoutMinutes", cfg.session_timeout_minutes);
        d.insert("connectionId", self.id);
        d.insert("minWireVersion", 0);
        d.insert("maxWireVersion", cfg.max_wire_version);
        d.insert("readOnly", false);
        if !self.compressors.is_empty() {
            d.insert(
                "compression",
                self.compressors
                    .iter()
                    .map(|c| c.name())
                    .collect::<Vec<_>>(),
            );
        }
        if cmd.get_bool("loadBalanced").unwrap_or(false) {
            d.insert("serviceId", self.shared.process_id);
        }
        if cmd.contains_key("saslSupportedMechs") {
            d.insert("saslSupportedMechs", vec!["SCRAM-SHA-256"]);
        }
        if let Ok(spec) = cmd.get_document("speculativeAuthenticate")
            && matches!(
                spec.get_str("mechanism"),
                Ok("SCRAM-SHA-256" | "MONGODB-OIDC")
            )
            && let Ok(r) = self.sasl_start(spec).await
        {
            d.insert("speculativeAuthenticate", r);
        }
        d.insert("ok", 1.0);
        Ok(d)
    }

    fn payload(cmd: &Document) -> std::result::Result<Vec<u8>, MongoError> {
        match cmd.get("payload") {
            Some(Bson::Binary(b)) => Ok(b.bytes.clone()),
            Some(Bson::String(s)) => base64::engine::general_purpose::STANDARD
                .decode(s)
                .map_err(|_| MongoError::new(code::BAD_VALUE, "payload is not base64")),
            _ => Err(MongoError::new(
                code::BAD_VALUE,
                "saslStart needs a payload",
            )),
        }
    }

    fn bin(b: Vec<u8>) -> Bson {
        Bson::Binary(Binary {
            subtype: BinarySubtype::Generic,
            bytes: b,
        })
    }

    fn auth_failed() -> MongoError {
        MongoError::new(code::AUTHENTICATION_FAILED, "Authentication failed.")
    }

    /// A refused login's answer: "Authentication failed." for every reason
    /// (MongoDB's own), but an unfinished restore (39561, SE1960) says so,
    /// with code 18 still: the client must learn to retry or cancel it.
    fn refused(e: &sprig_proto_mysql::ErrPacket) -> MongoError {
        if e.code == SprigCode::RestoreUnfinished.number() {
            MongoError::new(code::AUTHENTICATION_FAILED, e.message.clone())
        } else {
            Self::auth_failed()
        }
    }

    /// `saslStart`: steps 1-4 of the exchange.
    pub(crate) async fn sasl_start(
        &mut self,
        cmd: &Document,
    ) -> std::result::Result<Document, MongoError> {
        if self.principal.is_some() {
            return Err(MongoError::new(
                code::ILLEGAL_OPERATION,
                "Each connection can be authenticated as one user only; a second user on the connection is refused",
            ));
        }
        let mech = cmd.get_str("mechanism").unwrap_or("");
        if mech == "MONGODB-OIDC" {
            return self.oidc_start(cmd).await;
        }
        if mech != "SCRAM-SHA-256" {
            return Err(MongoError::new(
                334,
                format!("Received authentication for mechanism {mech} which is not enabled"),
            ));
        }
        let skip_empty = cmd
            .get_document("options")
            .ok()
            .and_then(|o| o.get_bool("skipEmptyExchange").ok())
            .unwrap_or(false);
        let mut server = ScramServer::new();
        let user = server
            .client_first(&Self::payload(cmd)?)
            .map_err(|e| MongoError::new(code::AUTHENTICATION_FAILED, e.to_string()))?;
        let svc = &self.shared.d.login;
        let admitted = svc.admit(self.peer.ip()).is_ok();
        let req = LoginRequest {
            persona: Persona::MySql84,
            login_name: user.as_bytes().to_vec(),
            sni: self.tls.as_ref().and_then(|t| t.sni.clone()),
            client_ip: self.peer.ip(),
            tls: self.tls.is_some(),
            client_cert: self.tls.as_ref().is_some_and(|t| t.client_cert),
            client_dn: self.tls.as_ref().and_then(|t| t.client_dn.clone()),
            can_handle_expired_password: false,
        };
        // Residency: SCRAM can't be handed to another DC (the client
        // proves itself against the verifier), so a tenant pinned to
        // other DCs is refused here without loading it: 39301 naming the
        // DCs, 39302 with `deny_remote_access`. MONGODB-OIDC is handed off.
        if let Some(e) = svc.local_only(&req, "SCRAM-SHA-256").await {
            metrics::counter!("sprig_mongo_auth_total", "mechanism" => "SCRAM-SHA-256", "result" => "failed").increment(1);
            return Err(MongoError::new(code::AUTHENTICATION_FAILED, e.to_string()));
        }
        let login = svc.start_mongo(req).await;
        let real = login
            .scram_credential(ScramKind::Sha256)
            .filter(|_| admitted)
            .map(|(v, sec)| Credential {
                salt: v.salt().to_vec(),
                iterations: v.iterations(),
                stored_key: v.stored_key().to_vec(),
                server_key: v.server_key().to_vec(),
                secondary: sec.map(|s| (s.stored_key().to_vec(), s.server_key().to_vec())),
            });
        let seed = format!(
            "{}/{user}",
            self.tls
                .as_ref()
                .and_then(|t| t.sni.as_deref())
                .unwrap_or("")
        );
        let cred = real.clone().unwrap_or_else(|| {
            Credential::decoy(
                &self.shared.decoy_secret,
                &seed,
                sprig_auth::scram::DEFAULT_SCRAM_ITERATIONS,
            )
        });
        let first = server.server_first(cred);
        self.scram = Some(PendingScram {
            server,
            login: Some(login),
            real: real.is_some(),
            admitted,
            skip_empty,
            finished: None,
        });
        Ok(doc! {"conversationId": 1, "done": false, "payload": Self::bin(first), "ok": 1.0})
    }

    /// `MONGODB-OIDC`'s `saslStart`: a token (`{jwt}`, the one-step
    /// conversation) logs in at once; otherwise (`{n}` or nothing, the
    /// human flow's first step) the answer is the tenant's issuer
    /// (`IdpInfo`: issuer, client id, scopes), and the token follows in
    /// `saslContinue`. The tenant comes from the TLS server name under
    /// `listener.tenant_sni_suffixes`, else from `n`'s prefix
    /// (`acme.alice`).
    async fn oidc_start(&mut self, cmd: &Document) -> std::result::Result<Document, MongoError> {
        let raw = Self::payload(cmd)?;
        let body = Document::from_reader(&mut raw.as_slice()).unwrap_or_default();
        let n = body.get_str("n").ok();
        let tenant = self.shared.d.login.tenant_named(n, self.sni());
        if body.contains_key("jwt") {
            return self.oidc_token(cmd, tenant).await;
        }
        let issuer = match &tenant {
            Some(t) => self.shared.d.login.mongo_issuer(t).await,
            None => None,
        };
        let (Some(tenant), Some(issuer)) = (tenant, issuer) else {
            metrics::counter!("sprig_mongo_auth_total", "mechanism" => "MONGODB-OIDC", "result" => "failed").increment(1);
            return Err(Self::auth_failed());
        };
        let mut info = doc! {"issuer": issuer.issuer};
        if let Some(c) = issuer.client_id {
            info.insert("clientId", c);
        }
        if let Some(sc) = issuer.request_scopes {
            info.insert("requestScopes", sc);
        }
        let mut bytes = Vec::new();
        info.to_writer(&mut bytes)
            .map_err(|e| MongoError::new(code::INTERNAL_ERROR, e.to_string()))?;
        self.oidc = Some(OidcState {
            pending: Some(tenant),
            claims: None,
        });
        Ok(doc! {"conversationId": 1, "done": false, "payload": Self::bin(bytes), "ok": 1.0})
    }

    /// The TLS server name, if any.
    fn sni(&self) -> Option<&str> {
        self.tls.as_ref().and_then(|t| t.sni.as_deref())
    }

    /// `MONGODB-OIDC`: the `{jwt}` payload of `cmd` logs in to `tenant`.
    async fn oidc_token(
        &mut self,
        cmd: &Document,
        tenant: Option<String>,
    ) -> std::result::Result<Document, MongoError> {
        let failed = || {
            metrics::counter!("sprig_mongo_auth_total", "mechanism" => "MONGODB-OIDC", "result" => "failed").increment(1);
            Self::auth_failed()
        };
        let raw = Self::payload(cmd)?;
        let body = Document::from_reader(&mut raw.as_slice()).map_err(|_| failed())?;
        let token = body.get_str("jwt").map_err(|_| failed())?;
        let svc = Arc::clone(&self.shared.d.login);
        if svc.admit(self.peer.ip()).is_err() {
            return Err(failed());
        }
        let Some(tenant) = tenant else {
            return Err(failed());
        };
        let r = svc
            .token_login(&sprig_auth::oidc::TokenLogin {
                protocol: sprig_auth::oidc::TokenProtocol::Mongodb,
                label: "mongo",
                tenant: &tenant,
                token,
                client_ip: self.peer.ip(),
                tls: self.tls.is_some(),
                client_cert: self.tls.as_ref().is_some_and(|t| t.client_cert),
                client_dn: self.tls.as_ref().and_then(|t| t.client_dn.as_ref()),
            })
            .await;
        let (principal, verified) = match r {
            Ok(v) => v,
            Err(d) => {
                let _ = failed();
                return Err(Self::refused(&d.error));
            }
        };
        metrics::counter!("sprig_mongo_auth_total", "mechanism" => "MONGODB-OIDC", "result" => "ok").increment(1);
        self.principal = Some(principal);
        self.oidc = Some(OidcState {
            pending: None,
            claims: Some(verified.claims),
        });
        Ok(doc! {"conversationId": 1, "done": true, "payload": Self::bin(Vec::new()), "ok": 1.0})
    }

    /// `saslContinue`: steps 5-9.
    pub(crate) async fn sasl_continue(
        &mut self,
        cmd: &Document,
    ) -> std::result::Result<Document, MongoError> {
        if self.scram.is_none()
            && let Some(tenant) = self.oidc.as_mut().and_then(|o| o.pending.take())
        {
            return self.oidc_token(cmd, Some(tenant)).await;
        }
        let Some(mut p) = self.scram.take() else {
            return Err(MongoError::new(
                code::PROTOCOL_ERROR_OR_AUTH,
                "No SASL session state found",
            ));
        };
        if let Some(principal) = p.finished.take() {
            // The empty round of an exchange without skipEmptyExchange.
            self.principal = Some(principal);
            metrics::counter!("sprig_mongo_auth_total", "mechanism" => "SCRAM-SHA-256", "result" => "ok").increment(1);
            return Ok(
                doc! {"conversationId": 1, "done": true, "payload": Self::bin(Vec::new()), "ok": 1.0},
            );
        }
        let verified = p.server.client_final(&Self::payload(cmd)?);
        let mut login = p.login.take().ok_or_else(Self::auth_failed)?;
        let outcome = if verified.is_ok() && p.real && p.admitted {
            Outcome::Verified
        } else {
            Outcome::WrongCredentials
        };
        login.proof_presented();
        let verdict = login.decide(outcome, AuthPath::Full).await;
        let principal = match (&verdict, login.principal()) {
            (AuthVerdict::Accept, Some(pr)) if pr.tenant.is_some() => pr.clone(),
            _ => {
                metrics::counter!("sprig_mongo_auth_total", "mechanism" => "SCRAM-SHA-256", "result" => "failed").increment(1);
                return Err(match &verdict {
                    AuthVerdict::Refuse(e) => Self::refused(e),
                    AuthVerdict::Accept => Self::auth_failed(),
                });
            }
        };
        let v = verified.map_err(|_| Self::auth_failed())?;
        if p.skip_empty {
            self.principal = Some(principal);
            metrics::counter!("sprig_mongo_auth_total", "mechanism" => "SCRAM-SHA-256", "result" => "ok").increment(1);
            Ok(doc! {"conversationId": 1, "done": true, "payload": Self::bin(v), "ok": 1.0})
        } else {
            p.finished = Some(principal);
            self.scram = Some(p);
            Ok(doc! {"conversationId": 1, "done": false, "payload": Self::bin(v), "ok": 1.0})
        }
    }

    /// The connection's SQL session, opened on first use.
    pub(crate) fn sql(&mut self) -> std::result::Result<&mut SqlSession, MongoError> {
        if self.sql.is_none() {
            let p = self
                .principal
                .as_ref()
                .ok_or_else(|| MongoError::new(code::UNAUTHORIZED, "not authenticated"))?;
            let s = SqlSession::open(
                &self.shared.d.sessions,
                &self.shared.d.executor,
                p,
                self.listener,
                self.generation,
                self.peer,
                self.tls.clone(),
                64 * 1024 * 1024,
            )
            .map_err(|e| MongoError::new(code::INTERNAL_ERROR, e.message))?;
            let mut s = s;
            s.set_client_dc(self.client_dc.clone());
            s.set_claims(self.oidc.as_ref().and_then(|o| o.claims.clone()));
            self.sql = Some(s);
        }
        self.sql
            .as_mut()
            .ok_or_else(|| MongoError::new(code::INTERNAL_ERROR, "no session"))
    }

    /// [`Self::dispatch`] guarded as SQL statements are: a request of
    /// `gateway.large_statement_bytes` or more runs on a blocking thread;
    /// one whose polls used 100 ms of a worker moves to one for the rest of
    /// its way; and a stalled runtime names the connection's session and
    /// stops its command, which answers 11601 `Interrupted`. The command's
    /// executor session is dropped then (its backend connection closes and
    /// rolls back); the next command opens another.
    pub(crate) async fn guarded_dispatch(&mut self, m: OpMsg, size: usize) -> (String, Document) {
        let (name, r) = self.guarded_reply(m, size).await;
        (name, r.into_document())
    }

    /// [`Self::guarded_dispatch`], its reply as [`Reply`] (BSON bytes for
    /// the replies built that way).
    pub(crate) async fn guarded_reply(&mut self, m: OpMsg, size: usize) -> (String, Reply) {
        use tracing::Instrument as _;
        // One trace span per command: the engine's statements record their
        // SLIs but no root span of their own, and their backend steps are
        // light children of this one.
        let span = tracing::info_span!(
            target: sprig_common::telemetry::trace::TARGET,
            "gateway.request",
            protocol = "mongo",
            request = m
                .body
                .iter()
                .next()
                .and_then(std::result::Result::ok)
                .map(|(k, _)| k),
            tenant = self.principal.as_ref().and_then(|p| p.tenant).map(|t| t.0),
            gateway_session = self.sql.as_ref().map(|s| s.session_id().0),
            result = tracing::field::Empty,
            error = tracing::field::Empty,
        );
        let (name, reply) = self
            .guarded_reply_traced(m, size)
            .instrument(span.clone())
            .await;
        if reply.ok() {
            span.record("result", "ok");
        } else {
            span.record("result", "error");
            span.record("error", true);
        }
        (name, reply)
    }

    async fn guarded_reply_traced(&mut self, m: OpMsg, size: usize) -> (String, Reply) {
        let threshold = usize::try_from(self.shared.large_request_bytes()).unwrap_or(usize::MAX);
        let Some(h) = self.sql.as_ref().map(SqlSession::handle) else {
            return crate::offload::run(size, threshold, Box::pin(self.dispatch(m))).await;
        };
        h.flags().take_kill_query();
        let name = m
            .body
            .iter()
            .next()
            .and_then(std::result::Result::ok)
            .map(|(k, _)| k.to_owned())
            .unwrap_or_default();
        let r = crate::offload::run_for(&h, size, threshold, async {
            tokio::select! {
                biased;
                r = Box::pin(self.dispatch(m)) => Some(r),
                () = h.flags().query_killed() => None,
            }
        })
        .await;
        if let Some(r) = r {
            return r;
        }
        h.flags().take_kill_query();
        metrics::counter!("sprig_mongo_commands_total", "command" => name.clone(), "result" => "interrupted").increment(1);
        (
            name,
            Reply::Doc(MongoError::new(code::INTERRUPTED, "operation was interrupted").to_doc()),
        )
    }

    /// Dispatches one `OP_MSG`: returns the command name and the reply.
    pub(crate) async fn dispatch(&mut self, m: OpMsg) -> (String, Reply) {
        self.raw = None;
        let started = std::time::Instant::now();
        // Decoding, and every walker after it, recurse once per level.
        if let Err(e) = depth_ok(&m.body) {
            return (String::new(), Reply::Doc(e.to_doc()));
        }
        let mut body = match m.body.to_document() {
            Ok(d) => d,
            Err(e) => {
                return (
                    String::new(),
                    Reply::Doc(
                        MongoError::new(code::BAD_VALUE, format!("invalid BSON: {e}")).to_doc(),
                    ),
                );
            }
        };
        let name = body.keys().next().cloned().unwrap_or_default();
        // Documents in kind 1 sequences: check the raw BSON, then merge.
        for s in &m.sequences {
            for d in &s.docs {
                if let Err(e) = sprig_doc::json::check_raw(d) {
                    return (name, Reply::Doc(e.to_doc()));
                }
            }
            let docs: Vec<Bson> = s
                .docs
                .iter()
                .filter_map(|d| d.to_document().ok())
                .map(Bson::Document)
                .collect();
            match body.get_mut(&s.identifier) {
                Some(Bson::Array(a)) => a.extend(docs),
                _ => {
                    body.insert(s.identifier.clone(), docs);
                }
            }
        }
        if name == "insert"
            && let Ok(rawdocs) = m.body.get_array("documents")
        {
            for d in rawdocs.into_iter().flatten() {
                if let bson::RawBsonRef::Document(raw) = d
                    && let Err(e) = sprig_doc::json::check_raw(raw)
                {
                    return (name, Reply::Doc(e.to_doc()));
                }
            }
        }
        if self.principal.is_none() && !PRE_AUTH.contains(&name.as_str()) {
            return (
                name.clone(),
                Reply::Doc(
                    MongoError::new(
                        code::UNAUTHORIZED,
                        format!("Command {name} requires authentication"),
                    )
                    .to_doc(),
                ),
            );
        }
        // Driver test suites' fail point, when the operator allows it.
        let tenant = self
            .principal
            .as_ref()
            .and_then(|p| p.tenant)
            .map_or(0, |t| t.0);
        if name == "configureFailPoint" {
            let r = if self.shared.test_commands() && self.principal.is_some() {
                self.shared.failpoints.configure(tenant, &body)
            } else {
                Err(MongoError::new(
                    code::COMMAND_NOT_FOUND,
                    "no such command: 'configureFailPoint'",
                ))
            };
            return (name, Reply::Doc(r.unwrap_or_else(|e| e.to_doc())));
        }
        let injected = if self.principal.is_some() && self.shared.test_commands() {
            let app = self
                .client_meta
                .as_ref()
                .and_then(|m| m.get_document("application").ok())
                .and_then(|a| a.get_str("name").ok())
                .map(str::to_owned);
            self.shared.failpoints.check(tenant, &name, app.as_deref())
        } else {
            None
        };
        if let Some(i) = &injected {
            if let Some(b) = i.block {
                tokio::time::sleep(b).await;
            }
            if i.close {
                // A statement of a transaction on the storage engine cut
                // off by the closed connection aborts the transaction, as
                // a `mongos` that loses its client mid-transaction does.
                if body.get_bool("autocommit") == Ok(false)
                    && !matches!(name.as_str(), "commitTransaction" | "abortTransaction")
                    && let Some(Bson::Binary(b)) =
                        body.get_document("lsid").ok().and_then(|l| l.get("id"))
                {
                    let lsid = b.bytes.clone();
                    super::engine::abort_session(self, &lsid).await;
                }
                self.close_now = true;
                return (name, Reply::Doc(Document::new()));
            }
            if let Some(c) = i.error_code {
                let mut e = MongoError::new(c, "Failing command via 'failCommand' failpoint");
                if let Some(l) = &i.labels {
                    for x in l {
                        let known = [
                            "RetryableWriteError",
                            "TransientTransactionError",
                            "UnknownTransactionCommitResult",
                            "NoWritesPerformed",
                            "ResumableChangeStreamError",
                            "NonResumableChangeStreamError",
                            "SystemOverloadedError",
                            "RetryableError",
                        ];
                        if let Some(k) = known.iter().find(|k| **k == x.as_str()) {
                            e = e.label(k);
                        }
                    }
                } else {
                    // The labels a MongoDB server attaches itself.
                    let ending = matches!(name.as_str(), "commitTransaction" | "abortTransaction");
                    let in_txn = body.get_bool("autocommit") == Ok(false) && !ending;
                    let retryable = super::retry::applies(&name, &body) || ending;
                    if retryable && super::retry::retryable_code(c) {
                        e = e.label("RetryableWriteError");
                    }
                    // LockTimeout (24) is transient for a transaction's
                    // statements and its commit, as MongoDB labels it.
                    if (in_txn && (matches!(c, 24 | 112 | 251) || super::retry::retryable_code(c)))
                        || (ending && matches!(c, 24 | 251))
                    {
                        e = e.label("TransientTransactionError");
                    }
                }
                let mut d = e.to_doc();
                // A state-change error carries the node's topology version,
                // as `mongod` and `mongos` attach it: a driver then knows
                // the node didn't change and keeps using it, instead of
                // waiting for its next `hello` (up to `maxAwaitTimeMS`).
                if matches!(c, 91 | 189 | 10058 | 10107 | 11600 | 11602 | 13435 | 13436) {
                    d.insert(
                        "topologyVersion",
                        doc! {"processId": self.shared.process_id, "counter": 0i64},
                    );
                }
                return (name, Reply::Doc(d));
            }
        }
        // The other two fail points of the drivers' tests.
        let mut close_after = false;
        if self.principal.is_some() && self.shared.test_commands() {
            if name == "getMore"
                && let Some(c) = self
                    .shared
                    .failpoints
                    .named(tenant, "failGetMoreAfterCursorCheckout")
                    .and_then(|i| i.error_code)
            {
                let mut e =
                    MongoError::new(c, "Failing getMore via failGetMoreAfterCursorCheckout");
                // A MongoDB 4.4+ server marks errors a change stream may
                // resume after.
                if matches!(
                    c,
                    6 | 7
                        | 63
                        | 89
                        | 91
                        | 133
                        | 150
                        | 189
                        | 234
                        | 262
                        | 9001
                        | 10107
                        | 11600
                        | 11602
                        | 13388
                        | 13435
                        | 13436
                ) {
                    e = e.label("ResumableChangeStreamError");
                }
                return (name, Reply::Doc(e.to_doc()));
            }
            if super::retry::applies(&name, &body)
                && let Some(i) = self
                    .shared
                    .failpoints
                    .named(tenant, "onPrimaryTransactionalWrite")
            {
                if let Some(c) = i.error_code {
                    let mut e = MongoError::new(c, "Failing write via onPrimaryTransactionalWrite");
                    if super::retry::retryable_code(c) {
                        e = e.label("RetryableWriteError");
                    }
                    return (name, Reply::Doc(e.to_doc()));
                }
                close_after = i.close;
            }
        }
        // The connection's token before the command: a command that commits
        // answers with its own commit timestamp as `operationTime`.
        let token_before = sprig_engine::reads::session_token();
        let r = match name.as_str() {
            // Boxed, as `run` is: this future stays small, and
            // creating it (once per command) copies little.
            "hello" | "isMaster" | "ismaster" => Box::pin(self.hello(&body, false)).await,
            "saslStart" => Box::pin(self.sasl_start(&body)).await,
            "saslContinue" => Box::pin(self.sasl_continue(&body)).await,
            "logout" => {
                self.principal = None;
                self.oidc = None;
                if let Some(s) = self.sql.take() {
                    s.close().await;
                }
                Ok(doc! {"ok": 1.0})
            }
            _ => {
                // A read for a copy runs there; a shadow connection's
                // command reads under its read preference's rules.
                if let Some(d) = Box::pin(self.ship_read(&name, &body)).await {
                    Ok(d)
                } else if let Some(p) = self.follow_policy(&body) {
                    Box::pin(sprig_engine::reads::scope(
                        p,
                        super::commands::run(self, &name, &body),
                    ))
                    .await
                } else {
                    Box::pin(super::commands::run(self, &name, &body)).await
                }
            }
        };
        if close_after {
            // The write committed; the client never hears.
            self.close_now = true;
            return (name, Reply::Doc(Document::new()));
        }
        command_metrics(&name, r.is_ok(), started.elapsed());
        // A reply the handler built as BSON bytes gets the
        // same fields as a document reply (below), appended.
        let wce = injected
            .as_ref()
            .is_some_and(|i| i.write_concern_error.is_some());
        let r = match (r, self.raw.take()) {
            (Ok(d), Some(mut raw)) if d.is_empty() && !wce => {
                use bson::RawBson;
                raw.append("ok", RawBson::Double(1.0));
                let ts = cluster_time();
                raw.append(
                    "operationTime",
                    RawBson::Timestamp(super::follow::operation_time(token_before, ts)),
                );
                let mut sig = RawDocumentBuf::new();
                sig.append(
                    "hash",
                    RawBson::Binary(bson::Binary {
                        subtype: bson::spec::BinarySubtype::Generic,
                        bytes: vec![0; 20],
                    }),
                );
                sig.append("keyId", RawBson::Int64(0));
                let mut ct = RawDocumentBuf::new();
                ct.append("clusterTime", RawBson::Timestamp(ts));
                ct.append("signature", RawBson::Document(sig));
                raw.append("$clusterTime", RawBson::Document(ct));
                return (name, Reply::Raw(raw));
            }
            (Ok(d), Some(raw)) if d.is_empty() => Ok(raw
                .to_document()
                .unwrap_or_else(|e| MongoError::new(code::INTERNAL_ERROR, e.to_string()).to_doc())),
            (r, _) => r,
        };
        let doc = match r {
            Ok(mut d) => {
                if !d.contains_key("ok") {
                    d.insert("ok", 1.0);
                }
                // Cluster time, unsigned for now: drivers gossip it and
                // send `afterClusterTime` in causally consistent sessions;
                // such reads go to writers.
                if !matches!(
                    name.as_str(),
                    "hello" | "isMaster" | "ismaster" | "saslStart" | "saslContinue"
                ) {
                    let ts = cluster_time();
                    d.insert(
                        "operationTime",
                        super::follow::operation_time(token_before, ts),
                    );
                    d.insert(
                        "$clusterTime",
                        doc! {"clusterTime": ts, "signature": {"hash": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![0; 20] }, "keyId": 0i64}},
                    );
                }
                if let Some(w) = injected.and_then(|i| i.write_concern_error) {
                    let code = w
                        .get("code")
                        .and_then(sprig_doc::filter::as_i64)
                        .unwrap_or(0);
                    let retryable = super::retry::applies(&name, &body)
                        || matches!(name.as_str(), "commitTransaction" | "abortTransaction");
                    if retryable
                        && i32::try_from(code).is_ok_and(super::retry::retryable_code)
                        && !w.contains_key("errorLabels")
                    {
                        d.insert("errorLabels", vec!["RetryableWriteError"]);
                    }
                    if let Ok(l) = w.get_array("errorLabels") {
                        d.insert("errorLabels", l.clone());
                    }
                    d.insert("writeConcernError", w);
                }
                d
            }
            Err(e) => e.to_doc(),
        };
        (name, Reply::Doc(doc))
    }
}

/// A command's two metric handles (`sprig_mongo_commands_total` by
/// result, `sprig_mongo_command_duration_seconds`).
#[derive(Clone)]
struct CommandMetrics {
    ok: metrics::Counter,
    error: metrics::Counter,
    duration: metrics::Histogram,
}

/// Commands whose handles a runtime thread keeps; past this many names,
/// each call registers as the macros do.
const COMMAND_METRICS_MAX: usize = 256;

thread_local! {
    /// The handles by command name, per runtime thread (registering them
    /// with their labels on every command cost about 2% of a point read's
    /// gateway CPU).
    static COMMAND_METRICS: std::cell::RefCell<std::collections::HashMap<String, CommandMetrics>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

fn command_metrics(name: &str, ok: bool, took: Duration) {
    let register = || CommandMetrics {
        ok: metrics::counter!("sprig_mongo_commands_total", "command" => name.to_owned(), "result" => "ok"),
        error: metrics::counter!("sprig_mongo_commands_total", "command" => name.to_owned(), "result" => "error"),
        duration: metrics::histogram!("sprig_mongo_command_duration_seconds", "command" => name.to_owned()),
    };
    let m = COMMAND_METRICS.with(|c| {
        let mut c = c.borrow_mut();
        if let Some(m) = c.get(name) {
            return m.clone();
        }
        let m = register();
        if c.len() < COMMAND_METRICS_MAX {
            c.insert(name.to_owned(), m.clone());
        }
        m
    });
    if ok {
        m.ok.increment(1);
    } else {
        m.error.increment(1);
    }
    m.duration.record(took.as_secs_f64());
}

static CLUSTER_TIME: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// This gateway's cluster time: wall-clock seconds and a counter, never
/// going backwards (a hybrid logical clock, without gossip between
/// gateways yet).
pub(crate) fn cluster_time() -> bson::Timestamp {
    // Never below what this node has made visible (a hybrid logical clock
    // timestamp in MongoDB's form), so an operation time taken from it
    // covers every commit the client could have seen here.
    if let Some(v) = super::follow::visible_packed() {
        CLUSTER_TIME.fetch_max(v, Ordering::SeqCst);
    }
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let wall = secs << 32;
    let mut cur = CLUSTER_TIME.load(Ordering::SeqCst);
    let v = loop {
        let next = wall.max(cur + 1);
        match CLUSTER_TIME.compare_exchange(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => break next,
            Err(c) => cur = c,
        }
    };
    bson::Timestamp {
        time: u32::try_from(v >> 32).unwrap_or(u32::MAX),
        increment: u32::try_from(v & 0xFFFF_FFFF).unwrap_or(0),
    }
}

/// Codes: the shared table plus `ProtocolError` (17).
mod code {
    pub(crate) use sprig_proto_mongo::errors::code::*;
    pub(crate) const PROTOCOL_ERROR_OR_AUTH: i32 = 17;
    pub(crate) const INTERRUPTED: i32 = 11601;
}

/// Most levels of documents and arrays a client's BSON may nest, as
/// MongoDB's `maxBSONDepth` (and the insert check, `check_raw`).
pub(crate) const MAX_BSON_DEPTH: usize = 200;

/// Checks that `d` nests at most [`MAX_BSON_DEPTH`] levels, walking the raw
/// bytes before anything decodes them (decoding recurses once per level).
///
/// # Errors
/// `BadValue` past the limit or for malformed BSON.
pub(crate) fn depth_ok(d: &bson::RawDocument) -> std::result::Result<(), MongoError> {
    fn walk(v: bson::RawBsonRef<'_>, depth: usize) -> std::result::Result<(), MongoError> {
        let deep = || {
            MongoError::new(
                code::BAD_VALUE,
                format!("BSON nested deeper than {MAX_BSON_DEPTH} levels"),
            )
        };
        let bad =
            |e: bson::raw::Error| MongoError::new(code::BAD_VALUE, format!("invalid BSON: {e}"));
        match v {
            bson::RawBsonRef::Document(d) => {
                if depth >= MAX_BSON_DEPTH {
                    return Err(deep());
                }
                for e in d {
                    walk(e.map_err(bad)?.1, depth + 1)?;
                }
                Ok(())
            }
            bson::RawBsonRef::Array(a) => {
                if depth >= MAX_BSON_DEPTH {
                    return Err(deep());
                }
                for e in a {
                    walk(e.map_err(bad)?, depth + 1)?;
                }
                Ok(())
            }
            bson::RawBsonRef::JavaScriptCodeWithScope(c) => {
                walk(bson::RawBsonRef::Document(c.scope), depth)
            }
            _ => Ok(()),
        }
    }
    walk(bson::RawBsonRef::Document(d), 0)
}
