//! A whole HTTP core over a scripted executor, for route tests: Studio's
//! routes run as in production (sessions, `run_sql`, the tenant catalog
//! seam), and each statement is answered by a function of its text.
//! [`serve`] puts the core behind a real HTTP/1 listener on 127.0.0.1, so
//! a route gets a real request body.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::Value;
use sprig_auth::Principal;
use sprig_common::ids::{TenantId, UserId};
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::StatusFlags;
use sprig_proto_mysql::packets::OkPacket;

use super::StudioState;
use crate::http::sql::Caller;
use crate::http::{ConnInfo, Core};
use crate::pipeline::{
    EndOfRows, ExecCtx, ExecSummary, Executor, LoginInfo, Request, ResultSink, RowFormat,
    RowValues, SessionExec, text_column,
};

/// What the scripted executor answers a statement with.
pub(crate) enum Answer {
    /// A result: column names and text rows.
    Rows(Vec<&'static str>, Vec<Vec<Option<String>>>),
    /// An error.
    Fail(SprigError),
    /// OK.
    Ok,
}

/// The script: an answer for each statement's text.
pub(crate) type Script = Arc<dyn Fn(&str) -> Answer + Send + Sync>;

struct Scripted(Script);

impl Executor for Scripted {
    fn open(&self, _login: &LoginInfo) -> Box<dyn SessionExec> {
        Box::new(ScriptedSession(Arc::clone(&self.0)))
    }
}

struct ScriptedSession(Script);

#[async_trait]
impl SessionExec for ScriptedSession {
    async fn execute(
        &mut self,
        _cx: &mut ExecCtx<'_>,
        req: Request,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        let Request::Query { sql, .. } = req else {
            return Err(SprigError::internal(
                "the scripted executor answers queries only",
            ));
        };
        let text = String::from_utf8_lossy(&sql).into_owned();
        let lower = text.trim().to_ascii_lowercase();
        let answer = if matches!(
            lower.as_str(),
            "start transaction read only" | "rollback" | "commit"
        ) {
            Answer::Ok
        } else {
            (self.0)(&text)
        };
        match answer {
            Answer::Ok => out.ok(OkPacket::new(StatusFlags::AUTOCOMMIT)).await?,
            Answer::Fail(e) => out.error(&e).await?,
            Answer::Rows(cols, rows) => {
                let charset = u16::from(out.wire().persona.greeting_collation());
                let defs: Vec<_> = cols.iter().map(|c| text_column(c, charset)).collect();
                out.begin_rows(&defs, RowFormat::Text).await?;
                for r in &rows {
                    let cells: Vec<Option<&[u8]>> =
                        r.iter().map(|c| c.as_deref().map(str::as_bytes)).collect();
                    out.row(RowValues::Text(&cells)).await?;
                }
                out.end_rows(EndOfRows {
                    status: StatusFlags::AUTOCOMMIT,
                    warnings: 0,
                })
                .await?;
            }
        }
        Ok(ExecSummary {
            status: Some(StatusFlags::AUTOCOMMIT),
            prepared: None,
            db: None,
        })
    }

    async fn init_db(&mut self, _cx: &mut ExecCtx<'_>, _schema: &str) -> Result<()> {
        Ok(())
    }

    async fn reset(&mut self, _cx: &mut ExecCtx<'_>) -> Result<()> {
        Ok(())
    }

    /// The scripted executor is no engine: it names no relation beyond
    /// what the token walk finds, so `ai.share_data` tests decide by the
    /// token walk (an engine that can't tell or refuses turns sharing off:
    /// `pipeline::relations::share_dbs`).
    fn relations_of(&self, _text: &[u8]) -> Result<Option<crate::pipeline::Relations>> {
        Ok(Some(crate::pipeline::Relations::default()))
    }
}

/// Refuses every data call's credentials: Studio's routes use session
/// tokens.
struct NoAuth;

#[async_trait]
impl crate::http::auth::HttpAuthenticator for NoAuth {
    async fn authenticate(&self, _creds: &crate::http::auth::HttpCredentials) -> Result<Principal> {
        Err(SprigError::standard(1045, *b"28000", "Access denied"))
    }
}

/// A core whose SQL is answered by `script`, with Studio `st`.
pub(crate) fn core(script: Script, st: StudioState) -> Arc<Core> {
    let sessions = Arc::new(crate::session::SessionTable::new(Arc::new(
        sprig_common::time::SystemClock,
    )));
    let dc = sprig_common::ids::DcId::new("dc-a").unwrap();
    let engine = Arc::new(crate::http::sql::SqlEngine {
        executor: Arc::new(Scripted(script)),
        sessions,
        api: crate::http::settings::ApiSettingsSource::Fixed(
            crate::http::settings::ApiSettings::default(),
        ),
        frontend: crate::mysql::settings::SettingsSource::Fixed(
            crate::mysql::settings::FrontendSettings::default(),
        ),
        hostname: "gw".into(),
        dc: dc.to_string(),
        gateway_id: "gw-test".into(),
        peers: None,
        txns: crate::http::sql::TxnRegistry::default(),
        draining: Arc::new(AtomicBool::new(false)),
        limiter: None,
        tenants: None,
        languages: crate::http::lang::Languages::default(),
    });
    let store = Arc::new(sprig_meta::MemStore::new(sprig_meta::Tier::Dc(dc)));
    Arc::new(Core {
        engine,
        auth: Arc::new(NoAuth),
        admin: Arc::new(crate::http::admin::AdminApi::new(
            store,
            "gw-test".into(),
            None,
            Arc::new(|_: &str| false),
        )),
        studio: Arc::new(st),
    })
}

/// Ann (user 3) of tenant `acme` (7), from 127.0.0.1.
pub(crate) fn principal() -> Principal {
    Principal {
        tenant: Some(TenantId(7)),
        tenant_name: Some("acme".into()),
        user_id: Some(UserId(3)),
        user: "ann".into(),
        host: "%".into(),
        client_ip: std::net::IpAddr::from([127, 0, 0, 1]),
        must_change_password: false,
        limits: sprig_auth::store::AccountLimits::default(),
        auth_version: 0,
        backend: sprig_auth::BackendTarget {
            cluster: sprig_common::ids::ClusterId::new("dc-a-c1").unwrap(),
            user: "root".into(),
            credentials: "env:SPRIG_TEST_BACKEND".parse().unwrap(),
        },
    }
}

/// [`principal`] as a caller with `authorization`.
pub(crate) fn caller(authorization: Option<String>) -> Caller {
    Caller {
        principal: principal(),
        peer: "127.0.0.1:5000".parse().unwrap(),
        tls: None,
        listener: "http",
        generation: 0,
        authorization,
        client_dc: None,
    }
}

/// A Studio session for [`principal`] signed in with `amr`: its
/// `Authorization` header.
pub(crate) async fn session(core: &Core, amr: &[&str]) -> String {
    let limits = sprig_auth::token::Limits {
        idle: Duration::from_secs(600),
        max_age: Duration::from_secs(3600),
        access_ttl: Duration::from_secs(600),
    };
    let issued = core
        .studio
        .tokens
        .issue(
            principal(),
            "studio",
            limits,
            SystemTime::now(),
            amr.iter().map(|a| (*a).to_owned()).collect(),
            None,
        )
        .await
        .unwrap();
    format!("Bearer {}", issued.access_token)
}

/// Serves `core` (Studio's routes, as the HTTP front end does) on a
/// loopback port; its address.
pub(crate) async fn serve(core: Arc<Core>) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((s, peer)) = listener.accept().await {
            let core = Arc::clone(&core);
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req| {
                    let core = Arc::clone(&core);
                    async move {
                        let info = ConnInfo {
                            peer,
                            tls: None,
                            listener: "http",
                            generation: 0,
                        };
                        let r = match super::handle(&core, &info, req).await {
                            Ok(r) => r,
                            Err(_) => hyper::Response::builder()
                                .status(404)
                                .body(tonic::body::Body::empty())
                                .unwrap(),
                        };
                        Ok::<_, Infallible>(r)
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(s), svc)
                    .await;
            });
        }
    });
    addr
}

/// `method path` with `body` and `authorization` to [`serve`]'s `addr`:
/// the status and the JSON reply.
pub(crate) async fn send(
    addr: SocketAddr,
    method: &str,
    path: &str,
    authorization: &str,
    body: Value,
) -> (u16, Value) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = hyper::Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path}"))
        .header("authorization", authorization)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let r = client.request(req).await.unwrap();
    let status = r.status().as_u16();
    let bytes = r.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}
