//! The REST router: requests are matched against
//! [`sprig_api::rest::ROUTES`] and run the same implementation as the gRPC
//! services.
//!
//! - `Sql.Execute`: one JSON reply, up to `api.rest.max_buffered_bytes`.
//! - `Sql.Query`: NDJSON with `Accept: application/x-ndjson` (one line per
//!   message; an error ends the stream with `{"error": {...}}`), otherwise
//!   one JSON array of the messages.
//! - `Transactions.*`: handles.
//! - `Gateways.*`: this gateway; every other `/admin/v1/` route is
//!   forwarded to the controllers.
//! - `GET /v1/openapi.json`, `GET /admin/v1/openapi.json`.
//!
//! Errors are SprigDB's REST error JSON with the status from
//! [`sprig_api::status`]; 401 carries `WWW-Authenticate`, 429 and
//! 503 carry `Retry-After`.

use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt as _;
use http_body_util::{BodyExt, Full, Limited, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{self, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use serde_json::{Value, json};
use sprig_api::proto::internal::{ForwardReply, ForwardRequest};
use sprig_api::rest::{self as routes, Matched};
use sprig_api::results;
use sprig_api::status::{self, ErrorBody};
use sprig_common::{SprigCode, SprigError};
use tokio::sync::mpsc;
use tonic::body::Body;

use super::sink::Item;
use super::sql::{CHANNEL_DEPTH, Caller, SqlCall, collect};
use super::{ConnInfo, Core};

/// The `x-sprig-tenant` header.
pub const TENANT_HEADER: &str = "x-sprig-tenant";
/// Set on calls forwarded between gateways.
pub const FORWARDED_HEADER: &str = "x-sprig-forwarded";

fn json_response(status: u16, v: &Value) -> Response<Body> {
    let body = Bytes::from(serde_json::to_vec(v).unwrap_or_default());
    bytes_response(status, body)
}

fn bytes_response(status: u16, body: Bytes) -> Response<Body> {
    let mut r = Response::new(Body::new(Full::new(body)));
    *r.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    r
}

/// The REST error response for `e`.
#[must_use]
pub fn error_response(e: &SprigError) -> Response<Body> {
    let (code, body) = status::to_rest(e);
    let mut r = json_response(code, &serde_json::to_value(&body).unwrap_or_default());
    let h = r.headers_mut();
    if code == 401 {
        h.insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static(super::auth::WWW_AUTHENTICATE),
        );
    }
    if matches!(code, 429 | 503) {
        h.insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    }
    r
}

fn header(req: &Request<Incoming>, name: &str) -> Option<String> {
    req.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

async fn read_body(req: Request<Incoming>, max: usize) -> Result<Bytes, SprigError> {
    let limited = Limited::new(req.into_body(), max);
    match limited.collect().await {
        Ok(c) => Ok(c.to_bytes()),
        Err(e) if e.is::<http_body_util::LengthLimitError>() => Err(SprigError::new(
            SprigCode::RequestTooLarge,
            format!("the request body is over api.max_request_bytes ({max})"),
        )),
        Err(e) => Err(SprigError::new(
            SprigCode::AdminRequestInvalid,
            format!("can't read the request body: {e}"),
        )),
    }
}

fn parse_json(body: &[u8]) -> Result<Value, SprigError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(json!({}));
    }
    serde_json::from_slice(body).map_err(|e| {
        SprigError::new(
            SprigCode::AdminRequestInvalid,
            format!("the body isn't JSON: {e}"),
        )
    })
}

fn s(v: &Value, k: &str) -> String {
    v.get(k).and_then(Value::as_str).unwrap_or("").to_owned()
}

fn b(v: &Value, k: &str) -> bool {
    v.get(k).and_then(Value::as_bool).unwrap_or(false)
}

/// Who an admin call is relayed for: the peer, and whether a reverse
/// proxy's headers came with the request.
fn relay_client(info: &ConnInfo, req: &Request<Incoming>) -> super::admin::RelayClient {
    super::admin::RelayClient::of(Some(info.peer.ip()), |h| req.headers().contains_key(h))
}

/// Handles one REST request.
pub async fn handle(core: &Arc<Core>, info: &ConnInfo, req: Request<Incoming>) -> Response<Body> {
    let path = req.uri().path().to_owned();
    let method = req.method().clone();
    if method == Method::GET && path == "/v1/openapi.json" {
        return json_response(200, &routes::openapi(false));
    }
    if method == Method::GET && path == "/admin/v1/openapi.json" {
        return json_response(200, &routes::openapi(true));
    }
    if method == Method::GET && path == crate::node_engine::UNITS_PATH {
        let auth = header(&req, "authorization");
        let client = relay_client(info, &req);
        return match core.admin.authorized(auth.as_deref(), client).await {
            Ok(()) => json_response(200, &crate::node_engine::units_report()),
            Err(e) => error_response(&e),
        };
    }
    if method == Method::GET && path == crate::ops::clock::CLOCK_PATH {
        // Unauthenticated: only this node's time (other nodes' clock watch).
        return json_response(200, &crate::ops::clock::report());
    }
    if method == Method::POST
        && (path == crate::ops::drain::DRAIN_PATH || path == crate::ops::drain::UNDRAIN_PATH)
    {
        return node_drain(core, info, req, path == crate::ops::drain::DRAIN_PATH)
            .await
            .unwrap_or_else(|e| error_response(&e));
    }
    if method == Method::POST && path == crate::node_engine::REPLACE_PATH {
        return replace_replica(core, info, req)
            .await
            .unwrap_or_else(|e| error_response(&e));
    }
    if method == Method::POST && path.starts_with(crate::ops::splits::SHARDS_PATH) {
        return shards_admin(core, info, req, path)
            .await
            .unwrap_or_else(|e| error_response(&e));
    }
    if method == Method::POST && path.starts_with(crate::backup::ROUTE) {
        return backups(core, info, req, path)
            .await
            .unwrap_or_else(|e| error_response(&e));
    }
    if method == Method::POST && path.starts_with(crate::keys::ROUTE) {
        return engine_keys(core, info, req, path)
            .await
            .unwrap_or_else(|e| error_response(&e));
    }
    let Some(m) = routes::find(method.as_str(), &path) else {
        let (status_code, msg) = if routes::path_known(&path) {
            (405, format!("{method} is not allowed on {path}"))
        } else {
            (404, format!("no route {method} {path}"))
        };
        let e = SprigError::new(SprigCode::AdminRequestInvalid, msg);
        let (_, body) = status::to_rest(&e);
        return json_response(status_code, &serde_json::to_value(body).unwrap_or_default());
    };
    let rpc = m.route.short_name();
    metrics::counter!("sprig_api_requests_total", "service" => m.route.service, "method" => m.route.rpc, "protocol" => "rest").increment(1);
    // Change streams as SSE, WebSocket
    // or NDJSON.
    if rpc == "Changes.Watch" {
        let db = m.vars.get("database").cloned().unwrap_or_default();
        return super::changes::rest(core, info, &db, req)
            .await
            .unwrap_or_else(|e| error_response(&e));
    }
    let r = if m.route.is_admin() {
        admin(core, info, m, req).await
    } else {
        data(core, info, &rpc, m, req).await
    };
    r.unwrap_or_else(|e| error_response(&e))
}

/// `POST /admin/v1/engine/replicas:replace` (this gateway's own engine,
/// not a controller route): `{"dead": 1, "new": 4, "new_addr":
/// "host:port", "timeout_seconds": 600}` replaces a lost replica in every
/// unit this node holds, answering within `timeout_seconds` (all units).
/// `POST /admin/v1/engine/drain` (body `{"deadline_seconds", "reason"}`)
/// and `/admin/v1/engine/undrain`: this gateway's own engine node; see
/// [`crate::ops::drain`].
async fn node_drain(
    core: &Arc<Core>,
    info: &ConnInfo,
    req: Request<Incoming>,
    drain: bool,
) -> Result<Response<Body>, SprigError> {
    let auth = header(&req, "authorization");
    core.admin
        .authorized(auth.as_deref(), relay_client(info, &req))
        .await?;
    let body = parse_json(&read_body(req, 64 << 10).await?)?;
    let dc = crate::ops::dc().ok_or_else(|| {
        SprigError::new(
            SprigCode::AdminRequestInvalid,
            "this gateway's engine doesn't replicate",
        )
    })?;
    if !drain {
        let state = crate::ops::drain::undrain_local(dc.as_ref()).await?;
        return Ok(json_response(200, &json!({"state": state})));
    }
    let deadline = std::time::Duration::from_secs(
        body.get("deadline_seconds")
            .and_then(Value::as_u64)
            .unwrap_or(90),
    );
    let reason = s(&body, "reason");
    let report = crate::ops::drain::drain_local(dc.as_ref(), deadline, &reason).await?;
    Ok(json_response(
        200,
        &serde_json::to_value(report).unwrap_or_default(),
    ))
}

async fn replace_replica(
    core: &Arc<Core>,
    info: &ConnInfo,
    req: Request<Incoming>,
) -> Result<Response<Body>, SprigError> {
    let auth = header(&req, "authorization");
    core.admin
        .authorized(auth.as_deref(), relay_client(info, &req))
        .await?;
    let body = parse_json(&read_body(req, 64 << 10).await?)?;
    let bad = |m: String| SprigError::new(SprigCode::AdminRequestInvalid, m);
    let id = |k: &str| {
        body.get(k)
            .and_then(Value::as_u64)
            .ok_or_else(|| bad(format!("'{k}' (a node id) is required")))
    };
    let (dead, new) = (id("dead")?, id("new")?);
    let addr = match body.get("new_addr").and_then(Value::as_str) {
        None | Some("") => None,
        Some(a) => Some(
            a.parse()
                .map_err(|_| bad(format!("'new_addr' must be host:port, not '{a}'")))?,
        ),
    };
    // The whole replacement's limit (every unit), answered by then.
    let timeout = body.get("timeout_seconds").and_then(Value::as_u64).map_or(
        crate::ops::replicate::REPLACE_LOST_TIMEOUT,
        std::time::Duration::from_secs,
    );
    let report = crate::ops::replicate::replace_lost(dead, new, addr, timeout).await?;
    Ok(json_response(
        200,
        &serde_json::to_value(report).unwrap_or_default(),
    ))
}

/// `POST /admin/v1/engine/backups:<action>` (this gateway's own engine,
/// not a controller route): see [`crate::backup`].
async fn backups(
    core: &Arc<Core>,
    info: &ConnInfo,
    req: Request<Incoming>,
    path: String,
) -> Result<Response<Body>, SprigError> {
    let auth = header(&req, "authorization");
    core.admin
        .authorized(auth.as_deref(), relay_client(info, &req))
        .await?;
    let forwarded = header(&req, "x-sprig-forwarded").is_some();
    let body = read_body(req, 64 << 10).await?;
    // A restore into a replicated tenant writes through the target unit's
    // log: it runs on the node leading that unit (SE762); so does a cancel
    // of an unfinished one (SE1960).
    let target = if path.ends_with(":restore") {
        "into"
    } else if path.ends_with(":cancel") {
        "tenant"
    } else {
        ""
    };
    if !forwarded
        && !target.is_empty()
        && let Some(into) = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|v| v.get(target).and_then(Value::as_u64))
        && let Some(node) = crate::backup::leader_elsewhere(into)
    {
        return restore_on_leader(core, node, &path, auth.as_deref(), body).await;
    }
    let caller = info.peer.to_string();
    let v = tokio::task::spawn_blocking(move || crate::backup::handle(&path, &body, &caller))
        .await
        .map_err(|e| SprigError::internal(format!("backups: {e}")))??;
    Ok(json_response(200, &v))
}

/// `POST /admin/v1/engine/keys:<action>` (this gateway's own engine, not
/// a controller route): see [`crate::keys`].
async fn engine_keys(
    core: &Arc<Core>,
    info: &ConnInfo,
    req: Request<Incoming>,
    path: String,
) -> Result<Response<Body>, SprigError> {
    let auth = header(&req, "authorization");
    core.admin
        .authorized(auth.as_deref(), relay_client(info, &req))
        .await?;
    let body = read_body(req, 64 << 10).await?;
    let v = tokio::task::spawn_blocking(move || crate::keys::handle(&path, &body))
        .await
        .map_err(|e| SprigError::internal(format!("keys: {e}")))??;
    Ok(json_response(200, &v))
}

/// Sends a backups route to the gateway of Raft node `node` (its plain
/// HTTP listener) with the caller's credential, and returns its answer.
async fn restore_on_leader(
    core: &Arc<Core>,
    node: u64,
    path: &str,
    auth: Option<&str>,
    body: Bytes,
) -> Result<Response<Body>, SprigError> {
    let unknown = || {
        SprigError::new(
            SprigCode::NotLeader,
            format!(
                "the restore's target tenant is led by engine node {node}, whose gateway isn't \
                 known here; run it on that node's gateway"
            ),
        )
    };
    let peers = core.engine.peers.as_ref().ok_or_else(unknown)?;
    let gw = peers
        .gateways()
        .await?
        .into_iter()
        .find(|g| g.raft_node == Some(node))
        .ok_or_else(unknown)?;
    let port = gw.listeners.get("http").copied().ok_or_else(unknown)?;
    let req = super::admin::relay_request(
        &format!("http://{}:{port}{path}", gw.addr),
        &Method::POST,
        auth,
        None,
        None,
        body,
    )?;
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<Full<Bytes>>();
    tracing::info!(node, gateway = %gw.gateway_id, "backups: the restore runs on the target tenant's leader");
    let resp = tokio::time::timeout(std::time::Duration::from_secs(3600), client.request(req))
        .await
        .map_err(|_| {
            SprigError::internal("the leader's gateway didn't finish the restore in an hour")
        })?
        .map_err(|e| SprigError::internal(format!("the leader's gateway is unreachable: {e}")))?;
    let status = resp.status().as_u16();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| SprigError::internal(format!("the leader's reply broke off: {e}")))?
        .to_bytes();
    Ok(bytes_response(status, bytes))
}

/// `POST /admin/v1/engine/shards:<action>` (this gateway's own engine, not
/// a controller route): see [`crate::ops::splits`].
async fn shards_admin(
    core: &Arc<Core>,
    info: &ConnInfo,
    req: Request<Incoming>,
    path: String,
) -> Result<Response<Body>, SprigError> {
    let auth = header(&req, "authorization");
    core.admin
        .authorized(auth.as_deref(), relay_client(info, &req))
        .await?;
    let body = read_body(req, 64 << 10).await?;
    // A split takes only SQL tables (SE1691), distributed by leading
    // primary-key columns (SE1617): both come from the tenant's catalog.
    let cat = match crate::ops::splits::tenant_of(&body) {
        Some(t) if path.ends_with(":split") => shard_catalog(core, t).await,
        _ => None,
    };
    let v =
        tokio::task::spawn_blocking(move || crate::ops::splits::handle(&path, &body, cat.as_ref()))
            .await
            .map_err(|e| SprigError::internal(format!("shards: {e}")))??;
    Ok(json_response(200, &v))
}

/// The kinds of `tenant`'s catalog objects by engine object id, and its SQL
/// tables' primary keys; `None` when the catalog can't be read here now.
async fn shard_catalog(core: &Arc<Core>, tenant: u64) -> Option<crate::ops::splits::SplitCatalog> {
    let svc = core.engine.tenants.as_deref()?;
    let cat = svc
        .cache
        .get(
            sprig_common::ids::TenantId(tenant),
            sprig_catalog::Freshness::Latest,
        )
        .await
        .ok()?;
    let models = cat
        .objects
        .iter()
        .filter(|o| o.state != sprig_catalog::store::ObjectState::Dropped)
        .filter_map(|o| Some((u32::try_from(o.object_id.0).ok()?, o.kind.as_str())))
        .collect();
    let ec = crate::engine::catalog::of(&cat);
    let keys = ec
        .map(|ec| {
            ec.tables
                .iter()
                .filter_map(|(id, parsed)| {
                    let Ok(def) = parsed.as_ref() else {
                        return None;
                    };
                    let names = def
                        .pk
                        .iter()
                        .map_while(|i| def.columns.get(*i).map(|c| c.name.clone()))
                        .collect();
                    Some((u32::try_from(id.0).ok()?, (names, def.pk_parts.clone())))
                })
                .collect()
        })
        .unwrap_or_default();
    // SE1654: tables whose index files stay beside the tenant's unit.
    let index_files = ec
        .map(|ec| {
            ec.tables
                .iter()
                .filter_map(|(id, parsed)| {
                    let Ok(def) = parsed.as_ref() else {
                        return None;
                    };
                    let kind = crate::ops::splits::index_files_kind(def)?;
                    Some((u32::try_from(id.0).ok()?, kind))
                })
                .collect()
        })
        .unwrap_or_default();
    // SE2466: reference tables never split.
    let reference = ec
        .map(|ec| {
            ec.tables
                .iter()
                .filter(|(_, parsed)| parsed.as_ref().as_ref().is_ok_and(|d| d.reference))
                .filter_map(|(id, _)| u32::try_from(id.0).ok())
                .collect()
        })
        .unwrap_or_default();
    Some(crate::ops::splits::SplitCatalog {
        models,
        keys,
        index_files,
        reference,
    })
}

async fn admin(
    core: &Arc<Core>,
    info: &ConnInfo,
    m: Matched,
    req: Request<Incoming>,
) -> Result<Response<Body>, SprigError> {
    // `studio.operator_mtls` covers the Operators routes.
    super::studio::ops::operators_cert(core, info, req.uri().path())?;
    let auth = header(&req, "authorization");
    if m.route.service == "sprig.admin.v1.Gateways" {
        let v = core
            .admin
            .gateways(
                m.route.rpc,
                m.vars.get("name").map(String::as_str),
                auth.as_deref(),
                relay_client(info, &req),
            )
            .await?;
        return Ok(json_response(200, &v));
    }
    let method = req.method().clone();
    let pq = req
        .uri()
        .path_and_query()
        .map_or_else(|| req.uri().path().to_owned(), |p| p.as_str().to_owned());
    let max = core.engine.settings().max_request;
    let client = relay_client(info, &req);
    let body = read_body(req, max).await?;
    // The controller records the client's address, and without an admin
    // token answers an anonymous call only for a client on its machine.
    let r = core
        .admin
        .forward_for(&method, &pq, auth.as_deref(), body, Some(client))
        .await?;
    Ok(bytes_response(r.status, r.body))
}

async fn data(
    core: &Arc<Core>,
    info: &ConnInfo,
    rpc: &str,
    m: Matched,
    req: Request<Incoming>,
) -> Result<Response<Body>, SprigError> {
    let auth = header(&req, "authorization");
    let tenant = header(&req, TENANT_HEADER);
    let host = header(&req, "host");
    let client_dc = header(&req, "sprig-dc");
    // The data-inheritance space the call's session acts in.
    let space = header(&req, "sprig-space").filter(|s| !s.is_empty());
    let ndjson = header(&req, "accept").is_some_and(|a| a.contains("application/x-ndjson"));
    let api = core.engine.settings();
    let body = parse_json(&read_body(req, api.max_request).await?)?;
    let mut caller = core.caller(info, auth, tenant, host).await?;
    // The client's DC.
    caller.client_dc = crate::dc::hint("http", client_dc.as_deref()).known();
    let transaction = m
        .vars
        .get("transaction")
        .cloned()
        .unwrap_or_else(|| s(&body, "transaction"));
    // A handle owned by another gateway: forward the whole call.
    if !transaction.is_empty()
        && let Some(reply) = forward_if_remote(core, &caller, rpc, &m, &body, &transaction).await?
    {
        return Ok(bytes_response(
            u16::try_from(reply.http_status).unwrap_or(500),
            Bytes::from(reply.body_json),
        ));
    }
    // Outside a transaction, a call of a tenant another node leads runs
    // there; a streamed answer stays here (reads only: a write in it
    // answers retryably).
    if transaction.is_empty()
        && !ndjson
        && let Some(reply) =
            forward_to_leader(core, &caller, rpc, &m, &body, space.as_deref()).await?
    {
        return Ok(bytes_response(
            u16::try_from(reply.http_status).unwrap_or(500),
            Bytes::from(reply.body_json),
        ));
    }
    let (status_code, v) = super::sql::SPACE
        .scope(space, run_local(core, &caller, rpc, &m, &body, ndjson))
        .await?;
    match v {
        Local::Json(v) => Ok(json_response(status_code, &v)),
        Local::Rows(v, rows) => Ok(sprig_common::cpu::heavy(rows, || {
            json_response(status_code, &v)
        })),
        Local::Stream(resp) => Ok(resp),
    }
}

enum Local {
    Json(Value),
    /// A SQL result of this many rows.
    Rows(Value, usize),
    Stream(Response<Body>),
}

/// The call's request as proto3 JSON, with its path variables merged in.
fn request_json(m: &Matched, body: &Value) -> Value {
    let mut v = body.clone();
    if !v.is_object() {
        v = json!({});
    }
    for (k, val) in &m.vars {
        v[k] = Value::String(val.clone());
    }
    v
}

async fn forward_if_remote(
    core: &Arc<Core>,
    caller: &Caller,
    rpc: &str,
    m: &Matched,
    body: &Value,
    transaction: &str,
) -> Result<Option<ForwardReply>, SprigError> {
    let h = sprig_api::handle::TxnHandle::parse(transaction)?;
    if h.gateway_id == core.engine.gateway_id {
        return Ok(None);
    }
    let peers = core.engine.peers.as_ref().ok_or_else(|| {
        SprigError::new(
            SprigCode::ForwardFailed,
            format!(
                "the transaction is on gateway {}, and this gateway has no peer service",
                h.gateway_id
            ),
        )
    })?;
    metrics::counter!("sprig_api_txn_forwarded_total").increment(1);
    let req = ForwardRequest {
        authorization: super::auth::forwarded_authorization(
            caller.authorization.as_deref(),
            &caller.principal,
        ),
        method: rpc.to_owned(),
        request_json: request_json(m, body).to_string(),
        client_addr: caller.peer.to_string(),
    };
    Ok(Some(peers.forward(&h.gateway_id, req).await?))
}

/// The gateway of the node leading `tenant`'s engine unit, when another
/// node leads it and that node's gateway is known; `None`: run here (this
/// node leads it, the engine doesn't replicate, or no leader is known, in
/// which case a write answers retryably as before).
pub(crate) fn leader_gateway(
    core: &Core,
    tenant: Option<sprig_common::ids::TenantId>,
) -> Option<String> {
    let crate::node_engine::UnitLeader::Node(id) = crate::node_engine::tenant_leader(tenant?.0)
    else {
        return None;
    };
    let gw = crate::ops::nodes::directory()?.get(id)?.gateway_id;
    (gw != core.engine.gateway_id && core.engine.peers.is_some()).then_some(gw)
}

/// The key a call forwarded to the tenant's leader carries its session's
/// data-inheritance space under (the `Sprig-Space` header doesn't travel).
pub(crate) const SPACE_KEY: &str = "__sprig_space";

/// Forwards a data call outside a transaction to the gateway of the node
/// leading the caller's tenant unit: only the leader can commit the
/// tenant's writes (data, catalog changes, catalog records), so a call to
/// any other node runs there, as a wire login does.
async fn forward_to_leader(
    core: &Arc<Core>,
    caller: &Caller,
    rpc: &str,
    m: &Matched,
    body: &Value,
    space: Option<&str>,
) -> Result<Option<ForwardReply>, SprigError> {
    let Some(gw) = leader_gateway(core, caller.principal.tenant) else {
        return Ok(None);
    };
    let Some(peers) = core.engine.peers.as_ref() else {
        return Ok(None);
    };
    let mut request = request_json(m, body);
    if let Some(sp) = space {
        request[SPACE_KEY] = Value::String(sp.to_owned());
    }
    let req = ForwardRequest {
        authorization: super::auth::forwarded_authorization(
            caller.authorization.as_deref(),
            &caller.principal,
        ),
        method: rpc.to_owned(),
        request_json: request.to_string(),
        client_addr: caller.peer.to_string(),
    };
    tracing::debug!(tenant = ?caller.principal.tenant, gateway = gw, rpc, "data call forwarded to the tenant's leader");
    Ok(Some(peers.forward(&gw, req).await?))
}

/// Runs a data call here; `(status, reply)`.
#[allow(clippy::too_many_lines)] // one arm per data call
async fn run_local(
    core: &Arc<Core>,
    caller: &Caller,
    rpc: &str,
    m: &Matched,
    body: &Value,
    ndjson: bool,
) -> Result<(u16, Local), SprigError> {
    let engine = &core.engine;
    let api = engine.settings();
    let database = m
        .vars
        .get("database")
        .cloned()
        .unwrap_or_else(|| s(body, "database"));
    let transaction = m
        .vars
        .get("transaction")
        .cloned()
        .unwrap_or_else(|| s(body, "transaction"));
    match rpc {
        "Sql.Execute" | "Sql.Query" => {
            // Caps and timeout asked for, clamped for Studio.
            let caps = core
                .studio
                .caps_for(caller, &database, super::studio::asked_caps(body))
                .await?;
            let call = SqlCall {
                database,
                sql: s(body, "sql"),
                multi: b(body, "multi_statements"),
            };
            let (tx, rx) = mpsc::channel(CHANNEL_DEPTH);
            let e2 = Arc::clone(engine);
            let c2 = caller.clone();
            let txn = (!transaction.is_empty()).then_some(transaction);
            // `language`: sql (default), cypher, gql or mongo;
            // `output`: canonical_ejson for mongo.
            let language = super::lang::with_output(&s(body, "language"), &s(body, "output"));
            let space = super::sql::call_space();
            tokio::spawn(super::sql::SPACE.scope(space, async move {
                e2.run_in(&c2, &language, call, txn.as_deref(), caps, tx)
                    .await;
            }));
            if rpc == "Sql.Query" && ndjson {
                return Ok((200, Local::Stream(ndjson_response(rx))));
            }
            let reply = collect(rx, api.max_buffered, engine.charge(caller)).await?;
            Ok((200, render_sql(rpc == "Sql.Query", &reply)))
        }
        "Functions.Call" => {
            // Forwarded gRPC calls say so; anything else is REST.
            let protocol = if s(body, "protocol") == "grpc" {
                "grpc"
            } else {
                "http"
            };
            let name = m
                .vars
                .get("name")
                .cloned()
                .unwrap_or_else(|| s(body, "name"));
            let v = super::functions::call(
                engine,
                caller,
                protocol,
                database,
                &name,
                body.get("args").cloned().unwrap_or(Value::Null),
                &transaction,
            )
            .await?;
            Ok((200, Local::Json(v)))
        }
        "Logic.TestRun" => {
            let v = super::functions::test_run(engine, caller, database, body.clone()).await?;
            Ok((200, Local::Json(v)))
        }
        r if r.starts_with("KeyValue.") => {
            let v = super::kv::call(engine, caller, r, &request_json(m, body)).await?;
            Ok((200, Local::Json(v)))
        }
        r if r.starts_with("Search.") => {
            let v = super::search::call(engine, caller, r, &request_json(m, body)).await?;
            Ok((200, Local::Json(v)))
        }
        r if r.starts_with("Vectors.") => {
            let v = super::vectors::call(engine, caller, r, &request_json(m, body)).await?;
            Ok((200, Local::Json(v)))
        }
        // `Analytics.Query` streams as NDJSON when asked.
        "Analytics.Query" if ndjson => {
            let rx = super::analytics::query_stream(
                Arc::clone(engine),
                caller.clone(),
                request_json(m, body),
            );
            Ok((200, Local::Stream(analytics_ndjson(rx))))
        }
        r if r.starts_with("Analytics.") => {
            let v = super::analytics::call(engine, caller, r, &request_json(m, body)).await?;
            Ok((200, Local::Json(v)))
        }
        "Transactions.Begin" => {
            let t = engine
                .begin(caller, &database, b(body, "read_only"))
                .await?;
            Ok((200, Local::Json(results::transaction_json(&t))))
        }
        "Transactions.Commit" | "Transactions.Rollback" => {
            engine
                .end(caller, &transaction, rpc == "Transactions.Commit")
                .await?;
            Ok((200, Local::Json(json!({}))))
        }
        _ => Err(SprigError::new(
            SprigCode::AdminRequestInvalid,
            format!("{rpc} has no REST form"),
        )),
    }
}

/// A buffered `Sql.Execute` (or, with `parts`, `Sql.Query`) reply as JSON.
/// A large result is rendered here, and encoded later, off the runtime's
/// worker threads.
fn render_sql(parts: bool, reply: &sprig_api::proto::v1::ExecuteResponse) -> Local {
    let rows: usize = reply.results.iter().map(|r| r.rows.len()).sum();
    let v = sprig_common::cpu::heavy(rows, || {
        if parts {
            Value::Array(split_parts(reply))
        } else {
            results::execute_json(reply)
        }
    });
    Local::Rows(v, rows)
}

/// `Sql.Query`'s messages for a buffered reply.
fn split_parts(r: &sprig_api::proto::v1::ExecuteResponse) -> Vec<Value> {
    use sprig_api::proto::v1::{
        QueryResponse, ResultEnd, ResultHeader, RowBatch, query_response::Part,
    };
    let mut out = Vec::new();
    let n = r.results.len();
    for (i, res) in r.results.iter().enumerate() {
        let index = u32::try_from(i).unwrap_or(u32::MAX);
        if !res.columns.is_empty() {
            out.push(results::query_part_json(&QueryResponse {
                part: Some(Part::Header(ResultHeader {
                    index,
                    columns: res.columns.clone(),
                })),
            }));
            if !res.rows.is_empty() {
                out.push(results::query_part_json(&QueryResponse {
                    part: Some(Part::Rows(RowBatch {
                        rows: res.rows.clone(),
                    })),
                }));
            }
        }
        out.push(results::query_part_json(&QueryResponse {
            part: Some(Part::End(ResultEnd {
                index,
                affected_rows: res.affected_rows,
                last_insert_id: res.last_insert_id,
                warnings: res.warnings,
                info: res.info.clone(),
                more_results: i + 1 < n,
                truncated: res.truncated,
            })),
        }));
    }
    out
}

/// `Analytics.Query`'s parts as NDJSON: a header line, row lines, an end
/// line, or an error line that ends the stream.
fn analytics_ndjson(rx: mpsc::Receiver<super::analytics::Part>) -> Response<Body> {
    let stream = futures::stream::unfold(Some(rx), |rx| async move {
        let mut rx = rx?;
        let part = rx.recv().await?;
        let (line, next) = match &part {
            super::analytics::Part::Error(e) => {
                let (_, body): (u16, ErrorBody) = status::to_rest(e);
                (json!({ "error": body }), None)
            }
            p => (
                super::analytics::part_json(p).unwrap_or(Value::Null),
                Some(rx),
            ),
        };
        let mut bytes = serde_json::to_vec(&line).unwrap_or_default();
        bytes.push(b'\n');
        Some((
            Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from(bytes))),
            next,
        ))
    })
    .boxed();
    let mut r = Response::new(Body::new(StreamBody::new(stream)));
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-ndjson"),
    );
    r
}

fn ndjson_response(rx: mpsc::Receiver<Item>) -> Response<Body> {
    let stream = futures::stream::unfold(Some(rx), |rx| async move {
        let mut rx = rx?;
        let item = rx.recv().await?;
        let (line, next) = match item {
            Item::Part(p) => (results::query_part_json(&p), Some(rx)),
            Item::Error(e) => {
                let (_, body): (u16, ErrorBody) = status::to_rest(&e);
                (json!({ "error": body }), None)
            }
        };
        let mut bytes = serde_json::to_vec(&line).unwrap_or_default();
        bytes.push(b'\n');
        Some((
            Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from(bytes))),
            next,
        ))
    })
    .boxed();
    let mut r = Response::new(Body::new(StreamBody::new(stream)));
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-ndjson"),
    );
    r
}

/// Runs a call forwarded by another gateway (the peer service's
/// `Forward`): authenticate again, then run it here.
pub async fn forwarded(core: &Arc<Core>, req: ForwardRequest) -> ForwardReply {
    let reply = async {
        let peer: std::net::SocketAddr = req
            .client_addr
            .parse()
            .unwrap_or_else(|_| std::net::SocketAddr::from(([0, 0, 0, 0], 0)));
        let info = ConnInfo {
            peer,
            tls: None,
            listener: "peer",
            generation: 0,
        };
        let body: Value = serde_json::from_str(&req.request_json).map_err(|e| {
            SprigError::new(
                SprigCode::AdminRequestInvalid,
                format!("forwarded body: {e}"),
            )
        })?;
        let auth = (!req.authorization.is_empty()).then(|| req.authorization.clone());
        let caller = core.caller(&info, auth, None, None).await?;
        // Studio's cursors aren't in the route table.
        if let Some(r) = super::studio::cursors::forwarded(core, &caller, &req.method, &body).await
        {
            return r;
        }
        let route = routes::by_name(&req.method).ok_or_else(|| {
            SprigError::new(
                SprigCode::AdminRequestInvalid,
                format!("can't forward {}", req.method),
            )
        })?;
        // A forwarded call is never forwarded again.
        let transaction = s(&body, "transaction");
        if let Ok(h) = sprig_api::handle::TxnHandle::parse(&transaction)
            && h.gateway_id != core.engine.gateway_id
        {
            return Err(SprigError::new(
                SprigCode::TxnHandleUnknown,
                "no open transaction has this handle",
            ));
        }
        let mut vars = std::collections::BTreeMap::new();
        for k in ["database", "transaction"] {
            let v = s(&body, k);
            if !v.is_empty() {
                vars.insert(k.to_owned(), v);
            }
        }
        let m = Matched { route, vars };
        // A call forwarded to the tenant's leader brings its session's space.
        let space = Some(s(&body, SPACE_KEY)).filter(|sp| !sp.is_empty());
        let (status_code, out) = super::sql::SPACE
            .scope(
                space,
                run_local(core, &caller, &req.method, &m, &body, false),
            )
            .await?;
        match out {
            Local::Json(v) | Local::Rows(v, _) => Ok((status_code, v)),
            Local::Stream(_) => Err(SprigError::internal("a forwarded call can't stream")),
        }
    }
    .await;
    match reply {
        Ok((status_code, v)) => ForwardReply {
            http_status: u32::from(status_code),
            body_json: v.to_string(),
        },
        Err(e) => {
            let (status_code, body) = status::to_rest(&e);
            ForwardReply {
                http_status: u32::from(status_code),
                body_json: serde_json::to_string(&body).unwrap_or_default(),
            }
        }
    }
}

#[cfg(test)]
mod render_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use prost_types::ListValue;
    use sprig_api::proto::v1::{Column, ExecuteResponse, Result as SqlResult};

    use super::{Local, render_sql};

    fn reply(n: usize) -> ExecuteResponse {
        let row = |i: usize| ListValue {
            values: vec![
                sprig_api::results::cell(Some(i.to_string().as_bytes()), false),
                sprig_api::results::cell(Some(b"some text of a row"), false),
            ],
        };
        ExecuteResponse {
            results: vec![SqlResult {
                columns: vec![
                    Column {
                        name: "id".into(),
                        ..Column::default()
                    },
                    Column {
                        name: "note".into(),
                        ..Column::default()
                    },
                ],
                rows: (0..n).map(row).collect(),
                ..SqlResult::default()
            }],
        }
    }

    /// Two large buffered results rendered at once on a two-worker
    /// runtime leave a ticker running.
    #[test]
    fn large_results_render_off_the_workers() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let big = Arc::new(reply(300_000));
        rt.block_on(async {
            let stop = Arc::new(AtomicBool::new(false));
            let s2 = Arc::clone(&stop);
            let ticker = tokio::spawn(async move {
                let mut worst = Duration::ZERO;
                let mut last = Instant::now();
                while !s2.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    worst = worst.max(last.elapsed());
                    last = Instant::now();
                }
                worst
            });
            let run = |parts: bool| {
                let r = Arc::clone(&big);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    let t = Instant::now();
                    let Local::Rows(v, n) = render_sql(parts, &r) else {
                        panic!("rows expected");
                    };
                    (v.to_string().len() > n, t.elapsed())
                })
            };
            let (a, b) = (run(false), run(true));
            let (ok_a, ta) = a.await.unwrap();
            let (ok_b, _) = b.await.unwrap();
            stop.store(true, Ordering::Relaxed);
            let worst = ticker.await.unwrap();
            assert!(ok_a && ok_b);
            assert!(
                worst < Duration::from_millis(200),
                "ticker stalled {worst:?} while a render took {ta:?}"
            );
        });
    }
}
