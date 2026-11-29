//! Automatic indexing for the caller's own tenant, over the controller's
//! `GET /admin/v1/tenants/{t}/indexes` (the tenant's index records, the
//! loop's events of the last 30 days and the operators' pending requests)
//! and `POST /admin/v1/tenants/{t}/indexes/{index}:{action}`.
//!
//! | Route | Does |
//! |---|---|
//! | `GET /v1/indexing/indexes?db=&table=&state=&all=` | The indexes (the ended ones, `dropped`, `rejected` and `failed`, only with `all=true` or their `state`), the events and pending requests, all limited to `db` and `table` when given |
//! | `GET /v1/indexing/recommendations?db=&table=` | The indexes in state `recommended`; each names its request in the approvals inbox (`approval`), where it is approved or dismissed |
//! | `GET /v1/indexing/indexes/{index}` | One index (its name, `table.name` or `db.table.name`, any case) with its events and pending requests |
//! | `GET /v1/indexing/decisions/{id}` | One entry of the decision log, for a caller who sees every database (1227 otherwise) |
//! | `POST /v1/indexing/indexes/{index}:{action}` | `drop`, `pin` (`freeze`), `unpin` (`unfreeze`) or `restore` `{reason}`: 202 with the request, which the node running the tenant's loop applies within a minute |
//!
//! Reads show only the databases the caller may see, by the workload
//! views' rule ([`super::workload::visible_in`]: a privilege naming the
//! database, any `*.*` grant, or tenant administration): index, table and
//! column names and plans name other databases' objects. An index in a
//! database the caller can't see is not found (39201). Actions need a
//! privilege to create indexes in the index's database
//! ([`super::grants::Privileges::may_index`]). Requests are recorded as
//! `studio:<tenant>.<user>`, with a `reason` of at most
//! [`MAX_REASON`] bytes.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use serde_json::{Value, json};
use sprig_common::{SprigCode, SprigError};
use tonic::body::Body;

use super::super::sql::Caller;
use super::super::{ConnInfo, Core};
use super::{
    grants, hdr, invalid, json_response, parse_json, passthrough, read_body, rows_of, run_sql, text,
};

/// A query value with `%XX` escapes and `+` for spaces decoded.
fn decode(v: &str) -> String {
    let b = v.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    let hex = |c: u8| (c as char).to_digit(16);
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => {
                if let (Some(h), Some(l)) = (hex(b[i + 1]), hex(b[i + 2])) {
                    out.push(u8::try_from(h * 16 + l).unwrap_or(b'?'));
                    i += 3;
                    continue;
                }
                out.push(b'%');
            }
            b'+' => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The longest `reason` an action takes, in bytes.
pub const MAX_REASON: usize = 500;

/// States an index ends in.
const ENDED: &[&str] = &["dropped", "rejected", "failed"];

/// What a listing keeps.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Filter {
    pub(crate) db: String,
    pub(crate) table: String,
    pub(crate) state: String,
    pub(crate) all: bool,
    /// The databases the caller may see (lower case); `None` for all.
    pub(crate) seen: Option<Vec<String>>,
}

impl Filter {
    fn of(query: &str) -> Self {
        let mut f = Self::default();
        for kv in query.split('&') {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            let v = decode(v);
            match k {
                "db" => f.db = v,
                "table" => f.table = v,
                "state" => f.state = v,
                "all" => f.all = v == "true",
                _ => {}
            }
        }
        f
    }

    /// Whether `db.table` is in the filter's scope (any case) and in a
    /// database the caller may see.
    fn covers(&self, db: &str, table: &str) -> bool {
        (self.db.is_empty() || self.db.eq_ignore_ascii_case(db))
            && (self.table.is_empty() || self.table.eq_ignore_ascii_case(table))
            && self
                .seen
                .as_ref()
                .is_none_or(|s| s.iter().any(|d| d.eq_ignore_ascii_case(db)))
    }
}

fn spec_of(rec: &Value) -> (&str, &str) {
    (
        rec["spec"]["db"].as_str().unwrap_or(""),
        rec["spec"]["table"].as_str().unwrap_or(""),
    )
}

fn state_of(rec: &Value) -> &str {
    rec["state"].as_str().unwrap_or("")
}

fn name_of(v: &Value) -> &str {
    v["index"]
        .as_str()
        .or_else(|| v["name"].as_str())
        .unwrap_or("")
}

/// The controller's listing `v` limited to `f`: indexes, the events of
/// tables in scope and the pending requests of the indexes kept.
pub(crate) fn filter_list(v: &Value, f: &Filter) -> Value {
    let empty = Vec::new();
    let indexes: Vec<Value> = v["indexes"]
        .as_array()
        .unwrap_or(&empty)
        .iter()
        .filter(|r| {
            let (db, table) = spec_of(r);
            let state = state_of(r);
            f.covers(db, table)
                && if f.state.is_empty() {
                    f.all || !ENDED.contains(&state)
                } else {
                    f.state.eq_ignore_ascii_case(state)
                }
        })
        .cloned()
        .collect();
    let kept: Vec<String> = indexes
        .iter()
        .map(|r| name_of(r).to_ascii_lowercase())
        .collect();
    let events: Vec<Value> = v["events"]
        .as_array()
        .unwrap_or(&empty)
        .iter()
        .filter(|e| {
            let t = e["table"].as_str().unwrap_or("");
            let (db, table) = t.split_once('.').unwrap_or(("", t));
            f.covers(db, table)
        })
        .cloned()
        .collect();
    let requests: Vec<Value> = v["requests"]
        .as_array()
        .unwrap_or(&empty)
        .iter()
        .filter(|r| kept.contains(&name_of(r).to_ascii_lowercase()))
        .cloned()
        .collect();
    json!({"tenant": v["tenant"], "indexes": indexes, "events": events, "requests": requests})
}

/// The record of index `index` in listing `v`: by its name, `table.name`
/// or `db.table.name`, any case.
pub(crate) fn find_index<'a>(v: &'a Value, index: &str) -> Option<&'a Value> {
    let (qual, short) = match index.rsplit_once('.') {
        Some((q, n)) => (Some(q.to_ascii_lowercase()), n),
        None => (None, index),
    };
    v["indexes"].as_array()?.iter().find(|r| {
        let (db, table) = spec_of(r);
        name_of(r).eq_ignore_ascii_case(short)
            && qual.as_deref().is_none_or(|q| {
                q == table.to_ascii_lowercase() || q == format!("{db}.{table}").to_ascii_lowercase()
            })
    })
}

/// One index with its events and pending requests.
pub(crate) fn detail(v: &Value, index: &str) -> Option<Value> {
    let rec = find_index(v, index)?;
    let name = name_of(rec);
    let mine = |x: &&Value| name_of(x).eq_ignore_ascii_case(name);
    let empty = Vec::new();
    Some(json!({
        "index": rec,
        "events": v["events"].as_array().unwrap_or(&empty).iter().filter(mine).cloned().collect::<Vec<_>>(),
        "requests": v["requests"].as_array().unwrap_or(&empty).iter().filter(mine).cloned().collect::<Vec<_>>(),
    }))
}

/// The controller's action for Studio's `verb`.
///
/// # Errors
/// A verb that isn't one; approving or dismissing a recommended index is
/// done in the approvals inbox.
pub(crate) fn action_of(verb: &str) -> Result<&'static str, SprigError> {
    match verb.to_ascii_lowercase().as_str() {
        "drop" => Ok("drop"),
        "pin" | "freeze" => Ok("pin"),
        "unpin" | "unfreeze" => Ok("unpin"),
        "restore" => Ok("restore"),
        "approve" | "apply" | "reject" | "dismiss" => Err(invalid(format!(
            "{verb}: a recommended index is approved or dismissed in the approvals inbox \
             (its request is the index's `approval`)"
        ))),
        _ => Err(invalid(format!(
            "unknown index action {verb} (drop, pin, unpin, restore)"
        ))),
    }
}

fn no_index(index: &str) -> SprigError {
    SprigError::new(
        SprigCode::AutoIndexNotFound,
        format!("no automatic index {index}"),
    )
}

/// What the routes need of the gateway: the controller's Admin API (with
/// this gateway's internal credential) and the caller's grants.
#[async_trait]
pub(crate) trait Backend: Send + Sync {
    /// The controller's `(status, body)` for `method path`.
    async fn admin(
        &self,
        method: &Method,
        path: &str,
        body: Bytes,
    ) -> Result<(u16, Bytes), SprigError>;
    /// The caller's `SHOW GRANTS` lines.
    async fn grants(&self) -> Result<Vec<String>, SprigError>;
}

/// [`Backend`] over the gateway, as `caller`.
struct Gateway<'a> {
    core: &'a Arc<Core>,
    caller: &'a Caller,
}

/// A `GET` of `path` (`/v1/indexing/...`) with `query`, as `caller`
/// through this gateway, by the routes' own rules (the databases the
/// caller may see; decisions only for a caller who sees them all): what
/// the assistants' `auto_indexes` and `decision_log` read.
///
/// # Errors
/// As the route.
pub(crate) async fn get_as(
    core: &Arc<Core>,
    caller: &Caller,
    path: &str,
    query: &str,
) -> Result<Response<Body>, SprigError> {
    answer(
        &Gateway { core, caller },
        caller.principal.tenant_name.as_deref(),
        &caller.principal.user,
        &Method::GET,
        path,
        query,
        &Bytes::new(),
    )
    .await
}

#[async_trait]
impl Backend for Gateway<'_> {
    async fn admin(
        &self,
        method: &Method,
        path: &str,
        body: Bytes,
    ) -> Result<(u16, Bytes), SprigError> {
        let r = self.core.admin.forward_internal(method, path, body).await?;
        Ok((r.status, r.body))
    }
    async fn grants(&self) -> Result<Vec<String>, SprigError> {
        let r = run_sql(self.core, self.caller, "-", "SHOW GRANTS".to_owned()).await?;
        Ok(rows_of(&r)
            .into_iter()
            .filter_map(|row| row.into_iter().next().flatten())
            .collect())
    }
}

/// The controller's listing for `base` (`/admin/v1/tenants/{t}`), or its
/// answer when it isn't one.
///
/// # Errors
/// Internal when the controller's 200 isn't a listing.
async fn listing(b: &dyn Backend, base: &str) -> Result<Result<Value, Response<Body>>, SprigError> {
    let (status, body) = b
        .admin(&Method::GET, &format!("{base}/indexes"), Bytes::new())
        .await?;
    if status != 200 {
        return Ok(Err(passthrough(status, body)));
    }
    match serde_json::from_slice::<Value>(&body) {
        Ok(v) if v["indexes"].is_array() => Ok(Ok(v)),
        _ => Err(SprigError::internal(
            "the controller's index listing didn't parse",
        )),
    }
}

/// Answers `/v1/indexing/...`.
pub(super) async fn route(
    core: &Arc<Core>,
    info: &ConnInfo,
    req: Request<Incoming>,
) -> Result<Response<Body>, SprigError> {
    let auth = hdr(&req, "authorization");
    let host = hdr(&req, "host");
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let query = req.uri().query().unwrap_or("").to_owned();
    let body = read_body(req).await?;
    let caller = core.caller(info, auth, None, host).await?;
    let gw = Gateway {
        core,
        caller: &caller,
    };
    answer(
        &gw,
        caller.principal.tenant_name.as_deref(),
        &caller.principal.user,
        &method,
        &path,
        &query,
        &body,
    )
    .await
}

/// [`route`] for a caller of `tenant` (`None`: not a tenant login) named
/// `user`, over `b`.
#[allow(clippy::too_many_lines)] // one arm per route
pub(crate) async fn answer(
    b: &dyn Backend,
    tenant: Option<&str>,
    user: &str,
    method: &Method,
    path: &str,
    query: &str,
    body: &Bytes,
) -> Result<Response<Body>, SprigError> {
    let Some(tenant) = tenant else {
        return Err(invalid("automatic indexing needs a tenant login"));
    };
    let rest = path.trim_start_matches("/v1/indexing/");
    let seg: Vec<&str> = rest.split('/').collect();
    let safe = |s: &str| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '-' | '$'))
    };
    let base = format!("/admin/v1/tenants/{tenant}");
    // What the caller may see; asked only by the routes that list.
    let lines = || async { b.grants().await };
    let everything = |seen: Option<Vec<String>>| Filter {
        all: true,
        seen,
        ..Filter::default()
    };
    match (method.as_str(), seg.as_slice()) {
        ("GET", ["indexes"]) => match listing(b, &base).await? {
            Ok(v) => {
                let mut f = Filter::of(query);
                f.seen = super::workload::visible_in(&lines().await?);
                Ok(json_response(200, &filter_list(&v, &f)))
            }
            Err(r) => Ok(r),
        },
        ("GET", ["recommendations"]) => match listing(b, &base).await? {
            Ok(v) => {
                let mut f = Filter::of(query);
                f.state = "recommended".into();
                f.seen = super::workload::visible_in(&lines().await?);
                Ok(json_response(200, &filter_list(&v, &f)))
            }
            Err(r) => Ok(r),
        },
        ("GET", ["indexes", i]) if safe(i) => match listing(b, &base).await? {
            Ok(v) => {
                let seen = super::workload::visible_in(&lines().await?);
                detail(&filter_list(&v, &everything(seen)), i)
                    .map(|d| json_response(200, &d))
                    .ok_or_else(|| no_index(i))
            }
            Err(r) => Ok(r),
        },
        // A decision names any database's objects (and its evidence their
        // tables), so only a caller who sees every database reads one.
        ("GET", ["decisions", id]) if safe(id) => {
            if super::workload::visible_in(&lines().await?).is_some() {
                return Err(SprigError::standard(
                    1227,
                    *b"42000",
                    "Access denied; you need (at least one of) the SPRIG_TENANT_ADMIN privilege(s) for this operation (the decision log names every database's objects)",
                ));
            }
            let (status, body) = b
                .admin(
                    &Method::GET,
                    &format!("{base}/decisions/{id}"),
                    Bytes::new(),
                )
                .await?;
            Ok(passthrough(status, body))
        }
        ("POST", ["indexes", i]) if safe(i) => {
            let Some((index, verb)) = i.rsplit_once(':') else {
                return Err(invalid("POST /v1/indexing/indexes/{index}:{action}"));
            };
            let action = action_of(verb)?;
            let req_body = if body.is_empty() {
                json!({})
            } else {
                parse_json(body)?
            };
            let reason = text(&req_body, "reason");
            if reason.len() > MAX_REASON {
                return Err(invalid(format!("reason is at most {MAX_REASON} bytes")));
            }
            // Which database the index is in (among those the caller
            // sees), then the caller's privileges there.
            let v = match listing(b, &base).await? {
                Ok(v) => v,
                Err(r) => return Ok(r),
            };
            let lines = lines().await?;
            let seen = filter_list(&v, &everything(super::workload::visible_in(&lines)));
            let rec = find_index(&seen, index).ok_or_else(|| no_index(index))?;
            let name = name_of(rec).to_owned();
            let db = spec_of(rec).0.to_owned();
            if !grants::Privileges::of(&lines).may_index(&db) {
                return Err(SprigError::standard(
                    1142,
                    *b"42000",
                    format!("INDEX command denied to user '{user}' for database '{db}'"),
                ));
            }
            let fwd = json!({
                "reason": reason,
                "actor": format!("studio:{tenant}.{user}"),
            });
            let (status, body) = b
                .admin(
                    &Method::POST,
                    &format!("{base}/indexes/{name}:{action}"),
                    Bytes::from(fwd.to_string()),
                )
                .await?;
            Ok(passthrough(status, body))
        }
        _ => Err(invalid(format!("no route {method} {path}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listing() -> Value {
        let rec = |name: &str, db: &str, table: &str, state: &str| {
            json!({"name": name, "spec": {"db": db, "table": table, "cols": [{"column": "k", "desc": false}]},
                   "origin": "auto", "state": state, "benefit_ms_per_hour": 12.5})
        };
        json!({
            "tenant": "acme",
            "indexes": [
                rec("sprig_auto_aaaa0001", "Shop", "Orders", "active"),
                rec("sprig_auto_aaaa0002", "shop", "items", "recommended"),
                rec("sprig_auto_aaaa0003", "shop", "orders", "dropped"),
                rec("sprig_auto_bbbb0001", "crm", "orders", "observing"),
            ],
            "events": [
                {"at_us": 1, "kind": "built", "index": "sprig_auto_aaaa0001", "def": "secondary(k)", "table": "shop.orders", "fingerprints": [], "reason": "top_total_time"},
                {"at_us": 2, "kind": "candidate", "index": "sprig_auto_bbbb0001", "def": "secondary(k)", "table": "crm.orders", "fingerprints": [], "reason": "slow_p95"},
            ],
            "requests": [
                {"index": "sprig_auto_aaaa0001", "action": "pin", "actor": "op:x", "reason": "", "at_us": 3},
                {"index": "sprig_auto_aaaa0003", "action": "restore", "actor": "op:x", "reason": "", "at_us": 4},
            ],
        })
    }

    fn names(v: &Value) -> Vec<&str> {
        v["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["name"].as_str().unwrap())
            .collect()
    }

    #[test]
    fn listings_are_limited_to_their_scope() {
        let v = listing();
        // By default the ended ones are left out.
        let all = filter_list(&v, &Filter::default());
        assert_eq!(
            names(&all),
            [
                "sprig_auto_aaaa0001",
                "sprig_auto_aaaa0002",
                "sprig_auto_bbbb0001"
            ]
        );
        assert_eq!(all["events"].as_array().unwrap().len(), 2);
        // A dropped index's request goes with it.
        assert_eq!(all["requests"].as_array().unwrap().len(), 1);
        let shop = filter_list(&v, &Filter::of("db=SH%4FP&all=true"));
        assert_eq!(
            names(&shop),
            [
                "sprig_auto_aaaa0001",
                "sprig_auto_aaaa0002",
                "sprig_auto_aaaa0003"
            ]
        );
        assert_eq!(shop["events"].as_array().unwrap().len(), 1);
        assert_eq!(shop["requests"].as_array().unwrap().len(), 2);
        let orders = filter_list(&v, &Filter::of("db=shop&table=orders"));
        assert_eq!(names(&orders), ["sprig_auto_aaaa0001"]);
        let recommended = filter_list(&v, &Filter::of("state=recommended"));
        assert_eq!(names(&recommended), ["sprig_auto_aaaa0002"]);
        let dropped = filter_list(&v, &Filter::of("state=dropped"));
        assert_eq!(names(&dropped), ["sprig_auto_aaaa0003"]);
    }

    #[test]
    fn query_values_are_decoded() {
        assert_eq!(decode("a%20b+c%2"), "a b c%2");
        assert_eq!(decode("%zz"), "%zz");
    }

    #[test]
    fn an_index_is_found_by_name_or_qualified() {
        let v = listing();
        for ok in [
            "sprig_auto_aaaa0001",
            "SPRIG_AUTO_AAAA0001",
            "orders.sprig_auto_aaaa0001",
            "shop.orders.sprig_auto_aaaa0001",
        ] {
            assert_eq!(
                find_index(&v, ok).map(|r| r["name"].clone()),
                Some(json!("sprig_auto_aaaa0001")),
                "{ok}"
            );
        }
        assert!(find_index(&v, "items.sprig_auto_aaaa0001").is_none());
        assert!(find_index(&v, "sprig_auto_ffff0000").is_none());
        let d = detail(&v, "sprig_auto_aaaa0001").unwrap();
        assert_eq!(d["events"].as_array().unwrap().len(), 1);
        assert_eq!(d["requests"][0]["action"], "pin");
    }

    /// A fake controller (`(status, body)` per `METHOD path`, else 404) and
    /// the caller's grants; the POST bodies it got.
    struct Fake {
        replies: Vec<(String, u16, String)>,
        grants: Vec<String>,
        posted: std::sync::Mutex<Vec<(String, Value)>>,
    }

    #[async_trait]
    impl Backend for Fake {
        async fn admin(
            &self,
            method: &Method,
            path: &str,
            body: Bytes,
        ) -> Result<(u16, Bytes), SprigError> {
            let key = format!("{method} {path}");
            if *method == Method::POST {
                let v = serde_json::from_slice(&body).unwrap_or(Value::Null);
                self.posted.lock().unwrap().push((path.to_owned(), v));
            }
            Ok(self
                .replies
                .iter()
                .find(|(k, _, _)| *k == key)
                .map_or((404, Bytes::from_static(b"{}")), |(_, s, b)| {
                    (*s, Bytes::from(b.clone()))
                }))
        }
        async fn grants(&self) -> Result<Vec<String>, SprigError> {
            Ok(self.grants.clone())
        }
    }

    fn fake(grants: &[&str], replies: &[(&str, u16, String)]) -> Fake {
        Fake {
            replies: replies
                .iter()
                .map(|(k, s, b)| ((*k).to_owned(), *s, b.clone()))
                .collect(),
            grants: grants.iter().map(|g| (*g).to_owned()).collect(),
            posted: std::sync::Mutex::default(),
        }
    }

    const LIST: &str = "GET /admin/v1/tenants/acme/indexes";

    async fn call(
        b: &Fake,
        tenant: Option<&str>,
        method: Method,
        path: &str,
        body: &str,
    ) -> Result<(u16, Value), SprigError> {
        use http_body_util::BodyExt as _;
        let r = answer(
            b,
            tenant,
            "ann",
            &method,
            path,
            "",
            &Bytes::from(body.to_owned()),
        )
        .await?;
        let status = r.status().as_u16();
        let bytes = r.into_body().collect().await.unwrap().to_bytes();
        Ok((
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        ))
    }

    /// A decision log entry names any database's objects: a user who sees
    /// only `shop` is refused (1227) before the controller is asked; a
    /// tenant administrator, or a grant on `*.*` of a privilege on
    /// objects, reads it; a server-wide privilege on `*.*` (PROCESS,
    /// CREATE USER) doesn't count.
    #[tokio::test]
    async fn decisions_need_every_database_visible() {
        const DEC: &str = "GET /admin/v1/tenants/acme/decisions/7";
        let entry = json!({"decision_id": 7, "subject_id": "crm.orders"}).to_string();
        for lines in [
            &["GRANT SELECT ON `shop`.* TO `ann`@`%`"][..],
            &["GRANT PROCESS, CREATE USER ON *.* TO `ann`@`%`"][..],
            &["GRANT USAGE ON *.* TO `ann`@`%`"][..],
        ] {
            let b = fake(lines, &[(DEC, 200, entry.clone())]);
            let e = call(
                &b,
                Some("acme"),
                Method::GET,
                "/v1/indexing/decisions/7",
                "",
            )
            .await
            .unwrap_err();
            assert_eq!(e.protocol().mysql_errno, 1227, "{lines:?}");
        }
        for lines in [
            &["GRANT SPRIG_TENANT_ADMIN ON *.* TO `ann`@`%`"][..],
            &["GRANT SELECT ON *.* TO `ann`@`%`"][..],
        ] {
            let b = fake(lines, &[(DEC, 200, entry.clone())]);
            let (st, v) = call(
                &b,
                Some("acme"),
                Method::GET,
                "/v1/indexing/decisions/7",
                "",
            )
            .await
            .unwrap();
            assert_eq!((st, v["decision_id"].clone()), (200, json!(7)), "{lines:?}");
        }
    }

    /// A user with grants on `shop` alone sees only `shop`'s indexes,
    /// events and requests; `crm`'s index is not found for them, by name or
    /// for an action. A tenant administrator sees both.
    #[tokio::test]
    async fn a_user_sees_only_the_databases_they_have_grants_on() {
        let l = listing().to_string();
        let b = fake(
            &[
                "GRANT USAGE ON *.* TO `ann`@`%`",
                "GRANT SELECT, INDEX ON `shop`.* TO `ann`@`%`",
            ],
            &[(LIST, 200, l.clone())],
        );
        let (st, v) = call(&b, Some("acme"), Method::GET, "/v1/indexing/indexes", "")
            .await
            .unwrap();
        assert_eq!(st, 200);
        assert_eq!(names(&v), ["sprig_auto_aaaa0001", "sprig_auto_aaaa0002"]);
        assert_eq!(v["events"].as_array().unwrap().len(), 1);
        assert_eq!(v["events"][0]["table"], "shop.orders");
        let (_, v) = call(
            &b,
            Some("acme"),
            Method::GET,
            "/v1/indexing/recommendations",
            "",
        )
        .await
        .unwrap();
        assert_eq!(names(&v), ["sprig_auto_aaaa0002"]);
        let (st, v) = call(
            &b,
            Some("acme"),
            Method::GET,
            "/v1/indexing/indexes/sprig_auto_aaaa0001",
            "",
        )
        .await
        .unwrap();
        assert_eq!(
            (st, v["index"]["name"].clone()),
            (200, json!("sprig_auto_aaaa0001"))
        );
        for path in [
            "/v1/indexing/indexes/sprig_auto_bbbb0001",
            "/v1/indexing/indexes/crm.orders.sprig_auto_bbbb0001",
        ] {
            let e = call(&b, Some("acme"), Method::GET, path, "")
                .await
                .unwrap_err();
            assert_eq!(e.code(), Some(SprigCode::AutoIndexNotFound), "{path}");
        }
        let e = call(
            &b,
            Some("acme"),
            Method::POST,
            "/v1/indexing/indexes/sprig_auto_bbbb0001:pin",
            "{}",
        )
        .await
        .unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::AutoIndexNotFound));
        assert!(b.posted.lock().unwrap().is_empty());

        let admin = fake(
            &["GRANT ALL PRIVILEGES ON *.* TO `ann`@`%`"],
            &[(LIST, 200, l)],
        );
        let (_, v) = call(
            &admin,
            Some("acme"),
            Method::GET,
            "/v1/indexing/indexes",
            "",
        )
        .await
        .unwrap();
        assert_eq!(names(&v).len(), 3);
    }

    /// The routes over a fake controller: a login without a tenant is
    /// refused (400); an action without the INDEX privilege is 1142; the
    /// controller refusing this gateway's credential (401) is `NotLeader` with
    /// the fix; the controller's 404 and 409 pass through; an action
    /// forwards the reason and the actor; a reason over 500 bytes is
    /// refused; a 200 that isn't a listing is an internal error, not an
    /// empty one.
    #[tokio::test]
    #[allow(clippy::too_many_lines)] // one case after another
    async fn the_routes_over_a_fake_controller() {
        let l = listing().to_string();
        let shop_reader = ["GRANT SELECT ON `shop`.* TO `ann`@`%`"];
        let e = call(
            &fake(&[], &[]),
            None,
            Method::GET,
            "/v1/indexing/indexes",
            "",
        )
        .await
        .unwrap_err();
        assert!(e.message.contains("tenant login"), "{}", e.message);

        let b = fake(&shop_reader, &[(LIST, 200, l.clone())]);
        let e = call(
            &b,
            Some("acme"),
            Method::POST,
            "/v1/indexing/indexes/sprig_auto_aaaa0001:pin",
            "{}",
        )
        .await
        .unwrap_err();
        assert!(
            e.code().is_none() && e.message.contains("INDEX command denied"),
            "{e}"
        );
        assert!(b.posted.lock().unwrap().is_empty());

        let e = call(
            &fake(&shop_reader, &[(LIST, 401, "{}".into())]),
            Some("acme"),
            Method::GET,
            "/v1/indexing/indexes",
            "",
        )
        .await
        .unwrap();
        assert_ne!(e.0, 401, "{:?}", e.1);
        let body = e.1.to_string();
        assert!(
            body.contains("39504") || body.contains("NOT_LEADER"),
            "{body}"
        );
        assert!(e.1.to_string().contains("controller_token_file"), "{}", e.1);

        let indexer = ["GRANT SELECT, INDEX ON `shop`.* TO `ann`@`%`"];
        let pin = "POST /admin/v1/tenants/acme/indexes/sprig_auto_aaaa0001:pin";
        for (status, body) in [
            (404, r#"{"code":39201}"#),
            (409, r#"{"code":39202,"message":"pinned already"}"#),
            (202, r#"{"request":"r1"}"#),
        ] {
            let b = fake(
                &indexer,
                &[(LIST, 200, l.clone()), (pin, status, body.into())],
            );
            let (st, v) = call(
                &b,
                Some("acme"),
                Method::POST,
                "/v1/indexing/indexes/shop.orders.sprig_auto_aaaa0001:freeze",
                r#"{"reason":"keep it"}"#,
            )
            .await
            .unwrap();
            assert_eq!(
                (st, v),
                (status, serde_json::from_str::<Value>(body).unwrap())
            );
            let posted = b.posted.lock().unwrap();
            assert_eq!(
                posted[0].1,
                json!({"reason": "keep it", "actor": "studio:acme.ann"})
            );
        }
        let b = fake(&indexer, &[(LIST, 200, l.clone())]);
        let long = json!({"reason": "x".repeat(MAX_REASON + 1)}).to_string();
        let e = call(
            &b,
            Some("acme"),
            Method::POST,
            "/v1/indexing/indexes/sprig_auto_aaaa0001:pin",
            &long,
        )
        .await
        .unwrap_err();
        assert!(e.message.contains("500 bytes"), "{}", e.message);
        let ok = json!({"reason": "é".repeat(MAX_REASON / 2)}).to_string();
        let b = fake(&indexer, &[(LIST, 200, l), (pin, 202, "{}".into())]);
        assert_eq!(
            call(
                &b,
                Some("acme"),
                Method::POST,
                "/v1/indexing/indexes/sprig_auto_aaaa0001:pin",
                &ok
            )
            .await
            .unwrap()
            .0,
            202
        );

        for bad in ["not json", r#"{"tenant":"acme"}"#] {
            let b = fake(&shop_reader, &[(LIST, 200, bad.into())]);
            let e = call(&b, Some("acme"), Method::GET, "/v1/indexing/indexes", "")
                .await
                .unwrap_err();
            assert_eq!(e.code(), Some(SprigCode::Internal), "{bad}: {e}");
        }
    }

    #[test]
    fn actions_are_the_controllers() {
        assert_eq!(action_of("freeze").unwrap(), "pin");
        assert_eq!(action_of("Unfreeze").unwrap(), "unpin");
        assert_eq!(action_of("drop").unwrap(), "drop");
        assert_eq!(action_of("restore").unwrap(), "restore");
        let e = action_of("approve").unwrap_err();
        assert!(e.message.contains("approvals inbox"), "{}", e.message);
        assert!(action_of("explode").is_err());
    }
}
