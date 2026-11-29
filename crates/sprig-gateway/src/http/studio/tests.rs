use super::*;

#[test]
fn bearer_tokens() {
    assert_eq!(bearer(Some("Bearer abc")), Some("abc"));
    assert_eq!(bearer(Some("bearer  abc ")), Some("abc"));
    assert_eq!(bearer(Some("Basic abc")), None);
    assert!(is_session_token(Some("Bearer sprigat_x")));
    assert!(!is_session_token(Some("Bearer sprig_acme_k_s")));
}

#[test]
fn literals_are_quoted() {
    assert_eq!(quote_literal("a'b\\c"), "'a''b\\\\c'");
    assert_eq!(quote_literal("x\0"), "'x\\0'");
}

#[test]
fn origin_checks() {
    let mut cfg = StudioConfig::default();
    let host = Some("127.0.0.1:28080");
    // A same-origin fetch, with or without the headers.
    assert!(
        same_origin(
            &cfg,
            false,
            host,
            Some("http://127.0.0.1:28080"),
            Some("same-origin")
        )
        .is_ok()
    );
    assert!(same_origin(&cfg, false, host, None, None).is_ok());
    // Another site.
    let e = same_origin(&cfg, false, host, Some("https://evil.example"), None).unwrap_err();
    assert_eq!(e.protocol().mysql_errno, 39922);
    let e = same_origin(&cfg, false, host, None, Some("cross-site")).unwrap_err();
    assert_eq!(e.protocol().mysql_errno, 39922);
    assert!(same_origin(&cfg, false, host, None, Some("same-site")).is_err());
    // The scheme matters: an https page isn't this plain-HTTP origin...
    assert!(same_origin(&cfg, false, host, Some("https://127.0.0.1:28080"), None).is_err());
    // ...unless a TLS proxy in front is listed.
    cfg.public_origins = vec!["https://db.example.com".into()];
    assert!(same_origin(&cfg, false, host, Some("https://db.example.com"), None).is_ok());
    // Studio's export form: Origin null, vouched for by Sec-Fetch-Site.
    assert!(same_origin(&cfg, false, host, Some("null"), Some("same-origin")).is_ok());
    assert!(same_origin(&cfg, false, host, Some("null"), None).is_err());
}

/// The shards view was MariaDB's (table groups, shard maps, the advisor)
/// and its routes are gone: neither Studio's routes nor the data API's
/// route table claims `/v1/shards`, so the gateway answers 404 "no route".
#[test]
fn the_shards_view_is_retired() {
    for p in ["/v1/shards", "/v1/shards/advisor", "/v1/shards/advisor/3"] {
        assert!(sprig_api::rest::find("GET", p).is_none(), "{p}");
        assert!(!sprig_api::rest::path_known(p), "{p}");
    }
    let src = include_str!("mod.rs");
    assert!(
        !src.contains("\"/v1/shards"),
        "Studio's routes still serve /v1/shards"
    );
}

/// Which client a session token belongs to: what decides whether a
/// statement is recorded with caller studio (`Sql.Execute` and `Sql.Query`
/// alike, through `SqlEngine::run_capped`). A Studio login's token says
/// `studio`, a login with `client: "api"` says `api`, and Basic or an API
/// key say nothing.
#[test]
fn session_tokens_name_their_client() {
    use base64::Engine as _;
    let token = |cli: &str| {
        let b64 = |v: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v);
        format!(
            "Bearer {ACCESS_PREFIX}{}.{}.sig",
            b64(r#"{"alg":"EdDSA"}"#),
            b64(&format!(r#"{{"sub":"7:1","cli":"{cli}"}}"#))
        )
    };
    assert_eq!(
        session_client(Some(&token("studio"))).as_deref(),
        Some("studio")
    );
    assert_eq!(session_client(Some(&token("api"))).as_deref(), Some("api"));
    assert_eq!(session_client(Some("Basic YTpi")), None);
    assert_eq!(session_client(Some("Bearer sprig_acme_k_s")), None);
    assert_eq!(session_client(None), None);
}

// ---- tenant settings on a gateway that hasn't cached the tenant ----

/// Live settings over in-memory stores with `global` values set at global
/// scope (as an operator's `SET GLOBAL` would leave them).
pub(crate) async fn live_with(global: &[(&str, Value)]) -> StudioSource {
    use sprig_meta::{MemStore, Op, Tier, Txn};
    use sprig_settings::{Registry, SettingsStores};
    let registry = Registry::global().unwrap();
    let dc = DcId::new("dc-a").unwrap();
    let dc_store = Arc::new(MemStore::new(Tier::Dc(dc.clone())));
    let g = Arc::new(dc_store.with_tier(Tier::Global));
    for (k, v) in global {
        let key = g.tier().key(&format!("settings/{k}")).unwrap();
        let value = serde_json::to_vec(&json!({"v": 1, "value": v, "set_by": "op:test"})).unwrap();
        g.txn(Txn {
            when: Vec::new(),
            then: vec![Op::Put {
                key,
                value,
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await
        .unwrap();
    }
    let stores = SettingsStores::new(g, dc_store).unwrap();
    let live = LiveSettings::start(registry, stores).unwrap();
    live.ready().await;
    StudioSource::Live { live, dc }
}

/// Tenant 7's catalog: databases `shop` (1) and `crm` (2), and `rows`
/// (`None`: the tenant's scope, else the database's) as its settings.
pub(crate) fn catalog_with(
    rows: &[(Option<u32>, &str, Value)],
) -> Arc<sprig_catalog::TenantCatalog> {
    catalog_with_ext(rows, Vec::new())
}

/// [`catalog_with`] with catalog modules' states `ext`.
pub(crate) fn catalog_with_ext(
    rows: &[(Option<u32>, &str, Value)],
    ext: Vec<(&'static str, Arc<dyn sprig_catalog::ExtState>)>,
) -> Arc<sprig_catalog::TenantCatalog> {
    use sprig_catalog::cache::Loaded;
    use sprig_catalog::store::{DatabaseRow, DbState, SettingRow, SettingScope};
    use sprig_catalog::{Snapshot, Versions};
    use sprig_common::ids::{DbId, GroupId, TenantId};
    let db = |id: u32, name: &str| DatabaseRow {
        db_id: DbId(id),
        name: name.into(),
        name_key: name.into(),
        default_charset: "utf8mb4".into(),
        default_collation: "utf8mb4_uca1400_ai_ci".into(),
        default_group_id: GroupId(0),
        state: DbState::Active,
        options: json!({}),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: None,
        changed_version: 1,
    };
    let settings = rows
        .iter()
        .map(|(d, k, v)| SettingRow {
            scope: d.map_or(SettingScope::Tenant, |d| SettingScope::Database(DbId(d))),
            key: (*k).to_owned(),
            value: Some(v.clone()),
            bounds: None,
            set_by: "user:1".into(),
            set_at: SystemTime::UNIX_EPOCH,
            version: 1,
        })
        .collect();
    Arc::new(sprig_catalog::TenantCatalog::build(
        sprig_settings::Registry::global().unwrap(),
        TenantId(7),
        Loaded {
            snapshot: Snapshot {
                versions: Versions {
                    catalog: 1,
                    auth: 1,
                    purged: 0,
                },
                since: None,
                databases: vec![db(1, "shop"), db(2, "crm")],
                objects: Vec::new(),
                settings,
            },
            ext,
        },
    ))
}

/// [`catalog_with`] plus the engine's views and routines: `views` and
/// `routines` are `(database id, name, stored text)`; a view text of
/// `None` is one the engine can't read.
pub(crate) fn catalog_with_objects(
    rows: &[(Option<u32>, &str, Value)],
    views: &[(u32, &str, Option<&str>)],
    routines: &[(u32, &str, &str)],
) -> Arc<sprig_catalog::TenantCatalog> {
    use crate::engine::catalog::{EngineCatalog, MODULE};
    use sprig_catalog::cache::Loaded;
    use sprig_common::ids::{DbId, ObjectId};
    let base = catalog_with(rows);
    let name_of = |d: u32| if d == 1 { "shop" } else { "crm" };
    let mut eng = EngineCatalog::default();
    eng.dbs.extend([DbId(1), DbId(2)]);
    for (i, (d, name, text)) in views.iter().enumerate() {
        let v = match text {
            Some(t) => {
                crate::engine::view::load(ObjectId(100 + i as u64), DbId(*d), name_of(*d), t)
                    .map_err(|e| e.message)
            }
            None => Err("not readable".to_owned()),
        };
        assert!(text.is_none() || v.is_ok(), "{name}: {v:?}");
        eng.views_lower.insert(
            (DbId(*d), name.to_lowercase()),
            (DbId(*d), (*name).to_owned()),
        );
        eng.views
            .insert((DbId(*d), (*name).to_owned()), Arc::new(v));
    }
    for (i, (d, name, text)) in routines.iter().enumerate() {
        let r = crate::engine::routine::load(
            ObjectId(200 + i as u64),
            DbId(*d),
            name_of(*d),
            name,
            text,
        );
        assert!(r.def.is_ok(), "{name}: {:?}", r.def.as_ref().err());
        eng.routines
            .insert((DbId(*d), r.kind, name.to_lowercase()), Arc::new(r));
    }
    let snapshot = sprig_catalog::Snapshot {
        versions: sprig_catalog::Versions {
            catalog: 1,
            auth: 1,
            purged: 0,
        },
        since: None,
        databases: base.databases.iter().map(|d| (**d).clone()).collect(),
        objects: Vec::new(),
        settings: rows
            .iter()
            .map(|(d, k, v)| sprig_catalog::store::SettingRow {
                scope: d.map_or(sprig_catalog::store::SettingScope::Tenant, |d| {
                    sprig_catalog::store::SettingScope::Database(DbId(d))
                }),
                key: (*k).to_owned(),
                value: Some(v.clone()),
                bounds: None,
                set_by: "user:1".into(),
                set_at: SystemTime::UNIX_EPOCH,
                version: 1,
            })
            .collect(),
    };
    Arc::new(sprig_catalog::TenantCatalog::build(
        sprig_settings::Registry::global().unwrap(),
        sprig_common::ids::TenantId(7),
        Loaded {
            snapshot,
            ext: vec![(MODULE, Arc::new(eng) as Arc<dyn sprig_catalog::ExtState>)],
        },
    ))
}

/// A tenant catalog source whose cache slot is empty: a load returns
/// `load` (counted), or fails like an unreachable directory.
pub(crate) struct NoSlot {
    pub(crate) load: Option<Arc<sprig_catalog::TenantCatalog>>,
    pub(crate) loads: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl SettingsCatalogs for NoSlot {
    fn cached(&self, _: sprig_common::ids::TenantId) -> Option<Arc<sprig_catalog::TenantCatalog>> {
        None
    }
    async fn load(
        &self,
        _: sprig_common::ids::TenantId,
    ) -> Result<Arc<sprig_catalog::TenantCatalog>, SprigError> {
        self.loads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.load
            .clone()
            .ok_or_else(|| SprigError::new(SprigCode::CatalogUnavailable, "the directory is down"))
    }
}

/// Studio over `source` whose tenant catalogs come from `slot`.
pub(crate) fn studio(source: StudioSource, slot: NoSlot) -> (StudioState, Arc<NoSlot>) {
    let slot = Arc::new(slot);
    let st = StudioState::new(source, None, None).with_catalogs(Arc::clone(&slot) as _);
    (st, slot)
}

pub(crate) fn no_slot(load: Option<Arc<sprig_catalog::TenantCatalog>>) -> NoSlot {
    NoSlot {
        load,
        loads: std::sync::atomic::AtomicUsize::new(0),
    }
}

/// On a cache miss a tenant-scoped key is read from the tenant's catalog,
/// loaded, never from this gateway's scopes (the global `ai.share_data`
/// is on, the tenant's off); with no catalog to be had the read refuses
/// with 39301. A caller without a tenant reads this gateway's scopes.
#[tokio::test]
async fn a_cache_miss_loads_the_tenants_catalog_or_refuses() {
    use sprig_common::ids::TenantId;
    let share = &sprig_ai::settings::SHARE_DATA;
    let tid = Some(TenantId(7));
    let source = live_with(&[("ai.share_data", json!(true))]).await;
    let cat = catalog_with(&[(None, "ai.share_data", json!(false))]);
    let (st, slot) = studio(source, no_slot(Some(cat)));
    assert!(st.process_get(share), "the gateway's own scopes have it on");
    assert!(
        !st.tenant_get(share, tid, None).await.unwrap(),
        "the tenant's off wins"
    );
    assert_eq!(slot.loads.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert!(st.tenant_get(share, None, None).await.unwrap());

    let source = live_with(&[("ai.share_data", json!(true))]).await;
    let (st, _) = studio(source, no_slot(None));
    let e = st.tenant_get(share, tid, None).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
    let Err(e) = st.load_tenant(tid).await else {
        panic!("the load was not refused")
    };
    assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
    let Err(e) = st.limits_for(tid).await else {
        panic!("the limits were not refused")
    };
    assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
}

/// A setting read from the catalog `load_tenant` returned is the tenant's
/// even when the cache drops the slot between the load and the read.
#[tokio::test]
async fn a_loaded_catalog_keeps_the_tenants_settings_when_the_cache_drops_it() {
    let enabled = &sprig_ai::settings::ENABLED;
    let source = live_with(&[]).await;
    let cat = catalog_with(&[(None, "ai.enabled", json!(true))]);
    let (st, _) = studio(source, no_slot(None));
    assert!(
        st.tenant_get_in(enabled, Some(&cat), None),
        "the loaded catalog answers"
    );
    assert!(
        !st.tenant_get_in(enabled, None, None),
        "no tenant: the gateway's off"
    );
}

/// `auth.mfa_required` and `auth.impersonation` fail closed: on a cache
/// miss the tenant's own rule (`all`; impersonation `off` where the
/// gateway's default is `on`), and 39301 when its catalog can't be loaded,
/// never this gateway's `off` / `on`.
#[tokio::test]
async fn mfa_and_impersonation_rules_never_come_from_the_gateway() {
    use sprig_common::ids::TenantId;
    let tid = Some(TenantId(7));
    let cat = catalog_with(&[
        (None, "auth.mfa_required", json!("all")),
        (None, "auth.impersonation", json!("off")),
    ]);
    let (st, _) = studio(live_with(&[]).await, no_slot(Some(cat)));
    assert_eq!(
        st.process_get(&sprig_auth::settings::MFA_REQUIRED).as_ref(),
        "off"
    );
    assert_eq!(mfa::mfa_rule(&st, tid).await.unwrap(), "all");
    assert_eq!(mfa::impersonation_limit(&st, tid).await.unwrap(), None);

    let cat = catalog_with(&[(None, "auth.impersonation_max_minutes", json!(5))]);
    let (st, _) = studio(live_with(&[]).await, no_slot(Some(cat)));
    assert_eq!(mfa::impersonation_limit(&st, tid).await.unwrap(), Some(5));

    let (st, _) = studio(live_with(&[]).await, no_slot(None));
    let e = mfa::mfa_rule(&st, tid).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
    let e = mfa::impersonation_limit(&st, tid).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
}

/// An MCP tool call's `ai.share_data` is the tenant's, from the catalog its
/// sign-in loaded, never this gateway's global on (the cache has no slot
/// for the tenant); a database's off applies to that database; without a
/// tenant catalog it's off.
#[tokio::test]
async fn mcp_tool_calls_read_share_data_from_the_signed_in_catalog() {
    let source = live_with(&[("ai.share_data", json!(true))]).await;
    let (st, _) = studio(source, no_slot(None));
    let off = catalog_with(&[(None, "ai.share_data", json!(false))]);
    assert!(!ai::mcp::share_data_in(&st, Some(&off), None));
    assert!(!ai::mcp::share_data_in(&st, Some(&off), Some("shop")));
    let crm_off = catalog_with(&[
        (None, "ai.share_data", json!(true)),
        (Some(2), "ai.share_data", json!(false)),
    ]);
    assert!(ai::mcp::share_data_in(&st, Some(&crm_off), Some("shop")));
    assert!(!ai::mcp::share_data_in(&st, Some(&crm_off), Some("crm")));
    assert!(!ai::mcp::share_data_in(&st, None, None));
}

// ---- routes with the cache slot emptied, over a whole core ----

/// The tenant's catalog for the route tests: `auth.mfa_required = admins`,
/// impersonation on, a 7-minute idle limit, data sharing on (the gateway's
/// own scopes: off, `all`'s opposite, 30 minutes).
fn route_catalog() -> Arc<sprig_catalog::TenantCatalog> {
    catalog_with(&[
        (None, "auth.mfa_required", json!("admins")),
        (None, "auth.impersonation", json!("on")),
        (None, "studio.session_idle_minutes", json!(7)),
        (None, "ai.share_data", json!(true)),
    ])
}

/// `SHOW GRANTS` answered with `grants`, or failing with 1040 when `None`
/// (a tenant at its statement limit, a lost leader: any error).
fn grants_script(grants: Option<&'static [&'static str]>) -> testcore::Script {
    Arc::new(move |sql: &str| {
        if !sql.trim().eq_ignore_ascii_case("SHOW GRANTS") {
            return testcore::Answer::Ok;
        }
        match grants {
            Some(g) => testcore::Answer::Rows(
                vec!["Grants for ann@%"],
                g.iter().map(|l| vec![Some((*l).to_owned())]).collect(),
            ),
            None => testcore::Answer::Fail(SprigError::standard(
                1040,
                *b"08004",
                "Too many connections",
            )),
        }
    })
}

const ADMIN: &[&str] = &["GRANT SPRIG_TENANT_ADMIN ON *.* TO `ann`@`%`"];
const READER: &[&str] = &[
    "GRANT USAGE ON *.* TO `ann`@`%`",
    "GRANT SELECT ON `shop`.* TO `ann`@`%`",
];

async fn route_core(
    grants: Option<&'static [&'static str]>,
    cat: Option<Arc<sprig_catalog::TenantCatalog>>,
) -> Arc<super::super::Core> {
    let (st, _) = studio(live_with(&[]).await, no_slot(cat));
    testcore::core(grants_script(grants), st)
}

/// The login's MFA check under `admins` with the cache slot empty: an
/// administrator needs a second factor, a reader doesn't; grants that
/// can't be read (an error, or a reply with no grant line) refuse the
/// login (39301), never "no grants"; a catalog that can't be loaded
/// refuses too. Under `all` the grants aren't read at all.
#[tokio::test]
async fn the_login_mfa_check_fails_closed() {
    let caller = testcore::caller(None);
    let cat = Some(route_catalog());
    let core = route_core(Some(ADMIN), cat.clone()).await;
    assert!(mfa::required(&core, &caller).await.unwrap());
    let core = route_core(Some(READER), cat.clone()).await;
    assert!(!mfa::required(&core, &caller).await.unwrap());
    let core = route_core(None, cat.clone()).await;
    let e = mfa::required(&core, &caller).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
    assert!(e.message.contains("second factor"), "{e}");
    let core = route_core(Some(&[]), cat).await;
    let e = mfa::required(&core, &caller).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
    let core = route_core(Some(ADMIN), None).await;
    let e = mfa::required(&core, &caller).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
    let all = catalog_with(&[(None, "auth.mfa_required", json!("all"))]);
    let core = route_core(None, Some(all)).await;
    assert!(mfa::required(&core, &caller).await.unwrap());
}

/// `POST /v1/auth/impersonate` over HTTP with the cache slot empty: grants
/// that can't be read refuse it (39301); an administrator signed in with
/// a password only, under `admins`, needs a second factor (39xxx
/// `MfaRequired`), decided from the same grants that admitted them; a
/// catalog that can't be loaded refuses (39301).
#[tokio::test]
async fn impersonation_fails_closed() {
    let body = json!({"user": "bob", "reason": "ticket 42"});
    let mfa = SprigError::new(SprigCode::MfaRequired, "")
        .protocol()
        .mysql_errno;
    for (grants, cat, want) in [
        (None, Some(route_catalog()), 39301),
        (Some(ADMIN), Some(route_catalog()), mfa),
        (Some(ADMIN), None, 39301),
    ] {
        let core = route_core(grants, cat).await;
        let auth = testcore::session(&core, &["pwd"]).await;
        let addr = testcore::serve(Arc::clone(&core)).await;
        let (status, v) =
            testcore::send(addr, "POST", "/v1/auth/impersonate", &auth, body.clone()).await;
        assert_ne!(status, 200, "{v}");
        assert_eq!(v["code"], want, "{v}");
    }
}

/// `GET /v1/auth/me` over HTTP with the cache slot empty: the session
/// limits and `ai.share_data` are the loaded catalog's (7 minutes, on),
/// never this gateway's (30, off); with no catalog to be had, 39301.
#[tokio::test]
async fn whoami_reads_the_tenants_catalog_or_refuses() {
    let core = route_core(Some(READER), Some(route_catalog())).await;
    let auth = testcore::session(&core, &["pwd"]).await;
    let addr = testcore::serve(Arc::clone(&core)).await;
    let (status, v) = testcore::send(addr, "GET", "/v1/auth/me", &auth, Value::Null).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["session"]["idle_minutes"], 7, "{v}");
    assert_eq!(v["ai"]["share_data"], true, "{v}");
    let core = route_core(Some(READER), None).await;
    let auth = testcore::session(&core, &["pwd"]).await;
    let addr = testcore::serve(Arc::clone(&core)).await;
    let (status, v) = testcore::send(addr, "GET", "/v1/auth/me", &auth, Value::Null).await;
    assert_ne!(status, 200, "{v}");
    assert_eq!(v["code"], 39301, "{v}");
}

/// A refresh token whose tenant no longer resolves is refused (1045),
/// never given this gateway's limits; `-` (no tenant) keeps the gateway's.
#[test]
fn a_refresh_for_a_tenant_that_is_gone_is_refused() {
    use sprig_common::ids::TenantId;
    assert_eq!(
        super::refresh_tenant("acme", Some(TenantId(7))).unwrap(),
        TenantId(7)
    );
    let e = super::refresh_tenant("acme", None).unwrap_err();
    assert_eq!(e.protocol().mysql_errno, 1045, "{e}");
    assert!(e.message.contains("no longer exists"), "{e}");
}

/// Under `admins`, the login's check reads administration from the
/// tenant's catalog (its authorization rows, with the user's default
/// roles active), so no `SHOW GRANTS` runs: a script that fails every
/// statement doesn't refuse the login. Ann holds `SPRIG_TENANT_ADMIN`
/// through a role (a default one or not: a session can `SET ROLE` it), or
/// `ALL` on `*.*`: a second factor is required; with `SELECT` on shop only
/// it isn't.
#[tokio::test]
async fn the_login_mfa_check_reads_administration_from_the_catalog() {
    use sprig_auth::authz::store::{AuthzRows, EdgeRow, MODULE, PrivRow, RoleRow};
    use sprig_auth::authz::{Action, ActionSet, AuthzState, Grantee, PrivTarget, privilege};
    use sprig_common::ids::{RoleId, UserId};
    let caller = testcore::caller(None);
    let with = |privileges: Vec<PrivRow>, edges: Vec<EdgeRow>| {
        let st = AuthzState::new(AuthzRows {
            roles: vec![RoleRow {
                role_id: RoleId(1),
                name: "admins".into(),
                host: "%".into(),
            }],
            edges,
            privileges,
        });
        catalog_with_ext(
            &[(None, "auth.mfa_required", json!("admins"))],
            vec![(MODULE, Arc::new(st) as Arc<dyn sprig_catalog::ExtState>)],
        )
    };
    let p = |g, target, actions| PrivRow {
        priv_id: 0,
        grantee: g,
        target,
        actions,
    };
    let via_role = with(
        vec![p(
            Grantee::Role(RoleId(1)),
            PrivTarget::Tenant,
            ActionSet::of(&[Action::TenantAdmin]),
        )],
        vec![EdgeRow {
            grantee: Grantee::User(UserId(3)),
            role: RoleId(1),
            admin_option: false,
            is_default: true,
        }],
    );
    // Granted but not a default role: a session can still `SET ROLE` it
    // (or get it at login with `auth.activate_all_roles_on_login`).
    let not_default = with(
        vec![p(
            Grantee::Role(RoleId(1)),
            PrivTarget::Tenant,
            ActionSet::of(&[Action::TenantAdmin]),
        )],
        vec![EdgeRow {
            grantee: Grantee::User(UserId(3)),
            role: RoleId(1),
            admin_option: false,
            is_default: false,
        }],
    );
    let all = with(
        vec![p(
            Grantee::User(UserId(3)),
            PrivTarget::Tenant,
            privilege::ALL_TENANT,
        )],
        vec![],
    );
    let reader = with(
        vec![p(
            Grantee::User(UserId(3)),
            PrivTarget::Database("shop".into()),
            ActionSet::of(&[Action::Select]),
        )],
        vec![],
    );
    for (cat, want) in [
        (via_role, true),
        (not_default, true),
        (all, true),
        (reader, false),
    ] {
        // Every statement fails: only the catalog can answer.
        let core = route_core(None, Some(cat)).await;
        assert_eq!(mfa::required(&core, &caller).await.unwrap(), want);
    }
}
