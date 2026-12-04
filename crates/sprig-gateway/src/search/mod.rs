//! Full-text search in the gateway.
//!
//! A search index on a table of the storage engine is the table's
//! apply-time full-text index (SE1011), and [`SearchService::query`],
//! `prepare` and `state` answer from it (`crate::engine::fulltext::api`,
//! SE1060, SE1061). Indexes on the engine's collections and namespaces are
//! refused there (39823). Every search reads after the unit's commits up to
//! its start, so `stale_ok` and `own_writes` answer alike. (The
//! MariaDB-era copies, kept current from the binlog in gateways or on
//! search workers, went in P3 with SE1265.)

// Short names (s, t, d, k) and long arms, as in the rest of the gateway.
#![allow(
    clippy::many_single_char_names,
    clippy::similar_names,
    clippy::too_many_lines,
    clippy::items_after_statements,
    clippy::cast_precision_loss
)]

pub mod catalog;
pub mod docs;
pub mod explain;
pub mod visible;

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use sprig_common::ids::{DcId, TenantId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_search::analyze::CustomAnalyzer;
use sprig_search::def::IndexDef;
use sprig_search::query::SearchQuery;
use sprig_search::rpc::{Answer, Op};
use sprig_settings::{LiveSettings, SettingCtx};

use crate::engine::fulltext::api::Route as EngineRoute;
use crate::pipeline::SharedExecutor;
use crate::session::SessionTable;
use crate::tenant::TenantServices;

pub use sprig_search::settings::*;

/// How fresh a search must be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consistency {
    /// The last commit.
    StaleOk,
    /// Everything committed before the query (`own_writes` too). On the
    /// engine every search reads so.
    Latest,
}

impl Consistency {
    /// From a setting or option value.
    ///
    /// # Errors
    /// 39822 for an unknown name.
    pub fn parse(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "stale_ok" | "" => Ok(Self::StaleOk),
            "own_writes" | "latest" => Ok(Self::Latest),
            other => Err(SprigError::new(
                SprigCode::SearchQuerySyntax,
                format!("unknown search consistency '{other}'"),
            )),
        }
    }
}

/// Values read per query.
#[derive(Debug, Clone)]
pub struct Knobs {
    /// `search.wait_timeout_ms`.
    pub wait_timeout: Duration,
    /// `search.default_consistency`.
    pub consistency: Consistency,
    /// `search.scoring`.
    pub scoring: sprig_search::Scoring,
    /// `search.max_window`.
    pub max_window: usize,
    /// `search.highlight_chars`.
    pub highlight_chars: usize,
    /// `search.fulltext_ddl`.
    pub fulltext_ddl: String,
    /// `search.max_indexes_per_object`.
    pub max_per_object: usize,
    /// `search.overfetch_factor`.
    pub overfetch: usize,
}

/// What the service needs.
pub struct SearchDeps {
    /// Tenant catalogs, settings, locator.
    pub tenants: Arc<TenantServices>,
    /// Logins (definers' principals).
    pub login: Arc<sprig_auth::LoginService>,
    /// The shared executor (seeding reads).
    pub executor: SharedExecutor,
    /// The gateway's sessions.
    pub sessions: Arc<SessionTable>,
    /// Live settings.
    pub live: LiveSettings,
    /// This DC.
    pub dc: DcId,
}

impl std::fmt::Debug for SearchDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchDeps")
            .field("dc", &self.dc)
            .finish_non_exhaustive()
    }
}

/// The gateway's search service.
pub struct SearchService {
    pub(crate) deps: SearchDeps,
    pub(crate) catalog: catalog::SearchCatalog,
}

impl std::fmt::Debug for SearchService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchService").finish_non_exhaustive()
    }
}

static SERVICE: OnceLock<Arc<SearchService>> = OnceLock::new();

/// The gateway's search service, once started.
#[must_use]
pub fn service() -> Option<&'static Arc<SearchService>> {
    SERVICE.get()
}

impl SearchService {
    /// Starts the service and makes it [`service`].
    pub fn start(deps: SearchDeps) -> Arc<Self> {
        let svc = Arc::new(Self {
            catalog: catalog::SearchCatalog::new(Arc::clone(&deps.tenants)),
            deps,
        });
        let _ = SERVICE.set(Arc::clone(&svc));
        tracing::info!("search service started");
        svc
    }

    /// The values a query reads now.
    #[must_use]
    pub fn knobs(&self) -> Knobs {
        let live = &self.deps.live;
        let cx = SettingCtx::process(&self.deps.dc);
        let us = |v: u64| usize::try_from(v).unwrap_or(usize::MAX);
        Knobs {
            wait_timeout: Duration::from_millis(live.get(&WAIT_TIMEOUT_MS, &cx)),
            consistency: Consistency::parse(&live.get(&DEFAULT_CONSISTENCY, &cx))
                .unwrap_or(Consistency::StaleOk),
            scoring: if live.get(&SCORING, &cx).eq_ignore_ascii_case("local") {
                sprig_search::Scoring::Local
            } else {
                sprig_search::Scoring::Global
            },
            max_window: us(live.get(&MAX_WINDOW, &cx)),
            highlight_chars: us(live.get(&HIGHLIGHT_CHARS, &cx)),
            fulltext_ddl: live.get(&FULLTEXT_DDL, &cx).to_ascii_lowercase(),
            max_per_object: us(live.get(&MAX_INDEXES_PER_OBJECT, &cx)),
            overfetch: us(live.get(&OVERFETCH_FACTOR, &cx)),
        }
    }

    /// `search.like_acceleration`, read alone (statements with `LIKE` ask
    /// it before anything else).
    #[must_use]
    pub fn like_acceleration(&self) -> bool {
        self.deps
            .live
            .get(&LIKE_ACCELERATION, &SettingCtx::process(&self.deps.dc))
    }

    /// The catalog module.
    #[must_use]
    pub fn catalog(&self) -> &catalog::SearchCatalog {
        &self.catalog
    }

    /// Builds `def`'s apply-time index on its engine table and waits up to
    /// `wait` for it; an index still building after that is logged, not an
    /// error. An index the engine doesn't serve is logged and left.
    ///
    /// # Errors
    /// The catalog's and the engine index's.
    pub async fn prepare(
        self: &Arc<Self>,
        tenant: TenantId,
        def: &Arc<IndexDef>,
        _customs: &[CustomAnalyzer],
        wait: Duration,
    ) -> Result<()> {
        // A search index on an engine table is its apply-time full-text
        // index: no copy, no seed (SE1061).
        match self.engine_route(tenant, def).await? {
            EngineRoute::Table(t) => {
                crate::engine::fulltext::api::prepare(tenant.0, &t, def, wait).await
            }
            EngineRoute::Refused(m) => {
                tracing::info!(index = def.name, reason = m, "search index not served");
                Ok(())
            }
        }
    }

    /// Where `def` is served: on an engine table, or refused.
    ///
    /// # Errors
    /// The catalog's.
    async fn engine_route(&self, tenant: TenantId, def: &IndexDef) -> Result<EngineRoute> {
        let cat = self.catalog.snapshot(tenant, 0).await?;
        Ok(crate::engine::fulltext::api::route(&cat, def))
    }

    /// Runs `ops` over `query` on `def`'s apply-time index, which every
    /// search reads after the unit's commits up to its start (SE1060), so
    /// each consistency is served alike; the answers and the applied
    /// position (JSON).
    ///
    /// # Errors
    /// 39822-39827 and the query's errors.
    pub async fn query(
        self: &Arc<Self>,
        tenant: TenantId,
        def: &Arc<IndexDef>,
        _customs: &[CustomAnalyzer],
        query: SearchQuery,
        ops: Vec<Op>,
        _consistency: Consistency,
    ) -> Result<(Vec<Answer>, String)> {
        match self.engine_route(tenant, def).await? {
            EngineRoute::Table(t) => {
                crate::engine::fulltext::api::query(tenant.0, t, Arc::clone(def), query, ops).await
            }
            EngineRoute::Refused(m) => Err(crate::engine::fulltext::api::refused(m)),
        }
    }

    /// Whether `def`'s index is ready, and where (`SHOW SEARCH INDEXES`,
    /// `$listSearchIndexes`).
    pub async fn state(&self, tenant: TenantId, def: &IndexDef) -> (bool, String) {
        match self.engine_route(tenant, def).await {
            Ok(EngineRoute::Table(t)) => {
                crate::engine::fulltext::api::state(tenant.0, &t, def).await
            }
            Ok(EngineRoute::Refused(m)) => (false, m),
            Err(e) => (false, e.message),
        }
    }
}
