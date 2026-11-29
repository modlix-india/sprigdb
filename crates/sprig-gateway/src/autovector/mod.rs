//! Automatic vector graphs and recall validation: the loop, run by the
//! gateway process that hosts the tenants' engine, beside automatic
//! indexing ([`crate::autoindex`]).
//!
//! ```text
//! spawn(services):  one task per process, a tick a minute (SPRIGDB_AUTOINDEX_TICK_MS)
//!   every tick:
//!     recall    the searches recall::offer kept are re-run exactly against
//!               their graphs (recall::measure_all); figures per index
//!     metrics   sprig_vector_graph_bytes, _builds_running, _removed_ratio
//!               (per unit), _recall_ratio (per index), _auto_graphs (per state)
//!     serve     per tenant this node leads: every live graph record has its
//!               graph here (made again after a restart or a leader change)
//!               and the gate says what plans may do with it (gate.rs)
//!   every auto_index.eval_interval_minutes per tenant: a pass
//!     advance   recommended -> (approved) building -> (built) validating ->
//!               (accepted) serving; the watch over serving graphs (policy.rs)
//!     new       exact ORDER BY VEC_DISTANCE_*(c, q) LIMIT k patterns in the
//!               workload window (pattern.rs) on columns without a graph:
//!               policy::decide; vector.auto_ann `on` builds, `recommend` /
//!               `approve` ask the approvals inbox (kind vector.ann), `off`
//!               leaves it
//!     alert     a declared VECTOR INDEX whose sampled recall is under
//!               vector.min_recall: a warning and an event (never changed)
//! ```
//!
//! An automatic graph is the node's own vector index on the column
//! (`engine::vector`'s kind, under the name `sprig_auto_v<8 hex>`), not a
//! `VECTOR INDEX` in the table's definition: no catalog change, schema
//! tools never see it, and only the unit's leader keeps it. Records:
//! [`store`].

// Counts far below 2^52; percentiles of small lists. Short names: `t` the
// tenant, `r` a record, `s` the settings, `w` the pass's writes, `o` the
// table's object, `m` the manager.
#![allow(
    clippy::many_single_char_names,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]

pub(crate) mod gate;
pub(crate) mod pattern;
pub(crate) mod policy;
pub(crate) mod recall;
pub(crate) mod settings;
pub(crate) mod sql;
pub(crate) mod store;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use sprig_approvals::model::{
    Action, Kind, Level, Mode as ApMode, Proposal, RecId, State as ApState, Subject,
};
use sprig_approvals::{Approvals, LocatorStores, Policy, Verdict as ApVerdict};
use sprig_catalog::{Freshness, TenantCatalog};
use sprig_common::ids::TenantId;
use sprig_common::time::SystemClock;
use sprig_common::{CancellationToken, Result, SprigError};
use sprig_exec::VecMetric;
use sprig_vector::Metric;
use sprig_workload::store::WorkloadTables;

use self::gate::Open;
use self::policy::{
    Column, Decide, Figures, GraphRecord, MAX_EF, Measured, Seen, State, Verdict, Watch, planner_ef,
};
use self::settings::{Mode, Settings};
use crate::autoindex::ddl::table_def;
use crate::engine::table::{ColType, TableDef};
use crate::engine::vector::{self, Manager, VecIndex};
use crate::node_engine::{self, UnitLeader};
use crate::tenant::TenantServices;

fn now_us() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros(),
    )
    .unwrap_or(u64::MAX)
}

fn of_us(us: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_micros(us)
}

fn metric_of(m: VecMetric) -> Metric {
    match m {
        VecMetric::Cosine => Metric::Cosine,
        VecMetric::Euclidean => Metric::Euclidean,
    }
}

/// Vectors counted at most when the table's statistics don't say.
const COUNT_CAP: u64 = 2_000_000;
/// Validation queries: live ones first, then stored vectors.
const VALIDATE_QUERIES: usize = 32;

/// One tenant's part of the node: its catalog, settings and records.
struct Tenant {
    svc: Arc<TenantServices>,
    id: TenantId,
    cat: Arc<TenantCatalog>,
    m: Arc<Manager>,
}

/// A resolved table: its definition and keyspace.
struct Resolved {
    def: Arc<TableDef>,
    sp: crate::engine::keys::Space,
    col: usize,
}

impl Tenant {
    async fn resolve(&self, db: &str, table: &str, column: &str) -> Result<Option<Resolved>> {
        let Some(def) = table_def(&self.svc, &self.cat, db, table) else {
            return Ok(None);
        };
        let Some(col) = def.column(column) else {
            return Ok(None);
        };
        let sp = crate::engine::engine()?.space(self.id.0, &def).await?;
        Ok(Some(Resolved { def, sp, col }))
    }

    /// The graph of `r` on this node, made if missing.
    async fn ensure(&self, r: &GraphRecord) -> Result<Option<(Arc<VecIndex>, u32)>> {
        let Some(t) = self.resolve(&r.db, &r.table, &r.column).await? else {
            return Ok(None);
        };
        let ix = self.m.ensure_named(
            self.id.0,
            &t.def,
            &t.sp,
            t.col,
            metric_of(r.metric()),
            &r.name,
            Some(usize::try_from(r.m).unwrap_or(16)),
        )?;
        Ok(ix.map(|x| (x, t.sp.object)))
    }

    fn object_of(&self, r: &GraphRecord) -> Option<u32> {
        table_def(&self.svc, &self.cat, &r.db, &r.table)
            .and_then(|d| u32::try_from(d.object.0).ok())
    }

    fn drop_graph(&self, r: &GraphRecord) {
        if let Some(o) = self.object_of(r) {
            self.m.drop_own(self.id.0, o, &r.name);
            gate::set(self.id.0, o, &r.name, None);
            recall::forget(self.id.0, o, &r.name);
        }
    }

    /// The index memory free on this node now (reported with a
    /// candidate; never a reason to refuse one).
    fn node_free(&self) -> u64 {
        let (limit, used) = self.m.budget();
        limit.saturating_sub(used)
    }
}

/// Vectors column `col` of `def` holds (an estimate) and their
/// dimensions; `None` when it isn't a column of vectors.
async fn column_facts(tenant: u64, def: &Arc<TableDef>, col: usize) -> Result<Option<(u64, u64)>> {
    let c = &def.columns[col];
    let declared = c.vector.map(u64::from);
    let binary = matches!(
        c.ty,
        ColType::VarBinary { .. } | ColType::Binary { .. } | ColType::Blob { .. }
    );
    if declared.is_none() && !binary {
        return Ok(None);
    }
    let object = u32::try_from(def.object.0).unwrap_or(u32::MAX);
    let stored = crate::engine::engine().ok().and_then(|eng| {
        crate::engine::stats::collect::stored(eng, tenant, object)
            .ok()
            .flatten()
    });
    let counted = crate::engine::stats::rows_now(tenant, object, stored.as_ref()).map(|x| x.0);
    let rows = crate::autoindex::replay::first_rows(TenantId(tenant), def, 64).await?;
    let dims = declared.or_else(|| {
        rows.iter()
            .filter_map(|r| r.get(col).and_then(vector::floats_of))
            .map(|v| v.len() as u64)
            .next()
    });
    let Some(dims) = dims else {
        return Ok(None);
    };
    let n = match counted {
        Some(n) => n,
        None => count_rows(tenant, def, COUNT_CAP).await?,
    };
    Ok(Some((n, dims)))
}

/// Rows of `def`, counted in pages of keys up to `cap` (the table's
/// statistics are missing).
async fn count_rows(tenant: u64, def: &TableDef, cap: u64) -> Result<u64> {
    const PAGE: usize = 10_000;
    let eng = crate::engine::engine()?;
    let sp = eng.space(tenant, def).await?;
    let p = sp.rows();
    let end = crate::engine::keys::prefix_end(&p);
    let mut from = p.clone();
    let mut n = 0u64;
    loop {
        let got = {
            let mut tx = eng.begin(sprig_engine::txn::TxnOptions::default())?;
            tx.scan(&from, &end, false, PAGE)?
        };
        let Some((last, _)) = got.last() else {
            break;
        };
        n += got.len() as u64;
        if got.len() < PAGE || n >= cap {
            break;
        }
        let mut next = last.to_vec();
        next.push(0);
        from = next;
    }
    Ok(n)
}

/// What the approvals inbox says of an item.
enum Asked {
    Approved,
    Pending,
    Refused,
}

fn propose(r: &GraphRecord, tenant: TenantId, dc: &sprig_common::ids::DcId) -> Proposal {
    let mut subject = Subject::tenant(tenant, dc.clone());
    subject.db_name = Some(r.db.clone());
    subject.object_name = Some(r.table.clone());
    Proposal {
        kind: Kind::VectorAnn,
        subject,
        target: format!("t{}/{}/{}", tenant.0, r.table_key(), r.name),
        action: Action {
            text: format!(
                "build an automatic HNSW graph {} on {}.{}.{} ({}, M {}) for ORDER BY VEC_DISTANCE_{}(...) LIMIT {} searches",
                r.name,
                r.db,
                r.table,
                r.column,
                r.metric,
                r.m,
                r.metric.to_uppercase(),
                r.k
            ),
            machine: serde_json::json!({
                "graph": r.name, "db": r.db, "table": r.table, "column": r.column,
                "distance": r.metric, "m": r.m,
            }),
        },
        evidence: serde_json::json!({
            "fingerprints": r.serves,
            "runs": r.baseline.runs,
            "p95_ms": r.baseline.p95_ms,
            "vectors": r.vectors,
            "dimensions": r.dims,
            "as_built_today": {"layout": "f32 graph held in memory", "resident_bytes": r.est_bytes, "disk_bytes": r.est_disk_bytes},
            "as_disk_graph": {"layout": "disk graph, int8 codes in memory, degree 64", "disk_bytes": r.disk_first.0, "resident_bytes": r.disk_first.1, "cache_bytes_at_most": r.disk_first.2},
            "node_index_memory_free_bytes": r.node_free_bytes,
            "kept_if_recall_reaches": "vector.min_recall",
        }),
        score: r.baseline.p95_ms * r.baseline.runs as f64,
        summary: format!(
            "exact vector scans on {}.{}.{} ({} runs, p95 {:.0} ms, {} vectors): an automatic graph of about {} MB in memory ({} MB on disk; {} MB of index memory free on the node now)",
            r.db,
            r.table,
            r.column,
            r.baseline.runs,
            r.baseline.p95_ms,
            r.vectors,
            r.est_bytes >> 20,
            r.est_disk_bytes >> 20,
            r.node_free_bytes >> 20
        ),
        emergency: false,
    }
}

async fn ask(approvals: &Approvals, p: &Proposal, tenant: TenantId) -> Result<String> {
    let policy = Policy::fixed(ApMode::Approve, Level::Table);
    match approvals.check(p, &policy, &[tenant]).await? {
        ApVerdict::Wait(id) | ApVerdict::Advice(id) | ApVerdict::Suppressed(id) => {
            Ok(id.to_string())
        }
        ApVerdict::Proceed(_) => Ok("approved".into()),
        ApVerdict::Off => Err(SprigError::internal("approvals are off for vector.ann")),
    }
}

async fn asked(approvals: &Approvals, id: &str) -> Result<Asked> {
    if id == "approved" {
        return Ok(Asked::Approved);
    }
    let rec = approvals.get(&RecId::parse(id)?).await?;
    Ok(match rec.state {
        ApState::Approved | ApState::Applying | ApState::Applied => Asked::Approved,
        ApState::Open | ApState::Snoozed => Asked::Pending,
        _ => Asked::Refused,
    })
}

/// The changes of one pass, written at its end.
#[derive(Default)]
struct Writes {
    graphs: BTreeMap<String, GraphRecord>,
    events: Vec<store::Event>,
    cool: Vec<(String, u64)>,
}

impl Writes {
    async fn write(&self, t: &Tenant, now: u64) -> Result<()> {
        if self.graphs.is_empty() && self.events.is_empty() && self.cool.is_empty() {
            return Ok(());
        }
        let mut rec = t.svc.records.begin(t.id).await?;
        for r in self.graphs.values() {
            store::put_graph(&mut *rec, r).await?;
        }
        for (i, e) in self.events.iter().enumerate() {
            store::event(&mut *rec, e, u32::try_from(i).unwrap_or(u32::MAX)).await?;
        }
        for (target, at) in &self.cool {
            store::cool(&mut *rec, target, *at).await?;
        }
        store::purge(&mut *rec, now).await?;
        rec.commit().await
    }

    fn event(&mut self, graph: &str, what: &str, detail: impl Into<String>) {
        let detail = detail.into();
        tracing::info!(graph, what, detail = %detail, "automatic vector graph");
        self.events.push(store::Event {
            at_us: now_us(),
            graph: graph.to_owned(),
            what: what.to_owned(),
            detail,
        });
    }
}

/// A validation query, and the key it skips (a stored vector's own row).
type Query = (Vec<f32>, Option<Vec<u8>>);

/// Validation: recall at k on the live queries searches brought (stored
/// vectors as queries when they are few), at the planner's ef and wider
/// until it reaches `vector.min_recall`; the walk's p95.
async fn validate(
    t: &Tenant,
    r: &GraphRecord,
    ix: &Arc<VecIndex>,
    object: u32,
    s: &Settings,
) -> Vec<Measured> {
    let live = gate::take_queries(t.id.0, object, &r.name);
    let k = usize::try_from(r.k).unwrap_or(10).max(1);
    let ix = Arc::clone(ix);
    let min_recall = s.min_recall;
    tokio::task::spawn_blocking(move || {
        let mut qs: Vec<Query> = live
            .into_iter()
            .take(VALIDATE_QUERIES)
            .map(|(q, _)| (q, None))
            .collect();
        if qs.len() < VALIDATE_QUERIES {
            let want = VALIDATE_QUERIES - qs.len();
            let stored = ix
                .with_graph(|g| {
                    let step = (g.len() / want.max(1)).max(1);
                    g.live()
                        .step_by(step)
                        .take(want)
                        .map(|(key, v)| (v.to_vec(), Some(key.to_vec())))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            qs.extend(stored);
        }
        let mut tries = Vec::new();
        let mut ef = planner_ef(k);
        loop {
            let mut recalls = Vec::new();
            let mut walks = Vec::new();
            for (q, skip) in &qs {
                let t0 = Instant::now();
                let _ = ix.with_graph(|g| g.search(q, k, ef, None).len());
                walks.push(t0.elapsed().as_secs_f64() * 1000.0);
                if let Some(x) = ix
                    .with_graph(|g| {
                        sprig_vector::recall::graph_recall(g, q, k, ef, skip.as_deref())
                    })
                    .flatten()
                {
                    recalls.push(x);
                }
            }
            walks.sort_by(f64::total_cmp);
            let p95 = walks
                .get(((walks.len() as f64 * 0.95).ceil() as usize).saturating_sub(1))
                .copied()
                .unwrap_or(0.0);
            let m = Measured {
                ef,
                recall: sprig_vector::recall::mean(&recalls).unwrap_or(0.0),
                samples: recalls.len(),
                walk_p95_ms: p95,
            };
            tries.push(m);
            if m.recall >= min_recall || ef >= MAX_EF || recalls.is_empty() {
                break;
            }
            ef = (ef * 2).min(MAX_EF);
        }
        tries
    })
    .await
    .unwrap_or_default()
}

/// The patterns' figures in the window, by fingerprint.
type Window = HashMap<u64, Figures>;

/// One tenant's pass (module docs).
#[allow(clippy::too_many_lines)] // one state machine, step after step
async fn pass(t: &Tenant, approvals: &Approvals) -> Result<()> {
    let s = settings::of(&t.svc, &t.cat);
    let now = now_us();
    let mut rec = t.svc.records.begin(t.id).await?;
    let records = store::graphs(&mut *rec).await?;
    let from = now.saturating_sub(u64::from(s.auto.window_hours) * policy::HOUR_US);
    let window = WorkloadTables::window(&mut *rec, t.id, of_us(from), of_us(now)).await?;
    rec.commit().await?;
    let mut seen: Vec<Seen> = Vec::new();
    let mut figs: Window = HashMap::new();
    for fp in &window {
        if !s.auto.include_studio && fp.caller.is_some_and(|c| c.is_studio()) {
            continue;
        }
        let Some(p) = pattern::parse(&fp.text) else {
            continue;
        };
        let f = Figures {
            runs: fp.runs(),
            p95_ms: fp.p95_ms(),
            mean_ms: fp.mean_ms(),
        };
        figs.insert(fp.id.0, f);
        let db = p.db.clone().or_else(|| {
            fp.shape
                .tables
                .iter()
                .find(|x| !x.derived)
                .and_then(|x| x.db.clone())
        });
        let Some(db) = db else { continue };
        let k =
            p.k.or_else(|| fp.sampled_limit())
                .unwrap_or_else(|| fp.returned_per_run().ceil() as u64)
                .max(10);
        seen.push(Seen {
            fp: fp.id.0,
            db,
            table: p.table,
            column: p.column,
            metric: p.metric,
            k,
            figures: f,
        });
    }
    let mut w = Writes::default();
    // The watch over serving graphs.
    for r0 in records.iter().filter(|r| r.state == State::Serving) {
        let mut r = r0.clone();
        let Some(o) = t.object_of(&r) else {
            r.enter(State::Dropped, now, "table_gone");
            w.event(&r.name, "dropped", "the table went");
            w.graphs.insert(r.name.clone(), r);
            continue;
        };
        let (reads, last) = gate::take_reads(t.id.0, o, &r.name);
        r.reads += reads;
        if last.is_some() {
            r.last_read_us = last;
        }
        let (sum, n) =
            recall::take_fresh(t.id.0, o, &r.name, usize::try_from(r.ef).unwrap_or(MAX_EF));
        r.recall_sum += sum;
        r.recall_n += n;
        let now_figs = {
            let fs: Vec<Figures> = r
                .serves
                .iter()
                .filter_map(|fp| figs.get(fp).copied())
                .collect();
            (!fs.is_empty()).then(|| Figures {
                runs: fs.iter().map(|f| f.runs).sum(),
                p95_ms: fs.iter().map(|f| f.p95_ms).fold(0.0, f64::max),
                mean_ms: fs.iter().map(|f| f.mean_ms).fold(0.0, f64::max),
            })
        };
        match policy::watch(&r, now_figs, now, &s) {
            Watch::Keep => {}
            Watch::RaiseEf(ef) => {
                let was = r.recall();
                r.ef = ef as u64;
                r.recall_sum = 0.0;
                r.recall_n = 0;
                gate::set(t.id.0, o, &r.name, Some(Open::Serve(ef)));
                w.event(
                    &r.name,
                    "ef_raised",
                    format!(
                        "recall {:.3} under vector.min_recall {}: ef {ef}",
                        was.unwrap_or(0.0),
                        s.min_recall
                    ),
                );
            }
            Watch::Rebuild(m) => {
                let was = r.recall();
                r.m = m as u64;
                r.recall_sum = 0.0;
                r.recall_n = 0;
                r.ef = planner_ef(usize::try_from(r.k).unwrap_or(10)) as u64;
                t.drop_graph(&r);
                r.enter(State::Building, now, "rebuild");
                w.event(
                    &r.name,
                    "rebuilding",
                    format!(
                        "recall {:.3} at ef {MAX_EF}: built again with M {m}",
                        was.unwrap_or(0.0)
                    ),
                );
            }
            Watch::Drop(why) => {
                t.drop_graph(&r);
                r.enter(State::Dropped, now, &why);
                w.event(&r.name, "dropped", why);
            }
        }
        if &r != r0 {
            w.graphs.insert(r.name.clone(), r);
        }
    }
    // New candidates.
    let live: Vec<GraphRecord> = records
        .iter()
        .map(|r| w.graphs.get(&r.name).cloned().unwrap_or_else(|| r.clone()))
        .collect();
    let mut all = live.clone();
    let node_free = t.node_free();
    for (target, ps) in policy::group(&seen) {
        let p = ps[0];
        if p.table.starts_with("__sprig_") {
            continue;
        }
        let resolved = t.resolve(&p.db, &p.table, &p.column).await?;
        let column = match &resolved {
            Some(x) => column_facts(t.id.0, &x.def, x.col)
                .await?
                .map(|(n, dims)| Column {
                    vectors: n,
                    dims,
                    indexed: x.def.vectors.iter().any(|v| {
                        v.col == x.col
                            && matches!(
                                (v.distance, p.metric),
                                (crate::engine::table::VecDistance::Cosine, VecMetric::Cosine)
                                    | (
                                        crate::engine::table::VecDistance::Euclidean,
                                        VecMetric::Euclidean
                                    )
                            )
                    }),
                }),
            None => None,
        };
        let cooled = {
            let mut rec = t.svc.records.begin(t.id).await?;
            let c = store::cooled(&mut *rec, &target).await?;
            rec.commit().await?;
            c
        };
        let d = Decide {
            now_us: now,
            s: &s,
            records: &all,
            cooled_us: cooled,
            column,
            node_free,
        };
        let mut c = match policy::decide(&target, &ps, &d) {
            Ok(c) => c.record,
            Err(skip) => {
                tracing::debug!(target = %target, why = %skip.text(), "automatic vector graph: no candidate");
                continue;
            }
        };
        let Some(x) = resolved else { continue };
        let mode = settings::mode_of(&t.svc, &t.cat, x.def.db, x.def.object);
        match mode {
            Mode::Off => {
                tracing::debug!(target = %target, "automatic vector graph: vector.auto_ann is off");
                continue;
            }
            Mode::On => {
                w.event(
                    &c.name,
                    "building",
                    format!(
                        "{} vectors of {} dimensions, about {} MB in memory and {} MB on disk ({} MB of index memory free now); vector.auto_ann on",
                        c.vectors,
                        c.dims,
                        c.est_bytes >> 20,
                        c.est_disk_bytes >> 20,
                        c.node_free_bytes >> 20
                    ),
                );
            }
            Mode::Ask => match ask(approvals, &propose(&c, t.id, &t.svc.dc), t.id).await {
                Ok(id) if id == "approved" => {
                    w.event(&c.name, "building", "approved by the inbox's policy");
                }
                Ok(id) => {
                    c.enter(State::Recommended, now, "");
                    c.approval = Some(id.clone());
                    w.event(&c.name, "recommended", format!("approvals inbox item {id}"));
                }
                Err(e) => {
                    tracing::warn!(target = %target, error = %e, "automatic vector graph: not recommended");
                    continue;
                }
            },
        }
        if c.state == State::Building
            && let Err(e) = t.ensure(&c).await
        {
            c.enter(State::Failed, now, &e.message);
            w.event(&c.name, "failed", e.message.clone());
        }
        w.cool.push((target, now));
        all.push(c.clone());
        w.graphs.insert(c.name.clone(), c);
    }
    // Declared indexes: an alert when their sampled recall is low.
    for info in t.m.list(Some(t.id.0)).iter().filter(|x| x.declared) {
        if let Some(f) = recall::figure(t.id.0, info.object, &info.name)
            && f.samples as u64 >= policy::MIN_SAMPLES
            && f.recall < s.min_recall
            && alert_due(t.id.0, info.object, &info.name, now)
        {
            tracing::warn!(tenant = t.id.0, index = %info.name, recall = f.recall, min = s.min_recall,
                "vector index recall below vector.min_recall: raise M (ALTER TABLE ... ADD VECTOR INDEX ... M=) or search exactly");
            w.event(
                &info.name,
                "recall_low",
                format!(
                    "recall {:.3} over {} sampled searches, under vector.min_recall {}",
                    f.recall, f.samples, s.min_recall
                ),
            );
        }
    }
    w.write(t, now).await
}

/// A day between alerts per declared index.
fn alert_due(tenant: u64, object: u32, name: &str, now: u64) -> bool {
    type Alerts = Mutex<HashMap<(u64, u32, String), u64>>;
    static LAST: std::sync::OnceLock<Alerts> = std::sync::OnceLock::new();
    let mut m = LAST
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let key = (tenant, object, name.to_owned());
    if m.get(&key).is_some_and(|at| now < at + policy::DAY_US) {
        return false;
    }
    m.insert(key, now);
    true
}

/// Validation of `r`'s built graph (`ix`, table `object`): serving,
/// dropped, or nothing yet.
async fn validate_step(
    t: &Tenant,
    r: &mut GraphRecord,
    ix: &Arc<VecIndex>,
    o: u32,
    s: &Settings,
    w: &mut Writes,
    now: u64,
) {
    let tries = validate(t, r, ix, o, s).await;
    match policy::verdict(r, &tries, s) {
        Verdict::Accept {
            ef,
            recall,
            est_p95_ms,
        } => {
            r.ef = ef as u64;
            r.accepted_recall = Some(recall);
            r.recall_sum = 0.0;
            r.recall_n = 0;
            r.enter(State::Serving, now, "accepted");
            gate::set(t.id.0, o, &r.name, Some(Open::Serve(ef)));
            w.event(
                &r.name,
                "serving",
                format!(
                    "recall at {} {recall:.3} at ef {ef} over {} queries; estimated p95 {est_p95_ms:.2} ms against {:.2} ms",
                    r.k,
                    tries.last().map_or(0, |m| m.samples),
                    r.baseline.p95_ms
                ),
            );
        }
        Verdict::Reject(why) => {
            t.drop_graph(r);
            r.enter(State::Dropped, now, &why);
            w.event(&r.name, "dropped", why);
        }
        Verdict::Wait => {}
    }
}

/// Every tick, per tenant led here: an approved recommendation starts its
/// build, a built graph is validated, each live record's graph is on this
/// node (made again after a restart or a leader change), and the gate
/// matches the record.
#[allow(clippy::too_many_lines)] // one state machine, step after step
async fn serve(t: &Tenant, approvals: &Approvals) -> Result<BTreeMap<&'static str, u64>> {
    let s = settings::of(&t.svc, &t.cat);
    settings::set_tenant_sample_rate(t.id.0, Some(settings::tenant_sample_rate(&t.svc, &t.cat)));
    let now = now_us();
    let mut rec = t.svc.records.begin(t.id).await?;
    let records = store::graphs(&mut *rec).await?;
    rec.commit().await?;
    let mut w = Writes::default();
    let mut keep: BTreeSet<(u32, String)> = BTreeSet::new();
    for r0 in records.iter().filter(|r| !r.state.terminal()) {
        let mut r = r0.clone();
        if r.state == State::Recommended {
            let id = r.approval.clone().unwrap_or_default();
            match asked(approvals, &id).await {
                Ok(Asked::Approved) => {
                    r.enter(State::Building, now, "approved");
                    r.approval = None;
                    w.event(&r.name, "building", "approved in the inbox");
                }
                Ok(Asked::Pending) => {
                    if now > r.since_us + u64::from(s.auto.recommend_ttl_days) * policy::DAY_US {
                        r.enter(State::Rejected, now, "expired");
                        w.event(
                            &r.name,
                            "rejected",
                            "auto_index.recommend_ttl_days without an answer",
                        );
                    }
                }
                Ok(Asked::Refused) => {
                    r.enter(State::Rejected, now, "refused");
                    w.event(&r.name, "rejected", "refused in the inbox");
                }
                Err(e) => {
                    tracing::debug!(graph = %r.name, error = %e, "automatic vector graph: approval not read");
                }
            }
        }
        if r.state.has_graph() {
            match t.ensure(&r).await {
                Ok(Some((ix, o))) => {
                    keep.insert((o, r.name.clone()));
                    let info = ix.info();
                    if info.phase == "failed" && r.state != State::Serving {
                        let why = info.failed.unwrap_or_default();
                        t.drop_graph(&r);
                        r.enter(State::Failed, now, &why);
                        w.event(&r.name, "failed", why);
                    } else if ix.ready() && r.state == State::Building {
                        r.vectors = info.vectors as u64;
                        r.enter(State::Validating, now, "built");
                        w.event(
                            &r.name,
                            "validating",
                            format!("built: {} vectors, {} bytes", info.vectors, info.bytes),
                        );
                    }
                    if ix.ready() && r.state == State::Validating {
                        validate_step(t, &mut r, &ix, o, &s, &mut w, now).await;
                    }
                    let open = match r.state {
                        State::Serving if ix.ready() => {
                            Some(Open::Serve(usize::try_from(r.ef).unwrap_or(MAX_EF)))
                        }
                        State::Building | State::Validating => Some(Open::Collect),
                        _ => None,
                    };
                    gate::set(t.id.0, o, &r.name, open);
                }
                Ok(None) => {
                    r.enter(State::Dropped, now, "table_gone");
                    w.event(&r.name, "dropped", "the table or column went");
                }
                Err(e) => {
                    if r.state == State::Building {
                        r.enter(State::Failed, now, &e.message);
                        w.event(&r.name, "failed", e.message.clone());
                    } else {
                        tracing::warn!(graph = %r.name, error = %e, "automatic vector graph not made here");
                    }
                }
            }
        }
        if &r != r0 {
            w.graphs.insert(r.name.clone(), r);
        }
    }
    w.write(t, now).await?;
    gate::retain(t.id.0, &|o, n| keep.contains(&(o, n.to_owned())));
    // Graphs no live record explains (dropped while this node was away,
    // or a record write lost): gone here too.
    for info in t.m.list(Some(t.id.0)) {
        if !info.declared
            && sprig_advisor::autoindex::model::is_auto_name(&info.name)
            && !keep.contains(&(info.object, info.name.clone()))
        {
            t.m.drop_own(t.id.0, info.object, &info.name);
        }
    }
    let mut states: BTreeMap<&'static str, u64> = BTreeMap::new();
    for r in &records {
        let st = w.graphs.get(&r.name).map_or(r.state, |x| x.state);
        *states.entry(st.name()).or_default() += 1;
    }
    Ok(states)
}

/// The node-wide figures (module docs).
fn publish_metrics(m: &Manager) {
    let list = m.list(None);
    let mut by_unit: BTreeMap<u64, (u64, u64, u64)> = BTreeMap::new();
    let mut building = 0u64;
    for x in &list {
        let unit = sprig_engine::Engine::unit_of_tenant(x.tenant).0;
        let e = by_unit.entry(unit).or_default();
        e.0 += x.bytes as u64;
        e.1 += x.nodes as u64;
        e.2 += (x.nodes - x.vectors.min(x.nodes)) as u64;
        if x.phase == "building" {
            building += 1;
        }
        if let Some(f) = recall::figure(x.tenant, x.object, &x.name) {
            metrics::gauge!("sprig_vector_recall_ratio", "unit" => unit.to_string(), "index" => x.name.clone())
                .set(f.recall);
        }
    }
    for (unit, (bytes, nodes, dead)) in by_unit {
        metrics::gauge!("sprig_vector_graph_bytes", "unit" => unit.to_string()).set(bytes as f64);
        let ratio = if nodes == 0 {
            0.0
        } else {
            dead as f64 / nodes as f64
        };
        metrics::gauge!("sprig_vector_removed_ratio", "unit" => unit.to_string()).set(ratio);
    }
    metrics::gauge!("sprig_vector_builds_running").set(building as f64);
}

/// The vector graphs this node holds, for the load report placement
/// reads: per unit, bytes in memory and their estimated bytes on disk, and
/// the index memory free (`None` without graphs or an engine here).
pub(crate) fn load() -> Option<crate::registry::VectorLoad> {
    let m = vector::manager()?;
    let list = m.list(None);
    if list.is_empty() {
        return None;
    }
    let mut units: BTreeMap<u64, crate::registry::UnitVectors> = BTreeMap::new();
    for x in &list {
        let unit = sprig_engine::Engine::unit_of_tenant(x.tenant).0;
        let e = units.entry(unit).or_default();
        e.held += x.bytes as u64;
        if x.dims > 0 {
            let n = x.nodes as u64;
            let today =
                sprig_vector::memory::estimate(n, x.dims, sprig_vector::memory::Repr::today(x.m));
            let later = sprig_vector::memory::estimate(
                n,
                x.dims,
                sprig_vector::memory::Repr::disk(sprig_vector::memory::Codes::Int8, 0),
            );
            e.disk += today.disk;
            e.resident_min += later.resident;
            e.cache += later.cache;
        }
    }
    let (limit, used) = m.budget();
    Some(crate::registry::VectorLoad {
        units,
        index_free_bytes: limit.saturating_sub(used),
    })
}

/// Starts the loop; it ends with `stop`.
pub(crate) fn spawn(
    svc: Arc<TenantServices>,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let tick = std::env::var(crate::autoindex::TICK_VAR)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(Duration::from_secs(60), Duration::from_millis);
    let approvals = Arc::new(Approvals::new(
        Arc::new(LocatorStores::new(Arc::clone(&svc.records))),
        Arc::new(SystemClock),
    ));
    let mut led = crate::led::Led::new(&svc);
    tokio::spawn(async move {
        let mut last: HashMap<u64, Instant> = HashMap::new();
        let mut timer = tokio::time::interval(tick);
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                _ = led.changed() => continue,
                _ = timer.tick() => {}
            }
            settings::refresh_process(&svc);
            let Some(m) = vector::manager() else {
                continue;
            };
            let m = Arc::clone(m);
            recall::measure_all(&m, now_us()).await;
            let cats = led
                .catalogs(&svc, |cat| {
                    crate::engine::catalog::of(cat).is_some_and(|e| !e.dbs.is_empty())
                })
                .await;
            let led_now: BTreeSet<u64> = cats.iter().map(|c| c.tenant.0).collect();
            for gone in gate::tenants().into_iter().filter(|x| !led_now.contains(x)) {
                gate::retain(gone, &|_, _| false);
                settings::set_tenant_sample_rate(gone, None);
            }
            last.retain(|x, _| led_now.contains(x));
            let mut states: BTreeMap<&'static str, u64> = BTreeMap::new();
            for cat in cats {
                let tenant = cat.tenant;
                if matches!(node_engine::tenant_leader(tenant.0), UnitLeader::Node(_)) {
                    continue;
                }
                let Ok(cat) = svc.cache.get(tenant, Freshness::Latest).await else {
                    continue;
                };
                let t = Tenant {
                    svc: Arc::clone(&svc),
                    id: tenant,
                    cat,
                    m: Arc::clone(&m),
                };
                match serve(&t, &approvals).await {
                    Ok(st) => {
                        for (k, v) in st {
                            *states.entry(k).or_default() += v;
                        }
                    }
                    Err(e) => {
                        tracing::debug!(tenant = tenant.0, error = %e, "automatic vector graphs: not served");
                    }
                }
                let every = Duration::from_secs(
                    60 * u64::from(t.svc.settings.get(
                        &sprig_advisor::autoindex::settings::EVAL_INTERVAL_MINUTES,
                        &t.cat.setting_ctx(&t.svc.dc),
                        Some(&t.cat.settings),
                    )),
                )
                .mul_f64(tick.as_secs_f64() / 60.0);
                if last.get(&tenant.0).is_none_or(|at| at.elapsed() >= every) {
                    last.insert(tenant.0, Instant::now());
                    if let Err(e) = Box::pin(pass(&t, &approvals)).await {
                        tracing::warn!(tenant = tenant.0, error = %e, "automatic vector graphs: pass failed");
                    }
                }
            }
            for st in ["recommended", "building", "validating", "serving"] {
                metrics::gauge!("sprig_vector_auto_graphs", "state" => st)
                    .set(states.get(st).copied().unwrap_or(0) as f64);
            }
            publish_metrics(&m);
        }
    })
}
