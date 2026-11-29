//! The decisions of automatic graphs, pure: which columns get a graph,
//! when one is accepted, and what the watch does with it. The loop
//! ([`super`]) reads the inputs and carries the outcomes out.
//!
//! ```text
//! candidate (per table, column, distance):
//!   its patterns (exact ORDER BY VEC_DISTANCE_*(c, q) LIMIT k scans) run
//!     >= auto_index.min_runs times in the window with p95 >
//!     auto_index.p95_threshold_ms (summed and maxed over the patterns)
//!   the column holds >= vector.ann_min_rows_search vectors
//!   no index on it yet (declared VECTOR INDEX of that distance, or a live
//!     automatic graph); not decided within auto_index.cooldown_hours; not
//!     blocked (dropped or rejected within auto_index.recreate_block_days);
//!     fewer than auto_index.max_new_per_day new graphs in the last 24 h
//!   its footprint (in memory and on disk, sprig_vector::memory) is
//!   estimated and reported, never a reason to refuse it
//! states:
//!   recommended -> building -> validating -> serving
//!        |             |           |            |  watch
//!     rejected       failed      dropped     dropped (recall | no_gain | unused)
//! accept (validating): recall at k >= vector.min_recall on the sampled
//!   queries (raising ef x2 up to 1024 until it does), and the estimated
//!   p95 (walk + reading the candidates' rows at the scan's cost per row)
//!   improves on the patterns' p95 by auto_index.min_improvement_pct
//! watch (serving, >= 20 sampled searches since the last change):
//!   recall < vector.min_recall: ef x2 (up to 1024); at 1024 a rebuild with
//!     M x2 (up to 64), validated again; at M 64 dropped (recall)
//!   after auto_index.observe_days: no read in that time -> dropped
//!     (unused); the patterns' p95 not better than the baseline by
//!     min_improvement_pct over >= 5 runs -> dropped (no_gain)
//! ```

// `s` the settings, `d` a decision's inputs, `r` a record, `f` figures, `p`
// a pattern, `t` a target.
#![allow(clippy::many_single_char_names)]

use serde::{Deserialize, Serialize};
use sprig_exec::VecMetric;
use sprig_vector::memory;

use super::settings::Settings;

/// A day in microseconds.
pub(crate) const DAY_US: u64 = 86_400_000_000;
/// An hour in microseconds.
pub(crate) const HOUR_US: u64 = 3_600_000_000;
/// The widest walk the watch raises `ef` to.
pub(crate) const MAX_EF: usize = 1024;
/// The most links per level a rebuild raises `M` to.
pub(crate) const MAX_M: usize = 64;
/// Sampled queries before a recall figure counts.
pub(crate) const MIN_SAMPLES: u64 = 20;
/// The planner's walk for `k` rows (its vector path's `ef`).
pub(crate) fn planner_ef(k: usize) -> usize {
    128usize.max(k.saturating_mul(2))
}

/// Where an automatic graph is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum State {
    /// Waiting in the approvals inbox.
    Recommended,
    /// The node builds it; searches stay exact.
    Building,
    /// Built; its recall and gain are being checked; searches stay exact.
    Validating,
    /// Plans read it.
    Serving,
    /// Dropped (terminal).
    Dropped,
    /// Refused or expired in the inbox (terminal).
    Rejected,
    /// The build failed (terminal).
    Failed,
}

impl State {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Recommended => "recommended",
            Self::Building => "building",
            Self::Validating => "validating",
            Self::Serving => "serving",
            Self::Dropped => "dropped",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
        }
    }

    pub(crate) const fn terminal(self) -> bool {
        matches!(self, Self::Dropped | Self::Rejected | Self::Failed)
    }

    /// The node holds (or is making) its graph.
    pub(crate) const fn has_graph(self) -> bool {
        matches!(self, Self::Building | Self::Validating | Self::Serving)
    }
}

/// `cosine` or `euclidean`.
pub(crate) fn metric_name(m: VecMetric) -> &'static str {
    match m {
        VecMetric::Cosine => "cosine",
        VecMetric::Euclidean => "euclidean",
    }
}

pub(crate) fn metric_of(s: &str) -> VecMetric {
    if s == "euclidean" {
        VecMetric::Euclidean
    } else {
        VecMetric::Cosine
    }
}

/// The figures of the patterns a graph serves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Figures {
    pub runs: u64,
    pub p95_ms: f64,
    pub mean_ms: f64,
}

/// One automatic graph: `m/autovector/g/<name>`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct GraphRecord {
    /// `sprig_auto_v<8 hex>`.
    pub name: String,
    pub db: String,
    pub table: String,
    pub column: String,
    /// `cosine` or `euclidean`.
    pub metric: String,
    pub state: State,
    /// When it entered its state.
    pub since_us: u64,
    /// When it was first decided.
    pub created_us: u64,
    /// The patterns it serves (fingerprints).
    pub serves: Vec<u64>,
    /// The patterns' figures when it was decided.
    pub baseline: Figures,
    /// Rows the patterns ask for (the largest).
    pub k: u64,
    /// The walk's candidates (`ef`) plans use with it.
    pub ef: u64,
    /// Links per level.
    pub m: u64,
    /// Vectors and dimensions when decided, and the footprint estimate as
    /// the engine builds the graph today (held in memory: resident bytes,
    /// its file on disk).
    pub vectors: u64,
    pub dims: u64,
    pub est_bytes: u64,
    #[serde(default)]
    pub est_disk_bytes: u64,
    /// The same index as a disk graph (int8 codes in memory, degree 64):
    /// bytes on disk, resident minimum, optional cache at most.
    #[serde(default)]
    pub disk_first: (u64, u64, u64),
    /// The index memory free on the node when decided.
    #[serde(default)]
    pub node_free_bytes: u64,
    /// Recall at k measured since the last change of ef or M: sum, count.
    #[serde(default)]
    pub recall_sum: f64,
    #[serde(default)]
    pub recall_n: u64,
    /// Recall when accepted.
    #[serde(default)]
    pub accepted_recall: Option<f64>,
    /// The approvals inbox item, while recommended.
    #[serde(default)]
    pub approval: Option<String>,
    /// Why it ended (terminal states), or the last change.
    #[serde(default)]
    pub reason: String,
    /// Plans that read it (counted while serving).
    #[serde(default)]
    pub reads: u64,
    #[serde(default)]
    pub last_read_us: Option<u64>,
}

impl GraphRecord {
    pub(crate) fn metric(&self) -> VecMetric {
        metric_of(&self.metric)
    }

    /// The table key: `db.table`, lower case.
    pub(crate) fn table_key(&self) -> String {
        format!("{}.{}", self.db.to_lowercase(), self.table.to_lowercase())
    }

    /// What it indexes, lower case: `db.table.column/metric`.
    pub(crate) fn target(&self) -> String {
        target(&self.db, &self.table, &self.column, self.metric())
    }

    /// The recall measured since the last change, once enough searches
    /// were sampled.
    pub(crate) fn recall(&self) -> Option<f64> {
        (self.recall_n >= MIN_SAMPLES).then(|| self.recall_sum / self.recall_n as f64)
    }

    pub(crate) fn enter(&mut self, s: State, now_us: u64, reason: &str) {
        self.state = s;
        self.since_us = now_us;
        reason.clone_into(&mut self.reason);
    }
}

/// `db.table.column/metric`, lower case.
pub(crate) fn target(db: &str, table: &str, column: &str, metric: VecMetric) -> String {
    format!(
        "{}.{}.{}/{}",
        db.to_lowercase(),
        table.to_lowercase(),
        column.to_lowercase(),
        metric_name(metric)
    )
}

/// `sprig_auto_v<8 hex>`: the same target gets the same name.
pub(crate) fn name_of(target: &str) -> String {
    use std::hash::Hasher;
    let mut h = twox_hash::XxHash3_64::with_seed(0);
    h.write(b"vector\0");
    h.write(target.as_bytes());
    format!("sprig_auto_v{:08x}", h.finish() >> 32)
}

/// One exact-scan pattern on a column with no graph, as the window shows
/// it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Seen {
    pub fp: u64,
    pub db: String,
    pub table: String,
    pub column: String,
    pub metric: VecMetric,
    pub k: u64,
    pub figures: Figures,
}

/// What the loop knows of a candidate's table and column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Column {
    /// Vectors it holds (rows with one), an estimate.
    pub vectors: u64,
    pub dims: u64,
    /// A declared `VECTOR INDEX` of that distance is on it.
    pub indexed: bool,
}

/// A column the loop would give a graph.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Candidate {
    pub record: GraphRecord,
}

/// Why a column gets nothing this pass (events).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Skip {
    Slow,
    Small(u64),
    Indexed,
    Live,
    Cooling,
    Blocked,
    Budget,
    NoTable,
}

impl Skip {
    pub(crate) fn text(&self) -> String {
        match self {
            Self::Slow => "its searches aren't slow or frequent enough".into(),
            Self::Small(n) => format!("{n} vectors, under vector.ann_min_rows_search"),
            Self::Indexed => "a VECTOR INDEX of that distance is on the column".into(),
            Self::Live => "an automatic graph is on the column".into(),
            Self::Cooling => "decided within auto_index.cooldown_hours".into(),
            Self::Blocked => "dropped or rejected within auto_index.recreate_block_days".into(),
            Self::Budget => "auto_index.max_new_per_day reached".into(),
            Self::NoTable => "the table or column is not an engine vector column".into(),
        }
    }
}

/// Groups the patterns by target: runs summed, p95 and mean the largest,
/// k the largest.
pub(crate) fn group(seen: &[Seen]) -> Vec<(String, Vec<&Seen>)> {
    let mut by: std::collections::BTreeMap<String, Vec<&Seen>> = std::collections::BTreeMap::new();
    for s in seen {
        by.entry(target(&s.db, &s.table, &s.column, s.metric))
            .or_default()
            .push(s);
    }
    by.into_iter().collect()
}

/// The patterns' combined figures.
pub(crate) fn combined(ps: &[&Seen]) -> Figures {
    Figures {
        runs: ps.iter().map(|p| p.figures.runs).sum(),
        p95_ms: ps.iter().map(|p| p.figures.p95_ms).fold(0.0, f64::max),
        mean_ms: ps.iter().map(|p| p.figures.mean_ms).fold(0.0, f64::max),
    }
}

/// The inputs of one candidate decision.
pub(crate) struct Decide<'a> {
    pub now_us: u64,
    pub s: &'a Settings,
    pub records: &'a [GraphRecord],
    /// When the target was last decided.
    pub cooled_us: Option<u64>,
    pub column: Option<Column>,
    /// The index memory free on the node now (reported, not a limit).
    pub node_free: u64,
}

/// Whether the target `t`, seen as `ps`, gets a graph now (module docs).
pub(crate) fn decide(t: &str, ps: &[&Seen], d: &Decide<'_>) -> Result<Candidate, Skip> {
    let s = d.s;
    let f = combined(ps);
    if f.runs < u64::from(s.auto.min_runs) || f.p95_ms <= s.auto.p95_threshold_ms {
        return Err(Skip::Slow);
    }
    let Some(col) = d.column else {
        return Err(Skip::NoTable);
    };
    if col.indexed {
        return Err(Skip::Indexed);
    }
    if col.vectors < s.min_rows.max(1) {
        return Err(Skip::Small(col.vectors));
    }
    let same: Vec<&GraphRecord> = d.records.iter().filter(|r| r.target() == t).collect();
    if same.iter().any(|r| !r.state.terminal()) {
        return Err(Skip::Live);
    }
    let block = u64::from(s.auto.recreate_block_days) * DAY_US;
    if same.iter().any(|r| {
        matches!(r.state, State::Dropped | State::Rejected) && d.now_us < r.since_us + block
    }) {
        return Err(Skip::Blocked);
    }
    if d.cooled_us
        .is_some_and(|c| d.now_us < c + u64::from(s.auto.cooldown_hours) * HOUR_US)
    {
        return Err(Skip::Cooling);
    }
    let today = d
        .records
        .iter()
        .filter(|r| r.created_us + DAY_US > d.now_us && r.state != State::Rejected)
        .count();
    if today >= s.auto.max_new_per_day as usize {
        return Err(Skip::Budget);
    }
    // Kiran (SE729): index memory follows the node's load; a graph that
    // doesn't fit in memory now is reported, not refused.
    let dims = usize::try_from(col.dims).unwrap_or(0);
    let today = memory::estimate(col.vectors, dims, memory::Repr::today(s.default_m));
    let later = memory::estimate(
        col.vectors,
        dims,
        memory::Repr::disk(memory::Codes::Int8, 0),
    );
    let p = ps[0];
    let k = ps.iter().map(|p| p.k).max().unwrap_or(10).max(1);
    let mut serves: Vec<u64> = ps.iter().map(|p| p.fp).collect();
    serves.sort_unstable();
    serves.dedup();
    let m = s.default_m.clamp(16, MAX_M) as u64;
    Ok(Candidate {
        record: GraphRecord {
            name: name_of(t),
            db: p.db.clone(),
            table: p.table.clone(),
            column: p.column.clone(),
            metric: metric_name(p.metric).into(),
            state: State::Building,
            since_us: d.now_us,
            created_us: d.now_us,
            serves,
            baseline: f,
            k,
            ef: planner_ef(usize::try_from(k).unwrap_or(usize::MAX)) as u64,
            m,
            vectors: col.vectors,
            dims: col.dims,
            est_bytes: today.resident,
            est_disk_bytes: today.disk,
            disk_first: (later.disk, later.resident, later.cache),
            node_free_bytes: d.node_free,
            recall_sum: 0.0,
            recall_n: 0,
            accepted_recall: None,
            approval: None,
            reason: String::new(),
            reads: 0,
            last_read_us: None,
        },
    })
}

/// What validation measured of a built graph at one `ef`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Measured {
    pub ef: usize,
    /// Mean recall at k over the sampled queries.
    pub recall: f64,
    pub samples: usize,
    /// p95 of one walk, ms.
    pub walk_p95_ms: f64,
}

/// Validation's outcome.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Verdict {
    /// Serve it with this `ef`.
    Accept {
        ef: usize,
        recall: f64,
        est_p95_ms: f64,
    },
    /// Not good enough.
    Reject(String),
    /// Too few queries to judge yet: ask again next pass.
    Wait,
}

/// The estimated p95 of the patterns with the graph: the walk, plus
/// reading the candidates (`ef`, at most the vectors) at the exact scan's
/// cost per vector.
pub(crate) fn est_p95_ms(baseline_p95_ms: f64, vectors: u64, ef: usize, walk_p95_ms: f64) -> f64 {
    let per_row = baseline_p95_ms / vectors.max(1) as f64;
    walk_p95_ms + per_row * (ef as f64).min(vectors as f64)
}

/// Accepts or rejects `r` from its measurements at increasing `ef`
/// (module docs). `tries` holds one entry per `ef` tried, smallest first.
pub(crate) fn verdict(r: &GraphRecord, tries: &[Measured], s: &Settings) -> Verdict {
    let Some(first) = tries.first() else {
        return Verdict::Wait;
    };
    if (first.samples as u64) < MIN_SAMPLES.min(10) {
        return Verdict::Wait;
    }
    let Some(ok) = tries.iter().find(|m| m.recall >= s.min_recall) else {
        let best = tries.iter().map(|m| m.recall).fold(0.0, f64::max);
        return Verdict::Reject(format!(
            "recall at {} was {best:.3} at ef up to {}, under vector.min_recall {}",
            r.k,
            tries.last().map_or(0, |m| m.ef),
            s.min_recall
        ));
    };
    let est = est_p95_ms(r.baseline.p95_ms, r.vectors, ok.ef, ok.walk_p95_ms);
    let gain = 1.0 - est / r.baseline.p95_ms.max(f64::MIN_POSITIVE);
    if gain * 100.0 < s.auto.min_improvement_pct {
        return Verdict::Reject(format!(
            "estimated p95 {est:.2} ms against {:.2} ms: under auto_index.min_improvement_pct",
            r.baseline.p95_ms
        ));
    }
    Verdict::Accept {
        ef: ok.ef,
        recall: ok.recall,
        est_p95_ms: est,
    }
}

/// What the watch does with a serving graph.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Watch {
    Keep,
    /// Recall low: plans walk wider.
    RaiseEf(usize),
    /// Recall low at the widest walk: rebuild with more links.
    Rebuild(usize),
    /// Drop it (the reason).
    Drop(String),
}

/// The watch over `r` (module docs): `now` the patterns' figures in the
/// window now (`None`: not seen).
pub(crate) fn watch(r: &GraphRecord, now: Option<Figures>, now_us: u64, s: &Settings) -> Watch {
    if let Some(recall) = r.recall()
        && recall < s.min_recall
    {
        let ef = usize::try_from(r.ef).unwrap_or(MAX_EF);
        if ef < MAX_EF {
            return Watch::RaiseEf((ef * 2).min(MAX_EF));
        }
        let m = usize::try_from(r.m).unwrap_or(MAX_M);
        if m < MAX_M {
            return Watch::Rebuild((m * 2).min(MAX_M));
        }
        return Watch::Drop(format!(
            "recall {recall:.3} under vector.min_recall {} at ef {ef} and M {m}",
            s.min_recall
        ));
    }
    let observe = u64::from(s.auto.observe_days) * DAY_US;
    if now_us < r.since_us + observe {
        return Watch::Keep;
    }
    let last = r.last_read_us.unwrap_or(r.since_us);
    if now_us >= last + observe {
        return Watch::Drop("unused".into());
    }
    if let Some(f) = now
        && f.runs >= 5
        && r.baseline.p95_ms > 0.0
    {
        let gain = 1.0 - f.p95_ms / r.baseline.p95_ms;
        if gain * 100.0 < s.auto.min_improvement_pct {
            return Watch::Drop(format!(
                "no_gain: p95 {:.2} ms against {:.2} ms before",
                f.p95_ms, r.baseline.p95_ms
            ));
        }
    }
    Watch::Keep
}

#[cfg(test)]
mod tests;
