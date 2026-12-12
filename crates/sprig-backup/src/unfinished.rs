//! Restores that started writing their target and didn't finish
//! (SE1960–SE1969).
//!
//! A restore into another tenant removes what the target held before it
//! writes the restored state. When the process stops half-way, [`recover`]
//! empties the target at the next start (SE1684); when the restore fails
//! after its first write, it empties the target itself. Either way the
//! target then holds neither its old data nor the restored data. Without a
//! mark it reads as a valid, empty tenant: to a client, data loss.
//!
//! So a restore marks its target before its first write, and only a
//! restore that finishes, or an operator's cancel, takes the mark away:
//!
//! - **Where:** through the target unit's own log, a bookkeeping key of the
//!   tenant's unit (`unit_meta_key(unit, "restore-unfinished")`): on every
//!   replica, in every snapshot a follower installs, and durable before the
//!   restore writes anything. A one-step ingest (a target that holds
//!   nothing, on an engine that doesn't replicate it) can't have one (the
//!   ingest refuses a unit holding any key), so it marks the node's own
//!   unit instead (`unit_meta_key(NODE_UNIT, "restore-unfinished/t<id>")`),
//!   written synced: the only copy of that tenant is on this node.
//! - **What it holds** ([`Mark`]): the source tenant, the moment, when the
//!   restore started, its form and units, and how many of the target's own
//!   catalog records it kept for a cancel.
//! - **The order:** the mark (and the kept catalog records), then the
//!   restore's marker file, then the writes. At the end: the writes checked,
//!   the mark removed, the marker file removed. A stop between any two
//!   steps leaves the mark, or a target that is whole.
//! - **The gateway** refuses logins and closes sessions of a marked tenant
//!   on every protocol with 39561 (`ER_SPRIG_RESTORE_UNFINISHED`, see
//!   [`refusal`]). Internal jobs (backups, the controller's catalog repair)
//!   still reach it.
//! - **Cancel** ([`cancel`]): an operator's explicit "leave it empty".
//!   Every unit the restore wrote is emptied, the target's own catalog
//!   records from before the restore are put back (so a tenant created for
//!   the restore is as it was created: its accounts, no data), and the mark
//!   goes. Stream partition records a killed restore had carried stay
//!   (there is no replicated "empty a partition" yet, SE1684); a later
//!   restore resumes over them.
//!
//! [`recover`]: crate::restore::recover

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys::{self, KeyPrefix, KeyRange};
use sprig_engine::log::Payload;
use sprig_engine::store::{Cf, IterOpts, ReadTier, StoreBatch, WalMode};
use sprig_engine::{Durability, Engine, NODE_UNIT, UnitId};

use crate::now_ms;

/// The mark's field among the tenant unit's bookkeeping keys.
pub const FIELD: &[u8] = b"restore-unfinished";
/// Where the target's own catalog records are kept for a cancel (the
/// stored key follows).
const PRIOR: &[u8] = b"restore-prior/";
/// The node unit's field for a one-step ingest's mark (the tenant id
/// follows, in decimal).
const NODE_FIELD: &str = "restore-unfinished/t";
/// Bytes of writes per log entry.
const ENTRY_BYTES: usize = 4 << 20;

/// An unfinished restore of tenant `into`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mark {
    /// The tenant restored (the backup's).
    pub tenant: u64,
    /// The target tenant.
    pub into: u64,
    /// The moment restored to (ms), `None` for the newest state.
    #[serde(default)]
    pub to_ms: Option<u64>,
    /// When the restore started (ms).
    pub started_ms: u64,
    /// `ingest` (one step into a target that held nothing) or `log`
    /// (through the target units' logs).
    pub mode: String,
    /// Every unit the restore writes (the tenant's own, its shard units and
    /// stream partition groups).
    #[serde(default)]
    pub units: Vec<u64>,
    /// The target's own catalog records kept for a cancel.
    #[serde(default)]
    pub prior_records: u64,
    /// When a recovery emptied the target after the process stopped (ms);
    /// `None` while the restore runs, or after it failed by itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_ms: Option<u64>,
}

impl Mark {
    /// A restore's mark, before it writes.
    #[must_use]
    pub fn new(
        tenant: u64,
        into: u64,
        to_ms: Option<u64>,
        started_ms: u64,
        mode: &str,
        units: &[UnitId],
    ) -> Self {
        Self {
            tenant,
            into,
            to_ms,
            started_ms,
            mode: mode.to_owned(),
            units: units.iter().map(|u| u.0).collect(),
            prior_records: 0,
            stopped_ms: None,
        }
    }
}

/// What a cancel did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cancelled {
    /// The target tenant, now empty and usable.
    pub into: u64,
    /// The restore's source tenant.
    pub tenant: u64,
    /// The units emptied.
    pub units: Vec<u64>,
    /// The target's own catalog records put back.
    pub prior_records: u64,
    /// When the cancelled restore had started (ms).
    pub started_ms: u64,
}

fn invalid(m: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::AdminRequestInvalid, m.into())
}

/// The tenant unit's mark key.
#[must_use]
pub fn unit_key(into: u64) -> Vec<u8> {
    keys::unit_meta_key(Engine::unit_of_tenant(into).0, FIELD)
}

/// The node unit's mark key (a one-step ingest's).
#[must_use]
pub fn node_key(into: u64) -> Vec<u8> {
    keys::unit_meta_key(NODE_UNIT.0, format!("{NODE_FIELD}{into}").as_bytes())
}

/// Where the target's own catalog records are kept.
fn prior_range(into: u64) -> KeyRange {
    KeyRange::prefix(&keys::unit_meta_key(Engine::unit_of_tenant(into).0, PRIOR))
}

/// The tenant's catalog records (`tenant | shard 0 | object 0 | 'M' | 0`).
fn catalog_range(into: u64) -> KeyRange {
    let mut k = Vec::with_capacity(24);
    KeyPrefix {
        tenant: into,
        shard: 0,
        object: 0,
        kind: keys::kind::META,
        index: 0,
    }
    .encode_into(&mut k);
    KeyRange::prefix(&k)
}

fn read(engine: &Engine, key: &[u8]) -> Result<Option<Vec<u8>>> {
    Ok(engine
        .store()
        .get(Cf::Data, key, ReadTier::All)?
        .expect_ready()?
        .map(|b| b.to_vec()))
}

/// Every stored key and value in `r`.
fn scan(engine: &Engine, r: &KeyRange) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    let mut it = engine.store().iter(Cf::Data, IterOpts::range(r));
    it.seek(&r.start);
    while it.valid() {
        out.push((it.key().to_vec(), it.value().to_vec()));
        it.next();
    }
    it.status()?.expect_ready()?;
    Ok(out)
}

fn decode(into: u64, bytes: &[u8]) -> Mark {
    // A mark that doesn't parse is still a mark: refuse rather than serve.
    serde_json::from_slice(bytes).unwrap_or(Mark {
        tenant: 0,
        into,
        to_ms: None,
        started_ms: 0,
        mode: String::new(),
        units: Vec::new(),
        prior_records: 0,
        stopped_ms: None,
    })
}

fn encode(m: &Mark) -> Vec<u8> {
    serde_json::to_vec(m).unwrap_or_default()
}

/// Tenant `into`'s unfinished restore, if it has one, as this node's
/// replica holds it.
///
/// # Errors
/// The store failed.
pub fn get(engine: &Engine, into: u64) -> Result<Option<Mark>> {
    if into == keys::META_TENANT || Engine::unit_of_tenant(into) == NODE_UNIT {
        return Ok(None);
    }
    for k in [unit_key(into), node_key(into)] {
        if let Some(v) = read(engine, &k)? {
            return Ok(Some(decode(into, &v)));
        }
    }
    Ok(None)
}

/// The message of the error clients of a marked tenant get.
#[must_use]
pub fn message(m: &Mark) -> String {
    let from = if m.tenant == 0 {
        String::new()
    } else {
        format!(" from tenant {}", m.tenant)
    };
    format!(
        "restore unfinished: a restore into tenant {}{from} stopped before it finished, so the \
         tenant holds neither its old data nor the restored data; retry the restore or cancel \
         it (sprigctl tenant restore-status)",
        m.into
    )
}

/// The error clients of a marked tenant get (39561).
#[must_use]
pub fn refusal(m: &Mark) -> SprigError {
    SprigError::new(SprigCode::RestoreUnfinished, message(m))
}

/// `Err(39561)` while tenant `into` has an unfinished restore.
///
/// # Errors
/// 39561, or the store's error.
pub fn check(engine: &Engine, into: u64) -> Result<()> {
    match get(engine, into)? {
        Some(m) => Err(refusal(&m)),
        None => Ok(()),
    }
}

/// Every unfinished restore whose mark this node's replicas hold.
///
/// # Errors
/// The store failed.
pub fn list(engine: &Engine) -> Result<Vec<Mark>> {
    let mut out: BTreeMap<u64, Mark> = BTreeMap::new();
    // Tenant units' marks: one seek per unit with bookkeeping keys.
    let base = keys::unit_meta_key(0, b"");
    let plen = base.len() - 8;
    let r = KeyRange::new(base.clone(), keys::unit_meta_key(NODE_UNIT.0, b""));
    let mut it = engine.store().iter(Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    while it.valid() {
        let k = it.key().to_vec();
        if k.len() < plen + 8 || k[..plen] != base[..plen] {
            break;
        }
        let unit = u64::from_be_bytes(k[plen..plen + 8].try_into().unwrap_or_default());
        let want = keys::unit_meta_key(unit, FIELD);
        if k < want {
            it.seek(&want);
            continue;
        }
        if k == want && Engine::unit_of_tenant(unit).0 == unit {
            out.insert(unit, decode(unit, it.value()));
        }
        match unit.checked_add(1) {
            Some(n) => it.seek(&keys::unit_meta_key(n, b"")),
            None => break,
        }
    }
    it.status()?.expect_ready()?;
    // One-step ingests' marks on the node unit.
    let node = KeyRange::prefix(&keys::unit_meta_key(NODE_UNIT.0, NODE_FIELD.as_bytes()));
    for (k, v) in scan(engine, &node)? {
        let id = std::str::from_utf8(&k[node.start.len()..])
            .ok()
            .and_then(|s| s.parse::<u64>().ok());
        if let Some(into) = id {
            out.entry(into).or_insert_with(|| decode(into, &v));
        }
    }
    Ok(out.into_values().collect())
}

/// Whether `unit`'s writes go through its log here (a replicated unit, or
/// one with a log); otherwise raw store writes.
fn through_log(engine: &Engine, unit: UnitId) -> bool {
    engine.is_replicated_unit(unit)
        || engine.log_first_index_of(unit).is_some()
        || engine.last_applied_of(unit) > 0
        || engine.consensus().applied_index(unit) > 0
}

fn propose(engine: &Engine, unit: UnitId, p: Payload) -> Result<()> {
    engine
        .consensus()
        .propose(unit, p.into_bytes(), Durability::Strict)?
        .wait_applied()
}

fn raw(engine: &Engine, b: &StoreBatch) -> Result<()> {
    engine.store().write(b, WalMode::Sync)
}

/// Waits (up to `wait`) until this node leads every unit of `units` that
/// is replicated, asking for each led elsewhere (as a restore does,
/// SE1683).
fn lead_here(engine: &Engine, units: &[UnitId], wait: Duration) -> Result<()> {
    let Some(log) = engine.replicated_log() else {
        return Ok(());
    };
    let deadline = Instant::now() + wait;
    loop {
        let away: Vec<u64> = units
            .iter()
            .filter(|u| engine.leader_epoch(**u) == 0)
            .map(|u| u.0)
            .collect();
        if away.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "the restore's units {away:?} aren't led by this node yet (their leadership \
                     is moving here); retry"
                ),
            ));
        }
        for u in &away {
            log.request_lead(UnitId(*u));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Marks tenant `m.into` before a restore's first write. `ingest`: a
/// one-step ingest (the node unit holds the mark); otherwise through the
/// tenant unit's log, keeping the target's own catalog records for a
/// cancel, the mark in the last entry.
///
/// # Errors
/// The log or the store failed (the restore then writes nothing).
pub(crate) fn begin(engine: &Engine, m: &Mark, ingest: bool) -> Result<()> {
    let mut m = m.clone();
    m.stopped_ms = None;
    if ingest {
        m.prior_records = 0;
        let mut b = StoreBatch::new();
        b.put(Cf::Data, node_key(m.into), encode(&m));
        return raw(engine, &b);
    }
    let unit = Engine::unit_of_tenant(m.into);
    let prior = scan(engine, &catalog_range(m.into))?;
    // A mark already there (a retry) keeps the records it kept: the
    // catalog now is the restored one, or nothing.
    if let Some(old) = get(engine, m.into)? {
        m.prior_records = old.prior_records;
        let mut p = Payload::new();
        p.put(Cf::Data, &unit_key(m.into), &encode(&m));
        return propose(engine, unit, p);
    }
    m.prior_records = prior.len() as u64;
    let kept = prior_range(m.into);
    let mut p = Payload::new();
    p.delete_range(
        Cf::Data,
        &kept.start,
        kept.end.as_deref().unwrap_or_default(),
    );
    for (k, v) in &prior {
        let mut sk = kept.start.clone();
        sk.extend_from_slice(k);
        p.put(Cf::Data, &sk, v);
        if p.len() >= ENTRY_BYTES {
            propose(engine, unit, std::mem::replace(&mut p, Payload::new()))?;
        }
    }
    p.put(Cf::Data, &unit_key(m.into), &encode(&m));
    propose(engine, unit, p)
}

/// Removes tenant `into`'s mark and the records kept with it: a restore
/// into it finished.
///
/// # Errors
/// The log or the store failed.
pub(crate) fn finish(engine: &Engine, into: u64) -> Result<()> {
    let unit = Engine::unit_of_tenant(into);
    if read(engine, &unit_key(into))?.is_some() {
        let kept = prior_range(into);
        let end = kept.end.clone().unwrap_or_default();
        if through_log(engine, unit) {
            let mut p = Payload::new();
            p.delete_range(Cf::Data, &kept.start, &end);
            p.delete(Cf::Data, &unit_key(into));
            propose(engine, unit, p)?;
        } else {
            let mut b = StoreBatch::new();
            b.delete_range(Cf::Data, kept.start.clone(), end);
            b.delete(Cf::Data, unit_key(into));
            raw(engine, &b)?;
        }
    }
    if read(engine, &node_key(into))?.is_some() {
        let mut b = StoreBatch::new();
        b.delete(Cf::Data, node_key(into));
        raw(engine, &b)?;
    }
    Ok(())
}

/// Tenant `into`'s mark in its restore marker's form (`tenant`, `into`,
/// `to_ms`, `started_ms`, `mode`, `units`): what a recovery reads when the
/// marker file itself was cut short by the kill (the mark is written
/// before it).
#[must_use]
pub fn as_marker(engine: &Engine, into: u64) -> Option<serde_json::Value> {
    let m = get(engine, into).ok().flatten()?;
    (!m.mode.is_empty()).then(|| {
        serde_json::json!({"tenant": m.tenant, "into": m.into, "to_ms": m.to_ms,
            "started_ms": m.started_ms, "mode": m.mode, "units": m.units})
    })
}

/// After a recovery emptied tenant `into` (its restore's marker file, as
/// JSON, in `marker`): the mark stays, or is written now for a marker
/// from before marks (it then keeps no catalog records), with the time
/// the recovery emptied it.
///
/// # Errors
/// The log or the store failed.
pub(crate) fn after_recovery(
    engine: &Engine,
    into: u64,
    marker: Option<&serde_json::Value>,
) -> Result<()> {
    if get(engine, into)?.is_some() {
        return Ok(());
    }
    let num = |k: &str| {
        marker
            .and_then(|v| v.get(k))
            .and_then(serde_json::Value::as_u64)
    };
    let mode = marker
        .and_then(|v| v.get("mode"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("ingest")
        .to_owned();
    let units = marker
        .and_then(|v| v.get("units"))
        .and_then(serde_json::Value::as_array)
        .map(|a| a.iter().filter_map(serde_json::Value::as_u64).collect())
        .unwrap_or_default();
    let m = Mark {
        tenant: num("tenant").unwrap_or(0),
        into,
        to_ms: num("to_ms"),
        started_ms: num("started_ms").unwrap_or(0),
        units,
        mode: mode.clone(),
        prior_records: 0,
        stopped_ms: Some(now_ms()),
    };
    let unit = Engine::unit_of_tenant(into);
    if mode == "log" && through_log(engine, unit) {
        let mut p = Payload::new();
        p.put(Cf::Data, &unit_key(into), &encode(&m));
        propose(engine, unit, p)
    } else {
        let mut b = StoreBatch::new();
        b.put(Cf::Data, node_key(into), encode(&m));
        raw(engine, &b)
    }
}

/// Restores and cancels running in this process, by engine directory and
/// target tenant (a test process runs several engines).
static RUNNING: Mutex<Option<HashSet<(PathBuf, u64)>>> = Mutex::new(None);

/// Whether a restore into (or a cancel of) tenant `into` runs on `engine`
/// now.
#[must_use]
pub fn running(engine: &Engine, into: u64) -> bool {
    let k = (engine.data_dir().to_path_buf(), into);
    RUNNING
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .is_some_and(|s| s.contains(&k))
}

/// Held while a restore into, or a cancel of, a tenant runs here.
#[derive(Debug)]
pub(crate) struct Running(PathBuf, u64);

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(s) = RUNNING
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            s.remove(&(std::mem::take(&mut self.0), self.1));
        }
    }
}

/// Notes that a restore into, or a cancel of, `into` runs on `engine`.
///
/// # Errors
/// 39792 when one runs already.
pub(crate) fn start_running(engine: &Engine, into: u64) -> Result<Running> {
    let dir = engine.data_dir().to_path_buf();
    let mut g = RUNNING.lock().unwrap_or_else(PoisonError::into_inner);
    if !g
        .get_or_insert_with(HashSet::new)
        .insert((dir.clone(), into))
    {
        return Err(invalid(format!(
            "a restore into tenant {into}, or its cancel, is running on this node; wait for it"
        )));
    }
    Ok(Running(dir, into))
}

/// Cancels tenant `into`'s unfinished restore: every unit it wrote is
/// emptied, the tenant's own catalog records from before the restore are
/// put back, and the mark goes (the module docs). The caller has the
/// operator's explicit acknowledgement.
///
/// # Errors
/// 39792 when the tenant has no unfinished restore or one runs here now;
/// a unit not led here within 30 s (retryable); the log or the store.
pub fn cancel(engine: &Engine, into: u64) -> Result<Cancelled> {
    let _run = start_running(engine, into)?;
    let m = get(engine, into)?
        .ok_or_else(|| invalid(format!("tenant {into} has no unfinished restore here")))?;
    let own = Engine::unit_of_tenant(into);
    let mut units: Vec<UnitId> = m.units.iter().map(|u| UnitId(*u)).collect();
    if !units.contains(&own) {
        units.push(own);
    }
    let logged: Vec<UnitId> = units
        .iter()
        .copied()
        .filter(|u| through_log(engine, *u))
        .collect();
    lead_here(engine, &logged, Duration::from_secs(30))?;
    // Shard units and partition groups first, the tenant's own unit last:
    // its mark goes in the last entry, so a stop half-way leaves it.
    for u in units.iter().filter(|u| **u != own) {
        let r = sprig_engine::shards::unit_data_range(*u);
        let end = r.end.clone().unwrap_or_default();
        if logged.contains(u) {
            let mut p = Payload::new();
            p.delete_range(Cf::Data, &r.start, &end);
            propose(engine, *u, p)?;
        } else {
            let mut b = StoreBatch::new();
            b.delete_range(Cf::Data, r.start.clone(), end);
            raw(engine, &b)?;
        }
    }
    let kept = prior_range(into);
    let saved = scan(engine, &kept)?;
    let data = sprig_engine::shards::unit_data_range(own);
    let splits = sprig_engine::shards::split_states_range(own);
    let kept_end = kept.end.clone().unwrap_or_default();
    // The tenant's own unit: its data and split states removed, its kept
    // catalog records put back (in entries of about ENTRY_BYTES), then the
    // kept copies and the mark removed, in the last entry.
    let mut w = Writer::new(engine, own, logged.contains(&own));
    for r in [&data, &splits] {
        w.delete_range(&r.start, r.end.as_deref().unwrap_or_default());
    }
    // At a timestamp of now, above the restored versions the range delete
    // covers: version GC keeps them (SE2152, `crate::restore::Restamp`).
    let at = engine.txn_shared().now();
    let mut stamp = crate::restore::Restamp::new(at);
    for (k, v) in &saved {
        if let Some(sk) = stamp.key(&k[kept.start.len()..], v) {
            w.put(&sk, v)?;
        }
    }
    w.delete_range(&kept.start, &kept_end);
    w.delete(&unit_key(into));
    w.flush()?;
    // Read views opened from now on see the records put back.
    engine.txn_shared().observe(at);
    if read(engine, &node_key(into))?.is_some() {
        let mut b = StoreBatch::new();
        b.delete(Cf::Data, node_key(into));
        raw(engine, &b)?;
    }
    Ok(Cancelled {
        into,
        tenant: m.tenant,
        units: units.iter().map(|u| u.0).collect(),
        prior_records: saved.len() as u64,
        started_ms: m.started_ms,
    })
}

/// Writes to one unit: through its log in entries of about
/// [`ENTRY_BYTES`], or raw and synced.
struct Writer<'a> {
    engine: &'a Engine,
    unit: UnitId,
    through: bool,
    p: Payload,
    b: StoreBatch,
    bytes: usize,
}

impl<'a> Writer<'a> {
    fn new(engine: &'a Engine, unit: UnitId, through: bool) -> Self {
        Self {
            engine,
            unit,
            through,
            p: Payload::new(),
            b: StoreBatch::new(),
            bytes: 0,
        }
    }

    fn put(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
        if self.through {
            self.p.put(Cf::Data, k, v);
        } else {
            self.b.put(Cf::Data, k.to_vec(), v.to_vec());
        }
        self.bytes += k.len() + v.len();
        if self.bytes >= ENTRY_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn delete(&mut self, k: &[u8]) {
        if self.through {
            self.p.delete(Cf::Data, k);
        } else {
            self.b.delete(Cf::Data, k.to_vec());
        }
    }

    fn delete_range(&mut self, start: &[u8], end: &[u8]) {
        if self.through {
            self.p.delete_range(Cf::Data, start, end);
        } else {
            self.b.delete_range(Cf::Data, start.to_vec(), end.to_vec());
        }
    }

    fn flush(&mut self) -> Result<()> {
        self.bytes = 0;
        if self.through {
            if self.p.is_empty() {
                return Ok(());
            }
            propose(
                self.engine,
                self.unit,
                std::mem::replace(&mut self.p, Payload::new()),
            )
        } else {
            raw(
                self.engine,
                &std::mem::replace(&mut self.b, StoreBatch::new()),
            )
        }
    }
}
