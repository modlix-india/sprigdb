//! Clock monitoring: this node's wall-clock offset from the other nodes.
//!
//! ```text
//! every 5 s, for each other node with a ready gateway:
//!   t0 := now; GET http://<its http>/admin/v1/engine/clock → its time t1;
//!   t3 := now; offset := t1 - (t0 + t3) / 2, uncertainty (t3 - t0) / 2
//!   per peer, the median of its last 5 offsets
//! this node's offset := the median of the peers' offsets (when this
//!   node's clock is off, every peer sees it off the same way)
//! sprig_node_clock_offset_seconds := |that|
//! above 50% of replication.max_offset_ms: warn (ClockOffsetHigh alert)
//! above 80% against a majority of the peers: lead nothing (hand every
//!   unit away, never ask for leadership) until back under 50%
//! across DCs (SPRIGDB_ENGINE_MULTI_DC, SE2100): the peers are every DC's
//!   running nodes from their global records, not this DC's registrations;
//!   per peer DC, the median of its nodes' offsets is
//!   sprig_node_clock_offset_dc_seconds{dc, peer_dc}, and the warning names
//!   the DC pair (SprigClockOffsetHighAcrossDcs); the stop below still
//!   counts a majority of all peers, every DC's
//! out of bounds (as above) while replication.global_snapshot is on:
//!   also serve nothing (sprig_node_clock_not_serving 1) until back under
//!   50% or the setting is off; looked at every round, even one with no
//!   peer answering
//! ```
//!
//! **Not serving (N2 M12 step 8, N2P-4, SE1610).** Reads at one timestamp
//! across nodes (`UnitPeer`) are right only while every node's clock is
//! within `replication.max_offset_ms`, so with `replication.global_snapshot`
//! on a node out of bounds stops serving rather than exiting (a restart loop
//! under Kubernetes would not fix a clock): new statements are refused with
//! 38702 `ER_SPRIG_CLOCK_OFFSET` at admission ([`check_serving`], called by
//! `limits`; a `ROLLBACK` still passes), sessions close at their next
//! command (`CloseReason::ClockOffset`, marked by `forward::watch`; inside a
//! transaction too, which rolls back; never mid-commit), `UnitPeer` reads
//! for other nodes are refused (retryable: the reader looks for the unit's
//! new leader), and leaderships go as above. The other protocols (SE1820):
//! Kafka requests naming an engine topic get `NOT_LEADER_OR_FOLLOWER`
//! (`kafka::engine`), AMQP connections served here are closed with
//! `CONNECTION_FORCED` (`amqp`), and reader logins (`<db>@replica`, MySQL and
//! Redis) are sent to another copy at login (`forward::serves_readers`). The
//! process keeps running and serves again under 50%. With the setting off
//! nothing changes: the node only leads nothing, as before M12.
//!
//! `SPRIGDB_TEST_CLOCK_OFFSET_MS` (test clusters only: honoured with
//! `SPRIGDB_ENGINE_INSECURE_CLUSTER=true`, SE1606) moves this node's whole
//! clock: the engine's hybrid clock takes it
//! (`sprig_engine::txn::hlc::test_clock_offset_ms`) and so does the time the
//! watch reads, reports to others and compares their answers with, so the
//! node looks to its peers as a node with a wrong clock would.
//!
//! `SPRIGDB_ENGINE_CLOCK_SKEW_FILE` (fault tests only) names a file holding a
//! number of milliseconds added to this node's clock as the watch reads it
//! (what it reports to others and what it compares their answers with),
//! read at every use: the watch then behaves as with a real clock error
//! (the engine's own time and the HLC are not changed).

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use sprig_common::{SprigCode, SprigError};
use sprig_meta::{ListOpts, MetaStore, Record, Versioned};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use super::nodes;

/// `replication.max_offset_ms`.
pub static MAX_OFFSET_MS: Setting<u64> = Setting {
    key: "replication.max_offset_ms",
    default: 250,
    scopes: Scopes::PROCESS,
    hard: HardBounds::range(10, 10_000),
    apply: Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "Largest clock offset between nodes; above half a node warns, above 80% it leads nothing (and, with replication.global_snapshot on, serves nothing: 38702) until back under half",
};
sprig_settings::register!(MAX_OFFSET_MS);

/// The node-local route that tells this node's clock.
pub const CLOCK_PATH: &str = "/admin/v1/engine/clock";
/// Fault tests only: a file with milliseconds added to the reported time.
pub const SKEW_FILE_VAR: &str = "SPRIGDB_ENGINE_CLOCK_SKEW_FILE";

/// The system clock in microseconds, moved by the test clock offset (the
/// same one the engine's hybrid clock takes).
fn unix_us() -> i64 {
    let us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
    us.saturating_add(sprig_engine::txn::hlc::test_clock_offset_ms().saturating_mul(1000))
}

fn skew_us() -> i64 {
    let Ok(path) = std::env::var(SKEW_FILE_VAR) else {
        return 0;
    };
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse::<f64>().ok())
        .map_or(0, |ms| {
            #[allow(clippy::cast_possible_truncation)]
            let us = (ms * 1000.0) as i64;
            us
        })
}

/// The route's answer: this node's Raft id and its time.
#[must_use]
pub fn report() -> serde_json::Value {
    serde_json::json!({"node": nodes::me(), "unix_us": local_us()})
}

/// This node's clock as it reads it (with the fault-test skew).
fn local_us() -> i64 {
    unix_us() + skew_us()
}

/// Whether this node serves nothing now (its clock, with
/// `replication.global_snapshot` on).
static NOT_SERVING: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
thread_local! {
    /// Tests: [`not_serving`]'s answer on this thread, in place of the node's.
    static FORCED: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Whether this node serves nothing now: its clock is out of bounds while
/// `replication.global_snapshot` is on. One relaxed load: statement
/// admission asks it every time.
#[must_use]
pub fn not_serving() -> bool {
    #[cfg(test)]
    if let Some(v) = FORCED.with(std::cell::Cell::get) {
        return v;
    }
    NOT_SERVING.load(Ordering::Relaxed)
}

/// Tests: makes [`not_serving`] answer `v` on this thread (`None`: the
/// node's own state again).
#[cfg(test)]
pub(crate) fn force_not_serving(v: Option<bool>) {
    FORCED.with(|c| c.set(v));
}

/// The refusal while this node serves nothing (38702, retryable).
#[must_use]
pub fn refusal() -> SprigError {
    SprigError::new(
        SprigCode::ClockOffset,
        "this node's clock is off from the other nodes' by more than the allowed offset \
         (replication.max_offset_ms), so it serves nothing until its clock is back; \
         reconnect through another node and retry",
    )
}

/// `Err(38702)` while this node serves nothing, counted in
/// `sprig_node_clock_refused_total` under `what` (`statement`,
/// `unit_peer`, `kafka`).
///
/// # Errors
/// [`refusal`], while [`not_serving`].
pub fn check_serving(what: &'static str) -> sprig_common::Result<()> {
    if !not_serving() {
        return Ok(());
    }
    metrics::counter!("sprig_node_clock_refused_total", "what" => what).increment(1);
    Err(refusal())
}

/// One round's conclusion about this node's clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Verdict {
    /// This node's offset (µs; positive: ahead of the others).
    pub offset_us: i64,
    /// Beyond half the bound: warn.
    pub high: bool,
    /// Out of bounds: lead nothing (and, with `replication.global_snapshot`
    /// on, serve nothing). Entered beyond 80% of the bound against a
    /// majority of the peers; left under half the bound.
    pub bad: bool,
}

/// What a round concludes from the peers' offsets (µs) with the bound
/// `max_us`, given whether the node was out of bounds after the last one
/// (the hysteresis: in at 80% against a majority, out under 50%).
#[must_use]
pub fn verdict(peer_offsets: &[i64], max_us: i64, was_bad: bool) -> Verdict {
    let (mine, beyond) = judge(peer_offsets, max_us * 8 / 10);
    let high = mine.abs() > max_us / 2;
    Verdict {
        offset_us: mine,
        high,
        bad: if was_bad { high } else { beyond },
    }
}

/// Whether a node out of bounds (`bad`) stops serving: only with
/// `replication.global_snapshot` on. Off, it only leads nothing.
#[must_use]
pub const fn stops_serving(bad: bool, global_snapshot: bool) -> bool {
    bad && global_snapshot
}

/// `replication.global_snapshot` as the engine's switch takes it:
/// `SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on|off` first, then the setting (the same
/// rule as `unit_peer::start`).
fn global_snapshot_on() -> bool {
    let env = std::env::var(crate::unit_peer::GLOBAL_SNAPSHOT_VAR).ok();
    match env.as_deref().map(str::trim) {
        Some(v) if v.eq_ignore_ascii_case("on") || v == "1" || v.eq_ignore_ascii_case("true") => {
            true
        }
        Some(v) if v.eq_ignore_ascii_case("off") || v == "0" || v.eq_ignore_ascii_case("false") => {
            false
        }
        _ => super::setting(&crate::unit_peer::GLOBAL_SNAPSHOT),
    }
}

/// Sets whether this node serves nothing; logs and says whether it changed.
fn set_not_serving(stop: bool, offset_us: i64, max_us: i64) -> bool {
    metrics::gauge!("sprig_node_clock_not_serving").set(if stop { 1.0 } else { 0.0 });
    if NOT_SERVING.swap(stop, Ordering::Relaxed) == stop {
        return false;
    }
    if stop {
        tracing::error!(
            offset_ms = offset_us / 1000,
            max_offset_ms = max_us / 1000,
            "this node's clock is beyond 80% of the allowed offset and replication.global_snapshot is on: \
             it serves nothing (new statements and UnitPeer reads get 38702, sessions close at their next \
             statement) and leads no units until its clock is back under half the allowed offset"
        );
    } else {
        tracing::warn!(
            offset_ms = offset_us / 1000,
            max_offset_ms = max_us / 1000,
            clock_bad = nodes::clock_bad(),
            "this node serves statements again: its clock is back under half the allowed offset, \
             or replication.global_snapshot is off"
        );
    }
    true
}

/// Offsets seen per peer, newest last.
static SAMPLES: Mutex<BTreeMap<u64, VecDeque<i64>>> = Mutex::new(BTreeMap::new());

fn median(v: &mut [i64]) -> Option<i64> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    Some(v[v.len() / 2])
}

/// What one round concludes from the peers' offsets (µs, each peer's time
/// minus this node's): this node's offset, and whether a majority of the
/// peers find it beyond `bad_us`.
#[must_use]
pub fn judge(peer_offsets: &[i64], bad_us: i64) -> (i64, bool) {
    let mut v = peer_offsets.to_vec();
    let Some(m) = median(&mut v) else {
        return (0, false);
    };
    // A peer `p` ahead of us by `o` means we are behind by `o`: our offset
    // is `-o`.
    let mine = -m;
    let beyond = peer_offsets
        .iter()
        .filter(|o| o.signum() == m.signum() && o.abs() > bad_us)
        .count();
    (mine, beyond * 2 > peer_offsets.len())
}

/// Other nodes' HTTP endpoints and DCs: every DC's running nodes from their
/// global records with the cluster across DCs, else this DC's ready
/// registrations.
async fn peers(dc: &dyn MetaStore) -> sprig_common::Result<BTreeMap<u64, (String, String)>> {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Gw {
        state: String,
        #[serde(default)]
        addr: String,
        #[serde(default)]
        listeners: BTreeMap<String, u16>,
        #[serde(default)]
        raft_node: Option<u64>,
    }
    impl Versioned for Gw {
        const V: u32 = 1;
    }
    if super::dcs::on() {
        return Ok(super::dcs::clock_peers(nodes::me(), CLOCK_PATH)
            .into_iter()
            .map(|(id, url, dc)| (id, (url, dc)))
            .collect());
    }
    let here = super::dcs::dc_of(dc);
    let me = nodes::me();
    let prefix = dc.tier().key("gateways/")?;
    let page = dc
        .list(
            &prefix,
            ListOpts {
                limit: 10_000,
                ..ListOpts::default()
            },
        )
        .await?;
    Ok(page
        .kvs
        .iter()
        .filter_map(|kv| Record::<Gw>::decode(&kv.value).ok())
        .filter(|g| g.body.state == "ready")
        .filter_map(|g| {
            let id = g.body.raft_node?;
            let port = g.body.listeners.get("http")?;
            (id != me).then(|| {
                (
                    id,
                    (
                        format!("http://{}:{port}{CLOCK_PATH}", g.body.addr),
                        here.clone(),
                    ),
                )
            })
        })
        .collect())
}

type HttpClient = Client<HttpConnector, Empty<Bytes>>;

async fn probe(client: &HttpClient, url: &str) -> Option<i64> {
    let uri: hyper::Uri = url.parse().ok()?;
    let t0 = local_us();
    let res = tokio::time::timeout(Duration::from_secs(2), client.get(uri))
        .await
        .ok()?
        .ok()?;
    let body = tokio::time::timeout(Duration::from_secs(2), res.into_body().collect())
        .await
        .ok()?
        .ok()?
        .to_bytes();
    let t3 = local_us();
    let v: serde_json::Value = serde_json::from_slice(&body).ok()?;
    let t1 = v.get("unix_us")?.as_i64()?;
    // A round trip slower than 200 ms says little about the offset.
    if t3 - t0 > 200_000 {
        return None;
    }
    Some(t1 - i64::midpoint(t0, t3))
}

pub(super) fn start(dc: std::sync::Arc<dyn MetaStore>, stop: sprig_common::CancellationToken) {
    // Read (and log) a test clock offset at start rather than at the first
    // timestamp.
    let _ = sprig_engine::txn::hlc::test_clock_offset_ms();
    tokio::spawn(async move {
        let mut http = HttpConnector::new();
        http.set_connect_timeout(Some(Duration::from_secs(1)));
        let client: HttpClient = Client::builder(TokioExecutor::new()).build(http);
        let mut endpoints: BTreeMap<u64, (String, String)> = BTreeMap::new();
        let here = super::dcs::dc_of(dc.as_ref());
        let mut listed: Option<Instant> = None;
        let mut warned: Option<Instant> = None;
        let mut warned_dcs: BTreeMap<String, Instant> = BTreeMap::new();
        let mut last_us = 0i64;
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
            if listed.is_none_or(|t| t.elapsed() >= Duration::from_secs(30)) {
                if let Ok(p) = peers(dc.as_ref()).await {
                    endpoints = p;
                }
                listed = Some(Instant::now());
            }
            let mut offsets = Vec::new();
            let mut by_dc: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
            for (id, (url, peer_dc)) in &endpoints {
                let Some(o) = probe(&client, url).await else {
                    continue;
                };
                let mut s = SAMPLES.lock().unwrap_or_else(PoisonError::into_inner);
                let q = s.entry(*id).or_default();
                q.push_back(o);
                while q.len() > 5 {
                    q.pop_front();
                }
                let mut v: Vec<i64> = q.iter().copied().collect();
                if let Some(m) = median(&mut v) {
                    offsets.push(m);
                    by_dc.entry(peer_dc.as_str()).or_default().push(m);
                }
            }
            let max_us = i64::try_from(super::setting(&MAX_OFFSET_MS)).unwrap_or(250) * 1000;
            if super::dcs::on() {
                judge_dcs(&here, &by_dc, max_us, &mut warned_dcs);
            }
            if !offsets.is_empty() {
                last_us = judge_round(&offsets, max_us, &mut warned);
            }
            // Every round, so the setting turned on or off takes effect
            // even while no peer answers.
            let stop = stops_serving(nodes::clock_bad(), global_snapshot_on());
            set_not_serving(stop, last_us, max_us);
        }
    });
}

/// Per peer DC, this node's offset against that DC's nodes (µs): the median
/// of their offsets, negated as in [`judge`].
#[must_use]
pub fn offsets_by_dc(by_dc: &BTreeMap<&str, Vec<i64>>) -> BTreeMap<String, i64> {
    by_dc
        .iter()
        .filter_map(|(dc, v)| {
            let mut v = v.clone();
            median(&mut v).map(|m| ((*dc).to_owned(), -m))
        })
        .collect()
}

/// Across DCs: the gauge per DC pair, and a warning naming the pair whose
/// offset is above half the bound (at most once a minute per pair).
fn judge_dcs(
    here: &str,
    by_dc: &BTreeMap<&str, Vec<i64>>,
    max_us: i64,
    warned: &mut BTreeMap<String, Instant>,
) {
    for (peer_dc, mine) in offsets_by_dc(by_dc) {
        #[allow(clippy::cast_precision_loss)]
        let secs = mine.abs() as f64 / 1e6;
        metrics::gauge!("sprig_node_clock_offset_dc_seconds", "dc" => here.to_owned(), "peer_dc" => peer_dc.clone())
            .set(secs);
        if mine.abs() * 2 > max_us
            && warned
                .get(&peer_dc)
                .is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
        {
            warned.insert(peer_dc.clone(), Instant::now());
            tracing::warn!(
                dc = here,
                peer_dc = %peer_dc,
                offset_ms = mine / 1000,
                max_offset_ms = max_us / 1000,
                "this node's clock is off from another DC's nodes by more than half the allowed offset; check time sync between the two DCs"
            );
        }
    }
}

/// One round with answers: the gauge, the warning, and whether the node is
/// out of bounds. Returns this node's offset (µs).
fn judge_round(offsets: &[i64], max_us: i64, warned: &mut Option<Instant>) -> i64 {
    let Verdict {
        offset_us: mine,
        high,
        bad,
    } = verdict(offsets, max_us, nodes::clock_bad());
    #[allow(clippy::cast_precision_loss)]
    let secs = mine.abs() as f64 / 1e6;
    metrics::gauge!("sprig_node_clock_offset_seconds").set(secs);
    if high && warned.is_none_or(|t| t.elapsed() >= Duration::from_secs(60)) {
        *warned = Some(Instant::now());
        tracing::warn!(
            offset_ms = mine / 1000,
            max_offset_ms = max_us / 1000,
            "this node's clock is off from the other nodes' by more than half the allowed offset; check its time sync"
        );
    }
    // Out of bounds against a majority: lead nothing. Back in
    // under half the bound: lead again.
    if nodes::set_clock_bad(bad) {
        if bad {
            tracing::error!(
                offset_ms = mine / 1000,
                max_offset_ms = max_us / 1000,
                "this node's clock is beyond 80% of the allowed offset: it leads no units until its clock is back"
            );
        } else {
            tracing::warn!(
                offset_ms = mine / 1000,
                "this node's clock is back within bounds: it leads units again"
            );
        }
    }
    mine
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_watch_reads_the_engines_test_clock_offset() {
        // Whatever this process's offset is (none in unit tests), the time
        // the watch reads and reports is the system clock moved by it, as
        // the engine's hybrid clock is.
        let off_us = sprig_engine::txn::hlc::test_clock_offset_ms() * 1000;
        let sys_us = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros(),
        )
        .unwrap();
        assert!((unix_us() - (sys_us + off_us)).abs() < 1_000_000);
        let engine_ms = i64::try_from(sprig_engine::txn::hlc::Clock::now_ms(
            &sprig_engine::txn::hlc::SystemClock,
        ))
        .unwrap();
        assert!((unix_us() / 1000 - engine_ms).abs() < 1_000);
    }

    /// The default bound, 250 ms, in µs: 80% is 200 ms, half 125 ms.
    const MAX: i64 = 250_000;

    #[test]
    fn offsets_are_judged_per_dc_and_the_stop_counts_every_dcs_peers() {
        // Peers' offsets (their time minus ours), by their DC: this node is
        // 150 ms behind dc-b's nodes and on time with dc-a's.
        let by_dc: BTreeMap<&str, Vec<i64>> = BTreeMap::from([
            ("dc-a", vec![1_000, -2_000]),
            ("dc-b", vec![150_000, 140_000, 160_000]),
        ]);
        let per = offsets_by_dc(&by_dc);
        assert_eq!(per["dc-b"], -150_000);
        assert!(per["dc-a"].abs() <= 2_000);
        // SE1610's stop counts a majority of all peers: 3 of 5 beyond 80%
        // of a 150 ms bound (120 ms) is a majority across both DCs.
        let all: Vec<i64> = by_dc.values().flatten().copied().collect();
        assert!(judge(&all, 120_000).1);
        // dc-b alone (3 of 5) decides; two of five would not.
        assert!(!judge(&[1_000, -2_000, 1_500, 150_000, 140_000], 120_000).1);
    }

    #[test]
    fn a_node_stops_beyond_80_percent_against_a_majority() {
        // Both peers find this node 201 ms ahead: out of bounds.
        let v = verdict(&[-201_000, -201_500], MAX, false);
        // Of two peers the median is the upper one (-201 ms).
        assert_eq!(v.offset_us, 201_000);
        assert!(v.high && v.bad);
        assert!(stops_serving(v.bad, true));
        // 199 ms: warned about, still serving.
        let v = verdict(&[-199_000, -199_000], MAX, false);
        assert!(v.high && !v.bad);
        assert!(!stops_serving(v.bad, true));
        // Behind by as much counts the same.
        assert!(verdict(&[260_000, 255_000, 270_000], MAX, false).bad);
        // One peer of three far off is that peer's clock, not this node's.
        let v = verdict(&[-300_000, -1_000, 2_000], MAX, false);
        assert!(!v.bad && !v.high);
        // One of two beyond is not a majority.
        assert!(!verdict(&[-300_000, -100_000], MAX, false).bad);
    }

    #[test]
    fn a_stopped_node_serves_again_only_under_half_the_bound() {
        // Stopped: 150 ms (60%) keeps it stopped.
        let v = verdict(&[-150_000, -150_000], MAX, true);
        assert!(v.bad);
        assert!(stops_serving(v.bad, true));
        // 120 ms (48%): serves again.
        let v = verdict(&[-120_000, -120_000], MAX, true);
        assert!(!v.bad);
        assert!(!stops_serving(v.bad, true));
        // Not stopped: 150 ms doesn't stop it (in only at 80%).
        assert!(!verdict(&[-150_000, -150_000], MAX, false).bad);
        // A smaller bound moves both lines: 100 ms of 100 ms stops it.
        assert!(verdict(&[-100_000, -100_000], 100_000, false).bad);
        assert!(!verdict(&[-49_000, -49_000], 100_000, true).bad);
    }

    #[test]
    fn with_global_snapshot_off_an_out_of_bounds_node_still_serves() {
        assert!(!stops_serving(true, false));
        assert!(!stops_serving(false, false));
        assert!(!stops_serving(false, true));
        assert!(stops_serving(true, true));
    }

    #[test]
    fn a_node_that_serves_nothing_refuses_with_38702() {
        force_not_serving(Some(true));
        let e = check_serving("statement").unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::ClockOffset));
        assert_eq!(e.protocol().mysql_errno, 38702);
        assert!(e.retryable);
        // UnitPeer's answer: retryable UNAVAILABLE, so a reader on another
        // node looks for the unit's new leader.
        let st = sprig_api::status::to_status(&check_serving("unit_peer").unwrap_err());
        assert_eq!(st.code(), tonic::Code::Unavailable);
        assert_eq!(
            sprig_api::status::from_status(&st).code(),
            Some(SprigCode::ClockOffset)
        );
        force_not_serving(Some(false));
        assert!(check_serving("statement").is_ok());
        force_not_serving(None);
    }

    #[test]
    fn a_majority_beyond_the_bound_judges_this_node_off() {
        // Every peer is 300 ms ahead: this node is 300 ms behind.
        let (mine, beyond) = judge(&[300_000, 301_000, 299_000, 300_500], 200_000);
        assert_eq!(mine, -300_500);
        assert!(beyond);
        // One peer off (its own clock): not this node's problem.
        let (mine, beyond) = judge(&[300_000, 1_000, -2_000, 500], 200_000);
        assert!(mine.abs() < 10_000);
        assert!(!beyond);
        assert_eq!(judge(&[], 200_000), (0, false));
    }
}
