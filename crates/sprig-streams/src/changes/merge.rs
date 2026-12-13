//! The per-tenant merge (N2 M17 step 3; LLD 38, SE1680–SE1682): one change
//! feed for a tenant whose data lives in several units (its own unit and its
//! shard units), in commit order with transactions whole.
//!
//! ```text
//! inputs: a reader on each of the tenant's units holding changes (its own
//!   unit, its shard units: partition groups carry stream appends only),
//!   picked up as splits give birth to new ones
//! each input's frontier: no change at or below it will still come from it
//!   - at the end of its log: the unit's resolved timestamp, which counts
//!     the closed timestamps its leaders wrote in its log (SE2006): every
//!     commit at or below one is in an earlier entry, whoever leads the
//!     unit later. A unit this node doesn't replicate is raised to the
//!     node's visible timestamp (taken before the read) once its log has
//!     seen every entry proposed when that was taken (a commit is visible
//!     from the overlay before its entry reaches the change log: SE1948)
//!   - while changes wait, each replicated input behind the newest of them
//!     is asked to close at or above it ([`Engine::want_closed`]: its
//!     leader writes a closed timestamp; a replica that doesn't lead it
//!     asks the leader), so an idle unit holds the feed back for about one
//!     round of its log, on any replica. Raising a led unit to the node's
//!     visible timestamp instead (SE1680) was unsound once the leadership
//!     moved to a node whose clock was behind it (SE1950)
//!   - never past a late record ahead of the unit's reader, nor past an
//!     open prepare record's floor (SE2040): a participant's part of a
//!     commit across units lands in its unit's log when it is resolved,
//!     which can be after later commits there (a resolver's, or a
//!     restart's recovery's). Both come from the change log, for the
//!     reader's place: the store's prepare records say what is open now,
//!     not where the reader is (a reader behind, or one between the
//!     store's apply and the change log's, let the bound pass the part,
//!     which was then left out: a transfer came half in a stream)
//! merge key (cts, unit, txn, seq); a change is emitted once every input's
//!   frontier is at or past its cts. A commit across units has one cts on
//!   every unit, so its parts come out together
//! ownership (N2P-14): a split's source holds its span's changes up to the
//!   cutover's cut_ts, each target from it on; a change of a retired span
//!   after its cut is dropped (none should exist: the fence refuses them);
//!   a shard unit whose whole span retired holds the frontier back no more
//!   once its log holds every entry applied (SE1947)
//! keys: a shard unit's changes are given back under shard 0 (the table, not
//!   its shards: SE586's physical keys become logical)
//! ```
//!
//! A resume after a merge key reads each unit from a place before that key's
//! timestamp ([`ChangeLog::place_at`]) and leaves out every change at or
//! below the key: every unit's changes after the key have larger keys, so no
//! per-unit position is needed. A one-unit tenant's merge is its own log and
//! never waits. If the frontier doesn't move for [`MergeConfig::stall`]
//! while changes wait, [`Batch::stalled`] names the unit holding it
//! (application streams end with 39803 and resume from their token).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use sprig_common::Result;
use sprig_engine::keys::KeyRange;
use sprig_engine::{Engine, UnitId};

use super::record::{Change, Pos};
use super::{ChangeLog, Reader};

/// A change's place in the merged feed: commit timestamp, then unit, then
/// its log entry and place in it. Ordered in that order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct MergeKey {
    /// The commit timestamp.
    pub cts: u64,
    /// The unit whose log holds the change.
    pub unit: u64,
    /// The log entry (the transaction's place in the unit's log).
    pub txn: u64,
    /// The change's place in the entry.
    pub seq: u32,
}

impl MergeKey {
    /// The key's bytes (`cts | unit | txn | seq`, big-endian), for tokens.
    #[must_use]
    pub fn encode(&self) -> [u8; 28] {
        let mut b = [0u8; 28];
        b[..8].copy_from_slice(&self.cts.to_be_bytes());
        b[8..16].copy_from_slice(&self.unit.to_be_bytes());
        b[16..24].copy_from_slice(&self.txn.to_be_bytes());
        b[24..].copy_from_slice(&self.seq.to_be_bytes());
        b
    }

    /// A key from [`MergeKey::encode`]'s bytes.
    #[must_use]
    pub fn decode(b: &[u8]) -> Option<MergeKey> {
        if b.len() != 28 {
            return None;
        }
        Some(MergeKey {
            cts: u64::from_be_bytes(b[..8].try_into().ok()?),
            unit: u64::from_be_bytes(b[8..16].try_into().ok()?),
            txn: u64::from_be_bytes(b[16..24].try_into().ok()?),
            seq: u32::from_be_bytes(b[24..].try_into().ok()?),
        })
    }
}

/// One change of the merged feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Merged {
    /// Its place.
    pub key: MergeKey,
    /// The change, its key under shard 0 when a shard unit holds it.
    pub change: Change,
}

/// Where a merge starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeStart {
    /// After everything the units hold now.
    Now,
    /// After a merge key (a resume).
    After(MergeKey),
    /// At the first change with a commit timestamp at or above this one.
    At(u64),
}

/// The merge's settings.
#[derive(Debug, Clone, Copy)]
pub struct MergeConfig {
    /// Bytes one read of a unit's log asks for.
    pub page_bytes: usize,
    /// How long the frontier may stand still while changes wait before
    /// [`Batch::stalled`] names the unit (`feed.stall_seconds`).
    pub stall: Duration,
}

impl Default for MergeConfig {
    fn default() -> Self {
        Self {
            page_bytes: 1 << 20,
            stall: Duration::from_secs(30),
        }
    }
}

/// What one [`Merge::poll`] gives.
#[derive(Debug, Default)]
pub struct Batch {
    /// Changes in merge-key order, transactions whole.
    pub changes: Vec<Merged>,
    /// No change at or below this commit timestamp will still come (the
    /// lowest frontier): a resolved-only token's timestamp.
    pub resolved: u64,
    /// The unit holding the frontier back for longer than the stall time,
    /// while changes wait.
    pub stalled: Option<u64>,
    /// Changes at or below `resolved` are still buffered (the batch stopped
    /// at its `max`): poll again before taking `resolved` as a position.
    pub more: bool,
}

/// One unit's input.
struct Input {
    reader: Reader,
    /// No change at or below this will still come from the unit.
    frontier: u64,
    /// The unit's log held open prepare records at the last read: no
    /// closed timestamp is asked of it (its leader writes none then).
    held: bool,
    /// Spans the unit gave up at splits: (cut timestamp, ranges).
    retired: Vec<(u64, Vec<KeyRange>)>,
    /// The units those splits gave birth to.
    born: Vec<Vec<u64>>,
    shard_unit: bool,
    /// A shard unit whose whole span retired, seen so on an earlier poll.
    gone: bool,
}

/// Whether `inp` is a shard unit whose whole span retired here.
fn inp_whole(inp: &Input) -> bool {
    inp.shard_unit && !inp.retired.is_empty()
}

/// The merged feed of one tenant; see the module docs.
pub struct Merge {
    log: ChangeLog,
    tenant: u64,
    cfg: MergeConfig,
    start: MergeStart,
    inputs: BTreeMap<u64, Input>,
    buffer: BTreeMap<MergeKey, Change>,
    /// The last key emitted (changes at or below it are left out).
    after: Option<MergeKey>,
    resolved: u64,
    moved_at: Instant,
}

impl std::fmt::Debug for Merge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Merge")
            .field("tenant", &self.tenant)
            .field("units", &self.inputs.keys().collect::<Vec<_>>())
            .field("after", &self.after)
            .finish_non_exhaustive()
    }
}

/// The tenant's units that hold changes on `log`'s engine: its own unit and
/// its shard units, in id order.
pub(crate) fn change_units(log: &ChangeLog, tenant: u64) -> Vec<u64> {
    let own = sprig_engine::Engine::unit_of_tenant(tenant).0;
    let mut out: Vec<u64> = log
        .engine()
        .units()
        .into_iter()
        .map(|(u, _)| u)
        .filter(|u| {
            u.0 == own || sprig_engine::shards::shard_of_unit(*u).is_some_and(|(t, _)| t == tenant)
        })
        .map(|u| u.0)
        .collect();
    if !out.contains(&own) {
        out.push(own);
    }
    out.sort_unstable();
    out
}

impl Merge {
    /// A merge of `tenant`'s units on `log`'s engine from `start`.
    ///
    /// # Errors
    /// A unit's log no longer holds the changes after the start (history
    /// lost).
    pub fn new(log: &ChangeLog, tenant: u64, start: MergeStart, cfg: MergeConfig) -> Result<Merge> {
        let mut m = Merge {
            log: log.clone(),
            tenant,
            cfg,
            start,
            inputs: BTreeMap::new(),
            buffer: BTreeMap::new(),
            after: match start {
                MergeStart::After(k) => Some(k),
                _ => None,
            },
            resolved: 0,
            moved_at: Instant::now(),
        };
        m.add_units(true)?;
        Ok(m)
    }

    /// The units read now.
    #[must_use]
    pub fn units(&self) -> Vec<u64> {
        self.inputs.keys().copied().collect()
    }

    /// Adds readers on the tenant's units not read yet: at the start, or a
    /// unit a split gave birth to since (read from its oldest change: its
    /// log starts after its birth).
    fn add_units(&mut self, first: bool) -> Result<()> {
        for u in change_units(&self.log, self.tenant) {
            if self.inputs.contains_key(&u) {
                continue;
            }
            let (pos, hold_ts) = if first {
                match self.start {
                    MergeStart::Now => (self.log.head(u).0, None),
                    MergeStart::After(k) => (self.log.place_at(u, k.cts), Some(k.cts)),
                    MergeStart::At(t) => (self.log.place_at(u, t), Some(t)),
                }
            } else {
                (self.log.oldest(u), Some(self.resolved))
            };
            let reader = self.log.reader(u, pos, hold_ts)?;
            self.inputs.insert(
                u,
                Input {
                    reader,
                    frontier: 0,
                    held: false,
                    retired: Vec::new(),
                    born: Vec::new(),
                    shard_unit: sprig_engine::shards::shard_of_unit(UnitId(u)).is_some(),
                    gone: false,
                },
            );
        }
        Ok(())
    }

    /// Whether a change of an input is left out: at or below the resume
    /// point, before the start time, or in a span its unit gave up before.
    fn left_out(&self, inp: &Input, key: &MergeKey, c: &Change) -> bool {
        if self.after.is_some_and(|a| *key <= a) {
            return true;
        }
        if let MergeStart::At(t) = self.start
            && c.cts < t
        {
            return true;
        }
        inp.retired
            .iter()
            .any(|(cut, ranges)| c.cts > *cut && ranges.iter().any(|r| r.contains(&c.key)))
    }

    /// Reads every input to the end of its log (or up to `budget` changes
    /// buffered), then emits up to `max` changes at or below the lowest
    /// frontier.
    ///
    /// # Errors
    /// A unit's log failed, or no longer holds the changes after a
    /// reader's place.
    pub fn poll(&mut self, max: usize) -> Result<Batch> {
        self.add_units(false)?;
        let engine = self.log.engine().clone();
        let budget = max.max(1) * 4;
        let units: Vec<u64> = self.inputs.keys().copied().collect();
        for u in units {
            // Taken before the read: every commit at or below it is applied.
            let visible = engine.txn_shared().visible_ts().0;
            // Read after it: every commit at or below `visible` has an
            // index at or below this (SE1948).
            let proposed = engine.consensus().proposed_index(UnitId(u));
            // A replicated unit's frontier comes from its log alone (its
            // closed timestamps, SE2006); only a unit no other node can
            // lead takes this node's visible timestamp.
            let raises = !engine.is_replicated_unit(UnitId(u));
            let states: Vec<_> = engine
                .split_states(UnitId(u))
                .into_iter()
                .filter(|s| s.phase == sprig_engine::shards::Phase::Retired)
                .collect();
            let retired: Vec<(u64, Vec<KeyRange>)> = states
                .iter()
                .map(|s| (s.cut_ts, s.spec.span_ranges(s.shard)))
                .collect();
            let born: Vec<Vec<u64>> = states
                .iter()
                .map(|s| s.spec.target_units().iter().map(|t| t.0).collect())
                .collect();
            // Read after the split states: the apply step publishes the
            // applied index after the split states, then hands the entries
            // to the change log.
            let applied = engine.last_applied_of(UnitId(u));
            let mut page_changes = Vec::new();
            let (end_cts, at_end, end_pos, cap, open) = {
                let Some(inp) = self.inputs.get_mut(&u) else {
                    continue;
                };
                inp.retired = retired;
                inp.born = born;
                loop {
                    let p = inp.reader.read(self.cfg.page_bytes)?;
                    page_changes.extend(p.changes);
                    if p.at_end || page_changes.len() + self.buffer.len() >= budget {
                        break (p.cts, p.at_end, p.pos.index, p.cap, p.open);
                    }
                }
            };
            let mut last = 0u64;
            for mut c in page_changes {
                let key = MergeKey {
                    cts: c.cts,
                    unit: u,
                    txn: c.index,
                    seq: c.seq,
                };
                last = last.max(c.cts);
                let inp = &self.inputs[&u];
                if self.left_out(inp, &key, &c) {
                    continue;
                }
                if inp.shard_unit {
                    c.key = sprig_engine::shards::with_shard(&c.key, 0);
                }
                self.buffer.insert(key, c);
            }
            let log_top = self.log.head(u).0.index;
            let Some(inp) = self.inputs.get_mut(&u) else {
                continue;
            };
            // A shard unit whose whole span retired (it split or merged
            // away) takes no change after its cut, and every change before
            // its cutover is in its log once the log holds every entry the
            // store applied: it holds nothing back from then on. Else a
            // node that doesn't lead it would wait on it for good (its log's
            // timestamp never moves again). Retired on an earlier poll: the
            // applied index read since covers the cutover.
            let whole = inp_whole(inp);
            let done = whole && inp.gone && at_end && !open && log_top >= applied;
            let mut f = if done {
                u64::MAX
            } else if at_end {
                // A commit is visible once it is in the overlay, before
                // its entry is applied and handed to the change log: the
                // visible timestamp counts only once the page has seen
                // every entry proposed when it was read (SE1948), and no
                // prepare record is open there (SE2040).
                if raises && !open && end_pos >= proposed {
                    end_cts.max(visible)
                } else {
                    end_cts
                }
            } else {
                last
            };
            // Never past a late record ahead of the reader's place or an
            // open prepare record's floor (SE2040).
            f = f.min(cap).max(inp.frontier);
            inp.held = open;
            inp.frontier = f;
            inp.gone = whole;
        }
        self.want_closed(&engine);
        let (bound, holder) = self.bound();
        let mut out = Vec::new();
        while out.len() < max {
            let Some((k, _)) = self.buffer.first_key_value() else {
                break;
            };
            if k.cts > bound {
                break;
            }
            let Some((k, c)) = self.buffer.pop_first() else {
                break;
            };
            self.after = Some(k);
            out.push(Merged { key: k, change: c });
        }
        Ok(self.finish(out, bound, holder))
    }

    /// The lowest frontier and the unit holding it; no further than the
    /// last bound while a unit a split gave birth to isn't read here yet.
    fn bound(&self) -> (u64, u64) {
        let low = self
            .inputs
            .iter()
            .map(|(u, i)| (i.frontier, *u))
            .min()
            .unwrap_or((0, 0));
        match self.missing_birth() {
            Some(unit) if self.resolved < low.0 => (self.resolved, unit),
            _ => low,
        }
    }

    /// A unit a split cut over on an input gave birth to, which this node
    /// doesn't hold yet (it took the source from a snapshot, or its group of
    /// the new unit hasn't started). Its changes take timestamps above the
    /// split's cut, but the cut a replica records is its own highest
    /// timestamp when it applied the cutover, which can be later than the
    /// unit's first changes (a replica rebuilt from its log), so nothing
    /// goes out until the unit's leader brings it here (SE2006: closed
    /// timestamps keep the other inputs moving, so the bound would
    /// otherwise pass its changes). A merge's target counts from the first
    /// source's cutover: the feed waits for the last one.
    fn missing_birth(&self) -> Option<u64> {
        let mut out = None;
        for inp in self.inputs.values() {
            for units in &inp.born {
                for t in units {
                    if !self.inputs.contains_key(t) {
                        out.get_or_insert(*t);
                    }
                }
            }
        }
        out
    }

    /// Asks every replicated input whose frontier is below the newest
    /// change waiting to close at or above it (SE2006). An input held by a
    /// prepare record or done is left alone.
    fn want_closed(&self, engine: &Engine) {
        let Some((newest, _)) = self.buffer.last_key_value() else {
            return;
        };
        for (u, inp) in &self.inputs {
            if inp.frontier < newest.cts && !inp.held && engine.is_replicated_unit(UnitId(*u)) {
                engine.want_closed(UnitId(*u), newest.cts);
            }
        }
    }

    /// The batch of `out`, with the lowest frontier `bound` held by unit
    /// `holder`: notes progress, and names a stalled unit.
    fn finish(&mut self, out: Vec<Merged>, bound: u64, holder: u64) -> Batch {
        if bound > self.resolved {
            self.resolved = bound;
            self.moved_at = Instant::now();
        } else if !out.is_empty() {
            self.moved_at = Instant::now();
        }
        let stalled = (!self.buffer.is_empty() && self.moved_at.elapsed() >= self.cfg.stall)
            .then_some(holder);
        let more = self
            .buffer
            .first_key_value()
            .is_some_and(|(k, _)| k.cts <= bound);
        Batch {
            changes: out,
            resolved: bound,
            stalled,
            more,
        }
    }

    /// The last key given, for a resume token.
    #[must_use]
    pub fn position(&self) -> Option<MergeKey> {
        self.after
    }

    /// Where unit `u`'s reader stands (tests and lag reports).
    #[must_use]
    pub fn unit_pos(&self, u: u64) -> Option<Pos> {
        self.inputs.get(&u).map(|i| i.reader.pos())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::time::Duration;

    use sprig_engine::keys::{self, kind};
    use sprig_engine::txn::TxnOptions;
    use sprig_engine::{Engine, UnitId};

    use super::*;
    use crate::changes::ChangeConfig;
    use crate::seg::testing::TempDir;

    const T: u64 = 7;

    fn row(shard: u32, id: u32) -> Vec<u8> {
        keys::encode(T, shard, 5, kind::PRIMARY, 0, &id.to_be_bytes(), None)
    }

    fn commit(e: &Engine, rows: &[(u32, u32)]) -> u64 {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        for (shard, id) in rows {
            t.put(row(*shard, *id), format!("v{id}").into_bytes())
                .unwrap();
        }
        let c = t.commit().unwrap();
        c.wait().unwrap();
        c.cts().0
    }

    fn settle(e: &Engine) {
        let until = std::time::Instant::now() + Duration::from_secs(10);
        for (u, _) in e.units() {
            let want = e.consensus().durable_index(u);
            while e.last_applied_of(u) < want && std::time::Instant::now() < until {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }

    fn drain(m: &mut Merge, want: usize) -> Vec<Merged> {
        let mut out = Vec::new();
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while out.len() < want && std::time::Instant::now() < until {
            out.extend(m.poll(7).unwrap().changes);
        }
        out
    }

    #[test]
    fn two_units_merge_in_commit_order_with_transactions_whole() {
        let d = TempDir::new("merge");
        let e = crate::changes::tests::engine(d.path());
        let log = ChangeLog::open(&e, d.path().join("changes"), ChangeConfig::default()).unwrap();
        let mut ctss = Vec::new();
        for i in 0..20u32 {
            // Alternate the tenant's unit and its shard 3 (a unit of its
            // own), with a commit across both every fifth time.
            let rows: Vec<(u32, u32)> = match i % 5 {
                4 => vec![(0, i), (3, i)],
                n if n % 2 == 0 => vec![(0, i)],
                _ => vec![(3, i)],
            };
            ctss.push(commit(&e, &rows));
        }
        settle(&e);
        let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
        let mut m = Merge::new(&log, T, MergeStart::At(0), MergeConfig::default()).unwrap();
        assert_eq!(m.units(), vec![T, shard.0]);
        let all = drain(&mut m, 24);
        assert_eq!(all.len(), 24, "{all:?}");
        for w in all.windows(2) {
            assert!(
                w[0].key < w[1].key,
                "out of order: {:?} then {:?}",
                w[0].key,
                w[1].key
            );
        }
        // Commit order, and the commits across units whole and together.
        let seen: Vec<u64> = all.iter().map(|c| c.key.cts).collect();
        let mut want: Vec<u64> = ctss
            .iter()
            .enumerate()
            .flat_map(|(i, c)| if i % 5 == 4 { vec![*c, *c] } else { vec![*c] })
            .collect();
        want.sort_unstable();
        assert_eq!(seen, want);
        for i in (4..20).step_by(5) {
            let both: Vec<&Merged> = all.iter().filter(|c| c.key.cts == ctss[i]).collect();
            assert_eq!(both.len(), 2);
            assert_eq!([both[0].key.unit, both[1].key.unit], [T, shard.0]);
        }
        // The shard unit's changes come back under shard 0.
        assert!(
            all.iter()
                .all(|c| c.change.key[8..12] == 0u32.to_be_bytes())
        );
        // A resume after any key gives exactly the rest.
        for at in [0usize, 5, 11, 23] {
            let k = all[at].key;
            let mut r = Merge::new(&log, T, MergeStart::After(k), MergeConfig::default()).unwrap();
            let rest = drain(&mut r, 23 - at);
            let keys: Vec<MergeKey> = rest.iter().map(|c| c.key).collect();
            let want: Vec<MergeKey> = all[at + 1..].iter().map(|c| c.key).collect();
            assert_eq!(keys, want, "resume after {at}");
            assert!(r.poll(10).unwrap().changes.is_empty());
        }
        // Later commits come through the same merge.
        let c = commit(&e, &[(3, 100), (0, 100)]);
        settle(&e);
        let more = drain(&mut m, 2);
        assert_eq!(
            more.iter().map(|c| c.key.cts).collect::<Vec<_>>(),
            vec![c, c]
        );
        assert_eq!(m.position(), Some(more[1].key));
        let _ = UnitId(T);
    }

    /// A participant's part of a commit across units that lands in its
    /// unit's log after a later commit there (a lost resolution redone by
    /// the resolver, as recovery does after a crash) comes out with the
    /// rest of its transaction, whatever page the merge reads the unit's
    /// log in (tornfix, SE2040).
    #[test]
    fn a_late_part_comes_out_with_its_transaction_at_any_page_size() {
        use sprig_engine::txn::{CrossFault, CrossStage};
        use std::sync::Arc;
        for page_bytes in [1usize, 64, 200, 1 << 20] {
            for max in [1usize, 2, 3, 7, 64] {
                let d = TempDir::new("merge-late");
                let e = crate::changes::tests::engine(d.path());
                let log =
                    ChangeLog::open(&e, d.path().join("changes"), ChangeConfig::default()).unwrap();
                let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
                commit(&e, &[(0, 1), (3, 2)]);
                settle(&e);
                // X: its commit point in the tenant's unit (two writes make it
                // the anchor). Just before X's part on the shard is proposed,
                // Y commits there (another thread, a later timestamp), so X's
                // part lands after Y in the shard's log: a late part.
                e.txn_shared().set_cross_unit_wait(true);
                let s = shard.0;
                let ey = e.clone();
                let y_at = Arc::new(std::sync::Mutex::new(0u64));
                let y_set = Arc::clone(&y_at);
                e.txn_shared()
                    .set_cross_unit_faults(Some(Arc::new(move |st| {
                        if st == CrossStage::Resolve(s) && *y_set.lock().unwrap() == 0 {
                            let ey = ey.clone();
                            let y = std::thread::spawn(move || commit(&ey, &[(3, 12)]))
                                .join()
                                .unwrap();
                            *y_set.lock().unwrap() = y;
                        }
                        CrossFault::Go
                    })));
                let x = commit(&e, &[(0, 10), (0, 14), (3, 11)]);
                e.txn_shared().set_cross_unit_faults(None);
                let y = *y_at.lock().unwrap();
                let z = commit(&e, &[(0, 13)]);
                assert!(x < y && y < z, "x {x} y {y} z {z}");
                let until = std::time::Instant::now() + Duration::from_secs(10);
                while e.txn_shared().cross_unit_open() > 0 {
                    e.resolve_cross_unit();
                    assert!(std::time::Instant::now() < until, "X never finished");
                    std::thread::sleep(Duration::from_millis(2));
                }
                settle(&e);
                // The shard's log holds X's part after Y's (else this tests
                // nothing). Read until the part's entry reached it: `settle`
                // waits for the tenant's unit, not the shard's apply.
                let until = std::time::Instant::now() + Duration::from_secs(10);
                let order = loop {
                    let mut rd = log.reader(shard.0, Pos::default(), None).unwrap();
                    let mut order = Vec::new();
                    loop {
                        let p = rd.read(1 << 20).unwrap();
                        order.extend(p.changes.iter().map(|c| c.cts));
                        if p.at_end {
                            break;
                        }
                    }
                    if order.contains(&x) || std::time::Instant::now() >= until {
                        break order;
                    }
                    std::thread::sleep(Duration::from_millis(2));
                };
                let (iy, ix) = (
                    order.iter().position(|c| *c == y).unwrap(),
                    order.iter().position(|c| *c == x).unwrap(),
                );
                assert!(iy < ix, "X's part isn't late in the shard's log: {order:?}");
                settle(&e);
                let mut m = Merge::new(
                    &log,
                    T,
                    MergeStart::At(0),
                    MergeConfig {
                        page_bytes,
                        ..MergeConfig::default()
                    },
                )
                .unwrap();
                let mut all = Vec::new();
                let until = std::time::Instant::now() + Duration::from_secs(10);
                while all.len() < 7 && std::time::Instant::now() < until {
                    all.extend(m.poll(max).unwrap().changes);
                }
                let at_x: Vec<u64> = all
                    .iter()
                    .filter(|c| c.key.cts == x)
                    .map(|c| c.key.unit)
                    .collect();
                assert_eq!(
                    at_x,
                    vec![T, T, shard.0],
                    "page {page_bytes}, max {max}: X's changes {at_x:?} in {:?}",
                    all.iter()
                        .map(|c| (c.key.cts, c.key.unit))
                        .collect::<Vec<_>>()
                );
                assert_eq!(all.len(), 7, "page {page_bytes}, max {max}");
                for w in all.windows(2) {
                    assert!(w[0].key < w[1].key);
                }
            }
        }
    }

    #[test]
    fn merge_keys_encode_and_order() {
        let a = MergeKey {
            cts: 5,
            unit: 9,
            txn: 1,
            seq: 2,
        };
        assert_eq!(MergeKey::decode(&a.encode()), Some(a));
        let b = MergeKey {
            unit: 3,
            cts: 6,
            ..a
        };
        assert!(a < b);
        assert!(MergeKey::decode(&[0; 5]).is_none());
    }
}
