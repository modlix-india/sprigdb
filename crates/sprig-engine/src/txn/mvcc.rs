//! Reading versions: `logical key | !commit_ts`, newest first.
//!
//! A logical key must be *prefix-free* among the keys of the store: no
//! logical key is a proper prefix of another. The memcomparable encodings
//! (fixed-width integers, terminated strings) guarantee this; raw user
//! bytes must be escaped and terminated first. Then all versions of one
//! logical key are contiguous, and the first entry at or after
//! `key | !rts` is the version visible at `rts`.
//!
//! A stored value starts with a tag byte ([`keys::value`]): a put and its
//! payload, or a delete marker alone.

use bytes::Bytes;
use sprig_common::Result;

use super::hlc::Ts;
use crate::keys::{self, KeyRange};
use crate::store::{Cf, IterOpts, Read, ReadTier, SortedStore, StoreIter};
use crate::txn::Dir;

/// A committed version of one logical key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    /// Its commit timestamp.
    pub ts: Ts,
    /// The value; `None` for a delete.
    pub value: Option<Bytes>,
}

/// The stored value for `v` (`None`: delete marker), appended to `out`.
pub fn encode_value_into(out: &mut Vec<u8>, v: Option<&[u8]>) {
    match v {
        None => out.push(keys::value::DELETE),
        Some(p) => {
            out.push(keys::value::PUT);
            out.extend_from_slice(p);
        }
    }
}

/// Decodes a stored value; `None` for a delete marker.
#[must_use]
pub fn decode_value(raw: &[u8]) -> Option<Bytes> {
    match raw.split_first() {
        Some((&keys::value::PUT, v)) => Some(Bytes::copy_from_slice(v)),
        _ => None,
    }
}

/// Whether a stored value is a delete marker.
#[must_use]
pub fn is_tombstone(raw: &[u8]) -> bool {
    raw.first() != Some(&keys::value::PUT)
}

/// Runs `f`, a store read that has to go to the disk, off the runtime's
/// worker when called on one: the worker's other sessions move to another
/// thread for the read's time. A read the memtables or the block cache
/// answer never gets here (SE1547).
pub(crate) fn off_worker<R>(f: impl FnOnce() -> R) -> R {
    let multi = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if multi {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}

/// The newest version of `logical` with `ts <= at`, from the store. A read
/// past the caches leaves the runtime's worker first ([`off_worker`]).
///
/// # Errors
/// Store failures.
pub fn read_at(store: &dyn SortedStore, logical: &[u8], at: Ts) -> Result<Option<Version>> {
    let mut buf = Vec::new();
    let ts = match store.get_version(Cf::Data, logical, at, ReadTier::CacheOnly, &mut buf)? {
        Read::Ready(ts) => ts,
        Read::WouldBlock => {
            off_worker(|| store.get_version(Cf::Data, logical, at, ReadTier::All, &mut buf))?
                .expect_ready()?
        }
    };
    Ok(ts.map(|ts| Version {
        ts,
        value: decode_value(&buf),
    }))
}

/// [`read_at`] for several logical keys (ascending keys share the store's
/// cursor), in the order given.
///
/// # Errors
/// Store failures.
pub fn read_many_at(
    store: &dyn SortedStore,
    logicals: &[&[u8]],
    at: Ts,
) -> Result<Vec<Option<Version>>> {
    let got = match store.get_versions(Cf::Data, logicals, at, ReadTier::CacheOnly)? {
        Read::Ready(v) => v,
        Read::WouldBlock => {
            off_worker(|| store.get_versions(Cf::Data, logicals, at, ReadTier::All))?
                .expect_ready()?
        }
    };
    Ok(got
        .into_iter()
        .map(|v| {
            v.map(|(ts, raw)| Version {
                ts,
                value: decode_value(&raw),
            })
        })
        .collect())
}

/// The newest committed version of `logical` in the store.
///
/// # Errors
/// Store failures.
pub fn read_latest(store: &dyn SortedStore, logical: &[u8]) -> Result<Option<Version>> {
    read_at(store, logical, Ts::MAX)
}

/// Visible versions (delete markers included) over a logical key range.
///
/// The range's bounds are compared with *logical* keys, but the store holds
/// `logical | !ts`, so the store's own bounds are not exact when a bound
/// extends a stored key (a paging caller's "just after `k`" bound, `k`
/// followed by a zero byte, or a bound that cuts through `k`'s version
/// suffixes). For a stored key `k` that is a proper prefix of a bound,
/// some or all of `k`'s versions sort on the other side of the bound:
///
/// - at the start, `k < start` but versions of `k` sort at or after
///   `start`: they are skipped by comparing the logical key;
/// - at the end, `k < end` but versions of `k` sort at or after `end`, so
///   the store's range misses them: one extra lookup past `end` finds `k`
///   (prefix-free keys allow at most one such key, and it is the last key
///   of the range), and its visible version is read directly.
pub struct VersionScan<'a> {
    store: &'a dyn SortedStore,
    it: Box<dyn StoreIter + 'a>,
    dir: Dir,
    at: Ts,
    started: bool,
    start: Vec<u8>,
    end: Option<Vec<u8>>,
    /// The length of the shortest proper prefix of `end` that is still at
    /// or above `start`; `None` when no such prefix exists, so no logical
    /// key in the range can have versions past `end`.
    edge_from: Option<usize>,
    edge: Edge,
    /// Serves several ranges in turn through one cursor
    /// ([`VersionScan::new_multi`]): the scan seeks to each range's start
    /// and stops at its end itself.
    multi: bool,
    /// The cursor's own range end (multi scans).
    outer_end: Option<Vec<u8>>,
    /// A cache-only scan ([`VersionScan::new_cached`]) reached a block
    /// outside the block cache: it stopped there, and what it returned is
    /// incomplete.
    missed: bool,
    /// Where the cursor (and the edge lookup) may read.
    tier: ReadTier,
}

/// The logical key whose versions straddle the range's end.
enum Edge {
    /// Not looked up yet.
    Pending,
    /// Nothing (more) to do.
    Done,
    /// Found and already returned (reverse scans): skip its versions inside
    /// the store's range.
    Skip(Vec<u8>),
}

/// See [`VersionScan::edge_from`].
fn edge_from(start: &[u8], end: Option<&[u8]>) -> Option<usize> {
    let end = end?;
    if end <= start {
        return None;
    }
    let common = start.iter().zip(end).take_while(|(a, b)| a == b).count();
    // A prefix `end[..n]` is at or above `start` when `start` is itself a
    // prefix of it, or when it reaches past the first differing byte.
    let shortest = if common == start.len() {
        common
    } else {
        common + 1
    };
    (shortest < end.len()).then_some(shortest)
}

impl<'a> VersionScan<'a> {
    /// The versions visible at `at` of the logical keys in `range` (bounds
    /// are logical keys or prefix bounds), in `dir` order.
    #[must_use]
    pub fn new(store: &'a dyn SortedStore, range: &KeyRange, dir: Dir, at: Ts) -> Self {
        Self::new_filling(store, range, dir, at, true)
    }

    /// [`VersionScan::new`]; with `fill` false, blocks it reads from disk
    /// stay out of the block cache (SE1753).
    #[must_use]
    pub fn new_filling(
        store: &'a dyn SortedStore,
        range: &KeyRange,
        dir: Dir,
        at: Ts,
        fill: bool,
    ) -> Self {
        Self::with_opts(
            store,
            range,
            dir,
            at,
            IterOpts {
                no_cache_fill: !fill,
                ..IterOpts::range(range)
            },
        )
    }

    /// [`VersionScan::new`] over the memtables and the block cache only: at
    /// the first block it would have to read from disk it stops, returns
    /// `None`, and [`VersionScan::missed`] says so (SE1550). The caller then
    /// reads the range again with a scan that may use the disk.
    #[must_use]
    pub fn new_cached(store: &'a dyn SortedStore, range: &KeyRange, dir: Dir, at: Ts) -> Self {
        Self::with_opts(
            store,
            range,
            dir,
            at,
            IterOpts {
                tier: ReadTier::CacheOnly,
                ..IterOpts::range(range)
            },
        )
    }

    /// Whether a cache-only scan stopped at a block outside the cache (its
    /// rows so far are not the whole answer).
    #[must_use]
    pub fn missed(&self) -> bool {
        self.missed
    }

    fn with_opts(
        store: &'a dyn SortedStore,
        range: &KeyRange,
        dir: Dir,
        at: Ts,
        opts: IterOpts,
    ) -> Self {
        let edge_from = edge_from(&range.start, range.end.as_deref());
        let tier = opts.tier;
        Self {
            store,
            it: store.iter(Cf::Data, opts),
            dir,
            at,
            started: false,
            start: range.start.clone(),
            end: range.end.clone(),
            edge_from,
            edge: if edge_from.is_some() {
                Edge::Pending
            } else {
                Edge::Done
            },
            multi: false,
            outer_end: None,
            missed: false,
            tier,
        }
    }

    /// A forward scan whose one store cursor, over `outer`, serves several
    /// ranges inside it in turn ([`VersionScan::retarget`]): many short
    /// ranges (a hop's adjacency prefixes) without a store cursor each.
    /// Call `retarget` before each range.
    #[must_use]
    pub fn new_multi(store: &'a dyn SortedStore, outer: &KeyRange, at: Ts) -> Self {
        let mut s = Self::new(store, outer, Dir::Forward, at);
        s.multi = true;
        s.outer_end.clone_from(&outer.end);
        s
    }

    /// Moves a multi scan to `range` (inside its outer range). The cursor
    /// isn't bounded at `range`'s end, so the versions of a key that sort
    /// past that end are read through; only at the outer range's end does
    /// the edge lookup apply.
    pub fn retarget(&mut self, range: &KeyRange) {
        debug_assert!(self.multi && self.dir == Dir::Forward);
        self.start.clone_from(&range.start);
        self.end.clone_from(&range.end);
        self.started = false;
        if range.end.is_some() && range.end == self.outer_end {
            self.edge_from = edge_from(&range.start, range.end.as_deref());
            self.edge = if self.edge_from.is_some() {
                Edge::Pending
            } else {
                Edge::Done
            };
        } else {
            self.edge_from = None;
            self.edge = Edge::Done;
        }
    }

    fn step(&mut self) {
        match self.dir {
            Dir::Forward => self.it.next(),
            Dir::Reverse => self.it.prev(),
        }
    }

    /// Whether `logical` is a proper prefix of the range's end that is at
    /// or above its start: the one key whose versions may lie past `end`.
    fn is_edge_key(&self, logical: &[u8]) -> bool {
        match (self.edge_from, self.end.as_deref()) {
            (Some(from), Some(end)) => {
                logical.len() >= from && logical.len() < end.len() && end.starts_with(logical)
            }
            _ => false,
        }
    }

    /// Looks past the range's end for a logical key that is a proper prefix
    /// of it, with its version visible at the scan's timestamp, if any.
    ///
    /// Every stored key at or after `end` belongs either to that one key
    /// (prefix-free keys allow only one) or to a logical key at or after
    /// `end`, and the first group sorts before the second; so the first
    /// stored key at or after `end` tells.
    fn find_edge(&mut self) -> Result<Option<(Vec<u8>, Option<Version>)>> {
        let (Some(from), Some(end)) = (self.edge_from, self.end.as_deref()) else {
            return Ok(None);
        };
        let store = self.store;
        let found = {
            let mut it = store.iter(
                Cf::Data,
                IterOpts {
                    lower: Some(end.to_vec()),
                    upper: keys::prefix_end(&end[..from]),
                    tier: self.tier,
                    ..IterOpts::default()
                },
            );
            it.seek_to_first();
            if !it.valid() {
                if it.status()?.ready().is_none() {
                    self.missed = true;
                }
                return Ok(None);
            }
            match keys::split_version(it.key()) {
                Some((lk, _)) if self.is_edge_key(lk) => lk.to_vec(),
                _ => return Ok(None),
            }
        };
        // Some of its versions may be inside the range and some past it:
        // read the visible one from all of them.
        let version = read_at(self.store, &found, self.at)?;
        Ok(Some((found, version)))
    }

    /// The next logical key with a version visible at the scan's timestamp.
    ///
    /// # Errors
    /// Store failures.
    pub fn next_visible(&mut self) -> Result<Option<(Bytes, Version)>> {
        if !self.started {
            self.started = true;
            match self.dir {
                Dir::Forward if self.multi => {
                    let start = self.start.clone();
                    self.it.seek(&start);
                }
                Dir::Forward => self.it.seek_to_first(),
                Dir::Reverse => {
                    self.it.seek_to_last();
                    // In descending order the key straddling the end comes
                    // first.
                    if matches!(self.edge, Edge::Pending) {
                        self.edge = Edge::Done;
                        if let Some((k, v)) = self.find_edge()? {
                            self.edge = Edge::Skip(k.clone());
                            if let Some(v) = v {
                                return Ok(Some((Bytes::from(k), v)));
                            }
                        }
                        if self.missed {
                            return Ok(None);
                        }
                    }
                }
            }
        }
        loop {
            if !self.it.valid() {
                if self.it.status()?.ready().is_none() {
                    // A cache-only cursor met a block on disk.
                    self.missed = true;
                    return Ok(None);
                }
                // In ascending order the key straddling the end comes last.
                if self.dir == Dir::Forward && matches!(self.edge, Edge::Pending) {
                    self.edge = Edge::Done;
                    if let Some((k, Some(v))) = self.find_edge()? {
                        return Ok(Some((Bytes::from(k), v)));
                    }
                }
                return Ok(None);
            }
            let Some((lk, _)) = keys::split_version(self.it.key()) else {
                self.step();
                continue;
            };
            let logical = lk.to_vec();
            // A multi scan's range ends here (the cursor goes on).
            if self.multi && self.end.as_deref().is_some_and(|e| logical.as_slice() >= e) {
                return Ok(None);
            }
            // A key below the start whose versions sort after it, or the
            // key already returned from past the end.
            let skip = logical.as_slice() < self.start.as_slice()
                || matches!(&self.edge, Edge::Skip(k) if *k == logical);
            // Walk the group of versions of `logical`, keeping the newest one
            // at or below the scan's timestamp.
            let mut best: Option<Version> = None;
            while self.it.valid() {
                match keys::split_version(self.it.key()) {
                    Some((lk2, ts)) if lk2 == logical.as_slice() => {
                        if !skip && ts <= self.at && best.as_ref().is_none_or(|b| ts > b.ts) {
                            best = Some(Version {
                                ts,
                                value: decode_value(self.it.value()),
                            });
                        }
                    }
                    _ => break,
                }
                self.step();
            }
            if !self.it.valid() && self.it.status()?.ready().is_none() {
                // The group may go on in a block on disk: what it gave so
                // far can't be trusted (a reverse scan meets the oldest
                // versions first).
                self.missed = true;
                return Ok(None);
            }
            if let Some(b) = best {
                if self.dir == Dir::Forward && self.is_edge_key(&logical) {
                    // Its newest versions were inside the range and one of
                    // them is visible; the older ones past the end can't be
                    // newer than it.
                    self.edge = Edge::Done;
                }
                return Ok(Some((Bytes::from(logical), b)));
            }
        }
    }
}
