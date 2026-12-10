//! A tenant's change feed (N2 M17 step 4, SE1686–SE1688): what every
//! consumer reads.
//!
//! ```text
//! until the tenant's first split cuts over: its own unit's log, read as
//!   before (positions, tokens and offsets as they were)
//! from then on: the merge of its units (merge.rs); positions are merge
//!   keys, and tokens say so (merged tokens, SE1687)
//! the hand-over: a target unit is born at its cutover, and every write to
//!   it takes a timestamp above the source's cut timestamp, so every change
//!   at or below the tenant's first cut is in its own unit. A one-unit read
//!   gives the changes up to that cut in log order, then the merge goes on
//!   after the last one it gave. The cut is read after each page, so a
//!   cutover during a read is seen before anything past it is given.
//! ```

use std::time::Duration;

use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::Engine;
use sprig_engine::shards::Phase;

use super::merge::{Merge, MergeConfig, MergeKey, MergeStart};
use super::record::{Change, Pos, Token};
use super::{ChangeLog, Reader};

/// A place in a tenant's feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedPos {
    /// In the tenant's own unit's log (before its first split): after
    /// `pos`, whose commit timestamp is `cts`.
    Unit {
        /// The place in the log.
        pos: Pos,
        /// Its commit timestamp.
        cts: u64,
    },
    /// In the merged feed: after this key.
    Merged(MergeKey),
}

impl Default for FeedPos {
    /// The start of the own unit's log.
    fn default() -> Self {
        FeedPos::Unit {
            pos: Pos::default(),
            cts: 0,
        }
    }
}

impl FeedPos {
    /// The place a token names.
    #[must_use]
    pub fn of_token(t: &Token) -> FeedPos {
        if t.is_merged() {
            FeedPos::Merged(t.merge_key())
        } else {
            FeedPos::Unit {
                pos: t.pos(),
                cts: t.cts,
            }
        }
    }

    /// Its token (`progress`: no event at this place).
    #[must_use]
    pub fn token(&self, tenant: u64, progress: bool) -> Token {
        match *self {
            FeedPos::Unit { pos, cts } => Token::at(tenant, cts, pos, progress),
            FeedPos::Merged(k) => Token::merged(tenant, k, progress),
        }
    }

    /// The merge key a resume from it goes on after (a place in the own
    /// unit's log is that unit's key at it).
    #[must_use]
    pub fn merge_key(&self, tenant: u64) -> MergeKey {
        match *self {
            FeedPos::Unit { pos, cts } => MergeKey {
                cts,
                unit: Engine::unit_of_tenant(tenant).0,
                txn: pos.index,
                seq: pos.seq,
            },
            FeedPos::Merged(k) => k,
        }
    }

    /// Its commit timestamp.
    #[must_use]
    pub fn cts(&self) -> u64 {
        match *self {
            FeedPos::Unit { cts, .. } => cts,
            FeedPos::Merged(k) => k.cts,
        }
    }
}

/// Where a feed starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedStart {
    /// After a place (a resume).
    After(FeedPos),
    /// At the first change committed at or after this timestamp.
    At(u64),
    /// At the oldest change the log holds.
    Oldest,
    /// After everything the log holds now.
    Now,
}

/// One change of the feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedChange {
    /// Its place in the merged order (for a change of the own unit before
    /// the first split: `(cts, own unit, entry, seq)`).
    pub key: MergeKey,
    /// The change, its key under shard 0 when a shard unit holds it.
    pub change: Change,
    /// The place right after it (a resume from it gives what comes next).
    pub place: FeedPos,
    /// Its offset, when the feed was opened at an offset
    /// ([`TenantFeed::open_at_offset`]).
    pub offset: Option<i64>,
}

impl FeedChange {
    /// The change's key in its own unit (a shard unit's change was given
    /// back under shard 0).
    #[must_use]
    pub fn physical_key(&self) -> Vec<u8> {
        match sprig_engine::shards::shard_of_unit(sprig_engine::UnitId(self.key.unit)) {
            Some((_, shard)) => sprig_engine::shards::with_shard(&self.change.key, shard),
            None => self.change.key.clone(),
        }
    }
}

/// The row just before `c` (read under its physical key), while a reader
/// holds its versions.
///
/// # Errors
/// The store failed.
pub fn before_image(log: &ChangeLog, c: &FeedChange) -> Result<Option<Vec<u8>>> {
    if sprig_engine::shards::shard_of_unit(sprig_engine::UnitId(c.key.unit)).is_none() {
        return log.before_image(&c.change);
    }
    let mut p = c.change.clone();
    p.key = c.physical_key();
    log.before_image(&p)
}

/// What one [`TenantFeed::read`] gives.
#[derive(Debug)]
pub struct FeedPage {
    /// Changes in feed order.
    pub changes: Vec<FeedChange>,
    /// The place after the page: a resume from it gives what comes next.
    pub pos: FeedPos,
    /// The commit timestamp of that place (when `at_end`: no change at or
    /// below it will still come).
    pub cts: u64,
    /// It read to the end of what the feed holds now.
    pub at_end: bool,
    /// A unit holding the merged feed back past the stall time (39803 for
    /// application streams).
    pub stalled: Option<u64>,
    /// The offset after the page, when the feed was opened at an offset.
    pub next_offset: Option<i64>,
}

/// The tenant's first cut: the earliest cut timestamp of a split of its own
/// unit that cut over (`None`: it never split here). Every change at or
/// below it is in the own unit.
#[must_use]
pub fn first_cut(engine: &Engine, tenant: u64) -> Option<u64> {
    engine
        .split_states(Engine::unit_of_tenant(tenant))
        .into_iter()
        .filter(|s| s.phase == Phase::Retired)
        .map(|s| s.cut_ts)
        .min()
}

/// Whether `tenant`'s feed is the merge here: a split of its own unit cut
/// over, or it has a shard unit (a split's target) on this node.
#[must_use]
pub fn is_split(log: &ChangeLog, tenant: u64) -> bool {
    first_cut(log.engine(), tenant).is_some() || super::merge::change_units(log, tenant).len() > 1
}

/// The changes one merged read gives at most, for a page of `max_bytes`.
fn max_changes(max_bytes: usize) -> usize {
    (max_bytes / 128).clamp(16, 65_536)
}

enum Inner {
    /// The own unit's log: the reader, the place after the last change
    /// given (or the start), and changes before `from_cts` left out.
    One {
        reader: Reader,
        last: FeedPos,
        from_cts: u64,
    },
    /// The merge, and the place after the last change given.
    Merged { merge: Merge, last: FeedPos },
}

/// A tenant's change feed on this node; see the module docs.
pub struct TenantFeed {
    log: ChangeLog,
    tenant: u64,
    cfg: MergeConfig,
    inner: Inner,
    offsets: Option<Numbering>,
}

impl std::fmt::Debug for TenantFeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantFeed")
            .field("tenant", &self.tenant)
            .field("pos", &self.pos())
            .field("merged", &self.is_merged())
            .finish_non_exhaustive()
    }
}

impl TenantFeed {
    /// Opens `tenant`'s feed from `start`. `hold`: the commit timestamp
    /// from which the MVCC versions its changes' before-images need stay
    /// held (the own unit's reader; the merge holds from its start).
    ///
    /// # Errors
    /// A log no longer holds the changes after the start (history lost).
    pub fn open(
        log: &ChangeLog,
        tenant: u64,
        start: FeedStart,
        hold: Option<u64>,
        cfg: MergeConfig,
    ) -> Result<TenantFeed> {
        let split = is_split(log, tenant);
        let merged_start = matches!(start, FeedStart::After(FeedPos::Merged(_)));
        let inner = if split || merged_start {
            Self::merge_from(log, tenant, start, cfg)?
        } else {
            let own = Engine::unit_of_tenant(tenant).0;
            let (pos, cts, from_cts) = match start {
                FeedStart::After(FeedPos::Unit { pos, cts }) => (pos, cts, 0),
                FeedStart::After(FeedPos::Merged(_)) => unreachable!("merged starts merge"),
                FeedStart::At(t) => (log.place_at(own, t), t, t),
                FeedStart::Oldest => (log.oldest(own), 0, 0),
                FeedStart::Now => {
                    let (p, c) = log.head(own);
                    (p, c, 0)
                }
            };
            Inner::One {
                reader: log.reader(own, pos, hold)?,
                last: FeedPos::Unit { pos, cts },
                from_cts,
            }
        };
        Ok(TenantFeed {
            log: log.clone(),
            tenant,
            cfg,
            inner,
            offsets: None,
        })
    }

    /// Opens `tenant`'s feed at offset `offset` (the first change at or
    /// after it; SE1688): every change and page then carries its offset.
    /// An index offset from before the tenant's first split resumes at the
    /// right change after it.
    ///
    /// # Errors
    /// As [`TenantFeed::open`].
    pub fn open_at_offset(
        log: &ChangeLog,
        tenant: u64,
        offset: i64,
        hold: Option<u64>,
        cfg: MergeConfig,
    ) -> Result<TenantFeed> {
        let cut = first_cut(log.engine(), tenant);
        let split = is_split(log, tenant);
        let start = if is_time_offset(offset) {
            let (ms, _) = time_parts(offset);
            FeedStart::At(ms << 16)
        } else {
            let pos = pos_before(offset);
            let own = Engine::unit_of_tenant(tenant).0;
            FeedStart::After(FeedPos::Unit {
                pos,
                cts: unit_key_cts(log, own, pos, if split { cut.or(Some(0)) } else { None })?,
            })
        };
        Self::open_numbered(log, tenant, start, offset.max(0), hold, cfg)
    }

    /// Opens `tenant`'s feed at the first change committed in millisecond
    /// `ms` (since the Unix epoch) or later, numbered (`ListOffsets` by time).
    ///
    /// # Errors
    /// As [`TenantFeed::open`].
    pub fn open_at_ms(
        log: &ChangeLog,
        tenant: u64,
        ms: u64,
        cfg: MergeConfig,
    ) -> Result<TenantFeed> {
        let t = ms << 16;
        Self::open_numbered(log, tenant, FeedStart::At(t), 0, Some(t.max(1)), cfg)
    }

    fn open_numbered(
        log: &ChangeLog,
        tenant: u64,
        start: FeedStart,
        from: i64,
        hold: Option<u64>,
        cfg: MergeConfig,
    ) -> Result<TenantFeed> {
        let cut = first_cut(log.engine(), tenant);
        let split = is_split(log, tenant);
        let mut f = TenantFeed::open(log, tenant, start, hold, cfg)?;
        f.offsets = Some(Numbering {
            cut: if split { Some(cut.unwrap_or(0)) } else { cut },
            ms: 0,
            count: 0,
            from,
            next: from,
        });
        Ok(f)
    }

    /// The offset after the last change given (feeds opened at an offset).
    #[must_use]
    pub fn next_offset(&self) -> Option<i64> {
        self.offsets.as_ref().map(|n| n.next)
    }

    fn merge_from(
        log: &ChangeLog,
        tenant: u64,
        start: FeedStart,
        cfg: MergeConfig,
    ) -> Result<Inner> {
        let (ms, last) = match start {
            FeedStart::After(p) => {
                let k = p.merge_key(tenant);
                (MergeStart::After(k), FeedPos::Merged(k))
            }
            FeedStart::At(t) => (
                MergeStart::At(t),
                FeedPos::Merged(MergeKey {
                    cts: t.saturating_sub(1),
                    unit: u64::MAX,
                    txn: u64::MAX,
                    seq: u32::MAX,
                }),
            ),
            FeedStart::Oldest => (MergeStart::At(0), FeedPos::Merged(MergeKey::default())),
            FeedStart::Now => {
                let own = Engine::unit_of_tenant(tenant).0;
                let (_, c) = log.head(own);
                (
                    MergeStart::Now,
                    FeedPos::Merged(MergeKey {
                        cts: c,
                        unit: u64::MAX,
                        txn: u64::MAX,
                        seq: u32::MAX,
                    }),
                )
            }
        };
        Ok(Inner::Merged {
            merge: Merge::new(log, tenant, ms, cfg)?,
            last,
        })
    }

    /// Whether it reads the merge (the tenant split).
    #[must_use]
    pub fn is_merged(&self) -> bool {
        matches!(self.inner, Inner::Merged { .. })
    }

    /// The tenant.
    #[must_use]
    pub fn tenant(&self) -> u64 {
        self.tenant
    }

    /// The place after the last change given (or the start).
    #[must_use]
    pub fn pos(&self) -> FeedPos {
        match &self.inner {
            Inner::One { last, .. } | Inner::Merged { last, .. } => *last,
        }
    }

    /// The units whose logs it reads (to wait on their
    /// [`ChangeLog::watch`]).
    #[must_use]
    pub fn units(&self) -> Vec<u64> {
        match &self.inner {
            Inner::One { reader, .. } => vec![reader.unit()],
            Inner::Merged { merge, .. } => merge.units(),
        }
    }

    /// Reads the next page of at most about `max_bytes`. Blocking (store
    /// reads): async callers run it on a blocking thread.
    ///
    /// # Errors
    /// A log failed, or no longer holds the changes after a reader's place
    /// (history lost).
    pub fn read(&mut self, max_bytes: usize) -> Result<FeedPage> {
        let page = match &mut self.inner {
            Inner::One { .. } => self.read_one(max_bytes),
            Inner::Merged { .. } => self.read_merged(max_bytes),
        }?;
        match self.offsets.as_mut() {
            Some(n) => n.number(self.tenant, page),
            None => Ok(page),
        }
    }

    fn read_one(&mut self, max_bytes: usize) -> Result<FeedPage> {
        let Inner::One {
            reader,
            last,
            from_cts,
        } = &mut self.inner
        else {
            unreachable!("one-unit read on a merge");
        };
        let page = reader.read(max_bytes)?;
        let own = reader.unit();
        // Read after the page: a cutover during the read is seen here.
        let cut = first_cut(self.log.engine(), self.tenant);
        let split = cut.is_some() || super::merge::change_units(&self.log, self.tenant).len() > 1;
        let mut out = Vec::with_capacity(page.changes.len());
        let mut handed_over = false;
        // Split: only changes at or below the first cut are surely the
        // whole history so far (a shard unit with no cut recorded: none of
        // this page; the merge reads it again).
        let limit = if split { cut.unwrap_or(0) } else { u64::MAX };
        for c in page.changes {
            if c.cts > limit {
                handed_over = true;
                break;
            }
            *last = FeedPos::Unit {
                pos: Pos {
                    index: c.index,
                    seq: c.seq,
                },
                cts: c.cts,
            };
            if c.cts < *from_cts {
                continue;
            }
            out.push(FeedChange {
                key: MergeKey {
                    cts: c.cts,
                    unit: own,
                    txn: c.index,
                    seq: c.seq,
                },
                place: *last,
                offset: None,
                change: c,
            });
        }
        if !split {
            // A node whose log is behind the place the feed was opened at
            // reads nothing and ends at its own newest timestamp: the place
            // keeps its timestamp (a merge resumes by it; SE1949).
            let cts = page.cts.max(last.cts());
            *last = FeedPos::Unit { pos: page.pos, cts };
            return Ok(FeedPage {
                changes: out,
                pos: *last,
                cts,
                at_end: page.at_end,
                stalled: None,
                next_offset: None,
            });
        }
        // The tenant split: the merge goes on after the last change given.
        let from = *last;
        let at_from = *from_cts;
        let start = if at_from > 0 && out.is_empty() && from.cts() < at_from {
            FeedStart::At(at_from)
        } else {
            FeedStart::After(from)
        };
        self.inner = Self::merge_from(&self.log, self.tenant, start, self.cfg)?;
        let pos = self.pos();
        Ok(FeedPage {
            changes: out,
            pos,
            cts: pos.cts(),
            at_end: !handed_over && page.at_end,
            stalled: None,
            next_offset: None,
        })
    }

    fn read_merged(&mut self, max_bytes: usize) -> Result<FeedPage> {
        let Inner::Merged { merge, last } = &mut self.inner else {
            unreachable!("merged read on one unit");
        };
        let max = max_changes(max_bytes);
        let b = merge.poll(max)?;
        let drained = !b.more && b.changes.len() < max;
        let changes: Vec<FeedChange> = b
            .changes
            .into_iter()
            .map(|m| FeedChange {
                key: m.key,
                place: FeedPos::Merged(m.key),
                offset: None,
                change: m.change,
            })
            .collect();
        let mut k = last.merge_key(self.tenant);
        if let Some(c) = changes.last() {
            k = k.max(c.key);
        }
        if drained {
            // Every change at or below the resolved timestamp was given.
            k = k.max(MergeKey {
                cts: b.resolved,
                unit: u64::MAX,
                txn: u64::MAX,
                seq: u32::MAX,
            });
        }
        *last = FeedPos::Merged(k);
        Ok(FeedPage {
            changes,
            pos: *last,
            cts: k.cts,
            at_end: drained,
            stalled: b.stalled,
            next_offset: None,
        })
    }

    /// Watches on the logs it reads, marked seen: take them before a
    /// read, and [`wait_any`] on them after it, so an apply in between
    /// isn't missed.
    #[must_use]
    pub fn watches(&self) -> Vec<tokio::sync::watch::Receiver<u64>> {
        self.units()
            .into_iter()
            .map(|u| {
                let mut w = self.log.watch(u);
                w.borrow_and_update();
                w
            })
            .collect()
    }
}

// ----- offsets (Kafka change topics and triggers; SE1688) -----------------

/// Bits of an index offset for the change's place in its log entry.
pub const SEQ_BITS: u32 = 21;
const SEQ_MASK: u64 = (1 << SEQ_BITS) - 1;
/// Bits of a time offset for the change's place in its millisecond.
pub const PLACE_BITS: u32 = 22;
/// The most changes one millisecond's time offsets number.
pub const PLACES_PER_MS: u64 = 1 << PLACE_BITS;
/// Time offsets count milliseconds from 2020-01-01 UTC.
pub const OFFSET_EPOCH_MS: u64 = 1_577_836_800_000;
/// Every time offset is at or above this; every index offset below (an
/// index offset reaches it only past 2^37 log entries; a time offset is
/// below it only for commits before March 2022).
pub const TIME_OFFSETS_FROM: i64 = 1 << 58;

/// The metric of changes refused for want of offsets (39806).
pub const OFFSETS_EXHAUSTED_METRIC: &str = "sprig_feed_offsets_exhausted_total";

/// The index offset of the change at `p` in the tenant's own unit's log.
#[must_use]
pub fn index_offset(p: Pos) -> i64 {
    let seq = u64::from(p.seq).min(SEQ_MASK);
    i64::try_from((p.index << SEQ_BITS) | seq).unwrap_or(i64::MAX)
}

/// The first index offset after place `after`.
#[must_use]
pub fn next_index_offset(after: Pos) -> i64 {
    if after.seq == u32::MAX || u64::from(after.seq) >= SEQ_MASK {
        i64::try_from((after.index + 1) << SEQ_BITS).unwrap_or(i64::MAX)
    } else {
        index_offset(after) + 1
    }
}

/// The place a reader of index offset `offset` starts after.
#[must_use]
pub fn pos_before(offset: i64) -> Pos {
    let o = u64::try_from(offset.max(0)).unwrap_or(0);
    let (index, seq) = (o >> SEQ_BITS, o & SEQ_MASK);
    match (index, seq) {
        (0, 0) => Pos::default(),
        (i, 0) => Pos::after_entry(i - 1),
        (i, s) => Pos {
            index: i,
            seq: u32::try_from(s - 1).unwrap_or(u32::MAX),
        },
    }
}

/// Whether `offset` is a time offset.
#[must_use]
pub fn is_time_offset(offset: i64) -> bool {
    offset >= TIME_OFFSETS_FROM
}

/// The time offset of the `place`th change committed in millisecond `ms`
/// (since the Unix epoch).
///
/// # Errors
/// 39806 past [`PLACES_PER_MS`] changes in the millisecond (counted in
/// [`OFFSETS_EXHAUSTED_METRIC`]); 39999 for a millisecond before March
/// 2022.
pub fn time_offset(tenant: u64, ms: u64, place: u64) -> Result<i64> {
    if place >= PLACES_PER_MS {
        metrics::counter!(OFFSETS_EXHAUSTED_METRIC).increment(1);
        return Err(SprigError::new(
            SprigCode::FeedOffsetsExhausted,
            format!(
                "tenant {tenant} committed more than {PLACES_PER_MS} changes in millisecond {ms}: \
                 its change topics and triggers can't number them (ER_SPRIG_FEED_OFFSETS_EXHAUSTED)"
            ),
        ));
    }
    let o = ms
        .checked_sub(OFFSET_EPOCH_MS)
        .and_then(|r| r.checked_shl(PLACE_BITS))
        .and_then(|r| i64::try_from(r | place).ok())
        .filter(|o| *o >= TIME_OFFSETS_FROM);
    o.ok_or_else(|| {
        SprigError::internal(format!(
            "a change offset for millisecond {ms} is out of range"
        ))
    })
}

/// A time offset's millisecond (since the Unix epoch) and place.
#[must_use]
pub fn time_parts(offset: i64) -> (u64, u64) {
    let o = u64::try_from(offset.max(0)).unwrap_or(0);
    ((o >> PLACE_BITS) + OFFSET_EPOCH_MS, o & (PLACES_PER_MS - 1))
}

/// The first commit timestamp after own-unit place `pos` (`None`: none
/// follows).
fn cts_after(log: &ChangeLog, own: u64, pos: Pos) -> Result<Option<u64>> {
    let mut r = log.reader(own, pos, None)?;
    Ok(r.read(4096)?.changes.first().map(|c| c.cts))
}

/// `tenant`'s first offset and the offset its next change will be at or
/// after (Kafka's log start and high watermark).
///
/// # Errors
/// A log failed; 39806 as [`time_offset`].
pub fn offset_bounds(log: &ChangeLog, tenant: u64) -> Result<(i64, i64)> {
    let own = Engine::unit_of_tenant(tenant).0;
    let index = (
        next_index_offset(log.oldest(own)),
        next_index_offset(log.head(own).0),
    );
    if !is_split(log, tenant) {
        return Ok(index);
    }
    let cut = first_cut(log.engine(), tenant).unwrap_or(0);
    let units = super::merge::change_units(log, tenant);
    // The start: the own unit's oldest change while it is at or below the
    // cut, else the oldest millisecond any unit holds.
    let low = match cts_after(log, own, log.oldest(own))? {
        Some(c) if c <= cut => index.0,
        _ => {
            let mut oldest = u64::MAX;
            for u in &units {
                if let Some(c) = cts_after(log, *u, log.oldest(*u))? {
                    oldest = oldest.min(c);
                }
            }
            if oldest == u64::MAX {
                oldest = units.iter().map(|u| log.head(*u).1).max().unwrap_or(0);
            }
            if oldest <= cut {
                index.0
            } else {
                time_offset(tenant, oldest >> 16, 0)?
            }
        }
    };
    // The next: past every change of the last millisecond any unit holds.
    let head = units.iter().map(|u| log.head(*u).1).max().unwrap_or(0);
    if head <= cut {
        return Ok((low, index.1.max(low)));
    }
    let mut f = TenantFeed::open_at_ms(log, tenant, head >> 16, MergeConfig::default())?;
    let mut next = time_offset(tenant, head >> 16, 0)?;
    for _ in 0..64 {
        let p = f.read(1 << 20)?;
        next = next.max(p.next_offset.unwrap_or(next));
        if p.at_end {
            break;
        }
    }
    Ok((low, next.max(low)))
}

/// The merge key timestamp of own-unit place `pos`: the first change
/// after it (`cut` caps it on a split tenant, so no shard change after
/// the cut falls below it), or the cut / log head when none follows.
fn unit_key_cts(log: &ChangeLog, own: u64, pos: Pos, cut: Option<u64>) -> Result<u64> {
    let next = match cts_after(log, own, pos)? {
        Some(c) => c,
        None => log.head(own).1,
    };
    Ok(cut.map_or(next, |c| next.min(c)))
}

/// Offsets of a feed opened at an offset: index offsets for the own unit's
/// changes at or below the tenant's first cut (all of them before it
/// splits), time offsets for the rest, numbered in feed order from the
/// start of each millisecond.
struct Numbering {
    /// The first cut (`Some(0)` for a split tenant with no cut recorded:
    /// every change is numbered by time).
    cut: Option<u64>,
    /// The millisecond being numbered, and the time-numbered changes of it
    /// so far.
    ms: u64,
    count: u64,
    /// Changes below this offset are left out (the start).
    from: i64,
    /// The offset after the last change given.
    next: i64,
}

impl Numbering {
    fn number(&mut self, tenant: u64, mut page: FeedPage) -> Result<FeedPage> {
        let own = Engine::unit_of_tenant(tenant).0;
        let mut out = Vec::with_capacity(page.changes.len());
        for mut c in std::mem::take(&mut page.changes) {
            let by_index = c.key.unit == own && self.cut.is_none_or(|cut| c.change.cts <= cut);
            let o = if by_index {
                index_offset(Pos {
                    index: c.key.txn,
                    seq: c.key.seq,
                })
            } else {
                let ms = c.change.cts >> 16;
                if ms != self.ms {
                    self.ms = ms;
                    self.count = 0;
                }
                let o = time_offset(tenant, ms, self.count)?;
                self.count += 1;
                o
            };
            if o < self.from {
                continue;
            }
            self.next = self.next.max(o + 1);
            c.offset = Some(o);
            out.push(c);
        }
        // Past what the page read without a change to give.
        let after = match page.pos {
            FeedPos::Unit { pos, .. } if self.cut.is_none() => next_index_offset(pos),
            _ if page.at_end => {
                let ms = page.cts >> 16;
                let n = if ms == self.ms { self.count } else { 0 };
                match self.cut {
                    Some(cut) if page.cts > cut => time_offset(tenant, ms, n)?,
                    _ => self.next,
                }
            }
            _ => self.next,
        };
        self.next = self.next.max(after);
        page.changes = out;
        page.next_offset = Some(self.next);
        Ok(page)
    }
}

/// Waits until one of `watches` sees news, or `wait` passes: one log waits
/// on its watch; several are looked at every 20 ms.
pub async fn wait_any(watches: &mut [tokio::sync::watch::Receiver<u64>], wait: Duration) {
    if let [w] = watches {
        let _ = tokio::time::timeout(wait, w.changed()).await;
        return;
    }
    let until = tokio::time::Instant::now() + wait;
    while tokio::time::Instant::now() < until {
        if watches.iter().any(|w| w.has_changed().unwrap_or(true)) {
            return;
        }
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::sleep(Duration::from_millis(20).min(left)).await;
    }
}

#[cfg(test)]
mod tests;
