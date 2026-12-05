//! ID blocks for `AUTO_INCREMENT` and sequences.
//!
//! Each sequence lives in the catalog records ([`records`]), and gateways
//! take blocks of values from it: unique (blocks never overlap),
//! increasing per gateway, and consecutive within a statement.
//! [`BlockAllocator`] caches one block per sequence, prefetches the next
//! at half use, and sizes blocks to last about `ids.block_target_seconds`. Strict sequences fetch every statement's
//! values from the catalog.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sprig_common::{Result, SprigCode, SprigError};
use tokio::sync::Mutex;

/// How long a block may hand out values by default (`ids.block_lease_seconds`).
pub const BLOCK_LEASE: Duration = Duration::from_secs(60);

/// A `sequences` row id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SeqId(pub u64);

/// Values handed to one statement: `first`, `first + step`, ... `count`
/// of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdRun {
    /// The first value (what `LAST_INSERT_ID()` reports).
    pub first: i128,
    /// The distance between values (`auto_increment_increment`).
    pub step: i128,
    /// How many.
    pub count: u64,
}

impl IdRun {
    /// The values in order.
    pub fn values(&self) -> impl Iterator<Item = i128> + '_ {
        (0..self.count).map(move |k| self.first + i128::from(k) * self.step)
    }

    /// The last value.
    #[must_use]
    pub fn last(&self) -> i128 {
        self.first + i128::from(self.count.saturating_sub(1)) * self.step
    }
}

/// The session's `auto_increment_increment` and `auto_increment_offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoIncSession {
    /// `auto_increment_increment`, 1 to 65535.
    pub increment: u64,
    /// `auto_increment_offset`, 1 to 65535 (MySQL ignores it above the
    /// increment).
    pub offset: u64,
}

impl Default for AutoIncSession {
    fn default() -> Self {
        Self {
            increment: 1,
            offset: 1,
        }
    }
}

impl AutoIncSession {
    /// The smallest value `v ≥ from` in the series `offset + k × increment`.
    #[must_use]
    pub fn first_at_or_after(&self, from: i128) -> i128 {
        let inc = i128::from(self.increment.max(1));
        let off = i128::from(if self.offset > self.increment {
            1
        } else {
            self.offset.max(1)
        });
        if from <= off {
            return off;
        }
        let k = (from - off + inc - 1) / inc;
        off + k * inc
    }
}

/// How a sequence hands out values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ordering {
    /// Per-gateway blocks (the default).
    Blocks,
    /// Every statement fetches from the catalog: values increase in
    /// allocation order across gateways.
    Strict,
}

/// Hands out generated values.
#[async_trait::async_trait]
pub trait IdAllocator: Send + Sync {
    /// `count` values for one statement, consecutive in the session's
    /// series.
    async fn take(&self, seq: SeqId, count: u64, s: &AutoIncSession) -> Result<IdRun>;
    /// An explicit value `v` was written: make sure no later value is at
    /// or below it.
    async fn raise(&self, seq: SeqId, at_least: i128) -> Result<()>;
}

/// Where blocks come from: the catalog's `sequences` row.
#[async_trait::async_trait]
pub trait SequenceSource: Send + Sync + 'static {
    /// Reserves `size` values: returns `[start, start + size)`, clamped to
    /// `max_value`.
    async fn fetch(&self, seq: SeqId, size: u128) -> Result<(i128, i128)>;
    /// Raises `next_value` to at least `v + 1`.
    async fn raise(&self, seq: SeqId, v: i128) -> Result<()>;
    /// The sequence's ordering.
    async fn ordering(&self, seq: SeqId) -> Result<Ordering>;
    /// How long a fetched block may hand out values, from just before the
    /// fetch was sent (`None`: forever). The source records each block it
    /// hands out with this lease, so an explicit value can be checked
    /// against the blocks other gateways may still use.
    fn lease(&self) -> Option<Duration> {
        None
    }
    /// An explicit value `v` is about to be written: raises `next_value`
    /// past it when it is at or above it, else reports whether a block
    /// another gateway may still use holds it.
    async fn explicit(&self, seq: SeqId, v: i128) -> Result<Explicit> {
        self.raise(seq, v).await?;
        Ok(Explicit::Free)
    }
}

/// What [`SequenceSource::explicit`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Explicit {
    /// No gateway can generate the value any more (`next_value` is past
    /// it, raised if needed).
    Free,
    /// A block another gateway holds, under a lease that hasn't ended,
    /// contains the value: writing it could duplicate a generated one.
    Reserved {
        /// The first value after that block.
        end: i128,
    },
}

/// Block-size limits (`ids.block_size_min`, `ids.block_size_max`,
/// `ids.block_target_seconds`).
#[derive(Debug, Clone, Copy)]
pub struct BlockConfig {
    /// Smallest block.
    pub min: u64,
    /// Largest block.
    pub max: u64,
    /// A block should last about this long.
    pub target: Duration,
}

impl Default for BlockConfig {
    fn default() -> Self {
        Self {
            min: 16,
            max: 65536,
            target: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Default)]
struct BlockState {
    /// The current block `[next, end)`.
    cur: Option<(i128, i128)>,
    /// The size of the current block.
    cur_size: u128,
    /// A prefetched block.
    spare: Option<(i128, i128)>,
    prefetching: bool,
    /// When the current block was installed.
    since: Option<Instant>,
    /// Cached values below this are dropped (`ALTER TABLE ... AUTO_INCREMENT`,
    /// explicit values).
    floor: i128,
    /// The current block's first value.
    cur_start: i128,
    /// When the current block's lease ends here (no values after it).
    cur_until: Option<Instant>,
    /// When the spare's lease ends here.
    spare_until: Option<Instant>,
    ordering: Option<Ordering>,
}

impl BlockState {
    /// Installs `[start, end)` as the current block.
    fn install(&mut self, r: (i128, i128), until: Option<Instant>) {
        self.cur = Some(r);
        self.cur_start = r.0;
        self.cur_until = until;
        self.cur_size = u128::try_from(r.1 - r.0).unwrap_or(0);
        self.since = Some(Instant::now());
    }

    /// Whether `v` lies in a block this gateway holds and may still use.
    fn holds(&self, v: i128) -> bool {
        let live = |u: Option<Instant>| u.is_none_or(|u| Instant::now() < u);
        self.cur
            .is_some_and(|(_, end)| self.cur_start <= v && v < end && live(self.cur_until))
            || self
                .spare
                .is_some_and(|(a, z)| a <= v && v < z && live(self.spare_until))
    }
}

struct Inner<S> {
    src: S,
    cfg: BlockConfig,
    seqs: std::sync::Mutex<HashMap<SeqId, Arc<Mutex<BlockState>>>>,
    fetched: std::sync::atomic::AtomicU64,
}

/// A gateway's block cache over a [`SequenceSource`]. Cloning shares it.
pub struct BlockAllocator<S> {
    inner: Arc<Inner<S>>,
}

impl<S> Clone for BlockAllocator<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<S> std::fmt::Debug for BlockAllocator<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockAllocator")
            .field("cfg", &self.inner.cfg)
            .finish_non_exhaustive()
    }
}

impl<S: SequenceSource> BlockAllocator<S> {
    /// A cache over `src`.
    #[must_use]
    pub fn new(src: S, cfg: BlockConfig) -> Self {
        Self {
            inner: Arc::new(Inner {
                src,
                cfg,
                seqs: std::sync::Mutex::default(),
                fetched: std::sync::atomic::AtomicU64::new(0),
            }),
        }
    }

    /// The source.
    #[must_use]
    pub fn source(&self) -> &S {
        &self.inner.src
    }

    /// Blocks fetched so far (`sprig_ids_blocks_fetched_total`).
    #[must_use]
    pub fn blocks_fetched(&self) -> u64 {
        self.inner
            .fetched
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Drops cached values below `n` (`ALTER TABLE ... AUTO_INCREMENT = n`).
    pub async fn invalidate_below(&self, seq: SeqId, n: i128) {
        let st = self.state(seq);
        let mut b = st.lock().await;
        b.floor = b.floor.max(n);
    }

    /// An explicit value `v` is about to be written. This gateway's later values are above it. Unless
    /// `v` lies in a block this gateway holds (then no other gateway can
    /// generate it), the source checks it: at or above `next_value` it is
    /// raised past it; inside a block another gateway may still use, the
    /// value is refused (39463), because that gateway could generate it.
    ///
    /// # Errors
    /// 39463 for a value another gateway's block holds; 39460 when the
    /// catalog can't be reached.
    pub async fn explicit(&self, seq: SeqId, v: i128) -> Result<()> {
        let st = self.state(seq);
        let mut b = st.lock().await;
        if !b.holds(v)
            && let Explicit::Reserved { end } = self.inner.src.explicit(seq, v).await?
        {
            return Err(SprigError::new(
                SprigCode::IdValueReserved,
                format!(
                    "AUTO_INCREMENT value {v} lies in an ID block another gateway still holds; \
                     use a value of at least {end}, or leave the column out"
                ),
            ));
        }
        b.floor = b.floor.max(v.saturating_add(1));
        Ok(())
    }

    /// When a block fetched at `started` stops handing out values: 90% of
    /// the source's lease, so this gateway stops before the catalog's
    /// record of the lease ends (clocks need only run at about the same
    /// rate, not agree).
    fn until(&self, started: Instant) -> Option<Instant> {
        self.inner.src.lease().map(|l| started + l.mul_f64(0.9))
    }

    fn state(&self, seq: SeqId) -> Arc<Mutex<BlockState>> {
        let mut m = self
            .inner
            .seqs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(m.entry(seq).or_default())
    }

    /// The next block's size: the current one doubled when it would last
    /// under half of `ids.block_target_seconds`, halved when over twice
    /// that, within the limits.
    #[allow(clippy::cast_precision_loss)] // an estimate
    fn block_size(&self, b: &BlockState) -> u128 {
        let cfg = self.inner.cfg;
        let (min, max) = (u128::from(cfg.min), u128::from(cfg.max));
        let cur = b.cur_size.clamp(min, max);
        let (Some(t), Some((next, end))) = (b.since, b.cur) else {
            return cur;
        };
        let left = u128::try_from(end - next).unwrap_or(0);
        let used = b.cur_size.saturating_sub(left).max(1);
        // How long the whole block lasts at the rate seen so far.
        let lasts = t.elapsed().as_secs_f64() * (b.cur_size as f64 / used as f64);
        let target = cfg.target.as_secs_f64();
        let next = if lasts < target / 2.0 {
            cur * 2
        } else if lasts > target * 2.0 {
            cur / 2
        } else {
            cur
        };
        next.clamp(min, max)
    }

    /// Takes `count` values of the series out of `[next, end)`, if they fit.
    fn carve(b: &mut BlockState, count: u64, s: &AutoIncSession) -> Option<IdRun> {
        let (next, end) = b.cur?;
        if b.cur_until.is_some_and(|u| Instant::now() >= u) {
            // The lease ended: the rest of the block is a gap.
            return None;
        }
        let first = s.first_at_or_after(next.max(b.floor));
        let step = i128::from(s.increment.max(1));
        let last = first + i128::from(count.saturating_sub(1)) * step;
        if last >= end {
            return None;
        }
        b.cur = Some((last + 1, end));
        Some(IdRun { first, step, count })
    }

    fn maybe_prefetch(&self, seq: SeqId, b: &mut BlockState, st: &Arc<Mutex<BlockState>>) {
        let Some((next, end)) = b.cur else { return };
        let left = u128::try_from(end - next).unwrap_or(0);
        if b.spare.is_some() || b.prefetching || left * 2 > b.cur_size {
            return;
        }
        b.prefetching = true;
        let size = self.block_size(b);
        let this = self.clone();
        let st = Arc::clone(st);
        tokio::spawn(async move {
            let started = Instant::now();
            let got = this.inner.src.fetch(seq, size).await;
            let mut b = st.lock().await;
            b.prefetching = false;
            match got {
                Ok(r) => {
                    this.inner
                        .fetched
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    // A block fetched synchronously meanwhile is higher:
                    // keep values increasing per gateway, drop this one.
                    if b.cur.is_none_or(|(_, end)| r.0 >= end) {
                        b.spare = Some(r);
                        b.spare_until = this.until(started);
                    }
                }
                Err(e) => tracing::warn!(seq = seq.0, error = %e, "ID block prefetch failed"),
            }
        });
    }
}

#[async_trait::async_trait]
impl<S: SequenceSource> IdAllocator for BlockAllocator<S> {
    async fn take(&self, seq: SeqId, count: u64, s: &AutoIncSession) -> Result<IdRun> {
        if count == 0 {
            return Ok(IdRun {
                first: 0,
                step: 1,
                count: 0,
            });
        }
        let st = self.state(seq);
        let mut b = st.lock().await;
        if b.ordering.is_none() {
            b.ordering = Some(self.inner.src.ordering(seq).await?);
        }
        let step = u128::from(s.increment.max(1));
        let need = u128::from(count) * step + step;
        if b.ordering == Some(Ordering::Strict) {
            let (start, end) = self.inner.src.fetch(seq, need).await?;
            let mut tmp = BlockState {
                cur: Some((start, end)),
                floor: b.floor,
                ..BlockState::default()
            };
            return Self::carve(&mut tmp, count, s).ok_or_else(exhausted);
        }
        if let Some(run) = Self::carve(&mut b, count, s) {
            self.maybe_prefetch(seq, &mut b, &st);
            return Ok(run);
        }
        // The current block can't hold the statement: use the spare, else
        // fetch one big enough. The rest of the old block becomes a gap.
        for _ in 0..3 {
            if let Some(spare) = b.spare.take()
                && b.cur.is_none_or(|(_, end)| spare.0 >= end)
            {
                let until = b.spare_until.take();
                b.install(spare, until);
                if let Some(run) = Self::carve(&mut b, count, s) {
                    self.maybe_prefetch(seq, &mut b, &st);
                    return Ok(run);
                }
            }
            let size = self.block_size(&b).max(need);
            let started = Instant::now();
            let mut r = self.inner.src.fetch(seq, size).await?;
            if r.1 <= b.floor {
                // The catalog is behind an `AUTO_INCREMENT = n` this
                // gateway saw: raise it, then fetch again.
                self.inner.src.raise(seq, b.floor - 1).await?;
                r = self.inner.src.fetch(seq, size).await?;
            }
            self.inner
                .fetched
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            b.install(r, self.until(started));
            b.cur_size = size;
            if let Some(run) = Self::carve(&mut b, count, s) {
                self.maybe_prefetch(seq, &mut b, &st);
                return Ok(run);
            }
        }
        Err(exhausted())
    }

    async fn raise(&self, seq: SeqId, at_least: i128) -> Result<()> {
        self.inner.src.raise(seq, at_least).await
    }
}

fn exhausted() -> SprigError {
    // MySQL's ER_AUTOINC_READ_FAILED.
    SprigError::standard(
        1467,
        *b"HY000",
        "Failed to read auto-increment value from storage engine",
    )
}

/// Retries a retryable failure (a conflicting records transaction) a few
/// times, with backoff.
async fn retry<T, F, Fut>(mut f: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut last = None;
    for attempt in 0..20u32 {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if e.retryable => {
                last = Some(e);
                // Exponential backoff with jitter, so two gateways that
                // lost the same certification race don't collide again.
                let jitter = u64::from(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |d| d.subsec_nanos())
                        % 1000,
                );
                let base = 1u64 << attempt.min(7);
                tokio::time::sleep(Duration::from_micros(base * 1000 + jitter * base)).await;
            }
            Err(e) => return Err(e),
        }
    }
    Err(last.unwrap_or_else(|| SprigError::internal("retry without attempts")))
}

pub mod records;
#[cfg(test)]
mod tests;
