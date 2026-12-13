//! The engine's transactions as a [`Unit`]: a batch is one transaction on
//! the node's unit, holding exclusive record locks on its keys, committed
//! with early lock release; its replies wait for the commit's durability
//! ticket, which also covers every pending version the batch read.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use bytes::Bytes;
use sprig_common::SprigError;
use sprig_engine::Engine;
use sprig_engine::keys::KeyRange;
use sprig_engine::txn::remote::ReadMark;
use sprig_engine::txn::{
    CommitPath, CommitTicket, Dir, Isolation, LockRequest, ReadMode, Txn, TxnOptions, Wait,
};

use crate::store::{Batch, StoreError, StoreResult, Ticket, Unit};
use crate::wall::TenantWall;

/// A commit's durability ticket.
#[derive(Debug, Clone)]
pub struct EngineTicket(CommitTicket);

impl Ticket for EngineTicket {
    async fn durable(&self) -> StoreResult<()> {
        self.0.wait_async().await.map_err(|e| conv(&e))
    }
}

fn conv(e: &SprigError) -> StoreError {
    // The DC lost its write permit (39501, SE2104): answered at once as
    // `-ERR` with the code, never retried here (the permit won't come back
    // within a batch's retries, and an outcome-unknown commit must not be
    // sent twice).
    if e.code() == Some(sprig_common::SprigCode::DcFenced) {
        return StoreError::fatal(e.to_string());
    }
    StoreError {
        message: e.message.clone(),
        retryable: e.retryable,
    }
}

/// One engine unit serving Redis databases.
#[derive(Clone)]
pub struct EngineUnit {
    path: Arc<dyn CommitPath>,
    /// The engine, when `path` is one (for its counters).
    engine: Option<Engine>,
    opts: TxnOptions,
    /// A fixed clock for tests (`i64::MIN`: the system's).
    clock: Arc<AtomicI64>,
    /// Whether another node is known to lead a unit (a replicated node's
    /// Raft view); `None`: never.
    elsewhere: Option<LeaderProbe>,
}

/// Answers whether another node is known to lead a unit.
pub type LeaderProbe = Arc<dyn Fn(u64) -> bool + Send + Sync>;

impl std::fmt::Debug for EngineUnit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineUnit")
            .field("engine", &self.engine)
            .finish_non_exhaustive()
    }
}

impl EngineUnit {
    /// Redis batches on any commit path (the engine, or the transaction
    /// layer's in-memory test path).
    #[must_use]
    pub fn new(path: Arc<dyn CommitPath>) -> Self {
        // Every read a command makes under a key it holds is a current
        // read; READ COMMITTED keeps the read view (scans only) short.
        let opts = TxnOptions::mysql().with_isolation(Isolation::ReadCommitted);
        Self {
            path,
            engine: None,
            opts,
            clock: Arc::new(AtomicI64::new(i64::MIN)),
            elsewhere: None,
        }
    }

    /// Redis batches on the node's engine.
    #[must_use]
    pub fn on_engine(engine: Engine) -> Self {
        let mut u = Self::new(Arc::new(engine.clone()));
        u.engine = Some(engine);
        u
    }

    /// Tells the unit how to learn that another node leads a unit, so a
    /// batch refused after a leadership change here is answered at once.
    #[must_use]
    pub fn with_leader_probe(mut self, probe: LeaderProbe) -> Self {
        self.elsewhere = Some(probe);
        self
    }

    /// Fixes the clock at `ms` for tests (`None`: the system's again).
    pub fn set_clock(&self, ms: Option<i64>) {
        self.clock.store(ms.unwrap_or(i64::MIN), Ordering::Relaxed);
    }

    /// The engine, when the unit runs on one.
    #[must_use]
    pub fn engine(&self) -> Option<&Engine> {
        self.engine.as_ref()
    }
}

/// A batch: one engine transaction.
#[derive(Debug)]
pub struct EngineBatch {
    txn: Txn,
    /// The keys `begin` locked, sorted.
    held: Vec<Bytes>,
    /// Every read is a current read (a script's batch).
    latest: bool,
    /// Where the batch's reads start, after its locks
    /// ([`Batch::restart_reads`]).
    mark: ReadMark,
}

impl EngineUnit {
    /// The unit `key` is placed in: its shard's when the database is split
    /// by hash slot (SE1646).
    fn unit_of(&self, key: &[u8]) -> u64 {
        match &self.engine {
            Some(e) => e.placed_unit(key).0,
            None => self.path.unit_of(key),
        }
    }
}

impl Unit for EngineUnit {
    type Batch = EngineBatch;

    async fn begin(&self, keys: Vec<Bytes>) -> StoreResult<EngineBatch> {
        let mut txn = Txn::begin_on(Arc::clone(&self.path), self.opts);
        for k in &keys {
            txn.lock(k, LockRequest::write())
                .await
                .map_err(|e| conv(&e))?;
        }
        let mark = txn.read_mark();
        Ok(EngineBatch {
            txn,
            held: keys,
            latest: false,
            mark,
        })
    }

    fn leader_epoch(&self, key: &[u8]) -> u64 {
        self.path.leader_epoch_of(self.unit_of(key))
    }

    fn led_elsewhere(&self, key: &[u8]) -> bool {
        self.elsewhere
            .as_ref()
            .is_some_and(|f| f(self.unit_of(key)))
    }

    fn now_ms(&self) -> i64 {
        match self.clock.load(Ordering::Relaxed) {
            i64::MIN => std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX)),
            ms => ms,
        }
    }
}

impl EngineBatch {
    /// Locks `key` (an element, counter or expiry entry under a key the
    /// batch already holds, so no other command can hold it: never waits).
    /// Another batch may still hold it for a moment after this one got the
    /// key: a commit gives its locks back a part of the lock table at a
    /// time, and a `FLUSHDB` holds what it deletes until it commits. That
    /// refusal is retryable, so the batch runs again after a short wait,
    /// waiting for its keys, rather than answering an error (SE2400).
    fn own(&mut self, key: &Bytes) -> StoreResult<()> {
        self.txn
            .lock_blocking(key, LockRequest::write().with_wait(Wait::NoWait))
            .map(|_| ())
            .map_err(|e| {
                let mut s = conv(&e);
                if matches!(
                    e.kind,
                    sprig_common::ErrorKind::Standard {
                        errno: 1205 | 3572,
                        ..
                    }
                ) {
                    s.retryable = true;
                }
                s
            })
    }
}

impl Batch for EngineBatch {
    type Ticket = EngineTicket;

    // Reads of keys the batch doesn't hold share one read view, opened at
    // its first such read (after `begin` took the batch's keys), so a
    // command never mixes a key's metadata from one moment with its
    // elements from another. A key the batch holds can't change under it,
    // so its latest version is the same as the view's, without opening
    // one (the hot-key path).
    fn get(&mut self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        if self.latest || self.held.binary_search_by(|k| k.as_ref().cmp(key)).is_ok() {
            return self.txn.read_current(key).map_err(|e| conv(&e));
        }
        self.txn.get_snapshot(key).map_err(|e| conv(&e))
    }

    fn scan_latest(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> StoreResult<Vec<(Bytes, Bytes)>> {
        let r = KeyRange::new(start, end);
        self.txn
            .scan_current(&r, Dir::Forward, limit)
            .map_err(|e| conv(&e))
    }

    fn scan(&mut self, start: &[u8], end: &[u8], limit: usize) -> StoreResult<Vec<(Bytes, Bytes)>> {
        let r = KeyRange::new(start, end);
        if self.latest {
            return self
                .txn
                .scan_current(&r, Dir::Forward, limit)
                .map_err(|e| conv(&e));
        }
        self.txn
            .scan(&r, Dir::Forward, limit, ReadMode::Snapshot)
            .map(|rows| rows.into_iter().map(|(k, v)| (Bytes::from(k), v)).collect())
            .map_err(|e| conv(&e))
    }

    fn scan_rev(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> StoreResult<Vec<(Bytes, Bytes)>> {
        let r = KeyRange::new(start, end);
        if self.latest {
            return self
                .txn
                .scan_current(&r, Dir::Reverse, limit)
                .map_err(|e| conv(&e));
        }
        self.txn
            .scan(&r, Dir::Reverse, limit, ReadMode::Snapshot)
            .map(|rows| rows.into_iter().map(|(k, v)| (Bytes::from(k), v)).collect())
            .map_err(|e| conv(&e))
    }

    async fn hold(&mut self, keys: Vec<Bytes>) -> StoreResult<()> {
        for k in &keys {
            self.txn
                .lock(k, LockRequest::write())
                .await
                .map_err(|e| conv(&e))?;
        }
        self.held.extend(keys);
        self.held.sort_unstable();
        Ok(())
    }

    fn read_latest(&mut self) {
        self.latest = true;
    }

    fn restart_reads(&mut self) -> StoreResult<bool> {
        self.txn.restart_read(self.mark).map_err(|e| conv(&e))
    }

    // One locking scan per page: on a unit led on another node, one
    // request locks the page's entries (and leaves them known as locked
    // here, so the deletes ask nothing more), where locking each entry
    // before its delete cost a round trip per entry (SE2400). Under a key
    // the batch holds nobody else can hold an entry, so nothing waits;
    // a `FLUSHDB` (`wait`) waits as a command waits for its keys.
    fn delete_page(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: usize,
        wait: bool,
    ) -> StoreResult<Option<Bytes>> {
        let r = KeyRange::new(start, end);
        let got = self
            .txn
            .scan_lock_blocking(
                &r,
                Dir::Forward,
                limit,
                if wait {
                    LockRequest::write()
                } else {
                    LockRequest::write().with_wait(Wait::NoWait)
                },
            )
            .map_err(|e| conv(&e))?;
        let last = got.last().map(|(k, _)| k.clone());
        for (k, _) in got {
            self.txn.delete(k).map_err(|e| conv(&e))?;
        }
        Ok(last)
    }

    fn put(&mut self, key: Bytes, value: Bytes) -> StoreResult<()> {
        self.own(&key)?;
        self.txn.put(key, value).map_err(|e| conv(&e))
    }

    fn delete(&mut self, key: Bytes) -> StoreResult<()> {
        self.own(&key)?;
        self.txn.delete(key).map_err(|e| conv(&e))
    }

    fn note(&mut self, tenant: u64, note: Vec<u8>) -> StoreResult<()> {
        self.txn
            .add_note_for_tenant(tenant, note)
            .map_err(|e| conv(&e))
    }

    fn commit(self) -> StoreResult<EngineTicket> {
        self.txn.commit().map(EngineTicket).map_err(|e| conv(&e))
    }
}

/// A batch inside a caller's own engine transaction (an SQL session's, for
/// `CALL sprig.kv_*`): it locks and writes in that transaction and never
/// commits, so the commands' writes, keyspace events and versions commit
/// or roll back with the caller's other writes. Keys outside the tenant's
/// part of the keyspace are refused, as a [`crate::Walled`] batch refuses
/// them.
pub struct SessionBatch<'a> {
    txn: &'a mut Txn,
    wall: TenantWall,
    /// How the batch waits for a key another transaction holds: as the
    /// caller's statements wait.
    lock: LockRequest,
    /// The keys it holds, sorted.
    held: Vec<Bytes>,
    latest: bool,
    /// The engine's error behind the last refusal, with its number (a lock
    /// wait timeout, a deadlock that ended the transaction): the caller
    /// answers that error rather than the batch's message.
    pub failure: Option<SprigError>,
}

impl std::fmt::Debug for SessionBatch<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionBatch")
            .field("tenant", &self.wall.tenant())
            .finish_non_exhaustive()
    }
}

impl<'a> SessionBatch<'a> {
    /// A batch of `tenant`'s keys in `txn`, waiting for keys as `lock` says.
    #[must_use]
    pub fn new(txn: &'a mut Txn, tenant: u64, lock: LockRequest) -> Self {
        Self {
            txn,
            wall: TenantWall::new(tenant),
            lock,
            held: Vec::new(),
            latest: false,
            failure: None,
        }
    }

    fn fail(&mut self, e: SprigError) -> StoreError {
        let s = conv(&e);
        self.failure = Some(e);
        s
    }

    fn holds(&self, key: &[u8]) -> bool {
        self.held.binary_search_by(|k| k.as_ref().cmp(key)).is_ok()
    }
}

/// [`SessionBatch`] never commits: its transaction's owner does.
#[derive(Debug, Clone, Copy)]
pub struct NoTicket;

impl Ticket for NoTicket {
    async fn durable(&self) -> StoreResult<()> {
        Ok(())
    }
}

impl Batch for SessionBatch<'_> {
    type Ticket = NoTicket;

    // As [`EngineBatch`]: a key the batch holds is read at its latest
    // version (with the transaction's own writes); others at the
    // transaction's read view.
    fn get(&mut self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        self.wall.key(key)?;
        let r = if self.latest || self.holds(key) {
            self.txn.read_current(key)
        } else {
            self.txn.get_snapshot(key)
        };
        r.map_err(|e| self.fail(e))
    }

    fn scan(&mut self, start: &[u8], end: &[u8], limit: usize) -> StoreResult<Vec<(Bytes, Bytes)>> {
        self.wall.range(start, end)?;
        let r = KeyRange::new(start, end);
        let out = if self.latest {
            self.txn.scan_current(&r, Dir::Forward, limit)
        } else {
            self.txn
                .scan(&r, Dir::Forward, limit, ReadMode::Snapshot)
                .map(|rows| rows.into_iter().map(|(k, v)| (Bytes::from(k), v)).collect())
        };
        out.map_err(|e| self.fail(e))
    }

    fn scan_rev(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> StoreResult<Vec<(Bytes, Bytes)>> {
        self.wall.range(start, end)?;
        let r = KeyRange::new(start, end);
        let out = if self.latest {
            self.txn.scan_current(&r, Dir::Reverse, limit)
        } else {
            self.txn
                .scan(&r, Dir::Reverse, limit, ReadMode::Snapshot)
                .map(|rows| rows.into_iter().map(|(k, v)| (Bytes::from(k), v)).collect())
        };
        out.map_err(|e| self.fail(e))
    }

    fn scan_latest(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> StoreResult<Vec<(Bytes, Bytes)>> {
        self.wall.range(start, end)?;
        let r = KeyRange::new(start, end);
        let out = self.txn.scan_current(&r, Dir::Forward, limit);
        out.map_err(|e| self.fail(e))
    }

    async fn hold(&mut self, keys: Vec<Bytes>) -> StoreResult<()> {
        self.wall.keys(&keys)?;
        for k in &keys {
            if let Err(e) = self.txn.lock(k, self.lock).await {
                return Err(self.fail(e));
            }
        }
        self.held.extend(keys);
        self.held.sort_unstable();
        self.held.dedup();
        Ok(())
    }

    fn read_latest(&mut self) {
        self.latest = true;
    }

    fn put(&mut self, key: Bytes, value: Bytes) -> StoreResult<()> {
        self.wall.key(&key)?;
        // An element, counter or expiry entry under a key the batch holds:
        // nobody else can hold it, so this never waits.
        let r = self
            .txn
            .lock_blocking(&key, LockRequest::write().with_wait(Wait::NoWait))
            .and_then(|_| self.txn.put(key, value));
        r.map_err(|e| self.fail(e))
    }

    fn delete(&mut self, key: Bytes) -> StoreResult<()> {
        self.wall.key(&key)?;
        let r = self
            .txn
            .lock_blocking(&key, LockRequest::write().with_wait(Wait::NoWait))
            .and_then(|_| self.txn.delete(key));
        r.map_err(|e| self.fail(e))
    }

    fn note(&mut self, tenant: u64, note: Vec<u8>) -> StoreResult<()> {
        if tenant != self.wall.tenant() {
            return Err(StoreError::fatal(format!(
                "tenant wall: a batch of tenant {}'s Redis databases named a note outside the tenant's keys",
                self.wall.tenant()
            )));
        }
        let r = self.txn.add_note_for_tenant(tenant, note);
        r.map_err(|e| self.fail(e))
    }

    fn commit(self) -> StoreResult<NoTicket> {
        Err(StoreError::fatal(
            "a batch inside a caller's transaction commits with that transaction",
        ))
    }
}

#[cfg(test)]
mod dc_fence_tests {
    use super::*;

    /// SE2104: 39501 reaches a Redis client as `-ERR` with the code, at
    /// once (never retried: an outcome-unknown commit must not run twice).
    #[test]
    fn a_fenced_dc_is_an_error_reply_never_retried() {
        let e = SprigError::new(
            sprig_common::SprigCode::DcFenced,
            "data center dc-a is fenced",
        );
        let s = conv(&e);
        assert!(!s.retryable);
        assert!(s.message.contains("39501"), "{}", s.message);
    }
}
