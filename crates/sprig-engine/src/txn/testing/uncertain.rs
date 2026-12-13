//! A commit path over an engine whose snapshot reads all go through the
//! remote-read path ([`crate::txn::remote`]) and read the same engine,
//! where one chosen read answers "uncertain" (SE2262): tests of the
//! server's multi-read callers force an uncertainty conflict on their
//! second read with it, without a second node.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use sprig_common::Result;

use crate::Engine;
use crate::keys::KeyRange;
use crate::log::Durability;
use crate::store::SortedStore;
use crate::txn::remote::{
    ReadAt, ReadOutcome, RemoteRead, ScanPage, ScanReq, Uncertain, UnitReader,
};
use crate::txn::{CommitPath, DurableTicket, TxnShared, hlc::Ts};

/// Remote reads of the engine itself, counted; read number `fail_at`
/// (from 1; 0: none) answers uncertain at the engine's clock now.
struct Reads {
    engine: Engine,
    calls: AtomicU64,
    fail_at: AtomicU64,
}

impl Reads {
    /// `Some` for the read that answers uncertain.
    fn fail<T>(&self, key: &[u8]) -> Option<RemoteRead<T>> {
        let n = self.calls.fetch_add(1, Ordering::AcqRel) + 1;
        if n != self.fail_at.load(Ordering::Acquire) {
            return None;
        }
        let now = self.engine.txn_shared().now();
        Some(RemoteRead {
            outcome: ReadOutcome::Uncertain(Uncertain {
                ts: now,
                key: key.to_vec(),
            }),
            observed: now,
            waited: Duration::ZERO,
        })
    }
}

impl UnitReader for Reads {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        if let Some(r) = self.fail(keys.first().copied().unwrap_or_default()) {
            return Ok(r);
        }
        self.engine.read_at_keys(at, keys)
    }

    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        if let Some(r) = self.fail(&req.range.start) {
            return Ok(r);
        }
        self.engine.read_at_scan(at, req)
    }
}

/// The commit path: everything as `engine`'s own, except that every
/// unit's snapshot reads go to [`Reads`].
pub struct UncertainReads {
    engine: Engine,
    reads: Arc<Reads>,
}

impl std::fmt::Debug for UncertainReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UncertainReads").finish_non_exhaustive()
    }
}

impl UncertainReads {
    /// A path over `engine` with no read failing yet.
    #[must_use]
    pub fn new(engine: Engine) -> Arc<Self> {
        Arc::new(Self {
            reads: Arc::new(Reads {
                engine: engine.clone(),
                calls: AtomicU64::new(0),
                fail_at: AtomicU64::new(0),
            }),
            engine,
        })
    }

    /// From now on, the `n`-th remote read (counting from the next one, 1
    /// first; 0: none) answers uncertain, once.
    pub fn fail_read(&self, n: u64) {
        let base = self.reads.calls.load(Ordering::Acquire);
        self.reads
            .fail_at
            .store(if n == 0 { 0 } else { base + n }, Ordering::Release);
    }

    /// Remote reads served so far.
    #[must_use]
    pub fn reads(&self) -> u64 {
        self.reads.calls.load(Ordering::Acquire)
    }

    /// Uncertainty restarts the engine counted.
    #[must_use]
    pub fn restarts(&self) -> u64 {
        self.engine
            .txn_shared()
            .stats
            .uncertain_restarts
            .load(Ordering::Relaxed)
    }
}

impl CommitPath for UncertainReads {
    fn store(&self) -> &dyn SortedStore {
        CommitPath::store(&self.engine)
    }
    fn shared(&self) -> &TxnShared {
        self.engine.txn_shared()
    }
    fn propose(&self, payload: Vec<u8>, durability: Option<Durability>) -> Result<DurableTicket> {
        CommitPath::propose(&self.engine, payload, durability)
    }
    fn applied_index(&self) -> u64 {
        CommitPath::applied_index(&self.engine)
    }
    fn unit_id(&self) -> u64 {
        CommitPath::unit_id(&self.engine)
    }
    fn unit_of(&self, key: &[u8]) -> u64 {
        CommitPath::unit_of(&self.engine, key)
    }
    fn notes_unit(&self) -> u64 {
        CommitPath::notes_unit(&self.engine)
    }
    fn propose_many(
        &self,
        parts: Vec<(u64, Vec<u8>)>,
        durability: Option<Durability>,
    ) -> Result<Vec<DurableTicket>> {
        CommitPath::propose_many(&self.engine, parts, durability)
    }
    fn propose_led(
        &self,
        unit: u64,
        epoch: u64,
        payload: Vec<u8>,
        durability: Option<Durability>,
    ) -> Result<DurableTicket> {
        CommitPath::propose_led(&self.engine, unit, epoch, payload, durability)
    }
    fn applied_index_of(&self, unit: u64) -> u64 {
        CommitPath::applied_index_of(&self.engine, unit)
    }
    fn leader_epoch_of(&self, unit: u64) -> u64 {
        CommitPath::leader_epoch_of(&self.engine, unit)
    }
    fn durable_in_order(&self) -> bool {
        CommitPath::durable_in_order(&self.engine)
    }
    fn settle(&self, ticket: &DurableTicket) -> Result<()> {
        CommitPath::settle(&self.engine, ticket)
    }
    /// A transaction routes snapshot reads elsewhere only on a path that
    /// follows (a replicated one).
    fn follows(&self) -> bool {
        true
    }
    fn follower_read(&self, unit: u64) -> Result<Option<Ts>> {
        CommitPath::follower_read(&self.engine, unit)
    }
    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        CommitPath::place_key(&self.engine, key)
    }
    fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        CommitPath::place_range(&self.engine, range)
    }
    fn remote_reads(&self) -> bool {
        true
    }
    fn remote_reader(&self, _unit: u64) -> Option<Arc<dyn UnitReader>> {
        Some(Arc::clone(&self.reads) as Arc<dyn UnitReader>)
    }
    fn max_offset_ms(&self) -> u64 {
        250
    }
}
