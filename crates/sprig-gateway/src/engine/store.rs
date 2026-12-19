//! The engine as the SQL backend sees it: a transaction on `sprig_engine`,
//! one statement's (autocommit) or the session's.
//!
//! - **Plain reads** ([`Tx::get`], [`Tx::scan`]) are consistent reads at the
//!   transaction's read view, with its own writes merged in. They take no
//!   lock.
//! - **Current reads** ([`Tx::lock_read`], [`Tx::scan_lock_where`],
//!   [`Tx::scan_lock_entries`]) lock, waiting on the runtime, and return
//!   the latest committed version (InnoDB's current read) with the
//!   transaction's own writes. At REPEATABLE READ and SERIALIZABLE a scan
//!   also locks the gaps it read, and a missing row's place. They never
//!   open the transaction's read view. An autocommit statement opens no
//!   earlier read view, so the snapshot-isolation check (1020) doesn't
//!   apply to it; in a session's transaction it applies to locking
//!   accesses of rows, as on MariaDB.
//! - **Writes** ([`Tx::put`], [`Tx::put_new`], [`Tx::insert`],
//!   [`Tx::delete`]) take the key's exclusive lock first; a new key also
//!   waits for other transactions' gap locks over its place.
//! - **Statements** of a session's transaction are atomic
//!   ([`Tx::begin_statement`], [`Tx::rollback_statement`]): a failed
//!   statement's writes go, its locks stay, the transaction stays open.
//!   Deadlock (1213), a snapshot conflict (1020) and a full lock table
//!   (1206) end the whole transaction ([`Tx::is_open`] then says so).
//! - **The end** ([`Tx::finish`]): the commit is queued in the log, the
//!   locks are released at once (early lock release), and the reply waits
//!   until the commit, and every pending version the statement read, is
//!   durable. Between statements the reply waits the same way for what
//!   the statement read ([`Tx::gate`]).

use bytes::Bytes;
use sprig_common::Result;
use sprig_engine::keys::KeyRange;
use sprig_engine::txn::{
    Dir, InsertLock, InsertProbe, Isolation, LockMode, LockRequest, Locked, ReadMode, Savepoint,
    Txn, TxnOptions, Wait,
};

use std::sync::Arc;

use super::assign::Env;
use super::keys::Space;
use super::table::TableDef;

/// DML's lock on an index entry, and on a row in an autocommit statement:
/// exclusive, waiting, without the snapshot check.
const CURRENT: LockRequest = LockRequest {
    mode: LockMode::Exclusive,
    wait: Wait::Block,
    check_snapshot: false,
};

/// A statement's or a session's transaction.
pub(crate) struct Tx {
    t: Txn,
    /// A session's transaction (several statements): locking accesses of
    /// rows make the snapshot-isolation check.
    session: bool,
    /// The session's rules for storing values, as last given.
    env: Env,
    /// The tables a session's transaction used, with their keyspaces: it
    /// keeps using them until it ends, and a definition change that copies
    /// a table's rows waits for it (as it waits for a metadata lock on
    /// the servers).
    held: Vec<(Arc<TableDef>, Space)>,
    /// The engine's address: which node's engine the writes go to
    /// (`ddl::note_write`).
    eng: usize,
    /// The document store's DDL lock, held shared from the first SQL write
    /// of a MongoDB collection until the transaction ends, so no index
    /// build or collection change runs between that write and the commit.
    doc_guard: Option<sprig_doc::docstore::WriteGuard>,
    /// The row changes per table so far (`stats::Counts`): a note of the
    /// commit, counted where it applies.
    counts: super::stats::Counts,
    /// `counts` when the current statement started.
    stmt_counts: super::stats::Counts,
    /// `counts` at each savepoint taken.
    marks: std::sync::Mutex<Vec<(Savepoint, super::stats::Counts)>>,
    /// What key-value calls inside the transaction release when it ends
    /// (`CALL sprig.kv_*`, SE1922): dropped with it, after its commit
    /// returned or with its rollback.
    kept: Vec<Box<dyn std::any::Any + Send + Sync>>,
    /// Graph statements run in the transaction (`INSERT INTO GRAPH` and
    /// the rest, SE1933): their commit check before the commit, their
    /// statistics' counters after it.
    graph: crate::graphs::engine::GraphEnds,
}

/// The tables SQL statements used in a transaction another front end lent
/// them ([`Tx::into_lent`]): its commit checks their definitions as
/// [`Tx::finish`] does, and until then they count as used (SE2633).
struct LentUses {
    eng: usize,
    held: Vec<(Arc<TableDef>, Space)>,
    /// Rows were written (only a transaction that wrote is checked).
    wrote: bool,
}

impl sprig_doc::docstore::CommitCheck for LentUses {
    fn check(&mut self) -> Result<Box<dyn sprig_doc::docstore::CommitScope>> {
        if !self.wrote {
            return Ok(Box::new(LentPassed {
                _guards: Vec::new(),
                gating: super::defdrain::Gating::default(),
            }));
        }
        let passed = super::defdrain::check(
            self.eng,
            self.held
                .iter()
                .map(|(d, sp)| (sp.tenant, sp.object, d.version)),
        )?;
        let gating = super::defdrain::gating(&passed);
        Ok(Box::new(LentPassed {
            _guards: passed,
            gating,
        }))
    }
}

/// A lent transaction's passed check: its guards, kept until the commit is
/// durable, and handed to the gate around the commit call (SE2631).
struct LentPassed {
    /// Held until dropped (a note waits for them).
    _guards: Vec<super::defdrain::Committing>,
    gating: super::defdrain::Gating,
}

impl sprig_doc::docstore::CommitScope for LentPassed {
    fn enter(&mut self, txn: u64) {
        self.gating.enter(txn);
    }
    fn leave(&mut self, txn: u64, committed: bool) {
        self.gating.leave(txn, committed);
    }
}

impl std::fmt::Debug for Tx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.t.fmt(f)
    }
}

impl Tx {
    /// Starts a transaction.
    ///
    /// # Errors
    /// The engine's.
    pub(crate) fn begin(e: &sprig_engine::Engine, opts: TxnOptions) -> Result<Self> {
        let mut t = e.begin(opts)?;
        // The transaction is its one statement, which starts now (at
        // SERIALIZABLE on MariaDB's port its read view opens here, so a row
        // it had to wait for and that was changed meanwhile is a snapshot
        // conflict, as there).
        t.begin_statement();
        Ok(Self {
            t,
            session: false,
            env: Env::STRICT,
            held: Vec::new(),
            eng: std::ptr::from_ref(e).addr(),
            doc_guard: None,
            counts: super::stats::Counts::default(),
            stmt_counts: super::stats::Counts::default(),
            marks: std::sync::Mutex::default(),
            kept: Vec::new(),
            graph: crate::graphs::engine::GraphEnds::default(),
        })
    }

    /// A read-only transaction reading every key as of `ts` (N2 M16 step 3,
    /// [`sprig_engine::Engine::begin_at`]): one view for its whole life,
    /// whose versions the engine keeps until it ends.
    ///
    /// # Errors
    /// 39110 when `ts` is older than the versions this node keeps.
    pub(crate) fn begin_at(
        e: &sprig_engine::Engine,
        opts: TxnOptions,
        ts: sprig_engine::keys::Ts,
    ) -> Result<Self> {
        Ok(Self {
            t: e.begin_at(opts, ts)?,
            session: false,
            env: Env::STRICT,
            held: Vec::new(),
            eng: std::ptr::from_ref(e).addr(),
            doc_guard: None,
            counts: super::stats::Counts::default(),
            stmt_counts: super::stats::Counts::default(),
            marks: std::sync::Mutex::default(),
            kept: Vec::new(),
            graph: crate::graphs::engine::GraphEnds::default(),
        })
    }

    /// Starts a session's transaction: its statements run one after the
    /// other in it until [`Tx::finish`] or [`Tx::rollback`].
    ///
    /// # Errors
    /// The engine's.
    pub(crate) fn begin_session(e: &sprig_engine::Engine, opts: TxnOptions) -> Result<Self> {
        Ok(Self {
            t: e.begin(opts)?,
            session: true,
            env: Env::STRICT,
            held: Vec::new(),
            eng: std::ptr::from_ref(e).addr(),
            doc_guard: None,
            counts: super::stats::Counts::default(),
            stmt_counts: super::stats::Counts::default(),
            marks: std::sync::Mutex::default(),
            kept: Vec::new(),
            graph: crate::graphs::engine::GraphEnds::default(),
        })
    }

    /// A session's transaction over `t`, an engine transaction another front
    /// end lent (a MongoDB transaction's, for an SQL statement on a table);
    /// [`Tx::into_lent`] gives it back.
    pub(crate) fn lent(e: &super::Engine, t: Txn) -> Self {
        Self {
            t,
            session: true,
            env: Env::STRICT,
            held: Vec::new(),
            eng: std::ptr::from_ref(&e.eng).addr(),
            doc_guard: None,
            counts: super::stats::Counts::default(),
            stmt_counts: super::stats::Counts::default(),
            marks: std::sync::Mutex::default(),
            kept: Vec::new(),
            graph: crate::graphs::engine::GraphEnds::default(),
        }
    }

    /// The engine transaction [`Tx::lent`] took, back to its lender, with
    /// the definition check its commit owes for the tables the statements
    /// used (SE2535, SE2633): the lender runs it before it commits, and
    /// the tables count as used here until then.
    pub(crate) fn into_lent(mut self) -> (Txn, Option<Box<dyn sprig_doc::docstore::CommitCheck>>) {
        let wrote = self.counts.tables().next().is_some();
        self.flush_counts();
        let held = std::mem::take(&mut self.held);
        let check: Option<Box<dyn sprig_doc::docstore::CommitCheck>> =
            (!held.is_empty()).then(|| {
                Box::new(LentUses {
                    eng: self.eng,
                    held,
                    wrote,
                }) as Box<dyn sprig_doc::docstore::CommitCheck>
            });
        (self.t, check)
    }

    /// Puts the row changes counted so far into notes of the commit (one
    /// per tenant), and starts counting afresh.
    fn flush_counts(&mut self) {
        for (tenant, note) in self.counts.notes() {
            if super::stats::home_elsewhere(tenant) {
                super::stats::count_here(&note);
            } else {
                let _ = self.t.add_note_for_tenant(tenant, note);
            }
        }
        self.counts = super::stats::Counts::default();
        self.stmt_counts = super::stats::Counts::default();
        self.marks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    /// The tables written and their definitions, for the statistics'
    /// check after the commit.
    fn written(&self) -> Vec<(u64, Arc<TableDef>)> {
        self.counts
            .tables()
            .filter_map(|(t, o)| {
                self.held
                    .iter()
                    .find(|(_, sp)| sp.tenant == t && sp.object == o)
                    .map(|(d, _)| (t, Arc::clone(d)))
            })
            .collect()
    }

    /// The session's rules for the statements that follow (its `sql_mode`
    /// and time zone now): given before each statement, since a `SET`
    /// between two statements of a transaction changes them. Without it a
    /// transaction runs in strict mode and UTC.
    pub(crate) fn set_env(&mut self, env: Env) {
        self.env = env;
    }

    /// The keyspace the transaction already uses for `def`.
    pub(crate) fn held(&self, def: &Arc<TableDef>) -> Option<Space> {
        self.held
            .iter()
            .find(|(d, _)| Arc::ptr_eq(d, def))
            .map(|(_, sp)| sp.clone())
    }

    /// The commit's definition check (SE2535) for a transaction that
    /// wrote, over the tables it holds and `extra` (tenant, object,
    /// catalog version of the definition used). What the check returns is
    /// kept until the transaction ends: a gateway's acknowledgement waits
    /// for the commits that passed it.
    ///
    /// # Errors
    /// 1412 when one of them has a newer definition this gateway
    /// acknowledged (`defdrain::check`).
    fn definitions_current(&mut self, extra: Option<(u64, u32, u64)>) -> Result<()> {
        if self.counts.tables().next().is_none() {
            return Ok(());
        }
        let passed = super::defdrain::check(
            self.eng,
            self.held
                .iter()
                .map(|(d, sp)| (sp.tenant, sp.object, d.version))
                .chain(extra),
        )?;
        for p in passed {
            self.kept.push(Box::new(p));
        }
        Ok(())
    }

    /// [`Tx::finish`]'s definition check (SE2535), also over `def` of
    /// `tenant`, which the transaction's one statement used without
    /// holding it.
    ///
    /// # Errors
    /// As for [`Tx::finish`]'s check: 1412.
    pub(crate) fn definition_current(&mut self, tenant: u64, def: &TableDef) -> Result<()> {
        match super::object_of(def) {
            Ok(o) => self.definitions_current(Some((tenant, o, def.version))),
            Err(_) => Ok(()),
        }
    }

    /// The transaction uses `def` through `sp` from now on.
    pub(crate) fn hold(&mut self, def: &Arc<TableDef>, sp: &Space) {
        self.held.push((Arc::clone(def), sp.clone()));
    }

    /// Keeps `held` until the transaction ends: what a key-value call in
    /// it must release once its commit returned or it rolled back (its
    /// keys' writes in flight, the clients blocked on them; SE1922).
    pub(crate) fn keep_until_end(&mut self, held: Box<dyn std::any::Any + Send + Sync>) {
        self.kept.push(held);
    }

    /// Whether the transaction holds the document store's DDL lock.
    pub(crate) fn holds_doc_guard(&self) -> bool {
        self.doc_guard.is_some()
    }

    /// Holds the document store's DDL lock until the transaction ends.
    pub(crate) fn keep_doc_guard(&mut self, g: sprig_doc::docstore::WriteGuard) {
        self.doc_guard = Some(g);
    }

    /// The request a locking access of a row makes in `mode`, waiting as
    /// the session's statements wait (with the snapshot check where the
    /// transaction makes it).
    pub(crate) fn row_lock_request(&self, mode: LockMode, wait: Wait) -> LockRequest {
        self.row_request(mode, wait)
    }

    /// The rules statements run under.
    pub(crate) fn env(&self) -> Env {
        self.env
    }

    /// Whether plain reads lock what they read: SERIALIZABLE inside a
    /// session's transaction (an autocommit read stays a consistent read).
    pub(crate) fn shared_reads(&self) -> bool {
        self.session && self.t.options().isolation == Isolation::Serializable
    }

    /// The options it runs with.
    pub(crate) fn options(&self) -> &TxnOptions {
        self.t.options()
    }

    /// The engine transaction itself, for the stream and queue calls made
    /// inside the session's transaction: their log notes and plain writes
    /// join its commit.
    pub(crate) fn engine_txn(&mut self) -> &mut Txn {
        &mut self.t
    }

    /// The engine transaction and the graph statements' end-of-transaction
    /// work, for a graph statement run inside the transaction (SE1933).
    pub(crate) fn graph_parts(&mut self) -> (&mut Txn, &mut crate::graphs::engine::GraphEnds) {
        (&mut self.t, &mut self.graph)
    }

    /// Whether the transaction is still open (a deadlock, a snapshot
    /// conflict or a full lock table ends it).
    pub(crate) fn is_open(&self) -> bool {
        self.t.state().is_open
    }

    /// A statement starts: its writes can be undone alone.
    pub(crate) fn begin_statement(&mut self) {
        self.stmt_counts.clone_from(&self.counts);
        self.t.begin_statement();
    }

    /// Undoes the current statement's writes; its locks stay. After an
    /// uncertainty conflict not restarted ([`Tx::restart_statement`]) it
    /// ends the transaction with 1213 instead (SE1613).
    pub(crate) fn rollback_statement(&mut self) {
        if self.is_open() {
            self.t.rollback_statement();
        }
        self.counts.clone_from(&self.stmt_counts);
    }

    /// Whether the current statement met an uncertainty conflict of a read
    /// of a shard led on another node (N2 M12, SE1613) it may restart from.
    pub(crate) fn restart_pending(&self) -> bool {
        self.t.restart_pending()
    }

    /// Restarts the current statement after an uncertainty conflict of a
    /// read of a shard led on another node (N2 M12, SE1613), when it met
    /// one: its writes are undone (its locks stay) and the read view moves
    /// up to the conflicting version. The caller runs the statement again,
    /// without [`Tx::begin_statement`], and only if none of its rows went to
    /// the client yet; otherwise it lets the error stand, and the
    /// statement's rollback ends the transaction with 1213. `false`:
    /// nothing to restart.
    ///
    /// # Errors
    /// Commits at or below the new view didn't finish on this node in time
    /// (39110, retryable).
    pub(crate) fn restart_statement(&mut self) -> Result<bool> {
        if !self.t.restart_pending() {
            return Ok(false);
        }
        self.counts.clone_from(&self.stmt_counts);
        Ok(self.t.restart_statement()?.is_some())
    }

    /// `SAVEPOINT`.
    pub(crate) fn savepoint(&self) -> Savepoint {
        let sp = self.t.savepoint();
        self.marks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((sp, self.counts.clone()));
        sp
    }

    /// `ROLLBACK TO SAVEPOINT`.
    pub(crate) fn rollback_to(&mut self, sp: Savepoint) {
        self.t.rollback_to(sp);
        let mut marks = self
            .marks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(i) = marks.iter().rposition(|(s, _)| *s == sp) {
            self.counts.clone_from(&marks[i].1);
            marks.truncate(i + 1);
        }
    }

    /// Waits until every pending version the transaction read so far is
    /// durable: a statement's answer inside a transaction goes out after
    /// it.
    ///
    /// # Errors
    /// The log failed first.
    pub(crate) async fn gate(&self) -> Result<()> {
        let g = self.t.reply_gate();
        if g.is_durable() {
            return Ok(());
        }
        g.wait_async().await
    }

    /// Whether locking accesses of rows make the snapshot-isolation check:
    /// in a session's transaction, and in any statement at SERIALIZABLE
    /// (MariaDB opens a view for an autocommit statement there too). The
    /// engine applies it only where MariaDB does: with a read view open.
    fn snapshot_checks(&self) -> bool {
        self.session || self.t.options().isolation == Isolation::Serializable
    }

    /// The request of a locking access to a row.
    fn row_request(&self, mode: LockMode, wait: Wait) -> LockRequest {
        LockRequest {
            mode,
            wait,
            check_snapshot: self.snapshot_checks(),
        }
    }

    /// One key at the read view.
    ///
    /// # Errors
    /// The store's.
    pub(crate) fn get(&mut self, key: &[u8]) -> Result<Option<Bytes>> {
        self.t.get_snapshot(key)
    }

    /// Several keys at the read view, in the order given: keys of a unit
    /// led on another node in one request per unit.
    ///
    /// # Errors
    /// The store's.
    pub(crate) fn get_many(&mut self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.t.get_snapshot_many(keys)
    }

    /// With `false`, scans leave the blocks they read from disk out of the
    /// block cache (a whole-table pass: SE1753).
    pub(crate) fn fill_cache(&mut self, fill: bool) {
        self.t.set_fill_cache(fill);
    }

    /// Up to `limit` entries of `[lo, hi)` at the read view, descending
    /// when `reverse`.
    ///
    /// # Errors
    /// The store's.
    pub(crate) fn scan(
        &mut self,
        lo: &[u8],
        hi: &[u8],
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let dir = if reverse { Dir::Reverse } else { Dir::Forward };
        let r = KeyRange::new(lo.to_vec(), hi.to_vec());
        Ok(self
            .t
            .scan(&r, dir, limit, ReadMode::Snapshot)?
            .into_iter()
            .map(|(k, v)| (Bytes::from(k), v))
            .collect())
    }

    /// [`Tx::scan`], whose pages read on a shard's leader elsewhere carry
    /// `filter` ([`super::pushdown`], SE2240): such a leader may leave out
    /// rows the filter refuses. The caller filters every row again. Besides
    /// the rows: how many the leaders read and left out. An empty `filter`
    /// sends none; a batch of a range read partly elsewhere is cut as a
    /// filtered one is, and may hold more than `limit` rows (SE2242).
    ///
    /// # Errors
    /// The store's.
    pub(crate) fn scan_pushed(
        &mut self,
        lo: &[u8],
        hi: &[u8],
        reverse: bool,
        limit: usize,
        filter: &Bytes,
    ) -> Result<(Vec<(Bytes, Bytes)>, u64)> {
        let dir = if reverse { Dir::Reverse } else { Dir::Forward };
        let r = KeyRange::new(lo.to_vec(), hi.to_vec());
        let (rows, left_out) = self.t.scan_filtered(&r, dir, limit, filter)?;
        Ok((
            rows.into_iter().map(|(k, v)| (Bytes::from(k), v)).collect(),
            left_out,
        ))
    }

    /// How many parts (shards' pieces) a plain read of `[lo, hi)` reads.
    pub(crate) fn placed_parts(&self, lo: &[u8], hi: &[u8]) -> usize {
        self.t
            .placed_parts(&KeyRange::new(lo.to_vec(), hi.to_vec()))
    }

    /// Whether a plain read of `[lo, hi)` reads some of it on a shard's
    /// leader elsewhere.
    pub(crate) fn reads_remotely(&mut self, lo: &[u8], hi: &[u8]) -> bool {
        lo < hi
            && self
                .t
                .reads_remotely(&KeyRange::new(lo.to_vec(), hi.to_vec()))
    }

    /// A locking read of `[lo, hi)`, the rows of a table in key order:
    /// up to `limit` rows that `keep(key, value)` accepts, each as it is
    /// now (the latest committed version, or this transaction's own) and
    /// locked in `mode`. At REPEATABLE READ and SERIALIZABLE the stretch
    /// read is gap-locked too (no other transaction can insert into it),
    /// and every row read stays locked; at READ COMMITTED a row `keep`
    /// refuses is unlocked again. `semi_consistent`: an `UPDATE` or
    /// `DELETE` scanning the primary key (at READ COMMITTED a row another
    /// transaction holds is judged on its committed version first, and
    /// not waited for when `keep` refuses it; `keep` may then run twice).
    /// The transaction's read view isn't opened (InnoDB opens it at the
    /// first plain read only).
    ///
    /// # Errors
    /// As for [`Tx::lock_read`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn scan_lock_where<F>(
        &mut self,
        lo: &[u8],
        hi: &[u8],
        reverse: bool,
        limit: usize,
        mode: LockMode,
        wait: Wait,
        semi_consistent: bool,
        keep: F,
    ) -> Result<Vec<(Bytes, Bytes)>>
    where
        F: FnMut(&[u8], &[u8]) -> bool + Send,
    {
        if lo >= hi {
            return Ok(Vec::new());
        }
        let dir = if reverse { Dir::Reverse } else { Dir::Forward };
        let r = KeyRange::new(lo.to_vec(), hi.to_vec());
        let req = self.row_request(mode, wait);
        self.t
            .scan_lock_where(&r, dir, limit, req, semi_consistent, keep)
            .await
    }

    /// A locking read of the index entries in `[lo, hi)`: up to `limit`,
    /// each locked in `mode` (with the gap between them at REPEATABLE READ
    /// and SERIALIZABLE). The rows they point at are locked one by one
    /// with [`Tx::lock_read`].
    ///
    /// # Errors
    /// As for [`Tx::lock_read`], without 1020 (the snapshot check is the
    /// rows').
    pub(crate) async fn scan_lock_entries(
        &mut self,
        lo: &[u8],
        hi: &[u8],
        limit: usize,
        mode: LockMode,
        wait: Wait,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        if lo >= hi {
            return Ok(Vec::new());
        }
        let r = KeyRange::new(lo.to_vec(), hi.to_vec());
        let req = LockRequest {
            mode,
            wait,
            check_snapshot: false,
        };
        self.t.scan_lock(&r, Dir::Forward, limit, req).await
    }

    /// A locking read of row `key` (`FOR UPDATE`, `FOR SHARE`, DML's read
    /// of a row): `None` when `SKIP LOCKED` skipped it, else its latest
    /// committed value (or this transaction's own).
    ///
    /// # Errors
    /// A lock error: 1205 (a timeout, MariaDB's `NOWAIT`) or 3572 (MySQL's
    /// `NOWAIT`) with the statement undone; 1213, and 1020 in a session's
    /// transaction on MariaDB's port, with the transaction rolled back. Or
    /// the store's.
    pub(crate) async fn lock_read(
        &mut self,
        key: &Bytes,
        mode: LockMode,
        wait: Wait,
    ) -> Result<Option<Option<Bytes>>> {
        let req = self.row_request(mode, wait);
        match self.t.lock_get(key, req).await? {
            Locked::Row(v) => Ok(Some(v)),
            Locked::Skipped => Ok(None),
        }
    }

    /// A locking read of key `key` in `mode`, waiting, without the
    /// snapshot check (a foreign key's lookup of a parent or child entry):
    /// its latest committed value (or this transaction's own), `None`
    /// inside when it doesn't exist (its place is then locked against
    /// inserts at REPEATABLE READ and SERIALIZABLE).
    ///
    /// # Errors
    /// A lock error (1205, 1213), or the store's.
    #[allow(clippy::option_option)] // skipped, missing, or the row: as `lock_read`
    pub(crate) async fn lock_key(
        &mut self,
        key: &Bytes,
        mode: LockMode,
    ) -> Result<Option<Option<Bytes>>> {
        let req = LockRequest {
            mode,
            wait: Wait::Block,
            check_snapshot: false,
        };
        match self.t.lock_get(key, req).await? {
            Locked::Row(v) => Ok(Some(v)),
            Locked::Skipped => Ok(None),
        }
    }

    /// [`Tx::lock_read`] for a thread that may block (the planner's
    /// synchronous section, off the runtime's worker).
    ///
    /// # Errors
    /// As for [`Tx::lock_read`].
    #[allow(clippy::option_option)] // skipped, missing, or the row: as `lock_read`
    pub(crate) fn lock_read_blocking(
        &mut self,
        key: &Bytes,
        mode: LockMode,
        wait: Wait,
    ) -> Result<Option<Option<Bytes>>> {
        let req = self.row_request(mode, wait);
        match self.t.lock_get_blocking(key, req)? {
            Locked::Row(v) => Ok(Some(v)),
            Locked::Skipped => Ok(None),
        }
    }

    /// A locking read of the keys in `[lo, hi)` (rows or index entries),
    /// up to `limit`, each locked in `mode`, with the stretch read
    /// gap-locked at REPEATABLE READ and SERIALIZABLE; for a thread that may
    /// block. `rows`: the keys are a table's rows (the snapshot check
    /// applies to them).
    ///
    /// # Errors
    /// As for [`Tx::lock_read`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn scan_lock_blocking(
        &mut self,
        lo: &[u8],
        hi: &[u8],
        reverse: bool,
        limit: usize,
        mode: LockMode,
        wait: Wait,
        rows: bool,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        if lo >= hi {
            return Ok(Vec::new());
        }
        let dir = if reverse { Dir::Reverse } else { Dir::Forward };
        let r = KeyRange::new(lo.to_vec(), hi.to_vec());
        let req = if rows {
            self.row_request(mode, wait)
        } else {
            LockRequest {
                mode,
                wait,
                check_snapshot: false,
            }
        };
        self.t.scan_lock_blocking(&r, dir, limit, req)
    }

    /// What ends this transaction's lock wait from another task
    /// (`KILL QUERY`, a statement time limit).
    pub(crate) fn interrupt_handle(&self) -> sprig_engine::txn::InterruptHandle {
        self.t.interrupt_handle()
    }

    /// Whether the session follows MySQL (where the two servers lock
    /// differently).
    pub(crate) fn mysql(&self) -> bool {
        self.t.options().persona == sprig_engine::txn::Persona::MySql
    }

    /// READ COMMITTED: gives up the lock on row `key`, which the statement's
    /// `WHERE` refused (unless the transaction wrote it). Other levels
    /// keep every lock they took.
    pub(crate) fn unlock_unmatched(&mut self, key: &Bytes) {
        if self.session && self.t.options().isolation == Isolation::ReadCommitted {
            self.t.unlock(key);
        }
    }

    /// Writes `key`, which exists and which the transaction locked (a row
    /// it read for an `UPDATE`), locking it first otherwise.
    ///
    /// # Errors
    /// A lock error, or the transaction is too big.
    pub(crate) async fn put(&mut self, key: Bytes, value: Bytes) -> Result<()> {
        self.t.lock(&key, CURRENT).await?;
        super::ddl::note_write(self.eng, &key);
        self.counts.add(&key, 0);
        self.t.put(key, value)
    }

    /// Writes `key`, which may be new (a non-unique index entry): its
    /// exclusive lock is taken, and another transaction's gap lock over
    /// its place is waited for on the runtime, before it is written.
    ///
    /// # Errors
    /// As for [`Tx::put`].
    pub(crate) async fn put_new(&mut self, key: Bytes, value: Bytes) -> Result<()> {
        self.t.lock_insert(&key, InsertLock::replace()).await?;
        super::ddl::note_write(self.eng, &key);
        self.t.put(key, value)
    }

    /// Writes `key` (`row`: a table row, not an index entry), which must
    /// not exist: `false` (nothing written) when it does; the duplicate's
    /// lock is then kept, as InnoDB keeps it.
    /// Another transaction's gap lock over the key's place is waited for.
    ///
    /// # Errors
    /// As for [`Tx::put`].
    pub(crate) async fn insert(&mut self, key: Bytes, value: Bytes, row: bool) -> Result<bool> {
        // In a session's transaction on MariaDB's port a duplicate row
        // newer than the read view is a snapshot conflict (1020), not a
        // duplicate key, as there.
        let how = if row && self.snapshot_checks() {
            InsertLock::insert().with_snapshot_check()
        } else {
            InsertLock::insert()
        };
        match self.t.lock_insert(&key, how).await? {
            InsertProbe::Exists(_) => Ok(false),
            InsertProbe::Free => {
                super::ddl::note_write(self.eng, &key);
                self.counts.add(&key, 1);
                self.t.put(key, value)?;
                Ok(true)
            }
        }
    }

    /// [`Tx::delete`] of a key that may not exist, not counted as a row
    /// gone (an online rewrite's copy in the next generation, SE1665).
    ///
    /// # Errors
    /// As for [`Tx::put`].
    pub(crate) async fn delete_uncounted(&mut self, key: Bytes) -> Result<()> {
        self.t.lock(&key, CURRENT).await?;
        super::ddl::note_write(self.eng, &key);
        self.t.delete(key)
    }

    /// Deletes `key`, locking it first.
    ///
    /// # Errors
    /// As for [`Tx::put`].
    pub(crate) async fn delete(&mut self, key: Bytes) -> Result<()> {
        self.t.lock(&key, CURRENT).await?;
        super::ddl::note_write(self.eng, &key);
        self.counts.add(&key, -1);
        self.t.delete(key)
    }

    /// `XA PREPARE`: the transaction's writes and exclusive locks are kept
    /// under `xid` (durable when the ticket is), and the transaction is
    /// over for this session: the engine holds it until an `XA COMMIT` or
    /// `XA ROLLBACK` of `xid`.
    ///
    /// # Errors
    /// The engine's (the xid is taken, the log refused).
    pub(crate) fn xa_prepare(&mut self, xid: &[u8]) -> Result<sprig_engine::txn::DurableTicket> {
        self.definitions_current(None)?;
        self.flush_counts();
        self.t.xa_prepare(xid)
    }

    /// Commits and waits until the writes, and every pending version read,
    /// are durable.
    ///
    /// # Errors
    /// The log refused the commit, or failed before it was durable.
    pub(crate) async fn finish(mut self) -> Result<()> {
        // A table used under an older definition than this gateway
        // acknowledged: 1412, rolled back as it is dropped (SE2535).
        self.definitions_current(None)?;
        let written = self.written();
        self.flush_counts();
        // A graph statement's commit check (39906): refused, the
        // transaction rolls back as it is dropped.
        self.graph.before_commit(&mut self.t)?;
        let graph = std::mem::take(&mut self.graph);
        // Its gate, inside the call, counts it as past its commit point,
        // or refuses it if a note doomed it (SE2631).
        let gating = super::defdrain::gating(
            self.kept
                .iter()
                .filter_map(|k| (**k).downcast_ref::<super::defdrain::Committing>()),
        );
        let ticket = gating.around(self.t.id(), || self.t.commit())?;
        ticket.wait_async().await?;
        graph.after_commit();
        for (tenant, def) in &written {
            super::stats::wrote(*tenant, def);
        }
        Ok(())
    }

    /// Commits without waiting for durability: the caller waits on the
    /// ticket. A walk over a whole table that commits batch after batch
    /// waits once, for its last batch (the log makes commits durable in
    /// order, so the earlier ones are durable by then).
    ///
    /// # Errors
    /// The log refused the commit.
    pub(crate) fn commit_queued(mut self) -> Result<sprig_engine::txn::CommitTicket> {
        let written = self.written();
        self.flush_counts();
        self.graph.before_commit(&mut self.t)?;
        let graph = std::mem::take(&mut self.graph);
        let ticket = self.t.commit()?;
        // The counters are estimates: counted once the commit is queued.
        graph.after_commit();
        for (tenant, def) in &written {
            super::stats::wrote(*tenant, def);
        }
        Ok(ticket)
    }

    /// Rolls back: the writes go and every lock is released.
    pub(crate) fn rollback(self) {
        self.t.rollback();
    }
}
