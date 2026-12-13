//! A rewriting column change made online across nodes and shards (N2 M16
//! step 5b, SE1665): the table's next row generation is built as F1 builds
//! an index.
//!
//! ```text
//! prepare   the statement runs once with `ddl::REWRITE` set: the engine
//!           works the change out and, instead of copying the rows, records
//!           the next generation in the layout record (`layout::Building`:
//!           the new definition's text, how each column converts, the index
//!           numbers) and answers that it prepared it; nothing is published
//! delete_only  the old definition is published again with the engine's
//!           state option on its primary key (`sprig_state`='delete_only'),
//!           and every node serving the tenant holds it: a write that
//!           changes or deletes a row deletes its copy in the next
//!           generation (and the copy's index entries), and adds none
//! write_only   the same with 'write_only': every write also writes the
//!           row, converted, with its entries in the new definition's
//!           indexes, into the next generation
//! backfill  each source shard read on its leader at a snapshot taken after
//!           write_only, each row converted and written with its entries as
//!           versions at that snapshot through `Ingest` (step 4's
//!           machinery, `Engine::backfill_at`); the unique indexes then
//!           checked from a newer snapshot
//! backfilled   the same with 'backfilled' (SE2002): writes go on as in
//!           write_only, and every node holds it before the switch. A
//!           statement at it checks the job's record at its read view
//!           ([`NextGen::fence`]: switched or gone is 1412), and a write
//!           finds the row's copy as the conversion of the row it replaces
//!           (else a newer definition wrote it: 1412), so a node a version
//!           behind the switch neither reads the old generation after it
//!           nor overwrites what the new definition wrote
//! switch    the statement runs again with `ddl::REWRITE` in its switch
//!           mode: the prepared generation becomes the table's (one
//!           catalog version, the layout record's usual pending change),
//!           the old generation is collected
//! ```
//!
//! A value a writer can't convert (or a duplicate in a unique index of the
//! new definition) never fails the client's write: the job's record is
//! marked failed in the writer's transaction, and the change rolls back
//! (back through `delete_only` to no state, the next generation's keys
//! deleted) with that error, as the one-node copy answered it. The switch
//! reads the mark in its own transaction under the record's lock, so a
//! failure either lands before it (the switch refuses) or finds the job
//! switched (the writer, a definition behind, gets 1412 and retries).

use std::sync::Arc;

use bytes::Bytes;
use sprig_api::proto::internal::UnitCondition;
use sprig_common::{ErrorKind, Result, SprigError};
use sprig_engine::txn::LockMode;

use super::alter::Plan;
use super::ddl::{self, Session};
use super::ddljob::{DdlJob, JobKind, JobState};
use super::keys::{self, Space};
use super::layout::{Building, Layout};
use super::row::{self, Datum};
use super::store::Tx;
use super::table::{GenState, TableDef};
use super::{Engine, exec};

/// The index name a backfill of a next generation's rows goes by (in
/// `UnitBackfillRequest.index`): no index name holds a NUL. The rows the
/// shard's backfill read before the call follow it (row numbers in
/// messages).
pub(crate) const ROWS: &str = "\u{0}rows";

/// The name a rows backfill of a shard with `before` rows read so far goes
/// by.
pub(crate) fn rows_name(before: u64) -> String {
    format!("{ROWS}{before}")
}

/// The most conditions an online rewrite outside strict mode lists for
/// its statement (`max_error_count`'s default; it counts them all, SE2058).
pub(crate) const MAX_CONDITIONS: usize = 64;

/// Lists `conds`, raised converting the row at `key`, after `first` while
/// it holds fewer than `keep`: each with the row's key under shard 0, so
/// the lists of a table's shards merge in the table's key order.
pub(crate) fn note_conditions(
    first: &mut Vec<UnitCondition>,
    keep: usize,
    key: &[u8],
    conds: Vec<super::assign::Condition>,
) {
    for c in conds {
        if first.len() >= keep {
            return;
        }
        first.push(UnitCondition {
            code: u32::from(c.code),
            note: c.level == super::assign::Level::Note,
            message: c.message,
            key: sprig_engine::shards::with_shard(key, 0),
        });
    }
}

/// The shards' conditions (each its count, and its first ones in key
/// order) merged: the first `max` in key order, and how many more there
/// were.
pub(crate) fn merge_conditions(
    shards: impl IntoIterator<Item = (u64, Vec<UnitCondition>)>,
    max: usize,
) -> (Vec<super::assign::Condition>, u64) {
    let (mut total, mut all) = (0u64, Vec::new());
    for (noted, first) in shards {
        total += noted;
        all.extend(first);
    }
    // Stable: a row's own conditions keep their order.
    all.sort_by(|a, b| a.key.cmp(&b.key));
    all.truncate(max);
    let kept: Vec<_> = all
        .into_iter()
        .map(|c| super::assign::Condition {
            level: if c.note {
                super::assign::Level::Note
            } else {
                super::assign::Level::Warning
            },
            code: u16::try_from(c.code).unwrap_or(u16::MAX),
            message: c.message,
        })
        .collect();
    let more = total.saturating_sub(kept.len() as u64);
    (kept, more)
}

/// The rows read before a call, when `index` names a rows backfill.
pub(crate) fn rows_kind(index: &str) -> Option<u64> {
    index
        .strip_prefix(ROWS)
        .map(|n| n.parse().unwrap_or_default())
}

/// A copy of `e` (the error type isn't `Clone`): its kind, text and retry
/// flag.
pub(crate) fn copy_error(e: &SprigError) -> SprigError {
    SprigError {
        kind: e.kind,
        message: e.message.clone(),
        retryable: e.retryable,
        source: None,
    }
}

/// A failure as a job's record keeps it: (errno, SQLSTATE, message).
pub(crate) fn failure_of(e: &SprigError) -> (u16, String, String) {
    match e.kind {
        ErrorKind::Standard { errno, sqlstate } | ErrorKind::Backend { errno, sqlstate } => (
            errno,
            String::from_utf8_lossy(&sqlstate).into_owned(),
            e.message.clone(),
        ),
        ErrorKind::Sprig(_) => (0, String::new(), e.message.clone()),
    }
}

/// The error a job's record keeps, as the statement answers it.
pub(crate) fn failure_error(f: &(u16, String, String)) -> SprigError {
    let (errno, state, msg) = f;
    if *errno == 0 {
        return SprigError::internal(msg.clone());
    }
    let mut s = *b"HY000";
    if let Some(b) = state.as_bytes().get(..5) {
        s.copy_from_slice(b);
    }
    SprigError::standard(*errno, s, msg.clone())
}

/// The next generation a table's writers keep (see the module notes).
pub(crate) struct NextGen {
    /// The state the definition names.
    pub state: GenState,
    /// The new definition.
    pub d1: Arc<TableDef>,
    /// The new definition's keyspace: the next generation and the new
    /// index numbers.
    pub sp1: Space,
    /// How the rows convert.
    pub plan: Plan,
    /// The statement's rules for storing values.
    pub sess: Session,
    /// The `CHECK` constraints every row must pass.
    pub validate: Vec<usize>,
    /// The statement's time.
    pub now: (i64, u32),
}

impl std::fmt::Debug for NextGen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NextGen")
            .field("state", &self.state)
            .field("generation", &self.sp1.layout.row_gen)
            .finish_non_exhaustive()
    }
}

impl NextGen {
    /// The next generation `b` of table `object` in state `state`, as the
    /// writers of definition `def` keep it.
    ///
    /// # Errors
    /// The recorded definition doesn't read (a bug: the engine wrote it).
    pub(crate) fn load(
        tenant: u64,
        object: u32,
        def: &TableDef,
        b: &Building,
        state: GenState,
    ) -> Result<Self> {
        let d1 = super::table::parse(def.object, def.version, def.db, &b.text).map_err(|why| {
            SprigError::internal(format!("engine: an online rewrite's definition: {why}"))
        })?;
        let ids: Vec<u16> = d1
            .index_sigs
            .iter()
            .map(|s| {
                b.indexes
                    .entries
                    .iter()
                    .find(|e| e.sig == *s)
                    .map(|e| e.id)
                    .ok_or_else(|| {
                        SprigError::internal("engine: an online rewrite's index has no number")
                    })
            })
            .collect::<Result<_>>()?;
        let sp1 = Space {
            tenant,
            object,
            ids: Arc::from(ids),
            first_format: false,
            layout: Arc::new(Layout {
                current: b.ver.schema()?,
                older: Vec::new(),
                row_gen: b.generation,
                restart_counter: false,
                next: None,
            }),
        };
        Ok(Self {
            state,
            d1,
            sp1,
            plan: Plan {
                ver: b.ver.clone(),
                src: b.src.clone(),
                convert: true,
                reports_rows: b.reports_rows,
                copies_type: true,
                changes_column: true,
                next_col: 0,
            },
            sess: Session {
                env: b.env,
                wait: std::time::Duration::from_secs(1),
                db: b.db.clone(),
                conn: 0,
                account: (String::new(), String::new()),
            },
            validate: b.validate.clone(),
            now: b.now,
        })
    }

    /// Row `old` of definition `d0` as the new definition holds it; `n`:
    /// its number (messages).
    ///
    /// # Errors
    /// The servers' errors for a value the new definition can't hold.
    pub(crate) fn convert(&self, d0: &TableDef, old: &[Datum], n: u64) -> Result<Vec<Datum>> {
        ddl::convert_row(
            d0,
            &self.d1,
            &self.plan,
            &self.sess,
            &self.validate,
            self.now,
            old,
            n,
        )
    }

    /// [`Self::convert`], with the notes and warnings the conversion raised
    /// (outside strict mode, SE2058).
    ///
    /// # Errors
    /// The servers' errors for a value the new definition can't hold.
    pub(crate) fn convert_noting(
        &self,
        d0: &TableDef,
        old: &[Datum],
        n: u64,
    ) -> Result<(Vec<Datum>, Vec<super::assign::Condition>)> {
        ddl::convert_row_noting(
            d0,
            &self.d1,
            &self.plan,
            &self.sess,
            &self.validate,
            self.now,
            old,
            n,
        )
    }

    /// The keys and values of converted row `new` in the next generation:
    /// the row first, then its entry in each index of the new definition.
    ///
    /// # Errors
    /// A value of the wrong type (a bug).
    pub(crate) fn keys_of(&self, new: &[Datum]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let (sp1, d1) = (&self.sp1, &*self.d1);
        let key = keys::row_key_of(sp1, d1, new)
            .ok_or_else(|| SprigError::internal("engine: a key value of the wrong type"))?;
        let mut out = Vec::with_capacity(1 + d1.indexes.len());
        out.push((key, row::encode(d1, sp1, new)?.to_vec()));
        for ix in 0..d1.indexes.len() {
            let (k, v) = keys::index_entry(sp1, d1, ix, new)
                .ok_or_else(|| SprigError::internal("engine: an index value of the wrong type"))?;
            out.push((k, v.to_vec()));
        }
        Ok(out)
    }

    /// A statement at this definition, at `tx`'s read view (SE2002): in
    /// `backfilled`, the table's rewrite job must not have switched (the
    /// record must still be a rewrite's, not public). A switch the view
    /// sees committed before it, and so did every write under the new
    /// definition, which this definition's generation doesn't hold.
    ///
    /// # Errors
    /// 1412 when the change switched or ended; the store's.
    pub(crate) fn fence(&self, tx: &mut Tx) -> Result<()> {
        if self.state != GenState::Backfilled {
            return Ok(());
        }
        let object = self.sp1.object;
        let job = tx
            .get(&keys::online_mark(self.sp1.tenant, object))?
            .and_then(|v| DdlJob::decode(object, &v));
        match job {
            Some(j) if j.kind == JobKind::Rewrite && j.state < JobState::Public => Ok(()),
            _ => Err(ddl::definition_changed()),
        }
    }

    /// A write changed or deleted row `old` (of definition `d0`): its copy
    /// in the next generation goes, with the copy's index entries (blind
    /// deletes: the copy may not be written yet, and a backfill writing it
    /// later writes under them). In `backfilled` the copy is locked and
    /// must be the conversion of `old` (SE2002).
    ///
    /// # Errors
    /// 1412 in `backfilled` when the copy isn't `old`'s conversion (a write
    /// under the new definition changed it); a lock error; the store's.
    pub(crate) async fn removed(&self, tx: &mut Tx, d0: &TableDef, old: &[Datum]) -> Result<()> {
        // A row that doesn't convert has no copy: its conversion failed the
        // job (a writer's or the backfill's).
        let Ok(c) = self.convert(d0, old, 1) else {
            return Ok(());
        };
        let (sp1, d1) = (&self.sp1, &*self.d1);
        if let Some(k) = keys::row_key_of(sp1, d1, &c) {
            let k = Bytes::from(k);
            if self.state == GenState::Backfilled {
                // Every row has its copy once the generation is backfilled;
                // a write that read `old` from this definition's generation
                // finds the copy changed or gone only when a write under
                // the new one (past the switch) made it so.
                let now = tx.lock_key(&k, LockMode::Exclusive).await?.flatten();
                if now.as_deref() != Some(&row::encode(d1, sp1, &c)?[..]) {
                    return Err(ddl::definition_changed());
                }
            }
            tx.delete_uncounted(k).await?;
        }
        for ix in 0..d1.indexes.len() {
            if let Some((k, _)) = keys::index_entry(sp1, d1, ix, &c) {
                tx.delete(Bytes::from(k)).await?;
            }
        }
        Ok(())
    }

    /// A write wrote row `new` (of definition `d0`): in `write_only` and
    /// `backfilled`, its copy goes into the next generation, with its
    /// entries. A value that doesn't convert, or a duplicate in a unique
    /// index of the new definition, marks the job failed instead (the
    /// client's write goes on).
    ///
    /// # Errors
    /// 1412 when the change already switched (or ended), and in
    /// `backfilled` when a copy is there for a row that wasn't (a write
    /// under the new definition made it); a lock error; the store's.
    pub(crate) async fn written(&self, tx: &mut Tx, d0: &TableDef, new: &[Datum]) -> Result<()> {
        if self.state == GenState::DeleteOnly {
            return Ok(());
        }
        let c = match self.convert(d0, new, 1) {
            Ok(c) => c,
            Err(e) => return self.fail(tx, &e).await,
        };
        let (sp1, d1) = (&self.sp1, &*self.d1);
        let undo = tx.savepoint();
        let key = keys::row_key_of(sp1, d1, &c)
            .ok_or_else(|| SprigError::internal("engine: a key value of the wrong type"))?;
        let key = Bytes::from(key);
        // The row's old copy, if it had one, went in this write
        // (`removed`): in `backfilled` a copy still there is a newer
        // definition's row.
        if self.state == GenState::Backfilled
            && tx
                .lock_key(&key, LockMode::Exclusive)
                .await?
                .flatten()
                .is_some()
        {
            tx.rollback_to(undo);
            return Err(ddl::definition_changed());
        }
        tx.put_new(key, row::encode(d1, sp1, &c)?).await?;
        for ix in 0..d1.indexes.len() {
            let x = &d1.indexes[ix];
            let (k, v) = keys::index_entry(sp1, d1, ix, &c)
                .ok_or_else(|| SprigError::internal("engine: an index value of the wrong type"))?;
            if x.unique && !x.cols.iter().any(|&ci| c[ci].is_null()) {
                if !tx.insert(Bytes::from(k), v, false).await? {
                    tx.rollback_to(undo);
                    let name = if self.sess.env.mysql {
                        format!("{}.{}", d1.name, x.name)
                    } else {
                        x.name.clone()
                    };
                    let e = exec::duplicate(d1, &x.cols, &c, &name);
                    return self.fail(tx, &e).await;
                }
            } else {
                tx.put_new(Bytes::from(k), v).await?;
            }
        }
        Ok(())
    }

    /// Marks the table's rewrite job failed with `e`, in the writer's
    /// transaction.
    async fn fail(&self, tx: &mut Tx, e: &SprigError) -> Result<()> {
        let object = self.sp1.object;
        let k = Bytes::from(keys::online_mark(self.sp1.tenant, object));
        let job = tx
            .lock_key(&k, LockMode::Exclusive)
            .await?
            .flatten()
            .and_then(|v| DdlJob::decode(object, &v));
        match job {
            Some(mut j) if j.kind == JobKind::Rewrite && j.state < JobState::Public => {
                if j.failed.is_none() {
                    tracing::info!(tenant = self.sp1.tenant, object, error = %e, "an online rewrite fails: a write's value doesn't convert");
                    j.failed = Some(failure_of(e));
                    tx.put(k, Bytes::from(j.encode())).await?;
                }
                Ok(())
            }
            // The change switched (or ended) while this write held the old
            // definition: the client retries under the new one.
            _ => Err(ddl::definition_changed()),
        }
    }
}

impl Engine {
    /// The next generation's unique indexes checked after its backfill
    /// (as SE1663 checks an index's): from a snapshot newer than the
    /// backfill's, every copy whose key values aren't NULL must find its
    /// own entry. Then the job's record must not be marked failed.
    ///
    /// # Errors
    /// 1062 for two rows with the same values; the failure a writer
    /// marked; 1412 when the table no longer builds a next generation.
    pub(crate) async fn verify_next(
        &self,
        tenant: u64,
        def: &TableDef,
        batch: usize,
    ) -> Result<()> {
        let (object, mysql, any_unique) = {
            let sp = self.space(tenant, def).await?;
            let Some(g) = sp.layout.next.clone() else {
                return Err(ddl::definition_changed());
            };
            (
                g.sp1.object,
                g.sess.env.mysql,
                g.d1.indexes.iter().any(|x| x.unique),
            )
        };
        // Shard by shard on each shard's leader, as an index's check is
        // (SE2050).
        if any_unique {
            let version = def.version;
            self.check_unique(
                tenant,
                def,
                usize::MAX,
                u32::try_from(batch.max(1)).unwrap_or(u32::MAX),
                mysql,
                &move || Some(version),
            )
            .await?;
        }
        match self.ddl_job(tenant, object)? {
            Some(j) => match &j.failed {
                Some(f) => Err(failure_error(f)),
                None => Ok(()),
            },
            None => Err(ddl::definition_changed()),
        }
    }

    /// Drops table `object`'s next generation (an online rewrite rolled
    /// back): what it wrote becomes garbage and is deleted.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn discard_building(&self, tenant: u64, object: u32) -> Result<()> {
        self.discard_building_unheld(tenant, object).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn warned(key: &[u8], n: u64) -> super::super::assign::Condition {
        super::super::assign::Condition {
            level: super::super::assign::Level::Warning,
            code: 1265,
            message: format!("Data truncated for column 'pad' at row {n} ({key:?})"),
        }
    }

    /// SE2058: each shard lists its first conditions with their rows' keys
    /// (under shard 0) and counts every one; merged, the first `max` come
    /// in the table's key order, and the rest are counted.
    #[test]
    fn the_shards_conditions_merge_in_key_order() {
        // Keys of rows on shards 3 and 5 of one table (shard in bytes 8..12).
        let key = |shard: u32, k: u8| {
            let mut v = vec![0u8; 16];
            v[8..12].copy_from_slice(&shard.to_be_bytes());
            v.push(k);
            v
        };
        let mut a = Vec::new();
        for k in [1u8, 4, 6] {
            note_conditions(&mut a, 2, &key(3, k), vec![warned(&[k], u64::from(k))]);
        }
        assert_eq!(a.len(), 2, "kept up to its limit");
        assert_eq!(a[0].key, key(0, 1));
        let mut b = Vec::new();
        for k in [2u8, 3] {
            note_conditions(
                &mut b,
                2,
                &key(5, k),
                vec![
                    warned(&[k], u64::from(k)),
                    super::super::assign::Condition {
                        level: super::super::assign::Level::Note,
                        code: 1246,
                        message: format!("note {k}"),
                    },
                ],
            );
        }
        assert_eq!(b.len(), 2, "a row's two, then nothing more");
        let (kept, more) = merge_conditions([(3, a), (4, b)], 3);
        let order: Vec<(u16, &str)> = kept
            .iter()
            .map(|c| (c.code, c.message.split(' ').next_back().unwrap_or("")))
            .collect();
        // Row 1 (shard 3), then row 2's warning and note (shard 5).
        assert_eq!(
            order,
            vec![(1265, "([1])"), (1265, "([2])"), (1246, "2")],
            "{kept:?}"
        );
        assert_eq!(kept[2].level, super::super::assign::Level::Note);
        assert_eq!(more, 4, "seven raised, three listed");
        let (none, more) = merge_conditions([(0, Vec::new())], 64);
        assert!(none.is_empty());
        assert_eq!(more, 0);
    }

    #[test]
    fn a_rows_backfill_is_named_apart_from_any_index() {
        assert_eq!(rows_kind(&rows_name(0)), Some(0));
        assert_eq!(rows_kind(&rows_name(1234)), Some(1234));
        assert_eq!(rows_kind("k"), None);
        assert_eq!(rows_kind("rows"), None);
        let e = SprigError::standard(1265, *b"01000", "Data truncated for column 'pad' at row 3");
        let back = failure_error(&failure_of(&e));
        assert_eq!(back.kind, e.kind);
        assert_eq!(back.message, e.message);
    }
}
