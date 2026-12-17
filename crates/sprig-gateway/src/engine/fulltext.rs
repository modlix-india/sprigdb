//! `FULLTEXT` keys of engine tables: an apply-time index each
//! ([`super::applyidx`]), and `MATCH ... AGAINST` over them as `InnoDB`
//! answers it ([`sprig_search::innodb`]).
//!
//! ```text
//! <engine dir>/idx/u<unit>/t<object>/k<key name, hex>-g<generation>/
//!     def.json      what the index is of (so the node reopens it alone)
//!     Tantivy files (sprig_search::ftindex), payload = the log index covered
//! ```
//!
//! - **Definitions.** A `FULLTEXT` key is part of the table's definition
//!   (`TableDef::fulltext`); the index follows the table's rows under the
//!   row generation it was built for. Whenever a statement or a finished
//!   DDL statement sees a definition the index doesn't match (another row
//!   generation, other columns, another collation), the index is built
//!   again as a new generation; keys that went are dropped with their
//!   files and floors ([`Manager::sync_table`]). Word rules (token sizes,
//!   stop words) are fixed when the index is built, as `InnoDB` fixes
//!   them.
//! - **Words** compare by the first column's collation: a word's term is
//!   the hexadecimal of its collation weights ([`CollationFold`]), so
//!   `_ai_ci` folds case and accents and a prefix stays a prefix.
//! - **Reading.** `MATCH` sees every commit of the table's unit up to the
//!   statement's start (`latest`), never the statement's own uncommitted
//!   changes, as `InnoDB`. One search per statement and query text
//!   ([`StmtSearch`]); a row's score comes from its primary key.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::UnitId;
use sprig_engine::keys::collation::Collation;
use sprig_engine::keys::typed;
use sprig_engine::row::record::{self, Column as RecordColumn, RowSchema};
use sprig_engine::txn::TxnOptions;
use sprig_exec::{FtMode, FtSpec, FullText, SqlError};
use sprig_search::ftindex::{FtSnapshot, FtStore, Hit, MIN_WRITER_BYTES};
use sprig_search::innodb::{self, Analyzer, COLUMN_GAP, DocId, Fold, Parser, Rules};

use super::applyidx::{self, Dispatcher, Handle, IndexStore, Phase};
use super::keys::{self, Space};
use super::layout::{Layout, LayoutRecord};
use super::row::{Datum, hidden_of};
use super::store::Tx;
use super::table::{FtKey, TableDef};

pub(crate) mod api;
pub(crate) mod docs;

/// The rows of the first search whose words `WITH QUERY EXPANSION` adds (all
/// of them on both servers; a bound for safety).
const EXPANSION_ROWS: usize = 10_000;
/// How long a statement waits for an index being built.
const BUILD_WAIT: Duration = Duration::from_secs(60);
/// How long a statement waits for an index to cover the latest commits
/// (`search.wait_timeout_ms`).
const FRESH_WAIT: Duration = Duration::from_secs(2);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Words compared by a collation: a term is the hexadecimal of the word's
/// weights, level after level.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CollationFold {
    coll: Collation,
    /// Hex digits per weight.
    width: usize,
}

impl CollationFold {
    pub(crate) fn new(coll: Collation) -> Self {
        // Weights of the `_bin` collations of multi-byte character sets are
        // code points; every other collation's fit in 16 bits.
        let width = if coll.name().ends_with("_bin") { 6 } else { 4 };
        Self { coll, width }
    }
}

impl Fold for CollationFold {
    fn term(&self, word: &str) -> String {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(word.len() * self.width);
        let mut w = Vec::with_capacity(word.len());
        for level in 0..self.coll.levels() {
            w.clear();
            self.coll.level_weights(word.as_bytes(), level, &mut w);
            if level > 0 {
                out.push('.');
            }
            for x in &w {
                let _ = write!(out, "{x:0width$x}", width = self.width);
            }
        }
        out
    }
}

/// What one index is of: written beside its files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FtDef {
    pub tenant: u64,
    pub object: u32,
    /// The row generation the index follows.
    pub row_gen: u16,
    /// The key's name.
    pub key: String,
    /// The key's columns, by permanent column id, in key order.
    pub cols: Vec<u32>,
    /// The primary key's columns, by permanent column id; empty with a
    /// hidden row number.
    pub pk: Vec<u32>,
    /// The words' collation.
    pub collation: String,
    pub min: usize,
    pub max: usize,
    pub stopwords: bool,
    /// `WITH PARSER ngram`: the gram size.
    pub ngram: Option<usize>,
    /// Raised at every rebuild.
    pub generation: u64,
    /// The table's layout record as a table whose columns never changed
    /// has it (hex): how rows are read when the table has no record.
    #[serde(default)]
    pub first: String,
    /// A search index's (`TableDef::search`), not a `FULLTEXT` key's: its
    /// own names for files and floor, so a key and a search index of one
    /// name never meet.
    #[serde(default)]
    pub search: bool,
    /// A MongoDB collection's text or search index: the strings it reads
    /// from each document, and its words' language (`None`: a table's).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<docs::DocText>,
    /// The shard whose rows the index holds: 0 for a table kept whole (the
    /// tenant unit's rows); a split table has one index per shard, under
    /// the shard's unit (SE1655).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub shard: u32,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(v: &u32) -> bool {
    *v == 0
}

impl FtDef {
    /// The same index (all but the generation).
    fn same(&self, o: &Self) -> bool {
        Self {
            generation: 0,
            first: String::new(),
            ..self.clone()
        } == Self {
            generation: 0,
            first: String::new(),
            ..o.clone()
        }
    }

    fn rules(&self) -> Rules {
        Rules {
            min: self.min,
            max: self.max,
            stopwords: if self.stopwords {
                Rules::default().stopwords
            } else {
                Vec::new()
            },
            parser: self.ngram.map_or(Parser::Words, Parser::Ngram),
        }
    }

    fn analyzer(&self) -> Result<Analyzer> {
        if let Some(d) = &self.doc {
            return d.analyzer();
        }
        let coll = Collation::from_name(&self.collation).ok_or_else(|| {
            SprigError::internal(format!(
                "full-text index: unknown collation {}",
                self.collation
            ))
        })?;
        Ok(Analyzer::new(
            self.rules(),
            Arc::new(CollationFold::new(coll)),
        ))
    }

    pub(crate) fn unit(&self) -> UnitId {
        unit_of_shard(self.tenant, self.shard)
    }

    /// `k` for a `FULLTEXT` key, `s` for a search index, `m` for a
    /// collection's index.
    fn mark(&self) -> &'static str {
        if self.doc.is_some() {
            "m"
        } else if self.search {
            "s"
        } else {
            "k"
        }
    }

    fn dir(&self, root: &Path) -> PathBuf {
        root.join(format!("u{}", self.unit().0))
            .join(format!("t{}", self.object))
            .join(format!(
                "{}{}-g{}",
                self.mark(),
                hex(&self.key),
                self.generation
            ))
    }

    fn floor_name(&self) -> String {
        // A key's floor keeps the name it always had.
        let mark = match self.mark() {
            "k" => "",
            m => m,
        };
        if self.shard > 0 {
            // A shard's index (SE1655): the shard before the key, the
            // generation last (failures in a row go by all but it).
            return format!(
                "ai/ft/{}/{}/s{}/{mark}{}/{}",
                self.tenant,
                self.object,
                self.shard,
                hex(&self.key),
                self.generation
            );
        }
        format!(
            "ai/ft/{}/{}/{mark}{}/{}",
            self.tenant,
            self.object,
            hex(&self.key),
            self.generation
        )
    }

    /// The rows' key prefix: under the index's shard (a split table's rows
    /// carry their shard in the key).
    fn prefix(&self) -> Vec<u8> {
        let p = keys::rows_prefix(self.tenant, self.object, self.row_gen);
        if self.shard == 0 {
            p
        } else {
            sprig_engine::shards::with_shard(&p, self.shard)
        }
    }
}

/// The unit holding shard `shard` of `tenant`'s split objects: the shard's
/// own unit, or the tenant's for the shards that stay in it.
pub(crate) fn unit_of_shard(tenant: u64, shard: u32) -> UnitId {
    sprig_engine::shards::shard_unit(tenant, shard)
        .unwrap_or_else(|| sprig_engine::Engine::unit_of_tenant(tenant))
}

fn hex(s: &str) -> String {
    use std::fmt::Write as _;
    let mut o = String::with_capacity(s.len() * 2);
    for b in s.as_bytes() {
        let _ = write!(o, "{b:02x}");
    }
    o
}

/// The definition `key` of `def` asks for, under layout `layout`;
/// `search`: a search index's (`TableDef::search`).
fn wanted(
    tenant: u64,
    object: u32,
    def: &TableDef,
    layout: &Layout,
    key: &FtKey,
    search: bool,
) -> Option<FtDef> {
    let cols = layout.current.columns();
    let id_of = |pos: usize| cols.get(pos).map(|c| c.id);
    let ids: Option<Vec<u32>> = key.cols.iter().map(|&p| id_of(p)).collect();
    let pk: Option<Vec<u32>> = if def.hidden {
        Some(Vec::new())
    } else {
        def.pk.iter().map(|&p| id_of(p)).collect()
    };
    let collation = key
        .cols
        .first()
        .and_then(|&p| def.columns.get(p))
        .and_then(|c| c.collation)?
        .name()
        .to_owned();
    let ngram = match key.parser.as_deref() {
        Some("ngram") => Some(2),
        _ => None,
    };
    Some(FtDef {
        tenant,
        object,
        row_gen: layout.row_gen,
        key: key.name.clone(),
        cols: ids?,
        pk: pk?,
        collation,
        min: innodb::MIN_TOKEN,
        max: innodb::MAX_TOKEN,
        stopwords: true,
        ngram,
        generation: 0,
        first: hex_bytes(&LayoutRecord::first(def).encode()),
        search,
        doc: None,
        shard: 0,
    })
}

/// The keys `MATCH` can use for search indexes on a table: for each index
/// (its name and its `TEXT` fields' columns, in field order), the columns'
/// positions in `def`, when every one is a character column with a
/// collation and all are of one character set, as a `FULLTEXT` key's must
/// be, and none is `VIRTUAL` (an index with any other column is left out:
/// `MATCH` can't use it).
pub(crate) fn search_keys(def: &TableDef, indexes: &[(String, Vec<String>)]) -> Vec<FtKey> {
    use sprig_engine::row::ColumnType as T;
    let mut out = Vec::new();
    'index: for (name, cols) in indexes {
        let mut at: Vec<usize> = Vec::with_capacity(cols.len());
        let mut charset = None;
        for c in cols {
            let Some(i) = def.column(c) else {
                continue 'index;
            };
            let col = &def.columns[i];
            let Some(coll) = col.collation else {
                continue 'index;
            };
            // A `VIRTUAL` column isn't in the stored rows the index reads.
            if !matches!(col.ty, T::Char { .. } | T::VarChar { .. } | T::Text { .. })
                || col.generated.as_ref().is_some_and(|g| !g.stored)
                || coll == Collation::Binary
                || charset.is_some_and(|cs| cs != coll.charset())
            {
                continue 'index;
            }
            charset = Some(coll.charset());
            if !at.contains(&i) {
                at.push(i);
            }
        }
        if !at.is_empty() {
            out.push(FtKey {
                name: name.clone(),
                cols: at,
                parser: None,
            });
        }
    }
    out
}

fn hex_bytes(b: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut o = String::with_capacity(b.len() * 2);
    for x in b {
        let _ = write!(o, "{x:02x}");
    }
    o
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    (0..s.len())
        .step_by(2)
        .map(|i| s.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok()))
        .collect()
}

/// How rows of one layout are read for an index.
struct Extract {
    layout: Layout,
    /// Positions of the key's columns in the layout's current list.
    cols: Vec<usize>,
    /// Positions of the primary key's columns.
    pk: Vec<usize>,
    /// The primary key's values as `_pk` holds them.
    pk_schema: RowSchema,
}

fn extract_of(def: &FtDef, layout: Layout) -> Result<Extract> {
    let cols = layout.current.columns();
    let pos = |id: u32| {
        cols.iter()
            .position(|c| c.id == id)
            .ok_or_else(|| SprigError::internal("full-text index: a column of the key is gone"))
    };
    let ft = def
        .cols
        .iter()
        .map(|&i| pos(i))
        .collect::<Result<Vec<_>>>()?;
    let pk = def.pk.iter().map(|&i| pos(i)).collect::<Result<Vec<_>>>()?;
    let pk_cols: Vec<RecordColumn> = if def.pk.is_empty() {
        vec![RecordColumn::new(1, super::table::HIDDEN_TYPE)]
    } else {
        pk.iter()
            .enumerate()
            .map(|(i, &p)| RecordColumn::new(u32::try_from(i + 1).unwrap_or(u32::MAX), cols[p].ty))
            .collect()
    };
    let pk_schema = RowSchema::new(1, pk_cols)?;
    Ok(Extract {
        layout,
        cols: ft,
        pk,
        pk_schema,
    })
}

/// The kind of apply-time index of one `FULLTEXT` key.
pub(crate) struct FtKind {
    eng: sprig_engine::Engine,
    def: FtDef,
    store: FtStore,
    an: Analyzer,
    ex: Mutex<Extract>,
    /// The writer's buffer, charged to the node's memory governor.
    _mem: super::memgov::Charge,
}

/// The table's layout as its record says now (`None`: it has none).
fn kind_layout(eng: &sprig_engine::Engine, def: &FtDef) -> Result<Option<Layout>> {
    let mut tx = Tx::begin(eng, TxnOptions::default())?;
    let raw = tx.get(&keys::layout_key(def.tenant, def.object))?;
    drop(tx);
    match raw {
        None => Ok(None),
        Some(raw) => LayoutRecord::decode(&raw)
            .ok_or_else(|| SprigError::internal("engine: a table's layout record doesn't decode"))?
            .layout(0)
            .map(Some),
    }
}

impl FtKind {
    /// The table's layout as its record says now.
    fn read_layout(&self, eng: &sprig_engine::Engine) -> Result<Option<Layout>> {
        kind_layout(eng, &self.def)
    }

    fn decode(&self, row: &Bytes) -> Result<Vec<Datum>> {
        let first = lock(&self.ex).layout.decode(row);
        match first {
            Ok(v) => Ok(v),
            Err(e) => {
                // A row of a column list this index hasn't seen: the
                // table's layout record has it.
                let Some(l) = self.read_layout(&self.eng)? else {
                    return Err(e);
                };
                let ex = extract_of(&self.def, l)?;
                let v = ex.layout.decode(row)?;
                *lock(&self.ex) = ex;
                Ok(v)
            }
        }
    }
}

impl FtKind {
    /// The indexed words of the rows of `keys` as they are now.
    fn words_of(&self, keys: &[Vec<u8>]) -> Result<Vec<String>> {
        let mut tx = Tx::begin(&self.eng, TxnOptions::default())?;
        let mut out = Vec::new();
        for k in keys {
            let mut full = self.def.prefix();
            full.extend_from_slice(k);
            let Some(row) = tx.get(&full)? else {
                continue;
            };
            let vals = self.decode(&row)?;
            let ex = lock(&self.ex);
            let mut toks = Vec::new();
            for &c in &ex.cols {
                if let Some(Datum::Str(b) | Datum::Bytes(b)) = vals.get(c) {
                    self.an.tokens(&String::from_utf8_lossy(b), 0, &mut toks);
                }
            }
            out.extend(toks.into_iter().map(|t| t.term));
        }
        Ok(out)
    }
}

impl IndexStore for FtKind {
    fn upsert(&self, key: &[u8], row: &Bytes, seq: u64) -> Result<()> {
        if let Some(d) = &self.def.doc {
            // A collection's document: its strings, no primary key values
            // (the row key is the document's key).
            return self.store.upsert(key, &[], seq, d.tokens(&self.an, row));
        }
        let vals = self.decode(row).map_err(|e| {
            SprigError::internal(format!(
                "{} (key {:02x?}, row {:02x?}, seq {seq})",
                e.message,
                &key[..key.len().min(12)],
                &row[..row.len().min(24)]
            ))
        })?;
        let ex = lock(&self.ex);
        let mut toks = Vec::new();
        let mut pos = 0u32;
        for &c in &ex.cols {
            match vals.get(c) {
                Some(Datum::Str(b) | Datum::Bytes(b)) => {
                    let text = String::from_utf8_lossy(b);
                    pos = self.an.tokens(&text, pos, &mut toks) + COLUMN_GAP;
                }
                _ => pos += COLUMN_GAP,
            }
        }
        let pk: Vec<Datum> = if self.def.pk.is_empty() {
            let mut full = self.def.prefix();
            full.extend_from_slice(key);
            vec![hidden_of(&full)?]
        } else {
            ex.pk
                .iter()
                .map(|&p| vals.get(p).cloned().unwrap_or(Datum::Null))
                .collect()
        };
        let mut pk_bytes = Vec::with_capacity(32);
        record::encode(&ex.pk_schema, &pk, None, &mut pk_bytes)?;
        drop(ex);
        self.store.upsert(key, &pk_bytes, seq, toks)
    }

    fn delete(&self, key: &[u8]) -> Result<()> {
        self.store.delete(key)
    }

    fn clear(&self) -> Result<()> {
        self.store.clear()
    }

    fn commit(&self, applied: u64) -> Result<()> {
        self.store.commit(applied)
    }

    fn flush_build(&self) -> Result<()> {
        self.store.flush_build()
    }
}

/// One index: its definition, files and handle.
pub(crate) struct FtIndex {
    def: FtDef,
    kind: Arc<FtKind>,
    handle: Arc<Handle>,
    dir: PathBuf,
}

impl std::fmt::Debug for Manager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Manager")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for FtIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FtIndex")
            .field("def", &self.def)
            .finish_non_exhaustive()
    }
}

struct TableIdx {
    /// The catalog version of the definition last synced (0: recovered
    /// from disk, not checked yet).
    version: u64,
    /// The keys last synced: name, search index or not, columns (search
    /// indexes change without a new table version).
    keys: Vec<(String, bool, Vec<usize>)>,
    /// The shards indexed here: `[0]` for a table kept whole; a split
    /// table's shards this node holds a copy of (SE1655).
    shards: Vec<u32>,
    indexes: Vec<Arc<FtIndex>>,
    /// Indexes of shards still in the table's map that this node doesn't
    /// read now (it holds no copy of them at the moment, or another node
    /// asked for them): kept, not dropped, until their shard leaves the
    /// map (SE1655).
    spare: Vec<Arc<FtIndex>>,
}

/// A table's keys `MATCH` can use, in order: its `FULLTEXT` keys, then its
/// search indexes (`true`).
fn keys_of(def: &TableDef) -> impl Iterator<Item = (&FtKey, bool)> {
    def.fulltext
        .iter()
        .map(|k| (k, false))
        .chain(def.search.iter().map(|k| (k, true)))
}

/// The node's full-text indexes.
pub(crate) struct Manager {
    d: Arc<Dispatcher>,
    root: PathBuf,
    tables: Mutex<HashMap<(u64, u32), TableIdx>>,
    /// Searches of shards this node holds no copy of (SE2251); none: every
    /// unit is held here (one engine, tests).
    remote: OnceLock<Arc<dyn RemoteShards>>,
}

/// A search of one shard of a split table on a node that holds it
/// (SE1655, SE2251): what the index is of, the table's layout record, and
/// the query.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ShardAsk {
    /// The index (its `shard` names the shard).
    pub def: FtDef,
    /// The table's layout record as the caller read it (empty: none).
    pub layout: Vec<u8>,
    /// The query text.
    pub query: Vec<u8>,
    /// `IN BOOLEAN MODE`; else natural language.
    pub boolean: bool,
}

/// Shards searched on the node leading them, for shards of which this node
/// holds no copy (SE2251): `stats` is the first phase, `rank` the second
/// (its rows ranked with the statistics summed over every shard; `top`: only
/// the best `top`), which also answers the shard's statistics as it ranked,
/// so the caller sees whether they moved in between.
pub(crate) trait RemoteShards: Send + Sync {
    /// Whether this node holds a copy of `unit` (else its shards are asked
    /// remotely).
    fn copy_here(&self, unit: UnitId) -> bool;

    /// The shard's statistics of the query.
    ///
    /// # Errors
    /// `ShardMoved` (retryable) when the shard went or moved; else the
    /// serving node's error.
    fn stats(&self, ask: &ShardAsk) -> Result<innodb::Stats>;

    /// The shard's rows ranked with `global`, best first, and its own
    /// statistics as it ranked.
    ///
    /// # Errors
    /// As [`RemoteShards::stats`].
    fn rank(
        &self,
        ask: &ShardAsk,
        global: &innodb::Stats,
        top: Option<usize>,
    ) -> Result<(Vec<Hit>, innodb::Stats)>;
}

static MANAGER: OnceLock<Arc<Manager>> = OnceLock::new();

/// The node's manager, once [`start`] ran.
pub(crate) fn manager() -> Option<&'static Arc<Manager>> {
    MANAGER.get()
}

/// Starts the apply-time indexes on `eng` (once per process): reopens the
/// full-text indexes on disk and replays what they miss.
pub(crate) fn start(eng: &sprig_engine::Engine) {
    if MANAGER.get().is_some() {
        return;
    }
    match Manager::open(eng, true) {
        Ok(m) => {
            m.set_remote(Arc::new(crate::fulltext_peer::NodeShards));
            let _ = MANAGER.set(m);
        }
        Err(e) => {
            tracing::error!(error = %e, "apply-time indexes didn't start; full-text searches fail until a restart");
        }
    }
}

fn remove_dir(dir: &Path) {
    if let Err(e) = std::fs::remove_dir_all(dir)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(dir = %dir.display(), error = %e, "full-text index files not removed");
    }
}

/// Every index directory under `root` with its definition.
fn on_disk(root: &Path) -> Vec<(FtDef, PathBuf)> {
    let mut out = Vec::new();
    let Ok(units) = std::fs::read_dir(root) else {
        return out;
    };
    for u in units.flatten() {
        let Ok(tables) = std::fs::read_dir(u.path()) else {
            continue;
        };
        for t in tables.flatten() {
            let Ok(idx) = std::fs::read_dir(t.path()) else {
                continue;
            };
            for i in idx.flatten() {
                let dir = i.path();
                match std::fs::read(dir.join("def.json"))
                    .ok()
                    .and_then(|b| serde_json::from_slice::<FtDef>(&b).ok())
                {
                    Some(def) => out.push((def, dir)),
                    None => remove_dir(&dir),
                }
            }
        }
    }
    out
}

/// Opens an index found on disk: its kind and the entry its files cover
/// (`None`: never committed, or the log no longer reaches back to it).
fn reopen(
    eng: &sprig_engine::Engine,
    def: &FtDef,
    dir: &Path,
) -> Result<Option<(Arc<FtKind>, u64)>> {
    let store = FtStore::open(Some(dir), MIN_WRITER_BYTES)?;
    let Some(payload) = store.applied()? else {
        return Ok(None);
    };
    let floor = eng.log_floor_of(def.unit(), &def.floor_name()).unwrap_or(0);
    let from = payload.max(floor);
    if from < eng.last_applied_of(def.unit())
        && eng
            .log_first_index_of(def.unit())
            .is_none_or(|f| f > from + 1)
    {
        let _ = eng.clear_log_floor(&def.floor_name());
        return Ok(None);
    }
    let kind = kind_of(eng, def, store, None)?;
    Ok(Some((kind, from)))
}

fn kind_of(
    eng: &sprig_engine::Engine,
    def: &FtDef,
    store: FtStore,
    layout: Option<Layout>,
) -> Result<Arc<FtKind>> {
    let layout = match layout {
        Some(l) => l,
        // A collection's documents have no column layout.
        None if def.doc.is_some() => docs::empty_layout()?,
        // Reopened: the table's layout record, or the first layout of a
        // table that has none.
        None => match kind_layout(eng, def)? {
            Some(l) => l,
            None => unhex(&def.first)
                .and_then(|b| LayoutRecord::decode(&b))
                .map(|r| r.layout(0))
                .transpose()?
                .ok_or_else(|| SprigError::internal("full-text index: no row layout"))?,
        },
    };
    let ex = match extract_of(def, layout.clone()) {
        Ok(ex) => ex,
        Err(_) => Extract {
            layout,
            cols: Vec::new(),
            pk: Vec::new(),
            pk_schema: RowSchema::new(1, Vec::new())?,
        },
    };
    Ok(Arc::new(FtKind {
        eng: eng.clone(),
        an: def.analyzer()?,
        def: def.clone(),
        store,
        ex: Mutex::new(ex),
        _mem: super::memgov::Charge::new(
            sprig_common::memgov::Class::FulltextWriter,
            MIN_WRITER_BYTES as u64,
        ),
    }))
}

impl Manager {
    /// The manager of `eng`'s full-text indexes (under its data
    /// directory): reopens the ones on disk and starts observing the
    /// engine's applies. `node`: the process's own dispatcher (the node
    /// engine); otherwise one of its own (tests).
    ///
    /// # Errors
    /// The observer couldn't start.
    pub(crate) fn open(eng: &sprig_engine::Engine, node: bool) -> Result<Arc<Self>> {
        let root = eng.data_dir().join("idx");
        let mut opened: Vec<Arc<FtIndex>> = Vec::new();
        // Registered before the observer replays the log, so the replay
        // reaches them.
        let recover = |d: &Arc<Dispatcher>| {
            let mut lows = Vec::new();
            for (def, dir) in on_disk(&root) {
                match reopen(eng, &def, &dir) {
                    Ok(Some((kind, from))) => {
                        lows.push((def.unit(), from));
                        let handle = d.register(
                            def.floor_name(),
                            def.unit(),
                            def.prefix(),
                            Arc::clone(&kind) as Arc<dyn IndexStore>,
                            Some(from),
                        );
                        opened.push(Arc::new(FtIndex {
                            def,
                            kind,
                            handle,
                            dir,
                        }));
                    }
                    Ok(None) => remove_dir(&dir),
                    Err(e) => {
                        tracing::warn!(dir = %dir.display(), error = %e, "full-text index not reopened; it is built again when used");
                        remove_dir(&dir);
                    }
                }
            }
            // The node's vector indexes reopen in the same pass, so the
            // replay reaches them too.
            if node {
                lows.extend(super::vector::recover_node(d));
            }
            lows
        };
        let d = if node {
            Arc::clone(applyidx::start(eng, recover)?)
        } else {
            applyidx::attach(eng, recover)?
        };
        let m = Arc::new(Manager {
            d,
            root,
            tables: Mutex::new(HashMap::new()),
            remote: OnceLock::new(),
        });
        {
            let mut t = lock(&m.tables);
            for ix in opened {
                // A collection's index follows its record, not the SQL
                // catalog (`docs`).
                if ix.def.doc.is_some() {
                    docs::recovered(ix);
                    continue;
                }
                t.entry((ix.def.tenant, ix.def.object))
                    .or_insert_with(|| TableIdx {
                        version: 0,
                        keys: Vec::new(),
                        shards: Vec::new(),
                        indexes: Vec::new(),
                        spare: Vec::new(),
                    })
                    .indexes
                    .push(ix);
            }
        }
        // A shard born here at a split of a table whose index this node
        // holds gets its own index at once, built from its rows (SE1655).
        let weak = Arc::downgrade(&m);
        let born: sprig_engine::shards::BornListener = Arc::new(move |b| {
            if let Some(m) = weak.upgrade() {
                m.born(b.unit);
            }
        });
        eng.on_unit_born(&born);
        // A replica that leaves this node takes its indexes (SE2420).
        let weak = Arc::downgrade(&m);
        m.d.on_unit_gone(Arc::new(move |unit| {
            if let Some(m) = weak.upgrade() {
                m.forget_unit(unit);
            }
        }));
        Ok(m)
    }

    /// Searches shards this node holds no copy of through `r` (SE2251).
    pub(crate) fn set_remote(&self, r: Arc<dyn RemoteShards>) {
        let _ = self.remote.set(r);
    }

    fn remote(&self) -> Option<&Arc<dyn RemoteShards>> {
        self.remote.get()
    }

    /// Whether this node holds a copy of `unit` (always, without a remote).
    fn copy_here(&self, unit: UnitId) -> bool {
        self.remote().is_none_or(|r| r.copy_here(unit))
    }

    /// The shards of a table whose rows this node indexes: `[0]` for a
    /// table kept whole (`map` `None`), else the shards of its map this
    /// node holds a copy of.
    fn held(&self, tenant: u64, map: Option<&sprig_engine::shards::ObjectMap>) -> Vec<u32> {
        match map {
            None => vec![0],
            Some(m) => {
                let mut v: Vec<u32> = m
                    .shards()
                    .into_iter()
                    .filter(|s| self.copy_here(unit_of_shard(tenant, *s)))
                    .collect();
                v.sort_unstable();
                v.dedup();
                v
            }
        }
    }

    /// `unit` was born here at a split's cutover: when it is a shard of a
    /// table this node indexes, the shard's indexes are made (their builds
    /// started) like the table's other indexes, off the apply thread.
    fn born(self: &Arc<Self>, unit: UnitId) {
        let Some((tenant, shard)) = sprig_engine::shards::shard_of_unit(unit) else {
            return;
        };
        let weak = Arc::downgrade(self);
        let spawned = std::thread::Builder::new()
            .name("sprig-ft-born".into())
            .spawn(move || {
                // The cutover's map may follow the birth by a moment.
                let until = std::time::Instant::now() + Duration::from_secs(2);
                loop {
                    let Some(m) = weak.upgrade() else {
                        return;
                    };
                    if m.add_shard(tenant, shard) || std::time::Instant::now() >= until {
                        return;
                    }
                    drop(m);
                    std::thread::sleep(Duration::from_millis(50));
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(unit = unit.0, error = %e, "full-text: a born shard's index is built at its first use");
        }
    }

    /// Makes shard `shard`'s indexes of every table of `tenant` whose map
    /// has the shard and that this node indexes (from the table's other
    /// indexes' definitions). Returns whether any table's map had it.
    fn add_shard(&self, tenant: u64, shard: u32) -> bool {
        let eng = self.d.engine().clone();
        let mut tables = lock(&self.tables);
        let mut found = false;
        for ((t, object), ti) in tables.iter_mut() {
            if *t != tenant
                || !eng
                    .object_map(tenant, *object)
                    .is_some_and(|m| m.shards().contains(&shard))
            {
                continue;
            }
            found = true;
            let mut add: Vec<Arc<FtIndex>> = Vec::new();
            for x in &ti.indexes {
                let have = ti
                    .indexes
                    .iter()
                    .chain(&ti.spare)
                    .chain(add.iter())
                    .any(|y| {
                        y.def.shard == shard
                            && y.def.search == x.def.search
                            && y.def.key == x.def.key
                    });
                if x.def.doc.is_some() || x.handle.phase() == Phase::Stopped || have {
                    continue;
                }
                let mut def = x.def.clone();
                def.shard = shard;
                def.generation = 0;
                let layout = lock(&x.kind.ex).layout.clone();
                match self.create(def, layout) {
                    Ok(ix) => add.push(ix),
                    Err(e) => {
                        tracing::warn!(tenant, object, shard, error = %e, "full-text: a born shard's index is built at its first use");
                    }
                }
            }
            ti.spare.extend(add);
        }
        found
    }

    /// The dispatcher.
    pub(crate) fn dispatcher(&self) -> &Arc<Dispatcher> {
        &self.d
    }

    fn drop_index(&self, ix: &FtIndex) {
        self.d.drop_index(&ix.handle);
        remove_dir(&ix.dir);
    }

    /// Brings `def`'s indexes in line with its `FULLTEXT` keys and search
    /// indexes: builds the missing ones (started; not waited for), drops
    /// the ones that went. Returns them, in [`keys_of`]'s order (a split
    /// table's: per key, one per shard held here, by shard).
    ///
    /// # Errors
    /// An index couldn't be created.
    pub(crate) fn sync_table(
        &self,
        tenant: u64,
        def: &TableDef,
        sp: &Space,
    ) -> Result<Vec<Arc<FtIndex>>> {
        let map = self.d.engine().object_map(tenant, sp.object);
        let held = self.held(tenant, map.as_ref());
        let in_map = map.map_or_else(|| vec![0], |m| m.shards());
        self.sync_with(tenant, def, sp, &held, &in_map)
    }

    /// [`Manager::sync_table`] for the shards `held` (`[0]`: the table is
    /// whole): a shard that left the table's map or this node has its
    /// indexes dropped.
    fn sync_with(
        &self,
        tenant: u64,
        def: &TableDef,
        sp: &Space,
        held: &[u32],
        in_map: &[u32],
    ) -> Result<Vec<Arc<FtIndex>>> {
        let object = sp.object;
        let mut tables = lock(&self.tables);
        let count = (def.fulltext.len() + def.search.len()) * held.len();
        // Rows moved to a new generation (`TRUNCATE TABLE`) under the same
        // definition version: the indexes follow the old, emptied rows
        // (SE1020).
        if let Some(t) = tables.get(&(tenant, object))
            && t.version == def.version
            && t.indexes.iter().all(|x| x.def.row_gen == sp.layout.row_gen)
            && t.indexes.len() == count
            && t.shards == held
            && t.keys.len() * held.len() == count
            && t.keys
                .iter()
                .zip(keys_of(def))
                .all(|((n, s, c), (k, search))| *n == k.name && *s == search && *c == k.cols)
            && !t.indexes.iter().any(|x| x.handle.retry_due())
        {
            return Ok(t.indexes.clone());
        }
        let had: Vec<Arc<FtIndex>> = tables
            .remove(&(tenant, object))
            .map(|t| t.indexes.into_iter().chain(t.spare).collect())
            .unwrap_or_default();
        let mut keep: Vec<Arc<FtIndex>> = Vec::with_capacity(count);
        let mut used = vec![false; had.len()];
        let mut out = Vec::with_capacity(count);
        for ((key, search), &shard) in keys_of(def).flat_map(|k| held.iter().map(move |s| (k, s))) {
            let Some(mut want) = wanted(tenant, object, def, &sp.layout, key, search) else {
                return Err(SprigError::internal(
                    "full-text index: a key column without a collation",
                ));
            };
            want.shard = shard;
            if let Some(i) = had.iter().enumerate().position(|(i, x)| {
                !used[i]
                    && x.def.same(&want)
                    && match x.handle.phase() {
                        Phase::Ready | Phase::Building => true,
                        // A failed index answers its error until it is
                        // built again, at most once a minute.
                        Phase::Failed(_) => !x.handle.retry_due(),
                        Phase::Stopped => false,
                    }
            }) {
                used[i] = true;
                // Rows of the current layout read through.
                if let Ok(ex) = extract_of(&had[i].def, (*sp.layout).clone()) {
                    *lock(&had[i].kind.ex) = ex;
                }
                keep.push(Arc::clone(&had[i]));
                out.push(Arc::clone(&had[i]));
                continue;
            }
            want.generation = had
                .iter()
                .filter(|x| {
                    x.def.search == search
                        && x.def.shard == shard
                        && x.def.key.eq_ignore_ascii_case(&want.key)
                })
                .map(|x| x.def.generation + 1)
                .max()
                .unwrap_or(0);
            let ix = self.create(want, (*sp.layout).clone())?;
            keep.push(Arc::clone(&ix));
            out.push(ix);
        }
        let mut spare = Vec::new();
        for (i, x) in had.iter().enumerate() {
            if used[i] {
                continue;
            }
            // A shard still in the map that this node doesn't read now:
            // its index stays while it is the definition's.
            let current = in_map.contains(&x.def.shard)
                && !held.contains(&x.def.shard)
                && matches!(x.handle.phase(), Phase::Ready | Phase::Building)
                && keys_of(def).any(|(k, search)| {
                    wanted(tenant, object, def, &sp.layout, k, search).is_some_and(|mut w| {
                        w.shard = x.def.shard;
                        x.def.same(&w)
                    })
                });
            if current {
                spare.push(Arc::clone(x));
            } else {
                self.drop_index(x);
            }
        }
        if !keep.is_empty() || !spare.is_empty() {
            tables.insert(
                (tenant, object),
                TableIdx {
                    version: def.version,
                    keys: keys_of(def)
                        .map(|(k, s)| (k.name.clone(), s, k.cols.clone()))
                        .collect(),
                    shards: held.to_vec(),
                    indexes: keep,
                    spare,
                },
            );
        }
        Ok(out)
    }

    fn create(&self, def: FtDef, layout: Layout) -> Result<Arc<FtIndex>> {
        let dir = def.dir(&self.root);
        remove_dir(&dir);
        std::fs::create_dir_all(&dir)
            .map_err(|e| SprigError::internal(format!("full-text index directory: {e}")))?;
        let json = serde_json::to_vec_pretty(&def)
            .map_err(|e| SprigError::internal(format!("full-text index definition: {e}")))?;
        std::fs::write(dir.join("def.json"), json)
            .map_err(|e| SprigError::internal(format!("full-text index definition: {e}")))?;
        let store = FtStore::open(Some(&dir), MIN_WRITER_BYTES)?;
        let kind = kind_of(self.d.engine(), &def, store, Some(layout))?;
        let handle = self.d.register(
            def.floor_name(),
            def.unit(),
            def.prefix(),
            Arc::clone(&kind) as Arc<dyn IndexStore>,
            None,
        );
        Ok(Arc::new(FtIndex {
            def,
            kind,
            handle,
            dir,
        }))
    }

    /// Stops every index's worker, keeping files and floors.
    #[cfg(test)]
    pub(crate) fn shutdown(&self) {
        let tables = std::mem::take(&mut *lock(&self.tables));
        for t in tables.into_values() {
            for ix in t.indexes.into_iter().chain(t.spare) {
                self.d.stop(&ix.handle);
            }
        }
    }

    /// Drops every index of `tenant`'s tables, with its files and floors,
    /// and whatever else is left under the tenant unit's directory: the
    /// tenant was deleted and its unit left this node.
    pub(crate) fn forget_tenant(&self, tenant: u64) {
        self.retain_tables(tenant, &|_| false);
        docs::forget_tenant(self, tenant);
        remove_dir(&self.root.join(format!("u{tenant}")));
    }

    /// Drops every index of `unit` with its files and floor (a table's kept
    /// whole on the tenant's unit, a shard's on its shard unit, a
    /// collection's), then whatever else is left under the unit's directory:
    /// this node's replica of the unit left it (SE2420). The workers are
    /// waited for, so nothing writes there afterwards. Returns how many
    /// indexes it dropped.
    pub(crate) fn forget_unit(&self, unit: UnitId) -> usize {
        let mut gone: Vec<Arc<FtIndex>> = Vec::new();
        {
            let mut tables = lock(&self.tables);
            for t in tables.values_mut() {
                for list in [&mut t.indexes, &mut t.spare] {
                    let (out, keep): (Vec<_>, Vec<_>) = std::mem::take(list)
                        .into_iter()
                        .partition(|x| x.def.unit() == unit);
                    *list = keep;
                    gone.extend(out);
                }
            }
            tables.retain(|_, t| !t.indexes.is_empty() || !t.spare.is_empty());
        }
        gone.extend(docs::take_unit(unit));
        for x in &gone {
            self.d.drop_index_and_wait(&x.handle, applyidx::GONE_WAIT);
            remove_dir(&x.dir);
        }
        // Directories no index names (one that didn't reopen, an older
        // generation), unless an index of the unit was made meanwhile.
        let tables = lock(&self.tables);
        let made = tables.values().any(|t| {
            t.indexes
                .iter()
                .chain(&t.spare)
                .any(|x| x.def.unit() == unit)
        }) || docs::holds_unit(unit);
        let dir = self.root.join(format!("u{}", unit.0));
        let left = dir.exists();
        if !made {
            remove_dir(&dir);
        }
        drop(tables);
        if !gone.is_empty() || left {
            tracing::info!(
                unit = unit.0,
                indexes = gone.len(),
                "full-text: this node's replica of the unit left; its index files were dropped"
            );
        }
        gone.len()
    }

    /// The units this node holds full-text index directories of (for the
    /// orphan sweep, a follow-up; the tests' only user now).
    #[cfg(test)]
    pub(crate) fn units_on_disk(&self) -> Vec<u64> {
        applyidx::units_under(&self.root)
    }

    /// Drops every index of tables of `tenant` that `keep` doesn't name
    /// (tables dropped, or with no `FULLTEXT` key any more).
    pub(crate) fn retain_tables(&self, tenant: u64, keep: &dyn Fn(u32) -> bool) {
        let mut tables = lock(&self.tables);
        let gone: Vec<(u64, u32)> = tables
            .keys()
            .filter(|(t, o)| *t == tenant && !keep(*o))
            .copied()
            .collect();
        for k in gone {
            if let Some(t) = tables.remove(&k) {
                for ix in t.indexes.iter().chain(&t.spare) {
                    self.drop_index(ix);
                }
            }
        }
    }
}

impl FtIndex {
    /// The key's name.
    pub(crate) fn name(&self) -> &str {
        &self.def.key
    }

    /// Waits until the index is built and covers every commit of its unit
    /// a statement starting now may see.
    fn ready(&self, d: &Dispatcher) -> Result<()> {
        if self.handle.phase() == Phase::Building {
            self.handle.wait_built(BUILD_WAIT)?;
        }
        let target = d.target(self.def.unit());
        self.handle.sync(d, target, FRESH_WAIT)
    }

    /// [`FtIndex::ready`] for a shard's index, on any replica of the shard:
    /// first a read barrier (a replica that doesn't lead the shard applies
    /// what its leader had committed; a leader checks it still leads), then
    /// the index covers what this replica applied (a leader: what it
    /// proposed, as [`FtIndex::ready`]).
    fn ready_read(&self, d: &Dispatcher) -> Result<()> {
        let eng = d.engine();
        let unit = self.def.unit();
        eng.follower_read(unit)?;
        if self.handle.phase() == Phase::Building {
            self.handle.wait_built(BUILD_WAIT)?;
        }
        let applied = eng.consensus().applied_index(unit);
        let target = if eng.leader_epoch(unit) > 0 {
            d.target(unit).max(applied)
        } else {
            applied
        };
        self.handle.sync(d, target, FRESH_WAIT)
    }
}

/// A shard went from the table's map or from this node (a re-split, a
/// merge, a move): the caller places the search again.
fn moved(what: String) -> SprigError {
    SprigError::new(SprigCode::ShardMoved, what)
}

/// The table's layout record as this node reads it now (empty: none).
fn layout_record(eng: &sprig_engine::Engine, tenant: u64, object: u32) -> Result<Vec<u8>> {
    let mut tx = Tx::begin(eng, TxnOptions::default())?;
    let raw = tx.get(&keys::layout_key(tenant, object))?;
    drop(tx);
    Ok(raw.map(|b| b.to_vec()).unwrap_or_default())
}

impl Manager {
    /// Whether this node answers for shard `def.shard` of its table now:
    /// it holds a copy of the shard's unit, and the shard is in the table's
    /// map here (where this node has the map), or its unit's span hasn't
    /// been cut over to other shards.
    fn answers_for(&self, def: &FtDef) -> Result<()> {
        let eng = self.d.engine();
        let unit = def.unit();
        if !self.copy_here(unit) {
            return Err(moved(format!(
                "this node holds no copy of shard {} (unit {})",
                def.shard, unit.0
            )));
        }
        let gone = match eng.object_map(def.tenant, def.object) {
            Some(m) => !m.shards().contains(&def.shard),
            None => eng
                .split_state(unit)
                .is_some_and(|st| st.phase == sprig_engine::shards::Phase::Retired),
        };
        if gone {
            return Err(moved(format!(
                "shard {} of object {} is no longer one of its shards here",
                def.shard, def.object
            )));
        }
        Ok(())
    }

    /// The index `def` describes (one shard's, asked by another node),
    /// made and its build started when missing. `layout`: the table's
    /// layout record as the asking node read it (empty: none).
    fn shard_index(&self, def: &FtDef, layout: &[u8]) -> Result<Arc<FtIndex>> {
        let mut tables = lock(&self.tables);
        let ti = tables
            .entry((def.tenant, def.object))
            .or_insert_with(|| TableIdx {
                version: 0,
                keys: Vec::new(),
                shards: Vec::new(),
                indexes: Vec::new(),
                spare: Vec::new(),
            });
        for x in ti.indexes.iter().chain(&ti.spare) {
            if !x.def.same(def) {
                continue;
            }
            match x.handle.phase() {
                Phase::Ready | Phase::Building => return Ok(Arc::clone(x)),
                // A failed index answers its error until it is built
                // again, at most once a minute.
                Phase::Failed(_) if !x.handle.retry_due() => return Ok(Arc::clone(x)),
                Phase::Failed(_) | Phase::Stopped => {}
            }
        }
        // The same index failed (and is due again) or stopped: replaced.
        let stale = |x: &Arc<FtIndex>| x.def.same(def);
        for x in ti.indexes.iter().chain(&ti.spare).filter(|x| stale(x)) {
            self.drop_index(x);
        }
        ti.indexes.retain(|x| !stale(x));
        ti.spare.retain(|x| !stale(x));
        let layout = if layout.is_empty() {
            unhex(&def.first)
                .and_then(|b| LayoutRecord::decode(&b))
                .ok_or_else(|| SprigError::internal("full-text index: no row layout"))?
                .layout(0)?
        } else {
            LayoutRecord::decode(layout)
                .ok_or_else(|| {
                    SprigError::internal("full-text index: a table's layout record doesn't decode")
                })?
                .layout(0)?
        };
        let mut want = def.clone();
        want.generation = ti
            .indexes
            .iter()
            .chain(&ti.spare)
            .filter(|x| {
                x.def.search == def.search && x.def.shard == def.shard && x.def.key == def.key
            })
            .map(|x| x.def.generation + 1)
            .max()
            .unwrap_or(0);
        let ix = self.create(want, layout)?;
        ti.spare.push(Arc::clone(&ix));
        Ok(ix)
    }

    /// One shard's index, ready for a search asked by another node, its
    /// snapshot and the parsed query (SE2251).
    fn serve(&self, ask: &ShardAsk) -> Result<(FtSnapshot, innodb::Node)> {
        let def = &ask.def;
        if def.shard == 0 || def.doc.is_some() {
            return Err(SprigError::internal(
                "full-text: a shard's search names no shard of a table",
            ));
        }
        self.answers_for(def)?;
        let ix = self.shard_index(def, &ask.layout)?;
        ix.ready_read(&self.d)?;
        let snap = ix.kind.store.snapshot();
        // A cutover while it got ready: what it read may be another
        // shard's now.
        self.answers_for(def)?;
        let text = String::from_utf8_lossy(&ask.query);
        let node = if ask.boolean {
            innodb::parse_boolean(&text, &ix.kind.an)
                .map_err(|e| SprigError::internal(format!("full-text query: {}", e.0)))?
        } else {
            innodb::parse_natural(&text, &ix.kind.an)
        };
        Ok((snap, node))
    }

    /// The first phase of a shard's search for another node: the shard's
    /// statistics of the query.
    ///
    /// # Errors
    /// `ShardMoved` when this node doesn't answer for the shard; the
    /// index's errors.
    pub(crate) fn serve_stats(&self, ask: &ShardAsk) -> Result<innodb::Stats> {
        let (snap, node) = self.serve(ask)?;
        Ok(innodb::stats(&node, &snap))
    }

    /// The second phase: the shard's rows ranked with `global` (the
    /// statistics summed over every shard), best first, only the best
    /// `top` when given, and the shard's own statistics as it ranked.
    ///
    /// # Errors
    /// As [`Manager::serve_stats`].
    pub(crate) fn serve_rank(
        &self,
        ask: &ShardAsk,
        global: &innodb::Stats,
        top: Option<usize>,
    ) -> Result<(Vec<Hit>, innodb::Stats)> {
        let (snap, node) = self.serve(ask)?;
        let own = innodb::stats(&node, &snap);
        let mut ranked = innodb::rank_with(&node, &snap, global);
        if let Some(n) = top {
            page(&mut ranked, n, &snap);
        }
        let mut hits = snap.hits(&ranked);
        order(&mut hits, top);
        Ok((hits, own))
    }
}

/// Brings the `FULLTEXT` and search indexes of `tenant`'s engine tables in
/// line with the catalog `cat` after a DDL statement, and waits for the
/// builds it started (the servers build a `FULLTEXT` key before they
/// answer).
pub(crate) async fn after_ddl(tenant: u64, cat: &super::catalog::EngineCatalog) {
    let Some(m) = manager() else {
        return;
    };
    let Ok(eng) = super::engine() else {
        return;
    };
    let mut with: Vec<u32> = Vec::new();
    let mut builds = Vec::new();
    for (obj, parsed) in &cat.tables {
        let Ok(def) = parsed.as_ref().as_ref() else {
            continue;
        };
        if def.fulltext.is_empty() && def.search.is_empty() {
            continue;
        }
        let Ok(object) = u32::try_from(obj.0) else {
            continue;
        };
        with.push(object);
        let sp = match eng.space(tenant, def).await {
            Ok(sp) => sp,
            Err(e) => {
                tracing::warn!(tenant, object, error = %e, "full-text indexes not checked after a DDL statement");
                continue;
            }
        };
        match m.sync_table(tenant, def, &sp) {
            Ok(ixs) => builds.extend(ixs),
            Err(e) => {
                tracing::warn!(tenant, object, error = %e, "full-text index not built");
            }
        }
    }
    m.retain_tables(tenant, &|o| with.contains(&o));
    for ix in builds {
        if ix.handle.phase() == Phase::Building {
            let h = Arc::clone(&ix.handle);
            let _ =
                tokio::task::spawn_blocking(move || h.wait_built(Duration::from_secs(3600))).await;
        }
    }
}

/// After `TRUNCATE TABLE` of `def` (its rows under a new generation, the
/// definition unchanged): its full-text indexes are moved to the new rows,
/// the old ones dropped with their files, and the builds waited for
/// (SE1020).
pub(crate) async fn after_truncate(tenant: u64, def: &TableDef) {
    let Some(m) = manager() else {
        return;
    };
    let Ok(eng) = super::engine() else {
        return;
    };
    if def.fulltext.is_empty() && def.search.is_empty() {
        return;
    }
    let Ok(object) = u32::try_from(def.object.0) else {
        return;
    };
    let sp = match eng.space(tenant, def).await {
        Ok(sp) => sp,
        Err(e) => {
            tracing::warn!(tenant, object, error = %e, "full-text indexes not moved after TRUNCATE; their next use moves them");
            return;
        }
    };
    let builds = match m.sync_table(tenant, def, &sp) {
        Ok(ixs) => ixs,
        Err(e) => {
            tracing::warn!(tenant, object, error = %e, "full-text index not built after TRUNCATE");
            return;
        }
    };
    for ix in builds {
        if ix.handle.phase() == Phase::Building {
            let h = Arc::clone(&ix.handle);
            let _ =
                tokio::task::spawn_blocking(move || h.wait_built(Duration::from_secs(3600))).await;
        }
    }
}

// ---------------------------------------------------------------------------
// One statement's searches.

/// A table a statement reads, as its `MATCH` calls name it.
#[derive(Debug, Clone)]
pub(crate) struct StmtTable {
    /// The planner's database and table names.
    pub schema: String,
    pub name: String,
    /// The tenant whose keyspace holds it.
    pub tenant: u64,
    pub def: Arc<TableDef>,
    pub sp: Space,
}

/// Keeps in `ranked` the rows that can be among the first `n` of the
/// search's order: those scoring above the `n`th best score, and of those
/// scoring it, the oldest (`seq`) that fill the page.
fn page(ranked: &mut Vec<(DocId, f32)>, n: usize, snap: &FtSnapshot) {
    if n >= ranked.len() {
        return;
    }
    // The rows scoring at least the `n`th best score (more where scores
    // tie: their order is by `seq`, read with the keys).
    let mut scores: Vec<f32> = ranked.iter().map(|r| r.1).collect();
    let at = n.saturating_sub(1);
    scores.select_nth_unstable_by(at, |a, b| b.total_cmp(a));
    let floor = scores[at];
    // Above the floor: all of them. At it: the oldest (`seq`) that fill the
    // page, as the order takes them.
    let above = ranked
        .iter()
        .filter(|r| r.1.total_cmp(&floor).is_gt())
        .count();
    let mut tied: Vec<(DocId, f32)> = ranked
        .iter()
        .copied()
        .filter(|r| r.1.total_cmp(&floor).is_eq())
        .collect();
    let room = n.saturating_sub(above);
    if tied.len() > room {
        let docs: Vec<DocId> = tied.iter().map(|r| r.0).collect();
        let mut by_seq: Vec<(u64, usize)> = snap
            .seqs(&docs)
            .into_iter()
            .enumerate()
            .map(|(i, q)| (q, i))
            .collect();
        by_seq.sort_unstable();
        let keep: Vec<(DocId, f32)> = by_seq.iter().take(room).map(|&(_, i)| tied[i]).collect();
        tied = keep;
    }
    ranked.retain(|r| r.1.total_cmp(&floor).is_gt());
    ranked.extend(tied);
}

/// `f` of every item, in `items`' order: at once, on a thread each, when
/// there are several (each a call to another node, or a read barrier that
/// may be one), so a split table's shards cost one round trip, not one per
/// shard (SE2406). The statement's read policy goes with each call.
fn each<T: Sync, R: Send>(items: &[T], f: impl Fn(&T) -> R + Sync) -> Vec<R> {
    if items.len() < 2 {
        return items.iter().map(&f).collect();
    }
    let policy = sprig_engine::reads::current();
    let f = &f;
    std::thread::scope(|s| {
        let running: Vec<_> = items
            .iter()
            .map(|x| {
                let policy = policy.clone();
                s.spawn(move || match policy {
                    Some(p) => sprig_engine::reads::sync_scope(p, || f(x)),
                    None => f(x),
                })
            })
            .collect();
        running
            .into_iter()
            .map(|h| h.join().unwrap_or_else(|e| std::panic::resume_unwind(e)))
            .collect()
    })
}

/// The search's order (best score first, then the oldest row), cut to the
/// first `top`.
fn order(hits: &mut Vec<Hit>, top: Option<usize>) {
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.seq.cmp(&b.seq)));
    if let Some(n) = top {
        hits.truncate(n);
    }
}

/// One search's answer.
struct Answer {
    index: String,
    /// Score per row key (after the prefix).
    scores: HashMap<Vec<u8>, f32>,
    /// The rows found, best first.
    hits: Vec<Hit>,
    pk_schema: RowSchema,
}

/// `MATCH ... AGAINST` for one statement ([`sprig_exec::FullText`]).
#[derive(Debug)]
pub(crate) struct StmtSearch {
    m: Arc<Manager>,
    tables: Vec<StmtTable>,
    answers: Mutex<Answers>,
}

/// One statement's searches already run, by `MATCH`, query text and (for
/// a page of the best rows only) the page's size.
type Answers = HashMap<(FtSpec, Vec<u8>, Option<usize>), Arc<AnswerBox>>;

#[derive(Debug)]
struct AnswerBox(Answer);

impl std::fmt::Debug for Answer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Answer")
            .field("index", &self.index)
            .field("hits", &self.hits.len())
            .finish_non_exhaustive()
    }
}

fn sql_err(e: &SprigError) -> SqlError {
    let p = e.protocol();
    let state = match &p.sqlstate {
        b"42000" => "42000",
        b"40001" => "40001",
        _ => "HY000",
    };
    SqlError::new(p.mysql_errno, state, e.message.clone())
}

fn no_index() -> SqlError {
    SqlError::new(
        1191,
        "HY000",
        "Can't find FULLTEXT index matching the column list",
    )
}

/// `MATCH` on a table with search indexes, none of which (and no
/// `FULLTEXT` key) covers exactly its columns.
fn no_search_index(spec: &FtSpec) -> SqlError {
    SqlError::new(
        SprigCode::SearchNoIndexForMatch.number(),
        "HY000",
        format!(
            "No FULLTEXT key or search index of `{}`.`{}` covers exactly the columns of MATCH ({}); \
             a search index serves MATCH over the very columns of its TEXT fields",
            spec.schema,
            spec.table,
            spec.columns.join(", ")
        ),
    )
}

impl StmtSearch {
    /// The searches of a statement reading `tables` (those with a
    /// `FULLTEXT` key or a search index; `MATCH` on any other table is
    /// 1191, as on the servers).
    pub(crate) fn new(m: &Arc<Manager>, tables: Vec<StmtTable>) -> Arc<Self> {
        Arc::new(Self {
            m: Arc::clone(m),
            tables,
            answers: Mutex::new(HashMap::new()),
        })
    }

    fn table(&self, spec: &FtSpec) -> Option<&StmtTable> {
        self.tables
            .iter()
            .find(|t| t.schema == spec.schema && t.name == spec.table)
    }

    /// The key of `t` covering exactly `spec`'s columns: a `FULLTEXT` key,
    /// else a search index (`true`). 1191 when there is none, as on the
    /// servers; 39821 when the table has search indexes but none fits.
    fn key<'t>(t: &'t StmtTable, spec: &FtSpec) -> Result<(&'t FtKey, bool), SqlError> {
        let miss = || {
            if t.def.search.is_empty() {
                no_index()
            } else {
                no_search_index(spec)
            }
        };
        let mut want: Vec<usize> = spec
            .columns
            .iter()
            .map(|c| t.def.column(c))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(miss)?;
        want.sort_unstable();
        want.dedup();
        keys_of(&t.def)
            .find(|(k, _)| {
                let mut have = k.cols.clone();
                have.sort_unstable();
                have == want
            })
            .ok_or_else(miss)
    }

    fn answer(&self, spec: &FtSpec, query: &[u8]) -> Result<Arc<AnswerBox>, SqlError> {
        self.answer_n(spec, query, None)
    }

    /// The score of row key `key` from a page of the best rows already
    /// searched (`top_hits`), when it is among them.
    fn paged_score(&self, spec: &FtSpec, query: &[u8], key: &[u8]) -> Option<f32> {
        lock(&self.answers).iter().find_map(|((s, q, page), a)| {
            (page.is_some() && s == spec && q == query)
                .then(|| a.0.scores.get(key).copied())
                .flatten()
        })
    }

    /// The search's answer: every row it finds (`top`: `None`), or only the
    /// first `top` in its order. The page ranks every row too (the scores
    /// decide the order), but reads the keys of the rows that can be among
    /// the first `top` only.
    fn answer_n(
        &self,
        spec: &FtSpec,
        query: &[u8],
        top: Option<usize>,
    ) -> Result<Arc<AnswerBox>, SqlError> {
        // Query expansion reads the first search's rows: always whole.
        let top = top.filter(|_| spec.mode != FtMode::Expansion);
        let k = (spec.clone(), query.to_vec(), top);
        if let Some(a) = lock(&self.answers).get(&k) {
            return Ok(Arc::clone(a));
        }
        let t = self.table(spec).ok_or_else(no_index)?;
        let (key, search) = Self::key(t, spec)?;
        let m = &self.m;
        // A split table: every shard's rows ranked with the statistics
        // summed over all of them (SE1655).
        if let Some(map) = m.d.engine().object_map(t.tenant, t.sp.object) {
            let run = || self.answer_split(t, spec, key, search, query, top, map);
            let on_runtime = tokio::runtime::Handle::try_current()
                .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
            let split = if on_runtime {
                tokio::task::block_in_place(run)
            } else {
                run()
            }?;
            if let Some(a) = split {
                let a = Arc::new(AnswerBox(a));
                lock(&self.answers).insert(k, Arc::clone(&a));
                return Ok(a);
            }
        }
        let ixs = m
            .sync_with(t.tenant, &t.def, &t.sp, &[0], &[0])
            .map_err(|e| sql_err(&e))?;
        let ix = ixs
            .into_iter()
            .find(|x| x.def.search == search && x.def.key == key.name)
            .ok_or_else(no_index)?;
        let wait = || ix.ready(m.dispatcher());
        let on_runtime = tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        if on_runtime {
            tokio::task::block_in_place(wait)
        } else {
            wait()
        }
        .map_err(|e| sql_err(&e))?;
        let text = String::from_utf8_lossy(query);
        let an = &ix.kind.an;
        let node = match spec.mode {
            FtMode::Boolean => {
                innodb::parse_boolean(&text, an).map_err(|e| SqlError::new(1064, "42000", e.0))?
            }
            FtMode::Natural | FtMode::Expansion => innodb::parse_natural(&text, an),
        };
        let snap = ix.kind.store.snapshot();
        let node = if spec.mode == FtMode::Expansion {
            // Blind expansion: the words of the first search's best rows
            // are added to the query, which runs again.
            let mut first = snap.hits(&innodb::rank(&node, &snap));
            first.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.seq.cmp(&b.seq)));
            first.truncate(EXPANSION_ROWS);
            let keys: Vec<Vec<u8>> = first.into_iter().map(|h| h.key).collect();
            let words = ix.kind.words_of(&keys).map_err(|e| sql_err(&e))?;
            innodb::expand(node, words)
        } else {
            node
        };
        let mut ranked = innodb::rank(&node, &snap);
        if let Some(n) = top {
            page(&mut ranked, n, &snap);
        }
        let mut hits = snap.hits(&ranked);
        order(&mut hits, top);
        let scores = hits.iter().map(|h| (h.key.clone(), h.score)).collect();
        let pk_schema = lock(&ix.kind.ex).pk_schema.clone();
        let a = Arc::new(AnswerBox(Answer {
            index: ix.name().to_owned(),
            scores,
            hits,
            pk_schema,
        }));
        lock(&self.answers).insert(k, Arc::clone(&a));
        Ok(a)
    }
}

/// How long a search of a split table keeps placing itself again while
/// its shards move (a cutover, a leader change).
const SPLIT_WAIT: Duration = Duration::from_secs(10);
/// Rounds a search of a split table runs again when a remote shard's
/// statistics moved between its two phases; the last round's answer
/// stands.
const SPLIT_ROUNDS: u32 = 3;

/// One shard of a split table in a search.
enum Part {
    /// An index here, with the snapshot both phases read.
    Here(FtSnapshot),
    /// A shard searched on the node leading it, with its first phase's
    /// statistics.
    Far(Box<ShardAsk>, innodb::Stats),
}

impl StmtSearch {
    /// [`StmtSearch::answer_n`] for a split table (`map`, its shard map as
    /// this node knows it): the query's statistics of every shard summed,
    /// then each shard's rows ranked with them, a page per shard, merged.
    /// `None`: the table is whole again.
    #[allow(clippy::too_many_arguments)]
    fn answer_split(
        &self,
        t: &StmtTable,
        spec: &FtSpec,
        key: &FtKey,
        search: bool,
        query: &[u8],
        top: Option<usize>,
        map: sprig_engine::shards::ObjectMap,
    ) -> Result<Option<Answer>, SqlError> {
        if spec.mode == FtMode::Expansion {
            return Err(SqlError::new(
                SprigCode::StatementNotDistributable.number(),
                "HY000",
                format!(
                    "MATCH ... WITH QUERY EXPANSION on `{}`.`{}`, which is split into shards, isn't \
                     served: its second search takes the words of the whole table's best rows",
                    spec.schema, spec.table
                ),
            ));
        }
        let want = wanted(t.tenant, t.sp.object, &t.def, &t.sp.layout, key, search)
            .ok_or_else(no_index)?;
        let an = want.analyzer().map_err(|e| sql_err(&e))?;
        let text = String::from_utf8_lossy(query);
        let boolean = spec.mode == FtMode::Boolean;
        let node = if boolean {
            innodb::parse_boolean(&text, &an).map_err(|e| SqlError::new(1064, "42000", e.0))?
        } else {
            innodb::parse_natural(&text, &an)
        };
        let pk_schema = extract_of(&want, (*t.sp.layout).clone())
            .map_err(|e| sql_err(&e))?
            .pk_schema;
        let eng = self.m.d.engine().clone();
        let until = std::time::Instant::now() + SPLIT_WAIT;
        let mut map = map;
        let mut round = 0;
        let hits = loop {
            round += 1;
            let last = round >= SPLIT_ROUNDS;
            match self.split_round(t, &want, &node, query, boolean, top, &map, last) {
                Ok(Some(h)) => break h,
                Ok(None) if std::time::Instant::now() < until => {}
                Ok(None) => {
                    return Err(sql_err(&moved(format!(
                        "the shards of `{}`.`{}` kept changing during a full-text search; retry",
                        spec.schema, spec.table
                    ))));
                }
                Err(e) if e.retryable && std::time::Instant::now() < until => {
                    tracing::debug!(error = %e, "full-text search of a split table: placed again");
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => return Err(sql_err(&e)),
            }
            match eng.object_map(t.tenant, t.sp.object) {
                Some(m) => map = m,
                None => return Ok(None),
            }
        };
        let scores = hits.iter().map(|h| (h.key.clone(), h.score)).collect();
        Ok(Some(Answer {
            index: want.key.clone(),
            scores,
            hits,
            pk_schema,
        }))
    }

    /// One round of [`StmtSearch::answer_split`] over `map`'s shards: the
    /// hits in the search's order, or `None` when the map or (before the
    /// `last` round) a remote shard's statistics changed meanwhile.
    #[allow(clippy::too_many_arguments)]
    fn split_round(
        &self,
        t: &StmtTable,
        want: &FtDef,
        node: &innodb::Node,
        query: &[u8],
        boolean: bool,
        top: Option<usize>,
        map: &sprig_engine::shards::ObjectMap,
        last: bool,
    ) -> Result<Option<Vec<Hit>>> {
        let m = &self.m;
        let eng = m.d.engine();
        let held = m.held(t.tenant, Some(map));
        let ixs: Vec<Arc<FtIndex>> = m
            .sync_with(t.tenant, &t.def, &t.sp, &held, &map.shards())?
            .into_iter()
            .filter(|x| x.def.search == want.search && x.def.key == want.key)
            .collect();
        let mut far: Vec<u32> = map
            .shards()
            .into_iter()
            .filter(|s| !held.contains(s))
            .collect();
        far.sort_unstable();
        far.dedup();
        let mut parts: Vec<Part> = Vec::with_capacity(ixs.len() + far.len());
        let mut global = innodb::Stats::default();
        // Each shard's read barrier is a round trip to its leader where it
        // is led elsewhere: all at once then (SE2406). Where this node
        // leads every shard (its lease answers) or none is replicated: one
        // after another.
        let get = |ix: &Arc<FtIndex>| -> Result<FtSnapshot> {
            ix.ready_read(m.dispatcher())?;
            Ok(ix.kind.store.snapshot())
        };
        let ready: Vec<Result<FtSnapshot>> = if ixs.iter().all(|ix| {
            let u = ix.def.unit();
            !eng.is_replicated_unit(u) || eng.leader_epoch(u) > 0
        }) {
            ixs.iter().map(get).collect()
        } else {
            each(&ixs, get)
        };
        for snap in ready {
            let snap = snap?;
            global.add(&innodb::stats(node, &snap));
            parts.push(Part::Here(snap));
        }
        let remote = if far.is_empty() {
            None
        } else {
            let r = m.remote().ok_or_else(|| {
                SprigError::internal("full-text: a shard held elsewhere and no remote search")
            })?;
            let layout = layout_record(eng, t.tenant, t.sp.object)?;
            let asks: Vec<ShardAsk> = far
                .into_iter()
                .map(|s| {
                    let mut def = want.clone();
                    def.shard = s;
                    ShardAsk {
                        def,
                        layout: layout.clone(),
                        query: query.to_vec(),
                        boolean,
                    }
                })
                .collect();
            // A call to another node per shard, all at once (SE2406).
            let stats = each(&asks, |ask| r.stats(ask));
            for (ask, st) in asks.into_iter().zip(stats) {
                let st = st?;
                global.add(&st);
                parts.push(Part::Far(Box::new(ask), st));
            }
            Some(r)
        };
        let far_parts: Vec<(&ShardAsk, &innodb::Stats)> = parts
            .iter()
            .filter_map(|p| match p {
                Part::Far(ask, st) => Some((&**ask, st)),
                Part::Here(_) => None,
            })
            .collect();
        let ranked_far = match remote {
            Some(r) => each(&far_parts, |(ask, _)| r.rank(ask, &global, top)),
            None => Vec::new(),
        };
        let mut hits = Vec::new();
        let mut same = true;
        for p in &parts {
            if let Part::Here(snap) = p {
                let mut ranked = innodb::rank_with(node, snap, &global);
                if let Some(n) = top {
                    page(&mut ranked, n, snap);
                }
                hits.extend(snap.hits(&ranked));
            }
        }
        for ((_, st), got) in far_parts.iter().zip(ranked_far) {
            let (h, now) = got?;
            same &= now == **st;
            hits.extend(h);
        }
        let epoch = eng.object_map(t.tenant, t.sp.object).map(|x| x.epoch);
        if epoch != Some(map.epoch) || (!same && !last) {
            return Ok(None);
        }
        order(&mut hits, top);
        Ok(Some(hits))
    }
}

impl FullText for StmtSearch {
    fn check(&self, spec: &FtSpec) -> Result<(), SqlError> {
        let t = self.table(spec).ok_or_else(no_index)?;
        Self::key(t, spec).map(|_| ())
    }

    fn score(
        &self,
        spec: &FtSpec,
        query: &[u8],
        pk: &[sprig_engine::row::Value],
    ) -> Result<f64, SqlError> {
        let t = self.table(spec).ok_or_else(no_index)?;
        let mut key = Vec::with_capacity(16);
        for (v, kc) in pk.iter().zip(t.def.pk_key(false)) {
            if typed::encode_column(&mut key, kc, v).is_err() {
                return Ok(0.0);
            }
        }
        if let Some(s) = self.paged_score(spec, query, &key) {
            return Ok(f64::from(s));
        }
        let a = self.answer(spec, query)?;
        Ok(a.0.scores.get(&key).map_or(0.0, |s| f64::from(*s)))
    }

    fn hits(
        &self,
        spec: &FtSpec,
        query: &[u8],
    ) -> Result<Option<(String, Vec<Vec<sprig_engine::row::Value>>)>, SqlError> {
        self.hits_of(spec, query, None)
    }

    fn top_hits(
        &self,
        spec: &FtSpec,
        query: &[u8],
        n: usize,
    ) -> Result<Option<(String, Vec<Vec<sprig_engine::row::Value>>)>, SqlError> {
        self.hits_of(spec, query, Some(n))
    }
}

/// A search's index name and rows' primary keys ([`FullText::hits`]).
type Found = Option<(String, Vec<Vec<sprig_engine::row::Value>>)>;

impl StmtSearch {
    fn hits_of(&self, spec: &FtSpec, query: &[u8], top: Option<usize>) -> Result<Found, SqlError> {
        let a = self.answer_n(spec, query, top)?;
        let mut out = Vec::with_capacity(a.0.hits.len());
        for h in &a.0.hits {
            let Ok(v) = record::decode(&a.0.pk_schema, &Bytes::from(h.pk.clone())) else {
                return Ok(None);
            };
            out.push(v);
        }
        Ok(Some((a.0.index.clone(), out)))
    }
}

#[cfg(test)]
mod gone_tests;
#[cfg(test)]
mod split_tests;
#[cfg(test)]
mod tests;
