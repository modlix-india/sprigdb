//! Approximate sizes of a tenant's tables on this node's copy of its unit,
//! for size reports (the peer service's `CatalogPeer.TableSizes`: the AI
//! digests and the DBA tools). Read-only, and bounded: no table is scanned
//! in full, and one request reads at most [`MAX_PROBED_ROWS`] rows and
//! runs for about [`MAX_TIME`].
//!
//! ```text
//! ids     each table id once (repeats dropped); object 0 (the catalog
//!         records) and the unversioned objects (queues, Redis) are left
//!         out; every other id gets an entry: a table with no key here is
//!         0 rows ("count") and 0 bytes
//! bytes   per shard of the tenant held here, the object's key range as
//!         the store estimates it (SST files and memtables, compressed,
//!         versions not yet collected included): kind P (the rows) is
//!         data, the rest (indexes, the statistics and layout records) is
//!         index. About one index-block lookup per range.
//! rows    approximate. The planner statistics' count ([`super::stats`]:
//!         the record this process holds, else the stored one, read as a
//!         bounded read on a copy that never waits for the leader) as of
//!         when they were taken ("stats"); no record: the table's first
//!         rows counted up to PROBE_ROWS ("count", exact below it), or
//!         PROBE_ROWS as a lower bound ("at_least"); "unknown" (0, meaning
//!         not known, never "empty") when this copy can't read now or the
//!         request's budget is spent. The rows written since the
//!         statistics, as counted per table at commit ([`ADD_WRITES`]), are
//!         added.
//! ```
//!
//! Only counts and byte totals leave this module, never a key or a value.

use std::time::Duration;

use sprig_catalog::records::TableSize;
use sprig_common::Result;
use sprig_engine::keys::{self, KeyPrefix, KeyRange, kind};
use sprig_engine::reads::{ReadMode, ReadPolicy, sync_scope};
use sprig_engine::store::IterOpts;
use sprig_engine::txn::{self, Dir, TxnOptions};
use sprig_engine::{Cf, Engine};
use sprig_plan::stats::TableStats;

/// Rows counted for a table without statistics. Automatic statistics
/// collection starts at [`super::stats::AUTO_MIN_ROWS`], so a table
/// without statistics is usually below it.
pub(crate) const PROBE_ROWS: usize = 1_000;

/// Most shards of one tenant looked for.
const MAX_SHARDS: usize = 4_096;

/// How stale the statistics record may be when read on a copy.
const RECORD_LAG: Duration = Duration::from_secs(3_600);

/// Rows one request counts at most (tables without statistics); the tables
/// after the budget is spent get "unknown" rows.
pub(crate) const MAX_PROBED_ROWS: usize = 20_000;

/// About how long one request reads rows; the tables after it get
/// "unknown" rows (their bytes, index lookups only, are still given).
pub(crate) const MAX_TIME: Duration = Duration::from_secs(2);

/// Whether a table's rows add the net row writes applied on the answering
/// node since its statistics were taken ("stats+writes"): on, now that
/// [`super::stats`] counts them per table, at commit, where each replica
/// applies them (SE665: never another tenant's, never a rollback's).
/// [`rows_known`] reads them through `stats::rows_now`, the one place that
/// adds them.
pub(crate) const ADD_WRITES: bool = true;

/// A table's rows from its statistics: (rows, when taken in µs, whether
/// this node's writes since were added). The newer of the record this
/// process holds and `stored` (as just read: another node may have taken
/// newer ones); `None` without statistics.
fn rows_known(tenant: u64, object: u32, stored: Option<&TableStats>) -> Option<(u64, u64, bool)> {
    if ADD_WRITES {
        return super::stats::rows_now(tenant, object, stored);
    }
    let held = super::stats::cached(tenant, object);
    let s: &TableStats = match (held.as_deref(), stored) {
        (Some(h), Some(st)) if st.at_us > h.at_us => st,
        (Some(h), _) => h,
        (None, Some(st)) => st,
        (None, None) => return None,
    };
    Some((s.rows, s.at_us, false))
}

/// The shards of `tenant` with any key on this node, in order (shard 0
/// first: it holds the catalog records). One seek per shard.
fn shards_here(eng: &Engine, tenant: u64) -> Vec<u32> {
    let r = keys::tenant_range(tenant);
    let mut it = eng.store().iter(Cf::Data, IterOpts::range(&r));
    let mut out = Vec::new();
    let mut at = r.start.clone();
    while out.len() < MAX_SHARDS {
        it.seek(&at);
        if !it.valid() {
            break;
        }
        let k = it.key();
        let (Some(t), Some(s)) = (k.get(..8), k.get(8..12)) else {
            break;
        };
        if t != tenant.to_be_bytes() {
            break;
        }
        let shard = u32::from_be_bytes(s.try_into().unwrap_or_default());
        out.push(shard);
        let Some(next) = shard.checked_add(1) else {
            break;
        };
        at = keys::shard_range(tenant, next).start;
    }
    out
}

fn rows_prefix(tenant: u64, shard: u32, object: u32) -> Vec<u8> {
    let mut p = KeyPrefix {
        tenant,
        shard,
        object,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    // Every row generation of the object: kind P, any index number.
    p.truncate(17);
    p
}

/// The bytes of `object` in `shards`: (data, index).
fn bytes_of(eng: &Engine, tenant: u64, object: u32, shards: &[u32]) -> (u64, u64) {
    let (mut data, mut all) = (0u64, 0u64);
    for s in shards {
        all = all.saturating_add(
            eng.store()
                .approx_size_all(Cf::Data, &keys::object_range(tenant, *s, object)),
        );
        data = data.saturating_add(eng.store().approx_size_all(
            Cf::Data,
            &KeyRange::prefix(&rows_prefix(tenant, *s, object)),
        ));
    }
    // The two estimates come from separate lookups: data never exceeds all.
    let data = data.min(all);
    (data, all - data)
}

/// The statistics record of `object` and, without one, the table's first
/// rows counted up to [`PROBE_ROWS`] (+1 to know it went past). A copy
/// reads its own state, at most [`RECORD_LAG`] behind.
///
/// SQL rows are only ever in shard 0 (the gateway's key layout: tables
/// aren't sharded by row), so only shard 0 is counted, while the bytes add
/// up every shard held here (a split table's other shards, the statistics
/// and index records): count every shard here too once SQL tables split.
fn read_rows(
    eng: &Engine,
    tenant: u64,
    object: u32,
    probe: bool,
) -> Result<(Option<TableStats>, Option<usize>)> {
    let policy = ReadPolicy::new(
        ReadMode::Bounded {
            max_lag: RECORD_LAG,
        },
        Duration::ZERO,
        0,
    );
    sync_scope(policy, || {
        let mut tx = eng.begin(TxnOptions::default())?;
        // Two reads: an uncertainty conflict of the second restarts both
        // (`Txn::restarting`, SE2260).
        let r = tx.restarting(|tx| {
            let stats = tx
                .get_snapshot(&super::stats::record_key(tenant, object))?
                .and_then(|raw| TableStats::decode(&raw));
            if stats.is_some() || !probe {
                return Ok((stats, None));
            }
            let r = KeyRange::prefix(&rows_prefix(tenant, 0, object));
            let n = tx.scan(&r, Dir::Forward, PROBE_ROWS + 1, txn::ReadMode::Snapshot)?;
            Ok((None, Some(n.len())))
        });
        tx.rollback();
        r
    })
}

/// The approximate sizes of `tenant`'s tables `objects` on this node's
/// copy, in the order asked, each id once (see the module docs for which
/// ids get an entry). A record this copy can't read, or a table past the
/// request's budget, gives "unknown" rows.
pub(crate) fn table_sizes(eng: &Engine, tenant: u64, objects: &[u32]) -> Vec<TableSize> {
    table_sizes_within(eng, tenant, objects, MAX_PROBED_ROWS, MAX_TIME)
}

/// [`table_sizes`] with its budget: rows counted and time.
fn table_sizes_within(
    eng: &Engine,
    tenant: u64,
    objects: &[u32],
    max_rows: usize,
    max_time: Duration,
) -> Vec<TableSize> {
    let started = std::time::Instant::now();
    let shards = shards_here(eng, tenant);
    let mut seen = std::collections::HashSet::with_capacity(objects.len());
    let mut probed = 0usize;
    let mut out = Vec::with_capacity(objects.len());
    for &object in objects {
        // Object 0 is the catalog records; unversioned objects (queues)
        // and the Redis databases aren't tables.
        if object == 0 || object >= keys::UNVERSIONED_OBJECT_MIN || !seen.insert(object) {
            continue;
        }
        let (data_bytes, index_bytes) = bytes_of(eng, tenant, object, &shards);
        let spent = started.elapsed() >= max_time;
        let probe = max_rows.saturating_sub(probed) > PROBE_ROWS;
        let label = |added: bool| if added { "stats+writes" } else { "stats" };
        let (rows, rows_from, at_us) = if spent {
            // Out of time: what this process holds, else unknown.
            match rows_known(tenant, object, None) {
                Some((rows, at, added)) => (rows, label(added), at),
                None => (0, "unknown", 0),
            }
        } else {
            match read_rows(eng, tenant, object, probe) {
                Ok((stored, counted)) => {
                    probed += counted.unwrap_or(0);
                    match (rows_known(tenant, object, stored.as_ref()), counted) {
                        (Some((rows, at, added)), _) => (rows, label(added), at),
                        (None, Some(n)) if n > PROBE_ROWS => (PROBE_ROWS as u64, "at_least", 0),
                        (None, Some(n)) => (n as u64, "count", 0),
                        // Past the budget of rows counted.
                        (None, None) => (0, "unknown", 0),
                    }
                }
                // This copy can't read now (no leader known lately, a
                // commit across units unfinished here): the bytes stand.
                Err(e) => {
                    tracing::debug!(tenant, object, error = %e, "table sizes: rows not read");
                    (0, "unknown", 0)
                }
            }
        };
        out.push(TableSize {
            object,
            rows,
            rows_from: rows_from.to_owned(),
            stats_at_ms: at_us / 1000,
            data_bytes,
            index_bytes,
        });
    }
    if probed > 0 || started.elapsed() >= max_time {
        tracing::debug!(
            tenant,
            tables = out.len(),
            probed,
            ms = started.elapsed().as_millis(),
            "table sizes read"
        );
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use sprig_engine::{EngineConfig, StoreKind};

    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let d = std::env::temp_dir().join(format!(
                "sprig-sizes-{tag}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos())
            ));
            std::fs::create_dir_all(&d).unwrap();
            Self(d)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn open(dir: &std::path::Path, store: StoreKind) -> Engine {
        let mut cfg = EngineConfig::new(dir);
        cfg.store = store;
        cfg.checkpoint_interval = Duration::ZERO;
        Engine::open(cfg).unwrap()
    }

    fn key(tenant: u64, object: u32, kind: u8, index: u16, i: u32) -> bytes::Bytes {
        let mut k = KeyPrefix {
            tenant,
            shard: 0,
            object,
            kind,
            index,
        }
        .to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        bytes::Bytes::from(k)
    }

    /// `n` rows of `value` in table `object`, each with one index entry.
    fn put_rows(eng: &Engine, tenant: u64, object: u32, n: u32, value: &[u8]) {
        let mut tx = eng.begin(TxnOptions::default()).unwrap();
        for i in 0..n {
            tx.put(
                key(tenant, object, kind::PRIMARY, 0, i).to_vec(),
                bytes::Bytes::copy_from_slice(value),
            )
            .unwrap();
            tx.put(
                key(tenant, object, kind::SECONDARY, 1, i).to_vec(),
                bytes::Bytes::new(),
            )
            .unwrap();
        }
        tx.commit().unwrap().wait().unwrap();
        // Durable isn't applied: sizes read the store, which the apply
        // fills a moment later (under a loaded test run, after the read).
        let u = sprig_engine::UnitId(tenant);
        let c = eng.consensus();
        let until = std::time::Instant::now() + Duration::from_secs(30);
        while c.applied_index(u) < c.durable_index(u) && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn small_tables_are_counted_and_large_ones_bounded() {
        let d = TempDir::new("count");
        let eng = open(&d.0, StoreKind::Mem);
        let t = 4_242_000_001;
        put_rows(&eng, t, 40, 37, &[7u8; 100]);
        put_rows(&eng, t, 41, 1_200, &[7u8; 10]);
        let got = table_sizes(&eng, t, &[0, 40, 41, 42, keys::QUEUES_OBJECT]);
        let by: std::collections::HashMap<u32, &TableSize> =
            got.iter().map(|s| (s.object, s)).collect();
        assert_eq!(by.len(), 3, "{got:?}");
        assert_eq!((by[&40].rows, by[&40].rows_from.as_str()), (37, "count"));
        assert_eq!(
            (by[&41].rows, by[&41].rows_from.as_str()),
            (PROBE_ROWS as u64, "at_least")
        );
        assert_eq!(
            (by[&42].rows, by[&42].data_bytes, by[&42].index_bytes),
            (0, 0, 0)
        );
        // The rows (100-byte values) outweigh their index entries.
        assert!(by[&40].data_bytes >= 37 * 100, "{:?}", by[&40]);
        assert!(by[&40].index_bytes > 0, "{:?}", by[&40]);
        assert!(by[&40].index_bytes < by[&40].data_bytes, "{:?}", by[&40]);
        // Another tenant's tables are not this one's.
        let other = table_sizes(&eng, t + 1, &[40]);
        assert_eq!((other[0].rows, other[0].data_bytes), (0, 0), "{other:?}");
    }

    #[test]
    fn a_statistics_record_gives_the_rows() {
        let d = TempDir::new("stats");
        let eng = open(&d.0, StoreKind::Mem);
        let t = 4_242_000_002;
        put_rows(&eng, t, 50, 10, b"x");
        let st = TableStats {
            rows: 123_456,
            sampled: 10,
            version: 1,
            at_us: 1_000,
            columns: Vec::new(),
            indexes: Vec::new(),
        };
        let mut tx = eng.begin(TxnOptions::default()).unwrap();
        tx.put(
            super::super::stats::record_key(t, 50),
            bytes::Bytes::from(st.encode()),
        )
        .unwrap();
        tx.commit().unwrap().wait().unwrap();
        // Row changes count per table and only where commits apply
        // (`stats::Counts`, SE665): no write was committed here, so none is
        // added to the record's rows.
        let got = table_sizes(&eng, t, &[50]);
        // A record from before this process counted: every write applied
        // since is added (none here).
        assert_eq!(got[0].rows_from, "stats+writes", "{got:?}");
        assert_eq!(got[0].rows, 123_456, "{got:?}");
        assert_eq!(got[0].stats_at_ms, 1);
    }

    #[test]
    fn repeated_ids_once_and_a_budget_per_request() {
        let d = TempDir::new("budget");
        let eng = open(&d.0, StoreKind::Mem);
        let t = 4_242_000_005;
        for o in 80..86 {
            put_rows(&eng, t, o, 1_500, b"v");
        }
        // One id asked 10,000 times is read once.
        let ids = vec![80u32; 10_000];
        let got = table_sizes(&eng, t, &ids);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].rows_from, "at_least");
        // A budget of 3,000 rows: two tables probed (1,001 each), then the
        // rest are unknown (0 means not known), with their bytes.
        let all: Vec<u32> = (80..86).collect();
        let got = table_sizes_within(&eng, t, &all, 3_000, MAX_TIME);
        let from: Vec<&str> = got.iter().map(|s| s.rows_from.as_str()).collect();
        assert_eq!(
            from,
            [
                "at_least", "at_least", "unknown", "unknown", "unknown", "unknown"
            ],
            "{got:?}"
        );
        assert!(got.iter().all(|s| s.data_bytes > 0), "{got:?}");
        // No time left: nothing is counted.
        let got = table_sizes_within(&eng, t, &all, MAX_PROBED_ROWS, Duration::ZERO);
        assert!(got.iter().all(|s| s.rows_from == "unknown"), "{got:?}");
        // The order asked is kept.
        let got = table_sizes(&eng, t, &[85, 81, 85, 83]);
        let order: Vec<u32> = got.iter().map(|s| s.object).collect();
        assert_eq!(order, [85, 81, 83]);
    }

    #[test]
    fn unflushed_writes_count_on_rocksdb() {
        let d = TempDir::new("rocks");
        let eng = open(&d.0, StoreKind::Rocks);
        let t = 4_242_000_003;
        put_rows(&eng, t, 60, 20_000, &[0x5a; 200]);
        let r = keys::object_range(t, 0, 60);
        let files_only = eng.store().approx_size(Cf::Data, &r);
        let before = table_sizes(&eng, t, &[60]);
        eng.store().flush_all().unwrap();
        let after = table_sizes(&eng, t, &[60]);
        // 4 MB of rows: seen before the flush (memtables), and after it.
        assert!(
            before[0].data_bytes >= 1_000_000,
            "{before:?} (files only {files_only})"
        );
        assert!(after[0].data_bytes > 0, "{after:?}");
        assert!(after[0].data_bytes <= 8_000_000, "{after:?}");
    }

    /// The peer service answers sizes from its engine, the remote client
    /// reads them, and nothing past the counts comes back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sizes_through_the_peer_service() {
        use sprig_api::proto::internal::catalog_peer_server::CatalogPeerServer;
        use sprig_catalog::records::RecordStore;
        let d = TempDir::new("peer");
        let eng = open(&d.0, StoreKind::Mem);
        let t = 4_242_000_004;
        put_rows(&eng, t, 70, 250, &[1u8; 64]);
        let recs = crate::tenant::catalog_records::EngineRecords::on(eng);
        let svc = crate::tenant::catalog_records::CatalogService::on(recs.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = tonic::service::Routes::new(CatalogPeerServer::new(svc)).prepare();
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    return;
                };
                let routes = routes.clone();
                tokio::spawn(async move {
                    let svc = hyper_util::service::TowerToHyperService::new(routes);
                    let _ = hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .http2_only()
                    .serve_connection(hyper_util::rt::TokioIo::new(sock), svc)
                    .await;
                });
            }
        });
        let remote = sprig_catalog::records::remote::RemoteRecords::at(addr.to_string(), None);
        let tid = sprig_common::ids::TenantId(t);
        let got = remote.table_sizes(tid, &[70, 71]).await.unwrap().unwrap();
        let local = recs.table_sizes(tid, &[70, 71]).await.unwrap().unwrap();
        assert_eq!(got, local);
        assert_eq!((got.node, got.leader), (0, true));
        assert_eq!(got.tables.len(), 2, "{got:?}");
        assert_eq!(
            (got.tables[0].rows, got.tables[0].rows_from.as_str()),
            (250, "count")
        );
        assert!(got.tables[0].data_bytes >= 250 * 64, "{got:?}");
        // Too many tables in one request: refused, not served in part.
        let many: Vec<u32> =
            (1..=u32::try_from(sprig_catalog::records::MAX_SIZED_TABLES).unwrap() + 1).collect();
        assert!(remote.table_sizes(tid, &many).await.is_err());
    }

    /// A node of a build without `TableSizes` answers Unimplemented: the
    /// client says "no sizes" at once, without retrying.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_older_peer_gives_no_sizes_at_once() {
        use sprig_catalog::records::RecordStore;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = tonic::service::Routes::default().prepare();
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    return;
                };
                let routes = routes.clone();
                tokio::spawn(async move {
                    let svc = hyper_util::service::TowerToHyperService::new(routes);
                    let _ = hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .http2_only()
                    .serve_connection(hyper_util::rt::TokioIo::new(sock), svc)
                    .await;
                });
            }
        });
        let remote = sprig_catalog::records::remote::RemoteRecords::at(addr.to_string(), None);
        let t0 = std::time::Instant::now();
        let got = remote
            .table_sizes(sprig_common::ids::TenantId(4_242_000_006), &[70])
            .await
            .unwrap();
        assert!(got.is_none());
        assert!(t0.elapsed() < Duration::from_secs(5), "{:?}", t0.elapsed());
    }
}
