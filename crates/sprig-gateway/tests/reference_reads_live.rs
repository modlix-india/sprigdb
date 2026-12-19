//! Reference tables, step 3 (SE2466 4(a), SE2569): reads of a reference
//! table through each node's own copy of the tenant's reference unit, at the
//! statement's timestamp, on three replicated gateways with spread shard
//! leaders. Needs step 1 (`CREATE TABLE ... REFERENCE`, SE2560 to SE2564)
//! and step 2 (the reference unit's copies on every node holding the
//! tenant's unit, SE2565).
//!
//! - `rr_1_joins_with_a_reference_table_match_unsplit` (Q1): a 4-shard
//!   table (`SHARDS = 4`) joined to a 1,000-row reference table gives, from
//!   each of the 3 gateways, the same rows as the same join with an unsplit
//!   copy of the 4-shard table: an ordered checksum over 5 joins (equality,
//!   range, aggregate, `LEFT JOIN`, a subquery).
//! - `rr_2_reference_reads_move_no_rows_over_unit_peer` (Q2): once the
//!   metrics hold still (`quiet`), a reference-only `SELECT` from each
//!   gateway that doesn't lead the reference unit moves
//!   `sprig_unit_peer_reads_total{outcome="rows"}` on the reference unit's
//!   leader by 0, and its reads are served on the copy
//!   (`sprig_reference_reads_total{served="copy"}` moves). The control:
//!   with `sharding.reference_reads = primary` for the tenant the same
//!   statements move it by at least 1 each. Only the leader's count: a
//!   read of the reference unit over `UnitPeer` gets rows only from the
//!   unit's leader (another node answers `not_led`), while every query on
//!   a gateway that doesn't lead the tenant's own unit also reads the
//!   tenant's stream list there (`exec::streams::select::run`, with
//!   `replication.sessions_anywhere`), rows the tenant unit's leader
//!   counts. So the test needs the two units led on different gateways,
//!   and prints the 3 nodes' sum beside it.
//! - `rr_3_a_write_is_seen_by_the_next_read_on_every_gateway` (Q3): 200
//!   rounds of an `UPDATE` of the reference table on gateway `i`, then a
//!   read of that row on each of the 3 gateways: every read sees the write.
//!   The copies' waits (`sprig_reference_copy_wait_seconds`, its quantile
//!   1 per gateway) stay within `sharding.reference_max_lag_ms`; the reads'
//!   p50 and p99 are reported, client-side and the copies' own.
//! - `rr_4_a_held_copy_reads_the_primary_and_never_stale` (Q4): a test hook
//!   holds back the apply of the reference unit on one gateway that doesn't
//!   lead it (`SPRIGDB_TEST_HOLD_APPLY_FILE`, which `tools/live/stack.sh`
//!   gives each gateway of a test cluster as `$SPRIG_LIVE_STATE/
//!   hold-apply-<n>`); then 50 rounds of write-then-read from that gateway:
//!   0 stale answers, its fallback count (`served` `not_ready`, `stale` or
//!   `behind`) moves by at least 1, and once the hook is cleared its copy
//!   serves again (`served="copy"` moves).
//! - `rr_4b_a_restarted_copy_never_answers_stale` (Q4b, the lead's, not
//!   gating, run once and reported): the gateway of a copy is killed, the
//!   table written meanwhile, and the gateway started again: its first
//!   reads fall back to the primary while its copy catches up, with no
//!   stale answer and no error.
//!
//! - `rr_5_a_reader_on_the_reference_units_leader_sees_new_rows` (SE2645):
//!   on the gateway leading the reference unit but not the tenant's unit,
//!   reader sessions read the reference table at a view a copy of the
//!   tenant's unit opened. 5 rounds of an `UPDATE` of one row through
//!   gateway 1 (it touches the reference unit only), each followed at once
//!   by an exact reader read there (`READ_FROM(follower)`), which must see
//!   it, and a bounded one (`@replica`), which must see it within
//!   `reads.nearest_max_lag_ms` (5 s) plus 1 s; then, after 30 s with no
//!   writes, a bounded read and a join with the split table on the same
//!   gateway. Before SE2645 they answered the old row (the view stayed at
//!   the tenant copy's last version, 30 s and more behind) with no error.
//!
//! ```sh
//! SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIGDB_ENGINE_SHARD_LEADERS=spread \
//!   SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep '=' | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test reference_reads_live -- --ignored --nocapture --test-threads 1
//! ```
//!
//! `SPRIG_RR_ROWS` (default 20,000) rows in the 4-shard table, `SPRIG_RR_ROUNDS`
//! (default 200) rounds for Q3. Gateway n's metrics are read at
//! `127.0.0.1:<SPRIG_LIVE_PORT + 90 + n>/metrics`. Each test raises the
//! DC's cluster version to this build first (SE2564) and works in the
//! database `rr_db`, made once (the tables are made again when missing).
//! `rr_4b` kills a gateway and starts it again.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::many_single_char_names,
    clippy::format_push_string,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts, Value as SqlValue};
use serde_json::Value;
use sprig_engine::shards::reference_unit;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: needs SPRIG_LIVE_ETCD, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, \
     SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MYSQL/_HTTP, SPRIG_LIVE_SPRIGCTL, \
     SPRIG_LIVE_STATE; tools/live/README.md";

const PEER_READS: &str = "sprig_unit_peer_reads_total";
const REF_READS: &str = "sprig_reference_reads_total";
const REF_WAIT: &str = "sprig_reference_copy_wait_seconds";
const DB: &str = "rr_db";
/// The reference table's rows.
const REF_ROWS: u64 = 1_000;
/// `sharding.reference_max_lag_ms`'s default.
const MAX_LAG: Duration = Duration::from_millis(2_000);

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn num(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

struct Env {
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    tenant: String,
    user: String,
    password: String,
    /// Gateway n: its MySQL listener and its HTTP one.
    gw: BTreeMap<u64, (String, String)>,
    base: u64,
}

async fn env() -> Env {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let gw = (1..=3u64)
        .map(|n| {
            (
                n,
                (
                    var(&format!("SPRIG_LIVE_GW{n}_MYSQL")),
                    var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
                ),
            )
        })
        .collect();
    Env {
        global,
        dc,
        tenant: var("SPRIG_LIVE_TENANT"),
        user: var("SPRIG_LIVE_USER"),
        password: var("SPRIG_LIVE_PASSWORD"),
        gw,
        base: num("SPRIG_LIVE_PORT", 45_000),
    }
}

impl Env {
    async fn tenant_id(&self) -> u64 {
        let prefix = self.global.tier().key("tenants/").unwrap();
        let page = self
            .global
            .list(
                &prefix,
                sprig_meta::ListOpts {
                    limit: 10_000,
                    ..sprig_meta::ListOpts::default()
                },
            )
            .await
            .unwrap();
        for kv in page.kvs {
            if let Ok(r) =
                sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
                && r.body.name == self.tenant
            {
                return r.body.tenant_id;
            }
        }
        panic!("no tenant {} in the directory", self.tenant);
    }

    /// SE2564: reference tables are made once the DC's cluster version
    /// reaches this build.
    async fn finalize(&self) {
        let v = env!("CARGO_PKG_VERSION");
        let t0 = Instant::now();
        loop {
            match sprig_catalog::cluster_version::finalize(
                self.dc.as_ref(),
                v,
                "reference_reads_live",
            )
            .await
            {
                Ok(_) => return,
                Err(e) => {
                    assert!(t0.elapsed() < Duration::from_secs(60), "finalize {v}: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    fn opts(&self, n: u64, db: Option<&str>) -> OptsBuilder {
        let (host, port) = self.gw[&n].0.rsplit_once(':').unwrap();
        OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(&self.user))
            .pass(Some(&self.password))
            .db_name(db)
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
            .prefer_socket(false)
    }

    async fn conn(&self, n: u64) -> Conn {
        let opts = self.opts(n, Some(DB));
        for attempt in 0..240 {
            match Conn::new(opts.clone()).await {
                Ok(c) => return c,
                Err(e) if attempt < 239 => {
                    if attempt % 20 == 0 {
                        println!("rr: connect gw{n}: {e}");
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => panic!("connect gw{n}: {e}"),
            }
        }
        unreachable!()
    }

    fn http(&self, n: u64) -> &str {
        &self.gw[&n].1
    }

    /// Gateway `n`'s report of `unit`: `None` when it holds no copy.
    async fn unit_on(&self, n: u64, unit: u64) -> Option<Value> {
        let v = http_get(self.http(n), "/admin/v1/engine/units").await;
        v["units"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|u| u["unit"].as_u64() == Some(unit))
            .cloned()
    }

    /// The gateway leading `unit`, by the gateways' own reports.
    async fn leader_of(&self, unit: u64) -> Option<u64> {
        for n in 1..=3u64 {
            if self
                .unit_on(n, unit)
                .await
                .is_some_and(|u| u["leading"].as_bool() == Some(true))
            {
                return Some(n);
            }
        }
        None
    }

    /// The sum of `metric`'s samples whose line contains `label` over the
    /// gateways in `ns`.
    async fn metric(&self, ns: &[u64], metric: &str, label: &str) -> f64 {
        let mut s = 0.0;
        for n in ns {
            let addr = format!("127.0.0.1:{}", self.base + 90 + n);
            let text = http_text(&addr, "GET", "/metrics", None).await;
            s += text
                .lines()
                .filter(|l| {
                    l.starts_with(metric)
                        && l[metric.len()..].starts_with([' ', '{'])
                        && l.contains(label)
                })
                .filter_map(|l| l.rsplit_once(' ').and_then(|(_, v)| v.parse::<f64>().ok()))
                .sum::<f64>();
        }
        s
    }

    /// `sprig_reference_reads_total` on gateway `n`, by `served`.
    async fn served(&self, n: u64) -> BTreeMap<String, f64> {
        let mut out = BTreeMap::new();
        for s in ["copy", "primary", "not_ready", "stale", "behind", "refused"] {
            out.insert(
                s.to_owned(),
                self.metric(&[n], REF_READS, &format!("served=\"{s}\""))
                    .await,
            );
        }
        out
    }

    /// Waits (at most 60 s) until `metric` over the gateways in `ns`
    /// holds still for 2 s; returns what it counted meanwhile and the time
    /// waited.
    async fn quiet(&self, ns: &[u64], metric: &str, label: &str) -> (f64, u128) {
        let t0 = Instant::now();
        let first = self.metric(ns, metric, label).await;
        let mut prev = first;
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let now = self.metric(ns, metric, label).await;
            if (now - prev).abs() < 0.5 || t0.elapsed() > Duration::from_secs(60) {
                return (now - first, t0.elapsed().as_millis());
            }
            prev = now;
        }
    }
}

async fn http_text(addr: &str, method: &str, path: &str, body: Option<&Value>) -> String {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return String::new();
    };
    let b = body.map(Value::to_string).unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    String::from_utf8_lossy(&out).into_owned()
}

async fn http_get(addr: &str, path: &str) -> Value {
    let t = http_text(addr, "GET", path, None).await;
    let b = t.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    serde_json::from_str(b).unwrap_or(Value::Null)
}

fn code(e: &mysql_async::Error) -> Option<u16> {
    match e {
        mysql_async::Error::Server(s) => Some(s.code),
        _ => None,
    }
}

/// `tools/live/stack.sh args...`; whether it succeeded.
fn stack(args: &[&str]) -> bool {
    std::process::Command::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tools/live/stack.sh"
    ))
    .args(args)
    .status()
    .is_ok_and(|s| s.success())
}

/// `sprigctl settings set <key> <value> --scope <scope>`.
fn set_setting(key: &str, value: &str, scope: &str) {
    let ctl = var("SPRIG_LIVE_SPRIGCTL");
    let mut words = ctl.split_whitespace();
    let out = std::process::Command::new(words.next().unwrap())
        .args(words)
        .args(["settings", "set", key, value, "--scope", scope])
        .args(["--reason", "reference_reads_live", "--yes"])
        .output()
        .expect("sprigctl runs");
    assert!(
        out.status.success(),
        "settings set {key} {value} at {scope}: {out:?}"
    );
}

/// Runs `q` until it succeeds, retrying the retryable refusals of a
/// cluster settling (39110, 39502, 39424, 1213, 1205) and lost sessions.
async fn run(c: &mut Conn, opts: &OptsBuilder, q: &str) {
    for attempt in 0..600 {
        match c.query_drop(q).await {
            Ok(()) => return,
            Err(e)
                if attempt < 599
                    && matches!(code(&e), Some(39110 | 39502 | 39424 | 1213 | 1205) | None) =>
            {
                if attempt % 20 == 0 {
                    println!("rr: retrying ({e}): {}", &q[..q.len().min(80)]);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                if code(&e).is_none()
                    && let Ok(n) = Conn::new(opts.clone()).await
                {
                    *c = n;
                }
            }
            Err(e) => panic!("{}: {e}", &q[..q.len().min(200)]),
        }
    }
}

/// The rows of `q` as text, retrying as [`run`] does.
async fn rows(c: &mut Conn, q: &str) -> Vec<Vec<String>> {
    for attempt in 0..600 {
        match c.query::<Row, _>(q).await {
            Ok(rs) => {
                return rs
                    .into_iter()
                    .map(|r| r.unwrap().into_iter().map(|v| text(&v)).collect())
                    .collect();
            }
            Err(e)
                if attempt < 599
                    && matches!(code(&e), Some(39110 | 39502 | 39424 | 1213 | 1205)) =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("{q}: {e}"),
        }
    }
    unreachable!()
}

fn text(v: &SqlValue) -> String {
    match v {
        SqlValue::NULL => "NULL".into(),
        SqlValue::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        other => other.as_sql(true),
    }
}

/// An ordered checksum of `rows` (FNV-1a over each value, rows in order),
/// with the row count.
fn checksum(rows: &[Vec<String>]) -> (usize, u64) {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for r in rows {
        for v in r {
            for b in v.bytes().chain([0x1f]) {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
        }
        h ^= 0x1e;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    (rows.len(), h)
}

fn pct(v: &mut [Duration], p: f64) -> Duration {
    if v.is_empty() {
        return Duration::ZERO;
    }
    v.sort_unstable();
    let i = ((v.len() as f64 - 1.0) * p).round() as usize;
    v[i.min(v.len() - 1)]
}

/// The setup every test shares, made once in `rr_db` (made again when a
/// table is missing): `big` split four ways and `big_u` unsplit, the same
/// `rows` rows of `(id, id % 100, 60 bytes)`; `refs`, a reference table of
/// `REF_ROWS` rows `(k, 'n<k>', k % 7)`. Then waits until every gateway
/// holds a copy of the reference unit that reads all its rows, and the
/// shards' leaders spread. Returns the tenant and its reference unit.
async fn setup(env: &Env) -> (u64, u64) {
    env.finalize().await;
    let tenant = env.tenant_id().await;
    let r = reference_unit(tenant).unwrap().0;
    let rows_n = num("SPRIG_RR_ROWS", 20_000);
    let opts = env.opts(1, None);
    let mut c = Conn::new(opts.clone()).await.unwrap();
    run(
        &mut c,
        &opts,
        &format!("CREATE DATABASE IF NOT EXISTS {DB}"),
    )
    .await;
    run(&mut c, &opts, &format!("USE {DB}")).await;
    let have: Vec<Vec<String>> = rows(
        &mut c,
        &format!(
            "SELECT table_name, table_rows FROM information_schema.tables WHERE table_schema = '{DB}'"
        ),
    )
    .await;
    let names: BTreeSet<String> = have.iter().map(|r| r[0].to_lowercase()).collect();
    if !["big", "big_u", "refs"].iter().all(|t| names.contains(*t)) {
        for t in ["big", "big_u", "refs"] {
            run(&mut c, &opts, &format!("DROP TABLE IF EXISTS {t}")).await;
        }
        let cols = "id BIGINT NOT NULL PRIMARY KEY, k INT NOT NULL, pad VARCHAR(100) NOT NULL";
        run(
            &mut c,
            &opts,
            &format!("CREATE TABLE big ({cols}) SHARDS = 4"),
        )
        .await;
        run(&mut c, &opts, &format!("CREATE TABLE big_u ({cols})")).await;
        run(
            &mut c,
            &opts,
            "CREATE TABLE refs (k INT NOT NULL PRIMARY KEY, name VARCHAR(40) NOT NULL, \
             grp INT NOT NULL) REFERENCE",
        )
        .await;
        let mut id = 0;
        while id < rows_n {
            let mut vals = String::new();
            for n in 0..1000 {
                if id >= rows_n {
                    break;
                }
                if n > 0 {
                    vals.push(',');
                }
                vals.push_str(&format!("({id},{},'{}')", id % 100, "p".repeat(60)));
                id += 1;
            }
            run(&mut c, &opts, &format!("INSERT INTO big VALUES {vals}")).await;
            run(&mut c, &opts, &format!("INSERT INTO big_u VALUES {vals}")).await;
        }
        let vals: Vec<String> = (0..REF_ROWS)
            .map(|k| format!("({k},'n{k}',{})", k % 7))
            .collect();
        run(
            &mut c,
            &opts,
            &format!("INSERT INTO refs VALUES {}", vals.join(",")),
        )
        .await;
    }
    // Every gateway holds a copy of the reference unit, and reads the
    // table whole.
    let t0 = Instant::now();
    loop {
        let mut ok = true;
        for n in 1..=3u64 {
            let here = env.unit_on(n, r).await;
            if here.is_none() {
                ok = false;
                continue;
            }
            let mut g = env.conn(n).await;
            let got = rows(&mut g, "SELECT COUNT(*) FROM refs").await;
            ok &= got == vec![vec![REF_ROWS.to_string()]];
        }
        if ok {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "the reference unit {r} isn't on every gateway"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    spread_shards(env, tenant).await;
    println!(
        "rr: setup: tenant {tenant}, reference unit {r} led on gw{:?}",
        env.leader_of(r).await
    );
    (tenant, r)
}

/// Waits until the tenant's four shard units are led on at least two
/// gateways (spread), the same for two seconds.
async fn spread_shards(env: &Env, tenant: u64) {
    let units: Vec<u64> = (2..=16u32)
        .filter_map(|s| sprig_engine::shards::shard_unit(tenant, s).map(|u| u.0))
        .collect();
    let t0 = Instant::now();
    loop {
        let mut led = BTreeMap::new();
        for u in &units {
            if let Some(l) = env.leader_of(*u).await {
                led.insert(*u, l);
            }
        }
        let nodes: BTreeSet<u64> = led.values().copied().collect();
        if led.len() >= 4 && nodes.len() >= 2 {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(180),
            "shard leaders didn't spread: {led:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Q1's five joins: each over `big` (split) and `big_u` (unsplit).
fn joins(t: &str) -> [String; 5] {
    [
        format!(
            "SELECT b.id, r.name FROM {t} b JOIN refs r ON r.k = b.k WHERE b.id < 3000 ORDER BY b.id"
        ),
        format!(
            "SELECT b.id, r.k, r.grp FROM {t} b JOIN refs r ON r.k = b.k \
             WHERE r.k BETWEEN 10 AND 30 AND b.id >= 1000 ORDER BY b.id"
        ),
        format!(
            "SELECT r.grp, COUNT(*), SUM(b.id), MAX(b.id) FROM {t} b JOIN refs r ON r.k = b.k \
             GROUP BY r.grp ORDER BY r.grp"
        ),
        format!(
            "SELECT r.k, COUNT(b.id) FROM refs r LEFT JOIN {t} b ON b.k = r.k AND b.id < 5000 \
             GROUP BY r.k ORDER BY r.k"
        ),
        format!(
            "SELECT id, k FROM {t} WHERE k IN (SELECT k FROM refs WHERE grp = 3) \
             AND id % 7 = 1 ORDER BY id"
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders, reference tables (see the module doc)"]
async fn rr_1_joins_with_a_reference_table_match_unsplit() {
    let env = env().await;
    setup(&env).await;
    let mut want: Vec<(usize, u64)> = Vec::new();
    for n in 1..=3u64 {
        let mut c = env.conn(n).await;
        for (i, (split, unsplit)) in joins("big").iter().zip(joins("big_u")).enumerate() {
            let got = checksum(&rows(&mut c, split).await);
            let base = checksum(&rows(&mut c, &unsplit).await);
            println!("rr1: gw{n} join {i}: split {got:?}, unsplit {base:?}");
            assert_eq!(got, base, "gw{n} join {i}: {split}");
            assert!(got.0 > 0, "gw{n} join {i} returned no rows: {split}");
            if n == 1 {
                want.push(got);
            } else {
                assert_eq!(got, want[i], "gw{n} join {i} against gw1's");
            }
        }
    }
}

/// Q2's statements: reference-only reads (a scan, an aggregate, points).
const REF_ONLY: &[&str] = &[
    "SELECT COUNT(*), SUM(k), MAX(name) FROM refs",
    "SELECT name FROM refs WHERE k = 17",
    "SELECT k, name FROM refs WHERE grp = 2 ORDER BY k LIMIT 50",
    "SELECT name FROM refs WHERE k IN (3, 300, 999)",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders, reference tables (see the module doc)"]
async fn rr_2_reference_reads_move_no_rows_over_unit_peer() {
    let env = env().await;
    let (tenant, r) = setup(&env).await;
    let leader = env.leader_of(r).await.expect("the reference unit's leader");
    let others: Vec<u64> = (1..=3u64).filter(|n| *n != leader).collect();
    // The tenant's own unit, which every query on a gateway that doesn't
    // lead it reads over UnitPeer (its stream list): led elsewhere, so the
    // reference unit's leader counts only reads of the units it leads.
    let own = sprig_engine::Engine::unit_of_tenant(tenant).0;
    let own_leader = env.leader_of(own).await.expect("the tenant unit's leader");
    assert_ne!(
        own_leader, leader,
        "the tenant's unit {own} and its reference unit {r} are both led on gw{leader}: \
         the leader's UnitPeer rows would mix in the tenant unit's reads"
    );
    let ref_node = [leader];
    let tscope = format!("tenant:{}", env.tenant);
    set_setting("sharding.reference_reads", "local", &tscope);
    // Each gateway's copy has served once before measuring (its settings
    // loaded, its copy measured).
    let warm = |n: u64| {
        let env = &env;
        async move {
            let t0 = Instant::now();
            loop {
                let before = env.served(n).await["copy"];
                let mut c = env.conn(n).await;
                rows(&mut c, REF_ONLY[1]).await;
                if env.served(n).await["copy"] > before {
                    return;
                }
                assert!(
                    t0.elapsed() < Duration::from_secs(60),
                    "gw{n} never read the reference table on its copy: {:?}",
                    env.served(n).await
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    };
    for n in &others {
        warm(*n).await;
    }
    let rows_label = "outcome=\"rows\"";
    let all = [1, 2, 3];
    for n in &others {
        let (bg, waited) = env.quiet(&ref_node, PEER_READS, rows_label).await;
        let before = env.metric(&ref_node, PEER_READS, rows_label).await;
        let before_all = env.metric(&all, PEER_READS, rows_label).await;
        let served = env.served(*n).await;
        let mut c = env.conn(*n).await;
        for q in REF_ONLY {
            rows(&mut c, q).await;
        }
        let moved = env.metric(&ref_node, PEER_READS, rows_label).await - before;
        let moved_all = env.metric(&all, PEER_READS, rows_label).await - before_all;
        let after = env.served(*n).await;
        let copy = after["copy"] - served["copy"];
        println!(
            "rr2: gw{n} (reference unit led on gw{leader}, tenant unit on gw{own_leader}): UnitPeer rows on gw{leader} {moved} (3 nodes {moved_all}) for {} statements, served on the copy {copy}, before: quiet {waited} ms ({bg} meanwhile); served {after:?}",
            REF_ONLY.len()
        );
        assert!(
            moved.abs() < 0.5,
            "gw{n}: {moved} reads of the reference unit over UnitPeer"
        );
        assert!(
            copy >= REF_ONLY.len() as f64,
            "gw{n}: the copy served {copy} of {}",
            REF_ONLY.len()
        );
    }
    // The control: `primary` sends every read to the leader.
    set_setting("sharding.reference_reads", "primary", &tscope);
    for n in &others {
        let t0 = Instant::now();
        loop {
            let before = env.served(*n).await["primary"];
            let mut c = env.conn(*n).await;
            rows(&mut c, REF_ONLY[1]).await;
            if env.served(*n).await["primary"] > before {
                break;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(60),
                "gw{n} never took reference_reads = primary"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        env.quiet(&ref_node, PEER_READS, rows_label).await;
        let before = env.metric(&ref_node, PEER_READS, rows_label).await;
        let before_all = env.metric(&all, PEER_READS, rows_label).await;
        let mut c = env.conn(*n).await;
        for q in REF_ONLY {
            rows(&mut c, q).await;
        }
        let moved = env.metric(&ref_node, PEER_READS, rows_label).await - before;
        let moved_all = env.metric(&all, PEER_READS, rows_label).await - before_all;
        println!(
            "rr2: control gw{n}: UnitPeer rows on gw{leader} {moved} (3 nodes {moved_all}) for {} statements",
            REF_ONLY.len()
        );
        assert!(
            moved >= REF_ONLY.len() as f64,
            "gw{n}: with reads on the primary only {moved} reads over UnitPeer"
        );
    }
    set_setting("sharding.reference_reads", "local", &tscope);
}

/// The quantile `q` of `sprig_reference_copy_wait_seconds` on gateway `n`.
async fn wait_quantile(env: &Env, n: u64, q: &str) -> f64 {
    env.metric(&[n], REF_WAIT, &format!("quantile=\"{q}\""))
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders, reference tables (see the module doc)"]
async fn rr_3_a_write_is_seen_by_the_next_read_on_every_gateway() {
    let env = env().await;
    let (_, r) = setup(&env).await;
    let rounds = num("SPRIG_RR_ROUNDS", 200);
    let mut conns = BTreeMap::new();
    for n in 1..=3u64 {
        conns.insert(n, env.conn(n).await);
    }
    let before: BTreeMap<u64, BTreeMap<String, f64>> = {
        let mut m = BTreeMap::new();
        for n in 1..=3u64 {
            m.insert(n, env.served(n).await);
        }
        m
    };
    let mut lat: Vec<Duration> = Vec::new();
    let mut stale = 0u64;
    let mut max_wait = [0.0f64; 4];
    for i in 0..rounds {
        let w = i % 3 + 1;
        let k = (i * 37) % REF_ROWS;
        let v = format!("v{i}");
        let q = format!("UPDATE refs SET name = '{v}' WHERE k = {k}");
        let opts = env.opts(w, Some(DB));
        run(conns.get_mut(&w).unwrap(), &opts, &q).await;
        for n in 1..=3u64 {
            let t0 = Instant::now();
            let got = rows(
                conns.get_mut(&n).unwrap(),
                &format!("SELECT name FROM refs WHERE k = {k}"),
            )
            .await;
            lat.push(t0.elapsed());
            if got != vec![vec![v.clone()]] {
                stale += 1;
                println!("rr3: round {i}: gw{n} read {got:?} after gw{w} wrote {v}");
            }
        }
        // The copies' longest wait, per gateway, as the rounds go.
        if i % 20 == 19 {
            for n in 1..=3u64 {
                max_wait[n as usize] = max_wait[n as usize].max(wait_quantile(&env, n, "1").await);
            }
        }
    }
    let mut copy = 0.0;
    let mut fallbacks = BTreeMap::new();
    for n in 1..=3u64 {
        max_wait[n as usize] = max_wait[n as usize].max(wait_quantile(&env, n, "1").await);
        let after = env.served(n).await;
        copy += after["copy"] - before[&n]["copy"];
        for (k, v) in &after {
            if k != "copy" {
                *fallbacks.entry(k.clone()).or_insert(0.0) += v - before[&n][k];
            }
        }
        println!(
            "rr3: gw{n}: copy waits p50 {:.4} s p99 {:.4} s max {:.4} s",
            wait_quantile(&env, n, "0.5").await,
            wait_quantile(&env, n, "0.99").await,
            max_wait[n as usize]
        );
    }
    let p50 = pct(&mut lat, 0.5);
    let p99 = pct(&mut lat, 0.99);
    println!(
        "rr3: {rounds} rounds, {} reads, {stale} stale; read latency p50 {p50:?} p99 {p99:?}; served on copies {copy}, elsewhere {fallbacks:?} (reference unit {r} led on gw{:?})",
        lat.len(),
        env.leader_of(r).await
    );
    assert_eq!(stale, 0, "reads that missed the write before them");
    assert!(copy > 0.0, "no read was served on a copy");
    for (n, w) in max_wait.iter().enumerate().skip(1) {
        assert!(
            *w <= MAX_LAG.as_secs_f64(),
            "gw{n}: a copy waited {w} s, beyond sharding.reference_max_lag_ms"
        );
    }
}

/// The hold-apply file of gateway `n` (`tools/live/stack.sh` makes it on a
/// test cluster).
fn hold_file(n: u64) -> std::path::PathBuf {
    let p = std::path::PathBuf::from(var("SPRIG_LIVE_STATE")).join(format!("hold-apply-{n}"));
    assert!(
        p.exists(),
        "{} is missing: the stack needs SPRIGDB_ENGINE_INSECURE_CLUSTER=true",
        p.display()
    );
    p
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders, reference tables (see the module doc)"]
async fn rr_4_a_held_copy_reads_the_primary_and_never_stale() {
    let env = env().await;
    let (_, r) = setup(&env).await;
    let leader = env.leader_of(r).await.expect("the reference unit's leader");
    let x = (1..=3u64).find(|n| *n != leader).unwrap();
    let file = hold_file(x);
    let opts = env.opts(x, Some(DB));
    let mut c = env.conn(x).await;
    let before = env.served(x).await;
    let applied = |u: &Option<Value>| u.as_ref().and_then(|u| u["applied"].as_u64());
    std::fs::write(&file, format!("{r}\n")).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let held_at = applied(&env.unit_on(x, r).await);
    let mut stale = 0u32;
    let mut lat = Vec::new();
    for i in 0..50u64 {
        let v = format!("h{i}");
        run(
            &mut c,
            &opts,
            &format!("UPDATE refs SET name = '{v}' WHERE k = 5"),
        )
        .await;
        let t0 = Instant::now();
        let got = rows(&mut c, "SELECT name FROM refs WHERE k = 5").await;
        lat.push(t0.elapsed());
        if got != vec![vec![v.clone()]] {
            stale += 1;
            println!("rr4: round {i}: gw{x} read {got:?} after writing {v}");
        }
    }
    let still = applied(&env.unit_on(x, r).await);
    let mid = env.served(x).await;
    let fell: f64 = ["not_ready", "stale", "behind"]
        .iter()
        .map(|k| mid[*k] - before[*k])
        .sum();
    let leader_after = env.leader_of(r).await;
    std::fs::write(&file, "").unwrap();
    println!(
        "rr4: gw{x} held unit {r} (leader gw{leader}, after gw{leader_after:?}): applied {held_at:?} -> {still:?}; 50 rounds, {stale} stale, fallbacks {fell}, served {mid:?}; read p50 {:?} p99 {:?}",
        pct(&mut lat.clone(), 0.5),
        pct(&mut lat, 0.99)
    );
    assert_eq!(
        held_at, still,
        "the hook didn't hold gw{x}'s apply of unit {r}"
    );
    assert_eq!(
        leader_after,
        Some(leader),
        "the reference unit's leader moved"
    );
    assert_eq!(stale, 0, "stale answers from a copy cut off from its apply");
    assert!(fell >= 1.0, "no read of gw{x} fell back to the primary");
    // Cleared: the copy catches up and serves again.
    let t0 = Instant::now();
    loop {
        let b = env.served(x).await["copy"];
        let got = rows(&mut c, "SELECT name FROM refs WHERE k = 5").await;
        assert_eq!(got, vec![vec!["h49".to_owned()]]);
        if env.served(x).await["copy"] > b {
            println!("rr4: gw{x}'s copy serves again after {:?}", t0.elapsed());
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "gw{x}'s copy never served again: {:?}",
            env.served(x).await
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders, reference tables; kills a gateway"]
async fn rr_4b_a_restarted_copy_never_answers_stale() {
    let env = env().await;
    let (_, r) = setup(&env).await;
    let leader = env.leader_of(r).await.expect("the reference unit's leader");
    let x = (1..=3u64).rev().find(|n| *n != leader).unwrap();
    let w = (1..=3u64).find(|n| *n != x).unwrap();
    let wopts = env.opts(w, Some(DB));
    let mut wc = env.conn(w).await;
    assert!(stack(&["kill", &format!("gw{x}")]), "kill gw{x}");
    for i in 0..20u64 {
        run(
            &mut wc,
            &wopts,
            &format!("UPDATE refs SET name = 'k{i}' WHERE k = 6"),
        )
        .await;
    }
    assert!(stack(&["start", &format!("gw{x}")]), "start gw{x}");
    let mut c = env.conn(x).await;
    let mut stale = 0u32;
    let mut errors = Vec::new();
    let mut want = "k19".to_owned();
    for i in 0..100u64 {
        if i % 10 == 9 {
            want = format!("k{}", 20 + i);
            run(
                &mut wc,
                &wopts,
                &format!("UPDATE refs SET name = '{want}' WHERE k = 6"),
            )
            .await;
        }
        match c.query::<Row, _>("SELECT name FROM refs WHERE k = 6").await {
            Ok(rs) => {
                let got: Vec<String> = rs
                    .into_iter()
                    .map(|r| text(&r.unwrap().into_iter().next().unwrap()))
                    .collect();
                if got != vec![want.clone()] {
                    stale += 1;
                    println!("rr4b: read {i} on gw{x}: {got:?}, want {want}");
                }
            }
            Err(e) => {
                errors.push(format!("{i}: {e}"));
                if code(&e).is_none() {
                    c = env.conn(x).await;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!(
        "rr4b: gw{x} restarted (reference unit {r} led on gw{leader}): 100 reads, {stale} stale, {} errors {errors:?}; served {:?}",
        errors.len(),
        env.served(x).await
    );
    assert_eq!(stale, 0, "a restarted copy answered stale");
    assert!(errors.is_empty(), "reads failed: {errors:?}");
}

/// A reader session (`<db>@replica`) on gateway `n`.
async fn reader_conn(env: &Env, n: u64) -> Conn {
    let opts = env.opts(n, Some(&format!("{DB}@replica")));
    for attempt in 0..240 {
        match Conn::new(opts.clone()).await {
            Ok(c) => return c,
            Err(e) if attempt < 239 => {
                if attempt % 20 == 0 {
                    println!("rr: reader connect gw{n}: {e}");
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("reader connect gw{n}: {e}"),
        }
    }
    unreachable!()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders, reference tables (see the module doc)"]
async fn rr_5_a_reader_on_the_reference_units_leader_sees_new_rows() {
    let env = env().await;
    let (tenant, r) = setup(&env).await;
    let n = env.leader_of(r).await.expect("the reference unit's leader");
    let home = env
        .leader_of(tenant)
        .await
        .expect("the tenant unit's leader");
    assert_ne!(
        n, home,
        "the test needs the reference unit led on a gateway that doesn't lead the tenant's unit \
         (spread shard leaders); both are on gw{n}"
    );
    let k = 11;
    let wopts = env.opts(1, Some(DB));
    let mut wc = env.conn(1).await;
    let mut rc = reader_conn(&env, n).await;
    let exact = format!("/*+ READ_FROM(follower) */ SELECT name FROM refs WHERE k = {k}");
    let bounded = format!("SELECT name FROM refs WHERE k = {k}");
    let bound = Duration::from_secs(6);
    let mut stale_exact = Vec::new();
    let mut late_bounded = Vec::new();
    let mut want = String::new();
    for i in 0..5u32 {
        // The tenant's unit quiet first (no statement of this test writes
        // it), so the copy's view stays where it is.
        tokio::time::sleep(Duration::from_secs(2)).await;
        want = format!("r5_{i}");
        run(
            &mut wc,
            &wopts,
            &format!("UPDATE refs SET name = '{want}' WHERE k = {k}"),
        )
        .await;
        let got = rows(&mut rc, &exact).await;
        if got != vec![vec![want.clone()]] {
            stale_exact.push(format!("round {i}: {got:?}, want {want}"));
        }
        let t0 = Instant::now();
        loop {
            let got = rows(&mut rc, &bounded).await;
            if got == vec![vec![want.clone()]] {
                break;
            }
            if t0.elapsed() > bound {
                late_bounded.push(format!(
                    "round {i}: {got:?} after {:?}, want {want}",
                    t0.elapsed()
                ));
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        println!(
            "rr5: round {i}: bounded read saw it after {:?}",
            t0.elapsed()
        );
    }
    println!("rr5: 30 s with no writes");
    tokio::time::sleep(Duration::from_secs(30)).await;
    let mut rc = reader_conn(&env, n).await;
    let idle = rows(&mut rc, &bounded).await;
    let join = rows(
        &mut rc,
        &format!("SELECT r.name FROM big b JOIN refs r ON r.k = b.k WHERE b.id = {k}"),
    )
    .await;
    let mut pc = env.conn(n).await;
    let plain = rows(
        &mut pc,
        &format!("SELECT r.name FROM big b JOIN refs r ON r.k = b.k WHERE b.id = {k}"),
    )
    .await;
    println!(
        "rr5: reference unit {r} led on gw{n}, tenant on gw{home}: exact stale {stale_exact:?}; \
         bounded late {late_bounded:?}; after 30 s idle: bounded {idle:?}, join {join:?} (plain {plain:?})"
    );
    assert!(
        stale_exact.is_empty(),
        "exact reads that missed the write before them: {stale_exact:?}"
    );
    assert!(
        late_bounded.is_empty(),
        "bounded reads beyond their bound: {late_bounded:?}"
    );
    assert_eq!(
        idle,
        vec![vec![want.clone()]],
        "a bounded read after 30 s idle"
    );
    assert_eq!(
        join,
        vec![vec![want.clone()]],
        "a reader's join after 30 s idle"
    );
    assert_eq!(plain, vec![vec![want]], "the plain session's join");
}
