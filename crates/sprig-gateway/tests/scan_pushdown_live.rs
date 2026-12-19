//! Filter push-down on `UnitPeer.Scan` (N2 M13 step 5, slice 5a; SE2240)
//! on three replicated gateways with spread shard leaders.
//!
//! - `pd_1_filters_answer_as_on_one_unit` (P1): generated `WHERE` filters
//!   (NULLs and three-valued logic, collations with case, accent and PAD
//!   SPACE, DECIMAL, temporal and JSON comparisons, LIKE with escapes, IN
//!   lists, strings read as numbers) over a table split four ways
//!   (`SHARDS = 4`), through every gateway on both ports, against the same
//!   statements on an unsplit copy read through the tenant's home (whose
//!   unit is led there: no remote read, no push-down). 0 mismatches; how
//!   many statements sent their filter is reported per kind.
//! - `pd_2_locking_reads_lock_the_same_rows_and_gaps` (the lead's
//!   condition 1): `FOR UPDATE` (REPEATABLE READ and READ COMMITTED),
//!   `FOR SHARE`, a SERIALIZABLE plain `SELECT`, `UPDATE` and `DELETE` with
//!   a filter on the split table, then another gateway's probes of rows
//!   (`FOR UPDATE NOWAIT`) and gaps (an `INSERT` with a 1 s lock wait):
//!   the same matrix with `replication.scan_pushdown` on and off, and no
//!   filter sent by the locking statements.
//! - `pd_3_a_one_percent_filter_moves_one_percent` (P2): `SELECT id ...
//!   WHERE k = 7` over 100,000 rows (1%) from each gateway: rows answered
//!   over `UnitPeer` against rows its leaders read, with push-down on (at
//!   most 2%) and off (100%).
//! - `pd_4_a_split_scan_reads_each_row_about_once` (SE2242): each gateway
//!   reads the whole 100,000-row table in `LIMIT 1000` pages by primary
//!   key, with no filter: the rows its shards' leaders elsewhere read, at
//!   most 1.3 times the rows of those shards.
//! - `pd_5_planner_reads_read_each_row_about_once` (SE2385): each gateway
//!   reads the whole table through the planner (an aggregate, `SUM(k)` and
//!   `MAX(id)`, and `LIKE`, which the planner filters): answers exact, and
//!   the rows its shards' leaders elsewhere read at most 1.3 times the rows
//!   of those shards for each statement.
//! - `pd_6_a_statistics_pass_reads_each_row_about_once` (SE2455): `ANALYZE
//!   TABLE` from each gateway, whose pass over the table reads the shards
//!   led elsewhere on their leaders: at most 1.3 times the rows of those
//!   shards.
//!
//! - `pd_7_explain_shows_shards_nodes_and_push_down` (SE2465): from each
//!   gateway, `EXPLAIN` of the split table names its shards as partitions
//!   (3306's `partitions` column: all four for a scan, one for a key, also
//!   prepared; `NULL` for an unsplit table), and both ports' JSON names them
//!   too, with `remote`: the shards led on other gateways by node, and
//!   `pushed_down` (`condition` for the single-table path's filter while
//!   push-down is on, `limit` for a `LIMIT`, nothing for the planner's
//!   aggregate). With `SET @sprig_explain_remote = ON`, 3306's
//!   `EXPLAIN FORMAT=TREE` and `EXPLAIN ANALYZE` carry one `-> Remote read
//!   on node <n>: <shards> (pushed: condition)` line per node of that
//!   `remote` (SE2513 (c)); off, and in a fresh session, the tree is the
//!   same text with no such line; on 3307 the flag changes nothing. A
//!   reference table (SE2466, SE2569) is listed with no partitions and no
//!   `remote`, on both ports, alone and joined to the split table (whose
//!   step still names its shards).
//!
//! ```sh
//! SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIGDB_ENGINE_SHARD_LEADERS=spread \
//!   SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test scan_pushdown_live -- --ignored --nocapture --test-threads 1
//! ```
//!
//! `SPRIG_PD_FILTERS` (default 240) filters, `SPRIG_PD_ROWS` (default
//! 3,000) rows, `SPRIG_PD_SEED` (default 1), `SPRIG_PD_BIG` (default
//! 100,000) rows for P2 and `pd_4` to `pd_6`, `SPRIG_PD_PAGE` (default
//! 1,000) rows per page for `pd_4`. Gateway n's metrics are read at
//! `127.0.0.1:<SPRIG_LIVE_PORT + 90 + n>/metrics`. Each test works in a
//! database of its own, dropped at its start.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::similar_names,
    clippy::format_push_string,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: needs SPRIG_LIVE_ETCD, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, \
     SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MYSQL/_HTTP (and _MARIADB); tools/live/README.md";

const SENT: &str = "sprig_snapshot_scan_filters_sent_total";
const SCANNED: &str = "sprig_unit_peer_scan_rows_scanned_total";
const RETURNED: &str = "sprig_unit_peer_scan_rows_returned_total";
const APPLIED: &str = "sprig_unit_peer_scan_filters_total";
const RESTARTS: &str = "sprig_snapshot_uncertainty_restarts_total";
const PEER_READS: &str = "sprig_unit_peer_reads_total";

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
    gw: BTreeMap<u64, (String, String)>,
    maria: BTreeMap<u64, String>,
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
    let mut gw = BTreeMap::new();
    let mut maria = BTreeMap::new();
    for n in 1..=3u64 {
        if let Ok(a) = std::env::var(format!("SPRIG_LIVE_GW{n}_MARIADB")) {
            maria.insert(n, a);
        }
        gw.insert(
            n,
            (
                var(&format!("SPRIG_LIVE_GW{n}_MYSQL")),
                var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
            ),
        );
    }
    Env {
        global,
        dc,
        tenant: var("SPRIG_LIVE_TENANT"),
        user: var("SPRIG_LIVE_USER"),
        password: var("SPRIG_LIVE_PASSWORD"),
        gw,
        maria,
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

    async fn home(&self, tenant: u64) -> u64 {
        sprig_catalog::units::read(self.dc.as_ref(), tenant)
            .await
            .unwrap()
            .expect("the tenant's unit descriptor")
            .home
    }

    /// Gateway `n`'s MySQL listener, or with `maria` its MariaDB one.
    fn opts(&self, n: u64, db: Option<&str>, maria: bool) -> OptsBuilder {
        let addr = if maria {
            self.maria
                .get(&n)
                .unwrap_or_else(|| panic!("SPRIG_LIVE_GW{n}_MARIADB is not set"))
        } else {
            &self.gw[&n].0
        };
        let (host, port) = addr.rsplit_once(':').unwrap();
        OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(&self.user))
            .pass(Some(&self.password))
            .db_name(db)
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
    }

    async fn conn(&self, n: u64, db: &str, maria: bool) -> Conn {
        let opts = self.opts(n, Some(db), maria);
        for attempt in 0..60 {
            match Conn::new(opts.clone()).await {
                Ok(c) => return c,
                Err(e) if attempt < 59 => {
                    println!("pd: connect gw{n} maria={maria}: {e}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => panic!("connect gw{n}: {e}"),
            }
        }
        unreachable!()
    }

    /// Who leads each of `units`, by each gateway's own report.
    async fn leaders(&self, units: &BTreeSet<u64>) -> BTreeMap<u64, u64> {
        let mut out = BTreeMap::new();
        for n in 1..=3u64 {
            let v = http_get(&self.gw[&n].1, "/admin/v1/engine/units").await;
            if let Some(a) = v["units"].as_array() {
                for u in a {
                    if let Some(id) = u["unit"].as_u64()
                        && units.contains(&id)
                        && u["leading"].as_bool() == Some(true)
                    {
                        out.insert(id, n);
                    }
                }
            }
        }
        out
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

    /// Waits (at most 60 s) until `metric` over `ns` holds still for 2 s, so
    /// reads left over from the fill don't count against the next measured
    /// statements: the table's statistics are collected again after it grew
    /// by 10%, and that reads the shards on their leaders (SE2386). Returns
    /// the rows counted while waiting and the milliseconds waited.
    async fn quiet(&self, ns: &[u64], metric: &str) -> (f64, u128) {
        let t0 = Instant::now();
        let first = self.metric(ns, metric, "").await;
        let mut prev = first;
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let now = self.metric(ns, metric, "").await;
            if (now - prev).abs() < 0.5 || t0.elapsed() > Duration::from_secs(60) {
                return (now - first, t0.elapsed().as_millis());
            }
            prev = now;
        }
    }

    /// `replication.scan_pushdown` on or off on every gateway, once each
    /// gateway's loop applied it.
    async fn pushdown(&self, on: bool) {
        let body = json!({"scope": "dc", "value": on, "reason": "scan_pushdown_live"});
        let t0 = Instant::now();
        loop {
            let (st, v) = http_send(
                &self.gw[&1].1,
                "PUT",
                "/admin/v1/settings/replication.scan_pushdown",
                Some(&body),
            )
            .await;
            if st == 200 || st == 201 {
                break;
            }
            assert!(t0.elapsed() < Duration::from_secs(30), "setting: {st} {v}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        // The setting's watch, then each gateway's 2 s loop.
        tokio::time::sleep(Duration::from_secs(8)).await;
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

async fn http_send(addr: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let text = http_text(addr, method, path, body).await;
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let b = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(b).unwrap_or(Value::Null))
}

fn code(e: &mysql_async::Error) -> Option<u16> {
    match e {
        mysql_async::Error::Server(s) => Some(s.code),
        _ => None,
    }
}

/// Runs `q` until it succeeds, retrying the retryable refusals of a
/// cluster settling (39110, 39502, 1213, 1205) and lost sessions.
async fn run_retrying(c: &mut Conn, opts: &OptsBuilder, q: &str) {
    for attempt in 0..300 {
        match c.query_drop(q).await {
            Ok(()) => return,
            Err(e)
                if attempt < 299
                    && matches!(code(&e), Some(39110 | 39502 | 1213 | 1205) | None) =>
            {
                if attempt % 20 == 0 {
                    println!("pd: retrying ({e}): {}", &q[..q.len().min(80)]);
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

/// `q`'s rows, retrying a read that met a newer version inside the clock
/// uncertainty window (1213) or a unit in a move (39110), as a client does.
async fn query_retrying(c: &mut Conn, q: &str) -> Vec<Row> {
    for attempt in 0..50 {
        match c.query(q).await {
            Ok(rows) => return rows,
            Err(e) if attempt < 49 && matches!(code(&e), Some(39110 | 1213)) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("{q}: {e}"),
        }
    }
    unreachable!()
}

/// The shard units of `tenant` (shards 1 to 16 that some gateway reports).
async fn shard_units(env: &Env, tenant: u64) -> BTreeSet<u64> {
    let all: BTreeSet<u64> = (1..=16u32)
        .filter_map(|s| sprig_engine::shards::shard_unit(tenant, s).map(|u| u.0))
        .collect();
    let mut out = BTreeSet::new();
    for n in 1..=3u64 {
        let v = http_get(&env.gw[&n].1, "/admin/v1/engine/units").await;
        for u in v["units"].as_array().into_iter().flatten() {
            if let Some(id) = u["unit"].as_u64()
                && all.contains(&id)
            {
                out.insert(id);
            }
        }
    }
    out
}

/// Waits until the tenant's shard units (at least `want`) are led on at
/// least two gateways, the same for two seconds; returns the leaders.
async fn spread(env: &Env, tenant: u64, want: usize) -> BTreeMap<u64, u64> {
    let t0 = Instant::now();
    loop {
        let units = shard_units(env, tenant).await;
        if units.len() >= want {
            let l = env.leaders(&units).await;
            let nodes: BTreeSet<u64> = l.values().copied().collect();
            if l.len() == units.len() && nodes.len() >= 2 {
                tokio::time::sleep(Duration::from_secs(2)).await;
                if env.leaders(&units).await == l {
                    return l;
                }
            }
        }
        assert!(
            t0.elapsed() < Duration::from_secs(180),
            "shard leaders didn't spread: {units:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// ----- the data and the generator ---------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[self.below(xs.len() as u64) as usize]
    }
}

const TEXTS: &[&str] = &[
    "abc", "ABC", "Ábc", "abc ", "abd", "", "10", "9", "1e1", "x_y", "x%y", "xay", "b", "Zed",
    "ábd", "abc  ", "a\\\\b",
];
const NUMS: &[&str] = &["10", "9", "010", " 7", "7x", "abc", "-3.5", "1e2", "0", ""];

const COLUMNS: &str = "id BIGINT NOT NULL PRIMARY KEY, a INT NULL, \
     c1 VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL, \
     c2 VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL, \
     c3 VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NULL, \
     d DECIMAL(12,3) NULL, dt DATETIME(3) NULL, dd DATE NULL, tm TIME NULL, j JSON NULL, \
     e ENUM('red','green','blue') NULL, f DOUBLE NULL, s VARCHAR(20) NULL";

fn q(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Row `i` (id 2i: odd ids stay free for gap probes).
fn row_values(i: u64) -> String {
    let null = |k: u64| i.is_multiple_of(k);
    let or_null = |k: u64, v: String| if null(k) { "NULL".to_owned() } else { v };
    let t = |m: u64| q(TEXTS[((i * m) % TEXTS.len() as u64) as usize]);
    format!(
        "({},{},{},{},{},{},{},{},{},{},{},{},{})",
        2 * i,
        or_null(7, ((i * 37 % 50) as i64 - 10).to_string()),
        or_null(11, t(1)),
        or_null(13, t(5)),
        or_null(17, t(3)),
        or_null(
            6,
            format!("{}.{:03}", (i * 7 % 40) as i64 - 20, i * 131 % 1000)
        ),
        or_null(
            9,
            format!(
                "'2026-{:02}-{:02} {:02}:{:02}:{:02}.{:03}'",
                1 + i % 12,
                1 + i % 28,
                i % 24,
                i * 7 % 60,
                i * 11 % 60,
                i * 37 % 1000
            )
        ),
        or_null(
            10,
            format!("'2026-{:02}-{:02}'", 1 + i * 5 % 12, 1 + i * 3 % 28)
        ),
        or_null(
            8,
            format!("'{:02}:{:02}:{:02}'", i % 24, i * 13 % 60, i % 60)
        ),
        or_null(
            5,
            format!(
                "'{{\"k\": {}, \"a\": [{}, {}], \"s\": \"{}\"}}'",
                i % 20,
                i % 3,
                i % 5,
                ["x", "y", "z"][(i % 3) as usize]
            )
        ),
        or_null(
            12,
            format!("'{}'", ["red", "green", "blue"][(i % 3) as usize])
        ),
        or_null(14, format!("{}", i as f64 / 7.0)),
        or_null(15, q(NUMS[(i % NUMS.len() as u64) as usize])),
    )
}

/// The filter kinds the generator covers.
const KINDS: &[&str] = &[
    "null-3vl",
    "collation",
    "decimal",
    "temporal",
    "json",
    "like",
    "in-list",
    "coercion",
];

fn atom(r: &mut Rng, kind: &str) -> String {
    let k = r.below(40) as i64 - 10;
    let t = q(r.pick(TEXTS));
    let col = r.pick(&["c1", "c2", "c3"]);
    match kind {
        "null-3vl" => match r.below(9) {
            0 => "a IS NULL".into(),
            1 => "a IS NOT NULL".into(),
            2 => format!(
                "a <=> {}",
                if r.below(2) == 0 {
                    "NULL".into()
                } else {
                    k.to_string()
                }
            ),
            3 => format!("NOT (a > {k})"),
            4 => format!("a IN ({k}, NULL, {})", k + 3),
            5 => format!("a NOT IN ({k}, NULL)"),
            6 => format!("(a > {k}) XOR (c1 IS NULL)"),
            7 => format!("NOT (a < {k} OR d IS NULL)"),
            _ => format!("a <> {k} OR a IS NULL"),
        },
        "collation" => match r.below(6) {
            0 => format!("{col} = {t}"),
            1 => format!("{col} < {t}"),
            2 => format!("{col} >= {t}"),
            3 => format!("{col} BETWEEN {t} AND {}", q(r.pick(TEXTS))),
            4 => format!("{col} <> {t}"),
            _ => format!("{col} <=> {t}"),
        },
        "decimal" => match r.below(5) {
            0 => format!("d > {k}.5"),
            1 => format!("d = {k}.125"),
            2 => format!("d BETWEEN {k} AND {}.75", k + 6),
            3 => format!("d * 2 < {k}"),
            _ => format!("-d >= {k}.000"),
        },
        "temporal" => {
            let m = 1 + r.below(12);
            let dday = 1 + r.below(28);
            match r.below(6) {
                0 => format!("dt >= '2026-{m:02}-{dday:02} 10:00:00.5'"),
                1 => format!("dt < '2026-{m:02}-{dday:02}'"),
                2 => format!("dd = '2026-{m:02}-{dday:02}'"),
                3 => format!(
                    "dd BETWEEN '2026-{m:02}-01' AND '2026-{:02}-15'",
                    (m % 12) + 1
                ),
                4 => format!("tm > '{:02}:30:00'", r.below(24)),
                _ => format!("dt <> '2026-{m:02}-{dday:02} 00:00:00'"),
            }
        }
        "json" => match r.below(4) {
            0 => format!("JSON_EXTRACT(j, '$.k') > {}", r.below(20)),
            1 => format!("j->'$.k' = {}", r.below(20)),
            2 => format!(
                "JSON_UNQUOTE(JSON_EXTRACT(j, '$.s')) = '{}'",
                r.pick(&["x", "y", "z"])
            ),
            _ => "j IS NULL".into(),
        },
        "like" => match r.below(6) {
            0 => format!("{col} LIKE 'a%'"),
            1 => format!("{col} LIKE 'x\\\\_y'"),
            2 => format!("{col} LIKE 'x!%y' ESCAPE '!'"),
            3 => format!("{col} NOT LIKE '%b%'"),
            4 => format!("{col} LIKE '_bc'"),
            _ => format!("{col} LIKE 'á%'"),
        },
        "in-list" => match r.below(4) {
            0 => {
                let l: Vec<String> = (0..=r.below(12))
                    .map(|_| (r.below(40) as i64 - 10).to_string())
                    .collect();
                format!("a IN ({})", l.join(", "))
            }
            1 => format!("{col} IN ({t}, {}, {})", q(r.pick(TEXTS)), q(r.pick(TEXTS))),
            2 => format!("e IN ('red', {})", 1 + r.below(3)),
            _ => format!("d NOT IN ({k}.0, 1.5, -2.25)"),
        },
        _ => match r.below(7) {
            0 => format!("s = {}", r.below(12)),
            1 => format!("s > {k}"),
            2 => format!("a = '{k}'"),
            3 => format!("f > '{}.5'", r.below(400)),
            4 => format!("c2 < {}", r.below(12)),
            5 => format!("e = {}", r.below(4)),
            _ => format!("id + a > {}", r.below(6000)),
        },
    }
}

/// Filter `i`: one atom of its kind, sometimes with others joined by AND
/// or OR, sometimes negated.
fn filter(r: &mut Rng, i: usize) -> (String, &'static str) {
    let kind = KINDS[i % KINDS.len()];
    let mut f = atom(r, kind);
    for _ in 0..r.below(3) {
        let other = KINDS[r.below(KINDS.len() as u64) as usize];
        let op = if r.below(3) == 0 { "OR" } else { "AND" };
        f = format!("({f}) {op} ({})", atom(r, other));
    }
    if r.below(6) == 0 {
        f = format!("NOT ({f})");
    }
    (f, kind)
}

/// Statement shape `i` over table `t`.
fn statement(i: usize, t: &str, f: &str) -> (String, bool) {
    match i % 4 {
        0 => (format!("SELECT * FROM {t} WHERE {f} ORDER BY id"), false),
        1 => (
            format!("SELECT id, c1, d, dt FROM {t} WHERE {f} ORDER BY id DESC LIMIT 25"),
            false,
        ),
        2 => (format!("SELECT id, a, s FROM {t} WHERE {f}"), true),
        _ => (
            format!(
                "SELECT id, c2, e, f FROM {t} WHERE id > ? AND ({f}) AND (a IS NULL OR a <> ?) ORDER BY id"
            ),
            false,
        ),
    }
}

/// The answer as text: rows, or the error's code.
type Answer = Result<Vec<Vec<String>>, u16>;

async fn answer(c: &mut Conn, sql: &str, prepared: bool, sorted: bool) -> (Answer, Option<String>) {
    let r: mysql_async::Result<Vec<Row>> = if prepared {
        c.exec(sql, (1000u64, 3i64)).await
    } else {
        c.query(sql).await
    };
    match r {
        Ok(rows) => {
            let mut v: Vec<Vec<String>> = rows
                .into_iter()
                .map(|r| r.unwrap().iter().map(|x| x.as_sql(false)).collect())
                .collect();
            if sorted {
                v.sort();
            }
            (Ok(v), None)
        }
        Err(e) => (Err(code(&e).unwrap_or(0)), Some(e.to_string())),
    }
}

async fn setup_pair(env: &Env, db: &str, rows: u64) -> (u64, u64) {
    let tenant = env.tenant_id().await;
    let home = env.home(tenant).await;
    let report = http_get(&env.gw[&home].1, "/admin/v1/engine/units").await;
    assert_eq!(
        report["shard_leaders"], "spread",
        "start the stack with SPRIGDB_ENGINE_SHARD_LEADERS=spread"
    );
    let opts = env.opts(home, None, false);
    let mut c = Conn::new(opts.clone()).await.unwrap();
    run_retrying(&mut c, &opts, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_retrying(&mut c, &opts, &format!("CREATE DATABASE {db}")).await;
    run_retrying(
        &mut c,
        &opts,
        &format!("CREATE TABLE {db}.s ({COLUMNS}) SHARDS = 4"),
    )
    .await;
    run_retrying(&mut c, &opts, &format!("CREATE TABLE {db}.w ({COLUMNS})")).await;
    let mut i = 0;
    while i < rows {
        let mut vals = Vec::new();
        for _ in 0..200 {
            if i >= rows {
                break;
            }
            i += 1;
            vals.push(row_values(i));
        }
        let v = vals.join(",");
        for t in ["s", "w"] {
            run_retrying(&mut c, &opts, &format!("INSERT INTO {db}.{t} VALUES {v}")).await;
        }
    }
    (tenant, home)
}

// ----- P1 -----------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders and global snapshot (see the module doc)"]
async fn pd_1_filters_answer_as_on_one_unit() {
    let env = env().await;
    let rows = num("SPRIG_PD_ROWS", 3_000);
    let filters = num("SPRIG_PD_FILTERS", 240) as usize;
    let mut rng = Rng(num("SPRIG_PD_SEED", 1).max(1) * 0x9E37_79B9_7F4A_7C15);
    let (tenant, home) = setup_pair(&env, "pd_db", rows).await;
    let leaders = spread(&env, tenant, 4).await;
    println!("pd1: tenant {tenant}, home {home}, shard leaders {leaders:?}, {rows} rows");
    env.pushdown(true).await;
    let all = [1u64, 2, 3];
    let ports: Vec<bool> = if env.maria.is_empty() {
        vec![false]
    } else {
        vec![false, true]
    };
    // The reference: the unsplit copy through the home (led there).
    let mut refs: BTreeMap<bool, Conn> = BTreeMap::new();
    let mut conns: BTreeMap<(u64, bool), Conn> = BTreeMap::new();
    for m in &ports {
        refs.insert(*m, env.conn(home, "pd_db", *m).await);
        for n in all {
            conns.insert((n, *m), env.conn(n, "pd_db", *m).await);
        }
    }
    let applied0 = env.metric(&all, APPLIED, "outcome=\"applied\"").await;
    let mut mismatches = Vec::new();
    let mut statements = 0u64;
    let mut sent_by_kind: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    let mut errors_equal = 0u64;
    for i in 0..filters {
        let (f, kind) = filter(&mut rng, i);
        let (sql_s, sorted) = statement(i, "s", &f);
        let (sql_w, _) = statement(i, "w", &f);
        let prepared = i % 4 == 3;
        for m in &ports {
            let (want, _) = answer(refs.get_mut(m).unwrap(), &sql_w, prepared, sorted).await;
            for n in all {
                let s0 = env.metric(&all, SENT, "").await;
                let (got, msg) =
                    answer(conns.get_mut(&(n, *m)).unwrap(), &sql_s, prepared, sorted).await;
                let s1 = env.metric(&all, SENT, "").await;
                statements += 1;
                let e = sent_by_kind.entry(kind).or_default();
                e.0 += 1;
                if s1 > s0 {
                    e.1 += 1;
                }
                if got.is_err() && got == want {
                    errors_equal += 1;
                }
                if got != want {
                    let show = |a: &Answer| match a {
                        Ok(v) => format!(
                            "{} rows {:?}",
                            v.len(),
                            v.iter().take(3).collect::<Vec<_>>()
                        ),
                        Err(c) => format!("error {c}"),
                    };
                    println!(
                        "pd1 MISMATCH gw{n} {}: {sql_s}\n  want {}\n  got {} {}",
                        if *m { "3307" } else { "3306" },
                        show(&want),
                        show(&got),
                        msg.unwrap_or_default()
                    );
                    mismatches.push((n, *m, sql_s.clone()));
                }
            }
        }
    }
    let applied = env.metric(&all, APPLIED, "outcome=\"applied\"").await - applied0;
    for (k, (n, s)) in &sent_by_kind {
        println!("pd1 kind {k}: {n} statements, {s} sent their filter");
    }
    let stale = env
        .metric(&all, APPLIED, "outcome=\"stale_definition\"")
        .await;
    let nokey = env.metric(&all, APPLIED, "outcome=\"no_keyspace\"").await;
    println!(
        "pd1: {filters} filters, {statements} statements over {} port(s) x 3 gateways, {} mismatches, \
         {errors_equal} answered the same error; pages filtered on the leaders {applied}, \
         stale definition {stale}, no keyspace {nokey}",
        ports.len(),
        mismatches.len()
    );
    assert!(filters >= 200, "P1 needs at least 200 filters");
    assert!(mismatches.is_empty(), "{} mismatches", mismatches.len());
    assert!(applied > 0.0, "no page was filtered on a shard's leader");
}

// ----- the lead's condition 1: locking reads ---------------------------------

/// Probes from gateway `n`: each row of `rows` (`FOR UPDATE NOWAIT`) and
/// each free id of `gaps` (an insert waiting at most 1 s): locked or not.
async fn probe(env: &Env, n: u64, db: &str, rows: &[u64], gaps: &[u64]) -> Vec<(String, bool)> {
    let mut c = env.conn(n, db, false).await;
    c.query_drop("SET SESSION innodb_lock_wait_timeout = 1")
        .await
        .unwrap();
    let mut out = Vec::new();
    for id in rows {
        let r: mysql_async::Result<Vec<u64>> = c
            .query(format!(
                "SELECT id FROM s WHERE id = {id} FOR UPDATE NOWAIT"
            ))
            .await;
        let locked = match r {
            Ok(_) => false,
            Err(e) if matches!(code(&e), Some(1205 | 3572)) => true,
            Err(e) => panic!("probe row {id}: {e}"),
        };
        out.push((format!("row {id}"), locked));
    }
    for id in gaps {
        c.query_drop("BEGIN").await.unwrap();
        let r = c
            .query_drop(format!("INSERT INTO s (id, a) VALUES ({id}, 0)"))
            .await;
        let locked = match r {
            Ok(()) => false,
            Err(e) if code(&e) == Some(1205) => true,
            Err(e) => panic!("probe gap {id}: {e}"),
        };
        let _ = c.query_drop("ROLLBACK").await;
        out.push((format!("gap {id}"), locked));
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders, global snapshot and the remote participant (see the module doc)"]
async fn pd_2_locking_reads_lock_the_same_rows_and_gaps() {
    let env = env().await;
    let (tenant, home) = setup_pair(&env, "pdl_db", 200).await;
    let leaders = spread(&env, tenant, 4).await;
    println!("pd2: tenant {tenant}, home {home}, shard leaders {leaders:?}");
    let all = [1u64, 2, 3];
    // The lock holder runs on a gateway other than the home when there is
    // one; the probes on the next one.
    let holder = all.iter().copied().find(|n| *n != home).unwrap_or(1);
    let prober = all
        .iter()
        .copied()
        .find(|n| *n != holder && *n != home)
        .unwrap_or(home);
    let f = "id BETWEEN 100 AND 200 AND a > 5";
    let cases: &[(&str, &str, String)] = &[
        (
            "for update RR",
            "REPEATABLE READ",
            format!("SELECT id FROM s WHERE {f} FOR UPDATE"),
        ),
        (
            "for update RC",
            "READ COMMITTED",
            format!("SELECT id FROM s WHERE {f} FOR UPDATE"),
        ),
        (
            "for share RR",
            "REPEATABLE READ",
            format!("SELECT id FROM s WHERE {f} LOCK IN SHARE MODE"),
        ),
        (
            "serializable select",
            "SERIALIZABLE",
            format!("SELECT id FROM s WHERE {f}"),
        ),
        (
            "update RR",
            "REPEATABLE READ",
            format!("UPDATE s SET s = 'u' WHERE {f}"),
        ),
        (
            "delete RC",
            "READ COMMITTED",
            format!("DELETE FROM s WHERE {f}"),
        ),
    ];
    let rows: Vec<u64> = vec![2, 98, 100, 102, 110, 130, 150, 176, 200, 202, 250, 398];
    let gaps: Vec<u64> = vec![99, 101, 113, 151, 199, 201, 203, 399];
    let mut seen: BTreeMap<(String, bool, bool), Vec<(String, bool)>> = BTreeMap::new();
    let ports: Vec<bool> = if env.maria.is_empty() {
        vec![false]
    } else {
        vec![false, true]
    };
    for on in [true, false] {
        env.pushdown(on).await;
        // The plain read of the same filter sends it when on.
        let mut c = env.conn(holder, "pdl_db", false).await;
        let s0 = env.metric(&all, SENT, "").await;
        let _: Vec<u64> = c
            .query(format!("SELECT id FROM s WHERE {f}"))
            .await
            .unwrap();
        let sent_plain = env.metric(&all, SENT, "").await - s0;
        println!("pd2: push-down {on}: the plain read sent {sent_plain} filter(s)");
        if on {
            assert!(
                sent_plain >= 1.0,
                "a plain read of a split table sends its filter"
            );
        } else {
            assert!(sent_plain < 1.0, "push-down off sends nothing");
        }
        for m in &ports {
            for (name, iso, sql) in cases {
                let mut a = env.conn(holder, "pdl_db", *m).await;
                a.query_drop(format!("SET SESSION TRANSACTION ISOLATION LEVEL {iso}"))
                    .await
                    .unwrap();
                a.query_drop("BEGIN").await.unwrap();
                let s0 = env.metric(&all, SENT, "").await;
                a.query_drop(sql.as_str())
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                let sent = env.metric(&all, SENT, "").await - s0;
                assert!(sent < 1.0, "{name}: a locking statement sent a filter");
                let got = probe(&env, prober, "pdl_db", &rows, &gaps).await;
                a.query_drop("ROLLBACK").await.unwrap();
                let locked: Vec<&str> = got
                    .iter()
                    .filter(|(_, l)| *l)
                    .map(|(p, _)| p.as_str())
                    .collect();
                println!(
                    "pd2: push-down {on} port {} {name}: locked {locked:?}",
                    if *m { 3307 } else { 3306 }
                );
                seen.insert(((*name).to_owned(), *m, on), got);
            }
        }
    }
    env.pushdown(true).await;
    let mut differ = 0;
    for ((name, m, on), got) in &seen {
        if *on {
            let off = &seen[&(name.clone(), *m, false)];
            if got != off {
                differ += 1;
                println!(
                    "pd2 DIFFERS {name} port {}: on {got:?} off {off:?}",
                    if *m { 3307 } else { 3306 }
                );
            }
        }
    }
    assert_eq!(differ, 0, "locks differ with push-down on and off");
}

/// `db.big` (dropped and made again), split four ways: `rows` rows of
/// `(id, id % 100, 60 bytes)`.
async fn fill_big(opts: &OptsBuilder, db: &str, rows: u64) {
    let mut c = Conn::new(opts.clone()).await.unwrap();
    run_retrying(&mut c, opts, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_retrying(&mut c, opts, &format!("CREATE DATABASE {db}")).await;
    run_retrying(
        &mut c,
        opts,
        &format!("CREATE TABLE {db}.big (id BIGINT NOT NULL PRIMARY KEY, k INT NOT NULL, pad VARCHAR(100) NOT NULL) SHARDS = 4"),
    )
    .await;
    let mut id = 0;
    while id < rows {
        let mut q = format!("INSERT INTO {db}.big VALUES ");
        for n in 0..1000 {
            if id >= rows {
                break;
            }
            if n > 0 {
                q.push(',');
            }
            q.push_str(&format!("({id},{},'{}')", id % 100, "p".repeat(60)));
            id += 1;
        }
        run_retrying(&mut c, opts, &q).await;
    }
}

// ----- P2 ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders and global snapshot (see the module doc)"]
async fn pd_3_a_one_percent_filter_moves_one_percent() {
    let env = env().await;
    let big = num("SPRIG_PD_BIG", 100_000);
    let tenant = env.tenant_id().await;
    let home = env.home(tenant).await;
    let opts = env.opts(home, None, false);
    fill_big(&opts, "pdb_db", big).await;
    let leaders = spread(&env, tenant, 4).await;
    println!("pd3: {big} rows, shard leaders {leaders:?}, home {home}");
    let all = [1u64, 2, 3];
    let want = big / 100;
    let mut ratio = BTreeMap::new();
    let mut moved = BTreeMap::new();
    // On, off, on again: the first run follows the load, the last doesn't.
    for (phase, on) in [true, false, true].into_iter().enumerate() {
        env.pushdown(on).await;
        let (sc0, re0) = (
            env.metric(&all, SCANNED, "").await,
            env.metric(&all, RETURNED, "").await,
        );
        let (rs0, un0, pg0) = (
            env.metric(&all, RESTARTS, "").await,
            env.metric(&all, PEER_READS, "outcome=\"uncertain\"").await,
            env.metric(&all, PEER_READS, "outcome=\"rows\"").await,
        );
        let mut took = Vec::new();
        let mut per = Vec::new();
        for n in all {
            let mut c = env.conn(n, "pdb_db", false).await;
            let s0 = env.metric(&all, SCANNED, "").await;
            let t0 = Instant::now();
            let ids: Vec<u64> = c.query("SELECT id FROM big WHERE k = 7").await.unwrap();
            took.push(t0.elapsed().as_millis());
            per.push(env.metric(&all, SCANNED, "").await - s0);
            assert_eq!(ids.len() as u64, want, "gw{n}");
            assert!(ids.iter().all(|i| i % 100 == 7));
        }
        println!(
            "pd3: phase {phase} push-down {on}: rows read on leaders per gateway {per:?}; restarts {}, uncertain reads {}, pages {}",
            env.metric(&all, RESTARTS, "").await - rs0,
            env.metric(&all, PEER_READS, "outcome=\"uncertain\"").await - un0,
            env.metric(&all, PEER_READS, "outcome=\"rows\"").await - pg0,
        );
        let scanned = env.metric(&all, SCANNED, "").await - sc0;
        let returned = env.metric(&all, RETURNED, "").await - re0;
        let r = if scanned > 0.0 {
            returned / scanned
        } else {
            f64::NAN
        };
        println!(
            "pd3: push-down {on}: leaders read {scanned} rows for others and answered {returned} ({:.2}%); ms per gateway {took:?}",
            r * 100.0
        );
        assert!(
            scanned >= big as f64 / 4.0,
            "too few rows read on leaders elsewhere: {scanned}"
        );
        if phase < 2 {
            ratio.insert(on, r);
            moved.insert(on, (returned, scanned));
        } else {
            assert!(r <= 0.02, "push-down on again moved {:.2}%", r * 100.0);
        }
    }
    env.pushdown(true).await;
    assert!(
        ratio[&true] <= 0.02,
        "push-down on moved {:.2}%",
        ratio[&true] * 100.0
    );
    assert!(
        ratio[&false] >= 0.99,
        "push-down off moved {:.2}%",
        ratio[&false] * 100.0
    );
    // P2: the rows sent over UnitPeer, against those sent with push-down
    // off; and the leaders read no more rows for it.
    let ((on_sent, on_read), (off_sent, off_read)) = (moved[&true], moved[&false]);
    println!(
        "pd3: rows sent on/off {on_sent}/{off_sent} ({:.2}%), rows read on the leaders on/off {on_read}/{off_read}",
        on_sent / off_sent * 100.0
    );
    assert!(
        on_sent <= 0.02 * off_sent,
        "push-down on sent {on_sent} rows, off {off_sent}"
    );
    assert!(
        on_read <= off_read,
        "push-down on read {on_read} rows on the leaders, off {off_read}"
    );
}

// ----- SE2242 -----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders and global snapshot (see the module doc)"]
async fn pd_4_a_split_scan_reads_each_row_about_once() {
    let env = env().await;
    let big = num("SPRIG_PD_BIG", 100_000);
    let page = num("SPRIG_PD_PAGE", 1000);
    // A filter besides the key range (`k < 50`: every other block of 50
    // rows), whose pages leave rows out on the leaders.
    let and = std::env::var("SPRIG_PD_AND")
        .ok()
        .filter(|w| !w.is_empty())
        .map(|w| format!(" AND {w}"))
        .unwrap_or_default();
    let tenant = env.tenant_id().await;
    let home = env.home(tenant).await;
    fill_big(&env.opts(home, None, false), "pds_db", big).await;
    let leaders = spread(&env, tenant, 4).await;
    println!("pd4: {big} rows, shard leaders {leaders:?}, home {home}, pages of {page}{and}");
    let all = [1u64, 2, 3];
    let mut worst: f64 = 0.0;
    for n in all {
        let mut c = env.conn(n, "pds_db", false).await;
        let expect: u64 = if and.is_empty() {
            big
        } else {
            c.query_first(format!("SELECT COUNT(*) FROM big WHERE id >= 0{and}"))
                .await
                .unwrap()
                .unwrap()
        };
        // The shards led elsewhere hold about their share of the rows (the
        // rows are placed by a hash of the key).
        let elsewhere = leaders.values().filter(|l| **l != n).count() as u64;
        let theirs = big * elsewhere / leaders.len() as u64;
        let (drift, waited) = env.quiet(&all, SCANNED).await;
        println!(
            "pd4: before gw{n}: {drift} rows read in the background while waiting {waited} ms"
        );
        let (s0, p0) = (
            env.metric(&all, SCANNED, "").await,
            env.metric(&all, PEER_READS, "outcome=\"rows\"").await,
        );
        let t0 = Instant::now();
        let mut last: i64 = -1;
        let mut got = 0u64;
        let mut statements = 0;
        loop {
            let ids: Vec<i64> = c
                .query(format!(
                    "SELECT id FROM big WHERE id > {last}{and} ORDER BY id LIMIT {page}"
                ))
                .await
                .unwrap();
            statements += 1;
            let Some(&end) = ids.last() else { break };
            assert!(ids.windows(2).all(|w| w[0] < w[1]), "gw{n}: out of order");
            if and.is_empty() {
                assert_eq!(ids[0], last + 1, "gw{n}: a row missed after {last}");
            }
            got += ids.len() as u64;
            last = end;
        }
        let ms = t0.elapsed().as_millis();
        let read = env.metric(&all, SCANNED, "").await - s0;
        let pages = env.metric(&all, PEER_READS, "outcome=\"rows\"").await - p0;
        let (tail, _) = env.quiet(&all, SCANNED).await;
        if tail > 0.0 {
            println!("pd4: after gw{n}: {tail} more rows read once its statements ended");
        }
        let r = if theirs > 0 {
            read / theirs as f64
        } else {
            0.0
        };
        println!(
            "pd4: gw{n}: {got} rows in {statements} statements, {ms} ms; shards led elsewhere {elsewhere}, \
             their rows about {theirs}; rows read on their leaders {read} ({r:.3}x), pages {pages}"
        );
        assert_eq!(got, expect, "gw{n}");
        if theirs > 0 {
            worst = worst.max(r);
        }
    }
    println!("pd4: worst rows read on the leaders per row of their shards {worst:.3}x");
    assert!(worst <= 1.3, "the leaders read {worst:.3}x their rows");
}

// ----- SE2385 -----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders and global snapshot (see the module doc)"]
async fn pd_5_planner_reads_read_each_row_about_once() {
    let env = env().await;
    let big = num("SPRIG_PD_BIG", 100_000);
    let tenant = env.tenant_id().await;
    let home = env.home(tenant).await;
    fill_big(&env.opts(home, None, false), "pdp_db", big).await;
    let leaders = spread(&env, tenant, 4).await;
    println!("pd5: {big} rows, shard leaders {leaders:?}, home {home}");
    let all = [1u64, 2, 3];
    // `k` is `id % 100`: its sum over ids 0..big.
    let sum_k: u64 = (0..big).map(|i| i % 100).sum();
    let statements = [
        (
            "aggregate",
            "SELECT COUNT(*), SUM(k), MAX(id) FROM big".to_string(),
        ),
        (
            "like",
            "SELECT COUNT(*), SUM(k), MAX(id) FROM big WHERE pad LIKE 'p%'".to_string(),
        ),
    ];
    let mut worst: f64 = 0.0;
    for n in all {
        let mut c = env.conn(n, "pdp_db", false).await;
        let elsewhere = leaders.values().filter(|l| **l != n).count() as u64;
        let theirs = big * elsewhere / leaders.len() as u64;
        for (what, q) in &statements {
            let (drift, waited) = env.quiet(&all, SCANNED).await;
            println!(
                "pd5: before gw{n} {what}: {drift} rows read in the background while waiting {waited} ms"
            );
            let s0 = env.metric(&all, SCANNED, "").await;
            let t0 = Instant::now();
            let row: Option<(u64, String, u64)> = c.query_first(q.as_str()).await.unwrap();
            let ms = t0.elapsed().as_millis();
            let read = env.metric(&all, SCANNED, "").await - s0;
            let (count, sum, max) = row.expect("one row");
            assert_eq!(count, big, "gw{n} {what}: count");
            assert_eq!(sum, sum_k.to_string(), "gw{n} {what}: sum");
            assert_eq!(max, big - 1, "gw{n} {what}: max");
            let r = if theirs > 0 {
                read / theirs as f64
            } else {
                0.0
            };
            println!(
                "pd5: gw{n} {what}: {ms} ms; shards led elsewhere {elsewhere}, their rows about {theirs}; \
                 rows read on their leaders {read} ({r:.3}x)"
            );
            if theirs > 0 {
                worst = worst.max(r);
            }
        }
    }
    println!("pd5: worst rows read on the leaders per row of their shards {worst:.3}x");
    assert!(worst <= 1.3, "the leaders read {worst:.3}x their rows");
}

// ----- SE2455 -----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders and global snapshot (see the module doc)"]
async fn pd_6_a_statistics_pass_reads_each_row_about_once() {
    let env = env().await;
    let big = num("SPRIG_PD_BIG", 100_000);
    let tenant = env.tenant_id().await;
    let home = env.home(tenant).await;
    fill_big(&env.opts(home, None, false), "pda_db", big).await;
    let leaders = spread(&env, tenant, 4).await;
    println!("pd6: {big} rows, shard leaders {leaders:?}, home {home}");
    let all = [1u64, 2, 3];
    let mut worst: f64 = 0.0;
    for n in all {
        let mut c = env.conn(n, "pda_db", false).await;
        let elsewhere = leaders.values().filter(|l| **l != n).count() as u64;
        let theirs = big * elsewhere / leaders.len() as u64;
        let (drift, waited) = env.quiet(&all, SCANNED).await;
        println!(
            "pd6: before gw{n}: {drift} rows read in the background while waiting {waited} ms"
        );
        // A pass that meets a newer version inside the clock uncertainty
        // window answers a retryable 1213 in its rows: it is run again, and
        // only the pass that ends OK is counted.
        let mut tries = 0;
        let (ms, read) = loop {
            tries += 1;
            let s0 = env.metric(&all, SCANNED, "").await;
            let t0 = Instant::now();
            let rows: Vec<Row> = c.query("ANALYZE TABLE big").await.unwrap();
            let ms = t0.elapsed().as_millis();
            let read = env.metric(&all, SCANNED, "").await - s0;
            let text: Vec<String> = rows
                .iter()
                .map(|r| r.get::<String, _>(3).unwrap_or_default())
                .collect();
            if text.iter().any(|t| t == "OK") {
                break (ms, read);
            }
            println!("pd6: gw{n} analyze try {tries}: {text:?} ({read} rows read)");
            assert!(
                tries < 5 && text.iter().any(|t| t.starts_with("1213 ")),
                "gw{n}: ANALYZE TABLE answered {text:?}"
            );
            env.quiet(&all, SCANNED).await;
        };
        let r = if theirs > 0 {
            read / theirs as f64
        } else {
            0.0
        };
        println!(
            "pd6: gw{n} analyze: {ms} ms; shards led elsewhere {elsewhere}, their rows about {theirs}; \
             rows read on their leaders {read} ({r:.3}x)"
        );
        if theirs > 0 {
            worst = worst.max(r);
        }
    }
    println!("pd6: worst rows read on the leaders per row of their shards {worst:.3}x");
    assert!(worst <= 1.3, "the leaders read {worst:.3}x their rows");
}

// ----- distributed EXPLAIN (SE2465) --------------------------------------------

/// A JSON `EXPLAIN`'s first table entry: MySQL's `query_block.table`, or
/// MariaDB's first `nested_loop` item's.
fn first_table(doc: &Value) -> Value {
    let qb = &doc["query_block"];
    if qb["table"].is_object() {
        return qb["table"].clone();
    }
    qb["nested_loop"][0]["table"].clone()
}

/// The shard number of a `shard<n>` partition name.
fn shard_no(name: &str) -> u32 {
    name.strip_prefix("shard")
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("not a shard name: {name}"))
}

/// The JSON plan of `q` through gateway `n` (MariaDB port with `maria`).
async fn json_plan(env: &Env, n: u64, db: &str, maria: bool, q: &str) -> Value {
    let mut c = env.conn(n, db, maria).await;
    let doc: Option<String> = c
        .query_first(format!("EXPLAIN FORMAT=JSON {q}"))
        .await
        .unwrap_or_else(|e| panic!("gw{n} maria={maria} EXPLAIN FORMAT=JSON {q}: {e}"));
    serde_json::from_str(&doc.expect("one row")).unwrap()
}

/// The remote reads a table entry should show from gateway `n`: the
/// shards in `parts` led on another gateway, by gateway.
fn want_remote(tenant: u64, parts: &[String], leaders: &BTreeMap<u64, u64>, n: u64) -> Value {
    let mut by: BTreeMap<u64, Vec<String>> = BTreeMap::new();
    for p in parts {
        let unit = sprig_engine::shards::shard_unit(tenant, shard_no(p))
            .unwrap()
            .0;
        let l = leaders[&unit];
        if l != n {
            by.entry(l).or_default().push(p.clone());
        }
    }
    Value::Array(
        by.into_iter()
            .map(|(node, ps)| json!({"node": node, "partitions": ps}))
            .collect(),
    )
}

fn pushed(t: &Value) -> Vec<String> {
    t["remote"]["pushed_down"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect()
}

/// The one-column text a tree `EXPLAIN` answers.
async fn tree_of(c: &mut Conn, sql: &str) -> String {
    let t: Option<String> = c
        .query_first(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    t.expect("one row")
}

/// A tree's remote-read lines, without their indent.
fn note_lines(tree: &str) -> Vec<String> {
    tree.lines()
        .filter(|l| l.contains("Remote read on node"))
        .map(|l| l.trim_start().to_owned())
        .collect()
}

/// SE2513 (c) on 3306 from gateway `n`: with `@sprig_explain_remote = ON`
/// the trees of `EXPLAIN FORMAT=TREE` and `EXPLAIN ANALYZE` carry one line
/// per node of `want` (the JSON's `remote.reads`), one level under the
/// table's iterator; off, and in a fresh session, the tree has none and is
/// the same text. `EXPLAIN FORMAT=TREE` says `pushed: condition`, as
/// `EXPLAIN FORMAT=JSON` does; `EXPLAIN ANALYZE` runs the statement on the
/// planner's path, which sends nothing, so its note says what 3307's
/// `ANALYZE FORMAT=JSON` says (`none`). `false` when the notes don't match
/// `want` (the leaders may have moved: the caller tries again).
async fn tree_notes_remote_reads(env: &Env, n: u64, db: &str, want: &Value) -> bool {
    let q = "SELECT id FROM big WHERE k = 7";
    let lines_for = |pushed: &str| -> Vec<String> {
        want.as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let parts: Vec<&str> = r["partitions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| p.as_str().unwrap())
                    .collect();
                format!(
                    "-> Remote read on node {}: {} (pushed: {pushed})",
                    r["node"],
                    parts.join(", ")
                )
            })
            .collect()
    };
    let lines = lines_for("condition");
    // What `ANALYZE` sends with its remote reads, by 3307's JSON form.
    let analyze_pushed = {
        let mut maria = env.conn(n, db, true).await;
        let doc = tree_of(&mut maria, &format!("ANALYZE FORMAT=JSON {q}")).await;
        let entry = first_table(&serde_json::from_str(&doc).unwrap());
        let sent = pushed(&entry);
        println!(
            "pd7: gw{n} 3307 ANALYZE FORMAT=JSON remote: {}",
            entry["remote"]
        );
        if sent.is_empty() {
            "none".to_owned()
        } else {
            sent.join(", ")
        }
    };
    let analyzed_lines = lines_for(&analyze_pushed);
    let mut c = env.conn(n, db, false).await;
    let plain = tree_of(&mut c, &format!("EXPLAIN FORMAT=TREE {q}")).await;
    c.query_drop("SET @sprig_explain_remote = ON")
        .await
        .unwrap();
    let noted = tree_of(&mut c, &format!("EXPLAIN FORMAT=TREE {q}")).await;
    let analyzed = tree_of(&mut c, &format!("EXPLAIN ANALYZE {q}")).await;
    c.query_drop("SET @sprig_explain_remote = OFF")
        .await
        .unwrap();
    let off = tree_of(&mut c, &format!("EXPLAIN FORMAT=TREE {q}")).await;
    let fresh = tree_of(
        &mut env.conn(n, db, false).await,
        &format!("EXPLAIN FORMAT=TREE {q}"),
    )
    .await;
    // COM_RESET_CONNECTION and COM_CHANGE_USER turn the flag off
    // (review20 L11), as a pool resetting a borrowed connection expects.
    c.query_drop("SET @sprig_explain_remote = ON")
        .await
        .unwrap();
    assert!(
        c.reset().await.unwrap(),
        "gw{n}: COM_RESET_CONNECTION unsupported"
    );
    let after_reset = tree_of(&mut c, &format!("EXPLAIN FORMAT=TREE {q}")).await;
    c.query_drop("SET @sprig_explain_remote = ON")
        .await
        .unwrap();
    c.change_user(mysql_async::ChangeUserOpts::default())
        .await
        .unwrap();
    let after_change = tree_of(&mut c, &format!("EXPLAIN FORMAT=TREE {q}")).await;
    println!(
        "pd7: gw{n} tree with the note:\n{noted}pd7: gw{n} EXPLAIN ANALYZE with the note:\n{analyzed}"
    );
    // A note missing altogether is a wrong tree, not moved leaders.
    assert!(
        lines.is_empty() || !note_lines(&noted).is_empty(),
        "gw{n}: no remote-read note with the flag on, against {lines:?}: {noted}"
    );
    if note_lines(&noted) != lines || note_lines(&analyzed) != analyzed_lines {
        println!(
            "pd7: gw{n}: notes {:?} / {:?} against {lines:?} / {analyzed_lines:?}",
            note_lines(&noted),
            note_lines(&analyzed)
        );
        // Other nodes or shards: the leaders moved (the caller tries
        // again). The same reads with other pushed parts: a wrong note.
        let reads = |v: &[String]| -> Vec<String> {
            v.iter()
                .map(|l| l.split(" (pushed: ").next().unwrap_or(l).to_owned())
                .collect()
        };
        let moved = reads(&note_lines(&noted)) != reads(&lines)
            || reads(&note_lines(&analyzed)) != reads(&analyzed_lines);
        assert!(
            moved,
            "gw{n}: the notes name the right reads with the wrong pushed parts: {:?} / {:?} against {lines:?} / {analyzed_lines:?}",
            note_lines(&noted),
            note_lines(&analyzed)
        );
        return false;
    }
    assert!(
        note_lines(&plain).is_empty(),
        "gw{n}: default tree: {plain}"
    );
    assert_eq!(off, plain, "gw{n}: the tree after `= OFF`");
    assert_eq!(fresh, plain, "gw{n}: a fresh session's tree");
    assert_eq!(
        after_reset, plain,
        "gw{n}: the tree after COM_RESET_CONNECTION"
    );
    assert_eq!(after_change, plain, "gw{n}: the tree after COM_CHANGE_USER");
    // The note is the only difference, one level under the table's line.
    let indent = |l: &str| l.len() - l.trim_start().len();
    for t in [&noted, &analyzed] {
        let all: Vec<&str> = t.lines().collect();
        let at = all.iter().position(|l| l.contains("Remote read")).unwrap();
        let scan = all[..at]
            .iter()
            .rev()
            .find(|l| l.contains(" on big"))
            .unwrap_or_else(|| panic!("gw{n}: no table line above the note: {t}"));
        assert_eq!(indent(all[at]), indent(scan) + 4, "gw{n}: {t}");
    }
    let mut stripped = noted
        .lines()
        .filter(|l| !l.contains("Remote read"))
        .collect::<Vec<_>>()
        .join("\n");
    stripped.push('\n');
    assert_eq!(stripped, plain, "gw{n}: the noted tree less its notes");
    true
}

/// review20 L8 from gateway `n`: with the flag on, the point read of id 42
/// (`const`, its shard `part` led on node `on`, not `n`) is noted under
/// "Rows fetched before execution" as `FORMAT=JSON` names it. `false` when
/// the note names another node (the leaders may have moved).
async fn const_read_noted(env: &Env, n: u64, db: &str, on: u64, part: &str) -> bool {
    let mut c = env.conn(n, db, false).await;
    let q = "EXPLAIN FORMAT=TREE SELECT * FROM big WHERE id = 42";
    let plain = tree_of(&mut c, q).await;
    c.query_drop("SET @sprig_explain_remote = ON")
        .await
        .unwrap();
    let noted = tree_of(&mut c, q).await;
    println!("pd7: gw{n} point read with the note:\n{noted}");
    assert!(
        plain.starts_with("-> Rows fetched before execution") && note_lines(&plain).is_empty(),
        "gw{n}: the point read's tree: {plain}"
    );
    let got = note_lines(&noted);
    assert!(
        !got.is_empty(),
        "gw{n}: no note on the point read of {part} on node {on}: {noted}"
    );
    let want = format!("-> Remote read on node {on}: {part}");
    if got.len() != 1 || !got[0].starts_with(&format!("{want} (pushed: ")) {
        println!("pd7: gw{n}: point read note {got:?} against {want}");
        return false;
    }
    true
}

/// SE2513 (c) on 3307 from gateway `n`: `SET @sprig_explain_remote = ON`
/// answers OK and `EXPLAIN FORMAT=JSON` stays the same document. `false`
/// when the two documents differ (the leaders may have moved).
async fn maria_flag_changes_nothing(env: &Env, n: u64, db: &str) -> bool {
    let q = "EXPLAIN FORMAT=JSON SELECT id FROM big WHERE k = 7";
    let mut c = env.conn(n, db, true).await;
    let before = tree_of(&mut c, q).await;
    c.query_drop("SET @sprig_explain_remote = ON")
        .await
        .unwrap();
    let after = tree_of(&mut c, q).await;
    // The gateway took the SET: the engine never got the user variable
    // (review20 L10: the JSON alone can't tell).
    let seen: Option<String> = c
        .query_first("SELECT @sprig_explain_remote")
        .await
        .unwrap()
        .flatten();
    assert_eq!(
        seen, None,
        "gw{n} 3307: the flag reached the engine as a user variable"
    );
    if before != after {
        println!("pd7: gw{n} 3307: the JSON moved with the flag on:\n{before}\n{after}");
        return false;
    }
    true
}

/// `pd_7`'s reference table (SE2569, Q5): `rsmall`, made with `REFERENCE`
/// once the DC's cluster version reaches this build (SE2564), is listed by
/// `EXPLAIN` from every gateway with no partitions and no `remote`: 3306's
/// traditional form, alone and joined to the split table, and the JSON form
/// on both ports.
async fn pd7_reference(env: &Env, db: &str) {
    let v = env!("CARGO_PKG_VERSION");
    let t0 = Instant::now();
    while let Err(e) =
        sprig_catalog::cluster_version::finalize(env.dc.as_ref(), v, "scan_pushdown_live").await
    {
        assert!(t0.elapsed() < Duration::from_secs(60), "finalize {v}: {e}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let opts = env.opts(1, Some(db), false);
    let mut c = Conn::new(opts.clone()).await.unwrap();
    run_retrying(&mut c, &opts, "DROP TABLE IF EXISTS rsmall").await;
    run_retrying(
        &mut c,
        &opts,
        "CREATE TABLE rsmall (k INT NOT NULL PRIMARY KEY, v INT NOT NULL) REFERENCE",
    )
    .await;
    run_retrying(&mut c, &opts, "INSERT INTO rsmall VALUES (7, 1), (8, 2)").await;
    for n in [1u64, 2, 3] {
        let mut c = env.conn(n, db, false).await;
        let alone = query_retrying(&mut c, "EXPLAIN SELECT * FROM rsmall WHERE k = 7").await;
        // 3306's traditional form always has MySQL's `partitions` column;
        // a table that isn't split leaves it NULL.
        let at = alone[0]
            .columns_ref()
            .iter()
            .position(|c| c.name_str() == "partitions");
        if let Some(i) = at {
            let parts: Option<String> = alone[0].get(i).unwrap();
            assert_eq!(
                parts, None,
                "gw{n}: a reference table alone shows partitions"
            );
        }
        let joined = query_retrying(
            &mut c,
            "EXPLAIN SELECT b.id, r.v FROM big b JOIN rsmall r ON r.k = b.k",
        )
        .await;
        let mut saw_split = false;
        for row in &joined {
            let table: Option<String> = row.get(2).unwrap();
            let parts: Option<String> = row.get(3).unwrap();
            match table.as_deref() {
                Some("r") => assert_eq!(parts, None, "gw{n}: the reference table's partitions"),
                Some("b") => {
                    saw_split = parts.is_some_and(|p| p.split(',').count() == 4);
                }
                _ => {}
            }
        }
        assert!(saw_split, "gw{n}: the split table's step lost its shards");
        for maria in [false, true] {
            if maria && !env.maria.contains_key(&n) {
                continue;
            }
            let t = first_table(
                &json_plan(env, n, db, maria, "SELECT * FROM rsmall WHERE k = 7").await,
            );
            assert!(
                t["partitions"].is_null() && t["remote"].is_null(),
                "gw{n} maria={maria}: a reference table: {t}"
            );
        }
        println!("pd7: gw{n}: the reference table shows no partitions and no remote");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: 3 gateways with spread shard leaders and global snapshot (see the module doc)"]
async fn pd_7_explain_shows_shards_nodes_and_push_down() {
    let env = env().await;
    // SE2557's 3307 half is checked, not skipped (review20 L10).
    for n in [1u64, 2, 3] {
        assert!(
            env.maria.contains_key(&n),
            "pd_7 needs gw{n}'s 3307 listener: SPRIG_LIVE_GW{n}_MARIADB isn't set"
        );
    }
    let rows = num("SPRIG_PD_XROWS", 2_000);
    let tenant = env.tenant_id().await;
    let home = env.home(tenant).await;
    let db = "pdx_db";
    fill_big(&env.opts(home, None, false), db, rows).await;
    {
        let opts = env.opts(home, Some(db), false);
        let mut c = Conn::new(opts.clone()).await.unwrap();
        run_retrying(
            &mut c,
            &opts,
            "CREATE TABLE small (id BIGINT NOT NULL PRIMARY KEY, k INT NOT NULL)",
        )
        .await;
        run_retrying(&mut c, &opts, "INSERT INTO small VALUES (1, 7), (2, 8)").await;
    }
    spread(&env, tenant, 4).await;
    env.pushdown(true).await;
    // The units of the shards `parts` names.
    let units_of = |parts: &[String]| -> BTreeSet<u64> {
        parts
            .iter()
            .map(|p| {
                sprig_engine::shards::shard_unit(tenant, shard_no(p))
                    .unwrap()
                    .0
            })
            .collect()
    };
    let mut last_units = BTreeSet::new();
    let mut checked = 0;
    let (mut trees, mut flags, mut consts) = (0, 0, 0);
    for n in [1u64, 2, 3] {
        let mut ok = false;
        for attempt in 0..3 {
            // (a) 3306's traditional form: `partitions` names the shards.
            let mut c = env.conn(n, db, false).await;
            let res: Vec<Row> = c
                .query("EXPLAIN SELECT id FROM big WHERE k = 7")
                .await
                .unwrap();
            let cols: Vec<String> = res[0]
                .columns_ref()
                .iter()
                .map(|c| c.name_str().into_owned())
                .collect();
            assert_eq!(cols.len(), 12, "gw{n}: {cols:?}");
            assert_eq!(cols[3], "partitions", "gw{n}: {cols:?}");
            let parts: Option<String> = res[0].get(3).unwrap();
            let parts: Vec<String> = parts
                .expect("a split table's partitions")
                .split(',')
                .map(str::to_owned)
                .collect();
            let nos: BTreeSet<u32> = parts.iter().map(|p| shard_no(p)).collect();
            assert_eq!(nos.len(), 4, "gw{n}: {parts:?}");
            let units = units_of(&parts);
            last_units.clone_from(&units);
            let leaders = env.leaders(&units).await;
            assert_eq!(leaders.len(), 4, "gw{n}: shards {parts:?} led: {leaders:?}");
            let one: Row = c
                .query_first("EXPLAIN SELECT * FROM big WHERE id = 42")
                .await
                .unwrap()
                .unwrap();
            let one: Option<String> = one.get(3).unwrap();
            let one = one.expect("the point's partition");
            assert!(
                parts.contains(&one) && !one.contains(','),
                "gw{n}: id = 42 in {one}"
            );
            // The same point, prepared (binary rows).
            let prep: Row = c
                .exec_first("EXPLAIN SELECT * FROM big WHERE id = ?", (42,))
                .await
                .unwrap()
                .unwrap();
            let prep: Option<String> = prep.get(3).unwrap();
            assert_eq!(prep.as_deref(), Some(one.as_str()), "gw{n}: prepared");
            let small: Row = c
                .query_first("EXPLAIN SELECT * FROM small WHERE k = 7")
                .await
                .unwrap()
                .unwrap();
            let sp: Option<String> = small.get(3).unwrap();
            assert_eq!(sp, None, "gw{n}: an unsplit table's partitions");
            // (b) JSON on both ports: the same partitions, and the shards
            // read on their leaders elsewhere by node.
            let want = want_remote(tenant, &parts, &leaders, n);
            let mut moved = false;
            for maria in [false, true] {
                if maria && !env.maria.contains_key(&n) {
                    continue;
                }
                let t = first_table(
                    &json_plan(&env, n, db, maria, "SELECT id FROM big WHERE k = 7").await,
                );
                let jp: Vec<String> = t["partitions"]
                    .as_array()
                    .unwrap_or_else(|| panic!("gw{n} maria={maria}: no partitions in {t}"))
                    .iter()
                    .map(|v| v.as_str().unwrap().to_owned())
                    .collect();
                assert_eq!(jp, parts, "gw{n} maria={maria}");
                let got = t["remote"]["reads"].clone();
                let empty = want.as_array().is_some_and(Vec::is_empty);
                if (empty && !t["remote"].is_null()) || (!empty && got != want) {
                    println!(
                        "pd7: gw{n} maria={maria}: remote {got} against {want} (leaders {leaders:?})"
                    );
                    moved = true;
                    continue;
                }
                if !empty {
                    assert_eq!(pushed(&t), ["condition"], "gw{n} maria={maria}: {t}");
                    // (c) The planner's path pushes no condition; a LIMIT
                    // is shared out.
                    let agg = first_table(
                        &json_plan(&env, n, db, maria, "SELECT COUNT(*), SUM(k) FROM big").await,
                    );
                    assert!(
                        !pushed(&agg).contains(&"condition".to_owned()),
                        "gw{n}: {agg}"
                    );
                    let lim = first_table(
                        &json_plan(
                            &env,
                            n,
                            db,
                            maria,
                            "SELECT id FROM big ORDER BY id LIMIT 10",
                        )
                        .await,
                    );
                    assert_eq!(pushed(&lim), ["limit"], "gw{n} maria={maria}: {lim}");
                    // (e) SE2513 (c): the tree forms note the remote reads
                    // only when the session asks; 3307 has no tree, and the
                    // flag changes nothing there.
                    let fine = if maria {
                        maria_flag_changes_nothing(&env, n, db).await
                    } else {
                        let point_on = leaders[&units_of(std::slice::from_ref(&one))
                            .into_iter()
                            .next()
                            .unwrap()];
                        let point = point_on == n || {
                            let ok = const_read_noted(&env, n, db, point_on, &one).await;
                            consts += u32::from(ok);
                            ok
                        };
                        point && tree_notes_remote_reads(&env, n, db, &want).await
                    };
                    if !fine {
                        moved = true;
                        continue;
                    }
                    if maria {
                        flags += 1;
                    } else {
                        trees += 1;
                    }
                }
                // (d) An unsplit table: neither member.
                let st = first_table(
                    &json_plan(&env, n, db, maria, "SELECT * FROM small WHERE k = 7").await,
                );
                assert!(
                    st["partitions"].is_null() && st["remote"].is_null(),
                    "gw{n} maria={maria}: {st}"
                );
                println!(
                    "pd7: gw{n} maria={maria}: partitions {parts:?}, remote {got}, pushed {:?}",
                    pushed(&t)
                );
                checked += 1;
            }
            if !moved && env.leaders(&units).await == leaders {
                ok = true;
                break;
            }
            println!("pd7: gw{n}: leaders moved during attempt {attempt}; again");
        }
        assert!(ok, "gw{n}: leaders kept moving");
    }
    // (c) With push-down off the condition stays on the coordinator.
    env.pushdown(false).await;
    let leaders = env.leaders(&last_units).await;
    let mut seen_off = false;
    for n in [1u64, 2, 3] {
        let t = first_table(&json_plan(&env, n, db, false, "SELECT id FROM big WHERE k = 7").await);
        if t["remote"].is_object() {
            assert!(pushed(&t).is_empty(), "gw{n}: push-down off: {t}");
            seen_off = true;
        }
    }
    env.pushdown(true).await;
    pd7_reference(&env, db).await;
    println!(
        "pd7: {checked} JSON checks; {trees} tree-note checks (3306), {flags} flag checks (3307); push-down off checked: {seen_off}; leaders {leaders:?}"
    );
    assert!(trees >= 3, "{trees} tree-note checks");
    assert!(flags >= 3, "{flags} flag checks (3307)");
    assert!(consts >= 1, "{consts} const-read note checks");
    assert!(
        seen_off,
        "no gateway read a shard elsewhere with push-down off"
    );
    assert!(checked >= 3, "{checked} JSON checks");
}
