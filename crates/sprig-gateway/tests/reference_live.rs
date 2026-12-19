//! Reference tables, step 1 (SE2466; SE2560 to SE2564) on three replicated
//! gateways with spread shard leaders.
//!
//! - `ref_1_two_tables_share_the_reference_unit_and_off_puts_rows_back`
//!   (R1, R3): `CREATE TABLE ... REFERENCE` on 3306 and `ALTER TABLE ...
//!   REFERENCE = ON` on 3307 over 1,000 rows put both tables in one unit,
//!   the tenant's reference unit (neither its own unit nor a split shard's),
//!   by `/admin/v1/engine/units` and the tables' maps (`shards:list`);
//!   `SHOW CREATE TABLE` shows no `REFERENCE` on either port; every gateway
//!   reads the same rows; `REFERENCE = OFF` puts the rows back home with the
//!   same count and checksum.
//! - `ref_2_foreign_keys_and_size_are_checked` (R2): a reference child of a
//!   reference parent is made; one of a plain parent is refused (39471, at
//!   `CREATE` and at `ALTER ... ON`); a plain child of a reference parent is
//!   made; `OFF` on a parent with a reference child is refused; with
//!   `sharding.reference_max_mb = 1` for the tenant, `ON` for a 2 MB table is
//!   refused naming the size.
//! - `ref_3_a_transaction_across_units_commits_whole` (R4): 200 transactions
//!   writing a reference table and an unsplit table, then 20 more while the
//!   reference unit's leader is killed: afterwards the two tables agree row
//!   for row.
//!
//! ```sh
//! SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIGDB_ENGINE_SHARD_LEADERS=spread \
//!   SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep '=' | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test reference_live -- --ignored --nocapture --test-threads 1
//! ```
//!
//! Each test raises the DC's cluster version to this build first (SE2564:
//! reference jobs' log entries are written only then), and works in a
//! database of its own, dropped at its start. `ref_3` kills a gateway and
//! starts it again.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use serde_json::{Value, json};
use sprig_engine::shards::{REFERENCE_SHARD, is_reference_unit, reference_unit, shard_of_unit};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: needs SPRIG_LIVE_ETCD, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, \
     SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MYSQL/_MARIADB/_HTTP; tools/live/README.md";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

struct Env {
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    tenant: String,
    user: String,
    password: String,
    gw: BTreeMap<u64, (String, String, String)>,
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
                    var(&format!("SPRIG_LIVE_GW{n}_MARIADB")),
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
            match sprig_catalog::cluster_version::finalize(self.dc.as_ref(), v, "reference_live")
                .await
            {
                Ok(cv) => {
                    println!("ref: cluster version {}", cv.version);
                    return;
                }
                Err(e) => {
                    assert!(t0.elapsed() < Duration::from_secs(60), "finalize {v}: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    fn opts(&self, n: u64, db: Option<&str>, maria: bool) -> OptsBuilder {
        let addr = if maria {
            &self.gw[&n].1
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
            .prefer_socket(false)
    }

    async fn conn(&self, n: u64, db: Option<&str>, maria: bool) -> Conn {
        let opts = self.opts(n, db, maria);
        for attempt in 0..120 {
            match Conn::new(opts.clone()).await {
                Ok(c) => return c,
                Err(e) if attempt < 119 => {
                    if attempt % 10 == 0 {
                        println!("ref: connect gw{n} maria={maria}: {e}");
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => panic!("connect gw{n}: {e}"),
            }
        }
        unreachable!()
    }

    fn http(&self, n: u64) -> &str {
        &self.gw[&n].2
    }

    /// The units each gateway reports, and which it leads.
    async fn units(&self) -> BTreeMap<u64, Vec<(u64, bool)>> {
        let mut out = BTreeMap::new();
        for n in 1..=3u64 {
            let v = http_get(self.http(n), "/admin/v1/engine/units").await;
            let us = v["units"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|u| Some((u["unit"].as_u64()?, u["leading"].as_bool() == Some(true))))
                .collect();
            out.insert(n, us);
        }
        out
    }

    /// The tables' maps on gateway `n` (`shards:list`'s `objects`):
    /// object -> its entry.
    async fn maps(&self, n: u64, tenant: u64) -> BTreeMap<u64, Value> {
        let (_, v) = http_send(
            self.http(n),
            "POST",
            "/admin/v1/engine/shards:list",
            Some(&json!({"tenant": tenant})),
        )
        .await;
        v["objects"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|m| Some((m["object"].as_u64()?, m.clone())))
            .collect()
    }

    /// The newest table of the tenant (object ids only grow) whose map is
    /// `reference` (or not), by gateway 1's `shards:list`, waiting up to 60 s
    /// for one newer than `after`.
    async fn newest(&self, tenant: u64, reference: bool, after: u64) -> u64 {
        let t0 = Instant::now();
        loop {
            let m = self.maps(1, tenant).await;
            if let Some(o) = m
                .iter()
                .filter(|(o, e)| **o > after && (e["reference"] == true) == reference)
                .map(|(o, _)| *o)
                .max()
            {
                return o;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(60),
                "no table newer than {after} with reference={reference}: {m:?}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// The newest object any map lists.
    async fn last_object(&self, tenant: u64) -> u64 {
        self.maps(1, tenant)
            .await
            .keys()
            .max()
            .copied()
            .unwrap_or(0)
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
        .args(["--reason", "reference_live", "--yes"])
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
                    println!("ref: retrying ({e}): {}", &q[..q.len().min(80)]);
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

/// `q`'s server error code (the statement must fail).
async fn refused(c: &mut Conn, q: &str) -> (u16, String) {
    match c.query_drop(q).await {
        Ok(()) => panic!("{q}: succeeded"),
        Err(mysql_async::Error::Server(s)) => (s.code, s.message),
        Err(e) => panic!("{q}: {e}"),
    }
}

/// One transaction writing row `i` into reference table `r` and unsplit
/// table `p` (a commit across their units).
async fn txn(c: &mut Conn, i: u64) -> mysql_async::Result<()> {
    c.query_drop("BEGIN").await?;
    c.query_drop(format!("INSERT INTO r VALUES ({i}, {i})"))
        .await?;
    c.query_drop(format!("INSERT INTO p VALUES ({i}, {i})"))
        .await?;
    c.query_drop("COMMIT").await
}

/// `(count, checksum)` of table `t`'s rows, read on `c`.
async fn sum(c: &mut Conn, opts: &OptsBuilder, t: &str) -> (u64, u64) {
    let q = format!("SELECT COUNT(*), COALESCE(SUM(CRC32(CONCAT(id, ':', v))), 0) FROM {t}");
    for attempt in 0..300 {
        match c.query_first::<(u64, u64), _>(&q).await {
            Ok(Some(r)) => return r,
            Err(e)
                if attempt < 299
                    && matches!(code(&e), Some(39110 | 39502 | 39424 | 1213 | 1205) | None) =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if code(&e).is_none()
                    && let Ok(n) = Conn::new(opts.clone()).await
                {
                    *c = n;
                }
            }
            other => panic!("{q}: {other:?}"),
        }
    }
    unreachable!()
}

async fn fresh_db(env: &Env, db: &str) {
    let opts = env.opts(1, None, false);
    let mut c = env.conn(1, None, false).await;
    run(&mut c, &opts, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run(&mut c, &opts, &format!("CREATE DATABASE {db}")).await;
}

/// Waits up to 60 s for `object`'s map on every gateway to be `reference`
/// (or not); the map entries, by gateway.
async fn await_maps(env: &Env, tenant: u64, object: u64, reference: bool) -> Vec<Value> {
    let t0 = Instant::now();
    loop {
        let mut seen = Vec::new();
        for n in 1..=3u64 {
            let m = env.maps(n, tenant).await;
            let e = m.get(&object).cloned().unwrap_or(Value::Null);
            if (e["reference"] == true) == reference {
                seen.push(e);
            }
        }
        if seen.len() == 3 {
            return seen;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "object {object}'s maps aren't reference={reference} on every gateway"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 (pd_7's stack) and a tenant"]
async fn ref_1_two_tables_share_the_reference_unit_and_off_puts_rows_back() {
    let env = env().await;
    env.finalize().await;
    let tenant = env.tenant_id().await;
    let db = "reference_live_1";
    fresh_db(&env, db).await;
    let o1 = env.opts(1, Some(db), false);
    let mut c1 = env.conn(1, Some(db), false).await;
    let start = env.last_object(tenant).await;
    // One made by CREATE on 3306.
    run(
        &mut c1,
        &o1,
        "CREATE TABLE country (id INT PRIMARY KEY, v VARCHAR(40)) REFERENCE",
    )
    .await;
    run(
        &mut c1,
        &o1,
        "INSERT INTO country VALUES (1, 'in'), (2, 'us'), (3, 'de')",
    )
    .await;
    // One made by ALTER on 3307, over 1,000 rows.
    run(
        &mut c1,
        &o1,
        "CREATE TABLE rates (id INT PRIMARY KEY, v INT)",
    )
    .await;
    for chunk in 0..10 {
        let vals: Vec<String> = (0..100)
            .map(|i| {
                let id = chunk * 100 + i;
                format!("({id}, {})", id * 7 % 1_000)
            })
            .collect();
        run(
            &mut c1,
            &o1,
            &format!("INSERT INTO rates VALUES {}", vals.join(",")),
        )
        .await;
    }
    let before = sum(&mut c1, &o1, "rates").await;
    assert_eq!(before.0, 1_000);
    let oc = env.newest(tenant, true, start).await;
    let or = env.newest(tenant, false, oc).await;
    println!("ref: country is object {oc}, rates {or}");
    let o2m = env.opts(2, Some(db), true);
    let mut c2m = env.conn(2, Some(db), true).await;
    let t0 = Instant::now();
    run(&mut c2m, &o2m, "ALTER TABLE rates REFERENCE = ON").await;
    println!(
        "ref: ALTER ... REFERENCE = ON answered in {:?}",
        t0.elapsed()
    );
    let mc = await_maps(&env, tenant, oc, true).await;
    let mr = await_maps(&env, tenant, or, true).await;
    let r = reference_unit(tenant).unwrap().0;
    for m in mc.iter().chain(&mr) {
        let shards = m["map"].as_array().unwrap();
        assert_eq!(shards.len(), 1, "{m}");
        assert_eq!(
            shards[0]["shard"].as_u64(),
            Some(u64::from(REFERENCE_SHARD)),
            "{m}"
        );
        assert_eq!(shards[0]["unit"].as_u64(), Some(r), "{m}");
    }
    // One unit, neither the tenant's own nor a split shard's.
    let ru = sprig_engine::UnitId(r);
    assert!(is_reference_unit(ru));
    assert_ne!(r, tenant);
    assert_eq!(shard_of_unit(ru), Some((tenant, REFERENCE_SHARD)));
    let units = env.units().await;
    let holders: BTreeSet<u64> = units
        .iter()
        .filter(|(_, us)| us.iter().any(|(u, _)| *u == r))
        .map(|(n, _)| *n)
        .collect();
    assert!(
        !holders.is_empty(),
        "no gateway reports unit {r}: {units:?}"
    );
    let leaders: usize = units
        .values()
        .map(|us| us.iter().filter(|(u, l)| *u == r && *l).count())
        .sum();
    assert_eq!(leaders, 1, "unit {r} led once: {units:?}");
    // With shards placed on their own the unit has a descriptor, marked;
    // otherwise it follows the tenant's.
    match sprig_catalog::units::read_unit(env.dc.as_ref(), tenant, r)
        .await
        .unwrap()
    {
        Some(desc) if desc.unit == r => {
            assert!(desc.reference && desc.with_tenant, "{desc:?}");
        }
        other => println!("ref: unit {r} follows its tenant's descriptor ({other:?})"),
    }
    println!("ref: reference unit {r} held on {holders:?}");
    // Never shown, on either port.
    for maria in [false, true] {
        let mut c = env.conn(3, Some(db), maria).await;
        for t in ["country", "rates"] {
            let row: Row = c
                .query_first(format!("SHOW CREATE TABLE {t}"))
                .await
                .unwrap()
                .unwrap();
            let text: String = row.get(1).unwrap();
            assert!(!text.to_uppercase().contains("REFERENCE"), "{text}");
        }
    }
    // Every gateway reads the same rows.
    for n in 1..=3u64 {
        let o = env.opts(n, Some(db), false);
        let mut c = env.conn(n, Some(db), false).await;
        assert_eq!(sum(&mut c, &o, "rates").await, before, "gw{n}");
        let k: u64 = c
            .query_first("SELECT COUNT(*) FROM country")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(k, 3, "gw{n}");
    }
    // Writes after the move land, and read back everywhere.
    run(&mut c1, &o1, "UPDATE rates SET v = v + 1 WHERE id < 10").await;
    let moved = sum(&mut c1, &o1, "rates").await;
    assert_ne!(moved, before);
    // OFF puts the rows back home, all of them.
    run(&mut c2m, &o2m, "ALTER TABLE rates REFERENCE = OFF").await;
    await_maps(&env, tenant, or, false).await;
    for n in 1..=3u64 {
        let o = env.opts(n, Some(db), true);
        let mut c = env.conn(n, Some(db), true).await;
        assert_eq!(sum(&mut c, &o, "rates").await, moved, "gw{n} after OFF");
    }
    // Country stays.
    let mc = await_maps(&env, tenant, oc, true).await;
    assert_eq!(mc.len(), 3);
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 (pd_7's stack) and a tenant"]
async fn ref_2_foreign_keys_and_size_are_checked() {
    let env = env().await;
    env.finalize().await;
    let db = "reference_live_2";
    fresh_db(&env, db).await;
    let o = env.opts(1, Some(db), false);
    let mut c = env.conn(1, Some(db), false).await;
    run(
        &mut c,
        &o,
        "CREATE TABLE country (id INT PRIMARY KEY, v INT) REFERENCE",
    )
    .await;
    run(&mut c, &o, "CREATE TABLE plain (id INT PRIMARY KEY, v INT)").await;
    // A reference child of a reference parent.
    run(
        &mut c,
        &o,
        "CREATE TABLE city (id INT PRIMARY KEY, cid INT, KEY (cid), FOREIGN KEY (cid) REFERENCES country (id)) REFERENCE",
    )
    .await;
    // A reference child of a plain parent: at CREATE, and at ALTER ON.
    let (n, m) = refused(
        &mut c,
        "CREATE TABLE bad (id INT PRIMARY KEY, pid INT, KEY (pid), CONSTRAINT fk_bad FOREIGN KEY (pid) REFERENCES plain (id)) REFERENCE",
    )
    .await;
    assert_eq!(n, 39471, "{m}");
    assert!(
        m.contains("'fk_bad' to 'plain', which isn't a reference table"),
        "{m}"
    );
    run(
        &mut c,
        &o,
        "CREATE TABLE kid (id INT PRIMARY KEY, pid INT, KEY (pid), CONSTRAINT fk_kid FOREIGN KEY (pid) REFERENCES plain (id))",
    )
    .await;
    let (n, m) = refused(&mut c, "ALTER TABLE kid REFERENCE = ON").await;
    assert_eq!(n, 39471, "{m}");
    assert!(m.contains("'fk_kid' to 'plain'"), "{m}");
    // A plain child of a reference parent is fine.
    run(
        &mut c,
        &o,
        "CREATE TABLE shop (id INT PRIMARY KEY, cid INT, KEY (cid), FOREIGN KEY (cid) REFERENCES country (id))",
    )
    .await;
    // OFF on a parent with a reference child.
    let (n, m) = refused(&mut c, "ALTER TABLE country REFERENCE = OFF").await;
    assert_eq!(n, 39471, "{m}");
    assert!(
        m.contains("reference table 'city' has a foreign key to it"),
        "{m}"
    );
    // With other changes.
    let (n, m) = refused(&mut c, "ALTER TABLE plain REFERENCE = ON, ADD COLUMN w INT").await;
    assert_eq!(n, 39960, "{m}");
    // REFERENCE with SHARDS.
    let (n, m) = refused(
        &mut c,
        "CREATE TABLE s4 (id INT PRIMARY KEY) REFERENCE SHARDS = 4",
    )
    .await;
    assert_eq!(n, 39471, "{m}");
    // The size limit at ON, for the tenant.
    let tname = env.tenant.clone();
    set_setting("sharding.reference_max_mb", "1", &format!("tenant:{tname}"));
    tokio::time::sleep(Duration::from_secs(3)).await;
    run(
        &mut c,
        &o,
        "CREATE TABLE big (id INT PRIMARY KEY, v INT, pad VARCHAR(1000))",
    )
    .await;
    for chunk in 0..30 {
        let vals: Vec<String> = (0..100)
            .map(|i| format!("({}, {i}, REPEAT('x', 900))", chunk * 100 + i))
            .collect();
        run(
            &mut c,
            &o,
            &format!("INSERT INTO big VALUES {}", vals.join(",")),
        )
        .await;
    }
    let (n, m) = refused(&mut c, "ALTER TABLE big REFERENCE = ON").await;
    set_setting(
        "sharding.reference_max_mb",
        "64",
        &format!("tenant:{tname}"),
    );
    assert_eq!(n, 39471, "{m}");
    assert!(m.contains("sharding.reference_max_mb (1 MB)"), "{m}");
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 (pd_7's stack) and a tenant; kills a gateway"]
async fn ref_3_a_transaction_across_units_commits_whole() {
    let env = env().await;
    env.finalize().await;
    let tenant = env.tenant_id().await;
    let db = "reference_live_3";
    fresh_db(&env, db).await;
    let o = env.opts(1, Some(db), false);
    let mut c = env.conn(1, Some(db), false).await;
    let start = env.last_object(tenant).await;
    run(
        &mut c,
        &o,
        "CREATE TABLE r (id INT PRIMARY KEY, v INT) REFERENCE",
    )
    .await;
    run(&mut c, &o, "CREATE TABLE p (id INT PRIMARY KEY, v INT)").await;
    let or = env.newest(tenant, true, start).await;
    await_maps(&env, tenant, or, true).await;
    for i in 0..200u64 {
        let mut tries = 0;
        while let Err(e) = txn(&mut c, i).await {
            let _ = c.query_drop("ROLLBACK").await;
            tries += 1;
            assert!(
                tries < 100 && matches!(code(&e), Some(39110 | 39502 | 39424 | 1213 | 1205)),
                "transaction {i}: {e}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    // The reference unit's leader goes in the middle of 20 more, written
    // from another gateway.
    let r = reference_unit(tenant).unwrap().0;
    let leader = env
        .units()
        .await
        .into_iter()
        .find(|(_, us)| us.iter().any(|(u, l)| *u == r && *l))
        .map(|(n, _)| n)
        .expect("the reference unit's leader");
    let from = if leader == 1 { 2 } else { 1 };
    println!("ref: unit {r} led on gw{leader}; writing from gw{from}");
    let mut w = env.conn(from, Some(db), false).await;
    let mut failed = 0u32;
    for i in 200..220u64 {
        if i == 210 {
            assert!(stack(&["kill", &format!("gw{leader}")]), "kill gw{leader}");
        }
        // A transaction cut by the kill is either committed or not: retried
        // only when it isn't (its id is free in both tables).
        if let Err(e) = txn(&mut w, i).await {
            failed += 1;
            println!("ref: transaction {i} failed: {e}");
            let _ = w.query_drop("ROLLBACK").await;
            if code(&e).is_none() {
                w = env.conn(from, Some(db), false).await;
            }
        }
    }
    assert!(
        stack(&["start", &format!("gw{leader}")]),
        "start gw{leader}"
    );
    // Both tables agree, row for row, from every gateway.
    let q = "SELECT r.id, p.id FROM r LEFT JOIN p ON p.id = r.id \
             UNION SELECT r.id, p.id FROM p LEFT JOIN r ON r.id = p.id";
    for n in [from, leader] {
        let mut c = env.conn(n, Some(db), false).await;
        let rows: Vec<(Option<u64>, Option<u64>)> = loop {
            match c.query(q).await {
                Ok(v) => break v,
                Err(e) if matches!(code(&e), Some(39110 | 39502 | 39424) | None) => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    if code(&e).is_none() {
                        c = env.conn(n, Some(db), false).await;
                    }
                }
                Err(e) => panic!("{q}: {e}"),
            }
        };
        let torn: Vec<_> = rows.iter().filter(|(a, b)| a != b).collect();
        assert!(torn.is_empty(), "gw{n}: rows in one table only: {torn:?}");
        assert!(rows.len() >= 200, "gw{n}: {} rows", rows.len());
        println!(
            "ref: gw{n} reads {} rows in both tables ({failed} transactions failed)",
            rows.len()
        );
    }
}
