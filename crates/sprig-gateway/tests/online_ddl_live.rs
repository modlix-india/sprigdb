//! Online schema changes of engine tables through a live gateway (N2 M16).
//!
//! - A drop moves the indexes it removes out through F1's states first
//!   (SE1664): `DROP INDEX`, and `DROP COLUMN` taking the indexes whose
//!   every column it drops, leave `public` for `write_only`, then
//!   `delete_only`, each one catalog version behind the barrier, then go.
//!   What the client sees is unchanged; a drop that fails (here 1090, the
//!   last column) puts its indexes back as they were, and leaves no job
//!   behind (the table takes the next change).
//!
//! - An index on a split table is built shard by shard (SE1666): each
//!   source shard read on its own leader at a snapshot of its own, the
//!   entries sent to the leaders of the shards their keys route to, while
//!   clients write through another gateway (no client statement fails).
//!   The index then answers as a table scan does; a unique index over
//!   duplicate values fails with 1062 and leaves nothing behind. Needs
//!   three gateways with placement on, else it skips; with the default
//!   shard leaders (`home`, SE1614) and with them spread
//!   (`SPRIGDB_ENGINE_SHARD_LEADERS=spread`). Spread too, the change's
//!   first try isn't refused with 39110: the table's META keys stay in the
//!   tenant's unit (SE1672 (a)).
//!
//! - A rewriting column change (`MODIFY pad CHAR(40)`, a narrowing) is built online
//!   as the table's next row generation (SE1665) while another gateway
//!   writes: no client write fails or is told 1412; a change whose rows
//!   don't fit answers 1265 and leaves nothing behind.
//!
//! - Outside strict mode a rewrite is built online too (SE2058): the client
//!   gets the copy's answer, `Records: n  Duplicates: 0  Warnings: w`, the
//!   first 64 warnings in the table's key order and the count of all.
//!
//! - Around a rewrite's switch, a gateway a catalog version behind never
//!   reads the old generation, nor overwrites what the new definition wrote
//!   (SE2002): counters incremented and read back through gateways 2 and 3
//!   in turn, through three rewrites, never read back less than their
//!   owner counted, and end at their counts (1412 is a retry). With
//!   sessions on the gateway they reach (`SPRIGDB_ENGINE_SESSIONS_ANYWHERE`,
//!   M13) the gateways run the statements themselves; without, they hand
//!   them to the tenant's leader and the test checks the forwarded path.
//!
//! Runs on the stack of `tools/live/stack.sh` (one gateway is enough for
//! the drops; three exercise the barrier across nodes, and the split
//! table's build):
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true \
//!   [SPRIGDB_ENGINE_SHARD_LEADERS=spread] tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test online_ddl_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::many_single_char_names,
    clippy::format_push_string,
    missing_docs
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn var(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("live test run without {name}: see tools/live/README.md"))
}

async fn connect(addr_var: &str) -> Conn {
    let addr = var(addr_var);
    let (host, port) = addr.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(o).await.expect("login")
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// Whether `e` is a refusal a client retries: 39110 (the data's unit is led
/// elsewhere: with shard leaders spread a write pulls them home and is
/// retried, SE1600), 39424 (a cutover moved rows the transaction had
/// locked, SE2140), 1213, 1205, 39470 (a split of the table is still
/// finishing) or 39071 (an earlier attempt's schema change is still being
/// finished or rolled back).
fn retryable(e: &mysql_async::Error) -> bool {
    matches!(e, mysql_async::Error::Server(s) if matches!(s.code, 39110 | 39424 | 1213 | 1205 | 39470 | 39071))
}

/// [`must`], retrying retryable refusals for up to two minutes; the
/// statement's answer.
async fn must_retrying(c: &mut Conn, q: &str) -> std::result::Result<(), mysql_async::Error> {
    let t0 = Instant::now();
    loop {
        match c.query_drop(q).await {
            Err(e) if retryable(&e) && t0.elapsed() < Duration::from_secs(120) => {
                println!("{q}: refused as retryable, again: {e}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            r => return r,
        }
    }
}

/// `SHOW INDEX` of `t`: (key name, column, ignored) per row (MariaDB's
/// `Ignored` column).
async fn indexes(c: &mut Conn, t: &str) -> Vec<(String, String, String)> {
    let rows: Vec<Row> = c.query(format!("SHOW INDEX FROM {t}")).await.unwrap();
    rows.into_iter()
        .map(|r| {
            let key: String = r.get("Key_name").unwrap();
            let col: String = r.get("Column_name").unwrap();
            let ig: String = r.get("Ignored").unwrap_or_default();
            (key, col, ig)
        })
        .collect()
}

async fn create_text(c: &mut Conn, t: &str) -> String {
    let row: Row = c
        .query_first(format!("SHOW CREATE TABLE {t}"))
        .await
        .unwrap()
        .unwrap();
    row.get::<String, _>(1).unwrap()
}

const DB: &str = "online_ddl_live";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn drops_move_their_indexes_out_through_the_states() {
    let mut c = connect("SPRIG_LIVE_GW1_MARIADB").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("USE {DB}")).await;
    must(
        &mut c,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, KEY ka (a), KEY kb (b), KEY kab (a, b))",
    )
    .await;
    for i in 0..200 {
        must(
            &mut c,
            &format!("INSERT INTO t VALUES ({i}, {}, {})", i % 7, i % 11),
        )
        .await;
    }

    // DROP INDEX.
    must(&mut c, "DROP INDEX ka ON t").await;
    let ix = indexes(&mut c, "t").await;
    assert!(!ix.iter().any(|(k, _, _)| k == "ka"), "{ix:?}");
    assert!(ix.iter().any(|(k, _, _)| k == "kb"), "{ix:?}");
    let n: Option<u64> = c
        .query_first("SELECT COUNT(*) FROM t WHERE a = 3")
        .await
        .unwrap();
    assert_eq!(n, Some(29));
    must(&mut c, "INSERT INTO t VALUES (500, 3, 1)").await;

    // DROP COLUMN: kb (only b) goes through the states; kab loses b.
    must(&mut c, "ALTER TABLE t DROP COLUMN b").await;
    let ix = indexes(&mut c, "t").await;
    assert!(!ix.iter().any(|(k, _, _)| k == "kb"), "{ix:?}");
    let kab: Vec<&String> = ix
        .iter()
        .filter(|(k, _, _)| k == "kab")
        .map(|(_, col, _)| col)
        .collect();
    assert_eq!(kab, vec!["a"], "{ix:?}");
    let n: Option<u64> = c
        .query_first("SELECT COUNT(*) FROM t FORCE INDEX (kab) WHERE a = 3")
        .await
        .unwrap();
    assert_eq!(n, Some(30));

    // A drop that fails puts its index back, public, with no state text.
    must(&mut c, "CREATE TABLE u (c INT, KEY kc (c))").await;
    must(&mut c, "INSERT INTO u VALUES (1), (2), (3)").await;
    let err = c
        .query_drop("ALTER TABLE u DROP COLUMN c")
        .await
        .expect_err("dropping the last column");
    let code = match &err {
        mysql_async::Error::Server(s) => s.code,
        _ => 0,
    };
    assert_eq!(code, 1090, "{err}");
    let ix = indexes(&mut c, "u").await;
    assert_eq!(
        ix,
        vec![("kc".to_owned(), "c".to_owned(), "NO".to_owned())],
        "{ix:?}"
    );
    let text = create_text(&mut c, "u").await;
    assert!(
        !text.contains("IGNORED") && !text.contains("sprig_state"),
        "{text}"
    );
    let n: Option<u64> = c
        .query_first("SELECT COUNT(*) FROM u FORCE INDEX (kc) WHERE c >= 2")
        .await
        .unwrap();
    assert_eq!(n, Some(2));
    // No job left behind: the table takes the next changes.
    must(&mut c, "ALTER TABLE u ADD INDEX kc2 (c)").await;
    must(&mut c, "ALTER TABLE u DROP INDEX kc, DROP INDEX kc2").await;
    assert!(indexes(&mut c, "u").await.is_empty());

    // An index the user ignored stays droppable (it starts in write_only).
    must(
        &mut c,
        "ALTER TABLE t ADD INDEX ki (a), ALTER INDEX kab IGNORED",
    )
    .await;
    must(&mut c, "ALTER TABLE t DROP INDEX kab").await;
    let ix = indexes(&mut c, "t").await;
    assert!(!ix.iter().any(|(k, _, _)| k == "kab"), "{ix:?}");

    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}

fn opt(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|s| !s.is_empty())
}

/// The live tenant's id, from the global directory.
async fn tenant_id(global: &dyn MetaStore, name: &str) -> u64 {
    let prefix = global.tier().key("tenants/").unwrap();
    let page = global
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
        if let Ok(r) = sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
            && r.body.name == name
        {
            return r.body.tenant_id;
        }
    }
    panic!("no tenant {name} in the directory");
}

async fn http_post(addr: &str, path: &str, body: &Value) -> (u16, Value) {
    let b = body.to_string();
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

async fn count(c: &mut Conn, q: &str) -> u64 {
    c.query_first::<u64, _>(q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .unwrap()
}

const SPLIT_DB: &str = "online_ddl_split";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: three gateways with placement on (shard leaders at home or spread), and a tenant; tools/live/README.md"]
async fn an_index_on_a_split_table_is_built_on_each_shards_leader() {
    let (Some(etcd), Some(gw3), Some(tenant_name)) = (
        opt("SPRIG_LIVE_ETCD"),
        opt("SPRIG_LIVE_GW3_MARIADB"),
        opt("SPRIG_LIVE_TENANT"),
    ) else {
        println!("skipped: needs SPRIG_LIVE_ETCD, SPRIG_LIVE_TENANT and three gateways");
        return;
    };
    let _ = gw3;
    let cfg = EtcdConfig::new(vec![etcd]);
    let dc_id = sprig_common::ids::DcId::new(opt("SPRIG_LIVE_DC").unwrap_or_else(|| "dc-a".into()))
        .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let tenant = tenant_id(global.as_ref(), &tenant_name).await;
    let home = sprig_catalog::units::read(dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant's unit descriptor")
        .home;
    let http = var(&format!("SPRIG_LIVE_GW{home}_HTTP"));
    let rows: u64 = opt("SPRIG_ONLINE_SPLIT_ROWS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(8_000);
    println!("tenant {tenant}, home node {home}, {rows} rows");

    let mut c = connect("SPRIG_LIVE_GW1_MARIADB").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {SPLIT_DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {SPLIT_DB}")).await;
    must(&mut c, &format!("USE {SPLIT_DB}")).await;
    must(
        &mut c,
        "CREATE TABLE big (id INT PRIMARY KEY, a INT, b INT, pad VARCHAR(400))",
    )
    .await;
    let pad = "p".repeat(300);
    let mut id = 0u64;
    while id < rows {
        let mut q = String::from("INSERT INTO big VALUES ");
        for i in id..(id + 200).min(rows) {
            if i > id {
                q.push(',');
            }
            q.push_str(&format!("({i}, {}, {}, '{pad}')", i % 97, i * 7));
        }
        must(&mut c, &q).await;
        id += 200;
    }
    // Split four ways out of the tenant's unit; the leaders spread.
    let (st, v) = http_post(
        &http,
        "/admin/v1/engine/shards:split",
        &json!({"tenant": tenant, "object": "largest", "ways": 4}),
    )
    .await;
    assert_eq!(st, 200, "split: {v}");
    let job = v["job"].as_u64().unwrap();
    let t0 = Instant::now();
    loop {
        let (_, l) = http_post(
            &http,
            "/admin/v1/engine/shards:list",
            &json!({"tenant": tenant}),
        )
        .await;
        let jobs = l["jobs"].as_array().cloned().unwrap_or_default();
        if jobs
            .iter()
            .filter(|j| j["job"].as_u64() == Some(job))
            .all(|j| j["phase"] == "retired")
            && !jobs.is_empty()
        {
            println!("split {job} cut over in {:?}", t0.elapsed());
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(600), "split: {l}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_secs(5)).await;

    // Clients write through gateway 2 throughout.
    let stop = Arc::new(AtomicBool::new(false));
    let (done, failed) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let writer = {
        let (stop, done, failed) = (Arc::clone(&stop), Arc::clone(&done), Arc::clone(&failed));
        tokio::spawn(async move {
            let mut w = connect("SPRIG_LIVE_GW2_MARIADB").await;
            w.query_drop(format!("USE {SPLIT_DB}")).await.unwrap();
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let id = 1_000_000 + n;
                let q = if n.is_multiple_of(2) {
                    format!("INSERT INTO big VALUES ({id}, {}, {}, 'w')", n % 97, id * 7)
                } else {
                    format!("UPDATE big SET a = {} WHERE id = {}", n % 89, n * 13 % 8000)
                };
                match w.query_drop(&q).await {
                    Ok(()) => done.fetch_add(1, Ordering::Relaxed),
                    // Retried as clients do (SE1600): not a failure.
                    Err(e) if retryable(&e) => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                    Err(e) => {
                        println!("client write failed: {q}: {e}");
                        failed.fetch_add(1, Ordering::Relaxed)
                    }
                };
                n += 1;
            }
        })
    };
    let t1 = Instant::now();
    // The table's META keys stay in the tenant's unit (SE1672 (a)): with
    // its shards led anywhere, the change's own writes go to the home, so
    // its first try isn't refused with 39110.
    let q = "ALTER TABLE big ADD INDEX ka (a), ADD UNIQUE INDEX ub (b)";
    match c.query_drop(q).await {
        Ok(()) => {}
        Err(mysql_async::Error::Server(s)) if s.code == 39110 => {
            panic!("{q}: refused on its first try (SE1672): {}", s.message)
        }
        Err(e) if retryable(&e) => {
            println!("{q}: refused as retryable, again: {e}");
            must_retrying(&mut c, q)
                .await
                .unwrap_or_else(|e| panic!("ADD INDEX ka, UNIQUE ub: {e}"));
        }
        Err(e) => panic!("ADD INDEX ka, UNIQUE ub: {e}"),
    }
    println!("ADD INDEX ka, UNIQUE ub: {:?}", t1.elapsed());
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::Relaxed);
    writer.await.unwrap();
    println!(
        "client writes during the build: {} done, {} failed",
        done.load(Ordering::Relaxed),
        failed.load(Ordering::Relaxed)
    );
    assert_eq!(failed.load(Ordering::Relaxed), 0, "client writes failed");

    // The indexes answer as the table does.
    let total = count(&mut c, "SELECT COUNT(*) FROM big IGNORE INDEX (ka, ub)").await;
    assert_eq!(
        count(
            &mut c,
            "SELECT COUNT(*) FROM big FORCE INDEX (ub) WHERE b >= 0"
        )
        .await,
        total
    );
    for a in [0, 1, 13, 50, 88, 96] {
        let by_index = count(
            &mut c,
            &format!("SELECT COUNT(*) FROM big FORCE INDEX (ka) WHERE a = {a}"),
        )
        .await;
        let by_scan = count(
            &mut c,
            &format!("SELECT COUNT(*) FROM big IGNORE INDEX (ka) WHERE a = {a}"),
        )
        .await;
        assert_eq!(by_index, by_scan, "a = {a}");
    }
    let ix = indexes(&mut c, "big").await;
    assert!(
        ix.iter().any(|(k, _, ig)| k == "ka" && ig == "NO"),
        "{ix:?}"
    );
    // A unique index over duplicates fails and leaves nothing behind.
    let err = must_retrying(&mut c, "ALTER TABLE big ADD UNIQUE INDEX ua (a)")
        .await
        .expect_err("a has duplicates");
    let code = match &err {
        mysql_async::Error::Server(s) => s.code,
        _ => 0,
    };
    assert_eq!(code, 1062, "{err}");
    let ix = indexes(&mut c, "big").await;
    assert!(!ix.iter().any(|(k, _, _)| k == "ua"), "{ix:?}");
    must_retrying(&mut c, "ALTER TABLE big ADD INDEX kb2 (b)")
        .await
        .unwrap_or_else(|e| panic!("ADD INDEX kb2: {e}"));
    must_retrying(&mut c, &format!("DROP DATABASE {SPLIT_DB}"))
        .await
        .unwrap_or_else(|e| panic!("DROP DATABASE: {e}"));
}

const REWRITE_DB: &str = "online_ddl_rewrite";

/// A rewriting column change built online as the table's next row
/// generation (N2 M16 step 5b, SE1665) while another gateway writes (one
/// gateway: the same one): no client write fails, none is told 1412, the
/// rows and an index answer as before, under the new type. A change whose
/// rows don't fit fails with the copy's error (1265) and leaves nothing
/// behind: the table takes the next change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn a_rewrite_builds_the_next_generation_while_clients_write() {
    let rows: u64 = opt("SPRIG_ONLINE_REWRITE_ROWS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(6_000);
    let mut c = connect("SPRIG_LIVE_GW1_MARIADB").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {REWRITE_DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {REWRITE_DB}")).await;
    must(&mut c, &format!("USE {REWRITE_DB}")).await;
    must(
        &mut c,
        "CREATE TABLE rw (id INT PRIMARY KEY, a INT, pad CHAR(60) NOT NULL DEFAULT '', KEY ka (a))",
    )
    .await;
    let mut id = 0u64;
    while id < rows {
        let mut q = String::from("INSERT INTO rw VALUES ");
        for i in id..(id + 200).min(rows) {
            if i > id {
                q.push(',');
            }
            q.push_str(&format!("({i}, {}, 'p{i}')", i % 97));
        }
        must(&mut c, &q).await;
        id += 200;
    }
    let other = if opt("SPRIG_LIVE_GW2_MARIADB").is_some() {
        "SPRIG_LIVE_GW2_MARIADB"
    } else {
        "SPRIG_LIVE_GW1_MARIADB"
    };
    let stop = Arc::new(AtomicBool::new(false));
    let (done, failed, changed) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let writer = {
        let (stop, done, failed, changed) = (
            Arc::clone(&stop),
            Arc::clone(&done),
            Arc::clone(&failed),
            Arc::clone(&changed),
        );
        tokio::spawn(async move {
            let mut w = connect(other).await;
            w.query_drop(format!("USE {REWRITE_DB}")).await.unwrap();
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let q = match n % 3 {
                    0 => format!(
                        "INSERT INTO rw VALUES ({}, {}, 'w{n}')",
                        1_000_000 + n,
                        n % 97
                    ),
                    1 => format!(
                        "UPDATE rw SET pad = 'u{n}', a = {} WHERE id = {}",
                        n % 89,
                        n * 13 % rows
                    ),
                    _ => format!("DELETE FROM rw WHERE id = {}", 1_000_000 + n - 2),
                };
                match w.query_drop(&q).await {
                    Ok(()) => done.fetch_add(1, Ordering::Relaxed),
                    Err(mysql_async::Error::Server(s)) if s.code == 1412 => {
                        println!("client write told 1412: {q}");
                        changed.fetch_add(1, Ordering::Relaxed)
                    }
                    Err(e) if retryable(&e) => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                    Err(e) => {
                        println!("client write failed: {q}: {e}");
                        failed.fetch_add(1, Ordering::Relaxed)
                    }
                };
                n += 1;
            }
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let t = Instant::now();
    // A narrowing: every row is rewritten (CHAR(60) to VARCHAR reads
    // through, so it would rewrite nothing).
    must_retrying(
        &mut c,
        "ALTER TABLE rw MODIFY pad CHAR(40) NOT NULL DEFAULT ''",
    )
    .await
    .unwrap_or_else(|e| panic!("MODIFY pad CHAR(40): {e}"));
    println!("MODIFY pad CHAR(40): {:?}", t.elapsed());
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::Relaxed);
    writer.await.unwrap();
    println!(
        "client writes during the rewrite: {} done, {} failed, {} told 1412",
        done.load(Ordering::Relaxed),
        failed.load(Ordering::Relaxed),
        changed.load(Ordering::Relaxed)
    );
    assert_eq!(failed.load(Ordering::Relaxed), 0, "client writes failed");
    assert_eq!(
        changed.load(Ordering::Relaxed),
        0,
        "client writes told 1412"
    );
    let text = create_text(&mut c, "rw").await;
    assert!(text.contains("char(40)"), "{text}");
    assert!(!text.contains("sprig_state"), "{text}");
    // The rows and the index answer alike.
    let by_scan: (u64, u64) = c
        .query_first(
            "SELECT COUNT(*), SUM(CRC32(CONCAT(id, ':', a, ':', pad))) FROM rw IGNORE INDEX (ka)",
        )
        .await
        .unwrap()
        .unwrap();
    let by_index: (u64, u64) = c
        .query_first("SELECT COUNT(*), SUM(CRC32(CONCAT(id, ':', a, ':', pad))) FROM rw FORCE INDEX (ka) WHERE a >= 0")
        .await
        .unwrap()
        .unwrap();
    println!("rows {by_scan:?} by a scan, {by_index:?} through ka");
    assert_eq!(by_scan, by_index);
    assert!(by_scan.0 >= rows);
    // Rows that don't fit: the copy's error, and nothing behind.
    let err = must_retrying(
        &mut c,
        "ALTER TABLE rw MODIFY pad CHAR(3) NOT NULL DEFAULT ''",
    )
    .await
    .expect_err("pads longer than three characters");
    let code = match &err {
        mysql_async::Error::Server(s) => s.code,
        _ => 0,
    };
    assert_eq!(code, 1265, "{err}");
    let text = create_text(&mut c, "rw").await;
    assert!(text.contains("char(40)"), "{text}");
    let again: (u64, u64) = c
        .query_first("SELECT COUNT(*), SUM(CRC32(CONCAT(id, ':', a, ':', pad))) FROM rw")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(again, by_scan);
    must_retrying(&mut c, "ALTER TABLE rw ADD INDEX kp (pad)")
        .await
        .unwrap_or_else(|e| panic!("ADD INDEX kp after the failed rewrite: {e}"));
    must_retrying(&mut c, &format!("DROP DATABASE {REWRITE_DB}"))
        .await
        .unwrap_or_else(|e| panic!("DROP DATABASE: {e}"));
}

const NON_STRICT_DB: &str = "online_ddl_nonstrict";

/// SE2058: a narrowing in a session without strict mode is built online as
/// the table's next row generation (its job shows in `SPRIG_DDL_JOBS`), on
/// a table split four ways when there are three gateways. The client gets
/// what the one-node copy answered: every row converted (cut to the new
/// width), `Records: n  Duplicates: 0  Warnings: w` with `w` the rows that
/// were cut, `SHOW COUNT(*) WARNINGS` `w`, and the first 64 warnings (1265,
/// in the table's key order; unsplit, each names its row).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn a_non_strict_rewrite_warns_as_the_copy_does() {
    let rows: u64 = 4_000;
    let mut c = connect("SPRIG_LIVE_GW1_MARIADB").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {NON_STRICT_DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {NON_STRICT_DB}")).await;
    must(&mut c, &format!("USE {NON_STRICT_DB}")).await;
    must(
        &mut c,
        "CREATE TABLE nsr (id INT PRIMARY KEY, pad VARCHAR(40) NOT NULL)",
    )
    .await;
    let mut id = 0u64;
    while id < rows {
        let mut q = String::from("INSERT INTO nsr VALUES ");
        for i in id..(id + 200).min(rows) {
            if i > id {
                q.push(',');
            }
            if i % 10 == 0 {
                q.push_str(&format!("({i}, 'long value number {i}')"));
            } else {
                q.push_str(&format!("({i}, 'v{i}')"));
            }
        }
        must(&mut c, &q).await;
        id += 200;
    }
    let cut = rows / 10;
    // Split four ways with three gateways (the shards' leaders as the stack
    // places them).
    let split = if let (Some(etcd), Some(_), Some(tenant_name)) = (
        opt("SPRIG_LIVE_ETCD"),
        opt("SPRIG_LIVE_GW3_MARIADB"),
        opt("SPRIG_LIVE_TENANT"),
    ) {
        let cfg = EtcdConfig::new(vec![etcd]);
        let dc_id =
            sprig_common::ids::DcId::new(opt("SPRIG_LIVE_DC").unwrap_or_else(|| "dc-a".into()))
                .unwrap();
        let global: Arc<dyn MetaStore> =
            Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
        let dc: Arc<dyn MetaStore> =
            Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
        let tenant = tenant_id(global.as_ref(), &tenant_name).await;
        let home = sprig_catalog::units::read(dc.as_ref(), tenant)
            .await
            .unwrap()
            .expect("the tenant's unit descriptor")
            .home;
        let http = var(&format!("SPRIG_LIVE_GW{home}_HTTP"));
        let t0 = Instant::now();
        let (st, v) = loop {
            let (st, v) = http_post(
                &http,
                "/admin/v1/engine/shards:split",
                &json!({"tenant": tenant, "object": "largest", "ways": 4}),
            )
            .await;
            if st == 200 || t0.elapsed() > Duration::from_secs(60) || v["retryable"] != true {
                break (st, v);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        assert_eq!(st, 200, "split: {v}");
        let job = v["job"].as_u64().unwrap();
        loop {
            let (_, l) = http_post(
                &http,
                "/admin/v1/engine/shards:list",
                &json!({"tenant": tenant}),
            )
            .await;
            let jobs = l["jobs"].as_array().cloned().unwrap_or_default();
            if !jobs.is_empty()
                && jobs
                    .iter()
                    .filter(|j| j["job"].as_u64() == Some(job))
                    .all(|j| j["phase"] == "retired")
            {
                break;
            }
            assert!(t0.elapsed() < Duration::from_secs(600), "split: {l}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        println!("split four ways in {:?}", t0.elapsed());
        true
    } else {
        println!("one gateway: the table stays whole");
        false
    };
    // The change's job, watched from another session. A rewrite the engine
    // doesn't prepare (the one-node copy) shows its job only before
    // `write_only`, so a prepared one is a rewrite job in `write_only` or
    // `backfill`.
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(AtomicBool::new(false));
    let watcher = {
        let (stop, seen) = (Arc::clone(&stop), Arc::clone(&seen));
        tokio::spawn(async move {
            let mut w = connect("SPRIG_LIVE_GW1_MARIADB").await;
            while !stop.load(Ordering::Relaxed) {
                let jobs: Vec<(String, Option<String>)> = w
                    .query(format!(
                        "SELECT KIND, STATE FROM information_schema.SPRIG_DDL_JOBS \
                         WHERE TABLE_SCHEMA = '{NON_STRICT_DB}' AND TABLE_NAME = 'nsr'"
                    ))
                    .await
                    .unwrap_or_default();
                if jobs.iter().any(|(k, st)| {
                    k == "rewrite" && matches!(st.as_deref(), Some("write_only" | "backfill"))
                }) {
                    seen.store(true, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    must(&mut c, "SET SESSION sql_mode = ''").await;
    let q = "ALTER TABLE nsr MODIFY pad VARCHAR(8) NOT NULL";
    must_retrying(&mut c, q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"));
    let (info, warnings, affected) = (c.info().into_owned(), c.get_warnings(), c.affected_rows());
    println!("{q}: affected {affected}, {warnings} warnings, info {info:?}");
    stop.store(true, Ordering::Relaxed);
    watcher.await.unwrap();
    assert!(
        seen.load(Ordering::Relaxed),
        "the change wasn't built online (no rewrite job seen)"
    );
    assert_eq!(
        info,
        format!("Records: {rows}  Duplicates: 0  Warnings: {cut}")
    );
    assert_eq!(u64::from(warnings), cut);
    assert_eq!(affected, rows);
    let count: Option<u64> = c.query_first("SHOW COUNT(*) WARNINGS").await.unwrap();
    assert_eq!(count, Some(cut));
    let listed: Vec<(String, u32, String)> = c.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(listed.len(), 64);
    for (i, (level, code, message)) in listed.iter().enumerate() {
        assert_eq!((level.as_str(), *code), ("Warning", 1265), "{message}");
        assert!(
            message.starts_with("Data truncated for column 'pad' at row "),
            "{message}"
        );
        if !split {
            // Unsplit: row `10 i + 1` of the table, as the copy numbers them.
            assert_eq!(
                *message,
                format!("Data truncated for column 'pad' at row {}", 10 * i + 1)
            );
        }
    }
    let (all, cut_rows): (u64, u64) = c
        .query_first("SELECT COUNT(*), SUM(pad = 'long val') FROM nsr")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((all, cut_rows), (rows, cut));
    let text = create_text(&mut c, "nsr").await;
    assert!(text.contains("varchar(8)"), "{text}");
    must(&mut c, "SET SESSION sql_mode = DEFAULT").await;
    must_retrying(&mut c, &format!("DROP DATABASE {NON_STRICT_DB}"))
        .await
        .unwrap_or_else(|e| panic!("DROP DATABASE: {e}"));
}

const BEHIND_DB: &str = "online_ddl_behind";

/// What the counter clients saw: increments done, read-backs short of the
/// count (stale), 1412s retried, other failures.
#[derive(Debug, Default)]
struct Counted {
    incremented: AtomicU64,
    stale: AtomicU64,
    told_1412: AtomicU64,
    failed: AtomicU64,
}

/// One statement through `c`, retried on the refusals a client retries
/// and on 1412 (counted); `None` after another error (counted).
async fn counted_query(c: &mut Conn, q: &str, seen: &Counted) -> Option<Vec<Row>> {
    loop {
        match c.query::<Row, _>(q).await {
            Ok(rows) => return Some(rows),
            Err(mysql_async::Error::Server(s)) if s.code == 1412 => {
                seen.told_1412.fetch_add(1, Ordering::Relaxed);
            }
            Err(mysql_async::Error::Server(s)) if matches!(s.code, 1020 | 1213 | 1205 | 39110) => {}
            Err(e) => {
                println!("counter client: {q}: {e}");
                seen.failed.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// SE2002: a gateway one catalog version behind a rewrite's switch neither
/// reads the old generation nor overwrites rows the new definition wrote.
/// Clients each own counters; each increment goes through one of gateways
/// 2 and 3 and is read back through the other at once, while gateway 1
/// rewrites the table three times. No read-back is short of the owner's
/// count, and every counter ends at it (no lost increment). Needs three
/// gateways (else it skips).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs three gateways (SPRIG_LIVE_GW{1,2,3}_MARIADB), SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn a_gateway_behind_a_rewrites_switch_never_reads_the_old_generation() {
    if opt("SPRIG_LIVE_GW2_MARIADB").is_none() || opt("SPRIG_LIVE_GW3_MARIADB").is_none() {
        println!("skipped: needs three gateways");
        return;
    }
    let rows: u64 = opt("SPRIG_BEHIND_ROWS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(4_000);
    let clients: u64 = 6;
    let mut c = connect("SPRIG_LIVE_GW1_MARIADB").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {BEHIND_DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {BEHIND_DB}")).await;
    must(&mut c, &format!("USE {BEHIND_DB}")).await;
    must(
        &mut c,
        "CREATE TABLE cnt (id INT PRIMARY KEY, n INT NOT NULL, pad CHAR(60) NOT NULL DEFAULT '')",
    )
    .await;
    let mut id = 0u64;
    while id < rows {
        let mut q = String::from("INSERT INTO cnt VALUES ");
        for i in id..(id + 500).min(rows) {
            if i > id {
                q.push(',');
            }
            q.push_str(&format!("({i}, 0, 'p{i}')"));
        }
        must(&mut c, &q).await;
        id += 500;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(Counted::default());
    let mut tasks = Vec::new();
    for k in 0..clients {
        let (stop, seen) = (Arc::clone(&stop), Arc::clone(&seen));
        tasks.push(tokio::spawn(async move {
            let mut a = connect("SPRIG_LIVE_GW2_MARIADB").await;
            let mut b = connect("SPRIG_LIVE_GW3_MARIADB").await;
            a.query_drop(format!("USE {BEHIND_DB}")).await.unwrap();
            b.query_drop(format!("USE {BEHIND_DB}")).await.unwrap();
            // A few counters of this client's, hit often.
            let mine: Vec<u64> = (0..8).map(|j| k + j * clients).collect();
            let mut counts = vec![0i64; mine.len()];
            let mut n = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let j = n % mine.len();
                let (w, r) = if n.is_multiple_of(2) {
                    (&mut a, &mut b)
                } else {
                    (&mut b, &mut a)
                };
                n += 1;
                let up = format!("UPDATE cnt SET n = n + 1 WHERE id = {}", mine[j]);
                if counted_query(w, &up, &seen).await.is_none() {
                    continue;
                }
                counts[j] += 1;
                seen.incremented.fetch_add(1, Ordering::Relaxed);
                let q = format!("SELECT n FROM cnt WHERE id = {}", mine[j]);
                if let Some(got) = counted_query(r, &q, &seen).await {
                    let v: i64 = got.first().and_then(|row| row.get(0)).unwrap_or(-1);
                    if v < counts[j] {
                        println!(
                            "stale read: counter {} read {v} after its owner counted {}",
                            mine[j], counts[j]
                        );
                        seen.stale.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            (mine, counts)
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    for width in [40, 30, 20] {
        let q = format!("ALTER TABLE cnt MODIFY pad CHAR({width}) NOT NULL DEFAULT ''");
        let t = Instant::now();
        must_retrying(&mut c, &q)
            .await
            .unwrap_or_else(|e| panic!("{q}: {e}"));
        println!("{q}: {:?}", t.elapsed());
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut want = Vec::new();
    for t in tasks {
        let (mine, counts) = t.await.unwrap();
        want.extend(mine.into_iter().zip(counts));
    }
    println!(
        "counters: {} increments, {} stale reads, {} told 1412 (retried), {} failed",
        seen.incremented.load(Ordering::Relaxed),
        seen.stale.load(Ordering::Relaxed),
        seen.told_1412.load(Ordering::Relaxed),
        seen.failed.load(Ordering::Relaxed)
    );
    let text = create_text(&mut c, "cnt").await;
    assert!(text.contains("char(20)"), "{text}");
    let mut lost = 0;
    for (id, count) in &want {
        let v: i64 = c
            .query_first(format!("SELECT n FROM cnt WHERE id = {id}"))
            .await
            .unwrap()
            .unwrap();
        if v != *count {
            println!("counter {id} ends at {v}, its owner counted {count}");
            lost += 1;
        }
    }
    assert_eq!(
        seen.failed.load(Ordering::Relaxed),
        0,
        "client statements failed"
    );
    assert_eq!(
        seen.stale.load(Ordering::Relaxed),
        0,
        "reads of the old generation"
    );
    assert_eq!(lost, 0, "counters that lost increments");
    assert!(seen.incremented.load(Ordering::Relaxed) > 0);
    must_retrying(&mut c, &format!("DROP DATABASE {BEHIND_DB}"))
        .await
        .unwrap_or_else(|e| panic!("DROP DATABASE: {e}"));
}
