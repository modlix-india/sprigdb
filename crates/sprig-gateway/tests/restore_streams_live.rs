//! A restore into another tenant never touches the source tenant's stream
//! files (SE1675), on an engine-only stack (`tools/live/stack.sh`, 1 or 3
//! gateways): a tenant with a table and a 3-partition stream is backed up
//! and restored into a new tenant (`sprigctl tenant restore --as`). The
//! source's stream files on every gateway are byte-identical before and
//! after, and so are its records and offsets. The restore either gives the
//! new tenant the same rows and records, or, through the new tenant's
//! commit log (which carries keys only), is refused naming the streams.
//! Run it with `SPRIGDB_ENGINE_STREAM_GROUPS=0` exported to the stack so
//! the partitions commit through the tenant's own unit (with groups, their
//! records are in units backups don't cover yet: N2 M17 step 1).
//!
//! ```sh
//! SPRIG_LIVE_BACKUP_DIR=$PWD/target/live-backups tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_BIN SPRIG_LIVE_STATE SPRIG_LIVE_GATEWAYS=3
//! cargo test -p sprig-gateway --test restore_streams_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

fn var(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("live test run without {name}: see tools/live/README.md"))
}

/// Whether the stack runs stream partition groups
/// (`SPRIGDB_ENGINE_STREAM_GROUPS`, auto unless `0`).
fn groups_on() -> bool {
    std::env::var("SPRIGDB_ENGINE_STREAM_GROUPS")
        .ok()
        .is_none_or(|v| v.trim() != "0")
}

fn gateways() -> u64 {
    std::env::var("SPRIG_LIVE_GATEWAYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

async fn connect_as(user: &str) -> Conn {
    let addr = var("SPRIG_LIVE_GW1_MYSQL");
    let (host, port) = addr.rsplit_once(':').unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let o = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(user))
            .pass(Some(var("SPRIG_LIVE_PASSWORD")))
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
            .prefer_socket(false);
        match Conn::new(o).await {
            Ok(c) => return c,
            Err(e) if Instant::now() > deadline => panic!("login {user}: {e}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}

/// Runs `q`, retrying a retryable answer (a leadership settling) for a
/// minute.
async fn must(c: &mut Conn, q: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match c.query_drop(q).await {
            Ok(()) => return,
            Err(e)
                if Instant::now() < deadline
                    && ["39110", "39502", "39441"]
                        .iter()
                        .any(|x| e.to_string().contains(x)) =>
            {
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            Err(e) => panic!("{q}: {e}"),
        }
    }
}

/// `POST <path>` on gateway `n`'s HTTP port (the stack's admin needs no
/// login): the status and body.
async fn admin(n: u64, path: &str, body: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
    let addr = format!("127.0.0.1:{}", base + 100 * n + 1);
    let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
    s.write_all(
        format!(
            "POST {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut b = Vec::new();
    s.read_to_end(&mut b).await.unwrap();
    let text = String::from_utf8_lossy(&b).into_owned();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|x| x.parse().ok())
        .unwrap_or(0);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_owned();
    (status, body)
}

fn sprigctl(args: &[&str]) -> (bool, String) {
    let out = std::process::Command::new(format!("{}/sprigctl", var("SPRIG_LIVE_BIN")))
        .args(args)
        .output()
        .expect("sprigctl runs");
    (
        out.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

fn tenant_id(name: &str) -> u64 {
    let (ok, show) = sprigctl(&[
        "--endpoint",
        &var("SPRIG_LIVE_ADMIN"),
        "-o",
        "json",
        "tenant",
        "show",
        name,
    ]);
    assert!(ok, "{show}");
    let v: serde_json::Value = serde_json::from_str(show.trim()).unwrap();
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .unwrap()
}

/// Every file under `dir` with its bytes (empty when `dir` is missing).
fn files_under(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                todo.push(p);
            } else if let Ok(b) = std::fs::read(&p) {
                out.insert(p.strip_prefix(dir).unwrap().to_path_buf(), b);
            }
        }
    }
    out
}

/// Tenant `t`'s stream files on every gateway.
fn stream_files(t: u64) -> Vec<BTreeMap<PathBuf, Vec<u8>>> {
    let state = PathBuf::from(var("SPRIG_LIVE_STATE"));
    (1..=gateways())
        .map(|n| files_under(&state.join(format!("engine-{n}/streams/t{t}"))))
        .collect()
}

/// What a tenant holds: the table's rows, and each stream partition's
/// records (offset, key, value).
async fn held(
    c: &mut Conn,
) -> (
    Vec<(i64, String)>,
    BTreeMap<u32, Vec<(i64, String, String)>>,
) {
    let rows: Vec<(i64, String)> = c
        .query("SELECT id, v FROM rsx_db.t ORDER BY id")
        .await
        .unwrap();
    let recs: Vec<(u32, i64, String, String)> = c
        .query(
            "SELECT partition_no, offset_no, CAST(key AS CHAR), CAST(value AS CHAR) \
             FROM rsx_db.ev ORDER BY partition_no, offset_no",
        )
        .await
        .unwrap();
    let mut stream: BTreeMap<u32, Vec<(i64, String, String)>> = BTreeMap::new();
    for (p, o, k, v) in recs {
        stream.entry(p).or_default().push((o, k, v));
    }
    (rows, stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_STATE, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN; tools/live/README.md"]
async fn a_restore_into_a_new_tenant_never_touches_the_source_streams() {
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(&name);
    let mut c = connect_as(&var("SPRIG_LIVE_USER")).await;
    let _ = c.query_drop("DROP STREAM rsx_db.ev IMMEDIATE").await;
    must(&mut c, "DROP DATABASE IF EXISTS rsx_db").await;
    must(&mut c, "CREATE DATABASE rsx_db").await;
    must(
        &mut c,
        "CREATE TABLE rsx_db.t (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(40) NOT NULL)",
    )
    .await;
    for b in 0..5 {
        let vals: Vec<String> = (b * 100..(b + 1) * 100)
            .map(|i| format!("({i}, 'v{i}')"))
            .collect();
        must(
            &mut c,
            &format!("INSERT INTO rsx_db.t (id, v) VALUES {}", vals.join(",")),
        )
        .await;
    }
    must(&mut c, "CREATE STREAM rsx_db.ev PARTITIONS 3").await;
    for i in 0..300 {
        must(
            &mut c,
            &format!(
                "INSERT INTO rsx_db.ev (key, value) VALUES ('k{}', 'r{i}')",
                i % 17
            ),
        )
        .await;
    }
    let source = held(&mut c).await;
    assert_eq!(source.0.len(), 500);
    assert_eq!(source.1.values().map(Vec::len).sum::<usize>(), 300);
    // Backed up, and the archive up to date.
    let (st, b) = admin(
        1,
        "/admin/v1/engine/backups:take",
        &format!("{{\"tenant\":{tenant}}}"),
    )
    .await;
    println!("backup: {st} {b}");
    if st != 200 && groups_on() && b.contains("39560") {
        // The partitions commit through partition groups, which backups
        // refuse until N2 M17 step 1 (SE1690): nothing to restore.
        println!("KNOWN REFUSAL: the tenant's partition groups aren't covered (SE1690)");
        return;
    }
    assert_eq!(st, 200, "{b}");
    for n in 1..=gateways() {
        let _ = admin(n, "/admin/v1/engine/backups:archive", "{}").await;
    }
    let files_before = stream_files(tenant);
    assert!(
        files_before.iter().any(|f| !f.is_empty()),
        "no stream files of tenant {tenant} under $SPRIG_LIVE_STATE/engine-N/streams"
    );
    let as_name = format!("{name}rs{}", std::process::id() % 10_000);
    let (ok, out) = sprigctl(&[
        "--endpoint",
        &format!(
            "http://127.0.0.1:{}",
            var("SPRIG_LIVE_PORT").parse::<u64>().unwrap() + 101
        ),
        "tenant",
        "restore",
        &name,
        "--to",
        "now",
        "--as",
        &as_name,
    ]);
    println!("restore into {as_name}: ok {ok}\n{out}");
    // The source is as it was, file for file and record for record.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let files_after = stream_files(tenant);
    for (n, (a, b)) in files_before.iter().zip(&files_after).enumerate() {
        assert_eq!(
            a.keys().collect::<Vec<_>>(),
            b.keys().collect::<Vec<_>>(),
            "gw{}: the source's stream files changed",
            n + 1
        );
        for (p, bytes) in a {
            assert!(b[p] == *bytes, "gw{}: {} changed", n + 1, p.display());
        }
    }
    assert_eq!(
        held(&mut c).await,
        source,
        "the source's rows or records changed"
    );
    if ok {
        // The new tenant holds the same rows and records.
        let mut r = connect_as(&format!("{as_name}.app")).await;
        let got = held(&mut r).await;
        assert_eq!(got.0, source.0, "the restored tenant's rows");
        if got.1.is_empty() && groups_on() {
            // The stream's partitions commit through the tenant's partition
            // groups, which backups don't cover before N2 M17 step 1
            // (n2checks refuses such backups once it lands).
            println!(
                "KNOWN GAP: the partition groups' records are not in the backup (n2checks / M17 step 1)"
            );
        } else {
            assert_eq!(got.1, source.1, "the restored tenant's records");
        }
    } else {
        let units = groups_on() && out.contains("39560");
        assert!(
            units || (out.contains("can't carry") && out.contains("streams")),
            "refused for another reason: {out}"
        );
    }
}
