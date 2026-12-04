//! An explicit `COLLATE` on the constant compared with a key column gives
//! the rows that comparing row by row gives (SE1493): on a `VARBINARY` key,
//! `k = 'alice:1' COLLATE utf8mb4_general_ci` matches `ALICE:1` too, as on
//! both servers (it matched only `alice:1` when the planner read the key's
//! bytes as a range of the condition). Primary and secondary keys,
//! `=`, `IN`, ranges and `LIKE`, both ports.
//!
//! Runs on the stack of `tools/live/stack.sh` (one gateway is enough):
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test collate_keys_live -- --ignored --test-threads 1
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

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

/// (condition, the `v` both servers answer, in order).
const CASES: &[(&str, &[i64])] = &[
    ("k = 'alice:1' COLLATE utf8mb4_general_ci", &[1, 2]),
    ("k IN ('alice:1' COLLATE utf8mb4_general_ci, 'x')", &[1, 2]),
    ("k > 'B' COLLATE utf8mb4_general_ci AND v < 100", &[3]),
    ("k BETWEEN 'a' COLLATE utf8mb4_general_ci AND 'b'", &[1, 2]),
    ("k LIKE 'a%' COLLATE utf8mb4_general_ci", &[1, 2]),
    ("k = 'alice:1'", &[2]),
    ("k = 'alice:1' COLLATE utf8mb4_bin", &[2]),
];

async fn explicit_collations_on_binary_keys(addr_var: &str) {
    let mut c = connect(addr_var).await;
    must(&mut c, "DROP DATABASE IF EXISTS collkeys").await;
    must(&mut c, "CREATE DATABASE collkeys").await;
    must(&mut c, "USE collkeys").await;
    must(
        &mut c,
        "CREATE TABLE pk (k VARBINARY(20) PRIMARY KEY, v INT)",
    )
    .await;
    must(
        &mut c,
        "CREATE TABLE sk (id INT PRIMARY KEY, k VARBINARY(20), v INT, KEY (k))",
    )
    .await;
    let mut rows = vec![
        "('ALICE:1', 1)".to_owned(),
        "('alice:1', 2)".to_owned(),
        "('Bob', 3)".to_owned(),
    ];
    rows.extend((0..40).map(|i| format!("('zz{i:02}', {})", 100 + i)));
    must(
        &mut c,
        &format!("INSERT INTO pk VALUES {}", rows.join(", ")),
    )
    .await;
    let srows: Vec<String> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| format!("({i}, {}", &r[1..]))
        .collect();
    must(
        &mut c,
        &format!("INSERT INTO sk VALUES {}", srows.join(", ")),
    )
    .await;
    for t in ["pk", "sk"] {
        for (cond, want) in CASES {
            let q = format!("SELECT v FROM {t} WHERE {cond} ORDER BY v");
            let got: Vec<i64> = c.query(&q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
            assert_eq!(&got, want, "{addr_var}: {q}");
        }
    }
    must(&mut c, "DROP DATABASE collkeys").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn explicit_collations_on_binary_keys_3306() {
    explicit_collations_on_binary_keys("SPRIG_LIVE_GW1_MYSQL").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn explicit_collations_on_binary_keys_3307() {
    explicit_collations_on_binary_keys("SPRIG_LIVE_GW1_MARIADB").await;
}
