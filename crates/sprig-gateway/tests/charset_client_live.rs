//! Client character sets on an engine-only tenant, on both ports (SE1012 to
//! SE1016): a `latin1` client's text and bound values are read as `latin1`,
//! stored in each column's character set (a binary column takes the
//! connection's bytes), and results are sent in `character_set_results`
//! (`NULL`: as stored). Also `SET character_set_client` alone, a client
//! that sends UTF-8 bytes while it says `latin1`, introducers, SQL
//! `PREPARE`/`EXECUTE`, a utf8mb4 4-byte character and `SET NAMES binary`.
//!
//! The expected answers are MariaDB 11.8's and MySQL 8.4's (black-box
//! containers, 30 Nov 2026); both agree on every value checked here. When
//! `SPRIG_TEST_REF_MARIADB` and `SPRIG_TEST_REF_MYSQL` (`host:port`, user
//! `root`, password `SPRIG_TEST_REF_PASSWORD`) name such servers, the same
//! script runs there too and must give the same answers.
//!
//! Needs the local stack of `tools/live/stack.sh` and a tenant made by
//! `stack.sh tenant`:
//!
//! ```sh
//! tools/live/stack.sh up 1
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test charset_client_live -- --ignored --test-threads 1 --nocapture
//! ```
//!
//! Works in the database `cs_live`, dropped at the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    clippy::too_many_lines,
    missing_docs
)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts, Value};

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

async fn conn_to(addr: &str, user: &str, pass: &str, tls: bool) -> Conn {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let mut opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user))
        .pass(Some(pass))
        .prefer_socket(false);
    if tls {
        opts = opts.ssl_opts(Some(
            SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    }
    Conn::new(opts).await.unwrap()
}

fn show(q: &[u8]) -> String {
    String::from_utf8_lossy(q).into_owned()
}

async fn must(c: &mut Conn, q: &[u8]) {
    if let Err(e) = c.query_drop(q).await {
        panic!("{}: {e}", show(q));
    }
}

fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    b.iter().fold(String::new(), |mut s, x| {
        let _ = write!(s, "{x:02X}");
        s
    })
}

/// Each cell: printable ASCII as it is, other bytes as `x` and their hex,
/// numbers as numbers, `NULL`.
fn cells(rs: Vec<Row>) -> Vec<Vec<String>> {
    rs.into_iter()
        .map(|r| {
            (0..r.len())
                .map(|i| match r.as_ref(i) {
                    Some(Value::Bytes(b)) if b.iter().all(u8::is_ascii_graphic) => {
                        String::from_utf8_lossy(b).into_owned()
                    }
                    Some(Value::Bytes(b)) => format!("x{}", hex(b)),
                    Some(Value::NULL) | None => "NULL".to_owned(),
                    Some(v) => v.as_sql(true),
                })
                .collect()
        })
        .collect()
}

async fn rows(c: &mut Conn, q: &[u8]) -> Vec<Vec<String>> {
    cells(
        c.query(q)
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", show(q))),
    )
}

async fn exec(c: &mut Conn, q: &str, params: Vec<Value>) -> Vec<Vec<String>> {
    let st = c.prep(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
    cells(
        c.exec(&st, mysql_async::Params::Positional(params))
            .await
            .unwrap_or_else(|e| panic!("{q}: {e}")),
    )
}

fn b(s: &[u8]) -> Value {
    Value::Bytes(s.to_vec())
}

/// The script; every answer as `label: cells`.
async fn script(c: &mut Conn) -> Vec<String> {
    let mut out = Vec::new();
    let mut note = |label: &str, r: Vec<Vec<String>>| {
        for row in r {
            out.push(format!("{label}: {}", row.join(" ")));
        }
    };
    must(c, b"DROP DATABASE IF EXISTS cs_live").await;
    must(c, b"CREATE DATABASE cs_live").await;
    must(c, b"USE cs_live").await;
    must(
        c,
        b"CREATE TABLE t (id INT PRIMARY KEY, u VARCHAR(20) CHARACTER SET utf8mb4, \
          l VARCHAR(20) CHARACTER SET latin1, b VARBINARY(20))",
    )
    .await;
    // A latin1 client.
    must(c, b"SET NAMES latin1").await;
    note(
        "literal",
        rows(
            c,
            b"SELECT HEX('\xfcber'), LENGTH('\xfcber'), CHAR_LENGTH('\xfcber')",
        )
        .await,
    );
    must(
        c,
        b"INSERT INTO t VALUES (1, '\xfcber', '\xfcber', '\xfcber')",
    )
    .await;
    must(
        c,
        b"INSERT INTO t VALUES (2, '\x80\x81', '\x80\x81', '\x80\x81')",
    )
    .await;
    exec(
        c,
        "INSERT INTO t VALUES (3, ?, ?, ?)",
        vec![b(b"\xfcber"), b(b"\xfcber"), b(b"\xfcber")],
    )
    .await;
    // A client that says latin1 and sends UTF-8: each byte a character.
    must(
        c,
        b"INSERT INTO t VALUES (4, '\xc3\xbcber', '\xc3\xbcber', '\xc3\xbcber')",
    )
    .await;
    must(
        c,
        b"INSERT INTO t VALUES (5, _utf8mb4'\xc3\xbc', _utf8mb4'\xc3\xbc', _binary'\xfc')",
    )
    .await;
    must(c, b"SET @v = '\xfcber'").await;
    must(c, b"PREPARE s FROM 'INSERT INTO t VALUES (6, ?, ?, ?)'").await;
    must(c, b"EXECUTE s USING @v, @v, @v").await;
    note(
        "matched",
        rows(c, b"SELECT id FROM t WHERE u = '\xfcber' ORDER BY id").await,
    );
    note(
        "bound match",
        exec(
            c,
            "SELECT id FROM t WHERE l = ? ORDER BY id",
            vec![b(b"\xfcber")],
        )
        .await,
    );
    // A utf8mb4 client and a character latin1 lacks.
    must(c, b"SET NAMES utf8mb4").await;
    must(c, b"INSERT INTO t VALUES (8, '\xc3\xbcber \xf0\x9f\x98\x80', '\xc3\xbcber', '\xf0\x9f\x98\x80')").await;
    note(
        "stored",
        rows(
            c,
            b"SELECT id, HEX(u), LENGTH(u), CHAR_LENGTH(u), HEX(l), HEX(b) FROM t ORDER BY id",
        )
        .await,
    );
    // Results in utf8mb4, NULL and latin1, both protocols.
    note(
        "utf8mb4 results",
        rows(c, b"SELECT u, l, b FROM t WHERE id IN (1, 8) ORDER BY id").await,
    );
    must(c, b"SET character_set_results = NULL").await;
    note(
        "NULL results",
        rows(c, b"SELECT u, l, b FROM t WHERE id IN (1, 8) ORDER BY id").await,
    );
    must(c, b"SET NAMES latin1").await;
    note(
        "latin1 results",
        rows(c, b"SELECT u, l, b FROM t WHERE id IN (1, 8) ORDER BY id").await,
    );
    note(
        "latin1 results, bound",
        exec(
            c,
            "SELECT u, l, b FROM t WHERE id IN (?, ?) ORDER BY id",
            vec![Value::Int(1), Value::Int(8)],
        )
        .await,
    );
    note(
        "latin1 computed",
        rows(
            c,
            b"SELECT CONCAT(u, '!'), CONCAT(l, '!') FROM t WHERE id = 1",
        )
        .await,
    );
    // character_set_client alone.
    must(c, b"SET NAMES utf8mb4").await;
    must(c, b"SET character_set_client = latin1").await;
    note(
        "client alone",
        rows(
            c,
            b"SELECT @@character_set_client, @@character_set_connection, HEX('\xfc')",
        )
        .await,
    );
    must(c, b"INSERT INTO t VALUES (11, '\xfc', '\xfc', '\xfc')").await;
    note(
        "client alone stored",
        rows(c, b"SELECT HEX(u), HEX(l), HEX(b) FROM t WHERE id = 11").await,
    );
    // A binary client.
    must(c, b"SET NAMES binary").await;
    must(
        c,
        b"INSERT INTO t VALUES (12, 'abc', 'abc', '\xfc\x00\xff')",
    )
    .await;
    note(
        "binary",
        rows(
            c,
            b"SELECT HEX(b), LENGTH(b), HEX('\xfc') FROM t WHERE id = 12",
        )
        .await,
    );
    must(c, b"SET NAMES utf8mb4").await;
    must(c, b"DROP DATABASE cs_live").await;
    out
}

/// What both servers answer (MariaDB 11.8.10 and MySQL 8.4.13, 30 Nov 2026).
const EXPECTED: &[&str] = &[
    "literal: FC626572 4 4",
    "matched: 1",
    "matched: 3",
    "matched: 6",
    "bound match: 1",
    "bound match: 3",
    "bound match: 6",
    "stored: 1 C3BC626572 5 4 FC626572 FC626572",
    "stored: 2 E282ACC281 5 2 8081 8081",
    "stored: 3 C3BC626572 5 4 FC626572 FC626572",
    "stored: 4 C383C2BC626572 7 5 C3BC626572 C3BC626572",
    "stored: 5 C3BC 2 1 FC FC",
    "stored: 6 C3BC626572 5 4 FC626572 FC626572",
    "stored: 8 C3BC62657220F09F9880 10 6 FC626572 F09F9880",
    "utf8mb4 results: xC3BC626572 xC3BC626572 xFC626572",
    "utf8mb4 results: xC3BC62657220F09F9880 xC3BC626572 xF09F9880",
    "NULL results: xC3BC626572 xFC626572 xFC626572",
    "NULL results: xC3BC62657220F09F9880 xFC626572 xF09F9880",
    "latin1 results: xFC626572 xFC626572 xFC626572",
    "latin1 results: xFC626572203F xFC626572 xF09F9880",
    "latin1 results, bound: xFC626572 xFC626572 xFC626572",
    "latin1 results, bound: xFC626572203F xFC626572 xF09F9880",
    "latin1 computed: xFC62657221 xFC62657221",
    "client alone: latin1 utf8mb4 C3BC",
    "client alone stored: C3BC FC C3BC",
    "binary: FC00FF 3 FC",
];

fn expected() -> Vec<String> {
    EXPECTED.iter().map(|s| (*s).to_owned()).collect()
}

#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_character_sets_read_store_and_answer_as_the_servers_do() {
    for (port, addr) in [
        ("mariadb", var("SPRIG_LIVE_GW1_MARIADB")),
        ("mysql", var("SPRIG_LIVE_GW1_MYSQL")),
    ] {
        let mut c = conn_to(
            &addr,
            &var("SPRIG_LIVE_USER"),
            &var("SPRIG_LIVE_PASSWORD"),
            true,
        )
        .await;
        let got = script(&mut c).await;
        for l in &got {
            println!("{port} {l}");
        }
        assert_eq!(got, expected(), "{port}");
        let refvar = if port == "mariadb" {
            "SPRIG_TEST_REF_MARIADB"
        } else {
            "SPRIG_TEST_REF_MYSQL"
        };
        if let Ok(r) = std::env::var(refvar) {
            let pw = std::env::var("SPRIG_TEST_REF_PASSWORD").unwrap_or_default();
            let mut rc = conn_to(&r, "root", &pw, false).await;
            assert_eq!(
                script(&mut rc).await,
                got,
                "{port}: the reference server answers otherwise"
            );
        }
    }
}
