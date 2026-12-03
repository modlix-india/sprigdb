//! Deeply nested client input through a live gateway: refused cleanly, and
//! the gateway keeps answering (a stack overflow would abort the process).
//!
//! - `cypher_deep_input_is_refused`: Bolt statements and a `GRAPH_TABLE`
//!   query nested 100,000 levels (parentheses, operator chains, `NOT`).
//! - `mongo_deep_bson_is_refused_before_login`: an `OP_MSG` whose body
//!   nests 100,000 documents, sent before any login.
//! - `sql_deep_json_path_ddl_and_kirun_are_refused`: a JSON path of
//!   100,000 legs, a `CHECK` nested 100,000 levels, a KIRun expression
//!   nested 50,000 levels.
//! - `sql_deepest_allowed_chains_run`: of each statement shape, the longest
//!   chain the text check lets through runs and one link more is refused
//!   (1436); a long chain over a long computed column answers in time.
//! - `sql_texts_the_session_builds_meet_the_chain_limit`: a `PREPARE`
//!   source from a variable (also inside a procedure) and stored-function
//!   bodies written into a statement, nested, are refused (1436) past the
//!   limit; a long procedure and a long trigger that calls a procedure run
//!   in one session and the next, repeatedly.
//! - `zz_sql_operator_chain_ladder`: left-deep operator chains (`1 + 1 +
//!   ...`, an `OR` chain and a column sum on an engine table, as an ordinary
//!   and as a restricted user) from 1,000 to 200,000 links: each is answered
//!   or refused (1436), and the gateway keeps answering. It prints each step
//!   and stops at the first one after which the gateway doesn't answer (a
//!   failure). Run it last: if it finds a crash, the stack is gone.
//!
//! Runs on the stack of `tools/live/stack.sh` (a release build shows what
//! production stacks take: `SPRIG_LIVE_BIN=<target>/release`):
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test deep_input_live -- --ignored --test-threads 1 --nocapture
//! ```
//!
//! Variables: `SPRIG_LIVE_TENANT`, `SPRIG_LIVE_USER`, `SPRIG_LIVE_PASSWORD`,
//! `SPRIG_LIVE_GW1_MYSQL`, `_BOLT`, `_MONGO`. Uses the databases `deepin`,
//! `deepmax` and `deepsb`, dropped at the end, and the user `deepin_ro`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::many_single_char_names,
    missing_docs
)]

use std::time::Duration;

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use sprig_proto_bolt::PackValue;
use sprig_proto_bolt::client::BoltClient;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn var(k: &str) -> String {
    std::env::var(k)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("{k} is not set (a live test: see this file's docs)"))
}

async fn sql_as(user: &str, pw: &str) -> Conn {
    let addr = var("SPRIG_LIVE_GW1_MYSQL");
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user))
        .pass(Some(pw))
        .prefer_socket(false)
        .max_allowed_packet(Some(64 << 20))
        .ssl_opts(Some(
            SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    Conn::new(opts).await.unwrap()
}

async fn sql() -> Conn {
    sql_as(&var("SPRIG_LIVE_USER"), &var("SPRIG_LIVE_PASSWORD")).await
}

/// The gateway still answers on a new connection.
async fn alive() -> bool {
    let Ok(Ok(mut c)) = tokio::time::timeout(Duration::from_secs(20), async {
        let addr = var("SPRIG_LIVE_GW1_MYSQL");
        let (host, port) = addr.rsplit_once(':').unwrap();
        let opts = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(var("SPRIG_LIVE_USER")))
            .pass(Some(var("SPRIG_LIVE_PASSWORD")))
            .prefer_socket(false)
            .ssl_opts(Some(
                SslOpts::default()
                    .with_danger_accept_invalid_certs(true)
                    .with_danger_skip_domain_validation(true),
            ));
        Conn::new(opts).await
    })
    .await
    else {
        return false;
    };
    c.query_first::<i64, _>("SELECT 1").await.ok() == Some(Some(1))
}

async fn bolt() -> BoltClient<TcpStream> {
    let s = TcpStream::connect(var("SPRIG_LIVE_GW1_BOLT"))
        .await
        .unwrap();
    let mut c = BoltClient::handshake(s, None).await.unwrap();
    c.login(&var("SPRIG_LIVE_USER"), &var("SPRIG_LIVE_PASSWORD"))
        .await
        .unwrap();
    c
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_BOLT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn cypher_deep_input_is_refused() {
    let mut s = sql().await;
    s.query_drop("DROP DATABASE IF EXISTS deepin")
        .await
        .unwrap();
    s.query_drop("CREATE DATABASE deepin").await.unwrap();
    s.query_drop("CREATE GRAPH deepin.g").await.unwrap();
    let mut c = bolt().await;
    let db = || vec![("db", PackValue::str("deepin.g"))];
    c.query("CREATE (:N {x: 1})", vec![], db()).await.unwrap();
    let n = 100_000;
    for q in [
        format!("RETURN {}1{} AS x", "(".repeat(n), ")".repeat(n)),
        format!("RETURN 1{} AS x", " + 1".repeat(n)),
        format!("MATCH (n) WHERE {}true RETURN n", "NOT ".repeat(n)),
        format!("RETURN {}1{} AS x", "[".repeat(n), "]".repeat(n)),
    ] {
        let e = c.query(&q, vec![], db()).await.unwrap_err();
        assert_eq!(
            e.code, "Neo.ClientError.Statement.SyntaxError",
            "{}",
            e.message
        );
        assert!(e.message.contains("nested too deeply"), "{}", e.message);
        let ok = c.query("RETURN 1 AS x", vec![], db()).await.unwrap();
        assert_eq!(ok.records.len(), 1);
    }
    // GRAPH_TABLE parses its pattern with the same parser: 300 levels pass
    // the SQL text's own check (2,000) and stop at Cypher's (256); 100,000
    // stop at the SQL check.
    for (levels, want) in [(300, "nested too deeply"), (n, "Thread stack overrun")] {
        let q = format!(
            "SELECT x FROM GRAPH_TABLE (deepin.g MATCH (n:N) WHERE {}n.x = 1{} COLUMNS (n.x AS x)) AS t",
            "(".repeat(levels),
            ")".repeat(levels)
        );
        let r = s.query_drop(q).await;
        println!("GRAPH_TABLE nested {levels}: {r:?}");
        assert!(
            r.as_ref().is_err_and(|e| e.to_string().contains(want)),
            "{levels}: {r:?}"
        );
    }
    assert!(
        alive().await,
        "the gateway answers after the deep GRAPH_TABLE"
    );
    let q =
        "SELECT x FROM GRAPH_TABLE (deepin.g MATCH (n:N) WHERE n.x = 1 COLUMNS (n.x AS x)) AS t";
    let r = s.query_drop(q).await;
    println!("GRAPH_TABLE shallow: {r:?}");
    s.query_drop("DROP DATABASE IF EXISTS deepin")
        .await
        .unwrap();
}

/// A BSON document nested `n` levels (`{a: {a: ... {}}}`), built without
/// recursion.
fn deep_doc(n: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 * n + 5);
    for i in 0..n {
        let len = 5 + 8 * (n - i);
        out.extend_from_slice(&(len as i32).to_le_bytes());
        out.extend_from_slice(&[0x03, b'a', 0]);
    }
    out.extend_from_slice(&5i32.to_le_bytes());
    out.push(0);
    out.extend(std::iter::repeat_n(0u8, n));
    out
}

/// `{ping: 1, x: <deep>, $db: "admin"}` as one `OP_MSG`.
fn op_msg(n: usize) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&[0x10]);
    body.extend_from_slice(b"ping\0");
    body.extend_from_slice(&1i32.to_le_bytes());
    body.push(0x03);
    body.extend_from_slice(b"x\0");
    body.extend_from_slice(&deep_doc(n));
    body.push(0x02);
    body.extend_from_slice(b"$db\0");
    body.extend_from_slice(&6i32.to_le_bytes());
    body.extend_from_slice(b"admin\0");
    body.push(0);
    let doc_len = (body.len() + 4) as i32;
    let mut doc = doc_len.to_le_bytes().to_vec();
    doc.extend_from_slice(&body);
    let mut msg = Vec::new();
    let total = (16 + 4 + 1 + doc.len()) as i32;
    msg.extend_from_slice(&total.to_le_bytes());
    msg.extend_from_slice(&7i32.to_le_bytes());
    msg.extend_from_slice(&0i32.to_le_bytes());
    msg.extend_from_slice(&2013i32.to_le_bytes());
    msg.extend_from_slice(&0u32.to_le_bytes());
    msg.push(0);
    msg.extend_from_slice(&doc);
    msg
}

async fn mongo_round_trip(n: usize) -> Option<Vec<u8>> {
    let mut s = TcpStream::connect(var("SPRIG_LIVE_GW1_MONGO")).await.ok()?;
    s.write_all(&op_msg(n)).await.ok()?;
    let mut len = [0u8; 4];
    tokio::time::timeout(Duration::from_secs(20), s.read_exact(&mut len))
        .await
        .ok()?
        .ok()?;
    let mut rest = vec![0u8; usize::try_from(i32::from_le_bytes(len)).ok()? - 4];
    s.read_exact(&mut rest).await.ok()?;
    Some(rest)
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_MONGO, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn mongo_deep_bson_is_refused_before_login() {
    // A shallow ping answers; a deep one is refused, with the connection
    // and the gateway still there.
    let ok = mongo_round_trip(5).await.expect("a shallow ping answers");
    assert!(ok.windows(2).any(|w| w == b"ok"));
    for n in [250, 100_000, 1_000_000] {
        let r = mongo_round_trip(n).await.expect("an answer to a deep body");
        let text = String::from_utf8_lossy(&r);
        assert!(text.contains("nested deeper than 200"), "{n}: {text}");
        assert!(alive().await, "the gateway answers after {n} levels");
    }
    assert!(mongo_round_trip(150).await.is_some());
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn sql_deep_json_path_ddl_and_kirun_are_refused() {
    let mut s = sql().await;
    s.query_drop("DROP DATABASE IF EXISTS deepin")
        .await
        .unwrap();
    s.query_drop("CREATE DATABASE deepin").await.unwrap();
    s.query_drop("USE deepin").await.unwrap();
    // A JSON path of 100,000 legs (each `[0]` on a scalar stays put).
    let r = s
        .query_first::<Option<String>, _>(
            "SELECT JSON_EXTRACT('1', CONCAT('$', REPEAT('[0]', 100000)))",
        )
        .await;
    println!("JSON path of 100,000 legs: {r:?}");
    assert!(r.is_err(), "{r:?}");
    let r = s
        .query_first::<Option<String>, _>(
            "SELECT JSON_EXTRACT('1', CONCAT('$', REPEAT('[0]', 200)))",
        )
        .await
        .unwrap();
    assert_eq!(r, Some(Some("1".into())));
    assert!(alive().await);
    // A CHECK nested 300 levels passes the SQL text's check (1,000) and
    // stops at the definition reader's (128); 100,000 stop at the SQL check.
    for (n, want) in [(300, "1064"), (100_000, "1436")] {
        let q = format!(
            "CREATE TABLE d (a INT, CHECK ({}a > 0{}))",
            "(".repeat(n),
            ")".repeat(n)
        );
        let e = s.query_drop(q).await.unwrap_err();
        assert!(e.to_string().contains(want), "{n}: {e}");
        let q = format!("CREATE TABLE d (a INT, CHECK (a{} > 0))", " + 1".repeat(n));
        let e = s.query_drop(q).await.unwrap_err();
        assert!(e.to_string().contains(want), "{n}: {e}");
    }
    assert!(alive().await);
    s.query_drop("CREATE TABLE d (a INT, CHECK ((((a > 0)))))")
        .await
        .unwrap();
    // A KIRun expression nested 50,000 levels.
    let deep = format!("{}1{}", "(".repeat(50_000), ")".repeat(50_000));
    let body = serde_json::json!({
        "namespace": "Deep", "name": "Deep",
        "steps": {"out": {"statementName": "out", "namespace": "System", "name": "GenerateEvent",
            "parameterMap": {"results": {"one": {"key": "one", "type": "EXPRESSION", "expression": deep}}}}}
    })
    .to_string();
    let r = s
        .query_drop(format!("CREATE FUNCTION deepf LANGUAGE kirun AS '{body}'"))
        .await;
    println!("KIRun nested 50,000: {r:?}");
    assert!(r.is_err());
    assert!(alive().await);
    s.query_drop("DROP DATABASE IF EXISTS deepin")
        .await
        .unwrap();
}

/// Sends `q` and says what happened: ok, the error, or that the gateway
/// stopped answering.
async fn step(c: &mut Conn, q: String) -> (String, bool) {
    let r = tokio::time::timeout(Duration::from_secs(120), c.query_drop(q)).await;
    let what = match r {
        Ok(Ok(())) => "ok".to_owned(),
        Ok(Err(e)) => format!(
            "error: {}",
            e.to_string().chars().take(120).collect::<String>()
        ),
        Err(_) => "timed out".to_owned(),
    };
    (what, alive().await)
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn zz_sql_operator_chain_ladder() {
    let mut s = sql().await;
    s.query_drop("DROP DATABASE IF EXISTS deepin")
        .await
        .unwrap();
    s.query_drop("CREATE DATABASE deepin").await.unwrap();
    s.query_drop("CREATE TABLE deepin.t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    s.query_drop("INSERT INTO deepin.t VALUES (1, 1), (2, 2)")
        .await
        .unwrap();
    s.query_drop("DROP USER IF EXISTS deepin_ro").await.ok();
    s.query_drop("CREATE USER deepin_ro IDENTIFIED BY 'deepin-ro-1'")
        .await
        .unwrap();
    s.query_drop("GRANT SELECT ON deepin.t TO deepin_ro")
        .await
        .unwrap();
    let ro_user = format!("{}.deepin_ro", var("SPRIG_LIVE_TENANT"));
    let mut ro = sql_as(&ro_user, "deepin-ro-1").await;
    let mut found = Vec::new();
    'shapes: for (name, make) in [
        (
            "SELECT 1 + 1 + ...",
            Box::new(|n: usize| format!("SELECT 1{}", " + 1".repeat(n)))
                as Box<dyn Fn(usize) -> String>,
        ),
        (
            "WHERE id = 1 OR id = 1 OR ... (engine table)",
            Box::new(|n: usize| {
                format!(
                    "SELECT id FROM deepin.t WHERE id = 1{}",
                    " OR id = 1".repeat(n)
                )
            }),
        ),
        (
            "SELECT v + v + ... FROM t (engine table)",
            Box::new(|n: usize| format!("SELECT v{} FROM deepin.t", " + v".repeat(n))),
        ),
    ] {
        for restricted in [false, true] {
            for n in [
                500, 900, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000,
            ] {
                let c = if restricted { &mut ro } else { &mut s };
                let (what, up) = step(c, make(n)).await;
                println!(
                    "{name}{}, {n} links: {what}; gateway {}",
                    if restricted {
                        " as a restricted user"
                    } else {
                        ""
                    },
                    if up { "answers" } else { "DOWN" }
                );
                if !up {
                    found.push(format!(
                        "{name}{} at {n}",
                        if restricted { " (restricted user)" } else { "" }
                    ));
                    break 'shapes;
                }
                // Up to 900 links every shape answers.
                if n <= 900 {
                    assert_eq!(what, "ok", "{name} at {n}");
                }
            }
        }
    }
    println!("operator-chain ladder: crashes found: {found:?}");
    assert!(found.is_empty(), "the gateway stopped answering: {found:?}");
    if alive().await {
        let mut s = sql().await;
        s.query_drop("DROP DATABASE IF EXISTS deepin").await.ok();
        s.query_drop("DROP USER IF EXISTS deepin_ro").await.ok();
    }
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn sql_deepest_allowed_chains_run() {
    type Shape = (&'static str, fn(usize) -> String);
    let shapes: &[Shape] = &[
        ("sum", |n| format!("SELECT 1{}", "+1".repeat(n))),
        ("column sum", |n| {
            format!("SELECT a{} FROM deepmax.t", "+a".repeat(n))
        }),
        ("and", |n| {
            format!("SELECT a FROM deepmax.t WHERE a=1{}", " AND b=1".repeat(n))
        }),
        ("or", |n| {
            format!("SELECT a FROM deepmax.t WHERE a=1{}", " OR a=2".repeat(n))
        }),
        ("like", |n| format!("SELECT 'a'{}", " LIKE 'a'".repeat(n))),
        ("union", |n| {
            format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(n))
        }),
        ("group", |n| {
            format!(
                "SELECT b{} x, COUNT(*) FROM deepmax.t GROUP BY x ORDER BY x",
                "+1".repeat(n)
            )
        }),
        ("having", |n| {
            format!(
                "SELECT b, COUNT(*) c FROM deepmax.t GROUP BY b HAVING c=1{}",
                " OR c=2".repeat(n)
            )
        }),
        ("join", |n| {
            format!(
                "SELECT x.a FROM deepmax.t x JOIN deepmax.t y ON x.a=y.a AND (x.b=1{})",
                " OR y.b=2".repeat(n)
            )
        }),
        ("window", |n| {
            format!(
                "SELECT SUM(b{}) OVER (ORDER BY a) FROM deepmax.t",
                "+0".repeat(n)
            )
        }),
        ("derived", |n| {
            format!(
                "SELECT x FROM (SELECT a{} x FROM deepmax.t) d WHERE x{}=1",
                "+0".repeat(n / 2),
                "+0".repeat(n / 2)
            )
        }),
        ("update", |n| {
            format!("UPDATE deepmax.t SET b=b WHERE a=1{}", " AND b=1".repeat(n))
        }),
        ("delete", |n| {
            format!("DELETE FROM deepmax.t WHERE a=-1{}", " AND b=1".repeat(n))
        }),
        ("insert", |n| {
            format!("REPLACE INTO deepmax.t VALUES (9{},1)", "+0".repeat(n))
        }),
        ("explain", |n| {
            format!(
                "EXPLAIN SELECT a FROM deepmax.t WHERE a=1{}",
                " OR a=2".repeat(n)
            )
        }),
        ("view", |n| {
            format!(
                "CREATE OR REPLACE VIEW deepmax.v AS SELECT a FROM deepmax.t WHERE a=1{}",
                " OR a=2".repeat(n)
            )
        }),
    ];
    let mut s = sql().await;
    for q in [
        "DROP DATABASE IF EXISTS deepmax",
        "CREATE DATABASE deepmax",
        "CREATE TABLE deepmax.t (a INT PRIMARY KEY, b INT)",
        "INSERT INTO deepmax.t VALUES (1,1),(2,2),(3,3)",
    ] {
        s.query_drop(q).await.unwrap();
    }
    for (name, f) in shapes {
        // The longest the check lets through.
        let (mut lo, mut hi) = (0usize, 2 * sprig_sql::depth::MAX_CHAIN + 10);
        while lo + 1 < hi {
            let mid = usize::midpoint(lo, hi);
            if sprig_sql::depth::check(f(mid).as_bytes()).is_ok() {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        assert!(lo >= sprig_sql::depth::MAX_CHAIN / 2, "{name}: {lo}");
        let t = std::time::Instant::now();
        let r = s.query_drop(f(lo)).await;
        println!("{name}: {lo} links {r:?} in {:?}", t.elapsed());
        assert!(r.is_ok(), "{name} at {lo}: {r:?}");
        let e = s.query_drop(f(hi)).await;
        assert!(
            e.as_ref().is_err_and(|e| e.to_string().contains("1436")),
            "{name} at {hi}: {e:?}"
        );
    }
    let half = sprig_sql::depth::MAX_CHAIN - 10;
    for q in [
        format!(
            "WITH c AS (SELECT a{} x FROM deepmax.t) SELECT x FROM c WHERE x=1{}",
            "+0".repeat(990),
            " OR x=2".repeat(990)
        ),
        format!(
            "SELECT x FROM (SELECT a{} x FROM deepmax.t) c WHERE x=1{}",
            "+0".repeat(half / 2),
            " OR x=2".repeat(half / 2)
        ),
    ] {
        let t = std::time::Instant::now();
        let mut rows: Vec<i64> = s.query(&q).await.unwrap();
        rows.sort_unstable();
        println!("chain over a computed column: {:?}", t.elapsed());
        assert_eq!(rows, [1, 2]);
        assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
    }
    s.query_drop("DROP DATABASE deepmax").await.unwrap();
    assert!(
        alive().await,
        "the gateway answers after the deepest chains"
    );
}

/// The answer to `q`: its error must name 1436, and the gateway must still
/// answer afterwards.
async fn refused_1436(c: &mut Conn, what: &str, q: &str) {
    let t = std::time::Instant::now();
    let r = tokio::time::timeout(Duration::from_secs(120), c.query_drop(q)).await;
    println!(
        "{what}: {:?} in {:?}",
        r.as_ref().map(|r| r.as_ref().map_err(ToString::to_string)),
        t.elapsed()
    );
    assert!(
        matches!(&r, Ok(Err(e)) if e.to_string().contains("1436")),
        "{what}: {r:?}"
    );
    assert!(alive().await, "the gateway answers after {what}");
}

/// Texts the session builds itself, which the admission check never sees,
/// meet the same chain limit (SE1304, SE1305): a `PREPARE` source from a
/// user variable, the same inside a procedure, and stored-function bodies
/// written into a statement per row, nested. Each of these aborted the
/// gateway at 10,000 links before. And SE1203's shape: a long procedure
/// and a long trigger, stored, run and fired in one session and in the
/// next, a trigger calling the procedure, again and again.
#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn sql_texts_the_session_builds_meet_the_chain_limit() {
    let n = sprig_sql::depth::MAX_CHAIN - 10;
    let chain = |head: &str| format!("{head}{}", "+1".repeat(n));
    let mut s = sql().await;
    for q in [
        "DROP DATABASE IF EXISTS deepsb".to_owned(),
        "CREATE DATABASE deepsb".to_owned(),
        "CREATE TABLE deepsb.t (a INT PRIMARY KEY, b INT)".to_owned(),
        "INSERT INTO deepsb.t VALUES (1,1),(2,2),(3,3)".to_owned(),
        "CREATE TABLE deepsb.tt (a INT, b INT)".to_owned(),
    ] {
        s.query_drop(q).await.unwrap();
    }
    // Dynamic SQL from a variable: the longest allowed runs, a deep one is
    // refused at PREPARE (and so never reaches EXECUTE).
    s.query_drop(format!("SET @s = CONCAT('SELECT 1', REPEAT('+1', {n}))"))
        .await
        .unwrap();
    s.query_drop("PREPARE s FROM @s").await.unwrap();
    let v: Option<i64> = s.query_first("EXECUTE s").await.unwrap();
    assert_eq!(v, Some(n as i64 + 1));
    s.query_drop("SET @s = CONCAT('SELECT 1', REPEAT('+1', 10000))")
        .await
        .unwrap();
    refused_1436(&mut s, "PREPARE of 10,000 links", "PREPARE s FROM @s").await;
    // The same inside a procedure.
    s.query_drop(
        "CREATE PROCEDURE deepsb.pd() BEGIN SET @q = CONCAT('SELECT 1', REPEAT('+1', 10000)); \
         PREPARE s2 FROM @q; EXECUTE s2; END",
    )
    .await
    .unwrap();
    refused_1436(
        &mut s,
        "a procedure preparing 10,000 links",
        "CALL deepsb.pd()",
    )
    .await;
    // A computing function written in per row: once runs, nested five
    // times (five bodies in one text) is refused.
    s.query_drop(format!(
        "CREATE FUNCTION deepsb.g(x INT) RETURNS INT DETERMINISTIC RETURN {}",
        chain("x")
    ))
    .await
    .unwrap();
    let v: Option<i64> = s
        .query_first("SELECT deepsb.g(a) FROM deepsb.t WHERE a=1")
        .await
        .unwrap();
    assert_eq!(v, Some(n as i64 + 1));
    refused_1436(
        &mut s,
        "five nested calls of a long function",
        "SELECT deepsb.g(deepsb.g(deepsb.g(deepsb.g(deepsb.g(a))))) FROM deepsb.t WHERE a=1",
    )
    .await;
    // SE1203's shape, with the limit on: a long procedure and a long
    // trigger in one session, the trigger calling the procedure, then a
    // new session, then again and again.
    for q in [
        format!("CREATE PROCEDURE deepsb.p() SELECT {}", chain("1")),
        "CALL deepsb.p()".to_owned(),
        format!("CREATE PROCEDURE deepsb.ps() SET @v = {}", chain("1")),
        format!(
            "CREATE TRIGGER deepsb.tr BEFORE INSERT ON deepsb.tt FOR EACH ROW \
             BEGIN SET NEW.b = {}; CALL deepsb.ps(); END",
            chain("NEW.a")
        ),
        "INSERT INTO deepsb.tt VALUES (1, 0)".to_owned(),
    ] {
        let t = std::time::Instant::now();
        s.query_drop(&q).await.unwrap();
        println!("{}...: {:?}", &q[..40.min(q.len())], t.elapsed());
    }
    drop(s);
    let mut s = sql().await;
    for _ in 0..5 {
        s.query_drop("CALL deepsb.p()").await.unwrap();
        s.query_drop("INSERT INTO deepsb.tt VALUES (2, 0)")
            .await
            .unwrap();
    }
    let v: Option<(i64, i64)> = s
        .query_first("SELECT COUNT(*), MAX(b) FROM deepsb.tt")
        .await
        .unwrap();
    assert_eq!(v, Some((6, n as i64 + 2)));
    let v: Option<i64> = s.query_first("SELECT @v").await.unwrap();
    assert_eq!(v, Some(n as i64 + 1));
    s.query_drop("DROP DATABASE deepsb").await.unwrap();
    assert!(alive().await, "the gateway answers at the end");
}
