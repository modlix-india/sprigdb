//! The driver against a live stack (`tools/live/stack.sh up 1`, then
//! `tenant acme` and `env acme`): read-your-writes tokens and commit
//! timestamps, and the connection attributes the server keeps.
//!
//! ```text
//! eval "$(tools/live/stack.sh env acme sprig-dev-app | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-driver --test native_live -- --ignored
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

use std::time::Duration;

use sprig_driver::{Config, Connection, Login, Session, Tls, Value};
use sprig_proto_native::messages::{ryw_token, ryw_ts};

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: run against a live stack"))
}

async fn connect(application: &str) -> Connection {
    let mut cfg = Config::new(
        &var("SPRIG_LIVE_GW1_NATIVE"),
        Login::Password {
            user: var("SPRIG_LIVE_USER"),
            password: var("SPRIG_LIVE_PASSWORD"),
        },
    );
    cfg.tls = Tls::Off;
    cfg.application = Some(application.to_owned());
    cfg.connect_timeout = Duration::from_secs(10);
    Connection::connect(&cfg).await.expect("connect")
}

fn text(v: &Value) -> String {
    match v {
        Value::Int(n) => n.to_string(),
        Value::UInt(n) => n.to_string(),
        Value::Text(s) => s.clone(),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        other => format!("{other:?}"),
    }
}

async fn one(s: &Session, sql: &str) -> String {
    let r = s.query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    text(&r.rows[0][0])
}

#[tokio::test]
#[ignore = "needs a live stack"]
async fn commits_name_their_timestamp_and_tokens_carry_them() {
    let conn = connect("ryw-live").await;
    let s = conn.session(None).await.unwrap();
    s.query("CREATE DATABASE IF NOT EXISTS natlive")
        .await
        .unwrap();
    s.query("USE natlive").await.unwrap();
    s.query("CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY, v VARCHAR(20))")
        .await
        .unwrap();
    s.query("DELETE FROM t").await.unwrap();

    // Autocommit: the statement's Done names its commit.
    let w = s.query("INSERT INTO t VALUES (1, 'a')").await.unwrap();
    println!("insert: commit_ts {} token {:?}", w.commit_ts, w.ryw_token);
    assert!(w.commit_ts > 0, "an autocommit write names its commit");
    assert_eq!(w.ryw_token, ryw_token(w.commit_ts));
    assert_eq!(s.ryw_token(), w.ryw_token);
    // The session's token is the one SQL sees.
    assert_eq!(
        one(&s, "SELECT @sprig_read_token").await,
        w.commit_ts.to_string()
    );
    // A read commits nothing.
    let r = s.query("SELECT v FROM t WHERE id = 1").await.unwrap();
    assert_eq!(r.commit_ts, 0);
    assert_eq!(r.ryw_token, w.ryw_token);

    // In a transaction, only COMMIT names the commit.
    s.query("BEGIN").await.unwrap();
    let inside = s.query("INSERT INTO t VALUES (2, 'b')").await.unwrap();
    assert_eq!(inside.commit_ts, 0);
    assert!(inside.in_transaction);
    let c = s.query("COMMIT").await.unwrap();
    println!("commit: commit_ts {}", c.commit_ts);
    assert!(c.commit_ts > w.commit_ts, "COMMIT names a later commit");
    assert_eq!(ryw_ts(&c.ryw_token).unwrap(), c.commit_ts);

    // Another session, on another connection, reads after the token.
    let conn2 = connect("ryw-live-2").await;
    let s2 = conn2.session(Some("natlive")).await.unwrap();
    s2.read_after(&c.ryw_token);
    let r2 = s2.query("SELECT COUNT(*) FROM t").await.unwrap();
    assert_eq!(text(&r2.rows[0][0]), "2");
    assert!(
        ryw_ts(&r2.ryw_token).unwrap() >= c.commit_ts,
        "the token was taken"
    );
    assert!(ryw_ts(&s2.ryw_token()).unwrap() >= c.commit_ts);

    s.query("DROP TABLE t").await.unwrap();
    conn2.close().await;
    conn.close().await;
}

#[tokio::test]
#[ignore = "needs a live stack"]
async fn the_driver_and_application_show_in_the_sessions_attributes() {
    let conn = connect("attrs-live").await;
    let s = conn.session(None).await.unwrap();
    let r = s
        .query(
            "SELECT ATTR_NAME, ATTR_VALUE FROM performance_schema.session_connect_attrs \
             WHERE PROCESSLIST_ID = CONNECTION_ID() ORDER BY ORDINAL_POSITION",
        )
        .await
        .unwrap();
    let attrs: Vec<(String, String)> = r
        .rows
        .iter()
        .map(|row| (text(&row[0]), text(&row[1])))
        .collect();
    println!("attrs: {attrs:?}");
    let get = |k: &str| attrs.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    assert_eq!(get("_client_name"), Some("sprig-driver-rust"));
    assert_eq!(get("_client_version"), Some(env!("CARGO_PKG_VERSION")));
    assert_eq!(get("application"), Some("attrs-live"));
    conn.close().await;
}

#[tokio::test]
#[ignore = "needs a live stack"]
async fn a_pool_serves_many_tasks_and_never_lends_an_open_transaction() {
    let mut cfg = Config::new(
        &var("SPRIG_LIVE_GW1_NATIVE"),
        Login::Password {
            user: var("SPRIG_LIVE_USER"),
            password: var("SPRIG_LIVE_PASSWORD"),
        },
    );
    cfg.tls = Tls::Off;
    let setup = connect("pool-live").await;
    let s = setup.session(None).await.unwrap();
    s.query("CREATE DATABASE IF NOT EXISTS natpool")
        .await
        .unwrap();
    s.query("CREATE TABLE IF NOT EXISTS natpool.t (id BIGINT PRIMARY KEY)")
        .await
        .unwrap();
    s.query("DELETE FROM natpool.t").await.unwrap();
    let pool = sprig_driver::Pool::new(
        cfg,
        sprig_driver::PoolConfig {
            max_connections: 2,
            max_sessions: 8,
            database: Some("natpool".into()),
            ..sprig_driver::PoolConfig::default()
        },
    )
    .unwrap();
    let mut tasks = Vec::new();
    for t in 0..32i64 {
        let pool = pool.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..10i64 {
                let s = pool.get().await.unwrap();
                s.query_params("INSERT INTO t VALUES (?)", &[Value::Int(t * 100 + i)])
                    .await
                    .unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let st = pool.status();
    println!("pool: {st:?}");
    assert!(st.connections <= 2 && st.idle <= 8 && st.in_use == 0);
    assert_eq!(one(&s, "SELECT COUNT(*) FROM natpool.t").await, "320");
    // A session dropped inside a transaction rolls back and isn't reused.
    {
        let s = pool.get().await.unwrap();
        s.query("BEGIN").await.unwrap();
        s.query("INSERT INTO t VALUES (99999)").await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut every = Vec::new();
    for _ in 0..8 {
        let p = pool.get().await.unwrap();
        assert!(!p.in_transaction());
        assert_eq!(one(&p, "SELECT COUNT(*) FROM t").await, "320");
        every.push(p);
    }
    drop(every);
    s.query("DROP DATABASE natpool").await.unwrap();
    pool.close();
    setup.close().await;
}
