//! The error codes clients key on, over the native protocol (port 54726),
//! which answers as the MySQL port does (SE2010–SE2013): text that isn't
//! SQL is 1064 near where it stops, SQL the engine doesn't run yet is
//! 39960, and a variable MySQL 8.4 hasn't got is 1193.
//!
//! ```text
//! eval "$(tools/live/stack.sh env acme sprig-dev-app | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-driver --test errors_live -- --ignored
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

use std::time::Duration;

use sprig_driver::{Config, Connection, Error, Login, Tls};

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: run against a live stack"))
}

#[tokio::test]
#[ignore = "needs a live stack"]
async fn errors_carry_mysqls_codes() {
    let mut cfg = Config::new(
        &var("SPRIG_LIVE_GW1_NATIVE"),
        Login::Password {
            user: var("SPRIG_LIVE_USER"),
            password: var("SPRIG_LIVE_PASSWORD"),
        },
    );
    cfg.tls = Tls::Off;
    cfg.connect_timeout = Duration::from_secs(10);
    let conn = Connection::connect(&cfg).await.expect("connect");
    let s = conn.session(None).await.unwrap();
    s.query("CREATE DATABASE IF NOT EXISTS errfix_native")
        .await
        .unwrap();
    s.query("USE errfix_native").await.unwrap();
    s.query("CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY, a INT)")
        .await
        .unwrap();
    for (sql, code, piece) in [
        (
            "SELECT FROM nowhere",
            1064,
            "MySQL server version for the right syntax to use near 'FROM nowhere' at line 1",
        ),
        ("SELECT * FROM t WHERE", 1064, "near '' at line 1"),
        ("HELP 'select'", 39960, "HELP"),
        (
            "SELECT @@tx_isolation",
            1193,
            "Unknown system variable 'tx_isolation'",
        ),
        ("UPDATE t SET a = nosuch", 1054, "in 'field list'"),
    ] {
        match s.query(sql).await {
            Err(Error::Server(e)) => {
                assert_eq!(e.code, code, "{sql}: {e}");
                assert!(e.message.contains(piece), "{sql}: {e}");
                if code == 1064 {
                    assert_eq!(e.sqlstate, "42000", "{sql}: {e}");
                }
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
    // A variable's value is computed first, as MySQL takes it.
    s.query("SET sql_select_limit = @@session.sql_select_limit")
        .await
        .unwrap();
    s.query("DROP DATABASE errfix_native").await.unwrap();
}
