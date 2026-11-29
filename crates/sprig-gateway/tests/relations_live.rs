//! `ai.share_data` by every database a statement reads as the engine binds
//! it (`SessionExec::relations_of`): a view, a stored function (also one
//! that reads into a variable), a subquery, each over a table of a
//! database with sharing off, turns sharing off for an AI function
//! (39995, nothing sent); a statement reading only databases with sharing
//! on is never refused so (the engine's answer doesn't fail closed for
//! plain statements), on both ports.
//!
//! The provider model must be set and point nowhere: a call that shares is
//! then tried and fails some other way.
//!
//! Needs the local stack of `tools/live/stack.sh`, a tenant made by
//! `stack.sh tenant`, `ai.functions.model` set to a provider record whose
//! base URL nothing listens on:
//!
//! ```sh
//! tools/live/stack.sh up 1
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test relations_live -- --ignored --test-threads 1
//! ```
//!
//! Works in the databases `relsrc` and `relapp`, dropped at the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    missing_docs
)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

async fn conn(addr: &str, db: Option<&str>) -> Conn {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name(db)
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    Conn::new(opts).await.unwrap()
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// The statement's error code (0: it succeeded).
async fn code(c: &mut Conn, q: &str) -> u16 {
    match c.query_drop(q).await {
        Ok(()) => 0,
        Err(mysql_async::Error::Server(e)) => e.code,
        Err(e) => panic!("{q}: {e}"),
    }
}

#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB and a provider model; see the file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn share_data_follows_what_the_engine_binds() {
    let my = var("SPRIG_LIVE_GW1_MYSQL");
    let maria = var("SPRIG_LIVE_GW1_MARIADB");
    let mut c = conn(&maria, None).await;
    must(
        &mut c,
        "ALTER TENANT SPRIG SET (ai.functions.enabled = TRUE, ai.share_data = TRUE)",
    )
    .await;
    for d in ["relsrc", "relapp"] {
        must(&mut c, &format!("DROP DATABASE IF EXISTS {d}")).await;
        must(&mut c, &format!("CREATE DATABASE {d}")).await;
    }
    must(
        &mut c,
        "CREATE TABLE relsrc.secret (id INT PRIMARY KEY, body TEXT)",
    )
    .await;
    must(&mut c, "INSERT INTO relsrc.secret VALUES (1, 'the secret')").await;
    must(
        &mut c,
        "ALTER DATABASE relsrc SPRIG SET (ai.share_data = FALSE)",
    )
    .await;
    must(&mut c, "USE relapp").await;
    must(&mut c, "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)").await;
    must(&mut c, "INSERT INTO docs VALUES (1, 'an open note')").await;
    must(
        &mut c,
        "CREATE VIEW v_secret AS SELECT id, body FROM relsrc.secret",
    )
    .await;
    must(
        &mut c,
        "CREATE FUNCTION f_secret() RETURNS TEXT READS SQL DATA \
         RETURN (SELECT body FROM relsrc.secret WHERE id = 1)",
    )
    .await;
    must(
        &mut c,
        "CREATE FUNCTION f_into() RETURNS TEXT READS SQL DATA BEGIN \
         DECLARE x TEXT; SELECT body INTO x FROM relsrc.secret WHERE id = 1; RETURN x; END",
    )
    .await;
    must(
        &mut c,
        "CREATE FUNCTION f_plain(s TEXT) RETURNS TEXT DETERMINISTIC RETURN CONCAT('<', s, '>')",
    )
    .await;
    // Settings reach the session's catalog.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let refused = [
        "SELECT AI_SUMMARIZE(body) FROM v_secret",
        "SELECT AI_SUMMARIZE(f_secret())",
        "SELECT AI_SUMMARIZE(f_into()) FROM docs",
        "SELECT AI_SUMMARIZE(body) FROM docs WHERE id IN (SELECT id FROM relsrc.secret)",
        "SELECT AI_SUMMARIZE(f_plain(body)) FROM v_secret",
    ];
    let shared = [
        "SELECT AI_SUMMARIZE(body) FROM docs",
        "SELECT AI_SUMMARIZE(f_plain(body)) FROM docs",
        "SELECT AI_SUMMARIZE('a literal')",
        "SELECT id FROM docs WHERE AI_CLASSIFY(body, 'a', 'b') = 'a'",
    ];
    for (addr, port) in [(&maria, "MariaDB"), (&my, "MySQL")] {
        let mut s = conn(addr, Some("relapp")).await;
        for q in refused {
            let e = code(&mut s, q).await;
            println!("{port}: {q}: {e}");
            assert_eq!(e, 39995, "{port}: {q}");
        }
        for q in shared {
            let e = code(&mut s, q).await;
            println!("{port}: {q}: {e}");
            assert_ne!(e, 39995, "{port}: {q} was refused as not sharing");
        }
    }
    for d in ["relapp", "relsrc"] {
        must(&mut c, &format!("DROP DATABASE {d}")).await;
    }
}
