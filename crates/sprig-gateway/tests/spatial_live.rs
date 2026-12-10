//! Spatial columns and functions on the engine through a running
//! deployment (SE1850 to SE1857), each port as its server:
//!
//! - a `POINT ... SRID 4326` column on 3306: `SHOW CREATE TABLE` with
//!   MySQL's versioned comment, a geometry of another SRID refused (3643),
//!   latitude-first text read and written, the Andoyer distance in metres;
//! - the same values from 3307 read planar, as MariaDB;
//! - what a spatial column refuses on both ports (1416, `INSERT IGNORE`
//!   included), and MariaDB's 1366 for another subtype;
//! - `SPATIAL` keys: the servers' checks, then 39960.
//!
//! ```sh
//! export SPRIG_TEST_ENGINE_PORTS=47306,47307   # a private deployment's mysql, mariadb ports
//! cargo test -p sprig-gateway --test spatial_live -- --ignored --nocapture
//! ```
//!
//! Logs in as `acme.app` (`tools/live/stack.sh tenant acme`), over TLS, or as
//! `SPRIG_TEST_ENGINE_USER` / `SPRIG_TEST_ENGINE_PASSWORD` when set.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr,
    clippy::too_many_lines,
    clippy::float_cmp,
    clippy::many_single_char_names,
    missing_docs
)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

const H: &str = "127.0.0.1";
const DB: &str = "spatial_live";

async fn login(port: u16) -> Conn {
    let o = OptsBuilder::default()
        .ip_or_hostname(H)
        .tcp_port(port)
        .user(Some(
            std::env::var("SPRIG_TEST_ENGINE_USER").unwrap_or_else(|_| "acme.app".into()),
        ))
        .pass(Some(
            std::env::var("SPRIG_TEST_ENGINE_PASSWORD").unwrap_or_else(|_| "sprig-dev-app".into()),
        ))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(o).await.expect("login")
}

fn ports() -> (u16, u16) {
    let p = std::env::var("SPRIG_TEST_ENGINE_PORTS").expect("SPRIG_TEST_ENGINE_PORTS");
    let mut it = p
        .split(',')
        .map(|x| x.trim().parse::<u16>().expect("a port"));
    (
        it.next().expect("mysql port"),
        it.next().expect("mariadb port"),
    )
}

fn code(e: &mysql_async::Error) -> u16 {
    match e {
        mysql_async::Error::Server(s) => s.code,
        _ => 0,
    }
}

async fn fails(c: &mut Conn, sql: &str) -> u16 {
    match c.query_drop(sql).await {
        Ok(()) => 0,
        Err(e) => code(&e),
    }
}

#[ignore = "live: needs SPRIG_TEST_ENGINE_PORTS; tools/live/README.md"]
#[tokio::test]
async fn spatial_columns_answer_as_each_server() {
    let (my, ma) = ports();
    let mut m = login(my).await;
    let mut a = login(ma).await;
    m.query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await
        .unwrap();
    m.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    m.query_drop(format!(
        "CREATE TABLE {DB}.stores (id INT PRIMARY KEY, loc POINT NOT NULL SRID 4326, g GEOMETRY)"
    ))
    .await
    .unwrap();
    let (_, create): (String, String) = m
        .query_first(format!("SHOW CREATE TABLE {DB}.stores"))
        .await
        .unwrap()
        .unwrap();
    assert!(
        create.contains("`loc` point NOT NULL /*!80003 SRID 4326 */"),
        "{create}"
    );
    m.query_drop(format!(
        "INSERT INTO {DB}.stores VALUES (1, ST_GeomFromText('POINT(18.9 72.8)', 4326), POINT(1, 2)), \
         (3, ST_PointFromText('POINT(18.52 73.85)', 4326), NULL)"
    ))
    .await
    .unwrap();
    assert_eq!(
        fails(
            &mut m,
            &format!("INSERT INTO {DB}.stores VALUES (2, POINT(1, 2), NULL)")
        )
        .await,
        3643
    );
    // 3306: latitude first, metres on the ellipsoid (mysql:8.4's answer).
    let (wkt, x, d): (String, f64, f64) = m
        .query_first(format!(
            "SELECT ST_AsText(a.loc), ST_X(a.loc), ST_Distance(a.loc, b.loc) \
             FROM {DB}.stores a JOIN {DB}.stores b ON b.id = 3 WHERE a.id = 1"
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(wkt, "POINT(18.9 72.8)");
    assert_eq!(x, 18.9);
    assert_eq!(d, 118_464.622_003_810_35);
    // 3307: the same bytes, planar and longitude first, as MariaDB.
    let (wkt, x): (String, f64) = a
        .query_first(format!(
            "SELECT ST_AsText(loc), ST_X(loc) FROM {DB}.stores WHERE id = 1"
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(wkt, "POINT(72.8 18.9)");
    assert_eq!(x, 72.8);
    // What a spatial column refuses.
    for c in [&mut m, &mut a] {
        assert_eq!(
            fails(c, &format!("INSERT INTO {DB}.stores (id, loc, g) VALUES (5, ST_GeomFromText('POINT(1 1)', 4326), 'x')")).await,
            1416
        );
        assert_eq!(
            fails(c, &format!("INSERT IGNORE INTO {DB}.stores (id, loc, g) VALUES (6, ST_GeomFromText('POINT(1 1)', 4326), 1)")).await,
            1416
        );
    }
    assert_eq!(
        fails(
            &mut a,
            &format!(
                "INSERT INTO {DB}.stores (id, loc) VALUES (7, ST_GeomFromText('LINESTRING(0 0,1 1)', 4326))"
            )
        )
        .await,
        1366
    );
    // Errors as each server: 3037 on 3306, NULL on 3307.
    assert_eq!(
        fails(&mut m, "SELECT ST_GeomFromText('POINT(1)')").await,
        3037
    );
    let n: Option<Option<Vec<u8>>> = a
        .query_first("SELECT ST_GeomFromText('POINT(1)')")
        .await
        .unwrap();
    assert_eq!(n, Some(None));
    // SPATIAL keys: the servers' checks, then the engine's refusal.
    assert_eq!(
        fails(
            &mut m,
            &format!("CREATE TABLE {DB}.k1 (g POINT, SPATIAL KEY (g))")
        )
        .await,
        1252
    );
    assert_eq!(
        fails(
            &mut a,
            &format!("CREATE TABLE {DB}.k2 (g POINT NOT NULL, SPATIAL KEY (g))")
        )
        .await,
        39960
    );
    m.query_drop(format!("DROP DATABASE {DB}")).await.unwrap();
}
