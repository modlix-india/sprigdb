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
//! Runs on the stack of `tools/live/stack.sh` (one gateway is enough; three
//! exercise the barrier across nodes):
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test online_ddl_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};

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
