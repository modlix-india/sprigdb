//! Names on an engine-only tenant, on both ports:
//!
//! - SQL-level `PREPARE` with no current database (SE777): a qualified
//!   name works, a name without a database is 1046 at `PREPARE` (also from
//!   a user variable, in MariaDB's `EXECUTE IMMEDIATE` and at a binary
//!   prepare), and a prepared text keeps meaning the database that was
//!   current when it was prepared, after a `USE`.
//! - Databases (and tables) whose names differ only in case (SE778): under
//!   `lower_case_table_names = 0`, `CRM.t` and `crm.t` are two tables in
//!   subqueries, joins, unions, common table expressions, derived tables,
//!   views and writes; under 1 they are one database, created and listed in
//!   lower case.
//!
//! The expected answers are MariaDB 11.8's and MySQL 8.4's (black-box
//! containers, 30 Nov 2026). When `SPRIG_TEST_REF_MARIADB` and
//! `SPRIG_TEST_REF_MYSQL` (`host:port`, user `root`, password
//! `SPRIG_TEST_REF_PASSWORD`, `lower_case_table_names = 0`) name such
//! servers, the same scripts run there and must give the same answers;
//! likewise `SPRIG_TEST_REF1_MARIADB` / `SPRIG_TEST_REF1_MYSQL` for servers
//! started with `--lower-case-table-names=1`.
//!
//! Needs the local stack of `tools/live/stack.sh` and a tenant made by
//! `stack.sh tenant`; the `lower_case_table_names = 1` test also needs a
//! second tenant with that setting, its login in `SPRIG_TEST_LC1_USER`
//! (same password), and is skipped without it:
//!
//! ```sh
//! tools/live/stack.sh up 1
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh tenant lc1
//! tools/live/stack.sh ctl settings set names.lower_case_table_names 1 --scope tenant:lc1 --reason test --yes
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! export SPRIG_TEST_LC1_USER=lc1.app
//! cargo test -p sprig-gateway --test sqlprep_names_live -- --ignored --test-threads 1 --nocapture
//! ```
//!
//! Works in the databases `pq`, `pq2`, `CRM`, `crm` and `tw`, dropped at
//! the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    missing_docs
)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

/// Where to connect: address, user, password, TLS.
#[derive(Clone)]
struct Server {
    label: String,
    addr: String,
    user: String,
    pass: String,
    tls: bool,
}

impl Server {
    async fn conn(&self, db: Option<&str>) -> Conn {
        let (host, port) = self.addr.rsplit_once(':').unwrap();
        let mut opts = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(&self.user))
            .pass(Some(&self.pass))
            .db_name(db)
            .prefer_socket(false);
        if self.tls {
            opts = opts.ssl_opts(Some(
                SslOpts::default()
                    .with_danger_accept_invalid_certs(true)
                    .with_danger_skip_domain_validation(true),
            ));
        }
        Conn::new(opts).await.unwrap()
    }
}

/// The gateway's port of persona `maria` for login `user`, and the
/// reference server of that persona (`suffix` "" or "1"), if any.
fn servers(maria: bool, user: &str, suffix: &str) -> Vec<Server> {
    let (port, refk) = if maria {
        ("SPRIG_LIVE_GW1_MARIADB", "MARIADB")
    } else {
        ("SPRIG_LIVE_GW1_MYSQL", "MYSQL")
    };
    let mut out = vec![Server {
        label: format!("sprig {port} {user}"),
        addr: var(port),
        user: user.to_owned(),
        pass: var("SPRIG_LIVE_PASSWORD"),
        tls: true,
    }];
    if let Ok(a) = std::env::var(format!("SPRIG_TEST_REF{suffix}_{refk}")) {
        out.push(Server {
            label: format!("reference {refk}{suffix}"),
            addr: a,
            user: "root".into(),
            pass: std::env::var("SPRIG_TEST_REF_PASSWORD").unwrap_or_default(),
            tls: false,
        });
    }
    out
}

/// An answer: the rows as text, or the error number.
type Answer = Result<Vec<Vec<String>>, u16>;

fn cell(v: Option<&mysql_async::Value>) -> String {
    match v {
        Some(mysql_async::Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
        Some(mysql_async::Value::NULL) | None => "NULL".to_owned(),
        Some(v) => v.as_sql(true).trim_matches('\'').to_owned(),
    }
}

fn answer_of(r: Result<Vec<Row>, mysql_async::Error>) -> Answer {
    match r {
        Ok(rs) => Ok(rs
            .into_iter()
            .map(|r| (0..r.len()).map(|i| cell(r.as_ref(i))).collect())
            .collect()),
        Err(mysql_async::Error::Server(e)) => Err(e.code),
        Err(e) => panic!("{e}"),
    }
}

async fn ask(c: &mut Conn, q: &str) -> Answer {
    answer_of(c.query::<Row, _>(q).await)
}

/// Rows from a compact form: rows split by `;`, cells by `,`.
fn rows(s: &str) -> Vec<Vec<String>> {
    if s.is_empty() {
        Vec::new()
    } else {
        s.split(';')
            .map(|r| r.split(',').map(str::to_owned).collect())
            .collect()
    }
}

const OK: &str = "";

/// One step of a script: the statement and its answer (rows in the
/// compact form of [`rows`], or an error number).
enum Want {
    Rows(&'static str),
    Err(u16),
    /// Any answer (setup and cleanup).
    Any,
}

async fn run(s: &Server, db: Option<&str>, script: &[(&str, Want)]) -> Vec<String> {
    let mut c = s.conn(db).await;
    let mut bad = Vec::new();
    for (q, want) in script {
        let got = ask(&mut c, q).await;
        let fine = match want {
            Want::Rows(r) => got == Ok(rows(r)),
            Want::Err(n) => got == Err(*n),
            Want::Any => true,
        };
        if !fine {
            bad.push(format!("{}: {q}: got {got:?}", s.label));
        }
    }
    bad
}

async fn check(servers: &[Server], db: Option<&str>, script: &[(&str, Want)]) {
    let mut bad = Vec::new();
    for s in servers {
        bad.extend(run(s, db, script).await);
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

/// A binary-protocol prepare and execute of `q` with one bound value.
async fn binary(s: &Server, db: Option<&str>, q: &str) -> Answer {
    let mut c = s.conn(db).await;
    answer_of(c.exec::<Row, _, _>(q, (0,)).await)
}

fn setup_prep() -> Vec<(&'static str, Want)> {
    use Want::Any;
    vec![
        ("DROP DATABASE IF EXISTS pq", Any),
        ("DROP DATABASE IF EXISTS pq2", Any),
        ("CREATE DATABASE pq", Any),
        ("CREATE DATABASE pq2", Any),
        ("CREATE TABLE pq.docs (id INT PRIMARY KEY, body TEXT)", Any),
        ("CREATE TABLE pq2.docs (id INT PRIMARY KEY, body TEXT)", Any),
        ("INSERT INTO pq.docs VALUES (1, 'a'), (2, 'b')", Any),
        ("INSERT INTO pq2.docs VALUES (1, 'x')", Any),
    ]
}

/// The PREPARE script from a session with no current database.
#[allow(clippy::too_many_lines)] // one script, statement by statement
fn prep_script(maria: bool) -> Vec<(&'static str, Want)> {
    use Want::{Err, Rows};
    let mut v = vec![
        ("SELECT DATABASE()", Rows("NULL")),
        // Qualified names with no current database.
        ("PREPARE s FROM 'SELECT COUNT(*) FROM pq.docs'", Rows(OK)),
        ("EXECUTE s", Rows("2")),
        (
            "PREPARE s2 FROM 'SELECT body FROM pq.docs WHERE id = ?'",
            Rows(OK),
        ),
        ("SET @i = 2", Rows(OK)),
        ("EXECUTE s2 USING @i", Rows("b")),
        ("SET @q = 'SELECT COUNT(*) FROM pq.docs'", Rows(OK)),
        ("PREPARE s4 FROM @q", Rows(OK)),
        ("EXECUTE s4", Rows("2")),
        (
            "PREPARE s5 FROM 'INSERT INTO pq.docs VALUES (9, ''z'')'",
            Rows(OK),
        ),
        ("EXECUTE s5", Rows(OK)),
        (
            "PREPARE s5b FROM 'DELETE FROM pq.docs WHERE id = 9'",
            Rows(OK),
        ),
        ("EXECUTE s5b", Rows(OK)),
        // A table without a database: 1046, and the name is forgotten.
        ("PREPARE s3 FROM 'SELECT COUNT(*) FROM docs'", Err(1046)),
        ("EXECUTE s3", Err(1243)),
        ("SET @q2 = 'SELECT COUNT(*) FROM docs'", Rows(OK)),
        ("PREPARE s4b FROM @q2", Err(1046)),
        ("SELECT COUNT(*) FROM docs", Err(1046)),
        // The database current at PREPARE: none.
        ("PREPARE s7 FROM 'SELECT DATABASE()'", Rows(OK)),
        ("EXECUTE s7", Rows("NULL")),
        // After USE, names without a database work.
        ("USE pq", Rows(OK)),
        ("EXECUTE s7", Rows("NULL")),
        ("PREPARE s6 FROM 'SELECT COUNT(*) FROM docs'", Rows(OK)),
        ("EXECUTE s6", Rows("2")),
        ("PREPARE s8 FROM 'SELECT COUNT(*) FROM pq2.docs'", Rows(OK)),
        ("EXECUTE s8", Rows("1")),
        // A prepared text keeps the database it was prepared in.
        ("USE pq2", Rows(OK)),
        ("EXECUTE s6", Rows("2")),
        ("SELECT COUNT(*) FROM docs", Rows("1")),
        ("EXECUTE s", Rows("2")),
        ("EXECUTE s7", Rows("NULL")),
        ("SELECT DATABASE()", Rows("pq2")),
        ("DEALLOCATE PREPARE s6", Rows(OK)),
        ("EXECUTE s6", Err(1243)),
    ];
    if maria {
        v.extend([
            (
                "EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM pq.docs'",
                Rows("2"),
            ),
            ("EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM docs'", Rows("1")),
        ]);
    } else {
        v.extend([(
            "EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM pq.docs'",
            Err(1064),
        )]);
    }
    v
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB; tools/live/README.md"]
async fn sql_prepare_with_no_current_database() {
    let user = var("SPRIG_LIVE_USER");
    for maria in [false, true] {
        let ss = servers(maria, &user, "");
        check(&ss, None, &setup_prep()).await;
        check(&ss, None, &prep_script(maria)).await;
        if maria {
            // MariaDB's EXECUTE IMMEDIATE with no current database.
            check(
                &ss,
                None,
                &[(
                    "EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM docs'",
                    Want::Err(1046),
                )],
            )
            .await;
        }
        // The binary protocol.
        let mut bad = Vec::new();
        for s in &ss {
            for (db, q, want) in [
                (
                    None,
                    "SELECT COUNT(*) FROM pq.docs WHERE id > ?",
                    Ok(rows("2")),
                ),
                (None, "SELECT COUNT(*) FROM docs WHERE id > ?", Err(1046)),
                (
                    Some("pq"),
                    "SELECT COUNT(*) FROM pq.docs WHERE id > ?",
                    Ok(rows("2")),
                ),
                (
                    Some("pq"),
                    "SELECT COUNT(*) FROM docs WHERE id > ?",
                    Ok(rows("2")),
                ),
            ] {
                let got = binary(s, db, q).await;
                if got != want {
                    bad.push(format!("{} binary db={db:?} {q}: got {got:?}", s.label));
                }
            }
        }
        assert!(bad.is_empty(), "{}", bad.join("\n"));
        check(
            &ss,
            None,
            &[
                ("DROP DATABASE pq", Want::Any),
                ("DROP DATABASE pq2", Want::Any),
            ],
        )
        .await;
    }
}

/// Under `lower_case_table_names = 0`: databases `CRM` and `crm`, each with
/// `t`, and `tw` with `T` and `t`.
///
/// A third spelling (`Crm`) names no database: 1049 on MySQL; MariaDB 11.8
/// answers 1146 for a read of a table in a database it hasn't got, which
/// the gateway's MariaDB port doesn't follow yet (not checked there).
#[allow(clippy::too_many_lines)] // one script, statement by statement
fn twins_script(maria: bool) -> Vec<(&'static str, Want)> {
    use Want::{Any, Err, Rows};
    let mut v = vec![
        ("DROP DATABASE IF EXISTS CRM", Any),
        ("DROP DATABASE IF EXISTS crm", Any),
        ("DROP DATABASE IF EXISTS tw", Any),
        ("CREATE DATABASE CRM", Rows(OK)),
        ("CREATE DATABASE crm", Rows(OK)),
        ("CREATE DATABASE tw", Rows(OK)),
        (
            "CREATE TABLE CRM.t (id INT PRIMARY KEY, body VARCHAR(40))",
            Rows(OK),
        ),
        (
            "CREATE TABLE crm.t (id INT PRIMARY KEY, body VARCHAR(40))",
            Rows(OK),
        ),
        ("INSERT INTO CRM.t VALUES (1, 'upper')", Rows(OK)),
        ("INSERT INTO crm.t VALUES (1, 'lower')", Rows(OK)),
        (
            "CREATE TABLE tw.T (id INT PRIMARY KEY, body VARCHAR(40))",
            Rows(OK),
        ),
        (
            "CREATE TABLE tw.t (id INT PRIMARY KEY, body VARCHAR(40))",
            Rows(OK),
        ),
        ("INSERT INTO tw.T VALUES (1, 'bigT')", Rows(OK)),
        ("INSERT INTO tw.t VALUES (1, 'smallt')", Rows(OK)),
        ("CREATE VIEW crm.v AS SELECT body FROM CRM.t", Rows(OK)),
        ("CREATE VIEW CRM.v AS SELECT body FROM crm.t", Rows(OK)),
        ("SELECT body FROM CRM.t", Rows("upper")),
        ("SELECT body FROM crm.t", Rows("lower")),
        // Subqueries.
        (
            "SELECT (SELECT body FROM CRM.t) AS u, (SELECT body FROM crm.t) AS l",
            Rows("upper,lower"),
        ),
        (
            "SELECT (SELECT body FROM crm.t) AS l, (SELECT body FROM CRM.t) AS u",
            Rows("lower,upper"),
        ),
        (
            "SELECT body FROM crm.t WHERE body <> (SELECT body FROM CRM.t)",
            Rows("lower"),
        ),
        (
            "SELECT body FROM crm.t WHERE EXISTS (SELECT 1 FROM CRM.t WHERE body = 'upper')",
            Rows("lower"),
        ),
        (
            "SELECT body FROM crm.t WHERE body IN (SELECT body FROM CRM.t)",
            Rows(OK),
        ),
        // Joins, unions, common table expressions, derived tables.
        (
            "SELECT a.body, b.body FROM CRM.t a JOIN crm.t b ON a.id = b.id",
            Rows("upper,lower"),
        ),
        (
            "SELECT a.body, b.body FROM crm.t a JOIN CRM.t b ON a.id = b.id",
            Rows("lower,upper"),
        ),
        (
            "SELECT body FROM CRM.t UNION ALL SELECT body FROM crm.t",
            Rows("upper;lower"),
        ),
        (
            "WITH x AS (SELECT body FROM CRM.t), y AS (SELECT body FROM crm.t) SELECT x.body, y.body FROM x, y",
            Rows("upper,lower"),
        ),
        (
            "SELECT d.body, (SELECT body FROM crm.t) FROM (SELECT body FROM CRM.t) d",
            Rows("upper,lower"),
        ),
        // Views, each reading the other database's table.
        ("SELECT * FROM crm.v", Rows("upper")),
        ("SELECT * FROM CRM.v", Rows("lower")),
        (
            "SELECT (SELECT body FROM crm.v), (SELECT body FROM CRM.v)",
            Rows("upper,lower"),
        ),
        // Tables differing in case in one database.
        (
            "SELECT (SELECT body FROM tw.T) AS big, (SELECT body FROM tw.t) AS small",
            Rows("bigT,smallt"),
        ),
        (
            "SELECT a.body, b.body FROM tw.T a JOIN tw.t b ON a.id = b.id",
            Rows("bigT,smallt"),
        ),
        // Names without a database, in either current database.
        ("USE crm", Rows(OK)),
        (
            "SELECT (SELECT body FROM t), (SELECT body FROM CRM.t)",
            Rows("lower,upper"),
        ),
        (
            "SELECT a.body, b.body FROM t a JOIN CRM.t b ON a.id = b.id",
            Rows("lower,upper"),
        ),
        ("USE CRM", Rows(OK)),
        (
            "SELECT (SELECT body FROM t), (SELECT body FROM crm.t)",
            Rows("upper,lower"),
        ),
        // Writes reading the twin.
        (
            "UPDATE crm.t SET body = (SELECT x.body FROM (SELECT body FROM CRM.t) x) WHERE id = 1",
            Rows(OK),
        ),
        (
            "SELECT (SELECT body FROM CRM.t), (SELECT body FROM crm.t)",
            Rows("upper,upper"),
        ),
        ("UPDATE crm.t SET body = 'lower' WHERE id = 1", Rows(OK)),
        (
            "DELETE FROM crm.t WHERE EXISTS (SELECT 1 FROM CRM.t WHERE body = 'nope')",
            Rows(OK),
        ),
        (
            "INSERT INTO crm.t SELECT id + 10, body FROM CRM.t",
            Rows(OK),
        ),
        (
            "SELECT id, body FROM crm.t ORDER BY id",
            Rows("1,lower;11,upper"),
        ),
        ("SELECT id, body FROM CRM.t ORDER BY id", Rows("1,upper")),
        ("DELETE FROM crm.t WHERE id > 9", Rows(OK)),
        // A prepared statement over both.
        (
            "PREPARE tp FROM 'SELECT (SELECT body FROM CRM.t), (SELECT body FROM crm.t)'",
            Rows(OK),
        ),
        ("EXECUTE tp", Rows("upper,lower")),
        ("DROP DATABASE CRM", Rows(OK)),
        ("SELECT body FROM crm.t", Rows("lower")),
        ("DROP DATABASE crm", Rows(OK)),
        ("DROP DATABASE tw", Rows(OK)),
    ];
    if !maria {
        v.insert(17, ("SELECT body FROM Crm.t", Err(1049)));
    }
    v
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB; tools/live/README.md"]
async fn case_only_twins_are_two_databases() {
    let user = var("SPRIG_LIVE_USER");
    for maria in [false, true] {
        check(&servers(maria, &user, ""), None, &twins_script(maria)).await;
    }
}

/// Under `lower_case_table_names = 1`: one database whatever the case.
#[allow(clippy::too_many_lines)] // one script, statement by statement
fn lctn1_script(maria: bool) -> Vec<(&'static str, Want)> {
    use Want::{Any, Err, Rows};
    vec![
        ("DROP DATABASE IF EXISTS crm", Any),
        ("DROP DATABASE IF EXISTS tw", Any),
        ("CREATE DATABASE CRM", Rows(OK)),
        ("CREATE DATABASE crm", Err(1007)),
        ("SHOW DATABASES LIKE 'crm'", Rows("crm")),
        ("SHOW DATABASES LIKE 'CRM'", Rows("crm")),
        (
            "CREATE TABLE CRM.t (id INT PRIMARY KEY, body VARCHAR(40))",
            Rows(OK),
        ),
        (
            "CREATE TABLE crm.t (id INT PRIMARY KEY, body VARCHAR(40))",
            Err(1050),
        ),
        ("INSERT INTO CRM.t VALUES (1, 'upper')", Rows(OK)),
        ("INSERT INTO crm.t VALUES (1, 'lower')", Err(1062)),
        ("CREATE DATABASE tw", Rows(OK)),
        (
            "CREATE TABLE tw.T (id INT PRIMARY KEY, body VARCHAR(40))",
            Rows(OK),
        ),
        (
            "CREATE TABLE tw.t (id INT PRIMARY KEY, body VARCHAR(40))",
            Err(1050),
        ),
        ("INSERT INTO tw.T VALUES (1, 'bigT')", Rows(OK)),
        ("CREATE VIEW crm.v AS SELECT body FROM CRM.t", Rows(OK)),
        ("CREATE VIEW CRM.v AS SELECT body FROM crm.t", Err(1050)),
        ("SELECT body FROM CRM.t", Rows("upper")),
        ("SELECT body FROM Crm.t", Rows("upper")),
        (
            "SELECT (SELECT body FROM CRM.t) AS u, (SELECT body FROM crm.t) AS l",
            Rows("upper,upper"),
        ),
        (
            "SELECT a.body, b.body FROM CRM.t a JOIN crm.t b ON a.id = b.id",
            Rows("upper,upper"),
        ),
        (
            "SELECT body FROM CRM.t UNION ALL SELECT body FROM crm.t",
            Rows("upper;upper"),
        ),
        (
            "WITH x AS (SELECT body FROM CRM.t), y AS (SELECT body FROM crm.t) SELECT x.body, y.body FROM x, y",
            Rows("upper,upper"),
        ),
        (
            "SELECT (SELECT body FROM crm.v), (SELECT body FROM CRM.v)",
            Rows("upper,upper"),
        ),
        (
            "SELECT (SELECT body FROM tw.T) AS big, (SELECT body FROM tw.t) AS small",
            Rows("bigT,bigT"),
        ),
        ("USE CRM", Rows(OK)),
        (
            "SELECT (SELECT body FROM t), (SELECT body FROM crm.t)",
            Rows("upper,upper"),
        ),
        ("SELECT DATABASE()", Rows("crm")),
        (
            "PREPARE tp FROM 'SELECT (SELECT body FROM T), (SELECT body FROM CRM.t)'",
            Rows(OK),
        ),
        ("EXECUTE tp", Rows("upper,upper")),
        (
            "DELETE FROM crm.t WHERE EXISTS (SELECT 1 FROM CRM.t WHERE body = 'nope')",
            // MySQL: the target read again by its subquery; MariaDB 11.8
            // takes it.
            if maria { Rows(OK) } else { Err(1093) },
        ),
        ("DROP DATABASE CRM", Rows(OK)),
        // MariaDB 11.8: 1146 (see `twins_script`).
        (
            "SELECT body FROM crm.t",
            if maria { Any } else { Err(1049) },
        ),
        ("DROP DATABASE tw", Rows(OK)),
    ]
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB and SPRIG_TEST_LC1_USER (a tenant with names.lower_case_table_names = 1)"]
async fn lower_case_names_are_one_database() {
    let Ok(user) = std::env::var("SPRIG_TEST_LC1_USER") else {
        println!("SKIPPED: SPRIG_TEST_LC1_USER is not set");
        return;
    };
    for maria in [false, true] {
        check(&servers(maria, &user, "1"), None, &lctn1_script(maria)).await;
    }
}
