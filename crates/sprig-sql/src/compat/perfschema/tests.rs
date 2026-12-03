use super::*;
use sprig_proto_mysql::packets::Persona;

fn vars() -> PersonaVars {
    PersonaVars::new(Persona::MySql84, "8.4.8-SprigDB")
        .with_session(Some("STRICT_TRANS_TABLES"), Some("0.5"))
}

fn session<'a>(
    v: &'a PersonaVars,
    attrs: &'a [(String, String)],
    db: Option<&'a str>,
) -> PsSession<'a> {
    static STATUS: &[(&str, String)] = &[];
    PsSession {
        vars: v,
        owned_vars: &[],
        status: STATUS,
        uptime: 42,
        connection_id: 7,
        connect_attrs: attrs,
        current_db: db,
        digests: &[],
    }
}

fn rw(sql: &str, db: Option<&str>) -> Option<Result<String, WireError>> {
    let v = vars();
    let attrs = vec![
        ("_client_name".to_owned(), "libmysql".to_owned()),
        ("program_name".to_owned(), "mysql".to_owned()),
    ];
    let s = session(&v, &attrs, db);
    rewrite(sql.as_bytes(), &LexOptions::mysql84(), &s)
        .map(|r| r.map(|b| String::from_utf8(b).unwrap()))
}

fn ok(sql: &str) -> String {
    rw(sql, None).expect("rewritten").expect("no error")
}

#[test]
fn leaves_other_statements_alone() {
    assert!(rw("SELECT 1", None).is_none());
    assert!(rw("SELECT a FROM sysx.t", None).is_none());
    assert!(rw("SELECT thread_id FROM t", None).is_none());
    assert!(rw("SELECT 'performance_schema.threads'", None).is_none());
}

#[test]
fn every_catalog_object_has_columns() {
    assert_eq!(catalog::OBJECTS.len(), 215);
    for (s, t, cols) in catalog::OBJECTS {
        assert!(!cols.is_empty(), "{s}.{t}");
        for c in cols.split(';') {
            assert!(c.contains(':'), "{s}.{t}: {c}");
        }
    }
}

#[test]
fn session_variables_carry_the_persona() {
    let sql = ok(
        "SELECT VARIABLE_VALUE FROM performance_schema.session_variables WHERE VARIABLE_NAME = 'version'",
    );
    assert!(
        sql.starts_with("SELECT VARIABLE_VALUE FROM (SELECT LOWER(VARIABLE_NAME) AS VARIABLE_NAME"),
        "{sql}"
    );
    assert!(sql.contains("FROM information_schema.SESSION_VARIABLES WHERE LOWER(VARIABLE_NAME) NOT IN ('version', "), "{sql}");
    assert!(
        sql.contains("UNION ALL SELECT 'version', '8.4.8-SprigDB'"),
        "{sql}"
    );
    assert!(
        sql.contains("UNION ALL SELECT 'sql_mode', 'STRICT_TRANS_TABLES'"),
        "{sql}"
    );
    assert!(
        sql.contains("UNION ALL SELECT 'max_execution_time', '500'"),
        "{sql}"
    );
    assert!(
        sql.contains("UNION ALL SELECT 'performance_schema', 'ON'"),
        "{sql}"
    );
    assert!(
        sql.contains("WHEN 'utf8mb4_uca1400_ai_ci' THEN 'utf8mb4_0900_ai_ci'"),
        "{sql}"
    );
    assert!(
        sql.ends_with(") AS `session_variables` WHERE VARIABLE_NAME = 'version'"),
        "{sql}"
    );
    // Global: MySQL's default sql_mode.
    let g = ok("SELECT * FROM performance_schema.global_variables g");
    assert!(
        g.contains("UNION ALL SELECT 'sql_mode', 'ONLY_FULL_GROUP_BY,"),
        "{g}"
    );
    assert!(g.ends_with(") g"), "{g}");
}

#[test]
fn status_names_in_mysqls_case() {
    let v = vars();
    let status = [
        ("Com_select", "3".to_owned()),
        ("Questions", "9".to_owned()),
    ];
    let s = PsSession {
        status: &status,
        ..session(&v, &[], None)
    };
    let sql = String::from_utf8(
        rewrite(
            b"SELECT * FROM performance_schema.session_status",
            &LexOptions::mysql84(),
            &s,
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    assert!(
        sql.contains("CONCAT(UPPER(LEFT(VARIABLE_NAME, 1)), LOWER(SUBSTR(VARIABLE_NAME, 2)))"),
        "{sql}"
    );
    assert!(
        sql.contains(
            "<> 'COM_' AND UPPER(VARIABLE_NAME) NOT IN ('QUESTIONS', 'THREADS_CONNECTED')"
        ),
        "{sql}"
    );
    assert!(
        sql.contains("UNION ALL SELECT 'Questions', '9' UNION ALL SELECT 'Threads_connected'"),
        "{sql}"
    );
    assert!(!sql.contains("'Com_select'"), "{sql}");
    let g = ok("SELECT * FROM performance_schema.global_status");
    assert!(g.contains("SELECT 'Uptime', '42'"), "{g}");
    assert!(g.contains("SELECT 'Threads_connected', (SELECT CAST(COUNT(*) AS CHAR) FROM information_schema.PROCESSLIST)"), "{g}");
}

#[test]
fn threads_come_from_the_tenants_processlist() {
    let sql = ok(
        "SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID = CONNECTION_ID()",
    );
    assert!(
        sql.contains("FROM information_schema.PROCESSLIST) AS `threads` WHERE"),
        "{sql}"
    );
    let sql = ok(
        "SELECT t.thread_id, performance_schema.threads.name FROM `performance_schema`.`threads` t",
    );
    assert!(!sql.contains("performance_schema.threads.name"), "{sql}");
    assert!(sql.contains(", `threads`.name FROM (SELECT"), "{sql}");
    assert!(sql.ends_with("information_schema.PROCESSLIST) t"), "{sql}");
}

#[test]
fn connect_attrs_are_the_sessions() {
    let sql = ok(
        "SELECT ATTR_NAME, ATTR_VALUE FROM performance_schema.session_account_connect_attrs WHERE PROCESSLIST_ID = 7",
    );
    assert!(sql.contains("SELECT CAST(7 AS UNSIGNED) AS PROCESSLIST_ID, '_client_name' AS ATTR_NAME, 'libmysql' AS ATTR_VALUE, 0 AS ORDINAL_POSITION UNION ALL SELECT CAST(7 AS UNSIGNED) AS PROCESSLIST_ID, 'program_name'"), "{sql}");
}

#[test]
fn other_tables_are_empty_with_mysqls_columns() {
    let sql = ok("SELECT * FROM performance_schema.events_statements_summary_by_digest");
    assert!(sql.starts_with("SELECT * FROM (SELECT CAST(NULL AS CHAR(64)) AS `SCHEMA_NAME`, CAST(NULL AS CHAR(64)) AS `DIGEST`"), "{sql}");
    assert!(
        sql.ends_with(" LIMIT 0) AS `events_statements_summary_by_digest`"),
        "{sql}"
    );
    let sql = ok("SELECT * FROM sys.`x$schema_index_statistics`");
    assert!(
        sql.contains("LIMIT 0) AS `x$schema_index_statistics`"),
        "{sql}"
    );
}

#[test]
fn unknown_tables_fail_as_on_mysql() {
    let e = rw("SELECT * FROM performance_schema.nosuch", None)
        .unwrap()
        .unwrap_err();
    assert_eq!(e.code, 1146);
    assert_eq!(e.message, "Table 'performance_schema.nosuch' doesn't exist");
    let e = rw("SELECT * FROM sys.nosuch", None).unwrap().unwrap_err();
    assert_eq!(e.message, "Table 'sys.nosuch' doesn't exist");
}

#[test]
fn sys_views() {
    let sql = ok("SELECT * FROM sys.version");
    assert_eq!(
        sql,
        "SELECT * FROM (SELECT '2.1.3' AS sys_version, '8.4.8' AS mysql_version) AS `version`"
    );
    let sql = ok("SELECT conn_id, program_name FROM sys.session");
    assert!(
        sql.contains("CASE ID WHEN 7 THEN 'mysql' END AS program_name"),
        "{sql}"
    );
    assert!(
        sql.contains("FROM information_schema.PROCESSLIST WHERE COMMAND <> 'Daemon') AS `session`"),
        "{sql}"
    );
    let sql = ok("SELECT * FROM sys.schema_object_overview");
    assert!(
        sql.contains("FROM information_schema.STATISTICS GROUP BY TABLE_SCHEMA, INDEX_TYPE"),
        "{sql}"
    );
}

#[test]
fn unqualified_names_in_the_current_schema() {
    let sql = rw(
        "SELECT * FROM threads JOIN session_variables v ON 1, events_waits_current",
        Some("performance_schema"),
    )
    .unwrap()
    .unwrap();
    assert!(
        sql.starts_with("SELECT * FROM (SELECT CAST(ID AS UNSIGNED) AS THREAD_ID"),
        "{sql}"
    );
    assert!(
        sql.contains(") AS `threads` JOIN (SELECT LOWER(VARIABLE_NAME)"),
        "{sql}"
    );
    assert!(sql.contains(") v ON 1, (SELECT"), "{sql}");
    assert!(sql.ends_with("LIMIT 0) AS `events_waits_current`"), "{sql}");
    // A column named like a table isn't one; an unknown table fails.
    let sql = rw(
        "SELECT threads FROM session_status",
        Some("performance_schema"),
    )
    .unwrap()
    .unwrap();
    assert!(
        sql.starts_with("SELECT threads FROM (SELECT CONCAT("),
        "{sql}"
    );
    let e = rw("SELECT a FROM t", Some("performance_schema"))
        .unwrap()
        .unwrap_err();
    assert_eq!(e.message, "Table 'performance_schema.t' doesn't exist");
}

#[test]
fn functions() {
    let sql = ok("SELECT FORMAT_BYTES(1024) AS b");
    assert!(sql.starts_with("SELECT (CASE WHEN (1024) IS NULL THEN NULL WHEN ABS((1024)) >= 1152921504606846976 THEN"), "{sql}");
    assert!(sql.ends_with("' bytes') END) AS b"), "{sql}");
    // A whole item keeps the call's text as its name.
    let sql = ok("SELECT FORMAT_BYTES(1), sys.format_time(2) FROM t");
    assert!(sql.contains(" END) AS `FORMAT_BYTES(1)`, (CASE"), "{sql}");
    assert!(
        sql.ends_with(" END) AS `sys.format_time(2)` FROM t"),
        "{sql}"
    );
    let sql = ok("SELECT CONCAT(FORMAT_BYTES(1), 'x')");
    assert!(!sql.contains("AS `"), "{sql}");
    let sql = ok("SELECT sys.format_bytes(size) FROM t");
    assert!(
        sql.contains(
            " WHEN ABS((size)) >= 1024 THEN CONCAT(CAST((size) / 1024 AS DECIMAL(65,2)), ' KiB')"
        ),
        "{sql}"
    );
    let sql = ok("SELECT FORMAT_PICO_TIME(t) FROM x");
    assert!(sql.contains("' min')"), "{sql}");
    let sql = ok("SELECT sys.format_time(t) FROM x");
    assert!(
        sql.contains("CAST(CAST((t) AS DOUBLE) / 604800000000000000 AS DECIMAL(65,2)))), ' w')"),
        "{sql}"
    );
    assert_eq!(
        ok("SELECT PS_CURRENT_THREAD_ID() AS t"),
        "SELECT CAST(CONNECTION_ID() AS UNSIGNED) AS t"
    );
    assert_eq!(
        ok("SELECT sys.version_major(), sys.version_minor()"),
        "SELECT 8 AS `sys.version_major()`, 4 AS `sys.version_minor()`"
    );
    assert_eq!(
        ok("SELECT sys.quote_identifier('a`b') q"),
        "SELECT CONCAT('`', REPLACE(('a`b'), '`', '``'), '`') q"
    );
    // Nested: the inner call too.
    let sql = ok("SELECT FORMAT_BYTES(FORMAT_BYTES(1)) AS n");
    assert!(!sql.to_ascii_uppercase().contains("FORMAT_BYTES"), "{sql}");
    // A parameter is used once: left alone.
    assert!(rw("SELECT FORMAT_BYTES(?)", None).is_none());
}

#[test]
fn statement_digests() {
    // The gateway's digests in MySQL's digest summary and sys views.
    let v = vars();
    let d = [PsDigest {
        schema: Some("shop".to_owned()),
        digest: "00ab00cd00ef0011".to_owned(),
        text: "SELECT * FROM shop.t WHERE id = ?".to_owned(),
        count: 4,
        errors: 1,
        sum_us: 1_000,
        min_us: 100,
        max_us: 400,
        rows_sent: 3,
        first_seen_us: 1_700_000_000_000_001,
        last_seen_us: 1_700_000_100_250_000,
        p95_us: 512,
        ..PsDigest::default()
    }];
    let s = PsSession {
        digests: &d,
        ..session(&v, &[], None)
    };
    let rw = |q: &str| {
        String::from_utf8(
            rewrite(q.as_bytes(), &LexOptions::mysql84(), &s)
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    };
    let sql =
        rw("SELECT DIGEST, COUNT_STAR FROM performance_schema.events_statements_summary_by_digest");
    for want in [
        "CAST(`_sprig_dg`.`s` AS CHAR(64)) AS `SCHEMA_NAME`",
        "CAST(`_sprig_dg`.`d` AS CHAR(64)) AS `DIGEST`",
        "CAST(`_sprig_dg`.`n` AS UNSIGNED) AS `COUNT_STAR`",
        "CAST(`_sprig_dg`.`su` AS UNSIGNED) AS `SUM_TIMER_WAIT`",
        "CAST(`_sprig_dg`.`av` AS UNSIGNED) AS `AVG_TIMER_WAIT`",
        "CAST(0 AS UNSIGNED) AS `SUM_LOCK_TIME`",
        "CAST(FROM_UNIXTIME(`_sprig_dg`.`fs`) AS DATETIME(6)) AS `FIRST_SEEN`",
        "CAST(NULL AS CHAR(65535)) AS `QUERY_SAMPLE_TEXT`",
        // The values, in one JSON literal.
        "JSON_TABLE('[{",
        "\"s\":\"shop\"",
        "\"d\":\"00ab00cd00ef0011\"",
        "\"n\":4",
        "\"su\":1000000000",
        "\"av\":250000000",
        "\"fs\":\"1700000000.000001\"",
        "fs DECIMAL(20,6) PATH '$.fs'",
    ] {
        assert!(sql.contains(want), "{want} in {sql}");
    }
    assert!(!sql.contains("LIMIT 0"), "{sql}");
    let sa = rw("SELECT * FROM sys.statement_analysis");
    assert!(
        sa.contains("AS `total_latency`") && sa.contains("' us'"),
        "{sa}"
    );
    let xa = rw("SELECT * FROM sys.x$statement_analysis");
    assert!(
        xa.contains("CAST(`_sprig_dg`.`su` AS UNSIGNED) AS `total_latency`"),
        "{xa}"
    );
    let ew = rw("SELECT * FROM sys.statements_with_errors_or_warnings");
    assert!(
        ew.contains("ROUND(100 * `_sprig_dg`.`e` / `_sprig_dg`.`n`, 4)"),
        "{ew}"
    );
    // No digests: the empty table, as before.
    let none = String::from_utf8(
        rewrite(
            b"SELECT * FROM performance_schema.events_statements_summary_by_digest",
            &LexOptions::mysql84(),
            &session(&v, &[], None),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    assert!(none.contains("LIMIT 0"), "{none}");
    assert!(wants_digests(b"select * from sys.statement_analysis"));
    assert!(!wants_digests(b"select * from performance_schema.threads"));
    assert!(is_truncate_digests(
        b"TRUNCATE TABLE performance_schema.events_statements_summary_by_digest",
        None
    ));
    assert!(is_truncate_digests(
        b"truncate `events_statements_summary_by_digest`;",
        Some("performance_schema")
    ));
    assert!(!is_truncate_digests(
        b"TRUNCATE t",
        Some("performance_schema")
    ));
}

#[test]
fn show_tables_in_the_system_schemas() {
    // After `USE performance_schema`, and named.
    let s = rw("SHOW TABLES", Some("performance_schema"))
        .unwrap()
        .unwrap();
    assert!(
        s.contains("SELECT 'threads' AS `Tables_in_performance_schema`"),
        "{s}"
    );
    assert!(s.ends_with("ORDER BY 1"), "{s}");
    let s = rw("SHOW FULL TABLES FROM sys LIKE 'x$%'", None)
        .unwrap()
        .unwrap();
    assert!(s.contains("'VIEW' AS `Table_type`"), "{s}");
    assert!(s.contains("WHERE `Tables_in_sys` LIKE 'x$%'"), "{s}");
    assert!(
        s.starts_with("SELECT `Tables_in_sys` AS `Tables_in_sys (x$%)`, `Table_type` FROM"),
        "{s}"
    );
    assert!(rw("SHOW TABLES", Some("shop")).is_none());
    assert!(rw("SHOW TABLES FROM performance_schema WHERE 1", None).is_none());
}

#[test]
fn digests_stay_one_literal_and_are_capped() {
    // Ten thousand and one digests, one with a long text: the statement
    // holds MySQL's 10,000 most recent, as one JSON literal, and the long
    // text is cut at a space within 1,024 bytes.
    let v = vars();
    let long = format!("SELECT {}", vec!["a_column_name"; 200].join(" , "));
    let d: Vec<PsDigest> = (0..10_001u64)
        .map(|i| PsDigest {
            schema: Some("shop".to_owned()),
            digest: format!("{i:016x}"),
            text: if i == 10_000 {
                long.clone()
            } else {
                format!("SELECT {i}")
            },
            count: 1,
            last_seen_us: 1_700_000_000_000_000 + i,
            ..PsDigest::default()
        })
        .collect();
    let s = PsSession {
        digests: &d,
        ..session(&v, &[], None)
    };
    let sql = String::from_utf8(
        rewrite(
            b"SELECT COUNT(*) FROM performance_schema.events_statements_summary_by_digest",
            &LexOptions::mysql84(),
            &s,
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    assert_eq!(sql.matches("JSON_TABLE(").count(), 1);
    assert!(!sql.contains("UNION ALL"));
    // The oldest (digest 0) is the one left out.
    assert!(!sql.contains("\"d\":\"0000000000000000\""));
    assert!(sql.contains("\"d\":\"0000000000000001\""));
    let t = sql.split("\"t\":\"SELECT a_column_name").nth(1).unwrap();
    let text_len = "SELECT a_column_name".len() + t.find('"').unwrap();
    assert!(text_len <= 1024 && text_len > 1000, "{text_len}");
    assert!(sql.len() < 2_000_000, "{}", sql.len());
}

#[test]
fn long_digests_stay_under_the_packet_limit() {
    // Ten thousand digests with texts near the 1,024-byte cap, full of
    // quotes and backslashes that quoting doubles: the statement keeps the
    // most recent that fit and stays under MariaDB's default
    // `max_allowed_packet` (16 MiB).
    let v = vars();
    let text = format!(
        "SELECT `doc` FROM `c` WHERE JSON_VALUE(`doc`, '$.\"a\\\\b\"') = ? {}",
        "AND `x` = '\\\\' ".repeat(60)
    );
    let d: Vec<PsDigest> = (0..10_000u64)
        .map(|i| PsDigest {
            schema: Some("shop".to_owned()),
            digest: format!("{i:016x}"),
            text: text.clone(),
            count: 1,
            last_seen_us: 1_700_000_000_000_000 + i,
            ..PsDigest::default()
        })
        .collect();
    let s = PsSession {
        digests: &d,
        ..session(&v, &[], None)
    };
    let sql = rewrite(
        b"SELECT COUNT(*) FROM performance_schema.events_statements_summary_by_digest",
        &LexOptions::mysql84(),
        &s,
    )
    .unwrap()
    .unwrap();
    assert!(sql.len() < 16 << 20, "{}", sql.len());
    let sql = String::from_utf8(sql).unwrap();
    // The newest is kept, the oldest left out.
    assert!(sql.contains("\"d\":\"000000000000270f\""));
    assert!(!sql.contains("\"d\":\"0000000000000000\""));
}

/// The MariaDB port of an engine-only tenant: `performance_schema`'s tables
/// are there and empty (SE1186).
#[test]
fn mariadb_port_reads_empty_tables() {
    let o = LexOptions::mariadb();
    let q = String::from_utf8(
        rewrite_mariadb_empty(
            b"SELECT * FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime'",
            &o,
            None,
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    assert!(q.starts_with("SELECT * FROM (SELECT CAST(NULL AS "), "{q}");
    assert!(
        q.contains("AS `VARIABLE_NAME`") && q.contains("LIMIT 0) AS `global_status` WHERE"),
        "{q}"
    );
    let q = String::from_utf8(
        rewrite_mariadb_empty(
            b"SELECT g.VARIABLE_VALUE, performance_schema.session_status.VARIABLE_NAME FROM performance_schema.session_status, performance_schema.global_status g",
            &o,
            None,
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    assert!(q.contains("`session_status`.VARIABLE_NAME"), "{q}");
    assert!(q.contains("LIMIT 0) g"), "{q}");
    let e = rewrite_mariadb_empty(b"SELECT * FROM performance_schema.nope", &o, None)
        .unwrap()
        .unwrap_err();
    assert_eq!(e.code, 1146);
    assert!(rewrite_mariadb_empty(b"SELECT 'performance_schema'", &o, None).is_none());
    assert!(rewrite_mariadb_empty(b"SELECT 1", &o, None).is_none());
    // MariaDB's tables, not MySQL 8.4's (SE1288): `global_variables` is
    // MySQL's only, `setup_timers` and `users` are there.
    let e = rewrite_mariadb_empty(
        b"SELECT * FROM performance_schema.global_variables",
        &o,
        None,
    )
    .unwrap()
    .unwrap_err();
    assert_eq!(
        (e.code, e.message.as_str()),
        (
            1146,
            "Table 'performance_schema.global_variables' doesn't exist"
        )
    );
    let q = rewrite_mariadb_empty(b"SELECT * FROM performance_schema.setup_timers", &o, None)
        .unwrap()
        .unwrap();
    assert!(String::from_utf8(q).unwrap().contains("AS `TIMER_NAME`"));
    let q = rewrite_mariadb_empty(
        b"SHOW TABLES FROM performance_schema LIKE 'user%'",
        &o,
        None,
    )
    .unwrap()
    .unwrap();
    let q = String::from_utf8(q).unwrap();
    assert!(
        q.contains("AS `Tables_in_performance_schema (user%)`")
            && q.contains("'user_variables_by_thread'")
            && q.contains("'users'")
            && !q.contains("'global_variables'"),
        "{q}"
    );
    let q = rewrite_mariadb_empty(b"SHOW FULL TABLES", &o, Some("performance_schema"))
        .unwrap()
        .unwrap();
    assert!(String::from_utf8(q).unwrap().contains("`Table_type`"));
    assert!(rewrite_mariadb_empty(b"SHOW TABLES", &o, Some("t")).is_none());
}
