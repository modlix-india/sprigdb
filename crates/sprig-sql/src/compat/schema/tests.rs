use sprig_common::ids::TenantId;

use super::*;
use crate::lex::{LexOptions, lex};
use crate::names::hide::Visibility;
use crate::names::infoschema::{ColumnRegistry, InfoSchemaCtx, rewrite_information_schema};
use crate::names::rewrite::StmtKind;
use crate::names::show::{ShowKind, classify};
use crate::names::{MemoryNameMap, NameError};

fn lit(s: &str) -> String {
    crate::names::rewrite::sql_string(s, false)
}

fn acme() -> MemoryNameMap {
    MemoryNameMap::new(TenantId(42)).with_db(1, "shop", 1, 1)
}

fn rewrite(sql: &str, persona: Persona) -> Result<Option<String>, NameError> {
    let map = acme();
    let reg = ColumnRegistry::mariadb_11_8();
    let ctx = InfoSchemaCtx {
        map: &map,
        lex: LexOptions::for_persona(persona),
        vis: Visibility::for_persona(persona),
        registry: &reg,
        sessions: None,
        visible: None,
        in_information_schema: false,
        user: Some(("alice", "203.0.113.7")),
        stored_names: false,
        engine_only: false,
    };
    rewrite_information_schema(sql.as_bytes(), StmtKind::Select, &ctx)
        .map(|o| o.map(|r| String::from_utf8(r.sql).unwrap()))
}

/// The select list of a rewrite's first branch, as `AS` aliases or bare
/// column names, in order.
fn branch_columns(sql: &str) -> Vec<String> {
    let start = sql.find("(SELECT ").unwrap() + 8;
    let end = start + sql[start..].find(" FROM information_schema.").unwrap();
    let list = &sql[start..end];
    // Split on top-level commas.
    let mut out = Vec::new();
    let (mut depth, mut quote, mut from) = (0i32, false, 0usize);
    let b = list.as_bytes();
    for (i, &c) in b.iter().enumerate() {
        match c {
            b'\'' => quote = !quote,
            b'(' if !quote => depth += 1,
            b')' if !quote => depth -= 1,
            b',' if !quote && depth == 0 => {
                out.push(list[from..i].trim().to_owned());
                from = i + 1;
            }
            _ => {}
        }
    }
    out.push(list[from..].trim().to_owned());
    out.into_iter()
        .map(|item| {
            let name = item.rsplit(" AS ").next().unwrap_or(&item).to_owned();
            name.trim_matches('`').to_owned()
        })
        .collect()
}

#[test]
fn columns_take_mysqls_shape_on_3306() {
    let sql = rewrite(
        "SELECT * FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'shop'",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert_eq!(branch_columns(&sql), mysql_column_names("COLUMNS").unwrap());
    assert!(sql.contains("LEFT JOIN (SELECT `TABLE_NAME` AS `_sprig_jt`"));
    assert!(sql.contains("WHERE `CONSTRAINT_SCHEMA` = 't42_d1_g1_s1'"));
    assert!(sql.contains("IF((`DATA_TYPE` = 'longtext' AND `_sprig_jc` IS NOT NULL), 'json', IF(`DATA_TYPE` = 'geometrycollection', 'geomcollection', `DATA_TYPE`)) AS `DATA_TYPE`"));
    // MariaDB's own columns are gone.
    assert!(!sql.contains("IS_SYSTEM_TIME_PERIOD_START"));
    // The schema is still the logical name.
    assert!(
        sql.contains("CONVERT('shop' USING utf8mb3) COLLATE utf8mb3_general_ci AS `TABLE_SCHEMA`")
    );
    // 3307 keeps MariaDB's shape and no join.
    let sql = rewrite("SELECT * FROM information_schema.COLUMNS", Persona::MariaDb)
        .unwrap()
        .unwrap();
    assert!(sql.contains("`IS_SYSTEM_TIME_PERIOD_START`"));
    assert!(!sql.contains("_sprig_jc"));
}

#[test]
fn other_mysql_shapes() {
    let sql = rewrite(
        "SELECT * FROM information_schema.STATISTICS",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    let cols = branch_columns(&sql);
    assert_eq!(cols[cols.len() - 2..], ["IS_VISIBLE", "EXPRESSION"]);
    // Hiding still reads MariaDB's columns in the branch's WHERE.
    assert!(sql.contains("LEFT(`INDEX_NAME`, 11) <> 'sprig_auto_'"));

    let sql = rewrite(
        "SELECT * FROM information_schema.CHECK_CONSTRAINTS",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        branch_columns(&sql),
        [
            "CONSTRAINT_CATALOG",
            "CONSTRAINT_SCHEMA",
            "CONSTRAINT_NAME",
            "CHECK_CLAUSE"
        ]
    );
    assert!(sql.contains("AND NOT (`LEVEL` = 'Column' AND `CHECK_CLAUSE` = CONCAT('json_valid(`'"));

    let sql = rewrite(
        "SELECT * FROM information_schema.TABLE_CONSTRAINTS",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert_eq!(branch_columns(&sql).last().unwrap(), "ENFORCED");
    assert!(
        sql.contains(
            "AND NOT (`CONSTRAINT_TYPE` = 'CHECK' AND (`TABLE_NAME`, `CONSTRAINT_NAME`) IN"
        )
    );

    let sql = rewrite("SELECT * FROM information_schema.TABLES", Persona::MySql84)
        .unwrap()
        .unwrap();
    let cols = branch_columns(&sql);
    assert_eq!(cols.len(), 21);
    assert!(!cols.contains(&"TEMPORARY".to_owned()));

    let sql = rewrite(
        "SELECT * FROM information_schema.SCHEMATA",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert!(sql.contains("'NO' AS `DEFAULT_ENCRYPTION`"));
    assert!(!sql.contains("SCHEMA_COMMENT"));
}

#[test]
fn keywords_carry_reserved_on_3306() {
    let my = rewrite(
        "SELECT WORD FROM INFORMATION_SCHEMA.KEYWORDS WHERE RESERVED=1 ORDER BY WORD",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert!(my.starts_with(
        "SELECT WORD FROM (SELECT `WORD`, `RESERVED` FROM JSON_TABLE('[[\"ACCESSIBLE\",1],"
    ));
    assert!(my.ends_with(") AS `KEYWORDS` WHERE RESERVED=1 ORDER BY WORD"));
    // 3307 relays MariaDB's own table, as MariaDB 11.8 has it.
    assert_eq!(
        rewrite(
            "SELECT k.word FROM information_schema.keywords k",
            Persona::MariaDb,
        )
        .unwrap(),
        None
    );
    assert_eq!(keywords::MYSQL84.len(), 734);
    assert_eq!(keywords::MYSQL84.iter().filter(|(_, r)| *r).count(), 262);
}

#[test]
fn mysql_only_tables_on_3306() {
    let sql = rewrite(
        "SELECT COLUMN_NAME FROM information_schema.COLUMN_STATISTICS WHERE SCHEMA_NAME = 'shop'",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert!(sql.contains("FROM DUAL WHERE 0) AS `COLUMN_STATISTICS`"));
    // On 3307 it is a server-wide table MariaDB doesn't have: 1142 as before.
    let e = rewrite(
        "SELECT * FROM information_schema.COLUMN_STATISTICS",
        Persona::MariaDb,
    )
    .unwrap_err();
    assert_eq!(e.errno(), 1142);
    let sql = rewrite(
        "SELECT ID FROM information_schema.COLLATIONS WHERE COLLATION_NAME = 'utf8mb4_0900_ai_ci'",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert!(sql.contains("AS `PAD_ATTRIBUTE` FROM information_schema.COLLATIONS"));
    // Relayed unchanged on 3307.
    assert_eq!(
        rewrite(
            "SELECT * FROM information_schema.COLLATIONS",
            Persona::MariaDb
        )
        .unwrap(),
        None
    );
    // Three-part column references lose their schema with the view.
    let sql = rewrite(
        "SELECT information_schema.KEYWORDS.WORD FROM information_schema.KEYWORDS",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert!(sql.starts_with("SELECT KEYWORDS.WORD FROM (SELECT"));
}

#[test]
fn show_columns_becomes_a_query() {
    let text = b"SHOW FULL COLUMNS FROM `t42_d1_g1_s1`.`j` LIKE 'k%'";
    let toks = lex(text, &LexOptions::mysql84()).unwrap();
    let info = classify(text, &toks, false).unwrap();
    assert_eq!(info.kind, ShowKind::Columns);
    let sql = show_columns_rewrite(&info, text, None, &acme(), &lit).unwrap();
    let sql = String::from_utf8(sql).unwrap();
    assert!(sql.starts_with("SELECT `Field`, `Type`, `Collation`, `Null`, `Key`, `Default`, `Extra`, `Privileges`, `Comment` FROM (SELECT `COLUMN_NAME` AS `Field`"));
    assert!(sql.contains("WHERE `TABLE_SCHEMA` = 't42_d1_g1_s1' AND `TABLE_NAME` = 'j' AND (SELECT 1 FROM `t42_d1_g1_s1`.`j` LIMIT 0) IS NULL"));
    assert!(sql.ends_with(") AS `COLUMNS` WHERE `Field` LIKE 'k%' ORDER BY `_sprig_pos`"));

    // Unqualified: the current database's schema; WHERE is kept.
    let text = b"SHOW COLUMNS FROM j WHERE `Type` = 'json';";
    let toks = lex(text, &LexOptions::mysql84()).unwrap();
    let info = classify(text, &toks, false).unwrap();
    let sql = show_columns_rewrite(&info, text, Some("shop"), &acme(), &lit).unwrap();
    let sql = String::from_utf8(sql).unwrap();
    assert!(sql.starts_with("SELECT `Field`, `Type`, `Null`, `Key`, `Default`, `Extra` FROM"));
    assert!(sql.ends_with(") AS `COLUMNS` WHERE `Type` = 'json' ORDER BY `_sprig_pos`"));
    // No database: MariaDB answers (1046).
    assert!(show_columns_rewrite(&info, text, None, &acme(), &lit).is_none());
}

#[test]
fn describe_targets() {
    let t = |s: &str| {
        let toks = lex(s.as_bytes(), &LexOptions::mysql84()).unwrap();
        describe_target(s.as_bytes(), &toks, false)
    };
    assert_eq!(
        t("DESCRIBE j"),
        Some(DescribeTarget {
            schema: None,
            table: "j".into(),
            like: None
        })
    );
    assert_eq!(
        t("desc `t42_d1_g1_s1`.`j` 'k%';"),
        Some(DescribeTarget {
            schema: Some("t42_d1_g1_s1".into()),
            table: "j".into(),
            like: Some("k%".into())
        })
    );
    assert_eq!(t("EXPLAIN j id").unwrap().like.as_deref(), Some("id"));
    assert_eq!(t("EXPLAIN SELECT 1"), None);
    assert_eq!(t("EXPLAIN FORMAT=JSON SELECT 1"), None);
    assert_eq!(t("DESCRIBE j k extra"), None);
    // SE2532: a name after `PARTITIONS` describes a table named so.
    assert_eq!(
        t("EXPLAIN PARTITIONS hm"),
        Some(DescribeTarget {
            schema: None,
            table: "PARTITIONS".into(),
            like: Some("hm".into())
        })
    );
    assert_eq!(t("DESC PARTITIONS `hm`").unwrap().table, "PARTITIONS");
    assert_eq!(t("EXPLAIN PARTITIONS SELECT * FROM hm"), None);
    assert_eq!(t("EXPLAIN PARTITIONS (SELECT 1)"), None);
    assert_eq!(t("EXPLAIN PARTITIONS"), None);
}

/// MariaDB 11.8's `SHOW CREATE TABLE` of the table of
/// `tests/compat_live.rs`, captured on 8 November 2026.
const MARIADB_J: &str = "CREATE TABLE `j` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `j` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL CHECK (json_valid(`j`)),
  `k` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (json_valid(`k`)),
  `s` varchar(10) DEFAULT 'a''b',
  `f` tinyint(1) DEFAULT NULL,
  `z` int(10) unsigned zerofill DEFAULT NULL,
  `u` bigint(20) unsigned NOT NULL,
  `d` datetime DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  `d2` datetime(3) DEFAULT current_timestamp(3),
  `y` year(4) DEFAULT NULL,
  `c` varchar(5) CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci DEFAULT NULL,
  `l` longtext DEFAULT NULL,
  `h` int(11) DEFAULT NULL INVISIBLE,
  PRIMARY KEY (`id`),
  KEY `ix` (`s`) IGNORED,
  KEY `iy` (`u`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

#[test]
fn create_table_in_mysqls_spelling() {
    let out = mysql_create_table(MARIADB_J);
    assert_eq!(
        out,
        "CREATE TABLE `j` (
  `id` int NOT NULL AUTO_INCREMENT,
  `j` json DEFAULT NULL,
  `k` json NOT NULL,
  `s` varchar(10) DEFAULT 'a''b',
  `f` tinyint(1) DEFAULT NULL,
  `z` int(10) unsigned zerofill DEFAULT NULL,
  `u` bigint unsigned NOT NULL,
  `d` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  `d2` datetime(3) DEFAULT CURRENT_TIMESTAMP(3),
  `y` year DEFAULT NULL,
  `c` varchar(5) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL,
  `l` longtext,
  `h` int DEFAULT NULL /*!80023 INVISIBLE */,
  PRIMARY KEY (`id`),
  KEY `ix` (`s`) /*!80000 INVISIBLE */,
  KEY `iy` (`u`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
    );
    // Views and anything else pass.
    let v = "CREATE ALGORITHM=UNDEFINED VIEW `v` AS select 1";
    assert_eq!(mysql_create_table(v), v);
}

#[test]
fn the_view_keeps_the_clients_spelling_of_the_table() {
    // SQLAlchemy's reflection query: the derived table must answer to
    // `columns`, as MariaDB compares table aliases case-sensitively.
    let sql = rewrite(
        "SELECT information_schema.columns.table_schema FROM information_schema.columns \
         WHERE information_schema.columns.table_schema = 'shop'",
        Persona::MySql84,
    )
    .unwrap()
    .unwrap();
    assert!(sql.starts_with("SELECT columns.table_schema FROM (SELECT"));
    assert!(sql.ends_with(") AS `columns` WHERE columns.table_schema = 'shop'"));
}

#[test]
fn show_engines_is_mysqls_list() {
    assert!(is_show_engines(b"SHOW ENGINES"));
    assert!(is_show_engines(b"show storage engines;"));
    assert!(!is_show_engines(b"SHOW ENGINE INNODB STATUS"));
    let lit = |v: &str| format!("'{v}'");
    let sql = String::from_utf8(show_engines_sql(&lit)).unwrap();
    assert!(sql.contains("'MRG_MYISAM' AS `e`"), "{sql}");
    assert!(!sql.contains("SEQUENCE") && !sql.contains("Aria"), "{sql}");
    assert!(sql.ends_with("ORDER BY m.`n`"), "{sql}");
}

#[test]
fn show_collation_reads_mysqls_collations() {
    let lit = |v: &str| format!("'{v}'");
    let s = |q: &str| show_collation_sql(q.as_bytes(), &lit).map(|v| String::from_utf8(v).unwrap());
    let all = s("SHOW COLLATION").unwrap();
    assert!(all.contains("`PAD_ATTRIBUTE` AS `Pad_attribute`"), "{all}");
    assert!(all.ends_with("ORDER BY `Collation`"), "{all}");
    assert!(
        s("show collation like 'utf8mb4%';")
            .unwrap()
            .contains(" WHERE `Collation` LIKE 'utf8mb4%' ORDER BY")
    );
    assert!(
        s("SHOW COLLATION WHERE Charset = 'latin1'")
            .unwrap()
            .contains(" WHERE Charset = 'latin1' ORDER BY")
    );
    assert!(s("SHOW COLLATIONS").is_none());
    assert!(s("SHOW CHARACTER SET").is_none());
}

#[test]
fn generated_not_null_shows_as_mysql_writes_it() {
    // MariaDB 11.8.9's text for a table created through 3306 from
    // `CREATE TABLE g (a INT, b INT AS (a+1) NOT NULL, c INT GENERATED
    // ALWAYS AS (a*2) STORED NOT NULL)`.
    let maria = "CREATE TABLE `g` (\n  `a` int(11) DEFAULT NULL,\n  `b` int(11) GENERATED ALWAYS AS (`a` + 1) VIRTUAL,\n  `c` int(11) GENERATED ALWAYS AS (`a` * 2) STORED,\n  CONSTRAINT `_sprignn_b` CHECK (`b` is not null),\n  CONSTRAINT `_sprignn_c` CHECK (`c` is not null)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
    assert_eq!(
        mysql_create_table(maria),
        "CREATE TABLE `g` (\n  `a` int DEFAULT NULL,\n  `b` int GENERATED ALWAYS AS ((`a` + 1)) VIRTUAL NOT NULL,\n  `c` int GENERATED ALWAYS AS ((`a` * 2)) STORED NOT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
    );
}

#[test]
fn functional_parts_show_as_mysql_writes_them() {
    let maria = "CREATE TABLE `u` (\n  `id` int(11) NOT NULL,\n  `email` varchar(255) NOT NULL,\n  `_sprig_fx_1a2b3c4d` varchar(255) GENERATED ALWAYS AS (lcase(`email`)) VIRTUAL INVISIBLE,\n  PRIMARY KEY (`id`),\n  KEY `i` (`_sprig_fx_1a2b3c4d`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
    let out = mysql_functional_parts(maria);
    assert_eq!(
        out,
        "CREATE TABLE `u` (\n  `id` int(11) NOT NULL,\n  `email` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`),\n  KEY `i` ((lower(`email`)))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci"
    );
    assert_eq!(
        mysql_functional_parts("CREATE TABLE `t` (\n  `a` int\n)"),
        "CREATE TABLE `t` (\n  `a` int\n)"
    );
    // A key MariaDB named after its hidden column (a table made before
    // unnamed functional indexes were named) shows MySQL's name; the text
    // stays valid DDL.
    let old = "CREATE TABLE `v` (\n  `a` int(11) DEFAULT NULL,\n  `_sprig_fx_00000001` bigint(20) GENERATED ALWAYS AS (`a` + 1) VIRTUAL INVISIBLE,\n  `_sprig_fx_00000002` bigint(20) GENERATED ALWAYS AS (`a` + 2) VIRTUAL INVISIBLE,\n  UNIQUE KEY `_sprig_fx_00000002` (`_sprig_fx_00000002`),\n  KEY `functional_index` (`a`),\n  KEY `_sprig_fx_00000001` (`_sprig_fx_00000001`,`a`)\n) ENGINE=InnoDB";
    assert_eq!(
        mysql_functional_parts(old),
        "CREATE TABLE `v` (\n  `a` int(11) DEFAULT NULL,\n  UNIQUE KEY `functional_index_2` (((`a` + 2))),\n  KEY `functional_index` (`a`),\n  KEY `functional_index_3` (((`a` + 1)),`a`)\n) ENGINE=InnoDB"
    );
}

#[test]
fn expression_defaults_print_in_parentheses() {
    // MariaDB 11.8.9's text of `DEFAULT (now())` (stored as `localtimestamp()`
    // on 3306), `DEFAULT (now(6))`, `DEFAULT (curdate())` and the special
    // `CURRENT_TIMESTAMP` default; MySQL 8.4.11 prints the first three in
    // parentheses with `now`.
    let maria = "CREATE TABLE `dn` (
  `ts` datetime DEFAULT localtimestamp(),
  `ts2` datetime(6) DEFAULT localtimestamp(6),
  `d` date DEFAULT curdate(),
  `ts3` timestamp NULL DEFAULT current_timestamp(),
  `s` varchar(9) DEFAULT 'f(x)',
  `e` datetime DEFAULT (current_timestamp() + interval 1 day)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
    let out = mysql_create_table(maria);
    assert!(out.contains("`ts` datetime DEFAULT (now()),"), "{out}");
    assert!(out.contains("`ts2` datetime(6) DEFAULT (now(6)),"), "{out}");
    assert!(out.contains("`d` date DEFAULT (curdate()),"), "{out}");
    assert!(
        out.contains("`ts3` timestamp NULL DEFAULT CURRENT_TIMESTAMP,"),
        "{out}"
    );
    assert!(out.contains("`s` varchar(9) DEFAULT 'f(x)',"), "{out}");
}

#[test]
fn column_defaults_are_unescaped_and_read_now() {
    // MariaDB writes a newline in a literal default as `\n`; MySQL shows the
    // character. `localtimestamp()` reads `now()`.
    let cols = mysql_view("COLUMNS", &lit).unwrap();
    let Some((_, Src::Sql(d))) = cols.iter().find(|(n, _)| *n == "COLUMN_DEFAULT") else {
        panic!("no COLUMN_DEFAULT");
    };
    assert!(d.contains("'\\\\n', '\n'"), "{d}");
    assert!(d.contains(r"'^localtimestamp\\([0-6]?\\)$'"), "{d}");
    assert!(
        d.contains("CONCAT('now', SUBSTRING(`COLUMN_DEFAULT`, 15))"),
        "{d}"
    );
}

#[test]
fn create_database_in_mysqls_spelling() {
    // MariaDB 11.8.9's and MySQL 8.4.11's text.
    assert_eq!(
        mysql_create_database(
            "CREATE DATABASE `r4six_x` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci */"
        ),
        "CREATE DATABASE `r4six_x` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */ /*!80016 DEFAULT ENCRYPTION='N' */"
    );
    // A character set's default collation is left out (SE1859).
    assert_eq!(
        mysql_create_database(
            "CREATE DATABASE `d` /*!40100 DEFAULT CHARACTER SET sjis COLLATE sjis_japanese_ci */"
        ),
        "CREATE DATABASE `d` /*!40100 DEFAULT CHARACTER SET sjis */ /*!80016 DEFAULT ENCRYPTION='N' */"
    );
    assert_eq!(
        mysql_create_database(
            "CREATE DATABASE `d` /*!40100 DEFAULT CHARACTER SET latin7 COLLATE latin7_bin */"
        ),
        "CREATE DATABASE `d` /*!40100 DEFAULT CHARACTER SET latin7 COLLATE latin7_bin */ /*!80016 DEFAULT ENCRYPTION='N' */"
    );
    assert_eq!(
        mysql_collation_value("utf8mb4_uca1400_ai_ci"),
        "utf8mb4_0900_ai_ci"
    );
    assert_eq!(mysql_collation_value("utf8mb4_bin"), "utf8mb4_bin");
    assert_eq!(mysql_collation_value("A"), "A");
}

/// MySQL prints no `DEFAULT NULL` for a `TEXT` or `BLOB` column (SE1862).
#[test]
fn mysql_text_columns_have_no_default_null() {
    let t = mysql_create_table(
        "CREATE TABLE `t` (\n  `a` text DEFAULT NULL,\n  `b` text CHARACTER SET sjis COLLATE sjis_japanese_ci DEFAULT NULL,\n  `c` longblob DEFAULT NULL,\n  `d` varchar(3) DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=latin1",
    );
    assert_eq!(
        t,
        "CREATE TABLE `t` (\n  `a` text,\n  `b` text CHARACTER SET sjis COLLATE sjis_japanese_ci,\n  `c` longblob,\n  `d` varchar(3) DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=latin1"
    );
}

/// MySQL leaves out a table's default collation, except for `utf8mb4`.
#[test]
fn mysql_tables_leave_out_their_default_collation() {
    let t = |opts: &str| {
        mysql_create_table(&format!(
            "CREATE TABLE `t` (\n  `a` int(11) DEFAULT NULL\n) ENGINE=InnoDB {opts}"
        ))
    };
    assert!(
        t("DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci")
            .ends_with("DEFAULT CHARSET=utf8mb3")
    );
    assert!(
        t("DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci").ends_with("DEFAULT CHARSET=latin1")
    );
    assert!(t("DEFAULT CHARSET=latin1 COLLATE=latin1_bin").ends_with("COLLATE=latin1_bin"));
    assert!(
        t("DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
            .ends_with("COLLATE=utf8mb4_0900_ai_ci")
    );
    assert!(
        t("DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci COMMENT='x'")
            .ends_with("DEFAULT CHARSET=utf8mb3 COMMENT='x'")
    );
}

#[test]
fn partitioning_reads_as_mysql_prints_it() {
    let maria = "CREATE TABLE `t` (\n  `a` int(11) DEFAULT NULL,\n  `b` varchar(5) DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci\n PARTITION BY RANGE  COLUMNS(`a`,`b`)\n(PARTITION `p0` VALUES LESS THAN (10,'m') ENGINE = InnoDB,\n PARTITION `p 1` VALUES LESS THAN (MAXVALUE,MAXVALUE) ENGINE = InnoDB)";
    let got = mysql_create_table(maria);
    assert!(
        got.starts_with("CREATE TABLE `t` (\n  `a` int DEFAULT NULL,"),
        "{got}"
    );
    assert!(
        got.ends_with(
            "\n/*!50500 PARTITION BY RANGE  COLUMNS(a,b)\n(PARTITION p0 VALUES LESS THAN (10,'m') ENGINE = InnoDB,\n PARTITION `p 1` VALUES LESS THAN (MAXVALUE,MAXVALUE) ENGINE = InnoDB) */"
        ),
        "{got}"
    );
    let hash = "CREATE TABLE `h` (\n  `d` date DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci\n PARTITION BY HASH (year(`d`))\nPARTITIONS 4";
    assert!(
        mysql_create_table(hash)
            .ends_with("\n/*!50100 PARTITION BY HASH (year(`d`))\nPARTITIONS 4 */")
    );
}

/// MySQL 8.4 quotes a number default (SE1285): `DEFAULT '5'`, as
/// mysql:8.4.13 prints it; bit values, strings, NULL and expressions stay.
#[test]
fn number_defaults_are_quoted_as_mysql_prints_them() {
    let maria = "CREATE TABLE `d` (\n  `i` int(11) DEFAULT 5,\n  `d` decimal(5,2) DEFAULT 1.50,\n  `s` varchar(5) DEFAULT 'x',\n  `f` float DEFAULT 2,\n  `b` bit(1) DEFAULT b'1',\n  `j` int(11) DEFAULT NULL,\n  `k` bigint(20) NOT NULL DEFAULT -3,\n  `y` year(4) DEFAULT 2020,\n  `dbl` double DEFAULT 1000\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
    let want = "CREATE TABLE `d` (\n  `i` int DEFAULT '5',\n  `d` decimal(5,2) DEFAULT '1.50',\n  `s` varchar(5) DEFAULT 'x',\n  `f` float DEFAULT '2',\n  `b` bit(1) DEFAULT b'1',\n  `j` int DEFAULT NULL,\n  `k` bigint NOT NULL DEFAULT '-3',\n  `y` year DEFAULT '2020',\n  `dbl` double DEFAULT '1000'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci";
    assert_eq!(mysql_create_table(maria), want);
}

/// SE1374: MySQL lists foreign keys by name, case blind (measured: `aa`,
/// `Bb`, `c_ibfk_1`, `zz`; MariaDB: `Bb`, `aa`, ...).
#[test]
fn foreign_keys_in_mysqls_order() {
    let maria = "CREATE TABLE `c` (\n  `id` int(11) NOT NULL,\n  `w` int(11) DEFAULT NULL,\n  `y` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  CONSTRAINT `Bb` FOREIGN KEY (`y`) REFERENCES `p` (`id`),\n  CONSTRAINT `aa` FOREIGN KEY (`w`) REFERENCES `p` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
    let out = mysql_create_table(maria);
    let aa = out.find("`aa` FOREIGN").unwrap();
    let bb = out.find("`Bb` FOREIGN").unwrap();
    assert!(aa < bb, "{out}");
    assert!(
        out.contains("REFERENCES `p` (`id`),\n  CONSTRAINT `Bb`"),
        "{out}"
    );
    assert!(
        out.contains("CONSTRAINT `Bb` FOREIGN KEY (`y`) REFERENCES `p` (`id`)\n)"),
        "{out}"
    );
}
