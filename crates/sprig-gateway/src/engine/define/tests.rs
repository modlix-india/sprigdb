use super::{Created, Ctx, alter, create, render};

fn cx() -> Ctx {
    Ctx {
        mysql: false,
        db_cs: ("utf8mb4".into(), "utf8mb4_uca1400_ai_ci".into()),
    }
}

fn shown(sql: &str) -> String {
    match create(sql, &cx()) {
        Ok(Created::Def(d)) => render(&d),
        Ok(Created::Like(..)) => "LIKE".into(),
        Err(e) => format!("ERROR {}: {}", e.protocol().mysql_errno, e.message),
    }
}

#[test]
fn types_keys_and_defaults_print_as_the_server_prints_them() {
    let s = shown(
        "CREATE TABLE t1 (id int primary key, a integer unsigned, b bool, c dec, d numeric(5,2) default '1.5', \
         h varchar(10) default 0, y smallint default -1, unique(a), key(h(5)), index(a,b), key kk (y desc), \
         check (y < 5), constraint cz check (y > 0)) comment 'hi'",
    );
    assert_eq!(
        s,
        "CREATE TABLE `t1` (\n  `id` int(11) NOT NULL,\n  `a` int(10) unsigned DEFAULT NULL,\n  `b` tinyint(1) DEFAULT NULL,\n  \
         `c` decimal(10,0) DEFAULT NULL,\n  `d` decimal(5,2) DEFAULT 1.50,\n  `h` varchar(10) DEFAULT '0',\n  `y` smallint(6) DEFAULT -1,\n  \
         PRIMARY KEY (`id`),\n  UNIQUE KEY `a` (`a`),\n  KEY `h` (`h`(5)),\n  KEY `a_2` (`a`,`b`),\n  KEY `kk` (`y` DESC),\n  \
         CONSTRAINT `CONSTRAINT_1` CHECK (`y` < 5),\n  CONSTRAINT `cz` CHECK (`y` > 0)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci COMMENT='hi'"
    );
}

#[test]
fn expressions_print_with_the_servers_rewrites() {
    let s = shown(
        "create table q1 (id INT NOT NULL PRIMARY KEY, a INT CHECK (a > 0), c INT DEFAULT (1 + 2) CHECK (c <> 5), \
         d VARCHAR(10) DEFAULT ('x'), e INT DEFAULT (id * 2), g INT NOT NULL DEFAULT (7), \
         CONSTRAINT `Mixed Case` CHECK (a IS NULL OR a NOT IN (7, 8)), CHECK (not (a and c)), CHECK (a not like 'x'))",
    );
    assert!(
        s.contains("`a` int(11) DEFAULT NULL CHECK (`a` > 0)"),
        "{s}"
    );
    assert!(
        s.contains("`c` int(11) DEFAULT (1 + 2) CHECK (`c` <> 5)"),
        "{s}"
    );
    assert!(s.contains("`d` varchar(10) DEFAULT 'x'"), "{s}");
    assert!(s.contains("`e` int(11) DEFAULT (`id` * 2)"), "{s}");
    assert!(s.contains("`g` int(11) NOT NULL DEFAULT 7"), "{s}");
    assert!(s.contains("CHECK (`a` is null or `a` not in (7,8))"), "{s}");
    assert!(s.contains("CHECK (`a` = 0 or `c` = 0)"), "{s}");
    assert!(s.contains("CHECK (`a`  not like 'x')"), "{s}");
}

/// SE1370: `EXTRACT(unit FROM x)` in a default (Django's `db_default`),
/// printed as MariaDB 11.8 prints it.
#[test]
fn extract_in_a_default() {
    let s = shown(
        "CREATE TABLE t1 (id int primary key, `year` integer DEFAULT (EXTRACT(YEAR FROM CURRENT_TIMESTAMP(6))) NOT NULL)",
    );
    assert!(
        s.contains("`year` int(11) NOT NULL DEFAULT extract(year from current_timestamp(6))"),
        "{s}"
    );
}

#[test]
fn comments_keep_utf8mb3_characters() {
    let s = shown(
        "CREATE TABLE t1 (i int COMMENT 'a\u{2601}\u{1F40D}', KEY k (i) COMMENT 'k\u{1F40D}') COMMENT='t\u{1F40D}\u{1F070}x'",
    );
    assert!(s.contains("COMMENT 'a\u{2601}?'"), "{s}");
    assert!(s.contains("KEY `k` (`i`) COMMENT 'k?'"), "{s}");
    assert!(s.contains("COMMENT='t??x'"), "{s}");
}

#[test]
fn definition_errors_are_the_servers() {
    assert_eq!(
        shown("create table z1 (a int, a int)"),
        "ERROR 1060: Duplicate column name 'a'"
    );
    assert_eq!(
        shown("create table z1 (a int, key (b))"),
        "ERROR 1072: Key column 'b' doesn't exist in table"
    );
    assert_eq!(
        shown("create table z1 (a int primary key, b int primary key)"),
        "ERROR 1068: Multiple primary key defined"
    );
    assert_eq!(
        shown("create table z1 (a int auto_increment)")
            .split(':')
            .next()
            .unwrap(),
        "ERROR 1075"
    );
    assert_eq!(
        shown("create table z1 (a int default 'x')"),
        "ERROR 1067: Invalid default value for 'a'"
    );
    assert_eq!(
        shown("create table z1 (a intt)"),
        "ERROR 4161: Unknown data type: 'intt'"
    );
    assert!(shown("create table z1 (a int,)").starts_with("ERROR 1064: You have an error in your SQL syntax; check the manual that corresponds to your MariaDB server version for the right syntax to use near ')' at line 1"));
    // MariaDB: an option InnoDB doesn't have is 1911 (SE1287).
    assert_eq!(
        shown("create table z1 (a int) foo=1"),
        "ERROR 1911: Unknown option 'foo'"
    );
    assert_eq!(
        shown("create table z1 (a int) engine=InnoDB bogus_option='x'"),
        "ERROR 1911: Unknown option 'bogus_option'"
    );
    assert_eq!(
        shown("create table z1 (a int bogus_col_opt=1)"),
        "ERROR 1911: Unknown option 'bogus_col_opt'"
    );
}

#[test]
fn alter_phases_follow_the_server() {
    let Ok(Created::Def(d)) = create("create table z1 (a int, b int, key k (a))", &cx()) else {
        panic!()
    };
    let d2 = alter(
        &d,
        "alter table z1 add c int after a, add d int first, modify b bigint after d",
        &cx(),
    )
    .unwrap();
    let s = render(&d2);
    assert!(s.starts_with("CREATE TABLE `z1` (\n  `d` int(11) DEFAULT NULL,\n  `b` bigint(20) DEFAULT NULL,\n  `a` int(11) DEFAULT NULL,\n  `c` int(11) DEFAULT NULL,\n  KEY `k` (`a`)"), "{s}");
    let e = alter(&d, "alter table z1 drop column c", &cx()).unwrap_err();
    assert_eq!(e.message, "Can't DROP COLUMN `c`; check that it exists");
    let d3 = alter(&d, "create unique index i2 on z1 (b desc)", &cx()).unwrap();
    assert!(render(&d3).contains("UNIQUE KEY `i2` (`b` DESC),\n  KEY `k` (`a`)"));
    // A table option, a comma, then another clause (SE1388).
    let d4 = alter(
        &d,
        "alter table z1 comment 'x', add c int, engine=InnoDB, modify b int comment 'm'",
        &cx(),
    )
    .unwrap();
    let s = render(&d4);
    assert!(s.contains("`c` int(11) DEFAULT NULL"), "{s}");
    assert!(s.contains("`b` int(11) DEFAULT NULL COMMENT 'm'"), "{s}");
    assert!(s.ends_with("COMMENT='x'"), "{s}");
}

/// Compares the engine's output with what the oracle printed, for a corpus
/// recorded by observation: `SPRIG_DEFINE_CORPUS=<file>` with blocks of
/// `### <statement>` followed by the server's `SHOW CREATE TABLE` (or its
/// `ERROR n (state): message` line).
#[test]
fn recorded_corpus_matches_when_given() {
    let Ok(path) = std::env::var("SPRIG_DEFINE_CORPUS") else {
        return;
    };
    let text = std::fs::read_to_string(path).unwrap();
    let mut failed = 0;
    let mut total = 0;
    for block in text.split("### ").skip(1) {
        let (stmt, want) = block.split_once('\n').unwrap_or((block, ""));
        let mut sts: Vec<&str> = stmt
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        let first = sts.remove(0);
        let mut got = match create(first, &cx()) {
            Ok(Created::Def(d)) => Ok(*d),
            Ok(Created::Like(..)) => continue,
            Err(e) => Err(e),
        };
        for s in sts {
            if let Ok(d) = &got {
                match alter(d, s, &cx()) {
                    Ok(d2) => got = Ok(d2),
                    Err(e) => {
                        println!("(alter error kept the table) {}", e.message);
                    }
                }
            }
        }
        let want = want.trim_end();
        let got = match got {
            Ok(d) => format!("z1\t{}", render(&d)),
            Err(e) => format!(
                "ERROR {} ({}): {}",
                e.protocol().mysql_errno,
                String::from_utf8_lossy(&e.protocol().sqlstate),
                e.message
            ),
        };
        total += 1;
        // The oracle's text after a failed ALTER also shows the error line
        // first: compare the definitions only.
        let want_def = want
            .lines()
            .skip_while(|l| !l.starts_with("z1\t") && !l.starts_with("ERROR"))
            .collect::<Vec<_>>()
            .join("\n");
        if want_def.trim_end() != got.trim_end() && !want.trim_end().ends_with(got.trim_end()) {
            failed += 1;
            println!("--- {first}\nwant:\n{want}\ngot:\n{got}\n");
        }
    }
    println!("corpus: {} of {total} match", total - failed);
}

/// A character set named without a collation, or a database's default,
/// gets each port's own default: MySQL 8.4's on the MySQL port.
#[test]
fn each_port_gives_its_own_default_collation() {
    let on = |mysql: bool, sql: &str| match create(sql, &Ctx { mysql, ..cx() }) {
        Ok(Created::Def(d)) => render(&d),
        _ => "ERROR".into(),
    };
    let sql = "CREATE TABLE t (a varchar(5), b varchar(5) character set utf8mb3)";
    let my = on(true, sql);
    assert!(
        my.ends_with("DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"),
        "{my}"
    );
    assert!(
        my.contains("CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci"),
        "{my}"
    );
    let maria = on(false, sql);
    assert!(maria.ends_with("COLLATE=utf8mb4_uca1400_ai_ci"), "{maria}");
    assert!(maria.contains("COLLATE utf8mb3_uca1400_ai_ci"), "{maria}");
    // A collation the statement names is kept on both ports.
    let named = on(
        true,
        "CREATE TABLE t (a varchar(5)) COLLATE utf8mb4_uca1400_ai_ci",
    );
    assert!(named.ends_with("COLLATE=utf8mb4_uca1400_ai_ci"), "{named}");
    let cs = on(true, "CREATE TABLE t (a varchar(5)) CHARSET utf8mb3");
    assert!(
        cs.ends_with("DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci"),
        "{cs}"
    );
}

/// `VECTOR(n)` columns and `VECTOR` keys, as MariaDB 11.8 printed and
/// refused them (observed as a black box).
#[test]
#[allow(clippy::too_many_lines)] // one table of MariaDB's answers
fn vectors_print_and_fail_as_mariadb() {
    let tail = ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
    assert_eq!(
        shown("create table t1 (id int primary key, v vector(3))"),
        format!(
            "CREATE TABLE `t1` (\n  `id` int(11) NOT NULL,\n  `v` vector(3) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n{tail}"
        )
    );
    assert_eq!(
        shown(
            "create table t3 (id int primary key, v vector(3) not null, vector index iv (v) m=8 distance=cosine)"
        ),
        format!(
            "CREATE TABLE `t3` (\n  `id` int(11) NOT NULL,\n  `v` vector(3) NOT NULL,\n  PRIMARY KEY (`id`),\n  VECTOR KEY `iv` (`v`) `m`='8' `distance`='cosine'\n{tail}"
        )
    );
    // Options keep the place they were first written at, with the last
    // spelling and value; DEFAULT takes one out; numbers lose leading zeros.
    let s = shown(
        "create table c7 (id int primary key, v vector(2) not null, ft text, fulltext key (ft), key k(id), \
         vector index (v) distance=cosine m=5 M=6)",
    );
    assert!(
        s.contains("  KEY `k` (`id`),\n  FULLTEXT KEY `ft` (`ft`),\n  VECTOR KEY `v` (`v`) `distance`='cosine' `M`='6'\n"),
        "{s}"
    );
    assert!(
        shown("create table z9 (v vector(2) not null, vector index (v) m=default)")
            .contains("VECTOR KEY `v` (`v`)\n")
    );
    assert!(
        shown("create table z11 (v vector(2) not null, vector index (v) M=08)").contains("`M`='8'")
    );
    assert!(
        shown("create table z3 (v vector(2) not null, vector index (v) m=4 comment 'c' ignored distance=cosine)")
            .contains("VECTOR KEY `v` (`v`) COMMENT 'c' IGNORED `m`='4' `distance`='cosine'")
    );
    assert!(
        shown("create table p1 (id int primary key, v vector(1) default x'0000803F', w vector(1) default (VEC_FROMTEXT('[1]')))")
            .contains("  `v` vector(1) DEFAULT x'0000803f',\n  `w` vector(1) DEFAULT VEC_FromText('[1]'),\n"),
    );
    for (sql, want) in [
        (
            "create table e1 (id int, v vector(3), vector index (v))",
            "ERROR 1252: All parts of a VECTOR index must be NOT NULL",
        ),
        (
            "create table e2 (v vector(3) not null, w vector(3) not null, vector index (v), vector index(w))",
            "ERROR 1235: This version of MariaDB doesn't yet support 'multiple VECTOR indexes'",
        ),
        (
            "create table e3 (v varbinary(12) not null, vector index (v))",
            "ERROR 1210: Incorrect arguments to VECTOR INDEX",
        ),
        (
            "create table e4 (v vector(0))",
            "ERROR 1063: Incorrect column specifier for column 'v'",
        ),
        (
            "create table e5 (v vector(16384))",
            "ERROR 1074: Column length too big for column 'v' (max = 16383); use BLOB or TEXT instead",
        ),
        (
            "create table e6 (v vector(3) not null, vector index (v) m=2)",
            "ERROR 1912: Incorrect value '2' for option 'm'",
        ),
        (
            "create table e7 (v vector(3) not null, vector index (v) M=201)",
            "ERROR 1912: Incorrect value '201' for option 'm'",
        ),
        (
            "create table e8 (v vector(3) not null, vector index (v) distance=dot)",
            "ERROR 1912: Incorrect value 'dot' for option 'distance'",
        ),
        (
            "create table e9 (v vector(3) not null, vector index (v) Foo=1)",
            "ERROR 1911: Unknown option 'Foo'",
        ),
        (
            "create table e10 (v vector(3) not null, vector index (v) m='abc')",
            "ERROR 1912: Incorrect value 'abc' for option 'm'",
        ),
        (
            "create table e11 (v vector(2), vector index (v) m=1)",
            "ERROR 1912: Incorrect value '1' for option 'm'",
        ),
        (
            "create table e12 (v vector(2) default x'00')",
            "ERROR 1067: Invalid default value for 'v'",
        ),
        (
            "create table e13 (v vector(2) default 'abcdefgh')",
            "ERROR 1067: Invalid default value for 'v'",
        ),
        (
            "create table e14 (id int, v vector(2) not null, vector index (v)) partition by hash(id) partitions 2",
            "ERROR 1506: Partitioned tables do not support VECTOR",
        ),
    ] {
        assert_eq!(shown(sql), want, "{sql}");
    }
    for sql in [
        "create table s1 (id int, v vector)",
        "create table s2 (id int, v vector(3) not null, vector index (v, id))",
        "create table s3 (id int, v vector(3) not null, vector index (v(2)))",
        "create table s4 (id int, v vector(3) not null, vector index (v desc))",
        "create table s5 (id int, v vector(3) not null, vector index (v) using btree)",
        "create table s6 (id int, v vector(3) not null, unique vector index (v))",
        "create table s7 (id int, v vector(3) character set utf8mb4)",
        "create table s8 (id int, v vector(3) not null, vector index (v) m 8)",
        "create table s9 (id int, v vector(3) not null, vector index (v) m=-1)",
    ] {
        assert!(
            shown(sql).starts_with("ERROR 1064: "),
            "{sql}: {}",
            shown(sql)
        );
    }
    // ALTER TABLE ... ADD, CREATE INDEX, DROP, RENAME, MODIFY.
    let Ok(Created::Def(d)) = create(
        "create table a2 (id int primary key, v vector(3) not null, w vector(3) not null)",
        &cx(),
    ) else {
        panic!("create");
    };
    let d1 = alter(
        &d,
        "create vector index iv on a2 (v) m=5 distance=cosine",
        &cx(),
    )
    .unwrap();
    assert!(
        render(&d1).contains("  VECTOR KEY `iv` (`v`) `m`='5' `distance`='cosine'\n"),
        "{}",
        render(&d1)
    );
    let e = alter(&d1, "alter table a2 add vector index (w)", &cx()).unwrap_err();
    assert_eq!(e.protocol().mysql_errno, 1235);
    let d2 = alter(
        &d1,
        "alter table a2 drop index iv, add vector key (w) distance=cosine",
        &cx(),
    )
    .unwrap();
    assert!(
        render(&d2).contains("  VECTOR KEY `w` (`w`) `distance`='cosine'\n"),
        "{}",
        render(&d2)
    );
    let d3 = alter(&d2, "alter table a2 rename index w to w2", &cx()).unwrap();
    assert!(
        render(&d3).contains("VECTOR KEY `w2` (`w`)"),
        "{}",
        render(&d3)
    );
    assert_eq!(
        alter(&d3, "alter table a2 modify w vector(3) null", &cx())
            .unwrap_err()
            .protocol()
            .mysql_errno,
        1252
    );
    assert_eq!(
        alter(&d3, "alter table a2 modify w varbinary(12) not null", &cx())
            .unwrap_err()
            .protocol()
            .mysql_errno,
        1210
    );
    let d4 = alter(&d3, "alter table a2 modify w vector(5) not null", &cx()).unwrap();
    assert!(render(&d4).contains("`w` vector(5) NOT NULL"));
    let d5 = alter(&d4, "alter table a2 drop column w", &cx()).unwrap();
    assert!(!render(&d5).contains("VECTOR KEY"), "{}", render(&d5));
    // 1506 on every path to a partitioned table with a vector key.
    let Ok(Created::Def(p)) = create(
        "create table d4 (id int, v vector(2) not null) partition by hash(id) partitions 2",
        &cx(),
    ) else {
        panic!("create d4");
    };
    for sql in [
        "alter table d4 add vector index (v)",
        "create vector index iv on d4 (v)",
    ] {
        assert_eq!(
            alter(&p, sql, &cx()).unwrap_err().protocol().mysql_errno,
            1506,
            "{sql}"
        );
    }
    assert_eq!(
        alter(
            &d2,
            "alter table a2 partition by hash(id) partitions 2",
            &cx()
        )
        .unwrap_err()
        .protocol()
        .mysql_errno,
        1506
    );
    // The printed text reads back to the same definition.
    let text = render(&d2);
    assert_eq!(render(&super::parse_stored(&text).unwrap()), text);
}

/// A definition's expression nests at most 128 levels (parentheses,
/// unary operators and operator chains alike): deeper is a syntax error,
/// never a crash.
#[test]
fn deep_definition_expressions_are_refused() {
    let check = |e: &str| shown(&format!("create table d1 (a int, check ({e}))"));
    for ok in [
        format!("{}a > 0{}", "(".repeat(60), ")".repeat(60)),
        format!("a{} > 0", " + 1".repeat(100)),
        format!("{}a", "- ".repeat(60)),
    ] {
        assert!(!check(&ok).starts_with("ERROR"), "{}", check(&ok));
    }
    for deep in [
        format!("{}a > 0{}", "(".repeat(200_000), ")".repeat(200_000)),
        format!("a{} > 0", " + 1".repeat(200_000)),
        format!("{}a > 0", "NOT ".repeat(200_000)),
        format!("{}a > 0", "- ".repeat(200_000)),
        format!("{}a > 0", "~".repeat(200_000)),
    ] {
        assert!(
            check(&deep).starts_with("ERROR 1064"),
            "{}",
            &check(&deep)[..80]
        );
    }
}

/// `PIPES_AS_CONCAT`'s `||` in a definition, as the engine text spells it
/// (`|/`, SE1176): `concat(...)`, as MariaDB prints it.
#[test]
fn pipes_as_concat_in_a_definition_is_concat() {
    let s =
        shown("CREATE TABLE pg (a VARCHAR(5), b VARCHAR(12) AS (a |/ 'x'), c INT AS (1 + 2 |/ 3))");
    assert!(
        s.contains("GENERATED ALWAYS AS (concat(`a`,'x')) VIRTUAL"),
        "{s}"
    );
    assert!(
        s.contains("GENERATED ALWAYS AS (1 + concat(2,3)) VIRTUAL"),
        "{s}"
    );
}

/// SE1481: on 3306 a BLOB or TEXT column takes a constant in parentheses
/// (an expression default, as Django writes it) but not a bare one, and
/// `ALTER ... SET DEFAULT` gives it none; 3307 keeps the constant.
#[test]
fn a_lob_takes_a_parenthesised_default_on_mysql() {
    let my = Ctx {
        mysql: true,
        db_cs: ("utf8mb4".into(), "utf8mb4_0900_ai_ci".into()),
    };
    let sql = "CREATE TABLE b1 (id int primary key, b longblob DEFAULT ('x'), t text DEFAULT (''), \
               i int DEFAULT (5))";
    let Ok(Created::Def(d)) = create(sql, &my) else {
        panic!("refused on 3306");
    };
    let s = render(&d);
    assert!(s.contains("`b` longblob DEFAULT ('x')"), "{s}");
    assert!(s.contains("`t` text DEFAULT ('')"), "{s}");
    assert!(s.contains("`i` int(11) DEFAULT 5"), "{s}");
    let e = alter(&d, "alter table b1 alter column b set default ('y')", &my).unwrap_err();
    assert_eq!(e.protocol().mysql_errno, 1101, "{}", e.message);
    assert!(alter(&d, "alter table b1 alter column b set default null", &my).is_ok());
    let Err(e) = create(
        "CREATE TABLE b2 (id int primary key, b blob DEFAULT 'x')",
        &my,
    ) else {
        panic!("a bare constant default on a BLOB was taken on 3306");
    };
    assert_eq!(e.protocol().mysql_errno, 1101, "{}", e.message);
    // 3307: the constant, as MariaDB prints it.
    assert!(
        shown(sql).contains("`b` longblob DEFAULT 'x'"),
        "{}",
        shown(sql)
    );
}

/// SE1661: a key's F1 state is the engine's own option: read only from
/// stored text (a user's statement can't write it), printed back, and
/// moved on by `ALTER INDEX k IGNORED`.
#[test]
fn a_keys_delete_only_state_reads_from_stored_text_only() {
    let stored = "CREATE TABLE `s1` (\n  `id` int(11) NOT NULL,\n  `b` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `k` (`b`) IGNORED `sprig_state`='delete_only'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
    let d = super::parse_stored(stored).unwrap();
    let k = &d.keys[d.key("k").unwrap()];
    assert!(k.ignored && super::delete_only(k));
    assert_eq!(render(&d), stored, "printed back as stored");
    // A user's statement doesn't take the option.
    assert!(create(stored, &cx()).is_err());
    // `ALTER INDEX k IGNORED`: write_only (still ignored).
    let d2 = alter(&d, "alter table s1 alter index k ignored", &cx()).unwrap();
    let k2 = &d2.keys[d2.key("k").unwrap()];
    assert!(k2.ignored && !super::delete_only(k2));
    // `NOT IGNORED` from delete_only: public, the state gone too.
    let d3 = alter(&d, "alter table s1 alter index k not ignored", &cx()).unwrap();
    let k3 = &d3.keys[d3.key("k").unwrap()];
    assert!(!k3.ignored && !super::delete_only(k3));
    // The engine's table definition reads the state.
    let td = crate::engine::table::parse(
        sprig_common::ids::ObjectId(5),
        1,
        sprig_common::ids::DbId(1),
        stored,
    )
    .unwrap();
    assert!(td.indexes[0].delete_only && td.indexes[0].ignored);
}

#[test]
fn a_drop_moves_a_write_only_key_to_delete_only() {
    let stored = "CREATE TABLE `s1` (\n  `id` int(11) NOT NULL,\n  `b` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `k` (`b`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
    let d = super::parse_stored(stored).unwrap();
    // public -> write_only, as any `ALTER INDEX k IGNORED`.
    let d1 = alter(&d, "alter table s1 alter index k ignored", &cx()).unwrap();
    let k1 = &d1.keys[d1.key("k").unwrap()];
    assert!(k1.ignored && !super::delete_only(k1));
    // Outside a drop, `IGNORED` again changes nothing.
    let same = alter(&d1, "alter table s1 alter index k ignored", &cx()).unwrap();
    assert!(!super::delete_only(&same.keys[same.key("k").unwrap()]));
    // A drop's second step (SE1664): write_only -> delete_only, printed
    // with the engine's own state.
    let d2 = crate::engine::ddl::DROP_STATES.sync_scope((), || {
        alter(&d1, "alter table s1 alter index k ignored", &cx()).unwrap()
    });
    let k2 = &d2.keys[d2.key("k").unwrap()];
    assert!(k2.ignored && super::delete_only(k2));
    assert!(render(&d2).contains("IGNORED `sprig_state`='delete_only'"));
    // A public key isn't moved two states at once.
    let d3 = crate::engine::ddl::DROP_STATES.sync_scope((), || {
        alter(&d, "alter table s1 alter index k ignored", &cx()).unwrap()
    });
    let k3 = &d3.keys[d3.key("k").unwrap()];
    assert!(k3.ignored && !super::delete_only(k3));
}

/// SE1851, SE1854: spatial columns print as each server keeps them, and
/// spatial keys meet the servers' checks before the engine's refusal.
#[test]
fn spatial_columns_and_keys() {
    let my = Ctx {
        mysql: true,
        ..cx()
    };
    let on = |sql: &str, c: &Ctx| match create(sql, c) {
        Ok(Created::Def(d)) => render(&d),
        Ok(Created::Like(..)) => "LIKE".into(),
        Err(e) => format!("ERROR {}: {}", e.protocol().mysql_errno, e.message),
    };
    let s = on(
        "CREATE TABLE g (p POINT SRID 4326, h GEOMETRY NOT NULL SRID 0, c GEOMCOLLECTION)",
        &my,
    );
    assert!(s.contains("`p` point SRID 4326 DEFAULT NULL"), "{s}");
    assert!(s.contains("`h` geometry NOT NULL SRID 0"), "{s}");
    assert!(s.contains("`c` geometrycollection DEFAULT NULL"), "{s}");
    assert!(shown("CREATE TABLE g (c GEOMCOLLECTION)").starts_with("ERROR 4161"));
    assert!(shown("CREATE TABLE g (p POINT SRID 4326)").starts_with("ERROR 1064"));
    assert!(on("CREATE TABLE g (p POINT SRID 99999)", &my).starts_with("ERROR 3548"));
    assert!(on("CREATE TABLE g (p POINT DEFAULT 'x')", &my).starts_with("ERROR 1101"));
    assert!(shown("CREATE TABLE g (p POINT DEFAULT 'x')").starts_with("ERROR 1416"));
    assert!(on("CREATE TABLE g (p POINT, SPATIAL KEY (p))", &my).starts_with("ERROR 1252"));
    assert!(on("CREATE TABLE g (p POINT, KEY (p))", &my).starts_with("ERROR 1252"));
    assert!(on("CREATE TABLE g (p POINT PRIMARY KEY)", &my).starts_with("ERROR 3728"));
    assert!(on("CREATE TABLE g (i INT NOT NULL, SPATIAL KEY (i))", &my).starts_with("ERROR 1687"));
    assert!(shown("CREATE TABLE g (i INT NOT NULL, SPATIAL KEY (i))").starts_with("ERROR 1210"));
    let refused = on("CREATE TABLE g (p POINT NOT NULL, SPATIAL KEY (p))", &my);
    assert!(refused.contains("SPATIAL keys"), "{refused}");
    let refused = shown("CREATE TABLE g (p POINT, KEY (p))");
    assert!(refused.contains("a key on a geometry column"), "{refused}");
}

/// `SHARDS=n` (N2P-12): read at `CREATE TABLE`, never part of the stored
/// definition, 1 to 4, and refused by `ALTER TABLE`.
#[test]
fn shards_is_a_creation_option() {
    let Ok(Created::Def(d)) = create(
        "create table s1 (id bigint primary key, v int) engine=InnoDB shards=4",
        &cx(),
    ) else {
        panic!()
    };
    assert_eq!(d.shards, Some(4));
    let s = render(&d);
    assert!(!s.to_ascii_uppercase().contains("SHARDS"), "{s}");
    let Ok(Created::Def(plain)) = create("create table s2 (id bigint primary key)", &cx()) else {
        panic!()
    };
    assert_eq!(plain.shards, None);
    for (sql, says) in [
        ("create table s3 (id int primary key) shards=0", "1210"),
        ("create table s3 (id int primary key) shards 5", "1210"),
    ] {
        assert!(
            shown(sql).starts_with(&format!("ERROR {says}:")),
            "{sql}: {}",
            shown(sql)
        );
    }
    let e = alter(&d, "alter table s1 shards=2", &cx()).unwrap_err();
    assert!(e.message.contains("SHARDS in ALTER TABLE"), "{}", e.message);
}

/// SE2315–SE2317: a functional key part's hidden column, as the MySQL
/// port's text rewrite writes it (`sprig_sql::compat::fxindex`): the
/// column it reads can't be renamed on 3306 (3837); it goes, with its
/// hidden check, once no key uses it; `CREATE INDEX` over an expression
/// adds them with `ADD CONSTRAINT IF NOT EXISTS`. As mysql:8.4.11 and
/// mariadb:11.8.9 answer.
#[test]
#[allow(clippy::too_many_lines)] // one table per case, as mysql:8.4.11 answers
fn functional_key_parts_follow_their_index() {
    use sprig_sql::compat::fxindex::{fx_check_name, fx_column, rewrite, rewrite_with};
    let my = Ctx {
        mysql: true,
        db_cs: ("utf8mb4".into(), "utf8mb4_0900_ai_ci".into()),
    };
    let lex = sprig_sql::lex::LexOptions::mysql84();
    let made = |sql: &str| {
        let text = String::from_utf8(rewrite(sql.as_bytes(), &lex).unwrap()).unwrap();
        match create(&text, &my) {
            Ok(Created::Def(d)) => d,
            _ => panic!("{text}"),
        }
    };
    let known: std::collections::BTreeMap<String, String> =
        [("s".to_owned(), "varchar(20)".to_owned())]
            .into_iter()
            .collect();
    let typed =
        |sql: &str| String::from_utf8(rewrite_with(sql.as_bytes(), &lex, &known).unwrap()).unwrap();
    let answer = |d: &super::Def, q: &str, c: &Ctx| {
        alter(d, q, c)
            .err()
            .map(|e| (e.protocol().mysql_errno, e.message))
    };

    // Renames of the column a cast reads.
    let ts = made(
        "CREATE TABLE ts (id INT PRIMARY KEY, s VARCHAR(30), t INT, INDEX ((CAST(s AS SIGNED))))",
    );
    let refused = Some((
        3837,
        "Column 's' has a functional index dependency and cannot be dropped or renamed.".to_owned(),
    ));
    for q in [
        "alter table ts rename column s to s2",
        "alter table ts rename column s to s",
        "alter table ts rename column S to s2",
        "alter table ts change s s2 varchar(30)",
        "alter table ts change column S s2 varchar(30)",
        "alter table ts rename column t to t2, rename column s to s2",
    ] {
        assert_eq!(answer(&ts, q, &my), refused, "{q}");
    }
    for q in [
        "alter table ts change s S varchar(30)",
        "alter table ts change s s varchar(40)",
        "alter table ts modify s varchar(40)",
        "alter table ts rename column t to t2",
        "alter table ts drop index functional_index, rename column s to s2",
    ] {
        assert_eq!(answer(&ts, q, &my), None, "{q}");
    }
    // 3307 renames it inside the expression, as MariaDB does.
    assert_eq!(
        answer(&ts, "alter table ts rename column s to s2", &cx()),
        None
    );

    // The hidden column and its check go with the last index over them.
    let c = fx_column("CAST(s AS CHAR(2))");
    let ck = fx_check_name(&c);
    let has = |d: &super::Def, col: &str| {
        (
            d.col(col).is_some(),
            d.checks
                .iter()
                .any(|k| k.name.eq_ignore_ascii_case(&fx_check_name(col))),
        )
    };
    let tc = made(
        "CREATE TABLE tc (id INT PRIMARY KEY, s VARCHAR(20), \
         INDEX a ((CAST(s AS CHAR(2)))), INDEX b ((CAST(s AS CHAR(2)))))",
    );
    assert_eq!(has(&tc, &c), (true, true));
    assert!(tc.checks.iter().any(|k| k.name == ck));
    let one = alter(&tc, "drop index a on tc", &my).unwrap();
    assert_eq!(has(&one, &c), (true, true), "index b still reads them");
    for (q, port) in [
        ("drop index b on tc", &my),
        ("alter table tc drop index b", &my),
        ("drop index b on tc", &cx()),
    ] {
        let none = alter(&one, q, port).unwrap();
        assert_eq!(has(&none, &c), (false, false), "{q}");
        assert_eq!(none.cols.len(), 2, "{q}");
    }
    // An index and the column it reads, dropped together; the column
    // alone is still refused (1054, which the gateway answers as 3837).
    let tu = made(
        "CREATE TABLE tu (id INT PRIMARY KEY, s VARCHAR(30), t INT, INDEX i ((CAST(s AS SIGNED))))",
    );
    let u = alter(&tu, "alter table tu drop index i, drop column s", &my).unwrap();
    let names: Vec<&str> = u.cols.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "t"]);
    assert!(u.checks.is_empty(), "{:?}", u.checks);
    assert_eq!(
        answer(&tu, "alter table tu drop column s", &my).map(|e| e.0),
        Some(1054)
    );
    // Dropped and added again over the same expression in one statement.
    let tv =
        made("CREATE TABLE tv (id INT PRIMARY KEY, s VARCHAR(20), INDEX a ((CAST(s AS CHAR(2)))))");
    let again = typed("ALTER TABLE tv DROP INDEX a, ADD INDEX j ((CAST(s AS CHAR(2))))");
    let v = alter(&tv, &again, &my).unwrap();
    assert_eq!(has(&v, &c), (true, true), "{again}");
    assert!(v.key("j").is_some() && v.key("a").is_none());

    // CREATE INDEX on a table: `ADD CONSTRAINT IF NOT EXISTS`.
    let none = alter(&one, "drop index b on tc", &my).unwrap();
    let ci = typed("CREATE INDEX i2 ON tc ((CAST(s AS CHAR(3))))");
    assert!(ci.contains("ADD CONSTRAINT IF NOT EXISTS"), "{ci}");
    let d = alter(&none, &ci, &my).unwrap_or_else(|e| panic!("{ci}: {}", e.message));
    let c3 = fx_column("CAST(s AS CHAR(3))");
    assert_eq!(has(&d, &c3), (true, true));
    // A second index over the same expression keeps that column's check.
    let d2 = alter(
        &d,
        &typed("CREATE INDEX i3 ON tc ((CAST(s AS CHAR(3))))"),
        &my,
    )
    .unwrap();
    assert_eq!(d2.checks, d.checks);
    assert!(d2.key("i2").is_some() && d2.key("i3").is_some());
    let d3 = alter(&d2, "drop index i2 on tc", &my).unwrap();
    assert_eq!(has(&d3, &c3), (true, true), "i3 still reads them");

    // MariaDB's form: a named check only; a name taken leaves the check.
    let Ok(Created::Def(t)) = create(
        "create table t (id int primary key, a int, constraint c1 check (a > 0))",
        &cx(),
    ) else {
        panic!()
    };
    let kept = alter(
        &t,
        "alter table t add constraint if not exists c1 check (a > 5)",
        &cx(),
    )
    .unwrap();
    assert_eq!(render(&kept), render(&t));
    let added = alter(
        &t,
        "alter table t add constraint if not exists c2 check (a < 9)",
        &cx(),
    )
    .unwrap();
    assert!(
        render(&added).contains("CONSTRAINT `c2` CHECK (`a` < 9)"),
        "{}",
        render(&added)
    );
    for q in [
        "alter table t add constraint if not exists u1 unique (a)",
        "alter table t add constraint if not exists check (a > 1)",
        "alter table t add constraint if exists c3 check (a > 1)",
    ] {
        assert_eq!(answer(&t, q, &cx()).map(|e| e.0), Some(1064), "{q}");
    }
    assert_eq!(
        answer(&t, "alter table t add constraint c1 check (a > 1)", &cx()).map(|e| e.0),
        Some(1826)
    );
}
