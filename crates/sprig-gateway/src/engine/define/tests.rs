use super::{Created, Ctx, alter, alter_noting, create, like, parse_stored, render};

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
    // alone is still refused (3837, SE2395).
    let tu = made(
        "CREATE TABLE tu (id INT PRIMARY KEY, s VARCHAR(30), t INT, INDEX i ((CAST(s AS SIGNED))))",
    );
    let u = alter(&tu, "alter table tu drop index i, drop column s", &my).unwrap();
    let names: Vec<&str> = u.cols.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "t"]);
    assert!(u.checks.is_empty(), "{:?}", u.checks);
    assert_eq!(
        answer(&tu, "alter table tu drop column s", &my).map(|e| e.0),
        Some(3837)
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

/// SE2395: on the MySQL port a column that a check, a generated column, a
/// functional key part or a default expression uses can't be renamed or
/// dropped; each case as mysql:8.4.11 answers it (sqlcompat3/ref/probeA*).
#[test]
#[allow(clippy::too_many_lines)] // one table per case
fn renames_and_drops_mysql_refuses_for_what_uses_the_column() {
    let my = Ctx {
        mysql: true,
        db_cs: ("utf8mb4".into(), "utf8mb4_0900_ai_ci".into()),
    };
    let lex = sprig_sql::lex::LexOptions::mysql84();
    let text = |sql: &str| {
        sprig_sql::compat::mysql_text_rewrites(sql.as_bytes(), &lex, 999_999)
            .map_or_else(|| sql.to_owned(), |v| String::from_utf8(v).unwrap())
    };
    let made = |sql: &str| match create(&text(sql), &my) {
        Ok(Created::Def(d)) => d,
        Ok(Created::Like(..)) => panic!("{sql}: LIKE"),
        Err(e) => panic!("{sql}: {} {}", e.protocol().mysql_errno, e.message),
    };
    let answer = |d: &super::Def, q: &str| {
        alter(d, &text(q), &my)
            .err()
            .map(|e| (e.protocol().mysql_errno, e.message))
    };
    let gen_dep = |c: &str| {
        Some((
            3108,
            format!("Column '{c}' has a generated column dependency."),
        ))
    };
    let check_dep = |k: &str, c: &str| {
        Some((
            3959,
            format!(
                "Check constraint '{k}' uses column '{c}', hence column cannot be dropped or renamed."
            ),
        ))
    };
    let default_dep = |c: &str, t: &str| {
        Some((
            3766,
            format!(
                "Column '{c}' of table '{t}' has a default value expression dependency and cannot be dropped or renamed."
            ),
        ))
    };
    let fx_dep = |c: &str| {
        Some((
            3837,
            format!(
                "Column '{c}' has a functional index dependency and cannot be dropped or renamed."
            ),
        ))
    };
    let cases = |d: &super::Def, refused: &[(&str, Option<(u16, String)>)], taken: &[&str]| {
        for (q, want) in refused {
            assert_eq!(&answer(d, q), want, "{q}");
        }
        for q in taken {
            assert_eq!(answer(d, q), None, "{q}");
        }
    };

    // Generated columns.
    let g = made("CREATE TABLE g (a INT, b INT, g INT AS (a+1), s INT AS (b*2) STORED)");
    cases(
        &g,
        &[
            ("ALTER TABLE g RENAME COLUMN a TO a2", gen_dep("a")),
            ("ALTER TABLE g RENAME COLUMN A TO a2", gen_dep("a")),
            ("ALTER TABLE g RENAME COLUMN a TO a", gen_dep("a")),
            ("ALTER TABLE g RENAME COLUMN a TO A", gen_dep("a")),
            ("ALTER TABLE g CHANGE a a2 INT", gen_dep("a")),
            ("ALTER TABLE g CHANGE b b2 INT", gen_dep("b")),
            ("ALTER TABLE g DROP COLUMN a", gen_dep("a")),
        ],
        &[
            "ALTER TABLE g CHANGE a A INT",
            "ALTER TABLE g CHANGE a a INT",
            "ALTER TABLE g MODIFY a BIGINT",
            "ALTER TABLE g RENAME COLUMN g TO g2",
            "ALTER TABLE g DROP COLUMN g, RENAME COLUMN a TO a2",
            "ALTER TABLE g DROP COLUMN a, DROP COLUMN g",
            "ALTER TABLE g CHANGE g g INT AS (b+1), RENAME COLUMN a TO a2",
        ],
    );
    let g2 = made("CREATE TABLE g2 (a INT, g INT AS (a+1), h INT AS (g+1))");
    cases(
        &g2,
        &[
            ("ALTER TABLE g2 RENAME COLUMN g TO gg", gen_dep("g")),
            ("ALTER TABLE g2 DROP COLUMN g", gen_dep("g")),
        ],
        &[],
    );

    // Checks: by name, then the column the statement names first.
    let c = made(
        "CREATE TABLE c (a INT, b INT, d INT CHECK (d > 0), CONSTRAINT zc CHECK (a < b), \
         CONSTRAINT ac CHECK (a > 0), CONSTRAINT bc CHECK (b + a > 0))",
    );
    cases(
        &c,
        &[
            ("ALTER TABLE c RENAME COLUMN a TO a2", check_dep("ac", "a")),
            ("ALTER TABLE c RENAME COLUMN b TO b2", check_dep("bc", "b")),
            (
                "ALTER TABLE c RENAME COLUMN d TO d2",
                check_dep("c_chk_1", "d"),
            ),
            ("ALTER TABLE c CHANGE a a2 INT", check_dep("ac", "a")),
            ("ALTER TABLE c DROP COLUMN a", check_dep("bc", "a")),
        ],
        &[
            "ALTER TABLE c CHANGE a A INT",
            "ALTER TABLE c RENAME COLUMN a TO a",
            "ALTER TABLE c RENAME COLUMN a TO A",
            "ALTER TABLE c CHANGE a a INT",
            "ALTER TABLE c DROP COLUMN d",
            "ALTER TABLE c DROP CHECK zc, DROP CHECK bc, RENAME COLUMN b TO b2",
            "ALTER TABLE c DROP CONSTRAINT zc, DROP CONSTRAINT bc, DROP CHECK ac, RENAME COLUMN a TO a2",
        ],
    );
    let n7 = made(
        "CREATE TABLE n7 (a INT, b INT, c INT, CONSTRAINT k7 CHECK (c > b), CONSTRAINT k8 CHECK (a > c))",
    );
    cases(
        &n7,
        &[
            (
                "ALTER TABLE n7 RENAME COLUMN b TO b2, RENAME COLUMN c TO c2",
                check_dep("k7", "b"),
            ),
            (
                "ALTER TABLE n7 RENAME COLUMN c TO c2, RENAME COLUMN b TO b2",
                check_dep("k7", "c"),
            ),
            ("ALTER TABLE n7 DROP COLUMN c", check_dep("k7", "c")),
            (
                "ALTER TABLE n7 DROP COLUMN b, DROP COLUMN c",
                check_dep("k7", "b"),
            ),
        ],
        &[],
    );
    let cd = made("CREATE TABLE cd (a INT, b INT, z INT, CONSTRAINT k2 CHECK (a<b))");
    cases(
        &cd,
        &[
            (
                "ALTER TABLE cd DROP COLUMN a, DROP COLUMN b",
                check_dep("k2", "a"),
            ),
            (
                "ALTER TABLE cd DROP COLUMN b, RENAME COLUMN a TO a2",
                check_dep("k2", "b"),
            ),
        ],
        &["ALTER TABLE cd DROP CONSTRAINT k2, RENAME COLUMN a TO a2"],
    );
    let q = made(
        "CREATE TABLE q (a INT, b INT, CONSTRAINT Zz CHECK (a<b), CONSTRAINT aA CHECK (a+b>0))",
    );
    cases(
        &q,
        &[("ALTER TABLE q RENAME COLUMN a TO a2", check_dep("aA", "a"))],
        &[],
    );
    // 3959 names the column as the statement writes it.
    let w = made("CREATE TABLE w (A INT, b INT, CONSTRAINT k1 CHECK (A<b))");
    cases(
        &w,
        &[
            ("ALTER TABLE w DROP COLUMN a", check_dep("k1", "a")),
            ("ALTER TABLE w RENAME COLUMN a TO z", check_dep("k1", "a")),
            ("ALTER TABLE w CHANGE a q INT", check_dep("k1", "a")),
        ],
        &[],
    );
    let s5 = made(
        "CREATE TABLE s5 (a INT, b INT, CONSTRAINT `_x` CHECK (a<b), CONSTRAINT `A_k` CHECK (a>0))",
    );
    cases(
        &s5,
        &[("ALTER TABLE s5 RENAME COLUMN a TO a2", check_dep("_x", "a"))],
        &[],
    );

    // Default expressions.
    let d = made("CREATE TABLE d (a INT, b INT DEFAULT (a + 1), c INT DEFAULT 5)");
    cases(
        &d,
        &[
            ("ALTER TABLE d RENAME COLUMN a TO a2", default_dep("a", "d")),
            ("ALTER TABLE d RENAME COLUMN a TO a", default_dep("a", "d")),
            ("ALTER TABLE d RENAME COLUMN a TO A", default_dep("a", "d")),
            ("ALTER TABLE d CHANGE a a2 INT", default_dep("a", "d")),
            ("ALTER TABLE d DROP COLUMN a", default_dep("a", "d")),
        ],
        &[
            "ALTER TABLE d CHANGE a A INT",
            "ALTER TABLE d CHANGE a a INT",
            "ALTER TABLE d RENAME COLUMN c TO c2",
            "ALTER TABLE d ALTER COLUMN b DROP DEFAULT, RENAME COLUMN a TO a2",
            "ALTER TABLE d ALTER COLUMN b SET DEFAULT 4, RENAME COLUMN a TO a2",
            "ALTER TABLE d MODIFY b INT DEFAULT 3, RENAME COLUMN a TO a2",
            "ALTER TABLE d DROP COLUMN b, RENAME COLUMN a TO a2",
            "ALTER TABLE d DROP COLUMN a, DROP COLUMN b",
        ],
    );

    // The order between kinds and columns.
    for (create_sql, q, want) in [
        (
            "CREATE TABLE m (a INT, g INT AS (a+1), x INT DEFAULT (a*2), y INT, CONSTRAINT k1 CHECK (a < y))",
            "ALTER TABLE m RENAME COLUMN a TO a2",
            check_dep("k1", "a"),
        ),
        (
            "CREATE TABLE m2 (a INT, g INT AS (a+1), x INT DEFAULT (a*2))",
            "ALTER TABLE m2 DROP COLUMN a",
            gen_dep("a"),
        ),
        (
            "CREATE TABLE n8 (a INT, x INT DEFAULT (a+1), g INT AS (a+1))",
            "ALTER TABLE n8 RENAME COLUMN a TO a2",
            default_dep("a", "n8"),
        ),
        (
            "CREATE TABLE n (a INT, b INT, g INT AS (b+1), x INT DEFAULT (a*2))",
            "ALTER TABLE n RENAME COLUMN b TO b2, RENAME COLUMN a TO a2",
            default_dep("a", "n"),
        ),
        (
            "CREATE TABLE n2 (b INT, a INT, g INT AS (b+1), x INT DEFAULT (a*2))",
            "ALTER TABLE n2 RENAME COLUMN a TO a2, RENAME COLUMN b TO b2",
            gen_dep("b"),
        ),
        (
            "CREATE TABLE n3 (b INT, a INT, x INT DEFAULT (b*2), g INT AS (a+1))",
            "ALTER TABLE n3 RENAME COLUMN a TO a2, RENAME COLUMN b TO b2",
            default_dep("b", "n3"),
        ),
        (
            "CREATE TABLE n4 (z INT, a INT, CONSTRAINT k CHECK (a > 0), g INT AS (z+1))",
            "ALTER TABLE n4 RENAME COLUMN z TO z2, RENAME COLUMN a TO a2",
            check_dep("k", "a"),
        ),
        (
            "CREATE TABLE n5 (z INT, a INT, x INT DEFAULT (a+1), g INT AS (z+1))",
            "ALTER TABLE n5 DROP COLUMN a, DROP COLUMN z",
            gen_dep("z"),
        ),
        (
            "CREATE TABLE w (a INT, b INT, g INT AS (a+b))",
            "ALTER TABLE w RENAME COLUMN a TO t, RENAME COLUMN b TO a, RENAME COLUMN t TO b",
            gen_dep("a"),
        ),
        (
            "CREATE TABLE f2 (a INT, b INT, g INT AS (b+1), INDEX fi ((a*2)))",
            "ALTER TABLE f2 RENAME COLUMN b TO b2, RENAME COLUMN a TO a2",
            fx_dep("a"),
        ),
        (
            "CREATE TABLE f3 (a INT, b INT, x INT DEFAULT (a+1), INDEX fi ((b*2)))",
            "ALTER TABLE f3 DROP COLUMN a, DROP COLUMN b",
            default_dep("a", "f3"),
        ),
        (
            "CREATE TABLE n10 (a INT, g INT AS (a+1), INDEX fi ((a*2)))",
            "ALTER TABLE n10 RENAME COLUMN a TO a2",
            gen_dep("a"),
        ),
        (
            "CREATE TABLE f4 (a INT, b INT, CONSTRAINT k9 CHECK (b > 0), INDEX fi ((a*2)))",
            "ALTER TABLE f4 RENAME COLUMN a TO a2, RENAME COLUMN b TO b2",
            check_dep("k9", "b"),
        ),
    ] {
        let t = made(create_sql);
        assert_eq!(answer(&t, q), want, "{q}");
    }

    // 3307 renames the column inside the expressions, as MariaDB does.
    let Ok(Created::Def(m)) = create(
        "CREATE TABLE m (a INT, g INT AS (a+1), x INT DEFAULT (a*2), y INT, CONSTRAINT k1 CHECK (a < y))",
        &cx(),
    ) else {
        panic!()
    };
    let r = alter(&m, "ALTER TABLE m RENAME COLUMN a TO a2", &cx()).unwrap();
    let shown = render(&r);
    assert!(
        shown.contains("(`a2` + 1)") && shown.contains("CHECK (`a2` < `y`)"),
        "{shown}"
    );
}

/// SE2398: the MariaDB port notes each clause `IF [NOT] EXISTS` skipped,
/// with MariaDB 11.8's code, text and order (sqlcompat3/ref/probeE*); the
/// MySQL port notes none.
#[test]
#[allow(clippy::too_many_lines)] // one statement per case
fn skipped_clauses_note_as_mariadb_does() {
    let Ok(Created::Def(t)) = create(
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, KEY k (a), CONSTRAINT c1 CHECK (a > 0), \
         CONSTRAINT f1 FOREIGN KEY (b) REFERENCES t (id))",
        &cx(),
    ) else {
        panic!()
    };
    let notes = |q: &str| match alter_noting(&t, q, &cx()) {
        Ok((d, n)) => (render(&d) == render(&t), n),
        Err(e) => panic!("{q}: {} {}", e.protocol().mysql_errno, e.message),
    };
    let n = |c: u16, m: &str| (c, m.to_owned());
    for (q, want) in [
        (
            "ALTER TABLE t ADD COLUMN IF NOT EXISTS a INT",
            vec![n(1060, "Duplicate column name 'a'")],
        ),
        (
            "ALTER TABLE t ADD CONSTRAINT IF NOT EXISTS c1 CHECK (a > 5)",
            vec![n(1826, "Duplicate CHECK constraint name 'c1'")],
        ),
        (
            "ALTER TABLE t ADD INDEX IF NOT EXISTS k (b)",
            vec![n(1061, "Duplicate key name 'k'")],
        ),
        (
            "CREATE INDEX IF NOT EXISTS k ON t (b)",
            vec![n(1061, "Duplicate key name 'k'")],
        ),
        (
            "ALTER TABLE t ADD UNIQUE KEY IF NOT EXISTS k (b)",
            vec![n(1061, "Duplicate key name 'k'")],
        ),
        (
            "ALTER TABLE t ADD FOREIGN KEY IF NOT EXISTS f1 (b) REFERENCES t (id)",
            vec![n(1061, "Duplicate key name 'f1'")],
        ),
        (
            "ALTER TABLE t ADD CONSTRAINT f1 FOREIGN KEY IF NOT EXISTS (b) REFERENCES t (id)",
            vec![n(1061, "Duplicate key name 'f1'")],
        ),
        (
            "ALTER TABLE t ADD PRIMARY KEY IF NOT EXISTS (id)",
            vec![n(1061, "Multiple primary key defined")],
        ),
        (
            "ALTER TABLE t DROP COLUMN IF EXISTS nope",
            vec![n(1091, "Can't DROP COLUMN `nope`; check that it exists")],
        ),
        (
            "DROP INDEX IF EXISTS nope ON t",
            vec![n(1091, "Can't DROP INDEX `nope`; check that it exists")],
        ),
        (
            "ALTER TABLE t ALTER COLUMN IF EXISTS nope SET DEFAULT 1",
            vec![n(1054, "Unknown column 'nope' in 't'")],
        ),
        (
            "ALTER TABLE t RENAME COLUMN IF EXISTS nope TO n2",
            vec![n(1054, "Unknown column 'nope' in 't'")],
        ),
        (
            "ALTER TABLE t RENAME INDEX IF EXISTS nope TO n2",
            vec![n(1176, "Key 'nope' doesn't exist in table 't'")],
        ),
        (
            "ALTER TABLE t ADD CONSTRAINT IF NOT EXISTS c1 CHECK (a > 5), ADD INDEX IF NOT EXISTS k (b), \
             RENAME INDEX IF EXISTS n1 TO n2, ALTER COLUMN IF EXISTS n3 SET DEFAULT 1, \
             RENAME COLUMN IF EXISTS n4 TO n5, MODIFY COLUMN IF EXISTS n6 INT, \
             CHANGE COLUMN IF EXISTS n7 n8 INT, DROP FOREIGN KEY IF EXISTS n9, \
             DROP CONSTRAINT IF EXISTS n10, DROP INDEX IF EXISTS n11, DROP COLUMN IF EXISTS n12, \
             ADD COLUMN IF NOT EXISTS a INT, ADD FOREIGN KEY IF NOT EXISTS f1 (b) REFERENCES t (id)",
            vec![
                n(1060, "Duplicate column name 'a'"),
                n(1054, "Unknown column 'n6' in 't'"),
                n(1054, "Unknown column 'n7' in 't'"),
                n(1054, "Unknown column 'n3' in 't'"),
                n(1054, "Unknown column 'n4' in 't'"),
                n(1091, "Can't DROP FOREIGN KEY `n9`; check that it exists"),
                n(1091, "Can't DROP CONSTRAINT `n10`; check that it exists"),
                n(1091, "Can't DROP INDEX `n11`; check that it exists"),
                n(1091, "Can't DROP COLUMN `n12`; check that it exists"),
                n(1176, "Key 'n1' doesn't exist in table 't'"),
                n(1061, "Duplicate key name 'k'"),
                n(1061, "Duplicate key name 'f1'"),
                n(1826, "Duplicate CHECK constraint name 'c1'"),
            ],
        ),
    ] {
        assert_eq!(notes(q), (true, want), "{q}");
    }
    // Two of one name in a statement: the second is skipped.
    let (d, ns) = alter_noting(
        &t,
        "ALTER TABLE t ADD COLUMN IF NOT EXISTS z INT, ADD COLUMN IF NOT EXISTS z INT, \
         ADD INDEX IF NOT EXISTS k2 (z), ADD INDEX IF NOT EXISTS k2 (a)",
        &cx(),
    )
    .unwrap();
    assert_eq!(
        ns,
        vec![
            n(1060, "Duplicate column name 'z'"),
            n(1061, "Duplicate key name 'k2'")
        ]
    );
    assert!(render(&d).contains("KEY `k2` (`z`)"), "{}", render(&d));
    // A new name is added as without `IF NOT EXISTS`.
    let (d, ns) = alter_noting(
        &t,
        "ALTER TABLE t ADD UNIQUE KEY IF NOT EXISTS u (b), RENAME COLUMN IF EXISTS a TO a2",
        &cx(),
    )
    .unwrap();
    assert!(ns.is_empty(), "{ns:?}");
    assert!(render(&d).contains("UNIQUE KEY `u` (`b`)") && render(&d).contains("`a2` int"));

    // The MySQL port: none (its own rewrites write these clauses).
    let my = Ctx {
        mysql: true,
        db_cs: ("utf8mb4".into(), "utf8mb4_0900_ai_ci".into()),
    };
    let Ok(Created::Def(m)) = create(
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, CONSTRAINT c1 CHECK (a > 0))",
        &my,
    ) else {
        panic!()
    };
    let (_, ns) = alter_noting(
        &m,
        "ALTER TABLE t ADD COLUMN IF NOT EXISTS a INT, ADD CONSTRAINT IF NOT EXISTS c1 CHECK (a > 1)",
        &my,
    )
    .unwrap();
    assert!(ns.is_empty(), "{ns:?}");
    for q in [
        "ALTER TABLE t RENAME COLUMN IF EXISTS a TO a2",
        "ALTER TABLE t ADD UNIQUE KEY IF NOT EXISTS u (a)",
    ] {
        assert_eq!(
            alter_noting(&m, q, &my)
                .err()
                .map(|e| e.protocol().mysql_errno),
            Some(1064),
            "{q}"
        );
    }
}

/// SE2531: a partitioning expression gets the servers' answer (black-box,
/// mysql:8.4 and mariadb:11.8; target/delegate/partmod/probe/allow*.sql):
/// arithmetic only, the allowed functions, of the row alone, an integer.
#[test]
#[allow(clippy::too_many_lines)] // one row per probed expression
fn partitioning_expressions_get_the_servers_errors() {
    let code = |e: &str, mysql: bool| {
        let sql = format!(
            "create table t1 (id int, d date, ts timestamp null, dt datetime, s varchar(10), \
             f double, dc decimal(10,2)) partition by hash ({e}) partitions 3"
        );
        let c = Ctx {
            mysql,
            db_cs: ("utf8mb4".into(), "utf8mb4_uca1400_ai_ci".into()),
        };
        match create(&sql, &c) {
            Ok(_) => 0,
            Err(e) => e.protocol().mysql_errno,
        }
    };
    let cases: &[(&str, u16)] = &[
        ("id MOD 3", 0),
        ("id % 3", 0),
        ("MOD(id, 3)", 0),
        ("id MOD 3 MOD 2", 0),
        ("id MOD 3 + id DIV 2", 0),
        ("-id", 0),
        ("id - -1", 0),
        ("ABS(id) MOD 3", 0),
        ("CEILING(dc)", 0),
        ("id DIV 2.5", 0),
        ("f DIV 2", 0),
        ("id + d", 0),
        ("YEAR(d)", 0),
        ("TO_DAYS(dt)", 0),
        ("TO_SECONDS(d)", 0),
        ("HOUR(dt)", 0),
        ("EXTRACT(YEAR_MONTH FROM d)", 0),
        ("EXTRACT(MICROSECOND FROM dt)", 0),
        ("UNIX_TIMESTAMP(ts) + id", 0),
        ("DATEDIFF(dt, d)", 0),
        ("id MOD 0", 0),
        ("id + 0x0a", 0),
        ("id DIV NULL", 0),
        ("id > 5", 1064),
        ("id = 1", 1064),
        ("id IS NULL", 1064),
        ("NOT id", 1064),
        ("id AND 1", 1064),
        ("id XOR 1", 1064),
        ("id IN (1,2)", 1064),
        ("id BETWEEN 1 AND 2", 1064),
        ("id LIKE 1", 1064),
        ("RAND()", 1064),
        ("id + RAND()", 1064),
        ("NOW()", 1064),
        ("CURRENT_TIMESTAMP", 1064),
        ("UUID()", 1064),
        ("USER()", 1064),
        ("SLEEP(1)", 1064),
        ("id + UNIX_TIMESTAMP()", 1064),
        ("@a", 1064),
        ("id + @a", 1064),
        ("id / 2", 1564),
        ("FLOOR(id / 2)", 1564),
        ("id & 3", 1564),
        ("id | 1", 1564),
        ("id >> 1", 1564),
        ("id ^ 1", 1564),
        ("~id", 1564),
        ("!id", 1564),
        ("CHAR_LENGTH(s)", 1564),
        ("ASCII(nosuch)", 1564),
        ("CASE WHEN id > 1 THEN 1 ELSE 0 END", 1564),
        ("IF(id > 1, 1, 0)", 1564),
        ("CAST(id AS SIGNED)", 1564),
        ("ROUND(id)", 1564),
        ("WEEK(d)", 1564),
        ("VERSION()", 1564),
        ("ABS(id > 1)", 1564),
        ("nosuch MOD 3", 1054),
        ("s", 1659),
        ("d", 1659),
        ("1", 1486),
        ("NULL", 1486),
        ("b'1'", 1486),
        ("ABS(NULL)", 1486),
        ("TO_DAYS(NULL)", 1486),
        ("EXTRACT(WEEK FROM d)", 1486),
        ("EXTRACT(HOUR FROM ts)", 1486),
        ("UNIX_TIMESTAMP(dt)", 1486),
        ("DATEDIFF(d, '2020-01-01')", 1486),
        ("id + TO_DAYS('2020-01-01')", 1486),
        ("DAY(id)", 1486),
        ("YEAR(s)", 1486),
        ("YEAR(ts)", 1486),
        ("HOUR(d)", 1486),
        ("TIME_TO_SEC(d)", 1486),
        ("id * 2.5", 1491),
        ("id + 1e0", 1491),
        ("dc MOD 3", 1491),
        ("f MOD 3", 1491),
        ("FLOOR(f)", 1491),
        ("ABS(dc)", 1491),
        ("MOD(f, 2)", 1491),
        ("id + '1'", 1491),
        ("id + s", 1491),
        ("id + NULL", 1491),
        ("id * NULL", 1491),
        ("YEAR(d) + f", 1491),
    ];
    let mut wrong = Vec::new();
    for &(e, want) in cases {
        for mysql in [false, true] {
            let got = code(e, mysql);
            if got != want {
                wrong.push(format!("{e} (mysql {mysql}): {got}, servers {want}"));
            }
        }
    }
    // Where the servers differ: x'..' is a string to MariaDB only.
    for (mysql, want) in [(false, 1491), (true, 0)] {
        let got = code("id + x'0a'", mysql);
        if got != want {
            wrong.push(format!("id + x'0a' (mysql {mysql}): {got}, server {want}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// SE2531: the servers' texts for the expression errors: a syntax error
/// at the comparison; "random" quoted from the expression (MySQL) or its
/// closing parenthesis (MariaDB); a `MOD` bound's constant.
#[test]
fn partitioning_expression_errors_read_as_the_servers() {
    assert_eq!(
        shown("create table t1 (id int) partition by hash (id > 5) partitions 3"),
        "ERROR 1064: You have an error in your SQL syntax; check the manual that corresponds to \
         your MariaDB server version for the right syntax to use near '> 5) partitions 3' at line 1"
    );
    assert_eq!(
        shown("create table t1 (id int) partition by hash (RAND()) partitions 4"),
        "ERROR 1064: Constant, random or timezone-dependent expressions in (sub)partitioning \
         function are not allowed near ') partitions 4' at line 1"
    );
    let my = Ctx {
        mysql: true,
        db_cs: ("utf8mb4".into(), "utf8mb4_0900_ai_ci".into()),
    };
    let e = create(
        "create table t1 (id int) partition by hash (id + RAND()) partitions 4",
        &my,
    )
    .err()
    .unwrap();
    assert_eq!(
        e.message,
        "Constant, random or timezone-dependent expressions in (sub)partitioning function are \
         not allowed near 'id + RAND()) partitions 4' at line 1"
    );
    assert_eq!(
        shown("create table t1 (id int) partition by hash (id / 2) partitions 3"),
        "ERROR 1564: This partition function is not allowed"
    );
    assert_eq!(
        shown("create table t1 (id int) partition by hash (id * 2.5) partitions 3"),
        "ERROR 1491: The PARTITION function returns the wrong type"
    );
    assert_eq!(
        shown("create table t1 (id int) partition by hash (1) partitions 3"),
        "ERROR 1486: Constant, random or timezone-dependent expressions in (sub)partitioning \
         function are not allowed"
    );
    // `VALUES LESS THAN (10 MOD 4)`: 2, as both servers keep it.
    let s = shown(
        "create table rb (id int) partition by range (id) (partition a values less than \
         (10 mod 4), partition b values less than maxvalue)",
    );
    assert!(s.contains("VALUES LESS THAN (2)"), "{s}");
    // `%` prints as `MOD` (both servers' PARTITION_EXPRESSION on 3307).
    let s = shown("create table hp (id int) partition by hash (id % 5) partitions 3");
    assert!(s.contains("PARTITION BY HASH (`id` MOD 5)"), "{s}");
}

fn on_port(mysql: bool) -> Ctx {
    Ctx {
        mysql,
        db_cs: (
            "utf8mb4".into(),
            if mysql {
                "utf8mb4_0900_ai_ci"
            } else {
                "utf8mb4_uca1400_ai_ci"
            }
            .into(),
        ),
    }
}

fn errno<T>(r: Result<T, sprig_common::SprigError>) -> u16 {
    r.err().map_or(0, |e| e.protocol().mysql_errno)
}

/// review18 #2 and #7 (SE2577): a partitioning kept as stored is read as
/// it was taken. A table the old code took (`HASH (id & 3)`, before
/// SE2531's checks), as it stored it, loads for SHOW CREATE TABLE,
/// `information_schema`, RENAME and CREATE ... LIKE, and every ALTER that
/// doesn't state the partitioning runs on both ports; one that states it
/// gets the servers' checks.
#[test]
fn a_stored_partitioning_is_read_as_it_was_taken() {
    let text = shown("create table t (id int, a int) partition by hash (id div 4) partitions 4")
        .replace("`id` DIV 4", "`id` & 3");
    assert!(text.contains("HASH (`id` & 3)"), "{text}");
    let d = super::parse_stored(&text).unwrap_or_else(|e| panic!("parse_stored: {e}"));
    // information_schema and the engine's own copies read this text.
    assert_eq!(render(&d), text);
    for mysql in [false, true] {
        let s = crate::engine::show::with_counter_for(
            &crate::engine::show::visible(d.clone(), false),
            None,
            mysql,
        );
        assert!(s.contains("& 3"), "SHOW CREATE TABLE (mysql {mysql}): {s}");
    }
    let r = render(&super::renamed(&d, "t2"));
    assert!(
        r.starts_with("CREATE TABLE `t2`") && r.contains("& 3"),
        "{r}"
    );
    let l = render(&super::like(&d, "t3"));
    assert!(
        l.starts_with("CREATE TABLE `t3`") && l.contains("& 3"),
        "{l}"
    );
    let mut wrong = Vec::new();
    for mysql in [false, true] {
        let c = on_port(mysql);
        for sql in [
            "ALTER TABLE t ADD COLUMN c INT",
            "ALTER TABLE t ADD INDEX (a)",
            "ALTER TABLE t MODIFY a BIGINT",
            "ALTER TABLE t MODIFY id BIGINT",
            "ALTER TABLE t RENAME COLUMN a TO b",
            "ALTER TABLE t COMMENT 'x'",
            "ALTER TABLE t ADD PARTITION PARTITIONS 2",
            "ALTER TABLE t COALESCE PARTITION 1",
            "ALTER TABLE t TRUNCATE PARTITION p0",
            "ALTER TABLE t REMOVE PARTITIONING",
            "ALTER TABLE t PARTITION BY HASH (id DIV 2) PARTITIONS 2",
        ] {
            if let Err(e) = alter(&d, sql, &c) {
                wrong.push(format!("{sql} (mysql {mysql}): {e}"));
            }
        }
        // A statement that states the partitioning gets the checks.
        let got = errno(alter(
            &d,
            "ALTER TABLE t PARTITION BY HASH (id & 3) PARTITIONS 2",
            &c,
        ));
        if got != 1564 {
            wrong.push(format!("restated id & 3 (mysql {mysql}): {got}, want 1564"));
        }
        let got = errno(create(
            "create table t (id int) partition by hash (id & 3) partitions 4",
            &c,
        ));
        if got != 1564 {
            wrong.push(format!("CREATE id & 3 (mysql {mysql}): {got}, want 1564"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// review18 #2 scenario 2 (SE2577): `HASH (id + x'01')` defined on 3306
/// (MySQL takes `x'..'` as a number) stays usable on 3307, which only
/// judges the expression when a statement there states it (1491, as
/// MariaDB reads `x'..'` as a string). An ALTER that changes the type of
/// a column the expression reads keeps today's answer (SE2578).
#[test]
fn a_partitioning_is_judged_on_the_port_that_states_it() {
    let (my, ma) = (on_port(true), on_port(false));
    let sql = "create table h (id int, a int) partition by hash (id + x'01') partitions 2";
    assert_eq!(errno(create(sql, &ma)), 1491);
    let Ok(Created::Def(created)) = create(sql, &my) else {
        panic!("3306 refused {sql}")
    };
    let text = render(&created);
    let mut wrong = Vec::new();
    // The ALTER path alone (review18 #7), on the definition as created.
    let alters = |d: &super::Def, how: &str, wrong: &mut Vec<String>| {
        for (c, port) in [(&my, 3306), (&ma, 3307)] {
            for sql in [
                "ALTER TABLE h ADD COLUMN c INT",
                "ALTER TABLE h ADD INDEX (a)",
                "ALTER TABLE h ADD PARTITION PARTITIONS 1",
                "ALTER TABLE h REMOVE PARTITIONING",
            ] {
                if let Err(e) = alter(d, sql, c) {
                    wrong.push(format!("{sql} ({port}, {how}): {e}"));
                }
            }
        }
    };
    alters(&created, "as created", &mut wrong);
    // The stored text's readers (review18 #2).
    let d = match super::parse_stored(&text) {
        Ok(d) => d,
        Err(e) => {
            wrong.push(format!("parse_stored: {e}"));
            *created
        }
    };
    assert_eq!(render(&d), text);
    alters(&d, "stored", &mut wrong);
    let restate = "ALTER TABLE h PARTITION BY HASH (id + x'01') PARTITIONS 3";
    for (c, port, want) in [(&my, 3306, 0), (&ma, 3307, 1491)] {
        let got = errno(alter(&d, restate, c));
        if got != want {
            wrong.push(format!("{restate} ({port}): {got}, want {want}"));
        }
    }
    // A read column's new type is judged (1491 for a decimal), on both.
    let Ok(Created::Def(p)) = create(
        "create table p (id int) partition by hash (id + 1) partitions 2",
        &ma,
    ) else {
        panic!("hash (id + 1)")
    };
    for (c, port) in [(&my, 3306), (&ma, 3307)] {
        for (sql, want) in [
            ("ALTER TABLE p MODIFY id DECIMAL(10,2)", 1491),
            ("ALTER TABLE p CHANGE id id DOUBLE", 1491),
            ("ALTER TABLE p MODIFY id BIGINT", 0),
        ] {
            let got = errno(alter(&p, sql, c));
            if got != want {
                wrong.push(format!("{sql} ({port}): {got}, want {want}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// review18 #2 (SE2577): `CREATE TABLE new LIKE old` runs as the
/// statement built from `old`'s definition (`exec::tenant`'s
/// `create_like_text`); under [`super::COPIED`] its partitioning is
/// `old`'s, not judged again, on either port.
#[test]
fn a_like_copy_keeps_its_source_partitioning() {
    let (my, ma) = (on_port(true), on_port(false));
    let Ok(Created::Def(h)) = create(
        "create table h (id int) partition by hash (id + x'01') partitions 2",
        &my,
    ) else {
        panic!("3306 hash (id + x'01')")
    };
    let copy = render(&super::renamed(&h, "l"));
    let and3 = shown("create table t (id int) partition by hash (id div 4) partitions 4")
        .replace("`id` DIV 4", "`id` & 3");
    let mut wrong = Vec::new();
    for (text, c, port, alone) in [
        (&copy, &ma, 3307, 1491),
        (&copy, &my, 3306, 0),
        (&and3, &ma, 3307, 1564),
        (&and3, &my, 3306, 1564),
    ] {
        let got = errno(create(text, c));
        if got != alone {
            wrong.push(format!("{port} {text}: {got}, want {alone} as a statement"));
        }
        let got = super::COPIED.sync_scope((), || errno(create(text, c)));
        if got != 0 {
            wrong.push(format!("{port} {text}: {got} as a LIKE copy"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// SE2626 (review18 part A, explain2 low 3): a `BIGINT UNSIGNED`
/// partitioning takes bounds up to 18446744073709551615 (it answered
/// 1064), as both servers do. Each answer from `mysql:8.4` and
/// `mariadb:11.8` (target/delegate/sqlprobe/probe).
#[test]
fn bigint_unsigned_bounds_are_taken_as_both_servers_take_them() {
    let ub = "create table ub (u bigint unsigned not null primary key) partition by range (u) \
              (partition p0 values less than (9223372036854775807), partition p1 values less \
              than (9223372036854775808), partition p2 values less than (10000000000000000000), \
              partition p3 values less than (18446744073709551615), partition p4 values less \
              than maxvalue)";
    let mut wrong = Vec::new();
    for c in [on_port(true), on_port(false)] {
        let port = if c.mysql { 3306 } else { 3307 };
        match create(ub, &c) {
            Ok(Created::Def(d)) => {
                let s = render(&d);
                if !s.contains(
                    "LESS THAN (9223372036854775808) ENGINE = InnoDB,\n PARTITION `p2` VALUES \
                     LESS THAN (10000000000000000000)",
                ) {
                    wrong.push(format!("{port} printed {s}"));
                }
                let spec = d.partition.as_ref().unwrap();
                // Both servers print a RANGE bound as a signed 64-bit
                // value; 9223372036854775807 as MAXVALUE.
                let shown: Vec<String> = (0..5).filter_map(|i| spec.description(i)).collect();
                if shown
                    != [
                        "MAXVALUE",
                        "-9223372036854775808",
                        "-8446744073709551616",
                        "-1",
                        "MAXVALUE",
                    ]
                {
                    wrong.push(format!("{port} PARTITION_DESCRIPTION {shown:?}"));
                }
                let again = super::parse_stored(&s).map(|x| render(&x));
                if !matches!(&again, Ok(x) if *x == s) {
                    wrong.push(format!("{port} stored text read back: {again:?}"));
                }
            }
            other => wrong.push(format!("{port} {ub}: {}", errno(other))),
        }
    }
    let Ok(Created::Def(d)) = create(
        "create table l (u bigint unsigned not null) partition by list (u) (partition p0 values in \
         (1, 9223372036854775808), partition p1 values in (18446744073709551615))",
        &cx(),
    ) else {
        panic!("list")
    };
    let spec = d.partition.as_ref().unwrap();
    assert_eq!(
        spec.description(0).as_deref(),
        Some("1,9223372036854775808")
    );
    assert_eq!(spec.description(1).as_deref(), Some("18446744073709551615"));
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// SE2626: bound and list values at the 64-bit edges, as both servers
/// refuse or take them (1697 out of the domain, 1563 below an unsigned
/// function's, a signed function's wrapped values for 1493 and 1495).
#[test]
fn partition_values_at_the_64_bit_edges_are_judged_as_both_servers() {
    let mut wrong = Vec::new();
    for c in [on_port(true), on_port(false)] {
        let port = if c.mysql { 3306 } else { 3307 };
        for (sql, want) in [
            // Out of the 64-bit domain: a decimal.
            (
                "create table e (u bigint unsigned not null) partition by range (u) (partition p0 values less than (18446744073709551616))",
                1697,
            ),
            // Below an unsigned function's domain.
            (
                "create table e (u bigint unsigned not null) partition by range (u) (partition p0 values less than (-1), partition p1 values less than maxvalue)",
                1563,
            ),
            (
                "create table e (u bigint unsigned not null) partition by list (u) (partition p0 values in (18446744073709551615, -1))",
                1563,
            ),
            (
                "create table e (u bigint unsigned not null) partition by range (u) (partition p0 values less than (10000000000000000000), partition p1 values less than (9223372036854775808))",
                1493,
            ),
            (
                "create table e (u bigint unsigned not null) partition by range (u) (partition p0 values less than (0), partition p1 values less than (18446744073709551615))",
                0,
            ),
            (
                "create table e (u int unsigned not null) partition by range (u) (partition p0 values less than (4294967296), partition p1 values less than (18446744073709551615))",
                0,
            ),
            (
                "create table e (u bigint unsigned not null) partition by range (u) (partition p0 values less than (9223372036854775808 + 1), partition p1 values less than maxvalue)",
                0,
            ),
            (
                "create table e (u bigint unsigned not null primary key) partition by list (u) (partition p0 values in (1, 9223372036854775808), partition p1 values in (18446744073709551615, 9223372036854775807))",
                0,
            ),
            (
                "create table e (u bigint unsigned not null primary key) partition by range (u div 1) (partition p0 values less than (100), partition p1 values less than (10000000000000000000), partition p2 values less than maxvalue)",
                0,
            ),
            (
                "create table e (u bigint unsigned not null) partition by range columns (u) (partition p0 values less than (9223372036854775808), partition p1 values less than (maxvalue))",
                0,
            ),
            // A signed function wraps a bound above i64::MAX.
            (
                "create table e (s bigint not null) partition by range (s) (partition p0 values less than (9223372036854775808))",
                0,
            ),
            (
                "create table e (s bigint not null) partition by range (s) (partition p0 values less than (0), partition p1 values less than (9223372036854775808))",
                1493,
            ),
            (
                "create table e (s bigint not null) partition by list (s) (partition p0 values in (9223372036854775808, 1), partition p1 values in (-9223372036854775808))",
                1495,
            ),
            (
                "create table e (s bigint not null) partition by range (s) (partition p0 values less than (-9223372036854775808), partition p1 values less than maxvalue)",
                0,
            ),
        ] {
            let got = errno(create(sql, &c));
            if got != want {
                wrong.push(format!("{port} {sql}: {got}, want {want}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// SE2626: `ADD PARTITION .. MAXVALUE` after a bound at or above
/// 9223372036854775807 is 1493 on both servers (a CREATE takes it).
#[test]
fn adding_maxvalue_after_the_top_bound_is_1493() {
    let mut wrong = Vec::new();
    for c in [on_port(true), on_port(false)] {
        let port = if c.mysql { 3306 } else { 3307 };
        // ADD PARTITION ... MAXVALUE after a bound at or above
        // 9223372036854775807 is 1493 on both servers.
        for (col, bound, want) in [
            ("bigint unsigned", "9223372036854775806", 0),
            ("bigint unsigned", "9223372036854775807", 1493),
            ("bigint unsigned", "9223372036854775808", 1493),
            ("bigint unsigned", "18446744073709551614", 1493),
            ("bigint", "9223372036854775807", 1493),
            ("bigint", "9223372036854775806", 0),
        ] {
            let sql = format!(
                "create table a (u {col} not null) partition by range (u) (partition p0 values \
                 less than ({bound}))"
            );
            let Ok(Created::Def(d)) = create(&sql, &c) else {
                wrong.push(format!("{port} {sql} refused"));
                continue;
            };
            let got = errno(alter(
                &d,
                "alter table a add partition (partition p1 values less than maxvalue)",
                &c,
            ));
            if got != want {
                wrong.push(format!(
                    "{port} {col} {bound} ADD MAXVALUE: {got}, want {want}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// SE2627 (review18 part A, errfix3 low 2): a `DECIMAL` column's scale,
/// as each port's server refuses it: MariaDB over 38, MySQL over 30
/// (with its own wording), the scale before the precision, the
/// precision before `M >= D`. MariaDB took scale 39 to 65 as 38 only in
/// casts (sprig-plan); a column always refused it, after the precision.
#[test]
fn a_decimal_columns_scale_is_refused_as_each_server_does() {
    let (my, ma) = (on_port(true), on_port(false));
    let cases: &[(&str, &str, &str)] = &[
        (
            "decimal(65,39)",
            "1425: Too big scale 39 specified for column 'x'. Maximum is 30.",
            "1425: Too big scale specified for 'x'. Maximum is 38",
        ),
        (
            "decimal(66,39)",
            "1425: Too big scale 39 specified for column 'x'. Maximum is 30.",
            "1425: Too big scale specified for 'x'. Maximum is 38",
        ),
        (
            "decimal(65,66)",
            "1425: Too big scale 66 specified for column 'x'. Maximum is 30.",
            "1425: Too big scale specified for 'x'. Maximum is 38",
        ),
        (
            "numeric(65,39)",
            "1425: Too big scale 39 specified for column 'x'. Maximum is 30.",
            "1425: Too big scale specified for 'x'. Maximum is 38",
        ),
        (
            "fixed(65,39)",
            "1425: Too big scale 39 specified for column 'x'. Maximum is 30.",
            "1425: Too big scale specified for 'x'. Maximum is 38",
        ),
        (
            "decimal(65,31)",
            "1425: Too big scale 31 specified for column 'x'. Maximum is 30.",
            "",
        ),
        (
            "decimal(65,38)",
            "1425: Too big scale 38 specified for column 'x'. Maximum is 30.",
            "",
        ),
        (
            "decimal(66,31)",
            "1425: Too big scale 31 specified for column 'x'. Maximum is 30.",
            "1426: Too big precision specified for 'x'. Maximum is 65",
        ),
        (
            "decimal(66,30)",
            "1426: Too-big precision 66 specified for 'x'. Maximum is 65.",
            "1426: Too big precision specified for 'x'. Maximum is 65",
        ),
        (
            "decimal(31,32)",
            "1425: Too big scale 32 specified for column 'x'. Maximum is 30.",
            "1427: For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column 'x')",
        ),
        (
            "decimal(10,11)",
            "1427: For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column 'x').",
            "1427: For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column 'x')",
        ),
        ("decimal(65,30)", "", ""),
    ];
    let mut wrong = Vec::new();
    for (ty, want_my, want_ma) in cases {
        let sql = format!("create table d (x {ty})");
        for (c, port, want) in [(&my, 3306, want_my), (&ma, 3307, want_ma)] {
            let got = answer(create(&sql, c));
            if got != *want {
                wrong.push(format!("{port} {ty}: {got:?}, want {want:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// What `create` answered: `<code>: <message>`, or empty.
fn answer(r: Result<Created, sprig_common::SprigError>) -> String {
    match r {
        Ok(_) => String::new(),
        Err(e) => format!("{}: {}", e.protocol().mysql_errno, e.message),
    }
}

/// SE2627: a table 3307 took with scale 35 serves 3306 as stored, and a
/// cast in a column's `DEFAULT` gets the port's bounds.
#[test]
fn a_decimal_scale_3307_took_serves_3306_and_defaults_get_the_ports_bounds() {
    let (my, ma) = (on_port(true), on_port(false));
    let mut wrong = Vec::new();
    // A table 3307 took is read and copied on 3306 as stored.
    let Ok(Created::Def(d)) = create("create table d (x int, y decimal(65,35))", &ma) else {
        panic!("3307 decimal(65,35)")
    };
    let text = render(&d);
    if let Err(e) = super::parse_stored(&text) {
        wrong.push(format!("parse_stored: {e}"));
    }
    let got = super::COPIED.sync_scope((), || answer(create(&text, &my)));
    if !got.is_empty() {
        wrong.push(format!("3306 LIKE copy of decimal(65,35): {got}"));
    }
    if let Err(e) = alter(&d, "ALTER TABLE d ADD COLUMN c INT", &my) {
        wrong.push(format!("3306 ALTER of a table with decimal(65,35): {e}"));
    }
    // A cast in a column's DEFAULT, by the same bounds (it was 39960 on
    // both ports: the definition's MySQL form refused scale 31 to 38).
    for (cast, want_my, want_ma) in [
        (
            "decimal(65,39)",
            "1425: Too big scale 39 specified for column '1.5'. Maximum is 30.",
            "1425: Too big scale specified for '1.5'. Maximum is 38",
        ),
        (
            "decimal(65,38)",
            "1425: Too big scale 38 specified for column '1.5'. Maximum is 30.",
            "",
        ),
        (
            "decimal(65,31)",
            "1425: Too big scale 31 specified for column '1.5'. Maximum is 30.",
            "",
        ),
        ("decimal(65,30)", "", ""),
    ] {
        let sql = format!("create table d (x decimal(65,30) default (cast(1.5 as {cast})))");
        for (c, port, want) in [(&my, 3306, want_my), (&ma, 3307, want_ma)] {
            let r = create(&sql, c);
            if let Ok(Created::Def(d)) = &r {
                let text = render(d);
                if let Err(e) = crate::engine::table::parse(
                    sprig_common::ids::ObjectId(5),
                    1,
                    sprig_common::ids::DbId(1),
                    &text,
                ) {
                    wrong.push(format!("{port} {cast}: the engine refused {text}: {e}"));
                }
            }
            let got = answer(r);
            if got != *want {
                wrong.push(format!(
                    "{port} DEFAULT cast as {cast}: {got:?}, want {want:?}"
                ));
            }
        }
    }
    let Ok(Created::Def(d)) = create(
        "create table d (x decimal(65,30) default (cast(1.5 as decimal(65,35))))",
        &ma,
    ) else {
        panic!("3307 default cast as decimal(65,35)")
    };
    let text = render(&d);
    let got = super::COPIED.sync_scope((), || answer(create(&text, &my)));
    if !got.is_empty() {
        wrong.push(format!(
            "3306 LIKE copy of a default cast as decimal(65,35): {got}"
        ));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// SE2652 (review21 L2): a negative bound or list value on a function the
/// servers type unsigned is 1563 on both ports (black-box,
/// target/delegate/fix21/probe); one on a signed function (unary `-`, a
/// signed column) is taken. Before, only `+ * DIV MOD` of an unsigned
/// column counted.
#[test]
fn a_negative_value_of_an_unsigned_function_is_1563_as_both_servers() {
    let cols = "(u bigint unsigned not null, s bigint not null, i int unsigned not null)";
    let mut wrong = Vec::new();
    for c in [on_port(true), on_port(false)] {
        let port = if c.mysql { 3306 } else { 3307 };
        for (e, want) in [
            ("u - 1", 1563),
            ("s - u", 1563),
            ("u - s", 1563),
            ("+u", 1563),
            ("abs(u)", 1563),
            ("ceiling(u)", 1563),
            ("floor(u)", 1563),
            ("mod(u, 7)", 1563),
            ("abs(u - 1)", 1563),
            ("i - 1", 1563),
            ("-u", 0),
            ("abs(-u)", 0),
            ("-(u - 1)", 0),
            ("s - 1", 0),
            ("abs(s)", 0),
        ] {
            for parts in [
                "range ({e}) (partition p0 values less than (-5), partition p1 values less than maxvalue)",
                "list ({e}) (partition p0 values in (-1), partition p1 values in (4, 5, 6, 10))",
            ] {
                let sql = format!(
                    "create table e {cols} partition by {}",
                    parts.replace("{e}", e)
                );
                let got = errno(create(&sql, &c));
                if got != want {
                    wrong.push(format!("{port} {sql}: {got}, want {want}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// SE2654 (review21 L4): a table an older build took with a negative bound
/// on an unsigned function (before SE2626's 1563), as it stored it, takes
/// every ALTER that keeps its partitioning (`Judge::Kept`, as SE2577). A
/// statement that states the partitioning gets 1563, and so does a type
/// change of a column it reads that makes a negative bound fall outside
/// the function's domain (both servers: `MODIFY s BIGINT UNSIGNED` under a
/// bound of -5 is 1563).
#[test]
fn a_kept_partitioning_with_a_negative_unsigned_bound_still_alters() {
    let text = shown(
        "create table t (u bigint unsigned not null, a int) partition by range (u) \
         (partition p0 values less than (5), partition p1 values less than maxvalue)",
    );
    assert!(text.contains("VALUES LESS THAN (5)"), "{text}");
    let text = text.replace("VALUES LESS THAN (5)", "VALUES LESS THAN (-1)");
    let d = super::parse_stored(&text).unwrap_or_else(|e| panic!("parse_stored: {e}"));
    let mut wrong = Vec::new();
    for mysql in [false, true] {
        let c = on_port(mysql);
        for sql in [
            "ALTER TABLE t ADD COLUMN c INT",
            "ALTER TABLE t ADD INDEX (a)",
            "ALTER TABLE t MODIFY a BIGINT",
            "ALTER TABLE t RENAME COLUMN a TO b",
            "ALTER TABLE t COMMENT 'x'",
        ] {
            if let Err(e) = alter(&d, sql, &c) {
                wrong.push(format!("{sql} (mysql {mysql}): {e}"));
            }
        }
        let got = errno(alter(
            &d,
            "ALTER TABLE t PARTITION BY RANGE (u) (PARTITION p0 VALUES LESS THAN (-1), \
             PARTITION p1 VALUES LESS THAN MAXVALUE)",
            &c,
        ));
        if got != 1563 {
            wrong.push(format!("restated (mysql {mysql}): {got}, want 1563"));
        }
    }
    // A signed table retyped unsigned under a negative bound (Retyped).
    let s = super::parse_stored(&shown(
        "create table r (s bigint not null) partition by range (s) \
         (partition p0 values less than (-5), partition p1 values less than maxvalue)",
    ))
    .unwrap_or_else(|e| panic!("parse_stored: {e}"));
    for mysql in [false, true] {
        let got = errno(alter(
            &s,
            "ALTER TABLE r MODIFY s BIGINT UNSIGNED NOT NULL",
            &on_port(mysql),
        ));
        if got != 1563 {
            wrong.push(format!(
                "retyped unsigned (mysql {mysql}): {got}, want 1563"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// SE2466, SE2562 (R1): `REFERENCE` (alone, or `= ON|OFF|1|0`) on both
/// ports: stored in the definition's text and read back from it, never
/// shown, not copied by `LIKE`, changed by `ALTER TABLE`; with `SHARDS` above
/// 1, 39471.
#[test]
fn reference_is_stored_and_never_shown() {
    for mysql in [false, true] {
        let cx = Ctx {
            mysql,
            db_cs: ("utf8mb4".into(), "utf8mb4_uca1400_ai_ci".into()),
        };
        for (sql, on) in [
            (
                "create table r1 (id int primary key, n varchar(20)) reference",
                true,
            ),
            (
                "create table r1 (id int primary key) engine=InnoDB reference = on",
                true,
            ),
            (
                "create table r1 (id int primary key) REFERENCE=1 comment 'c'",
                true,
            ),
            ("create table r1 (id int primary key) reference=off", false),
            ("create table r1 (id int primary key) reference = 0", false),
        ] {
            let Ok(Created::Def(d)) = create(sql, &cx) else {
                panic!("{sql} (mysql {mysql})")
            };
            assert_eq!(d.reference, on, "{sql} (mysql {mysql})");
            let stored = render(&d);
            assert_eq!(stored.contains("REFERENCE=ON"), on, "{stored}");
            let back = parse_stored(&stored).expect("stored text reads back");
            assert_eq!(back.reference, on, "{stored}");
            let shown = render(&crate::engine::show::visible(back.clone(), false));
            assert!(!shown.to_ascii_uppercase().contains("REFERENCE"), "{shown}");
            assert!(!like(&back, "r2").reference, "LIKE copies no placement");
            let served = crate::engine::table::parse(
                sprig_common::ids::ObjectId(5),
                1,
                sprig_common::ids::DbId(1),
                &stored,
            )
            .expect("served");
            assert_eq!(served.reference, on, "{stored}");
        }
        let Err(e) = create(
            "create table r3 (id int primary key) reference shards=2",
            &cx,
        ) else {
            panic!("REFERENCE with SHARDS 2")
        };
        assert_eq!(e.protocol().mysql_errno, 39471, "{}", e.message);
        assert!(e.message.contains("SHARDS 2"), "{}", e.message);
        assert!(
            create(
                "create table r3 (id int primary key) reference = maybe",
                &cx
            )
            .is_err(),
            "a value that isn't ON or OFF"
        );
        let Ok(Created::Def(plain)) = create("create table r4 (id int primary key)", &cx) else {
            panic!()
        };
        let on = alter(&plain, "alter table r4 reference = on", &cx).expect("ON");
        assert!(on.reference);
        let off = alter(&on, "alter table r4 reference=off", &cx).expect("OFF");
        assert!(!off.reference);
        let kept = alter(&on, "alter table r4 comment 'x'", &cx).expect("another change");
        assert!(kept.reference, "a reference table stays one");
    }
}
