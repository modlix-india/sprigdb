//! `SHOW` statements about the server, answered in the gateway on a tenant
//! without MariaDB (SE641): drivers and tools run them at connect (JDBC,
//! `SQLAlchemy`, `DBeaver`, mysqldump).
//!
//! | Statement | Rows |
//! |---|---|
//! | `SHOW {CHARACTER SET \| CHARSET} [LIKE \| WHERE]` | the character sets the engine compares (`information_schema.CHARACTER_SETS`) |
//! | `SHOW COLLATION [LIKE \| WHERE]` | its collations; on 3306 MySQL 8.4's names with `Pad_attribute` |
//! | `SHOW [STORAGE] ENGINES` | the one engine, `InnoDB DEFAULT` |
//! | `SHOW PLUGINS` | none: the engine loads no plugins |
//! | `SHOW [GLOBAL \| SESSION] VARIABLES [LIKE \| WHERE]` | the variables the gateway answers `@@x` for, with the session's values |
//! | `SHOW [GLOBAL \| SESSION] STATUS [LIKE \| WHERE]` | the session's counters, `Uptime`, `Questions`, and the server-wide rows drivers read: `Threads_connected`, `Threads_running`, `Connections`, `Max_used_connections` (the tenant's sessions on this gateway), `Ssl_cipher`, ... (SE1172) |
//!
//! The columns are each server's (captured from MariaDB 11.8 and MySQL 8.4
//! on 28 November 2026); `ENGINES` and `PLUGINS` take no filter on either
//! (1064). `LIKE` compares ignoring case, as both servers do.

use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_sql::lex::{self, LexOptions, TokenKind};
use sprig_sql::names::show::like_match;

use crate::engine::infoschema::{self, SessionFacts};
use crate::engine::show::{Answer, coldef};

/// Which `SHOW`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum What {
    Charsets,
    Collations,
    Engines,
    Plugins,
    /// `global`: `SHOW GLOBAL VARIABLES`.
    Variables {
        global: bool,
    },
    Status,
}

/// What filters the rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Filter {
    None,
    /// `LIKE 'pattern'` on the first column.
    Like(String),
    /// `WHERE ...` (the text from `WHERE`), over the result's columns.
    Where(String),
}

/// A `SHOW` this module answers: which, and its filter; `Err` with the
/// text after `ENGINES` / `PLUGINS`, which take none (1064). `None` for
/// any other statement.
pub(super) fn parse(sql: &[u8]) -> Option<std::result::Result<(What, Filter), String>> {
    let opts = LexOptions::mariadb();
    let toks: Vec<_> = lex::lex(sql, &opts)
        .ok()?
        .into_iter()
        .filter(|t| !t.kind.is_trivia())
        .collect();
    let n = toks.len()
        - usize::from(
            toks.last()
                .is_some_and(|t| t.kind == TokenKind::Punct && t.bytes(sql) == &b";"[..]),
        );
    let word = |i: usize, w: &str| {
        i < n
            && toks[i].kind != TokenKind::String
            && toks[i].bytes(sql).eq_ignore_ascii_case(w.as_bytes())
    };
    if !word(0, "SHOW") {
        return None;
    }
    let mut j = 1;
    let mut global = false;
    let mut scoped = false;
    if word(j, "GLOBAL") || word(j, "SESSION") || word(j, "LOCAL") {
        global = word(j, "GLOBAL");
        scoped = true;
        j += 1;
    }
    let what = if word(j, "VARIABLES") {
        j += 1;
        What::Variables { global }
    } else if word(j, "STATUS") {
        j += 1;
        What::Status
    } else if scoped {
        return None;
    } else if word(j, "CHARACTER") && word(j + 1, "SET") {
        j += 2;
        What::Charsets
    } else if word(j, "CHARSET") {
        j += 1;
        What::Charsets
    } else if word(j, "COLLATION") {
        j += 1;
        What::Collations
    } else if word(j, "ENGINES") || (word(j, "STORAGE") && word(j + 1, "ENGINES")) {
        j += if word(j, "STORAGE") { 2 } else { 1 };
        What::Engines
    } else if word(j, "PLUGINS") {
        j += 1;
        What::Plugins
    } else {
        return None;
    };
    if j == n {
        return Some(Ok((what, Filter::None)));
    }
    let rest = || {
        let from = toks[j].start as usize;
        let to = toks[n - 1].end as usize;
        String::from_utf8_lossy(&sql[from..to]).into_owned()
    };
    if matches!(what, What::Engines | What::Plugins) {
        return Some(Err(rest()));
    }
    if word(j, "LIKE") && j + 2 == n && matches!(toks[j + 1].kind, TokenKind::String) {
        let v = lex::string_value(toks[j + 1].bytes(sql), opts.no_backslash_escapes)?;
        return Some(Ok((
            what,
            Filter::Like(String::from_utf8_lossy(&v).into_owned()),
        )));
    }
    if word(j, "WHERE") {
        return Some(Ok((what, Filter::Where(rest()))));
    }
    None
}

/// The 1064 both servers answer for a filter on `SHOW ENGINES` or `SHOW
/// PLUGINS`.
pub(super) fn no_filter(rest: &str, mysql: bool) -> SprigError {
    let shown: String = rest.chars().take(80).collect();
    SprigError::standard(
        1064,
        *b"42000",
        format!(
            "You have an error in your SQL syntax; check the manual that corresponds to your {} \
             server version for the right syntax to use near '{shown}' at line 1",
            if mysql { "MySQL" } else { "MariaDB" }
        ),
    )
}

/// A text column of the answer (`information_schema`'s table `table`).
fn text_col(table: &str, name: &str, org: &str, len: u32, not_null: bool) -> Bytes {
    coldef(
        "information_schema",
        table,
        name,
        org,
        224,
        len,
        0xfd,
        if not_null { 0x1001 } else { 0x1000 },
        0,
    )
}

/// A number column of the answer.
fn num_col(table: &str, name: &str, org: &str, len: u32, ty: u8, flags: u16) -> Bytes {
    coldef(
        "information_schema",
        table,
        name,
        org,
        63,
        len,
        ty,
        flags,
        0,
    )
}

/// The answer to `what` on the port (`mysql`: 3306) for the session
/// `facts`, before its filter.
#[allow(clippy::too_many_lines)] // one arm per statement
fn unfiltered(
    what: What,
    mysql: bool,
    facts: &SessionFacts,
) -> (Vec<Bytes>, Vec<Vec<Option<String>>>) {
    let opt = |s: &str| Some(s.to_owned());
    match what {
        What::Charsets => {
            let t = "CHARACTER_SETS";
            let defs = vec![
                text_col(t, "Charset", "CHARACTER_SET_NAME", 128, true),
                text_col(t, "Description", "DESCRIPTION", 240, true),
                text_col(t, "Default collation", "DEFAULT_COLLATE_NAME", 256, true),
                num_col(t, "Maxlen", "MAXLEN", 3, 0x08, 0x1001),
            ];
            let rows = infoschema::charset_rows(mysql)
                .into_iter()
                .map(|(n, d, desc, max)| vec![opt(n), opt(desc), opt(&d), Some(max.to_string())])
                .collect();
            (defs, rows)
        }
        What::Collations => {
            let t = "COLLATIONS";
            let mut defs = vec![
                text_col(t, "Collation", "COLLATION_NAME", 256, true),
                text_col(t, "Charset", "CHARACTER_SET_NAME", 128, false),
                num_col(t, "Id", "ID", 11, 0x08, 0x1000),
                text_col(t, "Default", "IS_DEFAULT", 12, false),
                text_col(t, "Compiled", "IS_COMPILED", 12, true),
                num_col(t, "Sortlen", "SORTLEN", 3, 0x08, 0x1001),
            ];
            if mysql {
                defs.push(text_col(t, "Pad_attribute", "PAD_ATTRIBUTE", 36, true));
            }
            let rows = infoschema::collation_rows(mysql)
                .into_iter()
                .map(|c| {
                    let mut r = vec![
                        opt(c.name),
                        c.charset.map(str::to_owned),
                        c.id.map(|i| i.to_string()),
                        c.default,
                        opt(c.compiled),
                        Some(c.sortlen.to_string()),
                    ];
                    if mysql {
                        r.push(opt(c.pad));
                    }
                    r
                })
                .collect();
            (defs, rows)
        }
        What::Engines => {
            let t = "ENGINES";
            let defs = vec![
                text_col(t, "Engine", "ENGINE", 256, true),
                text_col(t, "Support", "SUPPORT", 32, true),
                text_col(t, "Comment", "COMMENT", 640, true),
                text_col(t, "Transactions", "TRANSACTIONS", 12, false),
                text_col(t, "XA", "XA", 12, false),
                text_col(t, "Savepoints", "SAVEPOINTS", 12, false),
            ];
            let (e, support, comment, txn, xa, sp) = infoschema::engine_row(mysql);
            (
                defs,
                vec![vec![
                    opt(e),
                    opt(support),
                    opt(comment),
                    opt(txn),
                    opt(xa),
                    opt(sp),
                ]],
            )
        }
        What::Plugins => {
            let t = "PLUGINS";
            let defs = vec![
                text_col(t, "Name", "PLUGIN_NAME", 256, true),
                text_col(t, "Status", "PLUGIN_STATUS", 64, true),
                text_col(t, "Type", "PLUGIN_TYPE", 320, true),
                text_col(t, "Library", "PLUGIN_LIBRARY", 256, false),
                text_col(t, "License", "PLUGIN_LICENSE", 320, true),
            ];
            (defs, Vec::new())
        }
        What::Variables { global } => {
            let t = if global {
                "GLOBAL_VARIABLES"
            } else {
                "SESSION_VARIABLES"
            };
            let defs = vec![
                text_col(t, "Variable_name", "VARIABLE_NAME", 256, true),
                text_col(t, "Value", "VARIABLE_VALUE", 16_384, true),
            ];
            let rows = facts
                .vars
                .iter()
                .map(|(n, s, g)| vec![Some(n.clone()), Some(if global { g } else { s }.clone())])
                .collect();
            (defs, rows)
        }
        What::Status => {
            let t = "SESSION_STATUS";
            let defs = vec![
                text_col(t, "Variable_name", "VARIABLE_NAME", 256, true),
                text_col(t, "Value", "VARIABLE_VALUE", 16_384, true),
            ];
            let mut rows: Vec<Vec<Option<String>>> = facts
                .status
                .iter()
                .map(|(n, v)| vec![Some(n.clone()), Some(v.clone())])
                .collect();
            rows.sort_by(|a, b| {
                let k =
                    |r: &Vec<Option<String>>| r[0].clone().unwrap_or_default().to_ascii_lowercase();
                k(a).cmp(&k(b))
            });
            (defs, rows)
        }
    }
}

/// The answer to `what` filtered by `filter`. `None` when a `WHERE`
/// condition doesn't run (the caller answers as before).
pub(super) fn answer(
    what: What,
    filter: &Filter,
    mysql: bool,
    facts: &SessionFacts,
) -> Option<Answer> {
    let (defs, mut rows) = unfiltered(what, mysql, facts);
    if let Filter::Like(p) = filter {
        rows.retain(|r| r[0].as_deref().is_some_and(|v| like_match(p, v, true)));
    }
    let encoded = rows
        .iter()
        .map(|r| {
            sprig_proto_mysql::resultset::encode_text_row(
                r.iter().map(|v| v.as_deref().map(str::as_bytes)),
            )
        })
        .collect();
    let a = Answer {
        defs,
        rows: encoded,
        no_index: false,
        conds: Vec::new(),
    };
    match filter {
        Filter::Where(cond) => infoschema::filter_answer(a, cond),
        _ => Some(a),
    }
}

/// [`answer`] as a statement's result: the 1064 of a filter on `ENGINES`
/// or `PLUGINS`, or an error for a `WHERE` that doesn't run.
pub(super) fn respond(sql: &[u8], mysql: bool, facts: &SessionFacts) -> Option<Result<Answer>> {
    match parse(sql)? {
        Err(rest) => Some(Err(no_filter(&rest, mysql))),
        Ok((what, filter)) => Some(answer(what, &filter, mysql, facts).ok_or_else(|| {
            SprigError::standard(
                1054,
                *b"42S22",
                "Unknown column in 'where clause'".to_owned(),
            )
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts() -> SessionFacts {
        SessionFacts {
            vars: vec![
                ("autocommit".into(), "OFF".into(), "ON".into()),
                (
                    "character_set_client".into(),
                    "utf8mb4".into(),
                    "utf8mb4".into(),
                ),
                (
                    "version".into(),
                    "11.8.9-MariaDB".into(),
                    "11.8.9-MariaDB".into(),
                ),
            ],
            status: vec![
                ("Uptime".into(), "7".into()),
                ("Com_select".into(), "3".into()),
            ],
            ..SessionFacts::default()
        }
    }

    fn names(a: &Answer) -> Vec<String> {
        a.defs
            .iter()
            .map(|d| {
                // catalog, schema, table, org_table, then the name.
                let mut p = 0;
                let mut field = |d: &[u8]| {
                    let l = d[p] as usize;
                    let s = String::from_utf8_lossy(&d[p + 1..p + 1 + l]).into_owned();
                    p += 1 + l;
                    s
                };
                for _ in 0..4 {
                    field(d);
                }
                field(d)
            })
            .collect()
    }

    fn firsts(a: &Answer, n: usize) -> Vec<String> {
        a.rows
            .iter()
            .map(|r| {
                let v = sprig_proto_mysql::resultset::decode_text_row(r, n).unwrap();
                String::from_utf8_lossy(v[0].unwrap_or_default()).into_owned()
            })
            .collect()
    }

    #[test]
    fn the_forms_read() {
        let p = |s: &str| parse(s.as_bytes());
        assert_eq!(
            p("SHOW CHARACTER SET"),
            Some(Ok((What::Charsets, Filter::None)))
        );
        assert_eq!(
            p("show charset like 'utf8%';"),
            Some(Ok((What::Charsets, Filter::Like("utf8%".into()))))
        );
        assert_eq!(
            p("SHOW COLLATION WHERE Collation = 'x'"),
            Some(Ok((
                What::Collations,
                Filter::Where("WHERE Collation = 'x'".into())
            )))
        );
        assert_eq!(
            p("SHOW STORAGE ENGINES"),
            Some(Ok((What::Engines, Filter::None)))
        );
        assert_eq!(p("SHOW ENGINES LIKE 'x'"), Some(Err("LIKE 'x'".into())));
        assert_eq!(p("SHOW PLUGINS"), Some(Ok((What::Plugins, Filter::None))));
        assert_eq!(
            p("SHOW GLOBAL VARIABLES LIKE 'v%'"),
            Some(Ok((
                What::Variables { global: true },
                Filter::Like("v%".into())
            )))
        );
        assert_eq!(
            p("SHOW SESSION STATUS"),
            Some(Ok((What::Status, Filter::None)))
        );
        assert_eq!(
            p("SHOW LOCAL VARIABLES"),
            Some(Ok((What::Variables { global: false }, Filter::None)))
        );
        for other in [
            "SHOW TABLES",
            "SHOW GLOBAL TABLES",
            "SELECT 1",
            "SHOW GRANTS",
            "SHOW TABLE STATUS",
        ] {
            assert_eq!(p(other), None, "{other}");
        }
    }

    #[test]
    fn each_server_s_columns_and_filters() {
        let f = facts();
        for mysql in [false, true] {
            let a = answer(What::Charsets, &Filter::Like("UTF8MB4".into()), mysql, &f).unwrap();
            assert_eq!(
                names(&a),
                ["Charset", "Description", "Default collation", "Maxlen"]
            );
            assert_eq!(firsts(&a, 4), ["utf8mb4"]);
            let a = answer(
                What::Collations,
                &Filter::Like("utf8mb4_bin".into()),
                mysql,
                &f,
            )
            .unwrap();
            let want: &[&str] = if mysql {
                &[
                    "Collation",
                    "Charset",
                    "Id",
                    "Default",
                    "Compiled",
                    "Sortlen",
                    "Pad_attribute",
                ]
            } else {
                &[
                    "Collation",
                    "Charset",
                    "Id",
                    "Default",
                    "Compiled",
                    "Sortlen",
                ]
            };
            assert_eq!(names(&a), want);
            assert_eq!(firsts(&a, want.len()), ["utf8mb4_bin"]);
            let a = answer(What::Engines, &Filter::None, mysql, &f).unwrap();
            assert_eq!(firsts(&a, 6), ["InnoDB"]);
            let a = answer(What::Plugins, &Filter::None, mysql, &f).unwrap();
            assert_eq!(names(&a), ["Name", "Status", "Type", "Library", "License"]);
            assert!(a.rows.is_empty());
            let a = answer(
                What::Variables { global: false },
                &Filter::Like("auto%".into()),
                mysql,
                &f,
            )
            .unwrap();
            assert_eq!(names(&a), ["Variable_name", "Value"]);
            let v = sprig_proto_mysql::resultset::decode_text_row(&a.rows[0], 2).unwrap();
            assert_eq!(v[1], Some(&b"OFF"[..]));
            let a = answer(
                What::Variables { global: true },
                &Filter::Like("autocommit".into()),
                mysql,
                &f,
            )
            .unwrap();
            let v = sprig_proto_mysql::resultset::decode_text_row(&a.rows[0], 2).unwrap();
            assert_eq!(v[1], Some(&b"ON"[..]));
            let a = answer(
                What::Status,
                &Filter::Where("WHERE Variable_name = 'Uptime'".into()),
                mysql,
                &f,
            )
            .unwrap();
            assert_eq!(firsts(&a, 2), ["Uptime"]);
            let a = answer(What::Status, &Filter::None, mysql, &f).unwrap();
            assert_eq!(firsts(&a, 2), ["Com_select", "Uptime"]);
        }
        // 3306 names MySQL's utf8mb4 default.
        let a = answer(What::Charsets, &Filter::Like("utf8mb4".into()), true, &f).unwrap();
        let v = sprig_proto_mysql::resultset::decode_text_row(&a.rows[0], 4).unwrap();
        assert_eq!(v[1], Some(&b"UTF-8 Unicode"[..]));
        assert_eq!(v[2], Some(&b"utf8mb4_0900_ai_ci"[..]));
        assert_eq!(v[3], Some(&b"4"[..]));
        let Some(Err(e)) = respond(b"SHOW PLUGINS LIKE 'x'", false, &f) else {
            panic!("SHOW PLUGINS LIKE answered");
        };
        assert!(
            matches!(
                e.kind,
                sprig_common::ErrorKind::Standard { errno: 1064, .. }
            ),
            "{e:?}"
        );
    }
}
