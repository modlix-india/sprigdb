//! The gateway's [`DdlExecutor`]s (phase 2 of the catalog's DDL write
//! path, `sprig_catalog::ddl`).
//!
//! - [`EngineOnlyDdl`]: a tenant session's DDL, under the engine's hook
//!   (`engine::ddlexec`), which takes every change of an engine
//!   database's objects; databases' character sets are resolved here
//!   ([`database_charset`]). Nothing runs on MariaDB (SE445).
//! - [`named_definers`], [`replace_definers`]: `DEFINER =` clauses.

use std::collections::HashMap;

use sprig_catalog::ddl::{DdlExecutor, Effect, PhysicalDdl, PhysicalObject, SchemaInfo};
use sprig_catalog::store::ObjectKind;
use sprig_common::ids::TenantId;
use sprig_common::names::SchemaName;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_sql::lex::{LexOptions, TokenKind};

/// The accounts a `CREATE` or `ALTER` statement names in `DEFINER =`
/// clauses, other than `CURRENT_USER` and `CURRENT_ROLE`, as `(user,
/// host)` without quotes (host `%` when not given).
pub(crate) fn named_definers(sql: &[u8], lex: LexOptions) -> Vec<(String, String)> {
    let has = |n: &[u8]| sql.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n));
    if !has(b"definer") {
        return Vec::new();
    }
    let Ok(tokens) = sprig_sql::lex::lex(sql, &lex) else {
        return Vec::new();
    };
    let toks: Vec<_> = tokens.iter().filter(|tk| !tk.kind.is_trivia()).collect();
    let starts = toks.first().is_some_and(|first| {
        first.kind == TokenKind::Word
            && (first.bytes(sql).eq_ignore_ascii_case(b"CREATE")
                || first.bytes(sql).eq_ignore_ascii_case(b"ALTER"))
    });
    if !starts {
        return Vec::new();
    }
    let unquote = |bytes: &[u8]| -> String {
        let raw = String::from_utf8_lossy(bytes);
        let text = raw.trim_start_matches('@');
        let quote = text
            .chars()
            .next()
            .filter(|ch| matches!(ch, '`' | '\'' | '"'));
        match quote {
            Some(ch) if text.len() >= 2 && text.ends_with(ch) => {
                let one = ch.to_string();
                text[1..text.len() - 1].replace(&format!("{one}{one}"), &one)
            }
            _ => text.to_owned(),
        }
    };
    let mut out = Vec::new();
    let mut i = 0;
    while i + 2 < toks.len() {
        let is_definer = toks[i].kind == TokenKind::Word
            && toks[i].bytes(sql).eq_ignore_ascii_case(b"DEFINER")
            && toks[i + 1].bytes(sql) == b"=";
        if !is_definer {
            i += 1;
            continue;
        }
        let user = toks[i + 2];
        if user.kind == TokenKind::Word
            && (user.bytes(sql).eq_ignore_ascii_case(b"CURRENT_USER")
                || user.bytes(sql).eq_ignore_ascii_case(b"CURRENT_ROLE"))
        {
            i += 3;
            continue;
        }
        if !matches!(
            user.kind,
            TokenKind::Word | TokenKind::QuotedIdent | TokenKind::String
        ) {
            i += 1;
            continue;
        }
        let host = match toks.get(i + 3) {
            Some(host) if host.kind == TokenKind::UserVar => unquote(host.bytes(sql)),
            Some(at) if at.bytes(sql) == b"@" => toks
                .get(i + 4)
                .map_or_else(|| "%".to_owned(), |host| unquote(host.bytes(sql))),
            _ => "%".to_owned(),
        };
        out.push((unquote(user.bytes(sql)), host));
        i += 3;
    }
    out
}

/// Every `DEFINER = <account>` clause in `sql` (also inside executable
/// comments) replaced by `with`, and how many there were. `CURRENT_USER`,
/// `CURRENT_USER()`, `CURRENT_ROLE`, a role and `'u'@'h'` in any quoting
/// are accounts.
pub(crate) fn replace_definers(sql: &[u8], lex: LexOptions, with: &[u8]) -> (Vec<u8>, usize) {
    let Ok(tokens) = sprig_sql::lex::lex(sql, &lex) else {
        return (sql.to_vec(), 0);
    };
    let t: Vec<_> = tokens.iter().filter(|t| !t.kind.is_trivia()).collect();
    let mut out = Vec::with_capacity(sql.len());
    let mut copied = 0;
    let mut n = 0;
    let mut i = 0;
    while i < t.len() {
        let is_definer = t[i].kind == TokenKind::Word
            && t[i].bytes(sql).eq_ignore_ascii_case(b"DEFINER")
            && t.get(i + 1).is_some_and(|e| e.bytes(sql) == b"=");
        if !is_definer {
            i += 1;
            continue;
        }
        let Some(user) = t.get(i + 2) else { break };
        let mut last = i + 2;
        let current = user.kind == TokenKind::Word
            && (user.bytes(sql).eq_ignore_ascii_case(b"CURRENT_USER")
                || user.bytes(sql).eq_ignore_ascii_case(b"CURRENT_ROLE"));
        if current {
            if t.get(last + 1).is_some_and(|p| p.bytes(sql) == b"(")
                && t.get(last + 2).is_some_and(|p| p.bytes(sql) == b")")
            {
                last += 2;
            }
        } else if matches!(
            user.kind,
            TokenKind::Word | TokenKind::QuotedIdent | TokenKind::String
        ) {
            match t.get(last + 1) {
                // `'u'@'h'`, `` `u`@`h` ``: the host lexes as a user variable.
                Some(h) if h.kind == TokenKind::UserVar => last += 1,
                Some(at) if at.bytes(sql) == b"@" && t.get(last + 2).is_some() => last += 2,
                _ => {}
            }
        } else {
            i += 1;
            continue;
        }
        out.extend_from_slice(&sql[copied..t[i].start as usize]);
        out.extend_from_slice(with);
        copied = t[last].end as usize;
        n += 1;
        i = last + 1;
    }
    out.extend_from_slice(&sql[copied..]);
    (out, n)
}

/// The physical side of a tenant's DDL statement (phase 2 of the catalog's
/// DDL write path), under the engine's hook (`engine::ddlexec`), which
/// takes every change of an engine database's objects. Every database is
/// the engine's and no tenant has a MariaDB cluster (SE445): a `CREATE` or
/// `ALTER DATABASE` keeps the character set and collation it resolves
/// here, for the catalog to read back ([`DdlExecutor::schema`]), and the
/// MariaDB transactions' decision table is never made. No MariaDB schema
/// exists and no statement runs on a server, so the requests the repair of
/// an abandoned DDL job makes (SE1825) are answered as the controller's
/// engine-only executor answers them: `DROP DATABASE` of a schema does
/// nothing, a database this statement didn't create or alter has no
/// schema, and nothing is busy. Anything else would need a MariaDB server:
/// it answers what the `engine-only` placeholder pool's failed connection
/// answered (39030, "cluster unreachable").
#[derive(Debug, Default)]
pub struct EngineOnlyDdl {
    databases: std::sync::Mutex<HashMap<SchemaName, SchemaInfo>>,
}

impl EngineOnlyDdl {
    /// For one statement.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

/// What a MariaDB step of an engine-only tenant's DDL answers.
fn no_cluster() -> SprigError {
    SprigError::new(SprigCode::BackendUnavailable, "cluster unreachable")
}

#[async_trait::async_trait]
impl DdlExecutor for EngineOnlyDdl {
    async fn execute(&self, stmt: &PhysicalDdl) -> Result<()> {
        if matches!(stmt.effect, Effect::CreateSchema | Effect::AlterSchema) {
            let info = database_charset(&stmt.sql)?;
            self.databases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(stmt.schema, info);
            return Ok(());
        }
        // The repair of an abandoned `DROP DATABASE` (rolled forward) or
        // `CREATE DATABASE` (rolled back) drops the database's schemas: an
        // engine-only tenant has none (its plans make no such statement).
        if matches!(stmt.effect, Effect::DropSchema) {
            return Ok(());
        }
        Err(no_cluster())
    }

    async fn schema(&self, schema: &SchemaName) -> Result<Option<SchemaInfo>> {
        // A database this statement didn't create or alter has no schema
        // here (the repair of an abandoned `CREATE DATABASE` asks).
        Ok(self
            .databases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(schema)
            .cloned())
    }

    async fn show_create(
        &self,
        _schema: &SchemaName,
        _kind: ObjectKind,
        _name: &str,
    ) -> Result<Option<String>> {
        Err(no_cluster())
    }

    async fn objects(&self, _schema: &SchemaName) -> Result<Vec<PhysicalObject>> {
        Err(no_cluster())
    }

    async fn tenant_schemas(&self, _tenant: TenantId) -> Result<Vec<SchemaName>> {
        Err(no_cluster())
    }

    async fn busy(&self, _schema: &SchemaName) -> Result<bool> {
        // No server runs an engine-only tenant's statements (the engine's
        // hook answers for engine databases, `engine::ddlexec`): a database
        // being created, which the engine doesn't know yet, is idle.
        Ok(false)
    }
}

/// The character set and collation a `CREATE` or `ALTER DATABASE`
/// (`sql`, as the catalog writes it: `... CHARACTER SET cs COLLATE c`)
/// gives the database, resolved as MariaDB 11.8 does: a character set's
/// default collation, a collation's character set, the server's
/// `utf8mb4` default when neither is named. 1115 for a character set and
/// 1273 for a collation the engine doesn't have, 1253 when they don't go
/// together.
pub(crate) fn database_charset(sql: &str) -> Result<SchemaInfo> {
    use crate::engine::define::{charset_name, collation, default_collation};
    let word_after = |key: &str| {
        let at = sql.find(key)? + key.len();
        sql[at..].split_whitespace().next().map(str::to_owned)
    };
    let charset = word_after(" CHARACTER SET ");
    let collate = word_after(" COLLATE ");
    let cs = match &charset {
        Some(c) => Some(charset_name(c).ok_or_else(|| {
            SprigError::standard(1115, *b"42000", format!("Unknown character set: '{c}'"))
        })?),
        None => None,
    };
    let coll = match &collate {
        Some(c) => Some(collation(c).ok_or_else(|| {
            SprigError::standard(1273, *b"HY000", format!("Unknown collation: '{c}'"))
        })?),
        None => None,
    };
    let (charset, collation) = match (cs, coll) {
        (Some(cs), Some((name, of))) => {
            if of != cs {
                return Err(SprigError::standard(
                    1253,
                    *b"42000",
                    format!("COLLATION '{name}' is not valid for CHARACTER SET '{cs}'"),
                ));
            }
            (cs.to_owned(), name)
        }
        (Some(cs), None) => (cs.to_owned(), default_collation(cs).to_owned()),
        (None, Some((name, of))) => (of.to_owned(), name),
        (None, None) => (
            "utf8mb4".to_owned(),
            default_collation("utf8mb4").to_owned(),
        ),
    };
    Ok(SchemaInfo { charset, collation })
}

#[cfg(test)]
mod tests {
    /// A database's character set and collation resolve as MariaDB's do.
    #[test]
    fn database_charsets_resolve_as_mariadb() {
        let r = |sql: &str| super::database_charset(sql).map(|i| (i.charset, i.collation));
        let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        assert_eq!(
            r("CREATE DATABASE IF NOT EXISTS `t1_d1_g1_s1`").unwrap(),
            pair("utf8mb4", "utf8mb4_uca1400_ai_ci")
        );
        assert_eq!(
            r("CREATE DATABASE IF NOT EXISTS `t1_d1_g1_s1` CHARACTER SET latin1").unwrap(),
            pair("latin1", "latin1_swedish_ci")
        );
        assert_eq!(
            r("ALTER DATABASE `t1_d1_g1_s1` COLLATE utf8mb4_bin").unwrap(),
            pair("utf8mb4", "utf8mb4_bin")
        );
        assert_eq!(
            r("ALTER DATABASE `t1_d1_g1_s1` CHARACTER SET utf8 COLLATE utf8mb3_bin").unwrap(),
            pair("utf8mb3", "utf8mb3_bin")
        );
        let code = |sql: &str| {
            super::database_charset(sql)
                .unwrap_err()
                .protocol()
                .mysql_errno
        };
        assert_eq!(
            code("CREATE DATABASE `t1_d1_g1_s1` CHARACTER SET nope"),
            1115
        );
        assert_eq!(code("CREATE DATABASE `t1_d1_g1_s1` COLLATE nope_ci"), 1273);
        assert_eq!(
            code("CREATE DATABASE `t1_d1_g1_s1` CHARACTER SET latin1 COLLATE utf8mb4_bin"),
            1253
        );
    }

    /// A tenant row in a global directory, as the controller writes it.
    async fn seed(store: &dyn sprig_meta::MetaStore, tenant: sprig_common::ids::TenantId) {
        use sprig_meta::{Op, Tier, Txn};
        let key = Tier::Global.key(&format!("tenants/{tenant}")).unwrap();
        let body = serde_json::json!({"v": 1, "tenant_id": tenant.0, "name": "acme",
            "state": "active", "home_dc": "mum1", "catalog_version": 0, "auth_version": 0});
        let r = store
            .txn(Txn {
                then: vec![Op::Put {
                    key,
                    value: serde_json::to_vec(&body).unwrap(),
                    lease: None,
                }],
                ..Txn::default()
            })
            .await
            .unwrap();
        assert!(r.succeeded);
    }

    /// SE1825 (finding SE1828): a `CREATE` or `DROP DATABASE` job abandoned
    /// after its first phase (a leader paused or a client gone mid-statement)
    /// is resolved by the next DDL of an engine-only tenant at once. Before,
    /// the repair asked the executor for the database's schema or dropped
    /// it, both 39030, and every later DDL of the database waited until the
    /// controller's reconciler, 15 minutes or more.
    #[tokio::test]
    async fn an_engine_only_tenants_abandoned_database_jobs_resolve_at_once() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        use sprig_catalog::cache::mem::MemSource;
        use sprig_catalog::ddl::{
            DdlEngine, DdlFailpoint, DdlOpts, DdlRequest, DdlStatement, DdlStep,
        };
        use sprig_catalog::version::{DirectoryAllocator, Versioner};
        use sprig_common::ids::{TenantId, UserId};
        use sprig_common::time::SystemClock;
        use sprig_meta::{MemStore, Tier};

        use super::EngineOnlyDdl;

        const T: TenantId = TenantId(42);
        let g = Arc::new(MemStore::new(Tier::Global));
        seed(&*g, T).await;
        let mem = MemSource::new();
        mem.bootstrap(T);
        let v = Versioner::new(mem, Arc::new(DirectoryAllocator::new(g)));
        // The statement's process "dies" once phase 1 has committed.
        let crash = Arc::new(AtomicBool::new(false));
        let armed = Arc::clone(&crash);
        let f: DdlFailpoint = Arc::new(move |_, s| {
            if s == DdlStep::Prepared && armed.swap(false, Ordering::SeqCst) {
                Err(sprig_common::SprigError::internal(
                    "injected: the leader paused",
                ))
            } else {
                Ok(())
            }
        });
        let engine = DdlEngine::new(v, Arc::new(SystemClock))
            .with_opts(DdlOpts {
                ddl_wait: Duration::from_secs(3),
                poll: Duration::from_millis(10),
                ..DdlOpts::default()
            })
            .with_failpoint(f);
        let run = |statement: DdlStatement, sql: &'static str| {
            let engine = &engine;
            async move {
                let req = DdlRequest {
                    tenant: T,
                    statement,
                    sql,
                    logical_sql: sql,
                    current_db: None,
                    user: Some(UserId(7)),
                    lower_case_table_names: false,
                    wait: None,
                };
                engine.execute(&req, &EngineOnlyDdl::new()).await
            }
        };
        let create = || DdlStatement::CreateDatabase {
            name: "elle".to_owned(),
            if_not_exists: false,
            charset: None,
            collation: None,
        };
        let drop = |if_exists| DdlStatement::DropDatabase {
            name: "elle".to_owned(),
            if_exists,
        };

        // 1. An abandoned DROP DATABASE: the next DROP rolls it forward.
        run(create(), "CREATE DATABASE elle").await.unwrap();
        crash.store(true, Ordering::SeqCst);
        assert!(run(drop(false), "DROP DATABASE elle").await.is_err());
        let started = Instant::now();
        let out = run(drop(true), "DROP DATABASE IF EXISTS elle")
            .await
            .expect("the abandoned DROP DATABASE was resolved");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "resolved at once: {:?}",
            started.elapsed()
        );
        assert!(
            out.notes.iter().any(|n| n.code == 1008),
            "the first DROP was rolled forward: {:?}",
            out.notes
        );

        // 2. An abandoned CREATE DATABASE: the next CREATE rolls it back,
        //    then goes ahead.
        crash.store(true, Ordering::SeqCst);
        assert!(run(create(), "CREATE DATABASE elle").await.is_err());
        let started = Instant::now();
        let out = run(create(), "CREATE DATABASE elle")
            .await
            .expect("the abandoned CREATE DATABASE was resolved");
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(out.version.is_some(), "the second CREATE published");
    }
}
