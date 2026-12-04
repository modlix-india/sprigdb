//! What a statement reads and writes, from the engine's own parse and
//! bind ([`PassSession::engine_relations`]): the text as the session reads
//! it (`engine_reading`), its stored-function calls as the engine finds
//! them (`routine::fn_calls`), the name layer's rewrite, then the engine's
//! binder (`engine_bind`): the tables, views and sequences the bound
//! statement holds. A function's or procedure's body is followed statement
//! by statement in its own database, its variables read as `NULL`.
//!
//! Not followed: the triggers a write fires and the row-level security
//! policies of the tables read (their reads decide which rows, not what a
//! result holds), and a parent tenant's share is named by the database the
//! statement reads it through.

use std::collections::HashSet;
use std::sync::Arc;

use sprig_catalog::TenantCatalog;
use sprig_catalog::ddl::database_key;
use sprig_common::ids::DbId;
use sprig_common::{Result, SprigError};
use sprig_sql::lex::{LexOptions, lex};
use sprig_sql::names::{AccountInfo, Action, Engine, NameMap, PlanCtx, RewriteCtx, plan};

use super::routine::fn_calls;
use super::{Bound, PassSession};
use crate::engine::catalog;
use crate::engine::general::General;
use crate::engine::plan::{self as eplan, BindCtx, CatalogNames, Resolved};
use crate::engine::routine::code::Op;
use crate::engine::routine::parse::{self as rparse, Stmt};
use crate::engine::routine::{Kind, Routine, subst};
use crate::pipeline::{RelationKind, Relations};
use crate::tenant::BACKEND_VERSION;
use crate::tenant::names::TenantSessions;

/// How deep views of routines calling routines are followed.
const MAX_DEPTH: usize = 16;

/// One walk: what it found so far.
#[derive(Default)]
struct Walk {
    out: Relations,
    /// Routines already followed: (database as the catalog names it, kind,
    /// name in lower case). The database compares exactly: under
    /// `lower_case_table_names = 0`, `CRM.f` and `crm.f` are two routines.
    seen: HashSet<(String, u8, String)>,
}

/// The name layer's answer for a text.
enum Named {
    /// The statement to bind (physical names).
    Text(Vec<u8>),
    /// Answered in the gateway: reads no table's rows.
    Local,
}

/// The statement's first word, upper case.
fn first_word(text: &[u8], opts: LexOptions) -> Option<Vec<u8>> {
    let toks = lex(text, &opts).ok()?;
    toks.iter()
        .find(|t| !t.kind.is_trivia())
        .map(|t| t.bytes(text).to_ascii_uppercase())
}

/// Whether a text the binder found no table in may still read one where
/// no binder looks (`SET @x = (SELECT ... FROM t)`, `DO`): a `FROM`
/// (but `FROM DUAL`) or `TABLE` word.
fn may_read_rows(text: &[u8], opts: LexOptions) -> bool {
    let Ok(toks) = lex(text, &opts) else {
        return true;
    };
    let words: Vec<Vec<u8>> = toks
        .iter()
        .filter(|t| !t.kind.is_trivia())
        .map(|t| t.bytes(text).to_ascii_uppercase())
        .collect();
    words.iter().enumerate().any(|(i, w)| {
        w == b"TABLE" || (w == b"FROM" && words.get(i + 1).map(Vec::as_slice) != Some(&b"DUAL"[..]))
    })
}

impl Walk {
    fn general(&mut self, g: &General) {
        for t in &g.tables {
            let kind = if t.coll.is_some() {
                RelationKind::Collection
            } else if t.stream.is_some() {
                RelationKind::Stream
            } else {
                RelationKind::Table
            };
            self.out.add(&t.db_name, &t.def.name, kind);
        }
        for v in &g.views.uses {
            self.out.add(&v.db_name, &v.view.name, RelationKind::View);
        }
        for s in &g.sequences {
            self.out.add(&s.db_name, &s.name, RelationKind::Sequence);
        }
    }

    fn plan(&mut self, p: &eplan::Plan) {
        self.out.add(
            &String::from_utf8_lossy(&p.db_name),
            &p.table.name,
            RelationKind::Table,
        );
        if let Some((_, db, view, _)) = &p.view_check {
            self.out.add(db, view, RelationKind::View);
        }
    }
}

impl PassSession {
    /// [`crate::pipeline::SessionExec::relations_of`]: what `text`, run in
    /// this session now (its current database, `sql_mode`, version and
    /// temporary tables), reads and writes, as the engine binds it.
    /// `Ok(None)` when that can't be told: no tenant or engine catalog, a
    /// statement that isn't the engine's or that reads tables where no
    /// binder looks, `PREPARE`/`EXECUTE`, a routine the engine can't run, a
    /// chain deeper than [`MAX_DEPTH`].
    ///
    /// # Errors
    /// The statement's own: it doesn't lex, parse or bind (an unknown
    /// table, a hidden column, ...).
    pub(in crate::exec) fn engine_relations(&self, text: &[u8]) -> Result<Option<Relations>> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        let cat = match self.engine_scope() {
            Some((c, _)) => c,
            None => match Self::newest_catalog(ts) {
                Some(c) if catalog::of(&c).is_some() => c,
                _ => return Ok(None),
            },
        };
        let mut w = Walk::default();
        let current = self.current_logical();
        let lex = self.lex_opts().0;
        Ok(self
            .rel_text(&cat, &mut w, current.as_deref(), text, lex, 0)?
            .then_some(w.out))
    }

    /// One text run with `current` as the database, lexed with `opts`:
    /// its relations into `w`. `false`: can't be told.
    #[allow(clippy::too_many_lines, clippy::many_single_char_names)] // one statement's walk, in order
    fn rel_text(
        &self,
        cat: &Arc<TenantCatalog>,
        w: &mut Walk,
        current: Option<&str>,
        text: &[u8],
        opts: LexOptions,
        depth: usize,
    ) -> Result<bool> {
        if depth > MAX_DEPTH {
            return Ok(false);
        }
        // The text as the session reads it; from here on it is lexed with
        // the reading's options.
        let reading = {
            use sprig_sql::lex::versioned::{EngineTextError, engine_text};
            match engine_text(text, &opts) {
                Ok(t) => t,
                Err(EngineTextError::Unterminated | EngineTextError::RealOutsideDdl) => {
                    return Err(super::sqlprep::near(self.persona, text, 0));
                }
            }
        };
        let ro = self.reading_lex();
        let Ok(r) = String::from_utf8(reading) else {
            return Ok(false);
        };
        let first = first_word(r.as_bytes(), ro);
        if matches!(
            first.as_deref(),
            Some(b"PREPARE" | b"EXECUTE" | b"DEALLOCATE" | b"HANDLER" | b"LOAD")
        ) {
            return Ok(false);
        }
        // Stored functions: each call's body in its own database; the
        // statement then binds with each call replaced by its arguments
        // (`COALESCE(a, b)`, `NULL` without any), where they read what
        // they read; calls inside arguments come next round.
        let mut r = r;
        for round in 0.. {
            let calls = fn_calls(&r, &|db, n| {
                self.routine_at(cat, current, db, Kind::Function, n)
                    .is_some()
            });
            if calls.is_empty() {
                break;
            }
            if round > MAX_DEPTH {
                return Ok(false);
            }
            for c in &calls {
                let Some((rt, db)) =
                    self.routine_at(cat, current, c.db.as_deref(), Kind::Function, &c.name)
                else {
                    return Ok(false);
                };
                w.out.add(&db, &rt.name, RelationKind::Function);
                if !self.rel_routine(cat, w, &rt, &db, depth + 1)? {
                    return Ok(false);
                }
            }
            let refs: Vec<subst::Ref> = calls
                .iter()
                .enumerate()
                .map(|(i, c)| subst::Ref {
                    start: c.start,
                    end: c.end,
                    slot: i,
                })
                .collect();
            let values: Vec<String> = calls
                .iter()
                .map(|c| {
                    if c.args.is_empty() {
                        "NULL".to_owned()
                    } else {
                        format!("COALESCE({})", c.args.join(", "))
                    }
                })
                .collect();
            r = subst::render(
                &subst::Text {
                    sql: r,
                    refs,
                    aliases: Vec::new(),
                },
                &|i| values[i].clone(),
            );
        }
        // `CALL` of a procedure: its arguments, then its body.
        if first.as_deref() == Some(&b"CALL"[..]) {
            let Ok(mut p) = rparse::P::new(&r) else {
                return Ok(false);
            };
            let Ok(Stmt::Call { db, name, args }) = p.statement(true) else {
                return Ok(false);
            };
            let Some((rt, db)) =
                self.routine_at(cat, current, db.as_deref(), Kind::Procedure, &name)
            else {
                return Ok(false);
            };
            w.out.add(&db, &rt.name, RelationKind::Procedure);
            return Ok(self.rel_args(cat, w, current, &args, depth)?
                && self.rel_routine(cat, w, &rt, &db, depth + 1)?);
        }
        let physical = match self.rel_named(r.as_bytes(), current, ro)? {
            None => return Ok(false),
            Some(Named::Local) => return Ok(true),
            Some(Named::Text(t)) => t,
        };
        let lctn = self
            .tenant
            .as_deref()
            .is_some_and(crate::tenant::session::TenantSession::lower_case_table_names);
        let cur_id: Option<DbId> = current
            .and_then(|c| cat.database(&database_key(c, lctn)))
            .map(|d| d.db_id);
        match self.engine_bind(cat, cur_id, &physical)? {
            Bound::Engine(p) => w.plan(&p),
            Bound::General(g) => w.general(&g),
            Bound::Write(mw) => {
                w.general(&mw.select);
                for t in &mw.targets {
                    w.plan(&t.plan);
                }
            }
            b @ (Bound::InsertSelect(_) | Bound::InsertValues(_)) => {
                let ins = match &b {
                    Bound::InsertSelect(x) => {
                        w.general(&x.0);
                        &x.1
                    }
                    Bound::InsertValues(x) => {
                        for g in &x.1 {
                            w.general(g);
                        }
                        &x.0
                    }
                    _ => return Ok(false),
                };
                let Some(eng) = catalog::of(cat) else {
                    return Ok(false);
                };
                let names = CatalogNames {
                    cat,
                    eng,
                    lower_case: lctn,
                };
                let bcx = BindCtx {
                    tenant: cat.tenant,
                    names: &names,
                    current: cur_id,
                    backslash: true,
                };
                let sqlparser::ast::TableObject::TableName(n) = &ins.table else {
                    return Ok(false);
                };
                match eplan::resolve(&bcx, n)? {
                    Resolved::Engine(def, db) => {
                        let Some(d) = cat.databases.get(db) else {
                            return Ok(false);
                        };
                        w.out.add(&d.name, &def.name, RelationKind::Table);
                    }
                    Resolved::Elsewhere => return Ok(false),
                }
            }
            Bound::CollWrite(cw) => {
                w.out
                    .add(&cw.coll.db, &cw.coll.name, RelationKind::Collection);
                w.general(&cw.select);
                for t in &cw.tables {
                    w.plan(&t.plan);
                }
            }
            Bound::Elsewhere { tables: true } | Bound::InsertInfoschema(_) => return Ok(false),
            Bound::Elsewhere { tables: false } => {
                if may_read_rows(&physical, ro) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Argument texts (a call's): read as one `SELECT` of them.
    fn rel_args(
        &self,
        cat: &Arc<TenantCatalog>,
        w: &mut Walk,
        current: Option<&str>,
        args: &[String],
        depth: usize,
    ) -> Result<bool> {
        let args: Vec<&str> = args
            .iter()
            .map(|a| a.trim())
            .filter(|a| !a.is_empty())
            .collect();
        if args.is_empty() {
            return Ok(true);
        }
        let text = format!("SELECT {}", args.join(", "));
        self.rel_text(
            cat,
            w,
            current,
            text.as_bytes(),
            self.reading_lex(),
            depth + 1,
        )
    }

    /// A routine's body, statement by statement, in its database `db`
    /// (each once per walk).
    fn rel_routine(
        &self,
        cat: &Arc<TenantCatalog>,
        w: &mut Walk,
        rt: &Arc<Routine>,
        db: &str,
        depth: usize,
    ) -> Result<bool> {
        let tag = match rt.kind {
            Kind::Function => 1u8,
            _ => 2,
        };
        if !w.seen.insert((db.to_owned(), tag, rt.name.to_lowercase())) {
            return Ok(true);
        }
        if depth > MAX_DEPTH {
            return Ok(false);
        }
        let Ok((_, prog)) = &rt.def else {
            return Ok(false);
        };
        let nulls = |t: &subst::Text| subst::render(t, &|_| "NULL".to_owned());
        let expr = |t: &subst::Text| format!("SELECT {}", nulls(t));
        let mut texts: Vec<String> = Vec::new();
        for op in &prog.ops {
            match op {
                Op::Set { expr: Some(t), .. } | Op::Unless { cond: t, .. } | Op::Return(t) => {
                    texts.push(expr(t));
                }
                Op::Sql { text, .. } | Op::SelectInto { text, .. } => texts.push(nulls(text)),
                Op::Signal { items, .. } => texts.extend(items.iter().map(|(_, t)| expr(t))),
                Op::Diag {
                    condition: Some(t), ..
                } => texts.push(expr(t)),
                Op::Call {
                    db: pdb,
                    name,
                    args,
                    ..
                } => {
                    let Some((p, pdb)) =
                        self.routine_at(cat, Some(db), pdb.as_deref(), Kind::Procedure, name)
                    else {
                        return Ok(false);
                    };
                    w.out.add(&pdb, &p.name, RelationKind::Procedure);
                    texts.extend(args.iter().map(&expr));
                    if !self.rel_routine(cat, w, &p, &pdb, depth + 1)? {
                        return Ok(false);
                    }
                }
                _ => {}
            }
        }
        texts.extend(prog.cursors.iter().map(|(_, t)| nulls(t)));
        let lex = self.lex_opts().0;
        for t in &texts {
            if !self.rel_text(cat, w, Some(db), t.as_bytes(), lex, depth + 1)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The routine `name` of `kind` in database `db` (else `current`), when
    /// it is an engine database's: the routine and its database's name.
    fn routine_at(
        &self,
        cat: &TenantCatalog,
        current: Option<&str>,
        db: Option<&str>,
        kind: Kind,
        name: &str,
    ) -> Option<(Arc<Routine>, String)> {
        let lctn = self.tenant.as_deref()?.lower_case_table_names();
        let row = cat.database(&database_key(db.or(current)?, lctn))?;
        let r = catalog::of(cat)?.routine(row.db_id, kind, name)?;
        Some((Arc::clone(r), row.name.clone()))
    }

    /// The name layer's rewrite of `text` (one statement, lexed with
    /// `opts`) with `current` as the database: as the session's text
    /// statements are rewritten. `None` for more than one statement or one
    /// the name layer runs otherwise.
    fn rel_named(
        &self,
        text: &[u8],
        current: Option<&str>,
        opts: LexOptions,
    ) -> Result<Option<Named>> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        let map = ts.map();
        let client_host = ts.principal.client_ip.to_string();
        let sessions = TenantSessions {
            table: &ts.services().sessions,
            tenant: ts.tenant,
            user: &ts.principal.user,
        };
        let names: &dyn NameMap = &*map;
        let mut rw = RewriteCtx::new(names, self.persona)
            .lex(opts)
            .current_db(current)
            .account(AccountInfo {
                user: &ts.principal.user,
                account_host: &ts.principal.host,
                client_host: &client_host,
            })
            .engine(Engine::Lexer)
            .backend_version(BACKEND_VERSION);
        rw.ignore_space = self.lex_opts().1;
        rw.lower_case_table_names = ts.lower_case_table_names();
        rw.internal = ts.types.internal;
        let dbs = crate::tenant::authz::DbVisibility::of(ts);
        let visible = |d: &sprig_sql::names::LogicalDb| dbs.allows(d);
        let pctx = PlanCtx::new(rw, &ts.services().columns)
            .vis(ts.visibility(self.persona))
            .sessions(&sessions)
            .visible(&visible)
            .oracle(self.oracle_mode());
        let p = plan(text, &pctx).map_err(SprigError::from)?;
        let [sp] = p.statements.as_slice() else {
            return Ok(None);
        };
        Ok(match &sp.action {
            Action::Forward { sql, .. } => Some(Named::Text(sql.clone())),
            Action::Local(_) => Some(Named::Local),
            Action::CreateLike { .. } => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_read_where_no_binder_looks() {
        let o = LexOptions::mariadb();
        assert!(may_read_rows(b"SET @x = (SELECT a FROM t)", o));
        assert!(may_read_rows(b"DO (TABLE t)", o));
        assert!(!may_read_rows(b"SET @x = 1", o));
        assert!(!may_read_rows(b"SELECT 1 FROM DUAL", o));
        assert!(!may_read_rows(b"COMMIT", o));
        assert_eq!(
            first_word(b"  /* c */ call p()", o).as_deref(),
            Some(&b"CALL"[..])
        );
    }
}
