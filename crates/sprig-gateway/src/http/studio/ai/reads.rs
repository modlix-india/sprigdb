//! The databases a statement reads, for `ai.share_data`: the names its
//! text uses, and through the views and stored routines it names, the
//! databases their definitions read. The AI functions in SQL
//! (`exec/ai_fn.rs`) and the assistants' tools ([`super::host`]) decide
//! data sharing by every database this finds.

use std::collections::HashSet;
use std::sync::Arc;

use sprig_catalog::TenantCatalog;
use sprig_catalog::store::DatabaseRow;
use sprig_common::ids::DbId;

use crate::engine::catalog::EngineCatalog;
use crate::engine::routine::Kind;

fn known_db<'c>(cat: &'c TenantCatalog, name: &str) -> Option<&'c Arc<DatabaseRow>> {
    cat.database(&name.to_lowercase())
        .or_else(|| cat.database(name))
}

/// How deep [`databases_read`] follows views and routines into others.
const MAX_DEPTH: usize = 16;

/// The databases `text` reads when it runs with `current` as the
/// database: `current`, every qualifier (`x` in `x.y`) naming one of the
/// tenant's databases, and, through each view and stored routine it names
/// in those databases (a view by name, a function by a call, a procedure
/// after `CALL`), the databases their definitions read, from the
/// object's own database, to any depth. Names a view's text resolves
/// against the view's own database; a routine runs in its own database.
///
/// `session_versions` are the server versions the sessions that run it
/// report (which executable comments they run, see
/// [`sprig_sql::ai_fn::references`]).
///
/// `None`, for the caller to take data sharing as off, when that can't be
/// told: a text that doesn't lex, or whose executable comments could split
/// it differently than every version checked, a database whose views and routines the
/// engine doesn't hold (not one of its databases), a view or routine the
/// engine can't read,
/// a routine body that prepares or executes statements (what those read
/// isn't in its text), or a chain deeper than [`MAX_DEPTH`]. Extra names
/// (a column named like a view) only add databases.
pub(crate) fn databases_read(
    cat: &TenantCatalog,
    current: Option<&str>,
    text: &[u8],
    session_versions: &[u32],
) -> Option<Vec<String>> {
    let mut w = Walk {
        cat,
        eng: crate::engine::catalog::of(cat),
        versions: session_versions,
        out: Vec::new(),
        seen: HashSet::new(),
    };
    w.reach(current, text, 0).then_some(w.out)
}

/// One [`databases_read`]: what it found so far.
struct Walk<'a> {
    cat: &'a TenantCatalog,
    eng: Option<&'a EngineCatalog>,
    /// The versions the sessions report (executable comments).
    versions: &'a [u32],
    out: Vec<String>,
    seen: HashSet<(DbId, u8, String)>,
}

impl Walk<'_> {
    fn add_db(&mut self, name: &str) {
        if !self.out.iter().any(|d| d.eq_ignore_ascii_case(name)) {
            self.out.push(name.to_owned());
        }
    }

    fn reach(&mut self, current: Option<&str>, text: &[u8], depth: usize) -> bool {
        if depth > MAX_DEPTH {
            return false;
        }
        let Some(r) = sprig_sql::ai_fn::references(text, self.versions) else {
            return false;
        };
        if depth > 0 && r.dynamic {
            return false;
        }
        let (cat, eng) = (self.cat, self.eng);
        // A database whose views and routines the engine doesn't hold (none
        // has any engine databases, or one that isn't the engine's) can't
        // be followed: unresolved.
        let followed = |d: &DatabaseRow| eng.is_some_and(|e| e.dbs.contains(&d.db_id));
        if let Some(c) = current.filter(|c| !c.is_empty())
            && let Some(d) = known_db(cat, c)
        {
            if !followed(d) {
                return false;
            }
            self.add_db(&d.name);
        }
        for q in &r.qualifiers {
            if let Some(d) = known_db(cat, q) {
                if !followed(d) {
                    return false;
                }
                self.add_db(&d.name);
            }
        }
        let Some(eng) = eng else {
            // No database named at all: nothing to follow.
            return true;
        };
        for n in &r.names {
            let Some(db) =
                n.db.as_deref()
                    .or(current)
                    .filter(|d| !d.is_empty())
                    .and_then(|d| known_db(cat, d))
            else {
                continue;
            };
            if let Some(v) = eng
                .view(db.db_id, &n.name, false)
                .or_else(|| eng.view(db.db_id, &n.name, true))
                && self.seen.insert((db.db_id, 0, n.name.to_lowercase()))
            {
                let Ok(def) = v.as_ref() else {
                    return false;
                };
                if !self.reach(Some(&db.name), def.body.as_bytes(), depth + 1) {
                    return false;
                }
            }
            if !n.call {
                continue;
            }
            for (tag, kind) in [(1u8, Kind::Function), (2, Kind::Procedure)] {
                let Some(rt) = eng.routine(db.db_id, kind, &n.name) else {
                    continue;
                };
                if !self.seen.insert((db.db_id, tag, n.name.to_lowercase())) {
                    continue;
                }
                if rt.def.is_err() || !self.reach(Some(&db.name), rt.show.as_bytes(), depth + 1) {
                    return false;
                }
            }
        }
        true
    }
}
