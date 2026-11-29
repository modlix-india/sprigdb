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

/// How a database name a statement or a tool spells resolves in the
/// tenant's catalog, for `ai.share_data`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DbName<'c> {
    /// No database has that name, even without case: not a database.
    Missing,
    /// The database: the one of that key (`database_key(name, lctn)`), or
    /// under `lower_case_table_names = 0` with no exact match, the one
    /// database whose name differs only in case (its views and settings
    /// are counted too: extra databases only make sharing stricter).
    One(&'c Arc<DatabaseRow>),
    /// Under `lower_case_table_names = 0`, two or more databases whose
    /// names differ only in case match it (`CRM` and `crm`): `exact` is the
    /// one of exactly that name, if any. The share decision fails closed:
    /// which one a statement's text reaches isn't told for sure by every
    /// layer that reads it.
    Twins {
        /// The database of exactly that name.
        exact: Option<&'c Arc<DatabaseRow>>,
    },
}

impl<'c> DbName<'c> {
    /// The database a setting's database scope reads: the exact one of
    /// twins; `None` when there is none.
    #[must_use]
    pub(crate) fn scope(self) -> Option<&'c Arc<DatabaseRow>> {
        match self {
            Self::One(d) | Self::Twins { exact: Some(d) } => Some(d),
            Self::Missing | Self::Twins { exact: None } => None,
        }
    }
}

/// Database `name` in `cat` under `lower_case_table_names` `lctn`, by the
/// catalog's key rule ([`sprig_catalog::ddl::database_key`], as the name
/// layer and `CatalogNames::db_by_name` look it up).
pub(crate) fn database_named<'c>(cat: &'c TenantCatalog, name: &str, lctn: bool) -> DbName<'c> {
    let exact = cat.database(&sprig_catalog::ddl::database_key(name, lctn));
    if lctn {
        // Keys are lower case: no two databases differ only in case.
        return exact.map_or(DbName::Missing, DbName::One);
    }
    // Every database whose name is `name` without case (the exact one
    // among them).
    let folded = name.to_lowercase();
    let mut alike = cat
        .databases
        .iter()
        .filter(|d| d.name.to_lowercase() == folded);
    match (alike.next(), alike.next()) {
        (None, _) => exact.map_or(DbName::Missing, DbName::One),
        (Some(d), None) => DbName::One(exact.unwrap_or(d)),
        (Some(_), Some(_)) => DbName::Twins { exact },
    }
}

/// `names.lower_case_table_names` of the tenant whose catalog is `cat`.
pub(crate) fn lctn_of(
    settings: &sprig_settings::Settings,
    dc: &sprig_common::ids::DcId,
    cat: &TenantCatalog,
) -> bool {
    settings.get(
        &sprig_catalog::ddl::LOWER_CASE_TABLE_NAMES,
        &cat.setting_ctx(dc),
        Some(&cat.settings),
    ) == 1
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
/// Database names resolve by the catalog's key rule under the tenant's
/// `lower_case_table_names` `lctn` ([`database_named`]).
///
/// `None`, for the caller to take data sharing as off, when that can't be
/// told: a name that two databases differing only in case match (under
/// `lower_case_table_names = 0`), a text that doesn't lex, or whose executable comments could split
/// it differently than every version checked, a database whose views and routines the
/// engine doesn't hold (not one of its databases), a view or routine the
/// engine can't read,
/// a routine body that prepares or executes statements (what those read
/// isn't in its text), or a chain deeper than [`MAX_DEPTH`]. Extra names
/// (a column named like a view) only add databases.
pub(crate) fn databases_read(
    cat: &TenantCatalog,
    lctn: bool,
    current: Option<&str>,
    text: &[u8],
    session_versions: &[u32],
) -> Option<Vec<String>> {
    let mut w = Walk {
        cat,
        eng: crate::engine::catalog::of(cat),
        lctn,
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
    /// `names.lower_case_table_names`.
    lctn: bool,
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
        let lctn = self.lctn;
        // A database by name: `Err` for twins (fail closed).
        let named = |n: &str| match database_named(cat, n, lctn) {
            DbName::Missing => Ok(None),
            DbName::One(d) => Ok(Some(d)),
            DbName::Twins { .. } => Err(()),
        };
        for name in current
            .filter(|c| !c.is_empty())
            .into_iter()
            .chain(r.qualifiers.iter().map(String::as_str))
        {
            match named(name) {
                Err(()) => return false,
                Ok(None) => {}
                Ok(Some(d)) => {
                    if !followed(d) {
                        return false;
                    }
                    self.add_db(&d.name);
                }
            }
        }
        let Some(eng) = eng else {
            // No database named at all: nothing to follow.
            return true;
        };
        for n in &r.names {
            let Some(name) = n.db.as_deref().or(current).filter(|d| !d.is_empty()) else {
                continue;
            };
            let db = match named(name) {
                Err(()) => return false,
                Ok(None) => continue,
                Ok(Some(d)) => d,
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
