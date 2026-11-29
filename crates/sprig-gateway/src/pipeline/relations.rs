//! What a statement reads and writes, as the SQL engine binds it
//! ([`super::SessionExec::relations_of`]): its tables, the views it reads
//! (and theirs), the stored functions and procedures it calls (and what
//! their bodies read), each by its database's logical name. The AI
//! features decide `ai.share_data` by the databases these name.

/// What a relation is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RelationKind {
    /// A table (an engine table, a temporary table).
    Table,
    /// A view.
    View,
    /// A stored function.
    Function,
    /// A stored procedure.
    Procedure,
    /// A sequence.
    Sequence,
    /// A MongoDB collection read or written as a table.
    Collection,
    /// A stream read as a table.
    Stream,
}

/// One relation a statement names, resolved.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Relation {
    /// Its database's logical name.
    pub db: String,
    /// Its name.
    pub name: String,
    /// What it is.
    pub kind: RelationKind,
}

/// The relations of a statement, each once, in the order found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Relations {
    /// The relations.
    pub items: Vec<Relation>,
}

impl Relations {
    /// Adds one (once). Names compare exactly: they are the catalog's,
    /// and under `lower_case_table_names = 0` two databases may differ
    /// only in case (each one's `ai.share_data` must be asked).
    pub fn add(&mut self, db: &str, name: &str, kind: RelationKind) {
        if db.is_empty() {
            return;
        }
        let same = |r: &Relation| r.kind == kind && r.db == db && r.name == name;
        if !self.items.iter().any(same) {
            self.items.push(Relation {
                db: db.to_owned(),
                name: name.to_owned(),
                kind,
            });
        }
    }

    /// The databases they are in, each once (exactly, as [`Self::add`]),
    /// in the order found.
    #[must_use]
    pub fn databases(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for r in &self.items {
            if !out.contains(&r.db) {
                out.push(r.db.clone());
            }
        }
        out
    }
}

/// The databases an AI feature checks `ai.share_data` in for a statement:
/// `dbs` (the token walk's) and every one `engine` (the engine's relations
/// of the statement) names, compared exactly. `None`, so sharing is off,
/// when the engine can't tell or refuses the statement: sharing is on only
/// when both readings are known and every database they name allows it.
#[must_use]
pub fn share_dbs(
    mut dbs: Vec<String>,
    engine: sprig_common::Result<Option<Relations>>,
) -> Option<Vec<String>> {
    match engine {
        Ok(Some(r)) => {
            for d in r.databases() {
                if !dbs.contains(&d) {
                    dbs.push(d);
                }
            }
            Some(dbs)
        }
        Ok(None) => None,
        Err(e) => {
            tracing::debug!(error = %e, "ai.share_data: the engine refuses the statement; sharing off");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sharing_needs_both_readings() {
        let mut r = Relations::default();
        r.add("crm", "notes", RelationKind::Table);
        r.add("Shop", "docs", RelationKind::Table);
        // `Shop` is another database than `shop` (lower_case_table_names
        // = 0): it is asked too.
        assert_eq!(
            share_dbs(vec!["shop".into()], Ok(Some(r))),
            Some(vec!["shop".to_owned(), "crm".to_owned(), "Shop".to_owned()])
        );
        // The engine can't tell: off.
        assert_eq!(share_dbs(vec!["shop".into()], Ok(None)), None);
        // The engine refuses though the token walk would allow: off, never
        // the token walk's answer alone.
        assert_eq!(
            share_dbs(
                vec!["shop".into()],
                Err(sprig_common::SprigError::internal("x"))
            ),
            None
        );
    }

    #[test]
    fn each_relation_and_database_once() {
        let mut r = Relations::default();
        r.add("shop", "t", RelationKind::Table);
        r.add("shop", "t", RelationKind::Table);
        r.add("shop", "t", RelationKind::View);
        r.add("crm", "f", RelationKind::Function);
        r.add("", "x", RelationKind::Table);
        assert_eq!(r.items.len(), 3);
        assert_eq!(r.databases(), vec!["shop".to_owned(), "crm".to_owned()]);
        // Under lower_case_table_names = 0, CRM and crm are two databases:
        // both are named, so both shares are asked.
        r.add("CRM", "f", RelationKind::Function);
        assert_eq!(
            r.databases(),
            vec!["shop".to_owned(), "crm".to_owned(), "CRM".to_owned()]
        );
    }
}
