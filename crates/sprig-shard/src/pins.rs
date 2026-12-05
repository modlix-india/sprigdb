//! Sharding pins: the pin types, the conflict rules (39410) and the rule
//! that a split group's tables keep their key (39411). The MariaDB
//! `group_pins` table they were stored in is gone (SE1711).
//!
//! A pin fixes one table's place in every design the advisor makes:
//!
//! | Pin | The table |
//! |---|---|
//! | `SHARD KEY (cols)` | routes by exactly `cols`: a column member on them, the root of a group keyed by them when no parent's group has that key |
//! | `COLOCATE WITH p ON (cols)` | is a column member of `p`'s group, its `cols` holding the group's key |
//! | `REFERENCE` | is a reference table; for now it stays unsharded (no reference copies yet) |
//! | `UNSHARDED` | stays in its database's default group |
//!
//! Conflict rules ([`check_pin`]), 39410 `ER_SPRIG_PIN_CONFLICT`:
//!
//! 1. Every named column exists (else 1072, as MariaDB words a missing key
//!    column), appears once, and has a type and collation a key can use.
//! 2. A table can't be co-located with itself, with a table pinned
//!    `UNSHARDED` or `REFERENCE`, or around a cycle of `COLOCATE` pins.
//! 3. A `COLOCATE` table's columns match the key of the group it joins, in
//!    number and class: the chain's root `SHARD KEY` pin, else the root's
//!    current group key; unknown before either exists.
//! 4. A table that other tables are pinned `COLOCATE WITH` can't be pinned
//!    `UNSHARDED` or `REFERENCE`, and a new `SHARD KEY` must match their
//!    columns (rule 3 again).
//!
//! 39411 `ER_SPRIG_PIN_NEEDS_REKEY`: a table in a group with more than one
//! shard takes only a pin that matches its current place; anything else
//! needs the online re-key.

use std::collections::{BTreeMap, BTreeSet};

use sprig_common::ids::{DbId, GroupId, ObjectId};
use sprig_common::{Result, SprigCode, SprigError};

use crate::collation::{self, collation_by_name};
use crate::key::{KeyClass, KeySpec, MemberRouting};

/// What a pin fixes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinKind {
    /// `SHARD KEY (columns)`.
    ShardKey {
        /// The routing columns, lower case, in key order.
        columns: Vec<String>,
    },
    /// `COLOCATE WITH parent ON (columns)`.
    Colocate {
        /// The table whose group it joins.
        parent: ObjectId,
        /// Its columns holding the key, lower case, in key order.
        columns: Vec<String>,
    },
    /// `REFERENCE` (unsharded for now).
    Reference,
    /// `UNSHARDED`.
    Unsharded,
}

impl PinKind {
    /// The `group_pins.kind` text.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ShardKey { .. } => "shard_key",
            Self::Colocate { .. } => "colocate",
            Self::Reference => "reference",
            Self::Unsharded => "unsharded",
        }
    }

    /// The pin's columns (empty for `REFERENCE` and `UNSHARDED`).
    #[must_use]
    pub fn columns(&self) -> &[String] {
        match self {
            Self::ShardKey { columns } | Self::Colocate { columns, .. } => columns,
            Self::Reference | Self::Unsharded => &[],
        }
    }

    /// Whether the table stays out of sharded groups.
    #[must_use]
    pub fn keeps_unsharded(&self) -> bool {
        matches!(self, Self::Reference | Self::Unsharded)
    }
}

/// One pin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pin {
    /// The pinned table.
    pub object: ObjectId,
    /// Its database.
    pub db: DbId,
    /// What it fixes.
    pub kind: PinKind,
}

/// A table's current place in a sharded group.
#[derive(Debug, Clone, PartialEq)]
pub struct Placed {
    /// The table.
    pub object: ObjectId,
    /// Its group.
    pub group: GroupId,
    /// How it routes.
    pub routing: MemberRouting,
    /// The group's key.
    pub key: Option<KeySpec>,
    /// Shards in the group's map (0 when unknown or no map yet).
    pub shards: usize,
}

/// The key class of a column of MariaDB type `data_type` (as
/// `information_schema.COLUMNS.DATA_TYPE` gives it) and collation; `None`
/// when it can't be a key part.
#[must_use]
pub fn column_class(data_type: &str, collation: Option<&str>) -> Option<KeyClass> {
    match data_type.to_ascii_lowercase().as_str() {
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "decimal"
        | "numeric" | "year" => Some(KeyClass::Numeric),
        "char" | "varchar" => {
            let c = collation_by_name(collation?)?;
            Some(KeyClass::String { collation: c.id })
        }
        "binary" | "varbinary" => Some(KeyClass::Binary),
        "uuid" => Some(KeyClass::Uuid),
        "date" | "datetime" => Some(KeyClass::DateTime),
        "timestamp" => Some(KeyClass::Timestamp),
        _ => None,
    }
}

/// A key class as messages and `SPRIG SHOW ADVICE` print it: `numeric`,
/// `string(utf8mb4_bin)`, ...
#[must_use]
pub fn class_name(c: KeyClass) -> String {
    match c {
        KeyClass::Numeric => "numeric".into(),
        KeyClass::String { collation } => format!(
            "string({})",
            collation::collation(collation).map_or("?", |c| c.name)
        ),
        KeyClass::Binary => "binary".into(),
        KeyClass::Uuid => "uuid".into(),
        KeyClass::DateTime => "datetime".into(),
        KeyClass::Timestamp => "timestamp".into(),
    }
}

fn classes_text(cs: &[KeyClass]) -> String {
    cs.iter()
        .map(|c| class_name(*c))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A table's columns: lower-case name and key class (`None`: not a key
/// type).
pub type Columns = Vec<(String, Option<KeyClass>)>;

/// What [`check_pin`] reads besides the new pin.
pub struct Facts<'a> {
    /// Every pin now (the pinned table's own included, if it has one).
    pub pins: &'a [Pin],
    /// The columns of every table a pin names; a table missing here is
    /// unknown and its rules are skipped.
    pub columns: &'a BTreeMap<ObjectId, Columns>,
    /// Current members of sharded groups, with their groups' shard counts.
    pub placed: &'a [Placed],
    /// A table's name for messages, `db.table`.
    pub name: &'a dyn Fn(ObjectId) -> String,
}

fn conflict(msg: String) -> SprigError {
    SprigError::new(SprigCode::PinConflict, msg)
}

impl Facts<'_> {
    fn classes(&self, o: ObjectId, cols: &[String]) -> Option<Vec<Option<KeyClass>>> {
        let known = self.columns.get(&o)?;
        Some(
            cols.iter()
                .map(|c| known.iter().find(|(n, _)| n == c).and_then(|(_, k)| *k))
                .collect(),
        )
    }

    fn placed(&self, o: ObjectId) -> Option<&Placed> {
        self.placed.iter().find(|p| p.object == o)
    }
}

/// Rule 1 for `p`'s own columns.
fn check_columns(p: &Pin, f: &Facts<'_>) -> Result<()> {
    let cols = p.kind.columns();
    let mut seen = BTreeSet::new();
    for c in cols {
        if !seen.insert(c.as_str()) {
            return Err(conflict(format!(
                "pin on {}: column '{c}' named twice",
                (f.name)(p.object)
            )));
        }
    }
    let Some(known) = f.columns.get(&p.object) else {
        return Ok(());
    };
    for c in cols {
        match known.iter().find(|(n, _)| n == c) {
            None => {
                return Err(SprigError::standard(
                    1072,
                    *b"42000",
                    format!("Key column '{c}' doesn't exist in table"),
                ));
            }
            Some((_, None)) => {
                return Err(conflict(format!(
                    "pin on {}: column '{c}' has a type or collation a distribution key can't use",
                    (f.name)(p.object)
                )));
            }
            Some(_) => {}
        }
    }
    Ok(())
}

/// The group a `COLOCATE` chain from `start` ends in: the root, and the
/// root's key classes when known. Errors on a cycle or a
/// parent pinned out of sharded groups.
fn chain_root(
    start: &Pin,
    by_object: &BTreeMap<ObjectId, &Pin>,
    f: &Facts<'_>,
) -> Result<(ObjectId, Option<Vec<KeyClass>>)> {
    let mut path = vec![start.object];
    let mut cur = start;
    loop {
        let PinKind::Colocate { parent, .. } = &cur.kind else {
            break;
        };
        if *parent == cur.object {
            return Err(conflict(format!(
                "{} can't be co-located with itself",
                (f.name)(cur.object)
            )));
        }
        if path.contains(parent) {
            let names: Vec<String> = path.iter().map(|o| (f.name)(*o)).collect();
            return Err(conflict(format!(
                "COLOCATE pins form a cycle: {} -> {}",
                names.join(" -> "),
                (f.name)(*parent)
            )));
        }
        path.push(*parent);
        match by_object.get(parent) {
            Some(p) if p.kind.keeps_unsharded() => {
                return Err(conflict(format!(
                    "{} is pinned {}: {} can't be co-located with it",
                    (f.name)(*parent),
                    p.kind.as_str().to_ascii_uppercase(),
                    (f.name)(cur.object)
                )));
            }
            Some(p) => cur = p,
            None => break,
        }
    }
    let root = *path.last().unwrap_or(&start.object);
    let key = match by_object.get(&root).map(|p| &p.kind) {
        Some(PinKind::ShardKey { columns }) => f
            .classes(root, columns)
            .and_then(|cs| cs.into_iter().collect::<Option<Vec<_>>>()),
        _ => f
            .placed(root)
            .and_then(|p| p.key.as_ref())
            .map(|k| k.parts.clone()),
    };
    Ok((root, key))
}

/// Whether `p`'s `COLOCATE` chain (cycles cut) passes through `target`.
fn reaches(p: &Pin, target: ObjectId, by_object: &BTreeMap<ObjectId, &Pin>) -> bool {
    let mut seen = BTreeSet::new();
    let mut cur = p;
    loop {
        if cur.object == target {
            return true;
        }
        if !seen.insert(cur.object) {
            return false;
        }
        let PinKind::Colocate { parent, .. } = &cur.kind else {
            return false;
        };
        if *parent == target {
            return true;
        }
        match by_object.get(parent) {
            Some(next) => cur = next,
            None => return false,
        }
    }
}

/// The conflict rules and the re-key rule for `new` (see the
/// module docs).
///
/// # Errors
/// 39410 `ER_SPRIG_PIN_CONFLICT`, 1072 for a missing column, 39411
/// `ER_SPRIG_PIN_NEEDS_REKEY`.
pub fn check_pin(new: &Pin, f: &Facts<'_>) -> Result<()> {
    check_columns(new, f)?;
    let after: Vec<&Pin> = f
        .pins
        .iter()
        .filter(|p| p.object != new.object)
        .chain(std::iter::once(new))
        .collect();
    let by_object: BTreeMap<ObjectId, &Pin> = after.iter().map(|p| (p.object, *p)).collect();
    // Rules 2-4: every COLOCATE chain the new pin is on.
    for p in &after {
        let PinKind::Colocate { columns, .. } = &p.kind else {
            continue;
        };
        // Only chains through the new pin's table: an older pin that a
        // later change (a dropped table, an altered column) broke doesn't
        // block unrelated pins.
        if !reaches(p, new.object, &by_object) {
            continue;
        }
        let (root, key) = chain_root(p, &by_object, f)?;
        let (Some(key), Some(mine)) = (key, f.classes(p.object, columns)) else {
            continue;
        };
        let mine: Option<Vec<KeyClass>> = mine.into_iter().collect();
        let Some(mine) = mine else { continue };
        if mine != key {
            return Err(conflict(format!(
                "{} ({}) is ({}), but the key of {}'s group is ({})",
                (f.name)(p.object),
                columns.join(", "),
                classes_text(&mine),
                (f.name)(root),
                classes_text(&key)
            )));
        }
    }
    // Rule 4: tables co-located with the new pin's table.
    if new.kind.keeps_unsharded() {
        let deps: Vec<String> = after
            .iter()
            .filter(
                |p| matches!(&p.kind, PinKind::Colocate { parent, .. } if *parent == new.object),
            )
            .map(|p| (f.name)(p.object))
            .collect();
        if !deps.is_empty() {
            return Err(conflict(format!(
                "{} can't be pinned {}: {} {} pinned COLOCATE WITH it",
                (f.name)(new.object),
                new.kind.as_str().to_ascii_uppercase(),
                deps.join(", "),
                if deps.len() == 1 { "is" } else { "are" }
            )));
        }
    }
    check_rekey(new, f)
}

/// Whether `pin` describes `placed` as it is: same routing, and for
/// `COLOCATE` the parent's group.
#[must_use]
pub fn matches_placement(pin: &Pin, placed: &[Placed]) -> bool {
    let Some(me) = placed.iter().find(|p| p.object == pin.object) else {
        return false;
    };
    match &pin.kind {
        PinKind::ShardKey { columns } => {
            matches!(&me.routing, MemberRouting::Columns(c) if c == columns)
        }
        PinKind::Colocate { parent, columns } => {
            matches!(&me.routing, MemberRouting::Columns(c) if c == columns)
                && placed
                    .iter()
                    .any(|p| p.object == *parent && p.group == me.group)
        }
        PinKind::Reference | PinKind::Unsharded => false,
    }
}

fn check_rekey(new: &Pin, f: &Facts<'_>) -> Result<()> {
    let Some(me) = f.placed(new.object) else {
        return Ok(());
    };
    if me.shards <= 1 || matches_placement(new, f.placed) {
        return Ok(());
    }
    Err(SprigError::new(
        SprigCode::PinNeedsRekey,
        format!(
            "{} is in a table group that has already split into {} shards; pinning it {} would \
             change its key or group, which needs an online re-key (`sprigctl shard rekey`)",
            (f.name)(new.object),
            me.shards,
            new.kind.as_str().to_ascii_uppercase()
        ),
    ))
}

#[cfg(test)]
mod tests;
