//! A tenant's units beyond its own, which backups don't cover yet
//! (N2P-13, SE1690).
//!
//! A backup exports the tenant's own unit (`t`: shards 0 and 1, SE580)
//! with the stream partitions that commit through it. Two kinds of unit
//! belong to a tenant besides:
//!
//! - **shard units** (bit 61, [`sprig_engine::shards::shard_unit`]): a
//!   table split out of the tenant's unit; its rows after the cutover live
//!   only there;
//! - **partition groups** (bit 62, `sprig_streams::seg::group_unit`): on
//!   a replicated node a stream's partitions commit through the tenant's
//!   groups (SE278), and their records live only there.
//!
//! Until backups cover every unit (N2 M17 step 1), a backup, a restore
//! (to a moment or the newest state) and a restore check of such a tenant
//! are refused with 39560 instead of succeeding without that data, and the
//! archive leaves those units alone (it archived them as tenants of their
//! own, which don't exist). M17 lifts this by backing up and archiving
//! each unit: [`refuse_take`], [`refuse_restore`] and the archive's
//! [`crate::archive::is_tenant_unit`] are the places to change.
//!
//! **Markers.** A partition group leaves no trace in the tenant's own
//! unit, so a restore couldn't tell that the moment it rebuilds had
//! records elsewhere once the tenant is gone from this node. The node
//! leading a group writes `t<t>/units/u<unit, 20 digits>` (sealed JSON:
//! the unit and when it was first seen) to the tenant's backup location;
//! a restore to a moment after [`MARKER_MARGIN_MS`] before that is
//! refused. A split leaves its job state in the tenant's own unit, so a
//! rebuilt state shows it directly.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::shards::shard_of_unit;
use sprig_engine::{Engine, UnitId};

use crate::crypt::DataKey;
use crate::target::BackupTarget;

/// Marks a partition group's unit. Mirrors `sprig_streams::seg`'s
/// `GROUP_UNIT` (sprig-backup doesn't depend on sprig-streams); the
/// gateway's tests check the two agree.
const GROUP_UNIT: u64 = 1 << 62;

/// How long before a marker's first sight a restored moment is already
/// refused: the archive pass that writes it runs some seconds after the
/// group's first append, and a node may have been down meanwhile.
pub const MARKER_MARGIN_MS: u64 = 3_600_000;

/// What a unit of a tenant other than its own is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Extra {
    /// Shard `n` of a split table.
    Shard(u32),
    /// Stream partition group `n`.
    Group(u32),
}

impl std::fmt::Display for Extra {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Extra::Shard(s) => write!(f, "shard {s}"),
            Extra::Group(g) => write!(f, "stream partition group {g}"),
        }
    }
}

/// The tenant and kind of a shard unit or partition group; `None` for any
/// other unit (a tenant's own, the node's).
#[must_use]
pub fn owner(unit: UnitId) -> Option<(u64, Extra)> {
    if let Some((t, s)) = shard_of_unit(unit) {
        return Some((t, Extra::Shard(s)));
    }
    let u = unit.0;
    (u & GROUP_UNIT != 0 && u < (1 << 63)).then(|| {
        (
            (u & !GROUP_UNIT) >> 8,
            Extra::Group(u32::try_from(u & 0xff).unwrap_or(0)),
        )
    })
}

/// `tenant`'s units on `engine` other than its own, and whether its own
/// unit holds a split job (building or cut over).
#[must_use]
pub fn beyond_own(engine: &Engine, tenant: u64) -> (Vec<(UnitId, Extra)>, bool) {
    let extra = engine
        .units()
        .into_iter()
        .filter_map(|(u, _)| owner(u).filter(|(t, _)| *t == tenant).map(|(_, k)| (u, k)))
        .collect();
    let split = !engine
        .split_states(Engine::unit_of_tenant(tenant))
        .is_empty();
    (extra, split)
}

/// Whether `unit` on `engine` (a scratch engine's rebuilt unit) holds a
/// split job's record: a table split into shard units by then, or being
/// split.
///
/// # Errors
/// The store failed.
pub fn holds_split(engine: &Engine, unit: UnitId) -> Result<bool> {
    use sprig_engine::store::{Cf, IterOpts};
    if !engine.split_states(unit).is_empty() {
        return Ok(true);
    }
    let r =
        sprig_engine::keys::KeyRange::prefix(&sprig_engine::keys::unit_meta_key(unit.0, b"split/"));
    let mut it = engine.store().iter(Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    let found = it.valid();
    it.status()?.expect_ready()?;
    Ok(found)
}

/// The refusal (39560), naming what isn't covered.
#[must_use]
pub fn refusal(tenant: u64, what: &str, op: &str) -> SprigError {
    SprigError::new(
        SprigCode::BackupUnitsNotCovered,
        format!(
            "{op} of tenant {tenant} refused: it has {what}, and backups cover only the \
             tenant's own unit until N2 M17; {op} now would silently lack that data. \
             See ER_SPRIG_BACKUP_UNITS_NOT_COVERED in the error reference"
        ),
    )
}

fn describe(extra: &[(UnitId, Extra)], split: bool) -> String {
    let shards: BTreeSet<u32> = extra
        .iter()
        .filter_map(|(_, k)| match k {
            Extra::Shard(s) => Some(*s),
            Extra::Group(_) => None,
        })
        .collect();
    let groups = extra
        .iter()
        .filter(|(_, k)| matches!(k, Extra::Group(_)))
        .count();
    let mut parts = Vec::new();
    if !shards.is_empty() {
        parts.push(format!(
            "a table split into shard units ({})",
            shards
                .iter()
                .map(|s| format!("shard {s}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    } else if split {
        parts.push("a table being split into shard units".to_owned());
    }
    if groups > 0 {
        parts.push(format!(
            "stream records in {groups} partition group{} (replicated nodes commit stream \
             partitions there)",
            if groups == 1 { "" } else { "s" }
        ));
    }
    parts.join(" and ")
}

/// Refuses a backup of `tenant` when it has units beyond its own here.
///
/// # Errors
/// 39560, naming them.
pub fn refuse_take(engine: &Engine, tenant: u64) -> Result<()> {
    let (extra, split) = beyond_own(engine, tenant);
    if extra.is_empty() && !split {
        return Ok(());
    }
    Err(refusal(tenant, &describe(&extra, split), "a backup"))
}

/// A marker's body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Marker {
    /// The unit.
    pub unit: u64,
    /// When a node leading it first noted it (ms).
    pub first_seen_ms: u64,
}

/// The object of `unit`'s marker under `tenant`.
#[must_use]
pub fn marker_name(tenant: u64, unit: u64) -> String {
    format!("t{tenant}/units/u{unit:020}")
}

/// Writes `unit`'s marker unless one is there.
///
/// # Errors
/// The storage failed.
pub fn mark(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    unit: u64,
    now: u64,
) -> Result<()> {
    let name = marker_name(tenant, unit);
    if target.get(&name)?.is_some() {
        return Ok(());
    }
    let body = serde_json::to_vec(&Marker {
        unit,
        first_seen_ms: now,
    })
    .map_err(|e| SprigError::internal(format!("marker: {e}")))?;
    target.put(&name, &key.seal(&name, &body)?)
}

/// `tenant`'s markers.
///
/// # Errors
/// The storage failed, or a marker is damaged.
pub fn markers(target: &dyn BackupTarget, key: &DataKey, tenant: u64) -> Result<Vec<Marker>> {
    let prefix = format!("t{tenant}/units/");
    let mut out = Vec::new();
    for name in target.list(&prefix)? {
        let name = if name.starts_with(&prefix) {
            name
        } else {
            format!("{prefix}{name}")
        };
        let Some(sealed) = target.get(&name)? else {
            continue;
        };
        let body = key.open(&name, &sealed)?;
        out.push(
            serde_json::from_slice(&body)
                .map_err(|e| SprigError::internal(format!("marker {name}: {e}")))?,
        );
    }
    Ok(out)
}

/// Refuses a restore (or restore check) of `tenant` as of `moment_ms`
/// (`None`: its newest state) when its rebuilt unit holds a split job
/// (`split`: a table split into shard units by then), or a partition
/// group carried its stream records by then: a marker says so, or the
/// tenant has groups on `engine` now (counted as first seen now).
///
/// # Errors
/// 39560; or the storage failed reading the markers.
pub fn refuse_restore(
    engine: Option<&Engine>,
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    moment_ms: Option<u64>,
    split: bool,
) -> Result<()> {
    let now = crate::now_ms();
    let mut seen: Vec<Marker> = markers(target, key, tenant)?;
    if let Some(e) = engine {
        seen.extend(
            beyond_own(e, tenant)
                .0
                .into_iter()
                .filter(|(_, k)| matches!(k, Extra::Group(_)))
                .map(|(u, _)| Marker {
                    unit: u.0,
                    first_seen_ms: now,
                }),
        );
    }
    let moment = moment_ms.unwrap_or(u64::MAX);
    let mut extra: Vec<(UnitId, Extra)> = Vec::new();
    for m in seen {
        if m.first_seen_ms.saturating_sub(MARKER_MARGIN_MS) <= moment
            && let Some((t, k)) = owner(UnitId(m.unit))
            && t == tenant
            && !extra.iter().any(|(u, _)| u.0 == m.unit)
        {
            extra.push((UnitId(m.unit), k));
        }
    }
    if extra.is_empty() && !split {
        return Ok(());
    }
    Err(refusal(tenant, &describe(&extra, split), "a restore"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owners_of_shard_units_and_partition_groups() {
        let t = 45_000_000_123;
        let shard = sprig_engine::shards::shard_unit(t, 3).unwrap();
        assert_eq!(owner(shard), Some((t, Extra::Shard(3))));
        // The layout of `sprig_streams::seg::group_unit` (checked against
        // it in the gateway's tests).
        let group = UnitId(GROUP_UNIT | (t << 8) | 2);
        assert_eq!(owner(group), Some((t, Extra::Group(2))));
        assert_eq!(owner(UnitId(t)), None);
        assert_eq!(owner(sprig_engine::NODE_UNIT), None);
        assert_eq!(
            owner(Engine::unit_of_tenant(sprig_engine::keys::META_TENANT)),
            None
        );
        assert!(!crate::archive::is_tenant_unit(shard));
        assert!(!crate::archive::is_tenant_unit(group));
        assert!(crate::archive::is_tenant_unit(UnitId(t)));
    }

    #[test]
    fn the_refusal_names_what_is_missing_and_m17() {
        let t = 7;
        let x = vec![
            (
                sprig_engine::shards::shard_unit(t, 2).unwrap(),
                Extra::Shard(2),
            ),
            (
                sprig_engine::shards::shard_unit(t, 3).unwrap(),
                Extra::Shard(3),
            ),
            (UnitId(GROUP_UNIT | (t << 8)), Extra::Group(0)),
        ];
        let e = refusal(t, &describe(&x, true), "a backup");
        assert_eq!(e.code(), Some(SprigCode::BackupUnitsNotCovered));
        let m = e.to_string();
        for want in ["shard 2, shard 3", "1 partition group", "M17", "tenant 7"] {
            assert!(m.contains(want), "{want}: {m}");
        }
        assert_eq!(describe(&[], true), "a table being split into shard units");
    }
}
