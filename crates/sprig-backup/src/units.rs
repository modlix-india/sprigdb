//! A tenant's units beyond its own (N2P-13, SE1690, SE1676).
//!
//! A tenant's own unit (`t`: shards 0 and 1, SE580) holds its catalog and
//! unsharded data. Two kinds of unit belong to a tenant besides:
//!
//! - **shard units** (bit 61, [`sprig_engine::shards::shard_unit`]): a
//!   table split out of the tenant's unit; its rows after the cutover live
//!   only there;
//! - **partition groups** (bit 62, `sprig_streams::seg::group_unit`): on
//!   a replicated node a stream's partitions commit through the tenant's
//!   groups (SE278), and their records live only there.
//!
//! Backups export every one of them ([`units_of`], SE1676), the archive
//! keeps each one's log under its tenant (SE1677), and a restore into
//! another tenant renumbers them ([`renumber`]). A restore whose backup
//! predates that (it lacks a unit the tenant had by then) is refused with
//! 39560 ([`refuse_uncovered`]). The interim refusals of every backup and
//! restore of such a tenant (SE1690) are gone.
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
///
/// Besides the units [`Engine::units`] lists, every target of a split cut
/// over in one of them that was born here (its store holds an applied
/// index): a target nothing was written to since its birth has no entry in
/// its own log, so a one-node engine lists it nowhere, nor does a replica
/// whose Raft group for it hasn't started; yet it holds the rows the split
/// copied, which its source's export leaves out (SE2222).
#[must_use]
pub fn beyond_own(engine: &Engine, tenant: u64) -> (Vec<(UnitId, Extra)>, bool) {
    let mut extra: Vec<(UnitId, Extra)> = engine
        .units()
        .into_iter()
        .filter_map(|(u, _)| owner(u).filter(|(t, _)| *t == tenant).map(|(_, k)| (u, k)))
        .collect();
    let own = Engine::unit_of_tenant(tenant);
    let mut sources: Vec<UnitId> = vec![own];
    sources.extend(extra.iter().map(|(u, _)| *u));
    while let Some(u) = sources.pop() {
        for st in engine.split_states(u) {
            if st.phase != sprig_engine::shards::Phase::Retired {
                continue;
            }
            for t in st.spec.target_units() {
                if t == own || extra.iter().any(|(x, _)| *x == t) {
                    continue;
                }
                // Read from the store: a replica dropped here cleared it.
                let born_here = engine.state_machine().applied_index(t).is_ok_and(|i| i > 0);
                if let Some((_, k)) = owner(t).filter(|(x, _)| *x == tenant)
                    && born_here
                {
                    extra.push((t, k));
                    sources.push(t);
                }
            }
        }
    }
    let split = !engine
        .split_states(Engine::unit_of_tenant(tenant))
        .is_empty();
    (extra, split)
}

/// Unit `unit` of tenant `from` renumbered for tenant `to` (a restore into
/// another tenant, SE1676): its own unit becomes `to`'s, shard `s` becomes
/// `to`'s shard `s`, partition group `g` becomes `to`'s group `g`.
///
/// # Errors
/// The unit isn't one of `from`'s, or `to` is too large to have shard
/// units.
pub fn renumber(unit: u64, from: u64, to: u64) -> Result<u64> {
    if unit == Engine::unit_of_tenant(from).0 {
        return Ok(Engine::unit_of_tenant(to).0);
    }
    match owner(UnitId(unit)) {
        Some((t, Extra::Shard(s))) if t == from => sprig_engine::shards::shard_unit(to, s)
            .map(|u| u.0)
            .ok_or_else(|| {
                SprigError::new(
                    SprigCode::AdminRequestInvalid,
                    format!(
                        "tenant {to}'s id is too large for shard units; restore into a smaller id"
                    ),
                )
            }),
        Some((t, Extra::Group(g))) if t == from => Ok(GROUP_UNIT | (to << 8) | u64::from(g & 0xff)),
        _ => Err(SprigError::internal(format!(
            "unit {unit} isn't one of tenant {from}'s"
        ))),
    }
}

/// Every unit of `tenant` on `engine`: its own first, then its shard units
/// and partition groups in id order (SE1676).
#[must_use]
pub fn units_of(engine: &Engine, tenant: u64) -> Vec<UnitId> {
    let mut extra: Vec<UnitId> = beyond_own(engine, tenant)
        .0
        .into_iter()
        .map(|(u, _)| u)
        .collect();
    extra.sort_unstable();
    extra.dedup();
    let mut out = vec![Engine::unit_of_tenant(tenant)];
    out.extend(extra);
    out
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

/// Refuses a restore of `tenant` as of `moment_ms` that would lack units
/// (SE1676): a partition group a marker says carried records by then, or a
/// split's target unit a rebuilt split state names as cut over, that
/// neither the backup nor the archive holds (`covered`, the tenant's unit
/// ids the rebuild found). Backups taken before every unit was backed up
/// lack them.
///
/// # Errors
/// 39560, naming the missing units; or the storage failed reading the
/// markers.
pub fn refuse_uncovered(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    moment_ms: Option<u64>,
    covered: &[u64],
    cut_targets: &[u64],
) -> Result<()> {
    let moment = moment_ms.unwrap_or(u64::MAX);
    let mut missing: Vec<(UnitId, Extra)> = Vec::new();
    let mut note = |u: u64| {
        if !covered.contains(&u)
            && !missing.iter().any(|(m, _)| m.0 == u)
            && let Some((t, k)) = owner(UnitId(u))
            && t == tenant
        {
            missing.push((UnitId(u), k));
        }
    };
    for m in markers(target, key, tenant)? {
        if m.first_seen_ms.saturating_sub(MARKER_MARGIN_MS) <= moment {
            note(m.unit);
        }
    }
    for u in cut_targets {
        note(*u);
    }
    if missing.is_empty() {
        return Ok(());
    }
    Err(SprigError::new(
        SprigCode::BackupUnitsNotCovered,
        format!(
            "a restore of tenant {tenant} to that moment refused: it had {}, which its backup \
             and archive don't hold (a backup taken before every unit was backed up); choose a \
             moment covered by a later backup. See ER_SPRIG_BACKUP_UNITS_NOT_COVERED",
            describe(&missing, false)
        ),
    ))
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
        // Every unit of a tenant is archived, under its tenant (SE1677).
        assert!(crate::archive::is_tenant_unit(shard));
        assert!(crate::archive::is_tenant_unit(group));
        assert!(crate::archive::is_tenant_unit(UnitId(t)));
        assert_eq!(crate::archive::tenant_of(shard), t);
        assert_eq!(crate::archive::tenant_of(group), t);
        assert_eq!(
            renumber(shard.0, t, 9).unwrap(),
            sprig_engine::shards::shard_unit(9, 3).unwrap().0
        );
        assert_eq!(renumber(group.0, t, 9).unwrap(), GROUP_UNIT | (9 << 8) | 2);
        assert_eq!(renumber(t, t, 9).unwrap(), 9);
        assert!(renumber(group.0, t + 1, 9).is_err());
    }

    #[test]
    fn the_refusal_names_what_is_missing() {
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
        let m = describe(&x, true);
        for want in ["shard 2, shard 3", "1 partition group"] {
            assert!(m.contains(want), "{want}: {m}");
        }
        assert_eq!(describe(&[], true), "a table being split into shard units");
    }
}
