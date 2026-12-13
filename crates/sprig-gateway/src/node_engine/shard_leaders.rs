//! Where a sharded table's shard units are led (SE1600).
//!
//! `SPRIGDB_ENGINE_SHARD_LEADERS`:
//! - `home` (the default): every shard unit is led on its tenant's home,
//!   as SE584 built it;
//! - `spread`: shard `s` of tenant `t` prefers the tenant's voter at
//!   `(t + s) mod n`, the voters in id order: the same voters and
//!   descriptors, only the preferred leadership moves, as partition groups
//!   already spread (`preferred_leader`). Split shards are numbered one
//!   after another, so a table split four ways over three voters is led on
//!   all three. A shard keeps preferring the same voter while the tenant's
//!   voters don't change.
//!
//! Two exceptions keep the split machinery as it was: a shard that is the
//! source of a building split or merge, and a new shard not yet born (not
//! whole here), prefer the home, so jobs run where they always ran.
//!
//! **Damping.** Until M13's remote participant (S2) a write commits only
//! where every unit it writes is led, and a tenant's sessions run on the
//! node leading its own unit. A write into a shard led elsewhere asks for
//! the shard's leadership (SE142, and SE1600 for one-shard writes) and
//! retries; the spreading rule would then ask it back within a second. So a
//! node that led a spread shard it is preferred for, and lost it, waits
//! before asking for it again: [`DEFAULT_HOLD`] (10 s,
//! `SPRIGDB_ENGINE_SHARD_LEADER_HOLD_MS`, 0 = no damping), doubled for each
//! loss that follows the previous one within four holds, up to
//! [`MAX_HOLD`]. Written shards gather on the home while they are written;
//! read-mostly shards stay spread.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use sprig_engine::UnitId;
use sprig_engine::shards::{Phase, shard_of_unit};

/// How shard units choose their preferred leader.
pub const SHARD_LEADERS_VAR: &str = "SPRIGDB_ENGINE_SHARD_LEADERS";
/// How long a node waits before asking back a spread shard it lost, in
/// milliseconds (0: it asks at once).
pub const SHARD_LEADER_HOLD_VAR: &str = "SPRIGDB_ENGINE_SHARD_LEADER_HOLD_MS";
/// The first hold after a lost shard leadership.
pub const DEFAULT_HOLD: Duration = Duration::from_secs(10);
/// The longest hold (losses in a row double it up to this).
pub const MAX_HOLD: Duration = Duration::from_secs(160);
/// Hold records kept before old ones are dropped.
const MAX_RECORDS: usize = 100_000;

/// Where shard units are led.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardLeaders {
    /// On the tenant's home (SE584).
    Home,
    /// Spread over the tenant's voters (SE1600).
    Spread,
}

impl ShardLeaders {
    /// The setting's value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Home => "home",
            Self::Spread => "spread",
        }
    }
}

/// [`SHARD_LEADERS_VAR`]'s value: `spread` (any case) spreads; anything
/// else, or nothing, is `home`.
pub(super) fn mode_from(v: Option<&str>) -> ShardLeaders {
    match v.map(str::trim) {
        Some(s) if s.eq_ignore_ascii_case("spread") => ShardLeaders::Spread,
        _ => ShardLeaders::Home,
    }
}

/// This process's shard leader rule, read once.
#[must_use]
pub fn mode() -> ShardLeaders {
    static MODE: OnceLock<ShardLeaders> = OnceLock::new();
    *MODE.get_or_init(|| {
        let raw = std::env::var(SHARD_LEADERS_VAR).ok();
        let m = mode_from(raw.as_deref());
        if raw.as_deref().is_some_and(|v| {
            let v = v.trim();
            !v.is_empty() && !v.eq_ignore_ascii_case("home") && !v.eq_ignore_ascii_case("spread")
        }) {
            tracing::warn!(value = ?raw, "{SHARD_LEADERS_VAR} is neither `home` nor `spread`: shard units are led on their tenant's home");
        }
        if m == ShardLeaders::Spread {
            tracing::info!(
                hold_ms = u64::try_from(hold_base().as_millis()).unwrap_or(u64::MAX),
                "shard units' leaders spread over their tenant's voters (SE1600)"
            );
        }
        m
    })
}

/// [`SHARD_LEADER_HOLD_VAR`]'s value: milliseconds; not a number keeps
/// [`DEFAULT_HOLD`].
pub(super) fn hold_from(v: Option<&str>) -> Duration {
    v.and_then(|s| s.trim().parse::<u64>().ok())
        .map_or(DEFAULT_HOLD, Duration::from_millis)
}

fn hold_base() -> Duration {
    static HOLD: OnceLock<Duration> = OnceLock::new();
    *HOLD.get_or_init(|| hold_from(std::env::var(SHARD_LEADER_HOLD_VAR).ok().as_deref()))
}

/// The voter that should lead shard unit `unit` when shard leaders spread:
/// `voters` (sorted by id) at `(tenant + shard) mod n`. `None` for a unit
/// that isn't a shard's, or no voters.
pub(super) fn spread_leader(voters: &[u64], unit: u64) -> Option<u64> {
    let (tenant, shard) = shard_of_unit(UnitId(unit))?;
    let n = u64::try_from(voters.len()).ok().filter(|n| *n > 0)?;
    let at = (tenant % n + u64::from(shard) % n) % n;
    voters.get(usize::try_from(at).ok()?).copied()
}

/// Where a unit with a descriptor of its own marked `with_tenant` (a shard
/// of the tenant's queues, SE2390) is led, given `base`, the leader its
/// kind's rule chose, and `tenant`, its tenant's own unit's descriptor:
/// `base` when that node holds a copy of the tenant's unit (a voter or a
/// read copy), else one of `d`'s voters that does (spread over them, in id
/// order, as [`spread_leader`] spreads), else `base`. Its leader serves
/// clients that read the tenant's catalog (a queue's owner runs where its
/// unit is led), and a node without a copy of the tenant's unit can't load
/// it (39110): before, a queue shard moved to such a node refused every
/// publish while it was led there (SE2257). Partition groups keep their
/// own rule ([`crate::ops::groups::group_leader`]). An unmarked unit, or
/// no tenant descriptor known: `base`.
pub(crate) fn with_tenant_leader(
    d: &sprig_catalog::units::UnitDescriptor,
    tenant: Option<&sprig_catalog::units::UnitDescriptor>,
    base: Option<u64>,
) -> Option<u64> {
    let Some(t) = tenant.filter(|_| d.with_tenant) else {
        return base;
    };
    let holds = |n: &u64| t.voters.contains(n) || t.learners.contains(n);
    if base.is_some_and(|b| holds(&b)) {
        return base;
    }
    let mut able: Vec<u64> = d.voters.iter().copied().filter(|n| holds(n)).collect();
    if able.is_empty() {
        return base;
    }
    able.sort_unstable();
    spread_leader(&able, d.unit).or_else(|| able.first().copied())
}

/// Whether node `n` may take `d`'s leadership by [`with_tenant_leader`]'s
/// rule: any node for an unmarked unit; for a marked one, a node holding a
/// copy of the tenant's unit when one of `d`'s voters (other than
/// `leaving`) does. A move's hand-off asks this (SE2390).
pub(crate) fn may_lead_with_tenant(
    d: &sprig_catalog::units::UnitDescriptor,
    tenant: Option<&sprig_catalog::units::UnitDescriptor>,
    leaving: u64,
    n: u64,
) -> bool {
    let Some(t) = tenant.filter(|_| d.with_tenant) else {
        return true;
    };
    let holds = |n: u64| t.voters.contains(&n) || t.learners.contains(&n);
    holds(n) || !d.voters.iter().any(|v| *v != leaving && holds(*v))
}

/// Whether `unit` follows the spread rule now: shard leaders spread, it is
/// a shard's unit, whole here (born), and not the source of a building
/// split or merge.
pub(super) fn spreads(unit: u64) -> bool {
    if mode() != ShardLeaders::Spread || shard_of_unit(UnitId(unit)).is_none() {
        return false;
    }
    let Ok(e) = super::engine() else {
        return true;
    };
    let u = UnitId(unit);
    e.unit_whole(u) && e.split_state(u).is_none_or(|s| s.phase != Phase::Building)
}

/// Spread shard leaderships this node lost while preferred for them (each
/// starts a hold).
static LOSSES: AtomicU64 = AtomicU64::new(0);

/// How many spread shard leaderships this node lost while preferred for
/// them, since it started.
#[must_use]
pub fn losses() -> u64 {
    LOSSES.load(Ordering::Relaxed)
}

/// Per shard unit this node is preferred for: whether it led it when last
/// seen, and its hold.
#[derive(Debug, Default)]
pub(super) struct Holds {
    units: HashMap<u64, Hold>,
}

#[derive(Debug, Default, Clone, Copy)]
struct Hold {
    leading: bool,
    term: u64,
    lost_at: Option<Instant>,
    gap: Duration,
    until: Option<Instant>,
}

impl Holds {
    /// Whether this node, `unit`'s preferred leader, waits before asking
    /// for its leadership at `now`: it lost the unit's leadership less than
    /// a hold ago. A loss is seen as `leading` at the earlier call and not
    /// now, or, not leading, the unit's Raft `term` two or more above the
    /// earlier call's (the leadership came here and was taken again between
    /// two calls: each transfer is a new term). The first hold is `base`; a
    /// loss within four holds of the previous one doubles it, up to
    /// [`MAX_HOLD`]. `base` zero: never.
    pub(super) fn held(
        &mut self,
        unit: u64,
        leading: bool,
        term: u64,
        now: Instant,
        base: Duration,
    ) -> bool {
        if base.is_zero() {
            return false;
        }
        if self.units.len() >= MAX_RECORDS && !self.units.contains_key(&unit) {
            self.units
                .retain(|_, h| h.until.is_some_and(|u| now < u + MAX_HOLD * 4));
        }
        let h = self.units.entry(unit).or_default();
        let before = std::mem::replace(&mut h.term, term);
        if leading {
            h.leading = true;
            return false;
        }
        if h.leading || (before > 0 && term >= before + 2) {
            h.leading = false;
            h.gap = match h.lost_at {
                Some(t) if !h.gap.is_zero() && now.duration_since(t) < h.gap * 4 => {
                    (h.gap * 2).min(MAX_HOLD.max(base))
                }
                _ => base,
            };
            h.lost_at = Some(now);
            h.until = Some(now + h.gap);
            LOSSES.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                unit,
                hold_ms = u64::try_from(h.gap.as_millis()).unwrap_or(u64::MAX),
                "a spread shard's leadership moved off its preferred node: asked back after the hold"
            );
        }
        h.until.is_some_and(|u| now < u)
    }

    /// The hold left on `unit` at `now`, if any.
    pub(super) fn remaining(&self, unit: u64, now: Instant) -> Option<Duration> {
        self.units
            .get(&unit)
            .and_then(|h| h.until)
            .and_then(|u| u.checked_duration_since(now))
            .filter(|d| !d.is_zero())
    }
}

fn holds() -> std::sync::MutexGuard<'static, Holds> {
    static HOLDS: OnceLock<Mutex<Holds>> = OnceLock::new();
    HOLDS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// The preferred leader the leadership mover (`prefer_leaders`) acts on:
/// `preferred`, except that a spread shard this node (`me`) is preferred
/// for and lost the leadership of is left where it is until its hold ends
/// (`None`).
pub(super) fn for_mover(
    preferred: Option<u64>,
    me: u64,
    unit: u64,
    status: impl FnOnce() -> (bool, u64),
) -> Option<u64> {
    let p = preferred?;
    if p != me || !spreads(unit) {
        return Some(p);
    }
    let (leading, term) = status();
    let held = holds().held(unit, leading, term, Instant::now(), hold_base());
    (!held).then_some(p)
}

/// Asks for `unit`'s leadership to move to this node (a split or merge
/// started on the tenant's home for a shard led elsewhere). Nothing on a
/// node that doesn't replicate.
pub(crate) fn ask_leadership(unit: u64) {
    if let Some(r) = super::engine_raft()
        && let Err(e) = r.node().request_leadership(unit)
    {
        tracing::debug!(unit, error = %e, "could not ask for a shard's leadership");
    }
}

/// The hold left on `unit` here, in milliseconds (the units report).
pub(super) fn hold_left_ms(unit: u64) -> Option<u64> {
    holds()
        .remaining(unit, Instant::now())
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_engine::shards::shard_unit;

    #[test]
    fn the_switch() {
        assert_eq!(mode_from(None), ShardLeaders::Home);
        assert_eq!(mode_from(Some("home")), ShardLeaders::Home);
        assert_eq!(mode_from(Some(" Spread ")), ShardLeaders::Spread);
        assert_eq!(mode_from(Some("spread")), ShardLeaders::Spread);
        assert_eq!(
            mode_from(Some("spred")),
            ShardLeaders::Home,
            "unknown: home"
        );
        assert_eq!(mode_from(Some("")), ShardLeaders::Home);
        assert_eq!(hold_from(None), DEFAULT_HOLD);
        assert_eq!(hold_from(Some("2500")), Duration::from_millis(2500));
        assert_eq!(hold_from(Some("0")), Duration::ZERO);
        assert_eq!(hold_from(Some("soon")), DEFAULT_HOLD);
    }

    fn unit(t: u64, s: u32) -> u64 {
        shard_unit(t, s).unwrap().0
    }

    #[test]
    fn a_split_tables_shards_spread_over_every_voter() {
        let voters = [1, 2, 3];
        for tenant in [45_000_000_000u64, 45_000_000_001, 7, 8, 9] {
            // A table split four ways: shards 2..=5, one after another.
            let leads: Vec<u64> = (2..=5)
                .map(|s| spread_leader(&voters, unit(tenant, s)).unwrap())
                .collect();
            let distinct: std::collections::BTreeSet<u64> = leads.iter().copied().collect();
            assert_eq!(distinct.len(), 3, "tenant {tenant}: {leads:?}");
            // Balanced: no voter leads more than one more than another.
            let per: Vec<usize> = voters
                .iter()
                .map(|v| leads.iter().filter(|l| *l == v).count())
                .collect();
            assert!(
                per.iter().max().unwrap() - per.iter().min().unwrap() <= 1,
                "tenant {tenant}: {per:?}"
            );
        }
        // Many shards: as even as the count allows.
        let leads: Vec<u64> = (2..302)
            .map(|s| spread_leader(&voters, unit(7, s)).unwrap())
            .collect();
        for v in voters {
            assert_eq!(leads.iter().filter(|l| **l == v).count(), 100);
        }
        // Five voters, a table split five ways: one each.
        let five = [10, 20, 30, 40, 50];
        let leads: std::collections::BTreeSet<u64> = (2..=6)
            .map(|s| spread_leader(&five, unit(3, s)).unwrap())
            .collect();
        assert_eq!(leads.len(), 5);
    }

    #[test]
    fn the_rule_is_stable_and_only_for_shards() {
        let voters = [1, 2, 3];
        let a = spread_leader(&voters, unit(11, 4));
        // The same shard, the same voters: the same node, every time.
        for _ in 0..10 {
            assert_eq!(spread_leader(&voters, unit(11, 4)), a);
        }
        // (11 + 4) mod 3 = 0: the first voter by id.
        assert_eq!(a, Some(1));
        // A shard's choice depends only on its own number and the voters:
        // another split adding shards 6..=9 moves none of 2..=5.
        let before: Vec<_> = (2..=5)
            .map(|s| spread_leader(&voters, unit(11, s)))
            .collect();
        let _more: Vec<_> = (6..=9)
            .map(|s| spread_leader(&voters, unit(11, s)))
            .collect();
        let after: Vec<_> = (2..=5)
            .map(|s| spread_leader(&voters, unit(11, s)))
            .collect();
        assert_eq!(before, after);
        // A tenant's own unit and partition groups aren't shards.
        assert_eq!(spread_leader(&voters, 11), None);
        assert_eq!(
            spread_leader(&voters, sprig_streams::seg::group_unit(11, 1)),
            None
        );
        assert_eq!(spread_leader(&[], unit(11, 4)), None);
        // With the default `home`, nothing spreads (the process here has no
        // SPRIGDB_ENGINE_SHARD_LEADERS).
        if std::env::var(SHARD_LEADERS_VAR).is_err() {
            assert_eq!(mode(), ShardLeaders::Home);
            assert!(!spreads(unit(11, 4)));
            assert_eq!(for_mover(Some(1), 1, unit(11, 4), || (false, 1)), Some(1));
        }
    }

    #[test]
    fn a_lost_shard_is_asked_back_after_its_hold() {
        let base = Duration::from_secs(10);
        let t0 = Instant::now();
        let s = |x: u64| t0 + Duration::from_secs(x);
        let mut h = Holds::default();
        // Never led here yet: asked for at once (the first spreading).
        assert!(!h.held(5, false, 1, s(0), base));
        assert!(!h.held(5, false, 1, s(1), base));
        // Led (a new term), then lost (a write on the home pulled it,
        // SE142; another term): held 10 s.
        assert!(!h.held(5, true, 2, s(2), base));
        assert!(h.held(5, false, 3, s(3), base));
        assert_eq!(h.remaining(5, s(3)), Some(base));
        assert_eq!(h.remaining(5, s(4)), Some(Duration::from_secs(9)));
        assert!(h.held(5, false, 3, s(12), base));
        assert!(
            !h.held(5, false, 3, s(13), base),
            "asked back after the hold"
        );
        // Taken here and pulled away again between two calls (two terms
        // on, never seen leading): a loss all the same; the hold doubles.
        assert!(h.held(5, false, 5, s(14), base));
        assert!(h.held(5, false, 5, s(33), base));
        assert!(!h.held(5, false, 5, s(34), base), "20 s");
        // One term on without this node leading (an election elsewhere,
        // a failed ask): no loss.
        assert!(!h.held(5, false, 6, s(35), base));
        // Led and lost again soon: 40 s.
        assert!(!h.held(5, true, 7, s(36), base));
        assert!(h.held(5, false, 8, s(37), base));
        assert!(h.held(5, false, 8, s(76), base));
        assert!(!h.held(5, false, 8, s(77), base), "40 s");
        // ... up to the cap.
        let (mut t, mut term) = (78, 8);
        for _ in 0..10 {
            term += 1;
            assert!(!h.held(5, true, term, s(t), base));
            term += 1;
            assert!(h.held(5, false, term, s(t + 1), base));
            t += 1 + MAX_HOLD.as_secs();
            assert!(!h.held(5, false, term, s(t), base));
        }
        assert_eq!(h.remaining(5, s(t)), None);
        // A loss long after the last one starts from the first hold again.
        term += 1;
        assert!(!h.held(5, true, term, s(t + 1), base));
        let later = t + 1 + 4 * MAX_HOLD.as_secs() + 1;
        term += 1;
        assert!(h.held(5, false, term, s(later), base));
        assert_eq!(
            h.remaining(5, s(later)),
            Some(base),
            "back to the first hold"
        );
        // Units are held apart.
        assert!(!h.held(6, false, 1, s(later), base));
        // No damping: never held.
        let mut h = Holds::default();
        assert!(!h.held(5, true, 1, s(0), Duration::ZERO));
        assert!(!h.held(5, false, 2, s(1), Duration::ZERO));
    }

    fn desc(unit: u64, voters: &[u64], learners: &[u64]) -> sprig_catalog::units::UnitDescriptor {
        sprig_catalog::units::UnitDescriptor {
            tenant: 23_000_000_000,
            unit,
            voters: voters.to_vec(),
            learners: learners.to_vec(),
            home: voters[0],
            ..Default::default()
        }
    }

    /// SE2390 (SE2257's case): tenant 23,000,000,000 on [1, 2, 3]; its
    /// queue shard 3, placed on its own, moved off node 2 to node 4, which
    /// holds no copy of the tenant's unit. Spread over the shard's voters it
    /// would be led on node 4, which can't load the tenant's catalog; marked
    /// `with_tenant`, it is led on a voter that holds one.
    #[test]
    fn a_queue_shard_moved_off_the_tenants_copies_is_led_where_one_is() {
        let t = 23_000_000_000;
        let tenant = desc(t, &[1, 2, 3], &[]);
        let mut shard = desc(unit(t, 3), &[1, 3, 4], &[]);
        let spread = spread_leader(&[1, 3, 4], shard.unit);
        assert_eq!(
            spread,
            Some(4),
            "the spread rule's choice: the node without a copy"
        );
        // Unmarked (an SQL table's shard): the spread rule stands.
        assert_eq!(with_tenant_leader(&shard, Some(&tenant), spread), Some(4));
        shard.with_tenant = true;
        let led = with_tenant_leader(&shard, Some(&tenant), spread);
        assert!(led.is_some_and(|n| tenant.holds(n)), "{led:?}");
        assert_eq!(led, spread_leader(&[1, 3], shard.unit));
        // The home rule's choice (node 4 made home by the move) too.
        assert!(
            with_tenant_leader(&shard, Some(&tenant), Some(4)).is_some_and(|n| n == 1 || n == 3)
        );
        // A choice that holds a copy stands.
        assert_eq!(with_tenant_leader(&shard, Some(&tenant), Some(3)), Some(3));
        // A read copy of the tenant on node 4 counts, as a voter does.
        let with_copy = desc(t, &[1, 2, 3], &[4]);
        assert_eq!(
            with_tenant_leader(&shard, Some(&with_copy), spread),
            Some(4)
        );
        // No voter holds a copy, or no tenant descriptor known: as before.
        let far = sprig_catalog::units::UnitDescriptor {
            with_tenant: true,
            ..desc(unit(t, 3), &[4, 5, 6], &[])
        };
        assert_eq!(with_tenant_leader(&far, Some(&tenant), Some(5)), Some(5));
        assert_eq!(with_tenant_leader(&shard, None, spread), Some(4));
    }

    /// SE2390: a move of a marked shard hands its leadership only to a node
    /// with a copy of the tenant's unit while another voter has one.
    #[test]
    fn a_queue_shards_move_hands_its_leadership_where_the_tenant_is() {
        let t = 23_000_000_000;
        let tenant = desc(t, &[1, 2, 3], &[]);
        let mut shard = desc(unit(t, 3), &[1, 2, 3], &[]);
        // Unmarked: anyone.
        assert!(may_lead_with_tenant(&shard, Some(&tenant), 2, 4));
        shard.with_tenant = true;
        assert!(!may_lead_with_tenant(&shard, Some(&tenant), 2, 4));
        assert!(may_lead_with_tenant(&shard, Some(&tenant), 2, 3));
        // Only the leaving voter holds a copy: the target may lead.
        let lone = sprig_catalog::units::UnitDescriptor {
            with_tenant: true,
            ..desc(unit(t, 3), &[2, 5, 6], &[])
        };
        assert!(may_lead_with_tenant(&lone, Some(&tenant), 2, 4));
        assert!(may_lead_with_tenant(&shard, None, 2, 4));
    }
}
