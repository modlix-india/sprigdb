//! Index memory that follows the node's load: no
//! fixed share and no cap per tenant. An index's only copy is on disk;
//! what it holds in memory is a cache that it takes from the node and
//! gives back.
//!
//! - **The seam** to the node's memory governor (the engine's, which owns
//!   every pool): [`IndexMemory`], where an index asks for memory and gives
//!   it back with a [`Priority`] (hot blocks are taken back first, compressed
//!   vectors last), and [`Elastic`], what the governor may take back from an
//!   index (shrink its cache, page its links out). [`Unmetered`] grants
//!   everything (no governor yet).
//! - **[`Governor`]** here is a stand-in with the same policy, for tests,
//!   the benchmarks and the memory-capped runs until the node's governor
//!   exists; the engine doesn't use it.
//!
//! The stand-in's policy:
//!
//! ```text
//! room := available − reserve          reserve = max(15% of the node, 512 MB)
//! room < 0   shed, until room ≥ 0:  1. page caches shrink (largest first, to a floor)
//!                                   2. resident graphs go paged (largest first)
//! room > m   grow, a step per tick:  1. one paged graph that wants it goes resident
//!                                   2. page caches may grow into half the room left
//! request(b) hot blocks: yes while room ≥ b; links and compressed vectors: yes
//!            after shedding others if needed
//! ```
//!
//! - **Available memory** is the smaller of the system's (`MemAvailable` in
//!   `/proc/meminfo`) and the process's cgroup's (cgroup v2: its own and
//!   every parent's `memory.max` less what the processes hold,
//!   `memory.current` minus the page cache, `file`, which the kernel
//!   reclaims first). Where neither can be read (not Linux),
//!   [`Governor::tick`] does nothing and every request is granted.
//! - **Members** are indexes that implement [`Elastic`]; the governor holds
//!   them weakly, so a dropped index leaves on its own.

use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

/// Share of the node's memory kept free, percent.
pub const RESERVE_PCT: u64 = 15;
/// ... and never less than this.
pub const RESERVE_MIN: u64 = 512 << 20;
/// How often the background thread looks.
pub const TICK: Duration = Duration::from_millis(500);

/// The node's memory as the process sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Memory {
    /// Bytes the process may use in all (the tightest limit).
    pub total: u64,
    /// Bytes it may still take without pressure.
    pub available: u64,
}

fn read(path: &str) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

fn meminfo_field(s: &str, name: &str) -> Option<u64> {
    s.lines()
        .find(|l| l.starts_with(name))?
        .split_whitespace()
        .nth(1)?
        .parse::<u64>()
        .ok()
        .map(|kb| kb * 1024)
}

fn stat_field(s: &str, name: &str) -> Option<u64> {
    s.lines().find_map(|l| {
        let mut it = l.split_whitespace();
        (it.next()? == name).then(|| it.next()?.parse().ok())?
    })
}

/// The memory the process's cgroup (v2) and its parents still allow:
/// `(limit, available)` of the tightest one with a limit.
fn cgroup_memory() -> Option<(u64, u64)> {
    let cg = read("/proc/self/cgroup")?;
    let rel = cg
        .lines()
        .find_map(|l| l.strip_prefix("0::"))?
        .trim()
        .to_string();
    let mut best: Option<(u64, u64)> = None;
    let mut path = rel.as_str();
    loop {
        let dir = format!("/sys/fs/cgroup{path}");
        if let (Some(max), Some(cur)) = (
            read(&format!("{dir}/memory.max")),
            read(&format!("{dir}/memory.current")),
        ) && let (Ok(max), Ok(cur)) = (max.trim().parse::<u64>(), cur.trim().parse::<u64>())
        {
            // The page cache (`file`) is the kernel's to reclaim before the
            // limit bites: what the process holds is the rest.
            let file = read(&format!("{dir}/memory.stat"))
                .and_then(|s| stat_field(&s, "file"))
                .unwrap_or(0);
            let working = cur.saturating_sub(file);
            let avail = max.saturating_sub(working);
            if best.is_none_or(|(_, a)| avail < a) {
                best = Some((max, avail));
            }
        }
        if path.is_empty() || path == "/" {
            break;
        }
        path = match path.rfind('/') {
            Some(0) => "/",
            Some(i) => &path[..i],
            None => break,
        };
    }
    best
}

/// The node's memory now; `None` where the system doesn't say.
#[must_use]
pub fn probe() -> Option<Memory> {
    let mi = read("/proc/meminfo")?;
    let (mut total, mut available) = (
        meminfo_field(&mi, "MemTotal:")?,
        meminfo_field(&mi, "MemAvailable:")?,
    );
    if let Some((limit, avail)) = cgroup_memory() {
        total = total.min(limit);
        available = available.min(avail);
    }
    Some(Memory { total, available })
}

/// The current resident set of this process, and its peak, bytes
/// (`/proc/self/status`); `None` elsewhere.
#[must_use]
pub fn rss() -> Option<(u64, u64)> {
    let s = read("/proc/self/status")?;
    Some((meminfo_field(&s, "VmRSS:")?, meminfo_field(&s, "VmHWM:")?))
}

/// What memory is for, in the order it is taken back under pressure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    /// Cached node blocks (reads from disk replace them).
    HotBlocks,
    /// A graph's links held in memory (the walk then reads them from disk).
    Links,
    /// Compressed vectors and the key index: what a search needs at least.
    Compressed,
}

/// Where an index takes its memory from: the node's governor.
pub trait IndexMemory: Send + Sync + std::fmt::Debug {
    /// Asks for `bytes` more for `prio`; `false`: not now (the index then
    /// does without: evicts, stays paged).
    fn request(&self, bytes: u64, prio: Priority) -> bool;
    /// Gives `bytes` of `prio` back.
    fn release(&self, bytes: u64, prio: Priority);
}

/// Grants everything (no governor).
#[derive(Debug, Default, Clone, Copy)]
pub struct Unmetered;

impl IndexMemory for Unmetered {
    fn request(&self, _bytes: u64, _prio: Priority) -> bool {
        true
    }

    fn release(&self, _bytes: u64, _prio: Priority) {}
}

/// What an index holds that it could give back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    /// Bytes its page cache holds now.
    pub cache: u64,
    /// The cache's present limit.
    pub cache_cap: u64,
    /// The smallest cache it keeps.
    pub cache_floor: u64,
    /// The most cache that could be used (the file's size).
    pub cache_max: u64,
    /// Bytes going paged would give back (0 when paged).
    pub resident: u64,
    /// Bytes going resident would take (0 when resident or not possible).
    pub promote: u64,
    /// Blocks found in the cache so far (cumulative).
    pub hits: u64,
    /// Blocks read from disk so far (cumulative).
    pub misses: u64,
    /// Bytes read from disk on misses so far (cumulative).
    pub read_bytes: u64,
}

/// An index whose memory can grow and shrink with the node's load.
pub trait Elastic: Send + Sync {
    /// For logs.
    fn label(&self) -> String;
    /// What it holds now.
    fn usage(&self) -> Usage;
    /// Sets its page cache's limit (dropping pages past it at once).
    fn set_cache(&self, bytes: u64);
    /// Goes resident (`true`) or paged; whether it changed.
    fn set_resident(&self, on: bool) -> bool;
}

/// What one [`Governor::tick`] did, for logs and tests.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Actions {
    /// `(label, old limit, new limit)` of caches shrunk.
    pub shrunk: Vec<(String, u64, u64)>,
    /// Labels of indexes that went paged.
    pub paged: Vec<String>,
    /// Labels of indexes that went resident.
    pub promoted: Vec<String>,
    /// `(label, new limit)` of caches allowed to grow.
    pub grown: Vec<(String, u64)>,
    /// Room left after the tick (negative: still short).
    pub room: i64,
}

type Probe = Box<dyn Fn() -> Option<Memory> + Send + Sync>;

/// The node's index memory governor.
pub struct Governor {
    members: Mutex<Vec<Weak<dyn Elastic>>>,
    probe: Probe,
    reserve_pct: u64,
    reserve_min: u64,
    started: OnceLock<()>,
}

impl std::fmt::Debug for Governor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Governor")
            .field("reserve_pct", &self.reserve_pct)
            .field("reserve_min", &self.reserve_min)
            .finish_non_exhaustive()
    }
}

impl Governor {
    /// A governor reading the node's memory through `probe`.
    #[must_use]
    pub fn new(probe: Probe, reserve_pct: u64, reserve_min: u64) -> Self {
        Self {
            members: Mutex::new(Vec::new()),
            probe,
            reserve_pct,
            reserve_min,
            started: OnceLock::new(),
        }
    }

    /// The process's governor (the real probe, a thread ticking every
    /// [`TICK`] once a member joins).
    pub fn global() -> &'static Arc<Self> {
        static G: OnceLock<Arc<Governor>> = OnceLock::new();
        G.get_or_init(|| Arc::new(Self::new(Box::new(probe), RESERVE_PCT, RESERVE_MIN)))
    }

    /// Adds an index.
    pub fn join(&self, m: Weak<dyn Elastic>) {
        let mut v = self.members.lock().unwrap_or_else(PoisonError::into_inner);
        v.retain(|w| w.strong_count() > 0);
        v.push(m);
    }

    /// Starts the background thread (once).
    pub fn run(self: &Arc<Self>) {
        let me = Arc::downgrade(self);
        self.started.get_or_init(|| {
            let _ = std::thread::Builder::new()
                .name("sprig-vector-memory".into())
                .spawn(move || {
                    while let Some(g) = me.upgrade() {
                        let a = g.tick();
                        if !a.paged.is_empty() || !a.promoted.is_empty() {
                            tracing::info!(paged = ?a.paged, resident = ?a.promoted, room_mb = a.room >> 20, "vector index memory follows the node's load");
                        }
                        drop(g);
                        std::thread::sleep(TICK);
                    }
                });
        });
    }

    fn live(&self) -> Vec<Arc<dyn Elastic>> {
        let mut v = self.members.lock().unwrap_or_else(PoisonError::into_inner);
        v.retain(|w| w.strong_count() > 0);
        v.iter().filter_map(Weak::upgrade).collect()
    }

    /// The memory kept free on a node of `total` bytes.
    #[must_use]
    pub fn reserve(&self, total: u64) -> u64 {
        (total * self.reserve_pct / 100).max(self.reserve_min.min(total / 2))
    }

    /// Bytes free beyond the reserve now (negative: short); `None` when the
    /// system doesn't say.
    #[must_use]
    pub fn room(&self) -> Option<i64> {
        let m = (self.probe)()?;
        Some(m.available.cast_signed() - self.reserve(m.total).cast_signed())
    }

    /// One look at the node: sheds when short, grows when there is room.
    pub fn tick(&self) -> Actions {
        let mut a = Actions::default();
        let Some(room) = self.room() else {
            return a;
        };
        let members = self.live();
        if room < 0 {
            a.room = Self::shed(&members, room.unsigned_abs(), &mut a);
            return a;
        }
        let margin = (self.reserve_min / 4).cast_signed();
        let mut left = room - margin;
        if left <= 0 {
            a.room = room;
            return a;
        }
        // 1. One graph back in memory, the smallest that fits half the room.
        let mut want: Vec<(u64, &Arc<dyn Elastic>)> = members
            .iter()
            .map(|m| (m.usage().promote, m))
            .filter(|(b, _)| *b > 0 && (*b).cast_signed() < left / 2)
            .collect();
        want.sort_by_key(|x| x.0);
        if let Some((b, m)) = want.first()
            && m.set_resident(true)
        {
            a.promoted.push(m.label());
            left -= (*b).cast_signed();
        }
        // 2. Caches may take half of what is left, shared evenly.
        let caches: Vec<(&Arc<dyn Elastic>, Usage)> = members
            .iter()
            .map(|m| (m, m.usage()))
            .filter(|(_, u)| u.cache_max > u.cache_cap)
            .collect();
        if !caches.is_empty() && left > 0 {
            let share = (left as u64 / 2) / caches.len() as u64;
            for (m, u) in caches {
                // Grow only a cache that is near its limit (it would use it).
                if u.cache + u.cache_cap / 8 >= u.cache_cap {
                    let to = (u.cache_cap + share).min(u.cache_max);
                    if to > u.cache_cap {
                        m.set_cache(to);
                        a.grown.push((m.label(), to));
                    }
                }
            }
        }
        a.room = left;
        a
    }

    /// Gives back at least `need` bytes if it can; returns the room left
    /// (negative: still short).
    fn shed(members: &[Arc<dyn Elastic>], need: u64, a: &mut Actions) -> i64 {
        let mut got = 0u64;
        // 1. Page caches, largest first, down to their floors.
        let mut cs: Vec<(&Arc<dyn Elastic>, Usage)> =
            members.iter().map(|m| (m, m.usage())).collect();
        cs.sort_by_key(|x| std::cmp::Reverse(x.1.cache.max(x.1.cache_cap)));
        for (m, u) in &cs {
            if got >= need {
                break;
            }
            let to = u
                .cache
                .saturating_sub(need - got)
                .max(u.cache_floor)
                .min(u.cache_cap);
            if to < u.cache_cap {
                m.set_cache(to);
                a.shrunk.push((m.label(), u.cache_cap, to));
                got += u.cache.saturating_sub(to);
            }
        }
        // 2. Resident graphs go paged, largest first.
        if got < need {
            let mut rs: Vec<(u64, &Arc<dyn Elastic>)> = members
                .iter()
                .map(|m| (m.usage().resident, m))
                .filter(|x| x.0 > 0)
                .collect();
            rs.sort_by_key(|x| std::cmp::Reverse(x.0));
            for (b, m) in rs {
                if got >= need {
                    break;
                }
                if m.set_resident(false) {
                    a.paged.push(m.label());
                    got += b;
                }
            }
        }
        got.cast_signed() - need.cast_signed()
    }

    /// Whether `bytes` more may be taken now (shedding others first if the
    /// node is short); `true` where the system doesn't say.
    pub fn admit(&self, bytes: u64) -> bool {
        let Some(room) = self.room() else {
            return true;
        };
        if room >= bytes.cast_signed() {
            return true;
        }
        let members = self.live();
        let mut a = Actions::default();
        let short = (bytes.cast_signed() - room).unsigned_abs();
        Self::shed(&members, short, &mut a) >= 0
    }
}

impl IndexMemory for Governor {
    fn request(&self, bytes: u64, prio: Priority) -> bool {
        match prio {
            // A cache grows only into room nobody else needs.
            Priority::HotBlocks => self.room().is_none_or(|r| r >= bytes.cast_signed()),
            Priority::Links | Priority::Compressed => self.admit(bytes),
        }
    }

    // The stand-in reads the node's memory itself; nothing to count.
    fn release(&self, _bytes: u64, _prio: Priority) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    /// A fake index: a cache and an optional resident part, both counted
    /// in the fake node's use.
    struct Fake {
        name: &'static str,
        used: Arc<AtomicU64>,
        cache: AtomicU64,
        cap: AtomicU64,
        resident: AtomicBool,
        links: u64,
    }

    impl Elastic for Fake {
        fn label(&self) -> String {
            self.name.into()
        }
        fn usage(&self) -> Usage {
            let r = self.resident.load(Ordering::SeqCst);
            Usage {
                cache: self.cache.load(Ordering::SeqCst),
                cache_cap: self.cap.load(Ordering::SeqCst),
                cache_floor: 10,
                cache_max: 1_000,
                resident: if r { self.links } else { 0 },
                promote: if r { 0 } else { self.links },
                ..Usage::default()
            }
        }
        fn set_cache(&self, b: u64) {
            self.cap.store(b, Ordering::SeqCst);
            let c = self.cache.load(Ordering::SeqCst);
            if c > b {
                self.cache.store(b, Ordering::SeqCst);
                self.used.fetch_sub(c - b, Ordering::SeqCst);
            }
        }
        fn set_resident(&self, on: bool) -> bool {
            if self.resident.swap(on, Ordering::SeqCst) == on {
                return false;
            }
            if on {
                self.used.fetch_add(self.links, Ordering::SeqCst);
            } else {
                self.used.fetch_sub(self.links, Ordering::SeqCst);
            }
            true
        }
    }

    fn fake(name: &'static str, used: &Arc<AtomicU64>, cache: u64, links: u64) -> Arc<Fake> {
        used.fetch_add(cache + links, Ordering::SeqCst);
        Arc::new(Fake {
            name,
            used: Arc::clone(used),
            cache: AtomicU64::new(cache),
            cap: AtomicU64::new(cache),
            resident: AtomicBool::new(true),
            links,
        })
    }

    #[test]
    fn sheds_caches_first_then_goes_paged_then_grows_back() {
        // A node of 10,000 bytes: reserve 15% = 1,500 (the minimum is 100 here).
        let used = Arc::new(AtomicU64::new(0));
        let other = Arc::new(AtomicU64::new(0));
        let (u2, o2) = (Arc::clone(&used), Arc::clone(&other));
        let g = Governor::new(
            Box::new(move || {
                let u = u2.load(Ordering::SeqCst) + o2.load(Ordering::SeqCst);
                Some(Memory {
                    total: 10_000,
                    available: 10_000u64.saturating_sub(u),
                })
            }),
            15,
            100,
        );
        let a = fake("a", &used, 600, 2_000);
        let b = fake("b", &used, 300, 1_000);
        g.join(Arc::downgrade(&(Arc::clone(&a) as Arc<dyn Elastic>)));
        g.join(Arc::downgrade(&(Arc::clone(&b) as Arc<dyn Elastic>)));
        // 3,900 used: plenty of room, nothing shed.
        let t = g.tick();
        assert!(t.shrunk.is_empty() && t.paged.is_empty());
        // Something else takes 4,800: 8,700 used, 1,300 available, short by 200.
        other.store(4_800, Ordering::SeqCst);
        let t = g.tick();
        assert!(t.paged.is_empty(), "{t:?}");
        assert_eq!(
            t.shrunk.first().map(|x| x.0.as_str()),
            Some("a"),
            "the largest cache first: {t:?}"
        );
        assert!(t.room >= 0, "{t:?}");
        // Short by much more than the caches hold: caches to their floors, then
        // the largest resident graph goes paged.
        other.store(7_000, Ordering::SeqCst);
        let t = g.tick();
        assert_eq!(t.paged, vec!["a".to_string()], "{t:?}");
        assert!(a.cap.load(Ordering::SeqCst) <= 10 && b.cap.load(Ordering::SeqCst) <= 10);
        assert!(b.resident.load(Ordering::SeqCst));
        // The load goes away: "a" comes back once it fits half the room.
        other.store(0, Ordering::SeqCst);
        let t = g.tick();
        assert_eq!(t.promoted, vec!["a".to_string()], "{t:?}");
        // admit: a new allocation sheds others first, and fails only past everything.
        other.store(5_500, Ordering::SeqCst);
        assert!(g.admit(100));
        assert!(!g.admit(9_000));
    }

    #[test]
    fn parses_meminfo_and_cgroup_stat() {
        let mi = "MemTotal:       16000000 kB\nMemFree: 1 kB\nMemAvailable:    8000000 kB\n";
        assert_eq!(meminfo_field(mi, "MemTotal:"), Some(16_000_000 * 1024));
        assert_eq!(meminfo_field(mi, "MemAvailable:"), Some(8_000_000 * 1024));
        let st = "anon 100\nfile 50\ninactive_file 30\nactive_file 20\n";
        assert_eq!(stat_field(st, "inactive_file"), Some(30));
        assert_eq!(stat_field(st, "nothing"), None);
        // On Linux the real probe answers; elsewhere it is None.
        if cfg!(target_os = "linux") {
            let m = probe().unwrap();
            assert!(m.available <= m.total && m.total > 0);
        }
    }
}
