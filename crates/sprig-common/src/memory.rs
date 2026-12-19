//! Process memory: the memory limit of the process's cgroup, and the
//! platform allocator's free memory given back to the system.
//!
//! Rust code allocates with mimalloc (the `sprigdb` binary's global
//! allocator), but RocksDB's C++ code allocates with the platform's
//! `malloc`: on Linux, glibc's. Its block cache and memtables churn small
//! blocks from many threads, each thread on one of glibc's arenas (up to
//! eight per core), and glibc returns an arena's free memory to the system
//! only from the arena's top. Measured on the build VM (SE680): after a
//! bulk load with eight index builds, glibc held 756 MB from the system
//! with 280 MB in use (the engine's cache and memtables); one minute of
//! sysbench `read_only` later the process held 1.4 GB outside mimalloc
//! with a 512 MiB engine budget. That is how OCI's 4 GiB leader reached
//! the cap. [`start_trimmer`] gives that free memory back (`malloc_trim`)
//! only when the process's RSS nears its memory limit and there is enough
//! of it to matter (SE680, SE825), and never soon after a slow trim: a trim
//! walks every arena under its lock, and on OCI's 4 GiB leader trims took
//! up to 2.4 s, during which the node's other threads stalled and the node
//! lost its leadership (SE825). Memory given back is also faulted in again
//! by the next allocations, which costs a loaded node.

use std::path::{Path, PathBuf};
use std::time::Duration;

/// The memory limit of this process's cgroup in bytes: the lowest
/// `memory.max` (cgroup v2) on its path from its own cgroup up to the root,
/// or cgroup v1's `memory.limit_in_bytes`. `None`: no limit, or not Linux.
///
/// The process's own cgroup is read from `/proc/self/cgroup`: a process
/// started under `systemd-run -p MemoryMax=...` or in a Kubernetes pod sits
/// below the root of `/sys/fs/cgroup`, whose own `memory.max` (if any)
/// isn't the one that applies.
#[must_use]
pub fn cgroup_limit() -> Option<u64> {
    let own = std::fs::read_to_string("/proc/self/cgroup").ok();
    cgroup_limit_from(Path::new("/sys/fs/cgroup"), own.as_deref())
}

/// [`cgroup_limit`] with the cgroup tree under `root` and `/proc/self/cgroup`'s
/// text `own`.
#[must_use]
pub fn cgroup_limit_from(root: &Path, own: Option<&str>) -> Option<u64> {
    let read = |p: PathBuf| -> Option<u64> {
        let raw = std::fs::read_to_string(p).ok()?;
        let v: u64 = raw.trim().parse().ok()?;
        // v1 says "no limit" with a huge number rounded to the page size.
        (v < 1 << 60).then_some(v)
    };
    // cgroup v2: the line "0::/path".
    let v2 = own
        .and_then(|t| t.lines().find_map(|l| l.strip_prefix("0::")))
        .map(str::trim);
    if let Some(path) = v2 {
        let mut lowest: Option<u64> = None;
        let mut dir = root.join(path.trim_start_matches('/'));
        loop {
            if let Some(v) = read(dir.join("memory.max")) {
                lowest = Some(lowest.map_or(v, |l| l.min(v)));
            }
            if dir == root || !dir.pop() || !dir.starts_with(root) {
                break;
            }
        }
        if lowest.is_some() {
            return lowest;
        }
    }
    // cgroup v1 (its memory hierarchy's own path), or a namespace whose
    // root is the process's cgroup.
    let v1 = own.and_then(|t| {
        t.lines().find_map(|l| {
            let mut f = l.splitn(3, ':');
            let (_, ctrl, path) = (f.next()?, f.next()?, f.next()?);
            ctrl.split(',').any(|c| c == "memory").then(|| path.trim())
        })
    });
    if let Some(path) = v1
        && let Some(v) = read(
            root.join("memory")
                .join(path.trim_start_matches('/'))
                .join("memory.limit_in_bytes"),
        )
    {
        return Some(v);
    }
    read(root.join("memory.max")).or_else(|| read(root.join("memory/memory.limit_in_bytes")))
}

/// What the platform allocator holds, in bytes (glibc only; `None`
/// elsewhere).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MallocStats {
    /// In use by the program (glibc's `uordblks` plus `hblkhd`).
    pub in_use: u64,
    /// Free inside the arenas, held from the system (`fordblks`).
    pub free: u64,
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod glibc {
    /// glibc's `struct mallinfo2` (glibc 2.33 and later).
    #[repr(C)]
    #[derive(Default)]
    pub(super) struct MallInfo2 {
        pub(super) arena: usize,
        pub(super) ordblks: usize,
        pub(super) smblks: usize,
        pub(super) hblks: usize,
        pub(super) hblkhd: usize,
        pub(super) usmblks: usize,
        pub(super) fsmblks: usize,
        pub(super) uordblks: usize,
        pub(super) fordblks: usize,
        pub(super) keepcost: usize,
    }

    // SAFETY: these are glibc's own functions with these exact C
    // signatures (malloc.h, glibc 2.33 and later; sys/prctl.h); the binary
    // links glibc.
    #[allow(unsafe_code)]
    unsafe extern "C" {
        pub(super) fn mallinfo2() -> MallInfo2;
        pub(super) fn malloc_trim(pad: usize) -> i32;
        pub(super) fn prctl(option: i32, ...) -> i32;
    }

    /// `PR_SET_THP_DISABLE` (linux/prctl.h).
    pub(super) const PR_SET_THP_DISABLE: i32 = 41;
}

/// Turns transparent huge pages off for this process (Linux,
/// `PR_SET_THP_DISABLE`), before its heaps grow: mimalloc asks for huge
/// pages on its arenas, and on the capped bulk load they made its share of
/// the resident set about 200 MB larger than the same heap in 4 KiB pages
/// (SE908). True if the kernel took it.
#[must_use = "whether the kernel took it"]
pub fn disable_thp() -> bool {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // SAFETY: prctl with PR_SET_THP_DISABLE takes integer arguments only
        // and changes nothing but the process's THP flag.
        #[allow(unsafe_code)]
        let r = unsafe { glibc::prctl(glibc::PR_SET_THP_DISABLE, 1u64, 0u64, 0u64, 0u64) };
        r == 0
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        false
    }
}

/// glibc's counts now (walks every arena: call it seldom).
#[must_use]
pub fn malloc_stats() -> Option<MallocStats> {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // SAFETY: mallinfo2 takes no arguments and returns a plain struct;
        // glibc locks each arena while it counts.
        #[allow(unsafe_code)]
        let mi = unsafe { glibc::mallinfo2() };
        Some(MallocStats {
            in_use: (mi.uordblks + mi.hblkhd) as u64,
            free: mi.fordblks as u64,
        })
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        None
    }
}

/// Gives glibc's free memory back to the system now (`malloc_trim(0)`:
/// every arena's free pages, not only the top). True if any went back.
#[must_use]
pub fn trim() -> bool {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // SAFETY: malloc_trim only releases free pages; glibc locks each
        // arena while it walks it.
        #[allow(unsafe_code)]
        let r = unsafe { glibc::malloc_trim(0) };
        r == 1
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        false
    }
}

/// Free memory glibc may keep before it is given back: at least this much,
/// and a quarter of what is in use.
pub const TRIM_FLOOR: u64 = 64 << 20;

/// Whether glibc's free memory is worth giving back: more than
/// [`TRIM_FLOOR`] and more than a quarter of what is in use.
#[must_use]
pub fn worth_trimming(s: MallocStats) -> bool {
    s.free > TRIM_FLOOR && s.free > s.in_use / 4
}

/// The resident set size of this process in bytes (`VmRSS`), on Linux.
#[must_use]
pub fn rss_bytes() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    let kb: u64 = s
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    Some(kb << 10)
}

/// The process's anonymous and shared resident memory in bytes (`RssAnon`
/// plus `RssShmem`), on Linux: what a cgroup can't take back. Mapped files
/// (`RssFile`: full-text indexes, read-only maps) are page cache the kernel
/// reclaims first, so the memory governor leaves them out (SE890).
#[must_use]
pub fn anon_rss_bytes() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    let field = |name: &str| -> Option<u64> {
        s.lines()
            .find_map(|l| l.strip_prefix(name))?
            .trim()
            .trim_end_matches("kB")
            .trim()
            .parse::<u64>()
            .ok()
    };
    Some((field("RssAnon:")? + field("RssShmem:").unwrap_or(0)) << 10)
}

/// The total memory of the machine in bytes (`MemTotal`), on Linux.
#[must_use]
pub fn mem_total() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kb: u64 = s
        .lines()
        .find_map(|l| l.strip_prefix("MemTotal:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    Some(kb << 10)
}

/// The memory this process may use: its cgroup's limit, else the machine's.
#[must_use]
pub fn memory_limit() -> Option<u64> {
    cgroup_limit().or_else(mem_total)
}

/// The share of [`memory_limit`] (percent) the process's RSS must reach
/// before glibc's free memory is given back: below it nothing is trimmed.
/// About where the node memory governor's reserve begins at 1-4 GiB limits
/// (its `pressed()` takes over this rule once it is installed).
pub const PRESSURE_PERCENT: u64 = 80;
/// Above this share (percent) the cap is close: a trim may follow the last
/// one sooner ([`URGENT_TRIM_GAP`]) and needs no growth past [`TRIM_FLOOR`].
pub const URGENT_PERCENT: u64 = 92;
/// The shortest time between two trims under pressure.
pub const TRIM_GAP: Duration = Duration::from_secs(30);
/// The shortest time between two trims near the cap.
pub const URGENT_TRIM_GAP: Duration = Duration::from_secs(5);
/// After a trim that took `d`, the next waits at least `d` times this: a
/// slow trim (a large, fragmented heap) is not repeated soon, whatever the
/// pressure, so the stalls it causes stay a small share of the time.
pub const TRIM_COST_FACTOR: u32 = 50;

/// While writes are held for want of memory ([`TrimWhy::Short`]), a trim
/// waits only [`SHORT_COST_FACTOR`] times the last trim's own length, and
/// at least [`SHORT_TRIM_GAP`]: the held writes cost more than the trim's
/// stall, and glibc's free memory is the way out (build VM 18 Dec: a
/// 653 ms trim's 50x rule held every write on the leader 18 s, SE2581).
pub const SHORT_COST_FACTOR: u32 = 2;

/// The shortest gap between trims while short of the reserve.
pub const SHORT_TRIM_GAP: Duration = Duration::from_secs(1);

/// Near the reserve ([`TrimWhy::Near`]), a trim waits this many times the
/// last trim's length (and [`URGENT_TRIM_GAP`]): trimming early is what
/// keeps writes from being held, and at [`TRIM_COST_FACTOR`] it came too
/// late (build VM 18 Dec: a 350 ms trim barred the next for 17.5 s while
/// holds of 0.5-1.1 s came every 7-14 s during a merge, SE2581).
pub const NEAR_COST_FACTOR: u32 = 4;

/// What [`trim_due`] knows about the last trim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastTrim {
    /// The process's RSS right after it.
    pub rss: u64,
    /// How long ago it was.
    pub ago: Duration,
    /// How long it took.
    pub took: Duration,
}

/// Whether the process is under memory pressure: its RSS at or above
/// [`PRESSURE_PERCENT`] of `limit`. Cheap (no allocator walk), so it gates
/// [`malloc_stats`] too. The page cache doesn't count: under a cap it keeps
/// the cgroup full on its own, and the kernel takes it back when it must.
#[must_use]
pub fn under_pressure(rss: u64, limit: u64) -> bool {
    rss >= limit / 100 * PRESSURE_PERCENT
}

/// Whether to trim now, given the RSS, the memory limit and the last trim:
/// only under pressure ([`under_pressure`]); then the first time, or after
/// the process grew by [`TRIM_FLOOR`] since the last trim and [`TRIM_GAP`]
/// passed; near the cap ([`URGENT_PERCENT`]) after any growth and
/// [`URGENT_TRIM_GAP`]. Either way at least [`TRIM_COST_FACTOR`] times the
/// last trim's duration must have passed. glibc keeps counting memory a
/// trim gave back as free (its chunks stay in the arenas, their pages
/// released), so its free count alone would ask for a trim on every check:
/// growth is what says glibc took memory from the system again.
#[must_use]
pub fn trim_due(rss: u64, limit: u64, last: Option<LastTrim>) -> bool {
    trim_due_asked(rss, limit, last, false)
}

/// [`trim_due`], where `asked` says the node's memory governor found the
/// node under pressure ([`request_trim`]). Pressure then needs no RSS share
/// and no growth since the last trim (the governor holds writes back while
/// it is short, so the process may not grow again): only
/// [`URGENT_TRIM_GAP`] and the last trim's cost ([`TRIM_COST_FACTOR`])
/// hold, and [`worth_trimming`] still decides.
#[must_use]
pub fn trim_due_asked(rss: u64, limit: u64, last: Option<LastTrim>, asked: bool) -> bool {
    if !asked && !under_pressure(rss, limit) {
        return false;
    }
    let Some(last) = last else {
        return true;
    };
    if last.ago < last.took.saturating_mul(TRIM_COST_FACTOR) {
        return false;
    }
    if asked {
        return last.ago >= URGENT_TRIM_GAP;
    }
    if rss >= limit / 100 * URGENT_PERCENT {
        return rss > last.rss && last.ago >= URGENT_TRIM_GAP;
    }
    rss >= last.rss.saturating_add(TRIM_FLOOR) && last.ago >= TRIM_GAP
}

/// Set by [`request_trim`], taken by the trimmer's next check.
static TRIM_ASKED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// What the node's memory governor saw at its last look (SE2581): the
/// memory available to the process and the reserve it keeps. `u64::MAX`
/// available: no governor yet, or the node's limit isn't known.
static GOV_AVAILABLE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(u64::MAX);
static GOV_RESERVE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The governor's view of the node, for the trimmer (SE2581).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GovView {
    /// Memory still available to the process (the governor's
    /// `Node::available`), bytes.
    pub available: u64,
    /// The reserve the governor keeps free, bytes.
    pub reserve: u64,
}

impl GovView {
    /// How far below the reserve the node is (0: not below it). Writes
    /// are held meanwhile.
    #[must_use]
    pub fn short(&self) -> u64 {
        self.reserve.saturating_sub(self.available)
    }

    /// Room left above the reserve.
    #[must_use]
    pub fn headroom(&self) -> u64 {
        self.available.saturating_sub(self.reserve)
    }

    /// Near the reserve: less than another reserve's worth of room above it.
    #[must_use]
    pub fn near(&self) -> bool {
        self.headroom() < self.reserve
    }
}

/// Records the governor's view (its every look at the node calls this).
pub fn note_governor_view(available: u64, reserve: u64) {
    use std::sync::atomic::Ordering::Relaxed;
    GOV_RESERVE.store(reserve, Relaxed);
    GOV_AVAILABLE.store(available, Relaxed);
}

/// The governor's last view, if it has looked at a node with a known limit.
#[must_use]
pub fn governor_view() -> Option<GovView> {
    use std::sync::atomic::Ordering::Relaxed;
    let available = GOV_AVAILABLE.load(Relaxed);
    let reserve = GOV_RESERVE.load(Relaxed);
    (available != u64::MAX && reserve > 0).then_some(GovView { available, reserve })
}

/// Why a trim is due ([`trim_why`]): this decides what glibc's free memory
/// must amount to ([`worth_trimming_for`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimWhy {
    /// The process's RSS is past [`PRESSURE_PERCENT`] of its limit (SE825).
    Pressure,
    /// The governor's reserve is breached: writes are held (SE900) until
    /// the resident set falls.
    Short,
    /// The node is near the governor's reserve, and glibc has grown since
    /// its last trim: trimming now keeps writes from being held.
    Near,
}

impl TrimWhy {
    fn name(self) -> &'static str {
        match self {
            Self::Pressure => "pressure",
            Self::Short => "short of the reserve",
            Self::Near => "near the reserve",
        }
    }
}

/// Whether a trim is due, and why:
/// - short of the reserve (`asked`, the governor's request, or a breached
///   reserve in `view`): [`SHORT_TRIM_GAP`] and [`SHORT_COST_FACTOR`]
///   times the last trim's length since it;
/// - else [`trim_due`]'s pressure rules;
/// - else near the reserve ([`GovView::near`]) after [`TRIM_FLOOR`] of
///   growth since the last trim, [`URGENT_TRIM_GAP`] and
///   [`NEAR_COST_FACTOR`] times the last trim's length.
///
/// `None`: no trim.
#[must_use]
pub fn trim_why(
    rss: u64,
    limit: u64,
    last: Option<LastTrim>,
    asked: bool,
    view: Option<GovView>,
) -> Option<TrimWhy> {
    let short = asked || view.is_some_and(|v| v.short() > 0);
    if short {
        let due = last.is_none_or(|l| {
            l.ago >= SHORT_TRIM_GAP && l.ago >= l.took.saturating_mul(SHORT_COST_FACTOR)
        });
        // Short implies near, whose rule is stricter: nothing else is due.
        return due.then_some(TrimWhy::Short);
    }
    if trim_due_asked(rss, limit, last, false) {
        return Some(TrimWhy::Pressure);
    }
    let near = view.is_some_and(|v| v.near());
    let due = match last {
        None => near,
        Some(l) => {
            near && l.ago >= l.took.saturating_mul(NEAR_COST_FACTOR)
                && l.ago >= URGENT_TRIM_GAP
                && rss >= l.rss.saturating_add(TRIM_FLOOR)
        }
    };
    due.then_some(TrimWhy::Near)
}

/// Whether glibc's free memory is worth giving back for `why`.
/// - [`TrimWhy::Pressure`]: [`worth_trimming`] (a quarter of what is in use).
/// - [`TrimWhy::Short`]: more than [`TRIM_FLOOR`]. Writes are held until
///   the resident set falls, and on a heap of tens of GB a quarter of it is
///   more than the reserve: the governor would cut its caches a step every
///   2 s until glibc held that much (OCI 12 Dec: three cuts, a 5.1 s hold,
///   SE2580).
/// - [`TrimWhy::Near`]: more than [`TRIM_FLOOR`], and at least half the
///   room left above the reserve (or [`worth_trimming`]).
#[must_use]
pub fn worth_trimming_for(s: MallocStats, why: TrimWhy, view: Option<GovView>) -> bool {
    match why {
        TrimWhy::Pressure => worth_trimming(s),
        TrimWhy::Short => s.free > TRIM_FLOOR,
        TrimWhy::Near => {
            worth_trimming(s)
                || (s.free > TRIM_FLOOR
                    && view.is_some_and(|v| s.free.saturating_mul(2) >= v.headroom()))
        }
    }
}

/// Asks the trimmer ([`start_trimmer`]) to treat its next check as under
/// pressure: the node's memory governor calls it when less than its reserve
/// is available (`Governor::on_pressure`). The trimmer still trims only
/// when [`trim_why`] and [`worth_trimming_for`] say so (as
/// [`TrimWhy::Short`]): the governor never trims the allocator itself
/// (SE825, SE891). It wakes the trimmer, so that check comes now, not at
/// the trimmer's next tick: writes are held meanwhile (SE2581).
pub fn request_trim() {
    TRIM_ASKED.store(true, std::sync::atomic::Ordering::Relaxed);
    if let Some(t) = TRIMMER.get() {
        t.unpark();
    }
}

/// The trimmer's thread ([`start_trimmer`]), for [`request_trim`] to wake.
static TRIMMER: std::sync::OnceLock<std::thread::Thread> = std::sync::OnceLock::new();

/// Starts a thread that reads the process's RSS and its memory limit every
/// `every` (and at once when [`request_trim`] wakes it) and, only when the process is under memory pressure ([`trim_due`]
/// against [`memory_limit`]), reads glibc's counts and gives its free memory back if
/// [`worth_trimming`]. Between trims nothing walks glibc's arenas: the
/// counts are read only when a trim is due, so they are published then.
/// `also` runs on every check (the binary's
/// own allocator's collection). Publishes `sprig_process_malloc_in_use_bytes`,
/// `sprig_process_malloc_free_bytes` and counts
/// `sprig_process_malloc_trims_total`. Does nothing where glibc isn't the
/// platform allocator (its stats are `None`) and `also` is none.
pub fn start_trimmer(every: Duration, also: Option<fn()>) {
    if malloc_stats().is_none() && also.is_none() {
        return;
    }
    let spawned = std::thread::Builder::new()
        .name("sprig-mem-trim".into())
        .spawn(move || {
            let mut last: Option<(u64, std::time::Instant, Duration)> = None;
            let _ = TRIMMER.set(std::thread::current());
            loop {
                // Woken early by `request_trim` (or spuriously: a check
                // more is harmless).
                std::thread::park_timeout(every);
                if let Some(f) = also {
                    f();
                }
                let rss = rss_bytes();
                // Read again on every check (a few small files): a process
                // moved into its cgroup after it started, or a limit changed
                // while it runs (`systemctl set-property`), is seen at once.
                let limit = memory_limit();
                let asked = TRIM_ASKED.swap(false, std::sync::atomic::Ordering::Relaxed);
                let view = governor_view();
                let why = match (rss, limit) {
                    (Some(r), Some(l)) => trim_why(
                        r,
                        l,
                        last.map(|(rss, at, took)| LastTrim {
                            rss,
                            ago: at.elapsed(),
                            took,
                        }),
                        asked,
                        view,
                    ),
                    _ => None,
                };
                let Some(why) = why else {
                    continue;
                };
                let Some(s) = malloc_stats() else {
                    continue;
                };
                #[allow(clippy::cast_precision_loss)]
                {
                    metrics::gauge!("sprig_process_malloc_in_use_bytes").set(s.in_use as f64);
                    metrics::gauge!("sprig_process_malloc_free_bytes").set(s.free as f64);
                }
                if !worth_trimming_for(s, why, view) {
                    continue;
                }
                let t = std::time::Instant::now();
                let _ = trim();
                let took = t.elapsed();
                let ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX);
                let after = rss_bytes().unwrap_or(0);
                last = Some((after, std::time::Instant::now(), took));
                metrics::counter!("sprig_process_malloc_trims_total").increment(1);
                if ms >= 200 {
                    tracing::warn!(
                        why = why.name(),
                        free = s.free,
                        in_use = s.in_use,
                        rss_before = rss.unwrap_or(0),
                        rss_after = after,
                        ms,
                        "giving glibc's free memory back took long"
                    );
                } else {
                    tracing::debug!(
                        why = why.name(),
                        free = s.free,
                        in_use = s.in_use,
                        rss_before = rss.unwrap_or(0),
                        rss_after = after,
                        ms,
                        "glibc's free memory given back"
                    );
                }
            }
        });
    if let Err(e) = spawned {
        tracing::warn!(error = %e, "the memory trim thread didn't start");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(files: &[(&str, &str)]) -> tempdir::Dir {
        let d = tempdir::Dir::new();
        for (p, v) in files {
            let f = d.0.join(p);
            std::fs::create_dir_all(f.parent().unwrap_or(&d.0)).unwrap_or_default();
            std::fs::write(f, v).unwrap_or_default();
        }
        d
    }

    mod tempdir {
        pub(super) struct Dir(pub(super) std::path::PathBuf);
        impl Dir {
            pub(super) fn new() -> Self {
                static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                let p = std::env::temp_dir().join(format!(
                    "sprig-memlimit-{}-{}",
                    std::process::id(),
                    N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                ));
                let _ = std::fs::remove_dir_all(&p);
                std::fs::create_dir_all(&p).unwrap_or_default();
                Self(p)
            }
        }
        impl Drop for Dir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
    }

    #[test]
    fn the_limit_is_the_lowest_on_the_process_cgroups_path() {
        // systemd-run -p MemoryMax=4G: the unit's cgroup, under a slice
        // with a higher limit; the root has none.
        let d = tree(&[
            ("system.slice/memory.max", "8589934592\n"),
            ("system.slice/run-u1.scope/memory.max", "4294967296\n"),
        ]);
        let own = "0::/system.slice/run-u1.scope\n";
        assert_eq!(cgroup_limit_from(&d.0, Some(own)), Some(4 << 30));
        // "max" all the way up: no limit.
        let d = tree(&[("a/memory.max", "max\n"), ("a/b/memory.max", "max\n")]);
        assert_eq!(cgroup_limit_from(&d.0, Some("0::/a/b\n")), None);
        // A parent's lower limit applies.
        let d = tree(&[
            ("a/memory.max", "1073741824\n"),
            ("a/b/memory.max", "max\n"),
        ]);
        assert_eq!(cgroup_limit_from(&d.0, Some("0::/a/b\n")), Some(1 << 30));
        // Inside a container's namespace the process's cgroup is the root.
        let d = tree(&[("memory.max", "2147483648\n")]);
        assert_eq!(cgroup_limit_from(&d.0, Some("0::/\n")), Some(2 << 30));
        // cgroup v1.
        let d = tree(&[("memory/k8s/pod1/memory.limit_in_bytes", "536870912\n")]);
        let own = "12:memory:/k8s/pod1\n11:cpu,cpuacct:/k8s/pod1\n";
        assert_eq!(cgroup_limit_from(&d.0, Some(own)), Some(512 << 20));
        // v1 without a limit says so with a huge number.
        let d = tree(&[("memory/memory.limit_in_bytes", "9223372036854771712\n")]);
        assert_eq!(cgroup_limit_from(&d.0, Some("5:memory:/\n")), None);
    }

    #[test]
    fn free_memory_is_given_back_only_when_it_matters() {
        let mb = |n: u64| n << 20;
        assert!(!worth_trimming(MallocStats {
            in_use: mb(280),
            free: mb(40)
        }));
        assert!(!worth_trimming(MallocStats {
            in_use: mb(1024),
            free: mb(200)
        }));
        assert!(worth_trimming(MallocStats {
            in_use: mb(280),
            free: mb(476)
        }));
        assert!(worth_trimming(MallocStats {
            in_use: mb(10),
            free: mb(65)
        }));
    }

    #[test]
    fn a_trim_happens_only_under_pressure_and_after_growth() {
        let mb = |n: u64| n << 20;
        let s = Duration::from_secs;
        let limit = mb(1280);
        let last = |rss: u64, ago: u64| {
            Some(LastTrim {
                rss: mb(rss),
                ago: s(ago),
                took: Duration::from_millis(20),
            })
        };
        // Below 80% of the limit (1024 MiB): never, however long ago.
        assert!(!trim_due(mb(900), limit, None));
        assert!(!trim_due(mb(1023), limit, last(500, 3600)));
        // Under pressure: the first one at once.
        assert!(trim_due(mb(1024), limit, None));
        // Then only after 64 MiB of growth and 30 s.
        assert!(!trim_due(mb(1050), limit, last(1024, 600)));
        assert!(!trim_due(mb(1090), limit, last(1024, 29)));
        assert!(trim_due(mb(1090), limit, last(1024, 30)));
        // Near the cap (92%, 1177 MiB): any growth, 5 s after the last.
        assert!(!trim_due(mb(1180), limit, last(1180, 60)));
        assert!(!trim_due(mb(1181), limit, last(1180, 4)));
        assert!(trim_due(mb(1181), limit, last(1180, 5)));
        // A 4 GiB cap: pressure from 3,276 MiB of RSS.
        assert!(!trim_due(mb(3200), mb(4096), None));
        assert!(under_pressure(mb(3300), mb(4096)));
    }

    #[test]
    fn a_slow_trim_is_not_repeated_soon() {
        let mb = |n: u64| n << 20;
        // OCI: a 2.37 s trim. Near the cap and grown, still not before
        // 50 x 2.37 s = 118.5 s.
        let slow = |ago: u64| {
            Some(LastTrim {
                rss: mb(3500),
                ago: Duration::from_secs(ago),
                took: Duration::from_millis(2370),
            })
        };
        assert!(!trim_due(mb(4000), mb(4096), slow(60)));
        assert!(!trim_due(mb(4000), mb(4096), slow(118)));
        assert!(trim_due(mb(4000), mb(4096), slow(119)));
    }

    #[test]
    fn a_governor_request_counts_as_pressure_but_keeps_the_gaps() {
        let mb = |n: u64| n << 20;
        let limit = mb(1280);
        // 900 MiB of 1,280 is under SE825's 80%: no trim of its own...
        assert!(!trim_due(mb(900), limit, None));
        // ...but the governor's request (its reserve breached) is pressure.
        assert!(trim_due_asked(mb(900), limit, None, true));
        // After a trim: no growth needed (writes are held), but the urgent
        // gap and the last trim's cost still hold.
        let last = |ago_ms: u64, took_ms: u64| {
            Some(LastTrim {
                rss: mb(900),
                ago: Duration::from_millis(ago_ms),
                took: Duration::from_millis(took_ms),
            })
        };
        assert!(
            !trim_due_asked(mb(900), limit, last(4_000, 20), true),
            "within 5 s"
        );
        assert!(trim_due_asked(mb(900), limit, last(5_000, 20), true));
        assert!(
            !trim_due_asked(mb(900), limit, last(9_000, 200), true),
            "a 200 ms trim: 10 s"
        );
        assert!(
            !trim_due(mb(900), limit, last(60_000, 20)),
            "not asked: SE825's rule"
        );
        request_trim();
        assert!(TRIM_ASKED.swap(false, std::sync::atomic::Ordering::Relaxed));
        // The request wakes the trimmer at once, not at its next tick
        // (SE2581). Here a stand-in thread waits a minute's tick; no
        // trimmer runs in this test binary, so the slot is free.
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let registered = TRIMMER.set(std::thread::current()).is_ok();
            tx.send(registered).expect("send");
            let t = std::time::Instant::now();
            std::thread::park_timeout(Duration::from_secs(60));
            t.elapsed()
        });
        assert!(rx.recv().expect("recv"), "no trimmer was registered");
        std::thread::sleep(Duration::from_millis(50));
        request_trim();
        let woke = waiter.join().expect("join");
        assert!(TRIM_ASKED.swap(false, std::sync::atomic::Ordering::Relaxed));
        assert!(woke < Duration::from_secs(10), "woke after {woke:?}");
    }

    /// OCI 12 Dec, gw1 (SE2580): the numbers at 05:36:44, when the node
    /// went below the governor's reserve and every write was held.
    const fn oci_gw1(in_use_mb: u64, free_mb: u64) -> MallocStats {
        MallocStats {
            in_use: in_use_mb << 20,
            free: free_mb << 20,
        }
    }

    #[test]
    fn a_node_short_of_its_reserve_gives_glibcs_free_memory_back_at_once() {
        let mb = |n: u64| n << 20;
        let limit = mb(48_067);
        // 15% of 48,067 MB.
        let reserve = mb(7_210);
        let short = Some(GovView {
            available: mb(7_100),
            reserve,
        });
        let s = oci_gw1(34_790, 4_771);
        // The quarter rule alone wanted 8.7 GB free: no trim, and writes
        // stayed held while the governor cut its caches (the 5.1 s gap).
        assert!(!worth_trimming(s));
        // Short of the reserve: due (the first trim), and worth it.
        let why = trim_why(mb(39_900), limit, None, false, short);
        assert_eq!(why, Some(TrimWhy::Short));
        assert!(worth_trimming_for(s, TrimWhy::Short, short));
        // The governor's ask alone counts too.
        assert_eq!(
            trim_why(mb(39_900), limit, None, true, None),
            Some(TrimWhy::Short)
        );
        // Short waits 2x the last trim's length (and 1 s), not 50x: a
        // 2.2 s trim may be repeated 4.4 s after it, not 110 s.
        let slow = |ago_ms: u64| {
            Some(LastTrim {
                rss: mb(33_000),
                ago: Duration::from_millis(ago_ms),
                took: Duration::from_millis(2_200),
            })
        };
        assert_eq!(trim_why(mb(39_900), limit, slow(4_300), false, short), None);
        assert_eq!(
            trim_why(mb(39_900), limit, slow(4_400), false, short),
            Some(TrimWhy::Short)
        );
        // Under the old rule (SE825's 50x) it waited 110 s.
        assert!(!trim_due_asked(mb(39_900), limit, slow(60_000), true));
        // A short trim: still 1 s apart at least.
        let quick = |ago_ms: u64| {
            Some(LastTrim {
                rss: mb(33_000),
                ago: Duration::from_millis(ago_ms),
                took: Duration::from_millis(100),
            })
        };
        assert_eq!(trim_why(mb(39_900), limit, quick(900), false, short), None);
        assert_eq!(
            trim_why(mb(39_900), limit, quick(1_000), false, short),
            Some(TrimWhy::Short)
        );
        // Nothing worth giving back: still no trim.
        assert!(!worth_trimming_for(
            oci_gw1(34_790, 60),
            TrimWhy::Short,
            short
        ));
    }

    #[test]
    fn a_slow_last_trim_no_longer_holds_writes_for_fifty_times_its_length() {
        // Build VM 1, 18 Dec (m11gap d1-base, gw1 in an 8 GB cgroup): a
        // 653 ms trim at 08:59:38.6; the governor held every write from
        // 08:59:54.7 (available 8,192 - 7,006 MB of anon, under its 1,228 MB
        // reserve) until the next trim, which SE825's 50x rule allowed only
        // at 09:00:11.3. It found 8,362 MB free against 3,305 MB in use.
        let mb = |n: u64| n << 20;
        let limit = mb(8_192);
        let short = Some(GovView {
            available: mb(8_192 - 7_006),
            reserve: mb(1_228),
        });
        let last = |ago_ms: u64| {
            Some(LastTrim {
                rss: mb(6_150),
                ago: Duration::from_millis(ago_ms),
                took: Duration::from_millis(653),
            })
        };
        // The old rule: not due 16.1 s after it, due only from 32.65 s.
        assert!(!trim_due_asked(mb(7_782), limit, last(16_100), true));
        assert!(trim_due_asked(mb(7_782), limit, last(32_650), true));
        // The new one: due as the hold starts, and worth it.
        assert_eq!(
            trim_why(mb(7_782), limit, last(16_100), false, short),
            Some(TrimWhy::Short)
        );
        assert!(worth_trimming_for(
            MallocStats {
                in_use: 3_304_945_232,
                free: 8_362_920_368,
            },
            TrimWhy::Short,
            short
        ));
        // Not short and not over 80% of the limit: no trim at all.
        let fine = Some(GovView {
            available: mb(4_000),
            reserve: mb(1_228),
        });
        assert_eq!(trim_why(mb(4_000), limit, last(16_100), false, fine), None);
    }

    #[test]
    fn the_cache_cuts_before_a_trim_go_from_three_to_none() {
        // SE2580's arithmetic, step by step: while short, the governor cuts
        // its budget (36,050 MB) a step of budget/32 every 2 s; each cut
        // moves that much of glibc's memory from in use to free. Count the
        // cuts before the trimmer would trim, under each rule.
        let mb = |n: u64| n << 20;
        let short = Some(GovView {
            available: mb(7_100),
            reserve: mb(7_210),
        });
        let cuts = |worth: &dyn Fn(MallocStats) -> bool| {
            let (mut budget, mut s) = (mb(36_050), oci_gw1(34_790, 4_771));
            let mut k = 0;
            while !worth(s) {
                let step = budget / 32;
                budget -= step;
                s.in_use -= step;
                s.free += step;
                k += 1;
                assert!(k < 20);
            }
            (k, budget >> 20)
        };
        // The 12 Dec log: budget 36,050 -> 32,775 MB (both rounded down to
        // whole MB there), three cuts.
        let (k, left) = cuts(&worth_trimming);
        assert_eq!(k, 3);
        assert!((32_773..=32_776).contains(&left), "{left}");
        assert_eq!(
            cuts(&|s| worth_trimming_for(s, TrimWhy::Short, short)),
            (0, 36_050)
        );
    }

    #[test]
    fn near_the_reserve_glibc_is_trimmed_before_writes_are_held() {
        let mb = |n: u64| n << 20;
        let limit = mb(48_067);
        let reserve = mb(7_210);
        let view = |avail: u64| {
            Some(GovView {
                available: mb(avail),
                reserve,
            })
        };
        // 05:35:02: 12.7 GB available (5.5 GB of room), glibc 0.76 GB free:
        // near, but not worth it.
        let at = |rss: u64, avail: u64, free: u64, last| {
            trim_why(mb(rss), limit, last, false, view(avail))
                .filter(|w| worth_trimming_for(oci_gw1(34_790, free), *w, view(avail)))
        };
        assert_eq!(at(35_327, 12_740, 758, None), None);
        // 05:36:03: 10.0 GB available (2.8 GB of room), glibc 3.07 GB
        // free: trimmed then, 40 s before the hold began.
        assert_eq!(at(38_057, 10_010, 3_068, None), Some(TrimWhy::Near));
        // Not near (two reserves of room): no trim of its own below 80%.
        assert_eq!(at(30_000, 18_067, 3_068, None), None);
        // After a trim: only after 64 MiB of growth, 5 s and its cost.
        let last = |rss: u64, ago: u64| {
            Some(LastTrim {
                rss: mb(rss),
                ago: Duration::from_secs(ago),
                took: Duration::from_millis(80),
            })
        };
        assert_eq!(
            at(36_000, 10_010, 3_068, last(35_990, 60)),
            None,
            "no growth"
        );
        assert_eq!(
            at(36_100, 10_010, 3_068, last(36_000, 4)),
            None,
            "within 5 s"
        );
        assert_eq!(
            at(36_100, 10_010, 3_068, last(36_000, 5)),
            Some(TrimWhy::Near)
        );
    }

    #[test]
    fn near_the_reserve_a_slow_trim_no_longer_bars_the_next_for_fifty_times_its_length() {
        // Build VM 18 Dec, D1 on the v2 fix, gw1 during the merge: an 8 GB
        // cgroup, reserve 1,228 MB, ~1.3 GB available (near), trims of
        // ~350 ms; holds of 0.5-1.1 s came every 7-14 s (SE2581).
        let mb = |n: u64| n << 20;
        let limit = mb(8_192);
        let view = Some(GovView {
            available: mb(1_300),
            reserve: mb(1_228),
        });
        let last = |ago_ms: u64| {
            Some(LastTrim {
                rss: mb(6_890),
                ago: Duration::from_millis(ago_ms),
                took: Duration::from_millis(350),
            })
        };
        let rss = mb(6_960);
        // SE825's rule (50x, which Near used too): not before 17.5 s.
        assert!(!trim_due_asked(rss, limit, last(7_000), false));
        assert!(!trim_due_asked(rss, limit, last(17_400), false));
        // Now: 4x (1.4 s), and the 5 s gap.
        assert_eq!(trim_why(rss, limit, last(4_900), false, view), None);
        assert_eq!(
            trim_why(rss, limit, last(7_000), false, view),
            Some(TrimWhy::Near)
        );
        // Still only after 64 MiB of growth.
        assert_eq!(trim_why(mb(6_900), limit, last(7_000), false, view), None);
        // A 2 s trim (a large heap): 8 s.
        let slow = |ago_ms: u64| {
            Some(LastTrim {
                rss: mb(6_890),
                ago: Duration::from_millis(ago_ms),
                took: Duration::from_millis(2_000),
            })
        };
        assert_eq!(trim_why(rss, limit, slow(7_900), false, view), None);
        assert_eq!(
            trim_why(rss, limit, slow(8_000), false, view),
            Some(TrimWhy::Near)
        );
    }

    #[test]
    fn the_governors_view_says_short_room_and_near() {
        // (The published statics are shared with the governor's own tests,
        // which run at once: only the arithmetic is checked here.)
        let v = |available: u64| GovView {
            available: available << 20,
            reserve: 7 << 20,
        };
        assert_eq!(
            (v(5).short(), v(5).headroom(), v(5).near()),
            (2 << 20, 0, true)
        );
        assert_eq!(
            (v(10).short(), v(10).headroom(), v(10).near()),
            (0, 3 << 20, true)
        );
        assert!(!v(14).near());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_rss_and_the_machine_memory_are_read() {
        assert!(rss_bytes().is_some_and(|r| r > 0));
        assert!(anon_rss_bytes().is_some_and(|r| r > 0 && Some(r) <= rss_bytes()));
        assert!(mem_total().is_some_and(|m| m > 0));
        assert!(memory_limit().is_some_and(|m| m > 0));
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn glibc_counts_and_trims() {
        let s = malloc_stats().expect("glibc");
        assert!(s.in_use > 0);
        let _ = trim();
        assert!(disable_thp(), "PR_SET_THP_DISABLE");
    }
}
