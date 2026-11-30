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

/// Asks the trimmer ([`start_trimmer`]) to treat its next check as under
/// pressure: the node's memory governor calls it when less than its reserve
/// is available (`Governor::on_pressure`). The trimmer still trims only
/// when [`trim_due_asked`] and [`worth_trimming`] say so: the governor
/// never trims the allocator itself (SE825, SE891).
pub fn request_trim() {
    TRIM_ASKED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Starts a thread that reads the process's RSS and its memory limit every
/// `every` and, only when the process is under memory pressure ([`trim_due`]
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
            loop {
                std::thread::sleep(every);
                if let Some(f) = also {
                    f();
                }
                let rss = rss_bytes();
                // Read again on every check (a few small files): a process
                // moved into its cgroup after it started, or a limit changed
                // while it runs (`systemctl set-property`), is seen at once.
                let limit = memory_limit();
                let asked = TRIM_ASKED.swap(false, std::sync::atomic::Ordering::Relaxed);
                let due = match (rss, limit) {
                    (Some(r), Some(l)) => trim_due_asked(
                        r,
                        l,
                        last.map(|(rss, at, took)| LastTrim {
                            rss,
                            ago: at.elapsed(),
                            took,
                        }),
                        asked,
                    ),
                    _ => false,
                };
                if !due {
                    continue;
                }
                let Some(s) = malloc_stats() else {
                    continue;
                };
                #[allow(clippy::cast_precision_loss)]
                {
                    metrics::gauge!("sprig_process_malloc_in_use_bytes").set(s.in_use as f64);
                    metrics::gauge!("sprig_process_malloc_free_bytes").set(s.free as f64);
                }
                if !worth_trimming(s) {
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
                        free = s.free,
                        in_use = s.in_use,
                        rss_before = rss.unwrap_or(0),
                        rss_after = after,
                        ms,
                        "giving glibc's free memory back took long"
                    );
                } else {
                    tracing::debug!(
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
