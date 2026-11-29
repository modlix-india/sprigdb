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
//! the cap. [`start_trimmer`] gives that free memory back every few
//! seconds (`malloc_trim`), when there is enough of it to matter.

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

    // SAFETY: both are glibc's own functions with these exact C
    // signatures (malloc.h, glibc 2.33 and later); the binary links glibc.
    #[allow(unsafe_code)]
    unsafe extern "C" {
        pub(super) fn mallinfo2() -> MallInfo2;
        pub(super) fn malloc_trim(pad: usize) -> i32;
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

/// How long a trim may wait at most while glibc holds enough free memory
/// ([`worth_trimming`]) and the process didn't grow.
pub const TRIM_AT_LEAST_EVERY: Duration = Duration::from_secs(60);

/// Whether to trim now: glibc holds enough free memory, and the process
/// grew by [`TRIM_FLOOR`] since the last trim (`rss` and `last_rss`), or
/// [`TRIM_AT_LEAST_EVERY`] passed. glibc keeps counting memory a trim gave
/// back as free (its chunks stay in the arenas, their pages released), so
/// the free count alone would ask for a trim on every check.
#[must_use]
pub fn trim_due(
    s: MallocStats,
    rss: Option<u64>,
    last_rss: Option<u64>,
    since_last: Duration,
) -> bool {
    if !worth_trimming(s) {
        return false;
    }
    match (rss, last_rss) {
        (Some(r), Some(l)) => {
            r >= l.saturating_add(TRIM_FLOOR) || since_last >= TRIM_AT_LEAST_EVERY
        }
        _ => true,
    }
}

/// Starts a thread that checks glibc's free memory every `every` and gives
/// it back when [`trim_due`]; `also` runs on every check (the
/// binary's own allocator's collection). Publishes
/// `sprig_process_malloc_in_use_bytes`, `sprig_process_malloc_free_bytes`
/// and counts `sprig_process_malloc_trims_total`. Does nothing where glibc
/// isn't the platform allocator (its stats are `None`) and `also` is none.
pub fn start_trimmer(every: Duration, also: Option<fn()>) {
    if malloc_stats().is_none() && also.is_none() {
        return;
    }
    let spawned = std::thread::Builder::new()
        .name("sprig-mem-trim".into())
        .spawn(move || {
            let mut last_rss: Option<u64> = None;
            let mut last_at = std::time::Instant::now();
            loop {
                std::thread::sleep(every);
                if let Some(f) = also {
                    f();
                }
                let Some(s) = malloc_stats() else {
                    continue;
                };
                #[allow(clippy::cast_precision_loss)]
                {
                    metrics::gauge!("sprig_process_malloc_in_use_bytes").set(s.in_use as f64);
                    metrics::gauge!("sprig_process_malloc_free_bytes").set(s.free as f64);
                }
                if trim_due(s, rss_bytes(), last_rss, last_at.elapsed()) {
                    let t = std::time::Instant::now();
                    let _ = trim();
                    let ms = u64::try_from(t.elapsed().as_millis()).unwrap_or(u64::MAX);
                    last_rss = rss_bytes();
                    last_at = std::time::Instant::now();
                    metrics::counter!("sprig_process_malloc_trims_total").increment(1);
                    if ms >= 200 {
                        tracing::warn!(
                            free = s.free,
                            in_use = s.in_use,
                            ms,
                            "giving glibc's free memory back took long"
                        );
                    } else {
                        tracing::debug!(
                            free = s.free,
                            in_use = s.in_use,
                            ms,
                            "glibc's free memory given back"
                        );
                    }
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
    fn a_trim_waits_for_growth_or_a_minute() {
        let mb = |n: u64| n << 20;
        let free = MallocStats {
            in_use: mb(300),
            free: mb(600),
        };
        let little = MallocStats {
            in_use: mb(300),
            free: mb(30),
        };
        let s = Duration::from_secs;
        // The first one, with enough free.
        assert!(trim_due(free, Some(mb(900)), None, s(5)));
        assert!(!trim_due(little, Some(mb(900)), None, s(5)));
        // Again only after 64 MiB of growth, or a minute.
        assert!(!trim_due(free, Some(mb(950)), Some(mb(900)), s(5)));
        assert!(trim_due(free, Some(mb(964)), Some(mb(900)), s(5)));
        assert!(trim_due(free, Some(mb(901)), Some(mb(900)), s(60)));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_rss_is_read() {
        assert!(rss_bytes().is_some_and(|r| r > 0));
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn glibc_counts_and_trims() {
        let s = malloc_stats().expect("glibc");
        assert!(s.in_use > 0);
        let _ = trim();
    }
}
