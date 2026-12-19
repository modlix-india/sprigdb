//! Where backups go: a [`BackupTarget`] stores whole objects by name.
//!
//! - [`LocalDir`]: a directory (the default for development). A put
//!   writes a temporary file, syncs it and renames it into place, so an
//!   object is either whole or absent. The directory is usually on the
//!   node's own disk, beside its Raft log: a large put writes in steps,
//!   paced on the log's sync delay ([`sprig_common::diskpace`], SE1530), so
//!   the archive's segments and a backup's chunks never take the disk from
//!   the unit's commits.
//! - [`crate::s3::S3Target`]: S3-compatible object storage (AWS S3, OCI
//!   Object Storage's S3 compatibility API, `MinIO`).
//!
//! [`open_location`] reads `backup.location`: a path or `file:///path`,
//! or `s3://bucket/prefix?endpoint=https://host&region=r`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use sprig_common::{Result, SprigError};

/// Object storage for backups. Names use `/` as a separator.
pub trait BackupTarget: Send + Sync {
    /// Stores `bytes` as `name`, replacing what was there. After it
    /// returns, the object is durable and whole.
    ///
    /// # Errors
    /// The storage failed.
    fn put(&self, name: &str, bytes: &[u8]) -> Result<()>;

    /// The object `name`, or `None`.
    ///
    /// # Errors
    /// The storage failed.
    fn get(&self, name: &str) -> Result<Option<Vec<u8>>>;

    /// Every name starting with `prefix`, sorted.
    ///
    /// # Errors
    /// The storage failed.
    fn list(&self, prefix: &str) -> Result<Vec<String>>;

    /// Every name starting with `prefix` that sorts after `after`, sorted:
    /// a reader that has seen the names up to `after` asks only for the
    /// new ones (the gap check, SE2550). The default lists, then filters:
    /// as costly as [`BackupTarget::list`] on storage that can't start a
    /// listing past a name (S3's `start-after` can).
    ///
    /// # Errors
    /// The storage failed.
    fn list_after(&self, prefix: &str, after: &str) -> Result<Vec<String>> {
        let mut l = self.list(prefix)?;
        l.retain(|n| n.as_str() > after);
        Ok(l)
    }

    /// Stores `bytes` as `name` only if no object has that name: `true`
    /// when this call made it, `false` when one was there. Two callers
    /// racing on one name: exactly one makes it, where the storage can say
    /// so (a local directory; S3 with conditional writes). The default
    /// reads, then writes: not atomic, for targets that can't do better.
    ///
    /// # Errors
    /// The storage failed.
    fn put_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool> {
        if self.get(name)?.is_some() {
            return Ok(false);
        }
        self.put(name, bytes)?;
        Ok(true)
    }

    /// Removes `name` (nothing if it's absent).
    ///
    /// # Errors
    /// The storage failed.
    fn delete(&self, name: &str) -> Result<()>;

    /// Where it is, for messages.
    fn describe(&self) -> String;
}

pub(crate) fn err(what: &str, e: impl std::fmt::Display) -> SprigError {
    SprigError::internal(format!("backup storage: {what}: {e}"))
}

/// Objects as files under a directory.
#[derive(Debug, Clone)]
pub struct LocalDir {
    root: PathBuf,
}

impl LocalDir {
    /// A target at `root` (created on the first put).
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> LocalDir {
        LocalDir { root: root.into() }
    }

    fn path(&self, name: &str) -> Result<PathBuf> {
        if name.is_empty()
            || name.starts_with('/')
            || name
                .split('/')
                .any(|s| s.is_empty() || s == "." || s == "..")
        {
            return Err(err("object name", format!("'{name}' is not allowed")));
        }
        Ok(self.root.join(name))
    }
}

/// The most bytes a second the node's local backup writes go at together,
/// when the Raft log's syncs show no delay (SE1530): under a delay they go
/// slower ([`sprig_common::diskpace::Pacer`]).
const LOCAL_WRITE_CAP: u64 = 160 << 20;

/// The pace of every local put of the process: one, so two puts at once
/// (the archive's segment and a backup's chunk) share it.
fn local_pacer() -> &'static std::sync::Mutex<sprig_common::diskpace::Pacer> {
    static P: std::sync::OnceLock<std::sync::Mutex<sprig_common::diskpace::Pacer>> =
        std::sync::OnceLock::new();
    P.get_or_init(|| {
        std::sync::Mutex::new(sprig_common::diskpace::Pacer::new(
            Arc::clone(sprig_common::diskpace::log_syncs()),
            LOCAL_WRITE_CAP,
        ))
    })
}

thread_local! {
    /// Whether this thread's local puts skip the pacer ([`unpaced_if`]).
    static UNPACED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `f` with this thread's local puts unpaced when `on`: an archive
/// that fell behind uploads at full speed (SE1875). Other threads' puts
/// (a daily backup's chunks) stay paced.
pub(crate) fn unpaced_if<T>(on: bool, f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            UNPACED.with(|u| u.set(self.0));
        }
    }
    let _restore = Restore(UNPACED.with(|u| u.replace(on)));
    f()
}

/// Writes `bytes` to `f` in steps of [`sprig_common::diskpace::STEP`], each
/// paced and synced (SE1530); a short object, or any under
/// [`unpaced_if`], goes at once. The caller syncs the file at the end.
fn write_paced(f: &mut std::fs::File, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let step = usize::try_from(sprig_common::diskpace::STEP).unwrap_or(1 << 20);
    if bytes.len() <= step || UNPACED.with(std::cell::Cell::get) {
        return f.write_all(bytes);
    }
    for piece in bytes.chunks(step) {
        let mut p = local_pacer()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        p.wait(piece.len());
        f.write_all(piece)?;
        p.yield_to_log();
        let t = std::time::Instant::now();
        f.sync_data()?;
        p.stepped(t.elapsed());
    }
    Ok(())
}

fn sync_dir(d: &Path) {
    if let Ok(f) = std::fs::File::open(d) {
        let _ = f.sync_all();
    }
}

impl BackupTarget for LocalDir {
    fn put(&self, name: &str, bytes: &[u8]) -> Result<()> {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = self.path(name)?;
        let dir = p.parent().unwrap_or(&self.root).to_path_buf();
        std::fs::create_dir_all(&dir).map_err(|e| err(&format!("create {}", dir.display()), e))?;
        // A name of its own per put, so two puts of one object never
        // share a temporary file.
        let tmp = dir.join(format!(
            ".{}.{}.{}.tmp",
            p.file_name().and_then(|n| n.to_str()).unwrap_or("o"),
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let mut f = std::fs::File::create(&tmp)
            .map_err(|e| err(&format!("create {}", tmp.display()), e))?;
        write_paced(&mut f, bytes)
            .and_then(|()| f.sync_all())
            .map_err(|e| err(&format!("write {}", tmp.display()), e))?;
        std::fs::rename(&tmp, &p).map_err(|e| err(&format!("rename {}", p.display()), e))?;
        sync_dir(&dir);
        Ok(())
    }

    fn put_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool> {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = self.path(name)?;
        let dir = p.parent().unwrap_or(&self.root).to_path_buf();
        std::fs::create_dir_all(&dir).map_err(|e| err(&format!("create {}", dir.display()), e))?;
        let tmp = dir.join(format!(
            ".{}.{}.{}.new",
            p.file_name().and_then(|n| n.to_str()).unwrap_or("o"),
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let mut f = std::fs::File::create(&tmp)
            .map_err(|e| err(&format!("create {}", tmp.display()), e))?;
        let wrote = write_paced(&mut f, bytes).and_then(|()| f.sync_all());
        drop(f);
        // A hard link fails when the name exists: whole, and only once.
        let r = wrote.and_then(|()| std::fs::hard_link(&tmp, &p));
        let _ = std::fs::remove_file(&tmp);
        match r {
            Ok(()) => {
                sync_dir(&dir);
                Ok(true)
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(e) => Err(err(&format!("write {}", p.display()), e)),
        }
    }

    fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        match std::fs::read(self.path(name)?) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(err(&format!("read {name}"), e)),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        // Walk the directory the prefix's last '/' names.
        let (dir, _) = prefix.rsplit_once('/').unwrap_or(("", prefix));
        let start = if dir.is_empty() {
            self.root.clone()
        } else {
            self.root.join(dir)
        };
        let mut out = Vec::new();
        let mut stack = vec![(start, dir.to_owned())];
        while let Some((d, rel)) = stack.pop() {
            let rd = match std::fs::read_dir(&d) {
                Ok(r) => r,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(err(&format!("list {}", d.display()), e)),
            };
            for ent in rd {
                let ent = ent.map_err(|e| err("list", e))?;
                let n = ent.file_name().to_string_lossy().into_owned();
                if n.starts_with('.') {
                    continue;
                }
                let full = if rel.is_empty() {
                    n.clone()
                } else {
                    format!("{rel}/{n}")
                };
                let ft = ent.file_type().map_err(|e| err("list", e))?;
                if ft.is_dir() {
                    if full.starts_with(prefix) || prefix.starts_with(&format!("{full}/")) {
                        stack.push((ent.path(), full));
                    }
                } else if full.starts_with(prefix) {
                    out.push(full);
                }
            }
        }
        out.sort();
        Ok(out)
    }

    fn delete(&self, name: &str) -> Result<()> {
        match std::fs::remove_file(self.path(name)?) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(err(&format!("delete {name}"), e)),
        }
    }

    fn describe(&self) -> String {
        format!("directory {}", self.root.display())
    }
}

/// The target `backup.location` names: a path (or `file:///path`), or
/// `s3://bucket[/prefix]?endpoint=URL[&region=R]` with the credentials in
/// `SPRIGDB_BACKUP_S3_ACCESS_KEY` and `SPRIGDB_BACKUP_S3_SECRET_KEY` (or a
/// `credentials=/path` file of `access_key = ...` and `secret_key = ...`
/// lines).
///
/// # Errors
/// The location can't be parsed, or credentials are missing.
pub fn open_location(location: &str) -> Result<Arc<dyn BackupTarget>> {
    let loc = location.trim();
    if loc.is_empty() {
        return Err(err("backup.location", "is empty"));
    }
    if let Some(rest) = loc.strip_prefix("s3://") {
        return Ok(Arc::new(crate::s3::S3Target::from_url(rest)?));
    }
    let path = loc.strip_prefix("file://").unwrap_or(loc);
    if !path.starts_with('/') {
        return Err(err(
            "backup.location",
            format!("'{loc}' must be an absolute path, file:///path or s3://bucket"),
        ));
    }
    Ok(Arc::new(LocalDir::new(path)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SE1875: the switch holds for its closure only, nests, and comes back
    /// after a panic.
    #[test]
    fn unpaced_puts_are_scoped_to_their_closure() {
        let now = || UNPACED.with(std::cell::Cell::get);
        assert!(!now());
        unpaced_if(true, || {
            assert!(now());
            unpaced_if(false, || assert!(!now()));
            assert!(now());
        });
        assert!(!now());
        let _ = std::panic::catch_unwind(|| unpaced_if(true, || panic!("x")));
        assert!(!now());
    }

    #[test]
    fn put_if_absent_makes_an_object_once() {
        let d = std::env::temp_dir().join(format!("sprig-bk-pia-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let t = std::sync::Arc::new(LocalDir::new(&d));
        for round in 0..20 {
            let name = format!("keys/{round}/first.key");
            let go = std::sync::Arc::new(std::sync::Barrier::new(4));
            let made: Vec<(bool, u8)> = (0..4u8)
                .map(|i| {
                    let (t, go, name) = (t.clone(), go.clone(), name.clone());
                    std::thread::spawn(move || {
                        go.wait();
                        (t.put_if_absent(&name, &[i; 64]).unwrap(), i)
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect();
            let winners: Vec<u8> = made.iter().filter(|m| m.0).map(|m| m.1).collect();
            assert_eq!(winners.len(), 1, "round {round}: {made:?}");
            assert_eq!(t.get(&name).unwrap().unwrap(), vec![winners[0]; 64]);
            assert_eq!(t.list(&format!("keys/{round}/")).unwrap(), vec![name]);
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn local_dir_round_trip() {
        let d = std::env::temp_dir().join(format!("sprig-bk-local-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let t = LocalDir::new(&d);
        t.put("t1/backups/a.json", b"1").unwrap();
        t.put("t1/chunks/x", b"2").unwrap();
        t.put("t2/chunks/y", b"3").unwrap();
        assert_eq!(t.get("t1/chunks/x").unwrap().unwrap(), b"2");
        assert!(t.get("t1/chunks/z").unwrap().is_none());
        assert_eq!(
            t.list("t1/").unwrap(),
            vec!["t1/backups/a.json", "t1/chunks/x"]
        );
        assert_eq!(t.list("t1/chunks/").unwrap(), vec!["t1/chunks/x"]);
        assert_eq!(t.list("t").unwrap().len(), 3);
        // Only the names past one already seen (SE2550).
        assert_eq!(
            t.list_after("t1/", "t1/backups/a.json").unwrap(),
            vec!["t1/chunks/x"]
        );
        assert!(t.list_after("t1/", "t1/chunks/x").unwrap().is_empty());
        assert_eq!(t.list_after("t1/", "t1/a").unwrap().len(), 2);
        t.delete("t1/chunks/x").unwrap();
        t.delete("t1/chunks/x").unwrap();
        assert!(t.get("../etc").is_err());
        assert_eq!(t.list("t1/").unwrap(), vec!["t1/backups/a.json"]);
        // A large object goes in paced steps and comes back whole.
        let big: Vec<u8> = (0..(5u32 << 20) + 123).map(|i| (i % 251) as u8).collect();
        t.put("t1/chunks/big", &big).unwrap();
        assert_eq!(t.get("t1/chunks/big").unwrap().unwrap(), big);
        let _ = std::fs::remove_dir_all(&d);
    }
}
