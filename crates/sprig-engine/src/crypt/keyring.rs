//! A node's data keys (SE2020): random 32-byte keys, each stored wrapped by
//! the KEK in `<engine dir>/keyring`, unwrapped on first use and cached.
//!
//! ```text
//! sprigdb keyring v1
//! kek <provider id>
//! <key id, 16 hex> node - <wrapped key, hex>
//! <key id, 16 hex> tenant <tenant> <wrapped key, hex>
//! ```
//!
//! Key ids are random (never 0), so a file sealed on another node names a
//! key this node doesn't hold, and says so, instead of opening with a
//! wrong key. The newest key of a purpose seals new files; older ones
//! stay to read files sealed before a rotation (SE2025). Dropping a
//! tenant's keys (SE2026) makes every file sealed with them unreadable.
//! The file is replaced atomically (written beside, synced, renamed, the
//! directory synced), so a crash leaves the old or the new keyring.
//!
//! The temporary key ([`Purpose::Temp`]) is made at open and never stored:
//! files sealed with it can't be read after the process ends (SE2028).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use sprig_common::Result;

use super::provider::KeyProvider;
use super::{Secret, err, fill_random, hex, unhex};

/// The keyring's file name in the engine directory.
pub const KEYRING_NAME: &str = "keyring";
const FIRST_LINE: &str = "sprigdb keyring v1";

/// What a data key seals.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Purpose {
    /// Files every tenant shares.
    Node,
    /// One tenant's files on this node.
    Tenant(u64),
    /// Files that never outlive the process.
    Temp,
}

impl Purpose {
    /// The byte a file header records.
    #[must_use]
    pub fn code(self) -> u8 {
        match self {
            Purpose::Node => 1,
            Purpose::Tenant(_) => 2,
            Purpose::Temp => 3,
        }
    }

    fn context(self, id: u64) -> Vec<u8> {
        match self {
            Purpose::Node => format!("{id:016x}|node").into_bytes(),
            Purpose::Tenant(t) => format!("{id:016x}|tenant:{t}").into_bytes(),
            Purpose::Temp => format!("{id:016x}|temp").into_bytes(),
        }
    }
}

/// One data key.
pub struct DataKey {
    id: u64,
    purpose: Purpose,
    secret: Secret,
}

impl std::fmt::Debug for DataKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataKey")
            .field("id", &format_args!("{:016x}", self.id))
            .field("purpose", &self.purpose)
            .finish_non_exhaustive()
    }
}

impl DataKey {
    /// A key that isn't in any keyring (tests and tools).
    #[must_use]
    pub fn detached(id: u64, purpose: Purpose, secret: Secret) -> Self {
        Self {
            id,
            purpose,
            secret,
        }
    }

    /// Its id.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// What it seals.
    #[must_use]
    pub fn purpose(&self) -> Purpose {
        self.purpose
    }

    pub(crate) fn secret(&self) -> &Secret {
        &self.secret
    }
}

#[derive(Debug, Clone)]
struct Entry {
    id: u64,
    purpose: Purpose,
    wrapped: Vec<u8>,
}

#[derive(Debug)]
struct Inner {
    provider: Arc<dyn KeyProvider>,
    entries: Vec<Entry>,
    cache: HashMap<u64, Arc<DataKey>>,
}

/// A node's data keys.
pub struct Keyring {
    path: Option<PathBuf>,
    inner: Mutex<Inner>,
    temp: Arc<DataKey>,
    /// The data directories whose index files it seals through the seam
    /// ([`Keyring::register_dir`]), registered while it lives.
    dirs: Mutex<Vec<sprig_common::seal::Registration>>,
}

impl std::fmt::Debug for Keyring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Keyring")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

fn random_id() -> Result<u64> {
    loop {
        let mut b = [0u8; 8];
        fill_random(&mut b)?;
        let id = u64::from_be_bytes(b);
        if id != 0 {
            return Ok(id);
        }
    }
}

impl Keyring {
    /// The keyring in `dir` (empty when the file doesn't exist yet; it is
    /// written when the first key is made).
    ///
    /// # Errors
    /// The file can't be read, is damaged, or was wrapped by another KEK.
    pub fn open(dir: &Path, provider: Arc<dyn KeyProvider>) -> Result<Arc<Self>> {
        let path = dir.join(KEYRING_NAME);
        let entries = match std::fs::read_to_string(&path) {
            Ok(s) => parse(&s, &path, provider.as_ref())?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(err(format!("read {}: {e}", path.display()))),
        };
        Self::build(Some(path), provider, entries)
    }

    /// A keyring that is never written (tests, the simulator, tools).
    ///
    /// # Errors
    /// No randomness.
    pub fn in_memory(provider: Arc<dyn KeyProvider>) -> Result<Arc<Self>> {
        Self::build(None, provider, Vec::new())
    }

    fn build(
        path: Option<PathBuf>,
        provider: Arc<dyn KeyProvider>,
        entries: Vec<Entry>,
    ) -> Result<Arc<Self>> {
        let temp = Arc::new(DataKey {
            id: random_id()?,
            purpose: Purpose::Temp,
            secret: Secret::random()?,
        });
        Ok(Arc::new(Self {
            path,
            inner: Mutex::new(Inner {
                provider,
                entries,
                cache: HashMap::new(),
            }),
            temp,
            dirs: Mutex::new(Vec::new()),
        }))
    }

    /// Seals the files that crates without the engine write under the
    /// data directory `dir` (vector and full-text indexes) with this
    /// keyring, each with its unit's key (from `u<unit>` in its path),
    /// while the keyring lives (SE2073).
    pub fn register_dir(self: &Arc<Self>, dir: &Path) {
        let r = sprig_common::seal::register(
            dir,
            Arc::new(super::DirKeys {
                root: dir.to_path_buf(),
                keyring: Arc::downgrade(self),
            }),
        );
        self.dirs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(r);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The key that seals new files of `purpose`: its newest, made (and
    /// stored) when there is none.
    ///
    /// # Errors
    /// The keyring can't be written, or a key doesn't unwrap.
    pub fn writer_key(&self, purpose: Purpose) -> Result<Arc<DataKey>> {
        if purpose == Purpose::Temp {
            return Ok(self.temp.clone());
        }
        let mut g = self.lock();
        let newest = g
            .entries
            .iter()
            .rev()
            .find(|e| e.purpose == purpose)
            .map(|e| e.id);
        match newest {
            Some(id) => unwrap_cached(&mut g, id),
            None => self.add(&mut g, purpose),
        }
    }

    /// The key with id `id`, to read a file sealed with it.
    ///
    /// # Errors
    /// This keyring doesn't hold it (another node's file, or a destroyed
    /// key), or it doesn't unwrap.
    pub fn by_id(&self, id: u64) -> Result<Arc<DataKey>> {
        if id == self.temp.id {
            return Ok(self.temp.clone());
        }
        let mut g = self.lock();
        unwrap_cached(&mut g, id)
    }

    /// Adds a new key for `purpose`, which seals new files from now on;
    /// returns its id (SE2025).
    ///
    /// # Errors
    /// `Temp`, or the keyring can't be written.
    pub fn rotate(&self, purpose: Purpose) -> Result<u64> {
        if purpose == Purpose::Temp {
            return Err(err("the temporary key isn't rotated"));
        }
        let mut g = self.lock();
        self.add(&mut g, purpose).map(|k| k.id)
    }

    /// Destroys every key of `tenant` (SE2026); returns how many went.
    /// Files sealed with them can't be read afterwards.
    ///
    /// # Errors
    /// The keyring can't be written.
    pub fn forget_tenant(&self, tenant: u64) -> Result<usize> {
        let mut g = self.lock();
        let before = g.entries.len();
        let mut entries = g.entries.clone();
        entries.retain(|e| e.purpose != Purpose::Tenant(tenant));
        let gone = before - entries.len();
        if gone > 0 {
            self.persist(g.provider.as_ref(), &entries)?;
            g.cache.retain(|_, k| k.purpose != Purpose::Tenant(tenant));
            g.entries = entries;
        }
        Ok(gone)
    }

    /// Wraps every key again with `provider`'s KEK, which this keyring uses
    /// from now on (SE2025). No data is rewritten.
    ///
    /// # Errors
    /// A key doesn't unwrap with the current KEK, or the keyring can't be
    /// written (it then stays wrapped by the current KEK).
    pub fn rewrap(&self, provider: Arc<dyn KeyProvider>) -> Result<()> {
        let mut g = self.lock();
        let mut entries = Vec::with_capacity(g.entries.len());
        for e in &g.entries {
            let ctx = e.purpose.context(e.id);
            let k = g.provider.unwrap(&ctx, &e.wrapped)?;
            entries.push(Entry {
                id: e.id,
                purpose: e.purpose,
                wrapped: provider.wrap(&ctx, &k)?,
            });
        }
        self.persist(provider.as_ref(), &entries)?;
        g.entries = entries;
        g.provider = provider;
        Ok(())
    }

    /// Destroys key `id` (SE2220). The newest key of its purpose seals new
    /// files and is never forgotten; an older one only once no file names
    /// it ([`Keyring::forget_unused`] checks that). Returns whether it was
    /// held.
    ///
    /// # Errors
    /// `id` is the newest key of its purpose, or the keyring can't be
    /// written.
    pub fn forget_key(&self, id: u64) -> Result<bool> {
        let mut g = self.lock();
        let Some(purpose) = g.entries.iter().find(|e| e.id == id).map(|e| e.purpose) else {
            return Ok(false);
        };
        let newest = g
            .entries
            .iter()
            .rev()
            .find(|e| e.purpose == purpose)
            .map(|e| e.id);
        if newest == Some(id) {
            return Err(err(
                "the newest key of its purpose seals new files; rotate first, then forget the older one",
            ));
        }
        let mut entries = g.entries.clone();
        entries.retain(|e| e.id != id);
        self.persist(g.provider.as_ref(), &entries)?;
        g.cache.remove(&id);
        g.entries = entries;
        Ok(true)
    }

    /// The keys no file under `root` names, that aren't the newest of
    /// their purpose: forgotten with `forget`, else only listed (SE2220).
    /// Returns them with the sweep.
    ///
    /// # Errors
    /// The directory can't be read, or the keyring can't be written.
    pub fn forget_unused(
        &self,
        root: &Path,
        forget: bool,
    ) -> Result<(Vec<u64>, super::sweep::SweepReport)> {
        let report = super::sweep::sweep_dir(root)?;
        let unused: Vec<u64> = {
            let g = self.lock();
            g.entries
                .iter()
                .filter(|e| {
                    !report.names(e.id)
                        && g.entries
                            .iter()
                            .rev()
                            .find(|x| x.purpose == e.purpose)
                            .map(|x| x.id)
                            != Some(e.id)
                })
                .map(|e| e.id)
                .collect()
        };
        if forget {
            for id in &unused {
                self.forget_key(*id)?;
            }
        }
        Ok((unused, report))
    }

    /// Every stored key's id and purpose, oldest first.
    #[must_use]
    pub fn keys(&self) -> Vec<(u64, Purpose)> {
        self.lock()
            .entries
            .iter()
            .map(|e| (e.id, e.purpose))
            .collect()
    }

    /// The KEK's id.
    #[must_use]
    pub fn kek_id(&self) -> String {
        self.lock().provider.id()
    }

    fn add(&self, g: &mut Inner, purpose: Purpose) -> Result<Arc<DataKey>> {
        let id = loop {
            let id = random_id()?;
            if g.entries.iter().all(|e| e.id != id) && id != self.temp.id {
                break id;
            }
        };
        let secret = Secret::random()?;
        let wrapped = g.provider.wrap(&purpose.context(id), &secret)?;
        let mut entries = g.entries.clone();
        entries.push(Entry {
            id,
            purpose,
            wrapped,
        });
        self.persist(g.provider.as_ref(), &entries)?;
        g.entries = entries;
        let k = Arc::new(DataKey {
            id,
            purpose,
            secret,
        });
        g.cache.insert(id, k.clone());
        Ok(k)
    }

    fn persist(&self, provider: &dyn KeyProvider, entries: &[Entry]) -> Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let mut s = format!("{FIRST_LINE}\nkek {}\n", provider.id());
        for e in entries {
            let (kind, tenant) = match e.purpose {
                Purpose::Node => ("node", "-".to_string()),
                Purpose::Tenant(t) => ("tenant", t.to_string()),
                Purpose::Temp => continue,
            };
            let _ = writeln!(s, "{:016x} {kind} {tenant} {}", e.id, hex(&e.wrapped));
        }
        write_atomically(path, s.as_bytes())
    }
}

fn unwrap_cached(g: &mut Inner, id: u64) -> Result<Arc<DataKey>> {
    if let Some(k) = g.cache.get(&id) {
        return Ok(k.clone());
    }
    let Some(e) = g.entries.iter().find(|e| e.id == id) else {
        return Err(err(format!(
            "a file is sealed with key {id:016x}, which this node's keyring doesn't hold \
             (another node's file, or a destroyed key)"
        )));
    };
    let secret = g.provider.unwrap(&e.purpose.context(id), &e.wrapped)?;
    let k = Arc::new(DataKey {
        id,
        purpose: e.purpose,
        secret,
    });
    g.cache.insert(id, k.clone());
    Ok(k)
}

fn parse(s: &str, path: &Path, provider: &dyn KeyProvider) -> Result<Vec<Entry>> {
    let bad = |what: &str| err(format!("{}: {what}", path.display()));
    let mut lines = s.lines();
    if lines.next() != Some(FIRST_LINE) {
        return Err(bad("not a keyring"));
    }
    let kek = lines
        .next()
        .and_then(|l| l.strip_prefix("kek "))
        .ok_or_else(|| bad("no KEK line"))?;
    if kek != provider.id() {
        return Err(bad(&format!(
            "wrapped by the key-encryption key {kek}, but this process has {} \
             (SPRIGDB_KEK / SPRIGDB_KEK_FILE name another key)",
            provider.id()
        )));
    }
    let mut out = Vec::new();
    for l in lines.filter(|l| !l.trim().is_empty()) {
        let f: Vec<&str> = l.split(' ').collect();
        let [id, kind, tenant, wrapped] = f[..] else {
            return Err(bad("a damaged line"));
        };
        let id = u64::from_str_radix(id, 16).map_err(|_| bad("a damaged key id"))?;
        let purpose = match kind {
            "node" => Purpose::Node,
            "tenant" => Purpose::Tenant(tenant.parse().map_err(|_| bad("a damaged tenant"))?),
            _ => return Err(bad("an unknown key purpose")),
        };
        let wrapped = unhex(wrapped).ok_or_else(|| bad("a damaged wrapped key"))?;
        out.push(Entry {
            id,
            purpose,
            wrapped,
        });
    }
    Ok(out)
}

/// Replaces `path` with `bytes`: written beside, synced, renamed, and the
/// directory synced.
///
/// # Errors
/// Any step failed; `path` then holds what it held before.
pub fn write_atomically(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt as _;
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(dir).map_err(|e| err(format!("create {}: {e}", dir.display())))?;
    let tmp = path.with_extension("new");
    let w = || -> std::io::Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)?;
        std::fs::File::open(dir)?.sync_all()
    };
    w().map_err(|e| err(format!("write {}: {e}", path.display())))
}
