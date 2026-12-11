//! The seam through which crates that don't depend on the engine (vector
//! and full-text indexes) read and write their files sealed (encryption at
//! rest, SE2073).
//!
//! A [`FileSealer`] opens and creates one owner's files, each a
//! [`SealedIo`] read and written at plaintext offsets. The engine's sealer
//! (`sprig_engine::crypt::Sealer`) implements it with the owner's key; with
//! none, [`PlainFiles`] reads and writes files as they are. [`SeqReader`]
//! and [`SeqWriter`] give sequential readers and writers (a `BufReader` or
//! `BufWriter` over one) for formats written as a stream.
//!
//! **Which sealer** ([`files_for`]). An encrypted engine registers its data
//! directory ([`register`]) with a [`DirSealer`] that picks the key from a
//! path under it (the unit in `u<unit>`). Code that writes files under the
//! directory asks [`files_for`] with the path: the longest registered
//! directory holding it answers, and paths under none are plain. So the
//! index code needs no keys passed down, and every engine of a process
//! (tests, restore scratch engines) seals its own files with its own keys.

use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

/// A file read and written at plaintext offsets, sealed or not.
pub trait SealedIo: Send + Sync + std::fmt::Debug {
    /// Reads at `offset`; returns the bytes read (fewer at the end).
    ///
    /// # Errors
    /// The read failed.
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;

    /// Fills `buf` from `offset`.
    ///
    /// # Errors
    /// The read failed, or the file ends first.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let mut done = 0;
        while done < buf.len() {
            match self.read_at(&mut buf[done..], offset + done as u64) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Writes all of `buf` at `offset`.
    ///
    /// # Errors
    /// The write failed.
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()>;

    /// The plaintext length.
    ///
    /// # Errors
    /// The file's metadata can't be read.
    fn len(&self) -> io::Result<u64>;

    /// Whether it holds nothing.
    ///
    /// # Errors
    /// The file's metadata can't be read.
    fn is_empty(&self) -> io::Result<bool> {
        self.len().map(|n| n == 0)
    }

    /// Syncs data and metadata.
    ///
    /// # Errors
    /// The sync failed.
    fn sync_all(&self) -> io::Result<()>;
}

/// Opens and creates one owner's files.
pub trait FileSealer: Send + Sync + std::fmt::Debug {
    /// Creates (or truncates) the file at `path` for reading and writing.
    ///
    /// # Errors
    /// The file can't be created, or its key had.
    fn create(&self, path: &Path) -> io::Result<Box<dyn SealedIo>>;

    /// Opens the file at `path` for reading.
    ///
    /// # Errors
    /// The file can't be opened, or its key isn't held.
    fn open(&self, path: &Path) -> io::Result<Box<dyn SealedIo>>;

    /// Whether new files are sealed.
    fn sealed(&self) -> bool;
}

/// Files read and written as they are (no encryption).
#[derive(Debug, Clone, Copy, Default)]
pub struct PlainFiles;

impl PlainFiles {
    /// As an `Arc<dyn FileSealer>`.
    #[must_use]
    pub fn shared() -> Arc<dyn FileSealer> {
        Arc::new(PlainFiles)
    }
}

impl SealedIo for std::fs::File {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        std::os::unix::fs::FileExt::read_at(self, buf, offset)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(self, buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(self, buf, offset)
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    fn sync_all(&self) -> io::Result<()> {
        std::fs::File::sync_all(self)
    }
}

impl FileSealer for PlainFiles {
    fn create(&self, path: &Path) -> io::Result<Box<dyn SealedIo>> {
        let f = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        Ok(Box::new(f))
    }

    fn open(&self, path: &Path) -> io::Result<Box<dyn SealedIo>> {
        Ok(Box::new(std::fs::File::open(path)?))
    }

    fn sealed(&self) -> bool {
        false
    }
}

/// Reads a [`SealedIo`] from a position on (`Read` and `Seek`).
#[derive(Debug)]
pub struct SeqReader<F: std::ops::Deref<Target = dyn SealedIo>> {
    f: F,
    pos: u64,
}

impl<F: std::ops::Deref<Target = dyn SealedIo>> SeqReader<F> {
    /// A reader of `f` from its start.
    pub fn new(f: F) -> Self {
        Self { f, pos: 0 }
    }
}

impl<F: std::ops::Deref<Target = dyn SealedIo>> Read for SeqReader<F> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.f.read_at(buf, self.pos)?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl<F: std::ops::Deref<Target = dyn SealedIo>> Seek for SeqReader<F> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let new = match to {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
            SeekFrom::End(d) => self.f.len()?.checked_add_signed(d),
        };
        self.pos = new.ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok(self.pos)
    }
}

/// Writes a [`SealedIo`] from a position on (`Write`); [`SeqWriter::get`]
/// gives the file back (to sync it, or to write a header at its start).
#[derive(Debug)]
pub struct SeqWriter<F: std::ops::Deref<Target = dyn SealedIo>> {
    f: F,
    pos: u64,
}

impl<F: std::ops::Deref<Target = dyn SealedIo>> SeqWriter<F> {
    /// A writer of `f` from its start.
    pub fn new(f: F) -> Self {
        Self { f, pos: 0 }
    }

    /// The file.
    pub fn get(&self) -> &dyn SealedIo {
        &*self.f
    }

    /// Where the next write goes.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.pos
    }
}

impl<F: std::ops::Deref<Target = dyn SealedIo>> Write for SeqWriter<F> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.f.write_all_at(buf, self.pos)?;
        self.pos += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Picks the sealer for files under a registered directory ([`register`]).
pub trait DirSealer: Send + Sync + std::fmt::Debug {
    /// The sealer for the file at `path` (under the directory).
    fn files_for(&self, path: &Path) -> Arc<dyn FileSealer>;
}

type Registry = Vec<(u64, std::path::PathBuf, Arc<dyn DirSealer>)>;

fn registry() -> std::sync::MutexGuard<'static, Registry> {
    static R: std::sync::Mutex<Registry> = std::sync::Mutex::new(Vec::new());
    R.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A directory's registration: dropped, the directory's files are plain
/// to [`files_for`] again (unless registered anew since).
#[derive(Debug)]
#[must_use = "dropping it ends the registration"]
pub struct Registration(u64);

impl Drop for Registration {
    fn drop(&mut self) {
        registry().retain(|(id, ..)| *id != self.0);
    }
}

/// Registers `dir`: files under it are sealed as `sealer` says, until the
/// registration is dropped. A later registration of the same directory
/// takes over.
pub fn register(dir: &Path, sealer: Arc<dyn DirSealer>) -> Registration {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut r = registry();
    r.retain(|(_, d, _)| d != dir);
    r.push((id, dir.to_path_buf(), sealer));
    Registration(id)
}

/// The sealer for the file at `path`: from the longest registered
/// directory holding it, else [`PlainFiles`].
#[must_use]
pub fn files_for(path: &Path) -> Arc<dyn FileSealer> {
    let found = registry()
        .iter()
        .filter(|(_, d, _)| path.starts_with(d))
        .max_by_key(|(_, d, _)| d.components().count())
        .map(|(_, _, s)| Arc::clone(s));
    match found {
        Some(s) => s.files_for(path),
        None => PlainFiles::shared(),
    }
}

/// Tests of crates behind the seam: a stand-in sealer that XORs every
/// byte with a mask after an 8-byte tag, so a test can see that files go
/// through the seam (no plaintext on disk, read back whole) without the
/// engine's keys.
#[doc(hidden)]
pub mod testing {
    use super::{DirSealer, FileSealer, SealedIo};
    use std::io;
    use std::path::Path;
    use std::sync::Arc;

    const TAG: &[u8; 8] = b"XORSEAL1";

    /// See the module docs.
    #[derive(Debug, Clone, Copy)]
    pub struct XorFiles(pub u8);

    #[derive(Debug)]
    struct XorFile(std::fs::File, u8);

    impl SealedIo for XorFile {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
            let n = std::os::unix::fs::FileExt::read_at(&self.0, buf, offset + 8)?;
            for b in &mut buf[..n] {
                *b ^= self.1;
            }
            Ok(n)
        }

        fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
            let b: Vec<u8> = buf.iter().map(|x| x ^ self.1).collect();
            std::os::unix::fs::FileExt::write_all_at(&self.0, &b, offset + 8)
        }

        fn len(&self) -> io::Result<u64> {
            Ok(self.0.metadata()?.len().saturating_sub(8))
        }

        fn sync_all(&self) -> io::Result<()> {
            self.0.sync_all()
        }
    }

    impl FileSealer for XorFiles {
        fn create(&self, path: &Path) -> io::Result<Box<dyn SealedIo>> {
            let f = std::fs::File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(path)?;
            std::os::unix::fs::FileExt::write_all_at(&f, TAG, 0)?;
            Ok(Box::new(XorFile(f, self.0)))
        }

        fn open(&self, path: &Path) -> io::Result<Box<dyn SealedIo>> {
            let f = std::fs::File::open(path)?;
            let mut t = [0u8; 8];
            std::os::unix::fs::FileExt::read_exact_at(&f, &mut t, 0)?;
            if &t != TAG {
                return Err(io::Error::other("not sealed by XorFiles"));
            }
            Ok(Box::new(XorFile(f, self.0)))
        }

        fn sealed(&self) -> bool {
            true
        }
    }

    impl DirSealer for XorFiles {
        fn files_for(&self, _: &Path) -> Arc<dyn FileSealer> {
            Arc::new(*self)
        }
    }
}

/// Syncs the directory `dir` (after a rename into it).
///
/// # Errors
/// The directory can't be opened or synced.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_files_read_and_write_in_order_and_at_offsets() {
        let dir = std::env::temp_dir().join(format!("sprig-seal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("f");
        let files = PlainFiles::shared();
        let file: Arc<dyn SealedIo> = Arc::from(files.create(&path).unwrap());
        let mut writer = SeqWriter::new(Arc::clone(&file));
        writer.write_all(b"hello, ").unwrap();
        writer.write_all(b"world").unwrap();
        writer.get().write_all_at(b"H", 0).unwrap();
        assert_eq!(writer.position(), 12);
        assert_eq!(std::fs::read(&path).unwrap(), b"Hello, world");
        let mut text = String::new();
        let mut reader = SeqReader::new(files.open(&path).unwrap());
        reader.seek(SeekFrom::Start(7)).unwrap();
        reader.read_to_string(&mut text).unwrap();
        assert_eq!(text, "world");
        assert!(!files.sealed());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[derive(Debug)]
    struct Mark(&'static str);

    #[derive(Debug)]
    struct Marked(&'static str);

    impl FileSealer for Marked {
        fn create(&self, path: &Path) -> io::Result<Box<dyn SealedIo>> {
            PlainFiles.create(path)
        }

        fn open(&self, path: &Path) -> io::Result<Box<dyn SealedIo>> {
            PlainFiles.open(path)
        }

        fn sealed(&self) -> bool {
            !self.0.is_empty()
        }
    }

    impl DirSealer for Mark {
        fn files_for(&self, _: &Path) -> Arc<dyn FileSealer> {
            Arc::new(Marked(self.0))
        }
    }

    #[test]
    fn the_longest_registered_directory_answers_until_dropped() {
        let root = Path::new("/sprig-seal-test/a");
        assert!(!files_for(&root.join("x")).sealed());
        let outer = register(root, Arc::new(Mark("outer")));
        let inner = register(&root.join("b"), Arc::new(Mark("inner")));
        assert!(files_for(&root.join("b/c/d")).sealed());
        assert!(files_for(&root.join("x")).sealed());
        assert!(!files_for(Path::new("/sprig-seal-test/ab/x")).sealed());
        drop(outer);
        assert!(!files_for(&root.join("x")).sealed());
        assert!(files_for(&root.join("b/c")).sealed());
        // A newer registration of the same directory takes over; dropping
        // the older one leaves it.
        let again = register(&root.join("b"), Arc::new(Mark("")));
        drop(inner);
        assert!(!files_for(&root.join("b/c")).sealed());
        drop(again);
    }
}
