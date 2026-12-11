//! A Tantivy directory whose files are sealed (encryption at rest,
//! SE2074): under an encrypted engine's data directory, the full-text
//! index's files are written and read through the seal seam
//! ([`sprig_common::seal`]) with the unit's key.
//!
//! Tantivy maps its files into memory by default; a sealed file can't be
//! mapped, so reads decrypt into owned buffers, one per range Tantivy asks
//! for (a term dictionary block, a postings list, a stored document
//! block). Writes are sequential and sealed as they go. Locks, deletes and
//! directory syncs go to Tantivy's own directory over the same path; the
//! index is reloaded by the caller (no watch).

use std::io::{self, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sprig_common::seal::{FileSealer, SealedIo};
use tantivy::HasLen;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    AntiCallToken, Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, OwnedBytes,
    TerminatingWrite, WatchCallback, WatchHandle, WritePtr,
};

/// See the module docs.
#[derive(Clone)]
pub struct SealedDir {
    root: PathBuf,
    files: Arc<dyn FileSealer>,
    plain: MmapDirectory,
}

impl std::fmt::Debug for SealedDir {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SealedDir({})", self.root.display())
    }
}

impl SealedDir {
    /// The directory `root` (it must exist), its files sealed by `files`.
    ///
    /// # Errors
    /// Tantivy's, when `root` isn't a directory.
    pub fn open(root: &Path, files: Arc<dyn FileSealer>) -> tantivy::Result<Self> {
        Ok(Self {
            root: root.to_path_buf(),
            files,
            plain: MmapDirectory::open(root)?,
        })
    }

    fn full(&self, path: &Path) -> PathBuf {
        self.root.join(path)
    }
}

/// An open sealed file: ranges read and decrypted into owned buffers.
#[derive(Debug)]
struct Handle {
    io: Box<dyn SealedIo>,
    len: usize,
}

impl HasLen for Handle {
    fn len(&self) -> usize {
        self.len
    }
}

impl FileHandle for Handle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        let end = range.end.min(self.len);
        if range.start > end {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "Invalid range"));
        }
        let mut buf = vec![0u8; end - range.start];
        self.io.read_exact_at(&mut buf, range.start as u64)?;
        Ok(OwnedBytes::new(buf))
    }
}

/// A file being written, sealed as it goes.
struct Writer {
    io: Box<dyn SealedIo>,
    pos: u64,
}

impl Write for Writer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.io.write_all_at(buf, self.pos)?;
        self.pos += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl TerminatingWrite for Writer {
    fn terminate_ref(&mut self, _: AntiCallToken) -> io::Result<()> {
        self.io.sync_all()
    }
}

fn read_err(path: &Path, e: io::Error) -> OpenReadError {
    if e.kind() == io::ErrorKind::NotFound {
        OpenReadError::FileDoesNotExist(path.to_path_buf())
    } else {
        OpenReadError::wrap_io_error(e, path.to_path_buf())
    }
}

impl Directory for SealedDir {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let io = self
            .files
            .open(&self.full(path))
            .map_err(|e| read_err(path, e))?;
        let len = io.len().map_err(|e| read_err(path, e))?;
        let len =
            usize::try_from(len).map_err(|_| read_err(path, io::Error::other("file too large")))?;
        Ok(Arc::new(Handle { io, len }))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.plain.delete(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.plain.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        let full = self.full(path);
        if full.exists() {
            return Err(OpenWriteError::FileAlreadyExists(path.to_path_buf()));
        }
        let io = self
            .files
            .create(&full)
            .map_err(|e| OpenWriteError::wrap_io_error(e, path.to_path_buf()))?;
        Ok(io::BufWriter::new(Box::new(Writer { io, pos: 0 })))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let io = self
            .files
            .open(&self.full(path))
            .map_err(|e| read_err(path, e))?;
        let len = io.len().map_err(|e| read_err(path, e))?;
        let mut buf = vec![0u8; usize::try_from(len).unwrap_or(0)];
        io.read_exact_at(&mut buf, 0)
            .map_err(|e| read_err(path, e))?;
        Ok(buf)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let full = self.full(path);
        let mut name = full.file_name().unwrap_or_default().to_os_string();
        name.push(".sealtmp");
        let tmp = full.with_file_name(name);
        let io = self.files.create(&tmp)?;
        io.write_all_at(data, 0)?;
        io.sync_all()?;
        drop(io);
        std::fs::rename(&tmp, &full)?;
        self.sync_directory()
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.plain.sync_directory()
    }

    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        self.plain.acquire_lock(lock)
    }

    fn watch(&self, _callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
}
