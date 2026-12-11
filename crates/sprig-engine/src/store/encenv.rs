//! RocksDB's encrypted environment over the node keyring (SE2023).
//!
//! `encenv.cc` (built by `build.rs`) gives RocksDB an encryption provider
//! whose file prefix and cipher stream come from the callbacks here: every
//! file RocksDB writes (SST files, the WAL, the MANIFEST, OPTIONS, its info
//! log) starts with a sealed-file header ([`crate::crypt::Header`]) padded to
//! [`PREFIX_LEN`], and its bytes after that are AES-256-CTR under the file's
//! own key from the node key ([`crate::crypt::Purpose::Node`]). RocksDB
//! compresses blocks before they reach the file, so compression is kept; its
//! block cache holds plaintext, so cached reads cost nothing more.
//!
//! The callbacks never unwind into C++: a panic or an error returns a
//! failure RocksDB reports as an I/O or corruption error.
#![allow(unsafe_code)] // the FFI seam to the C++ shim; each block says why it is sound

use std::ffi::{c_char, c_int, c_void};
use std::sync::Arc;

use sprig_common::{Result, SprigError};

use crate::crypt::{FileCipher, Header, Keyring, Purpose};

/// RocksDB's prefix per file: one page, so blocks stay page aligned.
pub const PREFIX_LEN: usize = 4096;

#[repr(C)]
struct Callbacks {
    ctx: *mut c_void,
    new_prefix: extern "C" fn(*mut c_void, *mut c_char, usize) -> c_int,
    open_cipher: extern "C" fn(*mut c_void, *const c_char, usize) -> *mut c_void,
    apply: extern "C" fn(*mut c_void, u64, *mut c_char, usize),
    free_cipher: extern "C" fn(*mut c_void),
    free_ctx: extern "C" fn(*mut c_void),
}

unsafe extern "C" {
    fn sprig_env_new(cb: Callbacks, prefix_len: usize) -> *mut rust_librocksdb_sys::rocksdb_env_t;
}

extern "C" fn new_prefix(ctx: *mut c_void, prefix: *mut c_char, len: usize) -> c_int {
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: `ctx` is the `Arc<Keyring>` leaked by `encrypted_env`,
        // alive until `free_ctx`; RocksDB calls this only before that.
        let ring = unsafe { &*(ctx as *const Keyring) };
        // SAFETY: RocksDB hands a buffer of `len` writable bytes.
        let out = unsafe { std::slice::from_raw_parts_mut(prefix.cast::<u8>(), len) };
        if len < crate::crypt::file::HEADER_BYTES {
            return 1;
        }
        let Ok(key) = ring.writer_key(Purpose::Node) else {
            tracing::error!("encryption: no node key for a new RocksDB file");
            return 1;
        };
        let Ok(c) = FileCipher::new(&key) else {
            return 1;
        };
        out.fill(0);
        out[..crate::crypt::file::HEADER_BYTES].copy_from_slice(&c.header().encode());
        0
    }));
    r.unwrap_or(1)
}

extern "C" fn open_cipher(ctx: *mut c_void, prefix: *const c_char, len: usize) -> *mut c_void {
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: as in `new_prefix`.
        let ring = unsafe { &*(ctx as *const Keyring) };
        // SAFETY: RocksDB hands the `len` prefix bytes it read.
        let head = unsafe { std::slice::from_raw_parts(prefix.cast::<u8>(), len) };
        match Header::decode(head) {
            Ok(Some(h)) => match ring
                .by_id(h.key_id)
                .and_then(|k| FileCipher::with_header(&k, h))
            {
                Ok(c) => Box::into_raw(Box::new(c)).cast::<c_void>(),
                Err(e) => {
                    tracing::error!(error = %e, "encryption: a RocksDB file doesn't open");
                    std::ptr::null_mut()
                }
            },
            Ok(None) => {
                tracing::error!("encryption: a plaintext RocksDB file in an encrypted store");
                std::ptr::null_mut()
            }
            Err(e) => {
                tracing::error!(error = %e, "encryption: a RocksDB file's header");
                std::ptr::null_mut()
            }
        }
    }));
    r.unwrap_or(std::ptr::null_mut())
}

extern "C" fn apply(cipher: *mut c_void, offset: u64, data: *mut c_char, len: usize) {
    if len == 0 {
        return;
    }
    // SAFETY: `cipher` came from `open_cipher` and lives until
    // `free_cipher`; RocksDB hands `len` bytes it owns for the call.
    // `FileCipher::apply` doesn't panic.
    let c = unsafe { &*(cipher as *const FileCipher) };
    let d = unsafe { std::slice::from_raw_parts_mut(data.cast::<u8>(), len) };
    c.apply(offset, d);
}

extern "C" fn free_cipher(cipher: *mut c_void) {
    if !cipher.is_null() {
        // SAFETY: made by `Box::into_raw` in `open_cipher`, freed once.
        drop(unsafe { Box::from_raw(cipher.cast::<FileCipher>()) });
    }
}

extern "C" fn free_ctx(ctx: *mut c_void) {
    if !ctx.is_null() {
        // SAFETY: made by `Arc::into_raw` in `encrypted_env`, freed once.
        drop(unsafe { Arc::from_raw(ctx as *const Keyring) });
    }
}

/// An Env whose files are sealed with `keyring`'s node key.
///
/// # Errors
/// The shim couldn't build the environment.
pub fn encrypted_env(keyring: &Arc<Keyring>) -> Result<rust_rocksdb::Env> {
    let cb = Callbacks {
        ctx: Arc::into_raw(Arc::clone(keyring))
            .cast_mut()
            .cast::<c_void>(),
        new_prefix,
        open_cipher,
        apply,
        free_cipher,
        free_ctx,
    };
    // SAFETY: the shim takes the callbacks by value and calls `free_ctx`
    // once when it lets them go (also on failure).
    let raw = unsafe { sprig_env_new(cb, PREFIX_LEN) };
    if raw.is_null() {
        return Err(SprigError::internal(
            "encryption: RocksDB's encrypted environment",
        ));
    }
    // SAFETY: `raw` is a new `rocksdb_env_t` the shim allocated with the
    // layout of RocksDB's C API; ownership passes to the Env.
    Ok(unsafe { rust_rocksdb::Env::from_raw(raw) })
}
