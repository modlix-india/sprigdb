//! Compiles the docs pack this source tree builds into the binary: the
//! values of `docs/pack.sha256` (its contents' and model's digests, and the
//! pack's own SHA-256 when known) become `SPRIG_DOCS_PIN_*` environment
//! values that `sprig_docs::pack::pinned` reads.
//!
//! - `SPRIG_DOCS_PACK_SHA256=<64 hex>` at build time overrides the file's
//!   `pack` value (a release built where the pack's bytes differ), and
//!   `SPRIG_DOCS_PACK_SHA256=none` compiles nothing in.
//! - Without the file (a copy of the crate outside this repository) no
//!   hash is compiled in, and a node serves any pack whose own checksum
//!   holds. Cargo then runs this script on every build, so the file is
//!   seen as soon as it appears.
//! - Without the file and without `SPRIG_DOCS_PACK_SHA256`, a release-profile
//!   build fails and any other build warns; `SPRIG_DOCS_PACK_SHA256=none`
//!   builds unpinned on purpose.
//! - A file that doesn't parse fails the build.
//! - `SPRIG_DOCS_BUILD_PROFILE` is cargo's `PROFILE` (`release` or `debug`),
//!   which `docs.pack_mismatch = auto` decides by.

#[allow(dead_code, unreachable_pub, missing_docs)]
#[path = "src/pinfile.rs"]
mod pinfile;

use std::path::PathBuf;

fn main() {
    let dir = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").unwrap_or_default());
    let path = dir.join("../../docs").join(pinfile::FILE_NAME);
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-env-changed=SPRIG_DOCS_PACK_SHA256");
    // Only the file, whether it exists or not: a change to the pages alone
    // doesn't rebuild the crates above this one, and a file added later is
    // seen (cargo runs this script on every build while the file is
    // missing).
    println!("cargo::rerun-if-changed={}", path.display());
    let file = if path.is_file() {
        let text =
            std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        Some(pinfile::PinFile::parse(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display())))
    } else {
        None
    };
    let over = std::env::var("SPRIG_DOCS_PACK_SHA256").ok();
    let pack = match (over.as_deref().map(str::trim), &file) {
        (Some("none"), _) => String::new(),
        (Some(h), _) if !h.is_empty() => {
            assert!(
                h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()),
                "SPRIG_DOCS_PACK_SHA256 must be 64 hexadecimal digits or `none`"
            );
            h.to_ascii_lowercase()
        }
        (_, Some(f)) => f.pack.clone(),
        (_, None) => String::new(),
    };
    let get = |f: fn(&pinfile::PinFile) -> &str| file.as_ref().map_or("", f).to_owned();
    let none = over.as_deref().map(str::trim) == Some("none");
    // `docs.pack_mismatch = auto` decides by the profile (a custom profile
    // counts as the one it inherits from), not by debug assertions.
    let profile = std::env::var("PROFILE").unwrap_or_default();
    println!("cargo::rustc-env=SPRIG_DOCS_BUILD_PROFILE={profile}");
    // No file and no hash given: nothing would be compiled in, and a node
    // would serve any pack whose own checksum holds. A release build fails
    // instead, unless that is asked for with `none`.
    if file.is_none() && over.as_deref().is_none_or(|h| h.trim().is_empty()) {
        let msg = format!(
            "{} is missing, so this build pins no docs pack (a node serves any pack whose own \
             checksum holds); set SPRIG_DOCS_PACK_SHA256=none to build unpinned on purpose",
            path.display()
        );
        assert!(profile != "release", "{msg}");
        println!("cargo::warning={msg}");
    }
    let values = if none {
        [
            ("SPRIG_DOCS_PIN_PACK", String::new()),
            ("SPRIG_DOCS_PIN_VERSION", String::new()),
            ("SPRIG_DOCS_PIN_CONTENT", String::new()),
            ("SPRIG_DOCS_PIN_MODEL_SHA256", String::new()),
        ]
    } else {
        [
            ("SPRIG_DOCS_PIN_PACK", pack),
            ("SPRIG_DOCS_PIN_VERSION", get(|f| &f.version)),
            ("SPRIG_DOCS_PIN_CONTENT", get(|f| &f.content)),
            ("SPRIG_DOCS_PIN_MODEL_SHA256", get(|f| &f.model_sha256)),
        ]
    };
    for (k, v) in values {
        println!("cargo::rustc-env={k}={v}");
    }
}
