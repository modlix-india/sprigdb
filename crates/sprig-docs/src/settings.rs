//! The `docs.*` settings: the docs pack each gateway reads into memory and
//! searches (and that a controller with MariaDB clusters loads into them). Every key is an operator's,
//! at dc or global scope, and applies live.

use std::borrow::Cow;

use sprig_settings::{Apply, HardBounds, Scopes, Setting};

/// The chapter that owns the keys.
const OWNER: u8 = 55;

/// `docs.enabled`.
pub static ENABLED: Setting<bool> = Setting {
    key: "docs.enabled",
    default: true,
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "Serve docs search from the docs pack (the REST call, pages and the sprig_docs database); each node reads the pack into memory",
};
sprig_settings::register!(ENABLED);

/// `docs.keep_versions`.
pub static KEEP_VERSIONS: Setting<u64> = Setting {
    key: "docs.keep_versions",
    default: 2,
    scopes: Scopes::PROCESS,
    hard: HardBounds::range(1, 20),
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "Releases of the docs kept on each MariaDB cluster, the running one included (2: current and previous, for a rollback); engine nodes serve their own release from memory",
};
sprig_settings::register!(KEEP_VERSIONS);

/// `docs.pack_path`.
pub static PACK_PATH: Setting<Cow<'static, str>> = Setting {
    key: "docs.pack_path",
    default: Cow::Borrowed(""),
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "The docs pack each node reads (and a controller with MariaDB clusters loads); empty: sprig-docs-<version>.pack next to the sprigdb binary",
};
sprig_settings::register!(PACK_PATH);

/// `docs.pack_mismatch`.
pub static PACK_MISMATCH: Setting<Cow<'static, str>> = Setting {
    key: "docs.pack_mismatch",
    default: Cow::Borrowed("auto"),
    scopes: Scopes::PROCESS,
    hard: HardBounds::one_of(&["auto", "refuse", "serve"]),
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "What a node (and the controller's docs readers) does with a docs pack that isn't the one compiled into its binary (docs/pack.sha256 at build time; the same pages and model built elsewhere count as that pack): refuse (docs search answers from elsewhere or 39989), serve (with the docs.pack.unverified warning and sprig_docs_pack_verified 0), or auto: refuse in a release-profile build, serve in any other",
};
sprig_settings::register!(PACK_MISMATCH);

/// Whether a node refuses a pack that isn't the one its binary was built
/// for: `docs.pack_mismatch`'s value, `auto` deciding by the build
/// (`release`: a release-profile build, [`release_profile`]).
#[must_use]
pub fn refuses_mismatch(value: &str, release: bool) -> bool {
    match value.trim() {
        "refuse" => true,
        "serve" => false,
        _ => release,
    }
}

/// Whether this binary was built with the release profile (or a profile
/// that inherits from it): cargo's `PROFILE` when sprig-docs was built,
/// whatever its debug assertions. `docs.pack_mismatch = auto` refuses a
/// mismatched pack in such a build.
#[must_use]
pub fn release_profile() -> bool {
    env!("SPRIG_DOCS_BUILD_PROFILE") == "release"
}

/// `docs.search_limit`.
pub static SEARCH_LIMIT: Setting<u64> = Setting {
    key: "docs.search_limit",
    default: 8,
    scopes: Scopes::PROCESS,
    hard: HardBounds::range(1, 50),
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "Hits a docs search returns when the request gives no limit (at most 50 either way)",
};
sprig_settings::register!(SEARCH_LIMIT);

/// `docs.embed_queries`.
pub static EMBED_QUERIES: Setting<bool> = Setting {
    key: "docs.embed_queries",
    default: true,
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "Embed docs search queries with the bundled model for hybrid search; off: keyword search only (the model is never loaded)",
};
sprig_settings::register!(EMBED_QUERIES);

/// `docs.embed_threads`.
pub static EMBED_THREADS: Setting<u64> = Setting {
    key: "docs.embed_threads",
    default: 2,
    scopes: Scopes::PROCESS,
    hard: HardBounds::range(1, 64),
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "CPU threads the gateway's embedding model may use for one docs query",
};
sprig_settings::register!(EMBED_THREADS);

/// `docs.model_dir`.
pub static MODEL_DIR: Setting<Cow<'static, str>> = Setting {
    key: "docs.model_dir",
    default: Cow::Borrowed(""),
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "The embedding model's directory (config.json, tokenizer.json, model.safetensors); empty: models/bge-small-en-v1.5 next to the sprigdb binary",
};
sprig_settings::register!(MODEL_DIR);

/// The default pack file name for `version`: `sprig-docs-<version>.pack`.
#[must_use]
pub fn pack_file_name(version: &str) -> String {
    format!("sprig-docs-{version}.pack")
}

/// The model directory's default name, under the binary's directory.
pub const DEFAULT_MODEL_DIR: &str = "models/bge-small-en-v1.5";

/// `name` in the running binary's directory, when it can be found.
#[must_use]
pub fn next_to_binary(name: &str) -> Option<std::path::PathBuf> {
    let exe = std::env::current_exe().ok()?;
    Some(exe.parent()?.join(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mismatched_pack_is_refused_in_release_builds_by_default() {
        assert_eq!(PACK_MISMATCH.default, "auto");
        assert!(refuses_mismatch("auto", true));
        assert!(!refuses_mismatch("auto", false));
        assert!(refuses_mismatch("refuse", false));
        assert!(!refuses_mismatch("serve", true));
    }
}
