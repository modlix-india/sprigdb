//! `search.*` settings, registered here so
//! every gateway reads the same keys. Process scope (dc and global) for now.

use std::borrow::Cow;

use sprig_settings::{Apply, HardBounds, Scopes, Setting};

type Text = Cow<'static, str>;

macro_rules! key {
    ($(#[$doc:meta])* $name:ident: $t:ty = $key:literal, $default:expr, $hard:expr, $text:literal) => {
        $(#[$doc])*
        pub static $name: Setting<$t> = Setting {
            key: $key,
            default: $default,
            scopes: Scopes::PROCESS,
            hard: $hard,
            apply: Apply::Live,
            operator_only: false,
            owner: 39,
            doc: $text,
        };
        sprig_settings::register!($name);
    };
}

key!(
    /// `search.wait_timeout_ms`.
    WAIT_TIMEOUT_MS: u64 = "search.wait_timeout_ms", 2000, HardBounds::range(0, 600_000),
    "Longest consistency wait"
);
key!(
    /// `search.default_consistency`.
    DEFAULT_CONSISTENCY: Text = "search.default_consistency", Cow::Borrowed("stale_ok"), HardBounds::NONE,
    "stale_ok, own_writes or latest"
);
key!(
    /// `search.scoring`.
    SCORING: Text = "search.scoring", Cow::Borrowed("global"), HardBounds::NONE,
    "global or local statistics"
);
key!(
    /// `search.max_window`.
    MAX_WINDOW: u64 = "search.max_window", 10_000, HardBounds::range(1, 10_000_000),
    "Hits read per query"
);
key!(
    /// `search.highlight_chars`.
    HIGHLIGHT_CHARS: u64 = "search.highlight_chars", 150, HardBounds::range(20, 10_000),
    "Fragment length"
);
key!(
    /// `search.fulltext_ddl`.
    FULLTEXT_DDL: Text = "search.fulltext_ddl", Cow::Borrowed("convert"), HardBounds::NONE,
    "MySQL FULLTEXT DDL: convert, mariadb or reject"
);
key!(
    /// `search.max_indexes_per_object`.
    MAX_INDEXES_PER_OBJECT: u64 = "search.max_indexes_per_object", 4, HardBounds::range(1, 64),
    "Search indexes per object"
);

key!(
    /// `search.overfetch_factor`.
    OVERFETCH_FACTOR: u64 = "search.overfetch_factor", 3, HardBounds::range(1, 100),
    "Page multiplier for residual filters and facets"
);
key!(
    /// `search.like_acceleration`.
    LIKE_ACCELERATION: bool = "search.like_acceleration", false, HardBounds::NONE,
    "Serve infix LIKE from SUBSTRING fields of search indexes"
);
