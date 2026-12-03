//! Sharding pins and advice in SQL (`SPRIG PIN t ...`, `SPRIG UNPIN t`,
//! `SPRIG SHOW ADVICE`, `SPRIG SHOW PINS`): they read and wrote a MariaDB
//! cluster's sharding tables, so every tenant gets 39960 ([`not_on_engine`];
//! its tables split as engine shards instead). A prepared one still
//! describes its columns ([`advice_columns`], [`pins_columns`]).

use sprig_common::{SprigCode, SprigError};
use sprig_proto_mysql::ColumnDef;

use crate::pipeline::{int_column, text_column};

/// 39960 for a tenant without a MariaDB cluster (SE765): pins and the
/// sharding advisor's runs are rows of a cluster's catalog tables
/// (`group_pins`, `advisor_runs`), which the engine catalog doesn't have;
/// an engine tenant's tables split as engine shards instead.
#[must_use]
pub fn not_on_engine() -> SprigError {
    SprigError::new(
        SprigCode::NotOnEngine,
        "SPRIG PIN, SPRIG UNPIN, SPRIG SHOW PINS and SPRIG SHOW ADVICE need a tenant with a \
         MariaDB cluster: they read and write that cluster's sharding tables. This tenant's \
         data is on the storage engine, whose tables split into engine shards instead",
    )
}

/// `SPRIG SHOW ADVICE`'s columns.
#[must_use]
pub fn advice_columns(charset: u16) -> Vec<ColumnDef> {
    let mut cols = vec![int_column("RUN_ID", true)];
    cols.extend(
        [
            "CAUSE",
            "MODE",
            "STATUS",
            "VERDICT",
            "BEST_SCORE",
            "RUNNER_UP_SCORE",
            "CONFIDENCE",
            "UNITS_SAMPLED",
            "DECISION_ID",
            "CREATED_AT",
            "GROUP_NAME",
            "GROUP_KEY",
            "TABLE_SCHEMA",
            "TABLE_NAME",
            "ROUTING",
            "KEY_COLUMNS",
            "PARENT_TABLE",
            "PIN",
        ]
        .iter()
        .map(|n| text_column(n, charset)),
    );
    cols
}

/// `SPRIG SHOW PINS`'s columns.
#[must_use]
pub fn pins_columns(charset: u16) -> Vec<ColumnDef> {
    [
        "TABLE_SCHEMA",
        "TABLE_NAME",
        "PIN",
        "KEY_COLUMNS",
        "PARENT_SCHEMA",
        "PARENT_TABLE",
        "PINNED_BY",
        "PINNED_AT",
    ]
    .iter()
    .map(|n| text_column(n, charset))
    .collect()
}
