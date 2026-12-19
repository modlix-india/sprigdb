//! `information_schema` reads about tables, answered from the engine's
//! definitions.
//!
//! The name layer turns a client's `information_schema` query into one over
//! derived tables that read MariaDB's own views restricted to the tenant's
//! physical schemas. No table exists on MariaDB, so the engine answers that
//! query instead: it builds MariaDB 11.8's `TABLES`, `COLUMNS`,
//! `STATISTICS`, `TABLE_CONSTRAINTS`, `KEY_COLUMN_USAGE`,
//! `CHECK_CONSTRAINTS` and `REFERENTIAL_CONSTRAINTS` in memory (the rows of
//! the physical schemas the query names, with MariaDB's values), and runs
//! the whole query on the planner over them. The answer has MariaDB's
//! column definitions for columns read straight from those tables; a query
//! with any other result column, or one the planner can't run, is left to
//! the backend as before.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use sprig_common::ids::DbId;
use sprig_plan::catalog::{ColumnDef, TableDef};
use sprig_plan::mem::MemDb;

use super::catalog::EngineCatalog;
use super::define::{self, Def, Default, KeyKind};
use super::row::Datum;
use super::show::{Answer, coldef};
use super::table::{ColType, collation_named};

/// MariaDB 11.8's columns of the tables built here: (table, column,
/// character set, length, wire type, flags) as its result metadata shows
/// them.
const COLS: &[(&str, &str, u16, u32, u8, u16)] = &[
    ("TABLES", "TABLE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("TABLES", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("TABLES", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("TABLES", "TABLE_TYPE", 224, 256, 0xfd, 0x1001),
    ("TABLES", "ENGINE", 224, 256, 0xfd, 0x1000),
    ("TABLES", "VERSION", 63, 21, 0x08, 0x1020),
    ("TABLES", "ROW_FORMAT", 224, 40, 0xfd, 0x1000),
    ("TABLES", "TABLE_ROWS", 63, 21, 0x08, 0x1020),
    ("TABLES", "AVG_ROW_LENGTH", 63, 21, 0x08, 0x1020),
    ("TABLES", "DATA_LENGTH", 63, 21, 0x08, 0x1020),
    ("TABLES", "MAX_DATA_LENGTH", 63, 21, 0x08, 0x1020),
    ("TABLES", "INDEX_LENGTH", 63, 21, 0x08, 0x1020),
    ("TABLES", "DATA_FREE", 63, 21, 0x08, 0x1020),
    ("TABLES", "AUTO_INCREMENT", 63, 21, 0x08, 0x1020),
    ("TABLES", "CREATE_TIME", 63, 19, 0x0c, 0x1080),
    ("TABLES", "UPDATE_TIME", 63, 19, 0x0c, 0x1080),
    ("TABLES", "CHECK_TIME", 63, 19, 0x0c, 0x1080),
    ("TABLES", "TABLE_COLLATION", 224, 256, 0xfd, 0x1000),
    ("TABLES", "CHECKSUM", 63, 21, 0x08, 0x1020),
    ("TABLES", "CREATE_OPTIONS", 224, 8192, 0xfd, 0x1000),
    ("TABLES", "TABLE_COMMENT", 224, 8192, 0xfd, 0x1001),
    ("TABLES", "MAX_INDEX_LENGTH", 63, 21, 0x08, 0x1020),
    ("TABLES", "TEMPORARY", 224, 4, 0xfd, 0x1000),
    ("COLUMNS", "TABLE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("COLUMNS", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("COLUMNS", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("COLUMNS", "COLUMN_NAME", 224, 256, 0xfd, 0x1001),
    ("COLUMNS", "ORDINAL_POSITION", 63, 21, 0x08, 0x1021),
    ("COLUMNS", "COLUMN_DEFAULT", 224, 786_384, 0xfc, 0x1010),
    ("COLUMNS", "IS_NULLABLE", 224, 12, 0xfd, 0x1001),
    ("COLUMNS", "DATA_TYPE", 224, 256, 0xfd, 0x1001),
    ("COLUMNS", "CHARACTER_MAXIMUM_LENGTH", 63, 21, 0x08, 0x1020),
    ("COLUMNS", "CHARACTER_OCTET_LENGTH", 63, 21, 0x08, 0x1020),
    ("COLUMNS", "NUMERIC_PRECISION", 63, 21, 0x08, 0x1020),
    ("COLUMNS", "NUMERIC_SCALE", 63, 21, 0x08, 0x1020),
    ("COLUMNS", "DATETIME_PRECISION", 63, 21, 0x08, 0x1020),
    ("COLUMNS", "CHARACTER_SET_NAME", 224, 128, 0xfd, 0x1000),
    ("COLUMNS", "COLLATION_NAME", 224, 256, 0xfd, 0x1000),
    ("COLUMNS", "COLUMN_TYPE", 224, 786_420, 0xfc, 0x1011),
    ("COLUMNS", "COLUMN_KEY", 224, 12, 0xfd, 0x1001),
    ("COLUMNS", "EXTRA", 224, 320, 0xfd, 0x1001),
    ("COLUMNS", "PRIVILEGES", 224, 320, 0xfd, 0x1001),
    ("COLUMNS", "COLUMN_COMMENT", 224, 4096, 0xfd, 0x1001),
    ("COLUMNS", "IS_GENERATED", 224, 24, 0xfd, 0x1001),
    (
        "COLUMNS",
        "GENERATION_EXPRESSION",
        224,
        786_384,
        0xfc,
        0x1010,
    ),
    (
        "COLUMNS",
        "IS_SYSTEM_TIME_PERIOD_START",
        224,
        12,
        0xfd,
        0x1001,
    ),
    (
        "COLUMNS",
        "IS_SYSTEM_TIME_PERIOD_END",
        224,
        12,
        0xfd,
        0x1001,
    ),
    // The MySQL port's forms of three columns, computed here instead of by
    // the name layer's regular expressions (see `simplify`); invisible, and
    // last, so `SELECT *` reads the visible ones in order.
    ("COLUMNS", "_sprig_my_type", 224, 786_420, 0xfc, 0x1011),
    ("COLUMNS", "_sprig_my_default", 224, 786_384, 0xfc, 0x1010),
    ("COLUMNS", "_sprig_my_extra", 224, 320, 0xfd, 0x1001),
    // A spatial column's `SRID` (MySQL's `SRS_ID`, SE1851).
    ("COLUMNS", "_sprig_my_srs_id", 63, 10, 0x03, 0x1020),
    ("STATISTICS", "TABLE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("STATISTICS", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("STATISTICS", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("STATISTICS", "NON_UNIQUE", 63, 1, 0x08, 0x1001),
    ("STATISTICS", "INDEX_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("STATISTICS", "INDEX_NAME", 224, 256, 0xfd, 0x1001),
    ("STATISTICS", "SEQ_IN_INDEX", 63, 2, 0x03, 0x1021),
    ("STATISTICS", "COLUMN_NAME", 224, 256, 0xfd, 0x1001),
    ("STATISTICS", "COLLATION", 224, 4, 0xfd, 0x1000),
    ("STATISTICS", "CARDINALITY", 63, 21, 0x08, 0x1000),
    ("STATISTICS", "SUB_PART", 63, 3, 0x08, 0x1000),
    ("STATISTICS", "PACKED", 224, 40, 0xfd, 0x1000),
    ("STATISTICS", "NULLABLE", 224, 12, 0xfd, 0x1001),
    ("STATISTICS", "INDEX_TYPE", 224, 64, 0xfd, 0x1001),
    ("STATISTICS", "COMMENT", 224, 64, 0xfd, 0x1001),
    ("STATISTICS", "INDEX_COMMENT", 224, 4096, 0xfd, 0x1001),
    ("STATISTICS", "IGNORED", 224, 12, 0xfd, 0x1001),
    (
        "TABLE_CONSTRAINTS",
        "CONSTRAINT_CATALOG",
        224,
        2048,
        0xfd,
        0x1001,
    ),
    (
        "TABLE_CONSTRAINTS",
        "CONSTRAINT_SCHEMA",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "TABLE_CONSTRAINTS",
        "CONSTRAINT_NAME",
        224,
        256,
        0xfd,
        0x1001,
    ),
    ("TABLE_CONSTRAINTS", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("TABLE_CONSTRAINTS", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    (
        "TABLE_CONSTRAINTS",
        "CONSTRAINT_TYPE",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "KEY_COLUMN_USAGE",
        "CONSTRAINT_CATALOG",
        224,
        2048,
        0xfd,
        0x1001,
    ),
    (
        "KEY_COLUMN_USAGE",
        "CONSTRAINT_SCHEMA",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "KEY_COLUMN_USAGE",
        "CONSTRAINT_NAME",
        224,
        256,
        0xfd,
        0x1001,
    ),
    ("KEY_COLUMN_USAGE", "TABLE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("KEY_COLUMN_USAGE", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("KEY_COLUMN_USAGE", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("KEY_COLUMN_USAGE", "COLUMN_NAME", 224, 256, 0xfd, 0x1001),
    ("KEY_COLUMN_USAGE", "ORDINAL_POSITION", 63, 10, 0x08, 0x1001),
    (
        "KEY_COLUMN_USAGE",
        "POSITION_IN_UNIQUE_CONSTRAINT",
        63,
        10,
        0x08,
        0x1000,
    ),
    (
        "KEY_COLUMN_USAGE",
        "REFERENCED_TABLE_SCHEMA",
        224,
        256,
        0xfd,
        0x1000,
    ),
    (
        "KEY_COLUMN_USAGE",
        "REFERENCED_TABLE_NAME",
        224,
        256,
        0xfd,
        0x1000,
    ),
    (
        "KEY_COLUMN_USAGE",
        "REFERENCED_COLUMN_NAME",
        224,
        256,
        0xfd,
        0x1000,
    ),
    (
        "CHECK_CONSTRAINTS",
        "CONSTRAINT_CATALOG",
        224,
        2048,
        0xfd,
        0x1001,
    ),
    (
        "CHECK_CONSTRAINTS",
        "CONSTRAINT_SCHEMA",
        224,
        256,
        0xfd,
        0x1001,
    ),
    ("CHECK_CONSTRAINTS", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    (
        "CHECK_CONSTRAINTS",
        "CONSTRAINT_NAME",
        224,
        256,
        0xfd,
        0x1001,
    ),
    ("CHECK_CONSTRAINTS", "LEVEL", 224, 24, 0xfd, 0x1001),
    (
        "CHECK_CONSTRAINTS",
        "CHECK_CLAUSE",
        224,
        786_384,
        0xfc,
        0x1011,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "CONSTRAINT_CATALOG",
        224,
        2048,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "CONSTRAINT_SCHEMA",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "CONSTRAINT_NAME",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "UNIQUE_CONSTRAINT_CATALOG",
        224,
        2048,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "UNIQUE_CONSTRAINT_SCHEMA",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "UNIQUE_CONSTRAINT_NAME",
        224,
        256,
        0xfd,
        0x1000,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "MATCH_OPTION",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "UPDATE_RULE",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "DELETE_RULE",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "TABLE_NAME",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "REFERENCED_TABLE_NAME",
        224,
        256,
        0xfd,
        0x1000,
    ),
    ("SCHEMATA", "CATALOG_NAME", 224, 2048, 0xfd, 0x1001),
    ("SCHEMATA", "SCHEMA_NAME", 224, 256, 0xfd, 0x1001),
    (
        "SCHEMATA",
        "DEFAULT_CHARACTER_SET_NAME",
        224,
        128,
        0xfd,
        0x1001,
    ),
    ("SCHEMATA", "DEFAULT_COLLATION_NAME", 224, 256, 0xfd, 0x1001),
    ("SCHEMATA", "SQL_PATH", 224, 2048, 0xfd, 0x1000),
    ("SCHEMATA", "SCHEMA_COMMENT", 224, 4096, 0xfd, 0x1001),
    ("VIEWS", "TABLE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("VIEWS", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("VIEWS", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("VIEWS", "VIEW_DEFINITION", 224, 786_420, 0xfc, 0x1011),
    ("VIEWS", "CHECK_OPTION", 224, 32, 0xfd, 0x1001),
    ("VIEWS", "IS_UPDATABLE", 224, 12, 0xfd, 0x1001),
    ("VIEWS", "DEFINER", 224, 1536, 0xfd, 0x1001),
    ("VIEWS", "SECURITY_TYPE", 224, 28, 0xfd, 0x1001),
    ("VIEWS", "CHARACTER_SET_CLIENT", 224, 128, 0xfd, 0x1001),
    ("VIEWS", "COLLATION_CONNECTION", 224, 256, 0xfd, 0x1001),
    ("VIEWS", "ALGORITHM", 224, 40, 0xfd, 0x1001),
    ("ROUTINES", "SPECIFIC_NAME", 224, 256, 0xfd, 0x1001),
    ("ROUTINES", "ROUTINE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("ROUTINES", "ROUTINE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("ROUTINES", "ROUTINE_NAME", 224, 256, 0xfd, 0x1001),
    ("ROUTINES", "ROUTINE_TYPE", 224, 52, 0xfd, 0x1001),
    ("ROUTINES", "DATA_TYPE", 224, 256, 0xfd, 0x1001),
    ("ROUTINES", "CHARACTER_MAXIMUM_LENGTH", 63, 21, 0x03, 0x1000),
    ("ROUTINES", "CHARACTER_OCTET_LENGTH", 63, 21, 0x03, 0x1000),
    ("ROUTINES", "NUMERIC_PRECISION", 63, 21, 0x03, 0x1000),
    ("ROUTINES", "NUMERIC_SCALE", 63, 21, 0x03, 0x1000),
    ("ROUTINES", "DATETIME_PRECISION", 63, 21, 0x08, 0x1020),
    ("ROUTINES", "CHARACTER_SET_NAME", 224, 256, 0xfd, 0x1000),
    ("ROUTINES", "COLLATION_NAME", 224, 256, 0xfd, 0x1000),
    ("ROUTINES", "DTD_IDENTIFIER", 224, 786_420, 0xfc, 0x1010),
    ("ROUTINES", "ROUTINE_BODY", 224, 32, 0xfd, 0x1001),
    ("ROUTINES", "ROUTINE_DEFINITION", 224, 786_420, 0xfc, 0x1010),
    ("ROUTINES", "EXTERNAL_NAME", 224, 256, 0xfd, 0x1000),
    ("ROUTINES", "EXTERNAL_LANGUAGE", 224, 256, 0xfd, 0x1000),
    ("ROUTINES", "PARAMETER_STYLE", 224, 32, 0xfd, 0x1001),
    ("ROUTINES", "IS_DETERMINISTIC", 224, 12, 0xfd, 0x1001),
    ("ROUTINES", "SQL_DATA_ACCESS", 224, 256, 0xfd, 0x1001),
    ("ROUTINES", "SQL_PATH", 224, 256, 0xfd, 0x1000),
    ("ROUTINES", "SECURITY_TYPE", 224, 28, 0xfd, 0x1001),
    ("ROUTINES", "CREATED", 63, 19, 0x0c, 0x1081),
    ("ROUTINES", "LAST_ALTERED", 63, 19, 0x0c, 0x1081),
    ("ROUTINES", "SQL_MODE", 224, 32768, 0xfd, 0x1001),
    ("ROUTINES", "ROUTINE_COMMENT", 224, 786_420, 0xfc, 0x1011),
    ("ROUTINES", "DEFINER", 224, 1536, 0xfd, 0x1001),
    ("ROUTINES", "CHARACTER_SET_CLIENT", 224, 128, 0xfd, 0x1001),
    ("ROUTINES", "COLLATION_CONNECTION", 224, 256, 0xfd, 0x1001),
    ("ROUTINES", "DATABASE_COLLATION", 224, 256, 0xfd, 0x1001),
    ("PARAMETERS", "SPECIFIC_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("PARAMETERS", "SPECIFIC_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("PARAMETERS", "SPECIFIC_NAME", 224, 256, 0xfd, 0x1001),
    ("PARAMETERS", "ORDINAL_POSITION", 63, 21, 0x03, 0x1001),
    ("PARAMETERS", "PARAMETER_MODE", 224, 20, 0xfd, 0x1000),
    ("PARAMETERS", "PARAMETER_NAME", 224, 256, 0xfd, 0x1000),
    ("PARAMETERS", "DATA_TYPE", 224, 256, 0xfd, 0x1001),
    (
        "PARAMETERS",
        "CHARACTER_MAXIMUM_LENGTH",
        63,
        21,
        0x03,
        0x1000,
    ),
    ("PARAMETERS", "CHARACTER_OCTET_LENGTH", 63, 21, 0x03, 0x1000),
    ("PARAMETERS", "NUMERIC_PRECISION", 63, 21, 0x03, 0x1000),
    ("PARAMETERS", "NUMERIC_SCALE", 63, 21, 0x03, 0x1000),
    ("PARAMETERS", "DATETIME_PRECISION", 63, 21, 0x08, 0x1020),
    ("PARAMETERS", "CHARACTER_SET_NAME", 224, 256, 0xfd, 0x1000),
    ("PARAMETERS", "COLLATION_NAME", 224, 256, 0xfd, 0x1000),
    ("PARAMETERS", "DTD_IDENTIFIER", 224, 786_420, 0xfc, 0x1011),
    ("PARAMETERS", "ROUTINE_TYPE", 224, 36, 0xfd, 0x1001),
    ("TRIGGERS", "TRIGGER_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("TRIGGERS", "TRIGGER_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("TRIGGERS", "TRIGGER_NAME", 224, 256, 0xfd, 0x1001),
    ("TRIGGERS", "EVENT_MANIPULATION", 224, 24, 0xfd, 0x1001),
    ("TRIGGERS", "EVENT_OBJECT_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("TRIGGERS", "EVENT_OBJECT_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("TRIGGERS", "EVENT_OBJECT_TABLE", 224, 256, 0xfd, 0x1001),
    ("TRIGGERS", "ACTION_ORDER", 63, 4, 0x08, 0x1001),
    ("TRIGGERS", "ACTION_CONDITION", 224, 786_420, 0xfc, 0x1010),
    ("TRIGGERS", "ACTION_STATEMENT", 224, 786_420, 0xfc, 0x1011),
    ("TRIGGERS", "ACTION_ORIENTATION", 224, 36, 0xfd, 0x1001),
    ("TRIGGERS", "ACTION_TIMING", 224, 24, 0xfd, 0x1001),
    (
        "TRIGGERS",
        "ACTION_REFERENCE_OLD_TABLE",
        224,
        256,
        0xfd,
        0x1000,
    ),
    (
        "TRIGGERS",
        "ACTION_REFERENCE_NEW_TABLE",
        224,
        256,
        0xfd,
        0x1000,
    ),
    (
        "TRIGGERS",
        "ACTION_REFERENCE_OLD_ROW",
        224,
        12,
        0xfd,
        0x1001,
    ),
    (
        "TRIGGERS",
        "ACTION_REFERENCE_NEW_ROW",
        224,
        12,
        0xfd,
        0x1001,
    ),
    ("TRIGGERS", "CREATED", 63, 22, 0x0c, 0x1080),
    ("TRIGGERS", "SQL_MODE", 224, 32768, 0xfd, 0x1001),
    ("TRIGGERS", "DEFINER", 224, 1536, 0xfd, 0x1001),
    ("TRIGGERS", "CHARACTER_SET_CLIENT", 224, 128, 0xfd, 0x1001),
    ("TRIGGERS", "COLLATION_CONNECTION", 224, 256, 0xfd, 0x1001),
    ("TRIGGERS", "DATABASE_COLLATION", 224, 256, 0xfd, 0x1001),
    ("EVENTS", "EVENT_CATALOG", 224, 256, 0xfd, 0x1001),
    ("EVENTS", "EVENT_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("EVENTS", "EVENT_NAME", 224, 256, 0xfd, 0x1001),
    ("EVENTS", "DEFINER", 224, 1536, 0xfd, 0x1001),
    ("EVENTS", "TIME_ZONE", 224, 256, 0xfd, 0x1001),
    ("EVENTS", "EVENT_BODY", 224, 32, 0xfd, 0x1001),
    ("EVENTS", "EVENT_DEFINITION", 224, 786_420, 0xfc, 0x1011),
    ("EVENTS", "EVENT_TYPE", 224, 36, 0xfd, 0x1001),
    ("EVENTS", "EXECUTE_AT", 63, 19, 0xc, 0x1080),
    ("EVENTS", "INTERVAL_VALUE", 224, 1024, 0xfd, 0x1000),
    ("EVENTS", "INTERVAL_FIELD", 224, 72, 0xfd, 0x1000),
    ("EVENTS", "SQL_MODE", 224, 32_768, 0xfd, 0x1001),
    ("EVENTS", "STARTS", 63, 19, 0xc, 0x1080),
    ("EVENTS", "ENDS", 63, 19, 0xc, 0x1080),
    ("EVENTS", "STATUS", 224, 72, 0xfd, 0x1001),
    ("EVENTS", "ON_COMPLETION", 224, 48, 0xfd, 0x1001),
    ("EVENTS", "CREATED", 63, 19, 0xc, 0x1081),
    ("EVENTS", "LAST_ALTERED", 63, 19, 0xc, 0x1081),
    ("EVENTS", "LAST_EXECUTED", 63, 19, 0xc, 0x1080),
    ("EVENTS", "EVENT_COMMENT", 224, 256, 0xfd, 0x1001),
    ("EVENTS", "ORIGINATOR", 63, 10, 0x8, 0x1001),
    ("EVENTS", "CHARACTER_SET_CLIENT", 224, 128, 0xfd, 0x1001),
    ("EVENTS", "COLLATION_CONNECTION", 224, 256, 0xfd, 0x1001),
    ("EVENTS", "DATABASE_COLLATION", 224, 256, 0xfd, 0x1001),
    ("PARTITIONS", "TABLE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("PARTITIONS", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("PARTITIONS", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("PARTITIONS", "PARTITION_NAME", 224, 256, 0xfd, 0x1000),
    ("PARTITIONS", "SUBPARTITION_NAME", 224, 256, 0xfd, 0x1000),
    (
        "PARTITIONS",
        "PARTITION_ORDINAL_POSITION",
        63,
        21,
        0x08,
        0x1020,
    ),
    (
        "PARTITIONS",
        "SUBPARTITION_ORDINAL_POSITION",
        63,
        21,
        0x08,
        0x1020,
    ),
    ("PARTITIONS", "PARTITION_METHOD", 224, 72, 0xfd, 0x1000),
    ("PARTITIONS", "SUBPARTITION_METHOD", 224, 48, 0xfd, 0x1000),
    (
        "PARTITIONS",
        "PARTITION_EXPRESSION",
        224,
        786_420,
        0xfc,
        0x1010,
    ),
    (
        "PARTITIONS",
        "SUBPARTITION_EXPRESSION",
        224,
        786_420,
        0xfc,
        0x1010,
    ),
    (
        "PARTITIONS",
        "PARTITION_DESCRIPTION",
        224,
        786_420,
        0xfc,
        0x1010,
    ),
    ("PARTITIONS", "TABLE_ROWS", 63, 21, 0x08, 0x1021),
    ("PARTITIONS", "AVG_ROW_LENGTH", 63, 21, 0x08, 0x1021),
    ("PARTITIONS", "DATA_LENGTH", 63, 21, 0x08, 0x1021),
    ("PARTITIONS", "MAX_DATA_LENGTH", 63, 21, 0x08, 0x1020),
    ("PARTITIONS", "INDEX_LENGTH", 63, 21, 0x08, 0x1021),
    ("PARTITIONS", "DATA_FREE", 63, 21, 0x08, 0x1021),
    ("PARTITIONS", "CREATE_TIME", 63, 19, 0x0c, 0x1080),
    ("PARTITIONS", "UPDATE_TIME", 63, 19, 0x0c, 0x1080),
    ("PARTITIONS", "CHECK_TIME", 63, 19, 0x0c, 0x1080),
    ("PARTITIONS", "CHECKSUM", 63, 21, 0x08, 0x1020),
    ("PARTITIONS", "PARTITION_COMMENT", 224, 320, 0xfd, 0x1001),
    ("PARTITIONS", "NODEGROUP", 224, 48, 0xfd, 0x1001),
    ("PARTITIONS", "TABLESPACE_NAME", 224, 256, 0xfd, 0x1000),
    // The tables that name no schema, and SEQUENCES, built for tenants
    // without MariaDB (`EXTRA_TABLES`), with MariaDB 11.8's metadata.
    (
        "CHARACTER_SETS",
        "CHARACTER_SET_NAME",
        224,
        128,
        0xfd,
        0x1001,
    ),
    (
        "CHARACTER_SETS",
        "DEFAULT_COLLATE_NAME",
        224,
        256,
        0xfd,
        0x1001,
    ),
    ("CHARACTER_SETS", "DESCRIPTION", 224, 240, 0xfd, 0x1001),
    ("CHARACTER_SETS", "MAXLEN", 63, 3, 0x08, 0x1001),
    ("COLLATIONS", "COLLATION_NAME", 224, 256, 0xfd, 0x1001),
    ("COLLATIONS", "CHARACTER_SET_NAME", 224, 128, 0xfd, 0x1000),
    ("COLLATIONS", "ID", 63, 11, 0x08, 0x1000),
    ("COLLATIONS", "IS_DEFAULT", 224, 12, 0xfd, 0x1000),
    ("COLLATIONS", "IS_COMPILED", 224, 12, 0xfd, 0x1001),
    ("COLLATIONS", "SORTLEN", 63, 3, 0x08, 0x1001),
    ("COLLATIONS", "COMMENT", 224, 320, 0xfd, 0x1001),
    (
        "COLLATION_CHARACTER_SET_APPLICABILITY",
        "COLLATION_NAME",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "COLLATION_CHARACTER_SET_APPLICABILITY",
        "CHARACTER_SET_NAME",
        224,
        128,
        0xfd,
        0x1001,
    ),
    (
        "COLLATION_CHARACTER_SET_APPLICABILITY",
        "FULL_COLLATION_NAME",
        224,
        256,
        0xfd,
        0x1001,
    ),
    (
        "COLLATION_CHARACTER_SET_APPLICABILITY",
        "ID",
        63,
        11,
        0x08,
        0x1001,
    ),
    (
        "COLLATION_CHARACTER_SET_APPLICABILITY",
        "IS_DEFAULT",
        224,
        12,
        0xfd,
        0x1001,
    ),
    ("ENGINES", "ENGINE", 224, 256, 0xfd, 0x1001),
    ("ENGINES", "SUPPORT", 224, 32, 0xfd, 0x1001),
    ("ENGINES", "COMMENT", 224, 640, 0xfd, 0x1001),
    ("ENGINES", "TRANSACTIONS", 224, 12, 0xfd, 0x1000),
    ("ENGINES", "XA", 224, 12, 0xfd, 0x1000),
    ("ENGINES", "SAVEPOINTS", 224, 12, 0xfd, 0x1000),
    ("KEYWORDS", "WORD", 224, 256, 0xfd, 0x1000),
    ("SQL_FUNCTIONS", "FUNCTION", 224, 256, 0xfd, 0x1000),
    ("PLUGINS", "PLUGIN_NAME", 224, 256, 0xfd, 0x1001),
    ("PLUGINS", "PLUGIN_VERSION", 224, 80, 0xfd, 0x1001),
    ("PLUGINS", "PLUGIN_STATUS", 224, 64, 0xfd, 0x1001),
    ("PLUGINS", "PLUGIN_TYPE", 224, 320, 0xfd, 0x1001),
    ("PLUGINS", "PLUGIN_TYPE_VERSION", 224, 80, 0xfd, 0x1001),
    ("PLUGINS", "PLUGIN_LIBRARY", 224, 256, 0xfd, 0x1000),
    ("PLUGINS", "PLUGIN_LIBRARY_VERSION", 224, 80, 0xfd, 0x1000),
    ("PLUGINS", "PLUGIN_AUTHOR", 224, 256, 0xfd, 0x1000),
    ("PLUGINS", "PLUGIN_DESCRIPTION", 224, 786_420, 0xfc, 0x1010),
    ("PLUGINS", "PLUGIN_LICENSE", 224, 320, 0xfd, 0x1001),
    ("PLUGINS", "LOAD_OPTION", 224, 256, 0xfd, 0x1001),
    ("PLUGINS", "PLUGIN_MATURITY", 224, 48, 0xfd, 0x1001),
    ("PLUGINS", "PLUGIN_AUTH_VERSION", 224, 320, 0xfd, 0x1000),
    ("ALL_PLUGINS", "PLUGIN_NAME", 224, 256, 0xfd, 0x1001),
    ("ALL_PLUGINS", "PLUGIN_VERSION", 224, 80, 0xfd, 0x1001),
    ("ALL_PLUGINS", "PLUGIN_STATUS", 224, 64, 0xfd, 0x1001),
    ("ALL_PLUGINS", "PLUGIN_TYPE", 224, 320, 0xfd, 0x1001),
    ("ALL_PLUGINS", "PLUGIN_TYPE_VERSION", 224, 80, 0xfd, 0x1001),
    ("ALL_PLUGINS", "PLUGIN_LIBRARY", 224, 256, 0xfd, 0x1000),
    (
        "ALL_PLUGINS",
        "PLUGIN_LIBRARY_VERSION",
        224,
        80,
        0xfd,
        0x1000,
    ),
    ("ALL_PLUGINS", "PLUGIN_AUTHOR", 224, 256, 0xfd, 0x1000),
    (
        "ALL_PLUGINS",
        "PLUGIN_DESCRIPTION",
        224,
        786_420,
        0xfc,
        0x1010,
    ),
    ("ALL_PLUGINS", "PLUGIN_LICENSE", 224, 320, 0xfd, 0x1001),
    ("ALL_PLUGINS", "LOAD_OPTION", 224, 256, 0xfd, 0x1001),
    ("ALL_PLUGINS", "PLUGIN_MATURITY", 224, 48, 0xfd, 0x1001),
    ("ALL_PLUGINS", "PLUGIN_AUTH_VERSION", 224, 320, 0xfd, 0x1000),
    ("FILES", "FILE_ID", 63, 4, 0x08, 0x1001),
    ("FILES", "FILE_NAME", 224, 2048, 0xfd, 0x1000),
    ("FILES", "FILE_TYPE", 224, 80, 0xfd, 0x1001),
    ("FILES", "TABLESPACE_NAME", 224, 256, 0xfd, 0x1000),
    ("FILES", "TABLE_CATALOG", 224, 256, 0xfd, 0x1001),
    ("FILES", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1000),
    ("FILES", "TABLE_NAME", 224, 256, 0xfd, 0x1000),
    ("FILES", "LOGFILE_GROUP_NAME", 224, 256, 0xfd, 0x1000),
    ("FILES", "LOGFILE_GROUP_NUMBER", 63, 4, 0x08, 0x1000),
    ("FILES", "ENGINE", 224, 256, 0xfd, 0x1001),
    ("FILES", "FULLTEXT_KEYS", 224, 256, 0xfd, 0x1000),
    ("FILES", "DELETED_ROWS", 63, 4, 0x08, 0x1000),
    ("FILES", "UPDATE_COUNT", 63, 4, 0x08, 0x1000),
    ("FILES", "FREE_EXTENTS", 63, 4, 0x08, 0x1000),
    ("FILES", "TOTAL_EXTENTS", 63, 4, 0x08, 0x1000),
    ("FILES", "EXTENT_SIZE", 63, 4, 0x08, 0x1001),
    ("FILES", "INITIAL_SIZE", 63, 21, 0x08, 0x1020),
    ("FILES", "MAXIMUM_SIZE", 63, 21, 0x08, 0x1020),
    ("FILES", "AUTOEXTEND_SIZE", 63, 21, 0x08, 0x1020),
    ("FILES", "CREATION_TIME", 63, 19, 0x0c, 0x1080),
    ("FILES", "LAST_UPDATE_TIME", 63, 19, 0x0c, 0x1080),
    ("FILES", "LAST_ACCESS_TIME", 63, 19, 0x0c, 0x1080),
    ("FILES", "RECOVER_TIME", 63, 4, 0x08, 0x1000),
    ("FILES", "TRANSACTION_COUNTER", 63, 4, 0x08, 0x1000),
    ("FILES", "VERSION", 63, 21, 0x08, 0x1020),
    ("FILES", "ROW_FORMAT", 224, 40, 0xfd, 0x1000),
    ("FILES", "TABLE_ROWS", 63, 21, 0x08, 0x1020),
    ("FILES", "AVG_ROW_LENGTH", 63, 21, 0x08, 0x1020),
    ("FILES", "DATA_LENGTH", 63, 21, 0x08, 0x1020),
    ("FILES", "MAX_DATA_LENGTH", 63, 21, 0x08, 0x1020),
    ("FILES", "INDEX_LENGTH", 63, 21, 0x08, 0x1020),
    ("FILES", "DATA_FREE", 63, 21, 0x08, 0x1020),
    ("FILES", "CREATE_TIME", 63, 19, 0x0c, 0x1080),
    ("FILES", "UPDATE_TIME", 63, 19, 0x0c, 0x1080),
    ("FILES", "CHECK_TIME", 63, 19, 0x0c, 0x1080),
    ("FILES", "CHECKSUM", 63, 21, 0x08, 0x1020),
    ("FILES", "STATUS", 224, 80, 0xfd, 0x1001),
    ("FILES", "EXTRA", 224, 1020, 0xfd, 0x1000),
    ("PROFILING", "QUERY_ID", 63, 20, 0x03, 0x1001),
    ("PROFILING", "SEQ", 63, 20, 0x03, 0x1001),
    ("PROFILING", "STATE", 224, 120, 0xfd, 0x1001),
    ("PROFILING", "DURATION", 63, 11, 0xf6, 0x1001),
    ("PROFILING", "CPU_USER", 63, 11, 0xf6, 0x1000),
    ("PROFILING", "CPU_SYSTEM", 63, 11, 0xf6, 0x1000),
    ("PROFILING", "CONTEXT_VOLUNTARY", 63, 20, 0x03, 0x1000),
    ("PROFILING", "CONTEXT_INVOLUNTARY", 63, 20, 0x03, 0x1000),
    ("PROFILING", "BLOCK_OPS_IN", 63, 20, 0x03, 0x1000),
    ("PROFILING", "BLOCK_OPS_OUT", 63, 20, 0x03, 0x1000),
    ("PROFILING", "MESSAGES_SENT", 63, 20, 0x03, 0x1000),
    ("PROFILING", "MESSAGES_RECEIVED", 63, 20, 0x03, 0x1000),
    ("PROFILING", "PAGE_FAULTS_MAJOR", 63, 20, 0x03, 0x1000),
    ("PROFILING", "PAGE_FAULTS_MINOR", 63, 20, 0x03, 0x1000),
    ("PROFILING", "SWAPS", 63, 20, 0x03, 0x1000),
    ("PROFILING", "SOURCE_FUNCTION", 224, 120, 0xfd, 0x1000),
    ("PROFILING", "SOURCE_FILE", 224, 80, 0xfd, 0x1000),
    ("PROFILING", "SOURCE_LINE", 63, 20, 0x03, 0x1000),
    ("SPATIAL_REF_SYS", "SRID", 63, 5, 0x02, 0x1001),
    ("SPATIAL_REF_SYS", "AUTH_NAME", 224, 2048, 0xfd, 0x1001),
    ("SPATIAL_REF_SYS", "AUTH_SRID", 63, 5, 0x03, 0x1001),
    ("SPATIAL_REF_SYS", "SRTEXT", 224, 8192, 0xfd, 0x1001),
    ("SEQUENCES", "SEQUENCE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("SEQUENCES", "SEQUENCE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("SEQUENCES", "SEQUENCE_NAME", 224, 256, 0xfd, 0x1001),
    ("SEQUENCES", "DATA_TYPE", 224, 256, 0xfd, 0x1001),
    ("SEQUENCES", "NUMERIC_PRECISION", 63, 21, 0x03, 0x1001),
    ("SEQUENCES", "NUMERIC_PRECISION_RADIX", 63, 21, 0x03, 0x1000),
    ("SEQUENCES", "NUMERIC_SCALE", 63, 21, 0x03, 0x1000),
    ("SEQUENCES", "START_VALUE", 63, 22, 0xf6, 0x1001),
    ("SEQUENCES", "MINIMUM_VALUE", 63, 22, 0xf6, 0x1001),
    ("SEQUENCES", "MAXIMUM_VALUE", 63, 22, 0xf6, 0x1001),
    ("SEQUENCES", "INCREMENT", 63, 21, 0x08, 0x1001),
    ("SEQUENCES", "CYCLE_OPTION", 224, 12, 0xfd, 0x1001),
    // The privilege, role, variable and status tables (SE642): built from
    // the session (`SessionFacts`).
    ("USER_PRIVILEGES", "GRANTEE", 224, 1540, 0xfd, 0x1001),
    ("USER_PRIVILEGES", "TABLE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("USER_PRIVILEGES", "PRIVILEGE_TYPE", 224, 256, 0xfd, 0x1001),
    ("USER_PRIVILEGES", "IS_GRANTABLE", 224, 12, 0xfd, 0x1001),
    ("SCHEMA_PRIVILEGES", "GRANTEE", 224, 1540, 0xfd, 0x1001),
    (
        "SCHEMA_PRIVILEGES",
        "TABLE_CATALOG",
        224,
        2048,
        0xfd,
        0x1001,
    ),
    ("SCHEMA_PRIVILEGES", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    (
        "SCHEMA_PRIVILEGES",
        "PRIVILEGE_TYPE",
        224,
        256,
        0xfd,
        0x1001,
    ),
    ("SCHEMA_PRIVILEGES", "IS_GRANTABLE", 224, 12, 0xfd, 0x1001),
    ("TABLE_PRIVILEGES", "GRANTEE", 224, 1540, 0xfd, 0x1001),
    ("TABLE_PRIVILEGES", "TABLE_CATALOG", 224, 2048, 0xfd, 0x1001),
    ("TABLE_PRIVILEGES", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("TABLE_PRIVILEGES", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("TABLE_PRIVILEGES", "PRIVILEGE_TYPE", 224, 256, 0xfd, 0x1001),
    ("TABLE_PRIVILEGES", "IS_GRANTABLE", 224, 12, 0xfd, 0x1001),
    ("COLUMN_PRIVILEGES", "GRANTEE", 224, 1540, 0xfd, 0x1001),
    (
        "COLUMN_PRIVILEGES",
        "TABLE_CATALOG",
        224,
        2048,
        0xfd,
        0x1001,
    ),
    ("COLUMN_PRIVILEGES", "TABLE_SCHEMA", 224, 256, 0xfd, 0x1001),
    ("COLUMN_PRIVILEGES", "TABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("COLUMN_PRIVILEGES", "COLUMN_NAME", 224, 256, 0xfd, 0x1001),
    (
        "COLUMN_PRIVILEGES",
        "PRIVILEGE_TYPE",
        224,
        256,
        0xfd,
        0x1001,
    ),
    ("COLUMN_PRIVILEGES", "IS_GRANTABLE", 224, 12, 0xfd, 0x1001),
    ("APPLICABLE_ROLES", "GRANTEE", 224, 1540, 0xfd, 0x1001),
    ("APPLICABLE_ROLES", "ROLE_NAME", 224, 512, 0xfd, 0x1001),
    ("APPLICABLE_ROLES", "IS_GRANTABLE", 224, 12, 0xfd, 0x1001),
    ("APPLICABLE_ROLES", "IS_DEFAULT", 224, 12, 0xfd, 0x1000),
    ("ENABLED_ROLES", "ROLE_NAME", 224, 512, 0xfd, 0x1000),
    ("SESSION_VARIABLES", "VARIABLE_NAME", 224, 256, 0xfd, 0x1001),
    (
        "SESSION_VARIABLES",
        "VARIABLE_VALUE",
        224,
        16384,
        0xfd,
        0x1001,
    ),
    ("GLOBAL_VARIABLES", "VARIABLE_NAME", 224, 256, 0xfd, 0x1001),
    (
        "GLOBAL_VARIABLES",
        "VARIABLE_VALUE",
        224,
        16384,
        0xfd,
        0x1001,
    ),
    ("SYSTEM_VARIABLES", "VARIABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("SYSTEM_VARIABLES", "SESSION_VALUE", 224, 8192, 0xfd, 0x1000),
    ("SYSTEM_VARIABLES", "GLOBAL_VALUE", 224, 8192, 0xfd, 0x1000),
    (
        "SYSTEM_VARIABLES",
        "GLOBAL_VALUE_ORIGIN",
        224,
        256,
        0xfd,
        0x1001,
    ),
    ("SYSTEM_VARIABLES", "DEFAULT_VALUE", 224, 8192, 0xfd, 0x1000),
    ("SYSTEM_VARIABLES", "VARIABLE_SCOPE", 224, 256, 0xfd, 0x1001),
    ("SYSTEM_VARIABLES", "VARIABLE_TYPE", 224, 256, 0xfd, 0x1001),
    (
        "SYSTEM_VARIABLES",
        "VARIABLE_COMMENT",
        224,
        8192,
        0xfd,
        0x1001,
    ),
    (
        "SYSTEM_VARIABLES",
        "NUMERIC_MIN_VALUE",
        224,
        84,
        0xfd,
        0x1000,
    ),
    (
        "SYSTEM_VARIABLES",
        "NUMERIC_MAX_VALUE",
        224,
        84,
        0xfd,
        0x1000,
    ),
    (
        "SYSTEM_VARIABLES",
        "NUMERIC_BLOCK_SIZE",
        224,
        84,
        0xfd,
        0x1000,
    ),
    (
        "SYSTEM_VARIABLES",
        "ENUM_VALUE_LIST",
        224,
        16384,
        0xfc,
        0x1010,
    ),
    ("SYSTEM_VARIABLES", "READ_ONLY", 224, 12, 0xfd, 0x1001),
    (
        "SYSTEM_VARIABLES",
        "COMMAND_LINE_ARGUMENT",
        224,
        256,
        0xfd,
        0x1000,
    ),
    (
        "SYSTEM_VARIABLES",
        "GLOBAL_VALUE_PATH",
        224,
        8192,
        0xfd,
        0x1000,
    ),
    ("SESSION_STATUS", "VARIABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("SESSION_STATUS", "VARIABLE_VALUE", 224, 16384, 0xfd, 0x1001),
    ("GLOBAL_STATUS", "VARIABLE_NAME", 224, 256, 0xfd, 0x1001),
    ("GLOBAL_STATUS", "VARIABLE_VALUE", 224, 16384, 0xfd, 0x1001),
];

/// The tables built here.
pub(crate) const TABLES: [&str; 14] = [
    "SCHEMATA",
    "PARTITIONS",
    "TRIGGERS",
    "EVENTS",
    "ROUTINES",
    "PARAMETERS",
    "TABLES",
    "VIEWS",
    "COLUMNS",
    "STATISTICS",
    "TABLE_CONSTRAINTS",
    "KEY_COLUMN_USAGE",
    "CHECK_CONSTRAINTS",
    "REFERENTIAL_CONSTRAINTS",
];

/// Tables built only for a tenant without MariaDB (another tenant's
/// backend answers them as before): those that name no schema, from the
/// engine's own facts (`super::infoschema_static`), and `SEQUENCES`.
pub(crate) const EXTRA_TABLES: [&str; 23] = [
    "CHARACTER_SETS",
    "COLLATIONS",
    "COLLATION_CHARACTER_SET_APPLICABILITY",
    "ENGINES",
    "KEYWORDS",
    "SQL_FUNCTIONS",
    "PLUGINS",
    "ALL_PLUGINS",
    "FILES",
    "PROFILING",
    "SPATIAL_REF_SYS",
    "SEQUENCES",
    "USER_PRIVILEGES",
    "SCHEMA_PRIVILEGES",
    "TABLE_PRIVILEGES",
    "COLUMN_PRIVILEGES",
    "APPLICABLE_ROLES",
    "ENABLED_ROLES",
    "SESSION_VARIABLES",
    "GLOBAL_VARIABLES",
    "SYSTEM_VARIABLES",
    "SESSION_STATUS",
    "GLOBAL_STATUS",
];

/// The tables of [`EXTRA_TABLES`] whose rows come from the session
/// ([`SessionFacts`]): its grants and roles, variables and status.
/// `GLOBAL_STATUS` has the same rows as `SESSION_STATUS`: the server-wide
/// ones are the tenant's own on this gateway (SE1172), so any user may read
/// it, as on MariaDB (SE1186).
pub(crate) const SESSION_TABLES: [&str; 11] = [
    "USER_PRIVILEGES",
    "SCHEMA_PRIVILEGES",
    "TABLE_PRIVILEGES",
    "COLUMN_PRIVILEGES",
    "APPLICABLE_ROLES",
    "ENABLED_ROLES",
    "SESSION_VARIABLES",
    "GLOBAL_VARIABLES",
    "SYSTEM_VARIABLES",
    "SESSION_STATUS",
    "GLOBAL_STATUS",
];

/// MariaDB's tables that MySQL 8.4 doesn't have: the MySQL port answers
/// 1109 for them, as MySQL does (`SYSTEM_VARIABLES` is refused by the
/// name layer already).
const MARIADB_ONLY: [&str; 4] = [
    "SQL_FUNCTIONS",
    "ALL_PLUGINS",
    "SPATIAL_REF_SYS",
    "SEQUENCES",
];

fn cols_of(
    t: &str,
) -> impl Iterator<Item = &'static (&'static str, &'static str, u16, u32, u8, u16)> + '_ {
    COLS.iter().filter(move |c| c.0 == t)
}

/// [`coldef`] with `table` (as the query writes it) apart from
/// `org_table`.
#[allow(clippy::too_many_arguments)] // a column definition's fields
fn coldef_in(
    schema: &str,
    table: &str,
    org_table: &str,
    name: &str,
    org: &str,
    charset: u16,
    len: u32,
    ty: u8,
    flags: u16,
    decimals: u8,
) -> Bytes {
    let d = coldef(
        schema, org_table, name, org, charset, len, ty, flags, decimals,
    );
    if table == org_table {
        return d;
    }
    // Replace the first table field (after the catalog and the schema).
    let mut out = bytes::BytesMut::with_capacity(d.len() + table.len());
    let skip = 1 + 3 + 1 + schema.len();
    out.extend_from_slice(&d[..skip]);
    out.extend_from_slice(&[u8::try_from(table.len()).unwrap_or(0)]);
    out.extend_from_slice(table.as_bytes());
    out.extend_from_slice(&d[skip + 1 + org_table.len()..]);
    out.freeze()
}

/// The planner's definition of table `t`.
fn plan_def(t: &str) -> TableDef {
    let ci = collation_named("utf8mb4_general_ci");
    // Table names compare exactly, as both servers compare them with
    // `lower_case_table_names = 0` (`'testentity'` is not `TestEntity`;
    // Hibernate's schema tools look tables up by name) (SE1355).
    let bin = collation_named("utf8mb4_bin");
    let columns = cols_of(t)
        .map(|&(_, name, _, len, ty, flags)| {
            let cty = match ty {
                0x08 => ColType::Int {
                    bytes: 8,
                    unsigned: flags & 0x20 != 0,
                },
                0x03 => ColType::Int {
                    bytes: 4,
                    unsigned: flags & 0x20 != 0,
                },
                // `SMALLINT`, and `DECIMAL(n, 0)` (whole numbers: a
                // sequence's values, `PROFILING`'s times are never filled).
                0x02 => ColType::Int {
                    bytes: 2,
                    unsigned: flags & 0x20 != 0,
                },
                0xf6 => ColType::Int {
                    bytes: 8,
                    unsigned: false,
                },
                0x0c => ColType::DateTime { fsp: 0 },
                _ => match if name == "TABLE_NAME" { bin } else { ci } {
                    Some(collation) => ColType::VarChar {
                        chars: (len / 4).max(1),
                        collation,
                    },
                    None => ColType::VarBinary {
                        bytes: len.min(65_535),
                    },
                },
            };
            // Both servers' `information_schema` text is `utf8mb3`: a query
            // may collate it so (MySQL Connector/J's `getColumns()`:
            // `IS_NULLABLE COLLATE utf8mb3_general_ci = 'NO'`; SE1489).
            let mb3 = matches!(cty, ColType::VarChar { .. });
            let mut c = ColumnDef::new(name, cty);
            c.mb3 = mb3;
            c.invisible = name.starts_with("_sprig_my_");
            if flags & 1 != 0 { c.not_null() } else { c }
        })
        .collect();
    TableDef {
        schema: "information_schema".into(),
        name: t.into(),
        columns,
        primary: None,
        indexes: Vec::new(),
    }
}

/// A value of a row being built.
#[derive(Clone)]
enum V {
    S(String),
    U(u64),
    I(i64),
    N,
}

fn s(x: impl Into<String>) -> V {
    V::S(x.into())
}

fn row_of(t: &str, vals: &HashMap<&str, V>) -> Vec<Datum> {
    cols_of(t)
        .map(|c| match vals.get(c.1) {
            // A time (a routine's `CREATED`): its value, not its text.
            Some(V::S(x)) if c.4 == 0x0c => super::temporal::datetime_from_str(x.as_bytes())
                .and_then(|r| super::temporal::settle(&r, 0, false))
                .map_or(Datum::Null, Datum::DateTime),
            Some(V::S(x)) => Datum::Str(Bytes::from(x.clone().into_bytes())),
            // A signed column (no UNSIGNED flag) takes a signed value.
            Some(V::U(n)) if c.5 & 0x20 == 0 => Datum::Int(i64::try_from(*n).unwrap_or(i64::MAX)),
            Some(V::U(n)) => Datum::UInt(*n),
            Some(V::I(n)) => Datum::Int(*n),
            Some(V::N) | None => Datum::Null,
        })
        .collect()
}

/// The `COLUMN_DEFAULT` of `information_schema.COLUMNS`: string constants
/// quoted, a nullable column without a default `NULL` (the word), a `NOT
/// NULL` one SQL NULL.
fn is_default(c: &define::Col) -> V {
    if c.generated.is_some() {
        return if c.not_null { V::N } else { s("NULL") };
    }
    match &c.default {
        None | Some(Default::Null) if !c.not_null && !c.auto_inc => s("NULL"),
        None | Some(Default::Null) => V::N,
        Some(Default::Lit(l)) => s(mariadb_quoted(l)),
        Some(Default::Raw(e) | Default::Expr(e)) => s(define::expr::print(e)),
        Some(Default::Now(p)) => s(if *p == 0 {
            "current_timestamp()".to_owned()
        } else {
            format!("current_timestamp({p})")
        }),
    }
}

/// A string constant as MariaDB's `COLUMN_DEFAULT` quotes it: a quote
/// doubled, a backslash, newline, carriage return and NUL escaped with a
/// backslash. Anything else (a number, a bit or hex literal) as it is.
fn mariadb_quoted(l: &str) -> String {
    if !(l.len() >= 2 && l.starts_with('\'') && l.ends_with('\'')) {
        return l.to_owned();
    }
    let v = super::show::unquote(l);
    let mut o = String::with_capacity(v.len() + 2);
    o.push('\'');
    for ch in v.chars() {
        match ch {
            '\'' => o.push_str("''"),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\0' => o.push_str("\\0"),
            c => o.push(c),
        }
    }
    o.push('\'');
    o
}

/// Precision, scale and datetime precision of a column type, as `COLUMNS`
/// shows them.
fn numeric(c: &define::Col) -> (V, V, V) {
    let b = c.ty.base.as_str();
    let args: Vec<u64> =
        c.ty.args
            .trim_matches(|ch| ch == '(' || ch == ')')
            .split(',')
            .filter_map(|x| x.trim().parse().ok())
            .collect();
    let u = c.ty.unsigned;
    match b {
        "tinyint" => (V::U(3), V::U(0), V::N),
        "smallint" => (V::U(5), V::U(0), V::N),
        "mediumint" => (V::U(if u { 8 } else { 7 }), V::U(0), V::N),
        "int" => (V::U(10), V::U(0), V::N),
        "bigint" => (V::U(if u { 20 } else { 19 }), V::U(0), V::N),
        "decimal" => (
            V::U(args.first().copied().unwrap_or(10)),
            V::U(args.get(1).copied().unwrap_or(0)),
            V::N,
        ),
        "float" => match args.as_slice() {
            [m, d] => (V::U(*m), V::U(*d), V::N),
            _ => (V::U(12), V::N, V::N),
        },
        "double" => match args.as_slice() {
            [m, d] => (V::U(*m), V::U(*d), V::N),
            _ => (V::U(22), V::N, V::N),
        },
        "bit" => (V::U(args.first().copied().unwrap_or(1)), V::N, V::N),
        "datetime" | "timestamp" | "time" => (V::N, V::N, V::U(args.first().copied().unwrap_or(0))),
        _ => (V::N, V::N, V::N),
    }
}

/// Character and octet lengths.
fn lengths(c: &define::Col) -> (V, V) {
    let mb = u64::from(c.ty.mbmax());
    let n = u64::from(c.ty.len);
    match c.ty.base.as_str() {
        "char" | "varchar" => (V::U(n), V::U(n * mb)),
        "binary" | "varbinary" | "vector" => (V::U(n), V::U(n)),
        // A TEXT's character length is its byte length, whatever its
        // character set, on both servers (SE2313, mysql:8.4 and
        // mariadb:11.8: a utf8mb4 TEXT 65535, not 16383), as a BLOB's.
        "tinytext" | "tinyblob" => (V::U(255), V::U(255)),
        "text" | "blob" => (V::U(65_535), V::U(65_535)),
        "mediumtext" | "mediumblob" => (V::U(16_777_215), V::U(16_777_215)),
        "longtext" | "longblob" => (V::U(4_294_967_295), V::U(4_294_967_295)),
        "enum" | "set" => {
            let longest =
                c.ty.members
                    .iter()
                    .map(|m| m.chars().count())
                    .max()
                    .unwrap_or(0) as u64;
            let n = if c.ty.base == "set" {
                c.ty.members
                    .iter()
                    .map(|m| m.chars().count() as u64)
                    .sum::<u64>()
                    + c.ty.members.len().saturating_sub(1) as u64
            } else {
                longest
            };
            (V::U(n), V::U(n * mb))
        }
        _ => (V::N, V::N),
    }
}

fn key_of(def: &Def, col: &str) -> &'static str {
    let first = |k: &define::Key| {
        k.parts
            .first()
            .is_some_and(|p| p.col.eq_ignore_ascii_case(col))
    };
    if def
        .primary()
        .is_some_and(|k| k.parts.iter().any(|p| p.col.eq_ignore_ascii_case(col)))
    {
        "PRI"
    } else if def
        .keys
        .iter()
        .any(|k| k.kind == KeyKind::Unique && k.parts.len() == 1 && first(k))
    {
        "UNI"
    } else if def.keys.iter().any(first) {
        "MUL"
    } else {
        ""
    }
}

fn extra_of(c: &define::Col) -> String {
    let mut parts: Vec<String> = Vec::new();
    if c.auto_inc {
        parts.push("auto_increment".into());
    }
    if let Some(p) = c.on_update {
        parts.push(if p == 0 {
            "on update current_timestamp()".into()
        } else {
            format!("on update current_timestamp({p})")
        });
    }
    if let Some((_, stored)) = &c.generated {
        parts.push(if *stored {
            "STORED GENERATED".into()
        } else {
            "VIRTUAL GENERATED".into()
        });
    }
    if c.invisible {
        parts.push("INVISIBLE".into());
    }
    parts.join(" ")
}

/// `COLUMN_TYPE` as MySQL 8.4 shows it: integer types without their
/// display width, except `tinyint(1)` and `ZEROFILL` columns.
fn mysql_type(ty: &str) -> String {
    // MySQL's name for a collection column (SE1851).
    if ty == "geometrycollection" {
        return "geomcollection".to_owned();
    }
    if ty.starts_with("tinyint(1)") || ty.ends_with("zerofill") {
        return ty.to_owned();
    }
    for base in ["tinyint", "smallint", "mediumint", "int", "bigint", "year"] {
        if let Some(rest) = ty.strip_prefix(base).and_then(|r| r.strip_prefix('('))
            && let Some(close) = rest.find(')')
            && close > 0
            && rest[..close].bytes().all(|b| b.is_ascii_digit())
        {
            return format!("{base}{}", &rest[close + 1..]);
        }
    }
    ty.to_owned()
}

/// `COLUMN_DEFAULT` as MySQL 8.4 shows it, from the MariaDB-form value
/// `d`: no default and `NULL` both `NULL`, a literal unquoted with its
/// escapes undone, `CURRENT_TIMESTAMP` in capitals, `localtimestamp(n)`
/// (what a `(now(n))` default becomes) as `now(n)`.
fn mysql_default(d: &str) -> Option<String> {
    if d == "NULL" {
        return None;
    }
    if d.len() >= 2 && d.starts_with('\'') && d.ends_with('\'') {
        let body = &d[1..d.len() - 1];
        return Some(
            body.replace("\\\\", "\0")
                .replace("\\n", "\n")
                .replace("\\r", "\r")
                .replace("''", "'")
                .replace('\0', "\\"),
        );
    }
    if d == "current_timestamp()" {
        return Some("CURRENT_TIMESTAMP".to_owned());
    }
    let digit_call = |rest: &str, optional: bool| match rest.as_bytes() {
        [b'(', b')'] => optional,
        [b'(', n, b')'] => (b'0'..=b'6').contains(n),
        _ => false,
    };
    if let Some(rest) = d.strip_prefix("current_timestamp")
        && digit_call(rest, false)
    {
        return Some(d.to_ascii_uppercase());
    }
    if let Some(rest) = d.strip_prefix("localtimestamp")
        && digit_call(rest, true)
    {
        return Some(format!("now{rest}"));
    }
    Some(d.to_owned())
}

/// Whether `d` is a number as a default shows it: `[-+]digits[.digits][e[-+]digits]`.
fn plain_number(d: &str) -> bool {
    let b = d.as_bytes();
    let mut i = usize::from(matches!(b.first(), Some(b'-' | b'+')));
    let digits = |i: &mut usize| {
        let s = *i;
        while *i < b.len() && b[*i].is_ascii_digit() {
            *i += 1;
        }
        *i > s
    };
    if !digits(&mut i) {
        return false;
    }
    if b.get(i) == Some(&b'.') {
        i += 1;
        if !digits(&mut i) {
            return false;
        }
    }
    if matches!(b.get(i), Some(b'e' | b'E')) {
        i += 1;
        if matches!(b.get(i), Some(b'-' | b'+')) {
            i += 1;
        }
        if !digits(&mut i) {
            return false;
        }
    }
    i == b.len()
}

/// `EXTRA` as MySQL 8.4 shows it: `DEFAULT_GENERATED` for an expression
/// default (`d`, the MariaDB-form `COLUMN_DEFAULT`), `CURRENT_TIMESTAMP`
/// in capitals.
fn mysql_extra(d: Option<&str>, extra: &str) -> String {
    let bits = |d: &str| matches!(d.as_bytes(), [b'b' | b'B' | b'x' | b'X', b'\'', ..]);
    let generated =
        d.is_some_and(|d| d != "NULL" && !d.starts_with('\'') && !plain_number(d) && !bits(d));
    let mut e = String::with_capacity(extra.len());
    let lower = extra.to_ascii_lowercase();
    let mut i = 0;
    while let Some(k) = lower[i..].find("current_timestamp(") {
        let at = i + k;
        let after = at + "current_timestamp(".len();
        let rest = &extra[after..];
        let n = match rest.as_bytes() {
            [d, b')', ..] if (b'0'..=b'6').contains(d) => Some(&rest[..1]),
            [b')', ..] => Some(""),
            _ => None,
        };
        e.push_str(&extra[i..at]);
        if let Some(n) = n {
            e.push_str("CURRENT_TIMESTAMP(");
            e.push_str(n);
            e.push(')');
            i = after + n.len() + 1;
        } else {
            e.push_str(&extra[at..after]);
            i = after;
        }
    }
    e.push_str(&extra[i..]);
    let e = e.replace("CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP");
    let mut out = String::new();
    if generated {
        out.push_str("DEFAULT_GENERATED ");
    }
    out.push_str(&e);
    out.trim_matches(' ').to_owned()
}

/// `secs` since the Unix epoch as `YYYY-MM-DD hh:mm:ss` (UTC).
pub(crate) fn utc_datetime(secs: u64) -> String {
    let days = i64::try_from(secs / 86_400).unwrap_or(0);
    let rest = secs % 86_400;
    // Days to a civil date (proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}",
        rest / 3600,
        rest / 60 % 60,
        rest % 60
    )
}

/// InnoDB's page.
const PAGE: u64 = 16_384;

/// `DATA_LENGTH` and `INDEX_LENGTH` from the store's estimate `bytes`
/// (rows, the rest) of a table with `secondary` secondary indexes: whole
/// pages, at least one for the rows and one per secondary index (none
/// without one); one page each without an estimate.
fn innodb_lengths(bytes: Option<(u64, u64)>, secondary: u64) -> (u64, u64) {
    let pages = |b: u64| b.div_ceil(PAGE).max(1).saturating_mul(PAGE);
    let index_floor = PAGE.saturating_mul(secondary);
    match bytes {
        Some((data, index)) => (
            pages(data),
            if secondary == 0 {
                0
            } else {
                pages(index).max(index_floor)
            },
        ),
        None => (PAGE, index_floor),
    }
}

/// Adds every row one table contributes to the in-memory tables.
#[allow(clippy::too_many_lines)] // one block per table built
#[allow(clippy::too_many_arguments)] // a table's facts
fn add_table(
    db: &mut MemDb,
    schema: &str,
    def: &Def,
    next: Option<u64>,
    created: Option<String>,
    rows: Option<u64>,
    bytes: Option<(u64, u64)>,
    part_rows: Option<&Vec<u64>>,
    temporary: Option<&str>,
) {
    let mut put = |t: &str, vals: HashMap<&str, V>| {
        if let Err(e) = db.insert(t, row_of(t, &vals)) {
            tracing::warn!(table = t, error = %e.message, "information_schema: a row doesn't fit its table");
        }
    };
    let base = |vals: &mut HashMap<&str, V>| {
        vals.insert("TABLE_CATALOG", s("def"));
        vals.insert("TABLE_SCHEMA", s(schema));
        vals.insert("TABLE_NAME", s(def.name.clone()));
    };
    let mut v = HashMap::new();
    base(&mut v);
    // A session's temporary table (the MariaDB port lists them, SE643):
    // `TEMPORARY`, with the engine it was created with.
    v.insert(
        "TABLE_TYPE",
        s(if temporary.is_some() {
            "TEMPORARY"
        } else {
            "BASE TABLE"
        }),
    );
    v.insert("ENGINE", s(temporary.unwrap_or("InnoDB")));
    v.insert("VERSION", V::U(10));
    v.insert("ROW_FORMAT", s("Dynamic"));
    // InnoDB's way of showing sizes: whole 16 KiB pages, at least one for
    // the rows and one per secondary index; the average row is the rows'
    // pages shared by the rows. The bytes are the store's estimate of the
    // table's rows and of its indexes (SE768); without them, one page each.
    let rows = rows.unwrap_or(0);
    let secondary = def
        .keys
        .iter()
        .filter(|k| k.kind != KeyKind::Primary)
        .count() as u64;
    let (data_length, index_length) = innodb_lengths(bytes, secondary);
    v.insert("TABLE_ROWS", V::U(rows));
    v.insert(
        "AVG_ROW_LENGTH",
        V::U(data_length.checked_div(rows).unwrap_or(0)),
    );
    v.insert("DATA_LENGTH", V::U(data_length));
    v.insert("MAX_DATA_LENGTH", V::U(0));
    v.insert("INDEX_LENGTH", V::U(index_length));
    v.insert("DATA_FREE", V::U(0));
    v.insert("CREATE_TIME", created.map_or(V::N, s));
    v.insert("AUTO_INCREMENT", next.map_or(V::N, V::U));
    v.insert("TABLE_COLLATION", s(def.cs.1.clone()));
    v.insert("CREATE_OPTIONS", s(""));
    v.insert("TABLE_COMMENT", s(def.comment.clone().unwrap_or_default()));
    v.insert("MAX_INDEX_LENGTH", V::U(0));
    v.insert("TEMPORARY", s(if temporary.is_some() { "Y" } else { "N" }));
    // An unpartitioned table: one row with no partition, as the servers
    // list it; a partitioned one: a row per partition.
    let mut p = HashMap::new();
    base(&mut p);
    for k in [
        "TABLE_ROWS",
        "AVG_ROW_LENGTH",
        "DATA_LENGTH",
        "INDEX_LENGTH",
        "DATA_FREE",
    ] {
        if let Some(V::U(n)) = v.get(k) {
            p.insert(k, V::U(*n));
        }
    }
    p.insert("PARTITION_COMMENT", s(""));
    p.insert("NODEGROUP", s(""));
    if let Some(spec) = &def.partition {
        v.insert("CREATE_OPTIONS", s("partitioned"));
        for (i, part) in spec.parts.iter().enumerate() {
            let mut q = p.clone();
            q.insert("PARTITION_NAME", s(part.name.clone()));
            q.insert("PARTITION_ORDINAL_POSITION", V::U(i as u64 + 1));
            q.insert("PARTITION_METHOD", s(spec.method_name()));
            q.insert("PARTITION_EXPRESSION", s(spec.expression()));
            q.insert("PARTITION_DESCRIPTION", spec.description(i).map_or(V::N, s));
            let n = part_rows.and_then(|c| c.get(i)).copied().unwrap_or(0);
            q.insert("TABLE_ROWS", V::U(n));
            q.insert(
                "AVG_ROW_LENGTH",
                V::U(16384_u64.checked_div(n).unwrap_or(0)),
            );
            q.insert("DATA_LENGTH", V::U(16384));
            q.insert(
                "PARTITION_COMMENT",
                s(part.comment.clone().unwrap_or_default()),
            );
            q.insert("NODEGROUP", s("default"));
            put("PARTITIONS", q);
        }
        put("TABLES", v);
    } else {
        put("TABLES", v);
        put("PARTITIONS", p);
    }
    for (i, c) in def.cols.iter().enumerate() {
        let mut v = HashMap::new();
        base(&mut v);
        column_values(&mut v, def, c, i, None);
        put("COLUMNS", v);
    }
    for k in &def.keys {
        for (i, p) in k.parts.iter().enumerate() {
            let mut v = HashMap::new();
            base(&mut v);
            v.insert(
                "NON_UNIQUE",
                V::U(u64::from(!matches!(
                    k.kind,
                    KeyKind::Primary | KeyKind::Unique
                ))),
            );
            v.insert("INDEX_SCHEMA", s(schema));
            v.insert("INDEX_NAME", s(k.name.clone()));
            v.insert("SEQ_IN_INDEX", V::U(i as u64 + 1));
            v.insert("COLUMN_NAME", s(p.col.clone()));
            v.insert("COLLATION", s(if p.desc { "D" } else { "A" }));
            // MariaDB counts no cardinality for a vector key.
            let vector = k.kind == KeyKind::Vector;
            v.insert("CARDINALITY", if vector { V::N } else { V::U(0) });
            v.insert("SUB_PART", p.len.map_or(V::N, |l| V::U(u64::from(l))));
            let nullable = def.col(&p.col).is_some_and(|ci| !def.cols[ci].not_null);
            v.insert("NULLABLE", s(if nullable { "YES" } else { "" }));
            v.insert(
                "INDEX_TYPE",
                s(if vector {
                    "VECTOR".into()
                } else {
                    k.using.clone().unwrap_or_else(|| "BTREE".into())
                }),
            );
            v.insert("COMMENT", s(""));
            v.insert("INDEX_COMMENT", s(k.comment.clone().unwrap_or_default()));
            v.insert("IGNORED", s(if k.ignored { "YES" } else { "NO" }));
            put("STATISTICS", v);
        }
    }
    let constraint = |name: &str, ty: &str| {
        let mut v = HashMap::new();
        v.insert("CONSTRAINT_CATALOG", s("def"));
        v.insert("CONSTRAINT_SCHEMA", s(schema));
        v.insert("CONSTRAINT_NAME", s(name));
        v.insert("TABLE_SCHEMA", s(schema));
        v.insert("TABLE_NAME", s(def.name.clone()));
        v.insert("CONSTRAINT_TYPE", s(ty));
        v
    };
    for k in def
        .keys
        .iter()
        .filter(|k| matches!(k.kind, KeyKind::Primary | KeyKind::Unique))
    {
        put(
            "TABLE_CONSTRAINTS",
            constraint(
                &k.name,
                if k.kind == KeyKind::Primary {
                    "PRIMARY KEY"
                } else {
                    "UNIQUE"
                },
            ),
        );
        for (i, p) in k.parts.iter().enumerate() {
            let mut v = HashMap::new();
            v.insert("CONSTRAINT_CATALOG", s("def"));
            v.insert("CONSTRAINT_SCHEMA", s(schema));
            v.insert("CONSTRAINT_NAME", s(k.name.clone()));
            base(&mut v);
            v.insert("COLUMN_NAME", s(p.col.clone()));
            v.insert("ORDINAL_POSITION", V::U(i as u64 + 1));
            put("KEY_COLUMN_USAGE", v);
        }
    }
    for f in &def.fks {
        put("TABLE_CONSTRAINTS", constraint(&f.name, "FOREIGN KEY"));
        for (i, c) in f.cols.iter().enumerate() {
            let mut v = HashMap::new();
            v.insert("CONSTRAINT_CATALOG", s("def"));
            v.insert("CONSTRAINT_SCHEMA", s(schema));
            v.insert("CONSTRAINT_NAME", s(f.name.clone()));
            base(&mut v);
            v.insert("COLUMN_NAME", s(c.clone()));
            v.insert("ORDINAL_POSITION", V::U(i as u64 + 1));
            v.insert("POSITION_IN_UNIQUE_CONSTRAINT", V::U(i as u64 + 1));
            v.insert(
                "REFERENCED_TABLE_SCHEMA",
                s(f.ref_db.clone().unwrap_or_else(|| schema.to_owned())),
            );
            v.insert("REFERENCED_TABLE_NAME", s(f.ref_table.clone()));
            v.insert(
                "REFERENCED_COLUMN_NAME",
                s(f.ref_cols.get(i).cloned().unwrap_or_default()),
            );
            put("KEY_COLUMN_USAGE", v);
        }
        let mut v = HashMap::new();
        v.insert("CONSTRAINT_CATALOG", s("def"));
        v.insert("CONSTRAINT_SCHEMA", s(schema));
        v.insert("CONSTRAINT_NAME", s(f.name.clone()));
        v.insert("UNIQUE_CONSTRAINT_CATALOG", s("def"));
        v.insert(
            "UNIQUE_CONSTRAINT_SCHEMA",
            s(f.ref_db.clone().unwrap_or_else(|| schema.to_owned())),
        );
        v.insert("UNIQUE_CONSTRAINT_NAME", s("PRIMARY"));
        v.insert("MATCH_OPTION", s("NONE"));
        v.insert(
            "UPDATE_RULE",
            s(f.on_update.clone().unwrap_or_else(|| "RESTRICT".into())),
        );
        v.insert(
            "DELETE_RULE",
            s(f.on_delete.clone().unwrap_or_else(|| "RESTRICT".into())),
        );
        v.insert("TABLE_NAME", s(def.name.clone()));
        v.insert("REFERENCED_TABLE_NAME", s(f.ref_table.clone()));
        put("REFERENTIAL_CONSTRAINTS", v);
    }
    // Checks: a column's own check is named after its column, at level
    // `Column`; table checks at level `Table`.
    let mut checks: Vec<(String, &'static str, String)> = def
        .cols
        .iter()
        .filter_map(|c| {
            c.check
                .as_ref()
                .map(|e| (c.name.clone(), "Column", define::expr::print(e)))
        })
        .collect();
    checks.extend(
        def.checks
            .iter()
            .map(|c| (c.name.clone(), "Table", define::expr::print(&c.expr))),
    );
    for (name, level, clause) in checks {
        put("TABLE_CONSTRAINTS", constraint(&name, "CHECK"));
        let mut v = HashMap::new();
        v.insert("CONSTRAINT_CATALOG", s("def"));
        v.insert("CONSTRAINT_SCHEMA", s(schema));
        v.insert("TABLE_NAME", s(def.name.clone()));
        v.insert("CONSTRAINT_NAME", s(name));
        v.insert("LEVEL", s(level));
        v.insert("CHECK_CLAUSE", s(clause));
        put("CHECK_CONSTRAINTS", v);
    }
}

/// Inserts row `t` of table `table`, logging a row that doesn't fit.
fn put(db: &mut MemDb, table: &str, t: &HashMap<&str, V>) {
    if let Err(e) = db.insert(table, row_of(table, t)) {
        tracing::warn!(table, error = %e.message, "information_schema: a row doesn't fit its table");
    }
}

/// The rows of the tables that name no schema: the character sets and
/// collations the engine compares (`binary` and every collation it
/// resolves), the one storage engine, MariaDB's keywords and SQL
/// functions, and its spatial reference systems. `PLUGINS`, `ALL_PLUGINS`,
/// `FILES` and `PROFILING` stay empty: the engine loads no plugins, keeps
/// no tablespace files and profiles no statements.
fn add_static(db: &mut MemDb, mysql: bool) {
    use super::infoschema_static as st;
    // On 3306: MySQL 8.4's collation names only, and its defaults of
    // `utf8mb4` and `utf16` (SE1859).
    let usable = |full: &str| {
        (full == "binary" || collation_named(full).is_some())
            && (!mysql || sprig_sql::compat::collation::MYSQL84_NAMES.contains(&full))
    };
    let mysql_default = |cs: &str| match cs {
        "utf8mb4" => Some(sprig_sql::compat::collation::MYSQL_DEFAULT),
        "utf16" => Some("utf16_general_ci"),
        _ => None,
    };
    let default_of = |cs: &str, name: &str, def: &'static str| -> &'static str {
        match mysql_default(cs) {
            Some(d) if mysql => {
                if d == name {
                    "Yes"
                } else {
                    ""
                }
            }
            _ => def,
        }
    };
    let mut charsets = HashSet::new();
    let mut collations = HashSet::new();
    for &(coll, cs, full, id, def) in st::CCSA {
        if !usable(full) {
            continue;
        }
        charsets.insert(cs);
        collations.insert(coll);
        let mut t = HashMap::new();
        t.insert("COLLATION_NAME", s(coll));
        t.insert("CHARACTER_SET_NAME", s(cs));
        t.insert("FULL_COLLATION_NAME", s(full));
        t.insert("ID", V::U(id));
        t.insert("IS_DEFAULT", s(default_of(cs, full, def)));
        put(db, "COLLATION_CHARACTER_SET_APPLICABILITY", &t);
    }
    for &(name, cs, id, def, compiled, sortlen, comment) in st::COLLATIONS {
        if !collations.contains(name) {
            continue;
        }
        let mut t = HashMap::new();
        t.insert("COLLATION_NAME", s(name));
        t.insert("CHARACTER_SET_NAME", cs.map_or(V::N, s));
        t.insert("ID", id.map_or(V::N, V::U));
        t.insert(
            "IS_DEFAULT",
            def.map_or(V::N, |d| s(cs.map_or(d, |c| default_of(c, name, d)))),
        );
        t.insert("IS_COMPILED", s(compiled));
        t.insert("SORTLEN", V::U(sortlen));
        t.insert("COMMENT", s(comment));
        put(db, "COLLATIONS", &t);
    }
    for &(name, def, desc, maxlen) in st::CHARACTER_SETS {
        if !charsets.contains(name) {
            continue;
        }
        let mut t = HashMap::new();
        t.insert("CHARACTER_SET_NAME", s(name));
        t.insert(
            "DEFAULT_COLLATE_NAME",
            s(mysql_default(name).filter(|_| mysql).unwrap_or(def)),
        );
        t.insert("DESCRIPTION", s(desc));
        t.insert("MAXLEN", V::U(maxlen));
        put(db, "CHARACTER_SETS", &t);
    }
    let (e, support, comment, txn, xa, sp) = st::ENGINE;
    let mut t = HashMap::new();
    t.insert("ENGINE", s(e));
    t.insert("SUPPORT", s(support));
    t.insert("COMMENT", s(comment));
    t.insert("TRANSACTIONS", s(txn));
    t.insert("XA", s(xa));
    t.insert("SAVEPOINTS", s(sp));
    put(db, "ENGINES", &t);
    for w in st::KEYWORDS {
        put(db, "KEYWORDS", &HashMap::from([("WORD", s(*w))]));
    }
    for f in st::SQL_FUNCTIONS {
        put(db, "SQL_FUNCTIONS", &HashMap::from([("FUNCTION", s(*f))]));
    }
    for &(srid, auth, auth_srid, text) in st::SPATIAL_REF_SYS {
        let mut t = HashMap::new();
        t.insert("SRID", V::I(srid));
        t.insert("AUTH_NAME", s(auth));
        t.insert("AUTH_SRID", V::I(auth_srid));
        t.insert("SRTEXT", s(text));
        put(db, "SPATIAL_REF_SYS", &t);
    }
}

/// The usable collations (`binary` and every one the engine resolves) and
/// their character sets, from `COLLATION_CHARACTER_SET_APPLICABILITY`.
fn usable() -> (HashSet<&'static str>, HashSet<&'static str>) {
    use super::infoschema_static as st;
    let mut charsets = HashSet::new();
    let mut collations = HashSet::new();
    for &(coll, cs, full, _, _) in st::CCSA {
        if full == "binary" || collation_named(full).is_some() {
            charsets.insert(cs);
            collations.insert(coll);
        }
    }
    (charsets, collations)
}

/// `SHOW CHARACTER SET`'s rows (SE641): name, default collation,
/// description, `Maxlen`, by name; on 3306 utf8mb4's default is MySQL's.
pub(crate) fn charset_rows(mysql: bool) -> Vec<(&'static str, String, &'static str, u64)> {
    use super::infoschema_static as st;
    let (charsets, _) = usable();
    let mut rows: Vec<_> = st::CHARACTER_SETS
        .iter()
        .filter(|c| charsets.contains(c.0))
        .map(|&(name, def, desc, max)| {
            let def = if mysql && name == "utf8mb4" {
                sprig_sql::compat::collation::MYSQL_DEFAULT
            } else if mysql && name == "utf16" {
                // (SE1859) MySQL's own default.
                "utf16_general_ci"
            } else {
                def
            };
            (name, def.to_owned(), desc, max)
        })
        .collect();
    // MySQL lists them by name; MariaDB in the order of their default
    // collations' ids (SE1859, both observed).
    if mysql {
        rows.sort_by_key(|r| r.0);
    } else {
        rows.sort_by_key(|r| (maria_rank(r.0), r.0));
    }
    rows
}

/// One `SHOW COLLATION` row (SE641).
#[derive(Debug, Clone)]
pub(crate) struct CollationRow {
    pub name: &'static str,
    pub charset: Option<&'static str>,
    pub id: Option<u64>,
    pub default: Option<String>,
    pub compiled: &'static str,
    pub sortlen: u64,
    /// MySQL's `Pad_attribute` (3306 only).
    pub pad: &'static str,
}

/// `SHOW COLLATION`'s rows, by name: the engine's collations; on 3306
/// only MySQL 8.4's names, utf8mb4's default MySQL's, with
/// `Pad_attribute` (as 3306's `information_schema.COLLATIONS` view).
pub(crate) fn collation_rows(mysql: bool) -> Vec<CollationRow> {
    use super::infoschema_static as st;
    let (_, collations) = usable();
    let mut rows: Vec<CollationRow> = st::COLLATIONS
        .iter()
        .filter(|c| collations.contains(c.0))
        .filter(|c| !mysql || sprig_sql::compat::collation::MYSQL84_NAMES.contains(&c.0))
        .map(|&(name, cs, id, def, compiled, sortlen, _)| {
            let default = if mysql && cs == Some("utf8mb4") {
                Some(if name == sprig_sql::compat::collation::MYSQL_DEFAULT {
                    "Yes".to_owned()
                } else {
                    String::new()
                })
            } else if mysql && cs == Some("utf16") {
                Some(if name == "utf16_general_ci" {
                    "Yes".to_owned()
                } else {
                    String::new()
                })
            } else {
                def.map(str::to_owned)
            };
            CollationRow {
                name,
                charset: cs,
                id,
                default,
                compiled,
                sortlen,
                pad: if name.contains("0900") {
                    "NO PAD"
                } else {
                    "PAD SPACE"
                },
            }
        })
        .collect();
    // MySQL lists them by name; MariaDB by character set (as `SHOW
    // CHARACTER SET` orders them), then by id (SE1859).
    if mysql {
        rows.sort_by_key(|r| r.name);
    } else {
        rows.sort_by_key(|r| {
            (
                r.charset.map_or(u64::MAX, maria_rank),
                r.id.unwrap_or(u64::MAX),
                r.name,
            )
        });
    }
    rows
}

/// Where MariaDB lists a character set in `SHOW CHARACTER SET` and `SHOW
/// COLLATION`: by the id of its compiled default collation (observed).
fn maria_rank(cs: &str) -> u64 {
    match cs {
        "koi8r" => 7,
        "latin1" => 8,
        "ascii" => 11,
        "sjis" => 13,
        "utf8mb3" => 33,
        "latin7" => 41,
        "utf8mb4" => 45,
        "utf16" => 54,
        "utf16le" => 56,
        "binary" => 63,
        "cp932" => 95,
        "eucjpms" => 97,
        _ => u64::MAX,
    }
}

/// `SHOW ENGINES`'s one row (SE641): the engine as `InnoDB DEFAULT`, with
/// the port's server's comment for it.
pub(crate) fn engine_row(
    mysql: bool,
) -> (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
) {
    let (e, support, comment, txn, xa, sp) = super::infoschema_static::ENGINE;
    let comment = if mysql {
        "Supports transactions, row-level locking, and foreign keys"
    } else {
        comment
    };
    (e, support, comment, txn, xa, sp)
}

/// What the session tables of an engine-only tenant read (SE642): the
/// session's variables and status, and its grants and roles; the `SHOW
/// VARIABLES` and `SHOW STATUS` answers read the same (SE641).
#[derive(Debug, Clone, Default)]
pub(crate) struct SessionFacts {
    /// Every variable the gateway answers for: name (lower case), the
    /// session's value, the global value, as `SHOW VARIABLES` shows them.
    pub vars: Vec<(String, String, String)>,
    /// The session's status rows: name (as `SHOW STATUS` writes it), value.
    pub status: Vec<(String, String)>,
    /// The account: name, host.
    pub account: (String, String),
    /// Its own grants and roles; `None` for an operator.
    pub privileges: Option<sprig_auth::authz::show::PrivilegeRows>,
    /// Its active roles: name, host.
    pub enabled: Vec<(String, String)>,
    /// The tenant's databases' names.
    pub db_names: HashMap<DbId, String>,
}

fn yes(b: bool) -> V {
    s(if b { "YES" } else { "NO" })
}

/// `'name'@'host'`, as the privilege tables write a grantee.
fn grantee(name: &str, host: &str) -> String {
    format!(
        "'{}'@'{}'",
        name.replace('\'', "\\'"),
        host.replace('\'', "\\'")
    )
}

/// The rows of the session tables that name no schema: variables, status,
/// the account's global privileges and its roles. On the MySQL port no
/// active role is no row (MariaDB shows one `NULL`).
fn add_session(db: &mut MemDb, f: &SessionFacts, mysql: bool) {
    for (name, session, global) in &f.vars {
        let up = name.to_ascii_uppercase();
        put(
            db,
            "SESSION_VARIABLES",
            &HashMap::from([
                ("VARIABLE_NAME", s(up.clone())),
                ("VARIABLE_VALUE", s(session.clone())),
            ]),
        );
        put(
            db,
            "GLOBAL_VARIABLES",
            &HashMap::from([
                ("VARIABLE_NAME", s(up.clone())),
                ("VARIABLE_VALUE", s(global.clone())),
            ]),
        );
        let mut t = HashMap::new();
        t.insert("VARIABLE_NAME", s(up));
        t.insert("SESSION_VALUE", s(session.clone()));
        t.insert("GLOBAL_VALUE", s(global.clone()));
        t.insert("GLOBAL_VALUE_ORIGIN", s("COMPILE-TIME"));
        t.insert("DEFAULT_VALUE", s(global.clone()));
        t.insert("VARIABLE_SCOPE", s("SESSION"));
        t.insert("VARIABLE_TYPE", s(variable_type(session)));
        t.insert("VARIABLE_COMMENT", s(""));
        t.insert("READ_ONLY", s("NO"));
        put(db, "SYSTEM_VARIABLES", &t);
    }
    for (name, value) in &f.status {
        for t in ["SESSION_STATUS", "GLOBAL_STATUS"] {
            put(
                db,
                t,
                &HashMap::from([
                    ("VARIABLE_NAME", s(name.to_ascii_uppercase())),
                    ("VARIABLE_VALUE", s(value.clone())),
                ]),
            );
        }
    }
    let (user, host) = (&f.account.0, &f.account.1);
    let g = grantee(user, host);
    if let Some(p) = &f.privileges {
        for (privilege, grantable) in &p.global {
            let mut t = HashMap::new();
            t.insert("GRANTEE", s(g.clone()));
            t.insert("TABLE_CATALOG", s("def"));
            t.insert("PRIVILEGE_TYPE", s(*privilege));
            t.insert("IS_GRANTABLE", yes(*grantable));
            put(db, "USER_PRIVILEGES", &t);
        }
        for (holder, role, admin, default) in &p.roles {
            let mut t = HashMap::new();
            let held_by = if holder.name == *user && holder.host == *host {
                format!("{}@{}", holder.name, holder.host)
            } else {
                holder.name.clone()
            };
            t.insert("GRANTEE", s(held_by));
            t.insert("ROLE_NAME", s(role.name.clone()));
            t.insert("IS_GRANTABLE", yes(*admin));
            t.insert("IS_DEFAULT", yes(*default));
            put(db, "APPLICABLE_ROLES", &t);
        }
    }
    if f.enabled.is_empty() {
        if !mysql {
            put(db, "ENABLED_ROLES", &HashMap::from([("ROLE_NAME", V::N)]));
        }
    } else {
        for (role, _) in &f.enabled {
            put(
                db,
                "ENABLED_ROLES",
                &HashMap::from([("ROLE_NAME", s(role.clone()))]),
            );
        }
    }
}

/// MariaDB's `VARIABLE_TYPE` for a value, as near as the value tells.
fn variable_type(v: &str) -> &'static str {
    if v.eq_ignore_ascii_case("ON") || v.eq_ignore_ascii_case("OFF") {
        "BOOLEAN"
    } else if !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()) {
        "BIGINT UNSIGNED"
    } else {
        "VARCHAR"
    }
}

/// The account's privilege rows on database `name`, under its schema
/// `schema` (the name layer maps it back).
fn add_privileges_on(db: &mut MemDb, schema: &str, name: &str, f: &SessionFacts) {
    let Some(p) = &f.privileges else {
        return;
    };
    let g = grantee(&f.account.0, &f.account.1);
    let here = |d: &String| d == name;
    for (_, privilege, grantable) in p.schema.iter().filter(|r| here(&r.0)) {
        let mut t = HashMap::new();
        t.insert("GRANTEE", s(g.clone()));
        t.insert("TABLE_CATALOG", s("def"));
        t.insert("TABLE_SCHEMA", s(schema));
        t.insert("PRIVILEGE_TYPE", s(*privilege));
        t.insert("IS_GRANTABLE", yes(*grantable));
        put(db, "SCHEMA_PRIVILEGES", &t);
    }
    for (_, table, privilege, grantable) in p.table.iter().filter(|r| here(&r.0)) {
        let mut t = HashMap::new();
        t.insert("GRANTEE", s(g.clone()));
        t.insert("TABLE_CATALOG", s("def"));
        t.insert("TABLE_SCHEMA", s(schema));
        t.insert("TABLE_NAME", s(table.clone()));
        t.insert("PRIVILEGE_TYPE", s(*privilege));
        t.insert("IS_GRANTABLE", yes(*grantable));
        put(db, "TABLE_PRIVILEGES", &t);
    }
    for (_, table, column, privilege, grantable) in p.column.iter().filter(|r| here(&r.0)) {
        let mut t = HashMap::new();
        t.insert("GRANTEE", s(g.clone()));
        t.insert("TABLE_CATALOG", s("def"));
        t.insert("TABLE_SCHEMA", s(schema));
        t.insert("TABLE_NAME", s(table.clone()));
        t.insert("COLUMN_NAME", s(column.clone()));
        t.insert("PRIVILEGE_TYPE", s(*privilege));
        t.insert("IS_GRANTABLE", yes(*grantable));
        put(db, "COLUMN_PRIVILEGES", &t);
    }
}

/// A sequence's row in `SEQUENCES`, with MariaDB's values: the type's
/// name, its precision in bits, radix 2, scale 0, and `CYCLE_OPTION` 1 or 0.
fn add_sequence_row(db: &mut MemDb, schema: &str, d: &super::sequence::SeqDef) {
    let ty = d.as_type.clone().unwrap_or_else(|| "bigint".to_owned());
    let bits = match ty.split_whitespace().next().unwrap_or("bigint") {
        "tinyint" => 8,
        "smallint" => 16,
        "mediumint" => 24,
        "int" | "integer" => 32,
        _ => 64,
    };
    let increment = if d.increment == 0 { 1 } else { d.increment };
    let mut t = HashMap::new();
    t.insert("SEQUENCE_CATALOG", s("def"));
    t.insert("SEQUENCE_SCHEMA", s(schema));
    t.insert("SEQUENCE_NAME", s(d.name.clone()));
    t.insert("DATA_TYPE", s(ty));
    t.insert("NUMERIC_PRECISION", V::U(bits));
    t.insert("NUMERIC_PRECISION_RADIX", V::U(2));
    t.insert("NUMERIC_SCALE", V::U(0));
    t.insert("START_VALUE", V::I(d.start));
    t.insert("MINIMUM_VALUE", V::I(d.min));
    t.insert("MAXIMUM_VALUE", V::I(d.max));
    t.insert("INCREMENT", V::I(increment));
    t.insert("CYCLE_OPTION", s(if d.cycle { "1" } else { "0" }));
    put(db, "SEQUENCES", &t);
}

/// A database's row in `SCHEMATA`, under its physical name (the name
/// layer's query reads it so, naming it with its logical name).
fn add_schema(db: &mut MemDb, schema: &str, cs: &str, coll: &str) {
    let mut t = HashMap::new();
    t.insert("CATALOG_NAME", s("def"));
    t.insert("SCHEMA_NAME", s(schema));
    t.insert("DEFAULT_CHARACTER_SET_NAME", s(cs));
    t.insert("DEFAULT_COLLATION_NAME", s(coll));
    t.insert("SQL_PATH", V::N);
    t.insert("SCHEMA_COMMENT", s(""));
    if let Err(e) = db.insert("SCHEMATA", row_of("SCHEMATA", &t)) {
        tracing::warn!(table = "SCHEMATA", error = %e.message, "information_schema: a row doesn't fit its table");
    }
}

/// The `performance_schema` tables' rows in `TABLES`, as the port's
/// server lists them (SE1350): engine `PERFORMANCE_SCHEMA`, no sizes, the
/// server's row format, row estimate and collation; MySQL gives them the
/// server's start as `CREATE_TIME`, MariaDB none.
fn add_ps_tables(db: &mut MemDb, mysql: bool) {
    let (list, created) = if mysql {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let start = now.saturating_sub(crate::exec::status::uptime_secs());
        (super::infoschema_ps::MYSQL, Some(utc_datetime(start)))
    } else {
        (super::infoschema_ps::MARIADB, None)
    };
    for &(name, format, rows, collation) in list {
        let mut t = HashMap::new();
        t.insert("TABLE_CATALOG", s("def"));
        t.insert("TABLE_SCHEMA", s("performance_schema"));
        t.insert("TABLE_NAME", s(name));
        t.insert("TABLE_TYPE", s("BASE TABLE"));
        t.insert("ENGINE", s("PERFORMANCE_SCHEMA"));
        t.insert("VERSION", V::U(10));
        t.insert("ROW_FORMAT", s(format));
        t.insert("TABLE_ROWS", V::U(rows));
        for k in [
            "AVG_ROW_LENGTH",
            "DATA_LENGTH",
            "MAX_DATA_LENGTH",
            "INDEX_LENGTH",
            "DATA_FREE",
            "MAX_INDEX_LENGTH",
        ] {
            t.insert(k, V::U(0));
        }
        t.insert("CREATE_TIME", created.clone().map_or(V::N, s));
        t.insert("TABLE_COLLATION", s(collation));
        t.insert("CREATE_OPTIONS", s(""));
        t.insert("TABLE_COMMENT", s(""));
        t.insert("TEMPORARY", s("N"));
        if let Err(e) = db.insert("TABLES", row_of("TABLES", &t)) {
            tracing::warn!(table = "TABLES", error = %e.message, "information_schema: a row doesn't fit its table");
        }
    }
}

/// A sequence's row in `TABLES` (type `SEQUENCE`, one row, as MariaDB
/// lists the table it keeps a sequence in).
fn add_sequence(db: &mut MemDb, schema: &str, name: &str) {
    let mut t = HashMap::new();
    t.insert("TABLE_CATALOG", s("def"));
    t.insert("TABLE_SCHEMA", s(schema));
    t.insert("TABLE_NAME", s(name.to_owned()));
    t.insert("TABLE_TYPE", s("SEQUENCE"));
    t.insert("ENGINE", s("InnoDB"));
    t.insert("TABLE_ROWS", V::U(1));
    if let Err(e) = db.insert("TABLES", row_of("TABLES", &t)) {
        tracing::warn!(table = "TABLES", error = %e.message, "information_schema: a row doesn't fit its table");
    }
    let mut p = HashMap::new();
    p.insert("TABLE_CATALOG", s("def"));
    p.insert("TABLE_SCHEMA", s(schema));
    p.insert("TABLE_NAME", s(name.to_owned()));
    p.insert("TABLE_ROWS", V::U(1));
    p.insert("AVG_ROW_LENGTH", V::U(16384));
    p.insert("DATA_LENGTH", V::U(16384));
    p.insert("INDEX_LENGTH", V::U(0));
    p.insert("DATA_FREE", V::U(0));
    p.insert("PARTITION_COMMENT", s(""));
    p.insert("NODEGROUP", s(""));
    if let Err(e) = db.insert("PARTITIONS", row_of("PARTITIONS", &p)) {
        tracing::warn!(table = "PARTITIONS", error = %e.message, "information_schema: a row doesn't fit its table");
    }
}

/// A column's `information_schema.COLUMNS` values (but the table's own
/// three). `view`: the row is a view's column named so (SE1375): no key,
/// no `EXTRA`, never generated, and `0` as the default of an
/// `AUTO_INCREMENT` column, as both servers show it.
fn column_values(
    v: &mut HashMap<&str, V>,
    def: &Def,
    c: &define::Col,
    i: usize,
    view: Option<&str>,
) {
    v.insert(
        "COLUMN_NAME",
        s(view.map_or_else(|| c.name.clone(), str::to_owned)),
    );
    v.insert("ORDINAL_POSITION", V::U(i as u64 + 1));
    v.insert("IS_NULLABLE", s(if c.not_null { "NO" } else { "YES" }));
    v.insert("DATA_TYPE", s(c.ty.base.clone()));
    let (cl, ol) = lengths(c);
    v.insert("CHARACTER_MAXIMUM_LENGTH", cl);
    v.insert("CHARACTER_OCTET_LENGTH", ol);
    let (p, sc, dp) = numeric(c);
    v.insert("NUMERIC_PRECISION", p);
    v.insert("NUMERIC_SCALE", sc);
    v.insert("DATETIME_PRECISION", dp);
    if let Some((cs, co)) = &c.ty.cs {
        v.insert("CHARACTER_SET_NAME", s(cs.clone()));
        v.insert("COLLATION_NAME", s(co.clone()));
    }
    v.insert(
        "COLUMN_KEY",
        s(if view.is_some() {
            ""
        } else {
            key_of(def, &c.name)
        }),
    );
    let default = if view.is_some() && c.auto_inc {
        s("0")
    } else {
        is_default(c)
    };
    let extra = if view.is_some() {
        String::new()
    } else {
        extra_of(c)
    };
    let ty = c.ty.print();
    v.insert("_sprig_my_type", s(mysql_type(&ty)));
    v.insert(
        "_sprig_my_srs_id",
        c.ty.srid.map_or(V::N, |n| V::U(u64::from(n))),
    );
    v.insert(
        "_sprig_my_default",
        match &default {
            V::S(d) => mysql_default(d).map_or(V::N, s),
            _ => V::N,
        },
    );
    v.insert(
        "_sprig_my_extra",
        s(mysql_extra(
            match &default {
                V::S(d) => Some(d.as_str()),
                _ => None,
            },
            &extra,
        )),
    );
    v.insert("EXTRA", s(extra));
    v.insert("COLUMN_TYPE", s(ty));
    v.insert("COLUMN_DEFAULT", default);
    v.insert("PRIVILEGES", s("select,insert,update,references"));
    v.insert("COLUMN_COMMENT", s(c.comment.clone().unwrap_or_default()));
    v.insert(
        "IS_GENERATED",
        s(if c.generated.is_some() && view.is_none() {
            "ALWAYS"
        } else {
            "NEVER"
        }),
    );
    v.insert(
        "GENERATION_EXPRESSION",
        c.generated
            .as_ref()
            .filter(|_| view.is_none())
            .map_or(V::N, |(g, _)| s(define::expr::print(g))),
    );
    v.insert("IS_SYSTEM_TIME_PERIOD_START", s("NO"));
    v.insert("IS_SYSTEM_TIME_PERIOD_END", s("NO"));
}

/// A view's columns as `SHOW COLUMNS` and `COLUMNS` show them (SE1375),
/// as a definition of the view's name: each a column of the one table its
/// select reads (`SELECT t.a AS x, ... FROM t [WHERE ..]`, or `*`), with that
/// column's type, nullability, character set and default; no keys, no
/// `AUTO_INCREMENT` (such a column's default shows as `0`, as on both
/// servers), not generated. `None` when a column is computed or the select
/// reads more than one table or groups.
pub(crate) fn view_def(
    v: &super::view::ViewDef,
    table: &dyn Fn(&str) -> Option<Def>,
) -> Option<Def> {
    use sqlparser::ast::{Expr, SelectItem, SetExpr, TableFactor};
    let SetExpr::Select(sel) = &*v.query.body else {
        return None;
    };
    let [twj] = sel.from.as_slice() else {
        return None;
    };
    let grouped =
        !matches!(&sel.group_by, sqlparser::ast::GroupByExpr::Expressions(g, _) if g.is_empty());
    if !twj.joins.is_empty() || grouped || sel.having.is_some() {
        return None;
    }
    let TableFactor::Table { name, .. } = &twj.relation else {
        return None;
    };
    let base = table(&name.0.last()?.as_ident()?.value)?;
    let mut picked: Vec<define::Col> = Vec::new();
    for item in &sel.projection {
        match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                picked.extend(base.cols.iter().filter(|c| !c.invisible).cloned());
            }
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                let col = match e {
                    Expr::Identifier(i) => &i.value,
                    Expr::CompoundIdentifier(p) => &p.last()?.value,
                    _ => return None,
                };
                picked.push(
                    base.cols
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(col))?
                        .clone(),
                );
            }
            SelectItem::ExprWithAliases { .. } => return None,
        }
    }
    if picked.len() != v.columns.len() {
        return None;
    }
    for (c, n) in picked.iter_mut().zip(&v.columns) {
        c.name.clone_from(n);
        if c.auto_inc {
            c.auto_inc = false;
            c.default = Some(Default::Lit("0".into()));
        }
        c.on_update = None;
        c.generated = None;
        c.check = None;
        c.invisible = false;
    }
    Some(Def {
        name: v.name.clone(),
        cols: picked,
        keys: Vec::new(),
        fks: Vec::new(),
        checks: Vec::new(),
        cs: base.cs.clone(),
        auto_increment: None,
        comment: None,
        row_format: None,
        key_block_size: None,
        stats_persistent: None,
        partition: None,
        shards: None,
        reference: false,
    })
}

/// A view's rows: `TABLES` (type `VIEW`), `VIEWS`, and its `COLUMNS` where
/// [`view_def`] knows them.
fn add_view(
    db: &mut MemDb,
    schema: &str,
    v: &super::view::ViewDef,
    mysql: bool,
    table: &dyn Fn(&str) -> Option<Def>,
) {
    if let Some(def) = view_def(v, table) {
        for (i, c) in def.cols.iter().enumerate() {
            let mut r = HashMap::new();
            r.insert("TABLE_CATALOG", s("def"));
            r.insert("TABLE_SCHEMA", s(schema));
            r.insert("TABLE_NAME", s(v.name.clone()));
            column_values(&mut r, &def, c, i, Some(&c.name));
            if let Err(e) = db.insert("COLUMNS", row_of("COLUMNS", &r)) {
                tracing::warn!(table = "COLUMNS", error = %e.message, "information_schema: a row doesn't fit its table");
            }
        }
    }
    let mut put = |t: &str, vals: HashMap<&str, V>| {
        if let Err(e) = db.insert(t, row_of(t, &vals)) {
            tracing::warn!(table = t, error = %e.message, "information_schema: a row doesn't fit its table");
        }
    };
    let mut base = HashMap::new();
    base.insert("TABLE_CATALOG", s("def"));
    base.insert("TABLE_SCHEMA", s(schema));
    base.insert("TABLE_NAME", s(v.name.clone()));
    let mut t = HashMap::new();
    for (k, x) in &base {
        if let V::S(x) = x {
            t.insert(*k, s(x.clone()));
        }
    }
    t.insert("TABLE_TYPE", s("VIEW"));
    t.insert("TABLE_COMMENT", s("VIEW"));
    put("TABLES", t);
    // The select with every table and column under its database's name
    // (the stored select names every column with its table already).
    let cols = |_: &str, _: &str| -> Option<Vec<String>> { None };
    let definition = super::view::Printer::new(mysql, "", &v.body, &cols).query(&v.query, None);
    let mut w = base;
    w.insert("VIEW_DEFINITION", s(definition));
    w.insert(
        "CHECK_OPTION",
        s(match v.check {
            None => "NONE",
            Some(super::view::CheckOption::Cascaded) => "CASCADED",
            Some(super::view::CheckOption::Local) => "LOCAL",
        }),
    );
    w.insert(
        "IS_UPDATABLE",
        s(if super::view::updatable(&v.query, v.algorithm, mysql) {
            "YES"
        } else {
            "NO"
        }),
    );
    w.insert("DEFINER", s(v.definer_text()));
    w.insert(
        "SECURITY_TYPE",
        s(if v.invoker { "INVOKER" } else { "DEFINER" }),
    );
    w.insert("CHARACTER_SET_CLIENT", s("utf8mb4"));
    w.insert(
        "COLLATION_CONNECTION",
        s(if mysql {
            "utf8mb4_0900_ai_ci"
        } else {
            "utf8mb4_uca1400_ai_ci"
        }),
    );
    w.insert("ALGORITHM", s(v.algorithm.word()));
    put("VIEWS", w);
}

/// The type facts `information_schema` shows for a routine's parameter
/// or return type `ty`: (`DATA_TYPE`, char length, octet length,
/// precision, scale, datetime precision, character set, collation,
/// `DTD_IDENTIFIER`).
fn type_facts(ty: &str, db_cs: &(String, String)) -> Option<[V; 9]> {
    let cx = define::Ctx {
        mysql: false,
        db_cs: db_cs.clone(),
    };
    let define::Created::Def(def) =
        define::create(&format!("CREATE TABLE `r` (`v` {ty})"), &cx).ok()?
    else {
        return None;
    };
    let c = def.cols.first()?;
    let (cl, ol) = lengths(c);
    let (p, sc, dp) = numeric(c);
    let (cs, co) = match &c.ty.cs {
        Some((cs, co)) => (s(cs.clone()), s(co.clone())),
        None if matches!(cl, V::U(_))
            && !c.ty.base.contains("binary")
            && !c.ty.base.contains("blob") =>
        {
            (s(db_cs.0.clone()), s(db_cs.1.clone()))
        }
        None => (V::N, V::N),
    };
    Some([
        s(c.ty.base.clone()),
        cl,
        ol,
        p,
        sc,
        dp,
        cs,
        co,
        s(c.ty.print()),
    ])
}

/// A stored procedure or function: its `ROUTINES` row and its
/// `PARAMETERS` rows.
/// The `TRIGGERS` rows of database `dbid`, in table, event, timing and
/// action order.
fn add_triggers(db: &mut MemDb, schema: &str, eng: &super::catalog::EngineCatalog, dbid: DbId) {
    let mut ts: Vec<_> = eng
        .triggers
        .values()
        .filter(|t| t.db == dbid && t.def.is_ok())
        .collect();
    let table = |t: &super::routine::trigger::Trigger| {
        eng.tables
            .get(&t.table)
            .and_then(|p| p.as_ref().as_ref().ok().map(|d| d.name.clone()))
            .unwrap_or_default()
    };
    let rank = |e: super::routine::parse::Event| e as u8;
    ts.sort_by_key(|t| (table(t), t.when().map(|(b, e)| (rank(e), !b)), t.cx.order));
    let mut last: Option<(String, Option<(bool, super::routine::parse::Event)>)> = None;
    let mut order = 0u64;
    for t in ts {
        let Ok(d) = &t.def else { continue };
        let key = (table(t), t.when());
        order = if last.as_ref() == Some(&key) {
            order + 1
        } else {
            1
        };
        last = Some(key.clone());
        let mut v = HashMap::new();
        v.insert("TRIGGER_CATALOG", s("def"));
        v.insert("TRIGGER_SCHEMA", s(schema));
        v.insert("TRIGGER_NAME", s(t.name.clone()));
        v.insert("EVENT_MANIPULATION", s(d.event.word()));
        v.insert("EVENT_OBJECT_CATALOG", s("def"));
        v.insert("EVENT_OBJECT_SCHEMA", s(schema));
        v.insert("EVENT_OBJECT_TABLE", s(key.0));
        v.insert("ACTION_ORDER", V::U(order));
        v.insert("ACTION_CONDITION", V::N);
        v.insert("ACTION_STATEMENT", s(d.body_text.clone()));
        v.insert("ACTION_ORIENTATION", s("ROW"));
        v.insert(
            "ACTION_TIMING",
            s(if d.before { "BEFORE" } else { "AFTER" }),
        );
        v.insert("ACTION_REFERENCE_OLD_TABLE", V::N);
        v.insert("ACTION_REFERENCE_NEW_TABLE", V::N);
        v.insert("ACTION_REFERENCE_OLD_ROW", s("OLD"));
        v.insert("ACTION_REFERENCE_NEW_ROW", s("NEW"));
        v.insert("CREATED", s(t.cx.created.clone()));
        v.insert("SQL_MODE", s(t.cx.sql_mode.clone()));
        v.insert(
            "DEFINER",
            s(format!("{}@{}", t.cx.definer.0, t.cx.definer.1)),
        );
        v.insert("CHARACTER_SET_CLIENT", s(t.cx.charset_client.clone()));
        v.insert("COLLATION_CONNECTION", s(t.cx.collation_connection.clone()));
        v.insert("DATABASE_COLLATION", s(t.cx.db_collation.clone()));
        if let Err(e) = db.insert("TRIGGERS", row_of("TRIGGERS", &v)) {
            tracing::warn!(error = %e.message, "information_schema: a TRIGGERS row doesn't fit its table");
        }
    }
}

/// The `EVENTS` rows of database `dbid`, by name.
fn add_events(db: &mut MemDb, schema: &str, src: &Source<'_>, dbid: DbId, mysql: bool) {
    use super::routine::event;
    let mut es: Vec<_> = src.eng.events.values().filter(|e| e.db == dbid).collect();
    es.sort_by(|a, b| a.name.cmp(&b.name));
    for e in es {
        let Ok(d) = &e.def else { continue };
        let t = |x: &Option<(String, i64)>| x.as_ref().map_or(V::N, |v| s(v.0.clone()));
        let mut v = HashMap::new();
        v.insert("EVENT_CATALOG", s("def"));
        v.insert("EVENT_SCHEMA", s(schema));
        v.insert("EVENT_NAME", s(e.name.clone()));
        v.insert(
            "DEFINER",
            s(format!("{}@{}", e.cx.definer.0, e.cx.definer.1)),
        );
        v.insert("TIME_ZONE", s(d.time_zone.clone()));
        v.insert("EVENT_BODY", s("SQL"));
        v.insert("EVENT_DEFINITION", s(e.body.clone()));
        v.insert(
            "EVENT_TYPE",
            s(if d.at.is_some() {
                "ONE TIME"
            } else {
                "RECURRING"
            }),
        );
        v.insert("EXECUTE_AT", t(&d.at));
        v.insert(
            "INTERVAL_VALUE",
            d.every.as_ref().map_or(V::N, |x| s(x.0.clone())),
        );
        v.insert(
            "INTERVAL_FIELD",
            d.every.as_ref().map_or(V::N, |x| s(x.1.clone())),
        );
        v.insert("SQL_MODE", s(e.cx.sql_mode.clone()));
        v.insert("STARTS", t(&d.starts));
        v.insert("ENDS", t(&d.ends));
        v.insert("STATUS", s(event::status_word(d.status, mysql)));
        v.insert(
            "ON_COMPLETION",
            s(if d.preserve {
                "PRESERVE"
            } else {
                "NOT PRESERVE"
            }),
        );
        v.insert("CREATED", s(e.cx.created.clone()));
        v.insert("LAST_ALTERED", s(e.cx.modified.clone()));
        v.insert(
            "LAST_EXECUTED",
            event::last_run(src.tenant, dbid, &e.name).map_or(V::N, s),
        );
        v.insert("EVENT_COMMENT", s(d.comment.clone()));
        v.insert("ORIGINATOR", V::U(1));
        v.insert("CHARACTER_SET_CLIENT", s(e.cx.charset_client.clone()));
        v.insert("COLLATION_CONNECTION", s(e.cx.collation_connection.clone()));
        v.insert("DATABASE_COLLATION", s(e.cx.db_collation.clone()));
        if let Err(err) = db.insert("EVENTS", row_of("EVENTS", &v)) {
            tracing::warn!(error = %err.message, "information_schema: an EVENTS row doesn't fit its table");
        }
    }
}

#[allow(clippy::too_many_lines)] // one row of each table
fn add_routine(
    db: &mut MemDb,
    schema: &str,
    r: &super::routine::Routine,
    db_cs: &(String, String),
) {
    use super::routine::Kind;
    let mut put = |t: &str, vals: HashMap<&str, V>| {
        if let Err(e) = db.insert(t, row_of(t, &vals)) {
            tracing::warn!(table = t, error = %e.message, "information_schema: a row doesn't fit its table");
        }
    };
    let Ok((c, _)) = &r.def else { return };
    let function = r.kind == Kind::Function;
    let kind = if function { "FUNCTION" } else { "PROCEDURE" };
    let mut v = HashMap::new();
    v.insert("SPECIFIC_NAME", s(r.name.clone()));
    v.insert("ROUTINE_CATALOG", s("def"));
    v.insert("ROUTINE_SCHEMA", s(schema));
    v.insert("ROUTINE_NAME", s(r.name.clone()));
    v.insert("ROUTINE_TYPE", s(kind));
    v.insert("DATA_TYPE", s(""));
    if let Some(ty) = c.returns.as_deref()
        && let Some(f) = type_facts(ty, db_cs)
    {
        let names = [
            "DATA_TYPE",
            "CHARACTER_MAXIMUM_LENGTH",
            "CHARACTER_OCTET_LENGTH",
            "NUMERIC_PRECISION",
            "NUMERIC_SCALE",
            "DATETIME_PRECISION",
            "CHARACTER_SET_NAME",
            "COLLATION_NAME",
            "DTD_IDENTIFIER",
        ];
        for (n, x) in names.into_iter().zip(f) {
            v.insert(n, x);
        }
    }
    v.insert("ROUTINE_BODY", s("SQL"));
    v.insert("ROUTINE_DEFINITION", s(c.body_text.clone()));
    v.insert("PARAMETER_STYLE", s("SQL"));
    v.insert(
        "IS_DETERMINISTIC",
        s(if c.chars.deterministic == Some(true) {
            "YES"
        } else {
            "NO"
        }),
    );
    v.insert(
        "SQL_DATA_ACCESS",
        s(c.chars.access.unwrap_or_default().words()),
    );
    v.insert(
        "SECURITY_TYPE",
        s(if c.chars.invoker == Some(true) {
            "INVOKER"
        } else {
            "DEFINER"
        }),
    );
    v.insert("CREATED", s(r.cx.created.clone()));
    v.insert("LAST_ALTERED", s(r.cx.modified.clone()));
    v.insert("SQL_MODE", s(r.cx.sql_mode.clone()));
    v.insert(
        "ROUTINE_COMMENT",
        s(c.chars.comment.clone().unwrap_or_default()),
    );
    v.insert(
        "DEFINER",
        s(format!("{}@{}", r.cx.definer.0, r.cx.definer.1)),
    );
    v.insert("CHARACTER_SET_CLIENT", s(r.cx.charset_client.clone()));
    v.insert("COLLATION_CONNECTION", s(r.cx.collation_connection.clone()));
    v.insert("DATABASE_COLLATION", s(r.cx.db_collation.clone()));
    put("ROUTINES", v);
    let names = [
        "DATA_TYPE",
        "CHARACTER_MAXIMUM_LENGTH",
        "CHARACTER_OCTET_LENGTH",
        "NUMERIC_PRECISION",
        "NUMERIC_SCALE",
        "DATETIME_PRECISION",
        "CHARACTER_SET_NAME",
        "COLLATION_NAME",
        "DTD_IDENTIFIER",
    ];
    let base = |v: &mut HashMap<&str, V>| {
        v.insert("SPECIFIC_CATALOG", s("def"));
        v.insert("SPECIFIC_SCHEMA", s(schema));
        v.insert("SPECIFIC_NAME", s(r.name.clone()));
        v.insert("ROUTINE_TYPE", s(kind));
    };
    if let Some(ty) = c.returns.as_deref() {
        let mut v = HashMap::new();
        base(&mut v);
        v.insert("ORDINAL_POSITION", V::U(0));
        if let Some(f) = type_facts(ty, db_cs) {
            for (n, x) in names.into_iter().zip(f) {
                v.insert(n, x);
            }
        }
        put("PARAMETERS", v);
    }
    for (i, p) in c.params.iter().enumerate() {
        let mut v = HashMap::new();
        base(&mut v);
        v.insert("ORDINAL_POSITION", V::U(i as u64 + 1));
        v.insert("PARAMETER_MODE", s(p.mode.word()));
        v.insert("PARAMETER_NAME", s(p.name.clone()));
        if let Some(f) = type_facts(&p.ty, db_cs) {
            for (n, x) in names.into_iter().zip(f) {
                v.insert(n, x);
            }
        }
        put("PARAMETERS", v);
    }
}

/// The physical schemas of tenant `tenant` that `sql` names, with their
/// databases.
fn schemas_named(sql: &str, tenant: u64) -> Vec<(String, DbId)> {
    let prefix = format!("t{tenant}_d");
    let mut out: Vec<(String, DbId)> = Vec::new();
    let b = sql.as_bytes();
    let mut i = 0;
    while let Some(k) = sql[i..].find(&prefix) {
        let start = i + k;
        let mut j = start;
        while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'_') {
            j += 1;
        }
        let name = &sql[start..j];
        if let Ok(sn) = name.parse::<sprig_common::names::SchemaName>()
            && let Some(db) = sn.db()
            && !out.iter().any(|(n, _)| n == name)
        {
            out.push((name.to_owned(), db));
        }
        i = j.max(start + 1);
    }
    out
}

/// The name layer's statement with two of its forms put the planner's way:
/// `CONVERT('x' USING cs) COLLATE c` (a logical name as the view's
/// character set) is the string itself, and the conjuncts that hide keys
/// on hidden columns, `AND (a, b) NOT IN (SELECT ...)`, go (the engine's
/// tables have no hidden columns).
#[allow(clippy::too_many_lines)] // one pass per form the name layer writes
fn simplify(sql: &str) -> String {
    // Functional key parts (the MySQL port's hidden `_sprig_fx_` columns)
    // are engine columns too: their join stays and finds each one's
    // expression. Automatic indexes (`sprig_auto_`) are MariaDB-side.
    let mut owned = sql.replace(" AND LEFT(`INDEX_NAME`, 11) <> 'sprig_auto_'", "");
    // A pair compared with a subquery's pairs (the MySQL port's hidden
    // `json_valid` checks), which the planner reads as one value each.
    owned = owned.replace(
        "(`TABLE_NAME`, `CONSTRAINT_NAME`) IN (SELECT `TABLE_NAME`, `CONSTRAINT_NAME` FROM",
        "CONCAT(`TABLE_NAME`, '`.`', `CONSTRAINT_NAME`) IN (SELECT CONCAT(`TABLE_NAME`, '`.`', `CONSTRAINT_NAME`) FROM",
    );
    // `TABLE_CONSTRAINTS`' conjunct that hides checks naming a hidden
    // column stays (SE2314): the engine's tables have them (a functional
    // key part's `_sprig_fxck_` check), unlike hidden-column keys. As one
    // value each, so the pass below doesn't drop it.
    owned = owned.replace(
        " AND (`TABLE_NAME`, `CONSTRAINT_NAME`) NOT IN (SELECT `TABLE_NAME`, `CONSTRAINT_NAME` FROM information_schema.CHECK_CONSTRAINTS ",
        " AND CONCAT(`TABLE_NAME`, '`.`', `CONSTRAINT_NAME`) NOT IN (SELECT CONCAT(`TABLE_NAME`, '`.`', `CONSTRAINT_NAME`) FROM information_schema.CHECK_CONSTRAINTS ",
    );
    // The MySQL port's `COLUMN_TYPE`, `COLUMN_DEFAULT` and `EXTRA` forms
    // are computed with the rows (the `_sprig_my_` columns): no regular
    // expression runs for `SHOW COLUMNS` or the MySQL-shaped `COLUMNS`.
    if owned.contains("REGEXP") {
        for nbe in [false, true] {
            let lit = |v: &str| sprig_sql::names::rewrite::sql_string(v, nbe);
            let [ty, def, extra] = sprig_sql::compat::schema::mysql_column_exprs(&lit);
            owned = owned
                .replace(&ty, "`_sprig_my_type`")
                .replace(&def, "`_sprig_my_default`")
                .replace(&extra, "`_sprig_my_extra`");
        }
    }
    // A definer column read through the tenant's account names: the
    // engine's rows already hold the tenant's names.
    let head = "CONVERT(IFNULL((SELECT `account` FROM `__sprig_sys`.`__sprig_names_v` WHERE `name` = SUBSTRING_INDEX(`";
    while let Some(a) = owned.find(head) {
        let rest = &owned[a + head.len()..];
        let Some(col_end) = rest.find('`') else { break };
        let col = rest[..col_end].to_owned();
        let tail = format!("`, '@', 1)), `{col}`) USING utf8mb3)");
        let Some(b) = rest.find(&tail) else { break };
        let end = a + head.len() + b + tail.len();
        owned.replace_range(a..end, &format!("`{col}`"));
    }
    let sql = owned.as_str();
    let mut out = String::with_capacity(sql.len());
    let b = sql.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let rest = &sql[i..];
        // Bytes, not `str` slices: a name before the literal may hold a
        // character of more than one byte (SE1379: `'Unitéble2'` panicked).
        if rest
            .as_bytes()
            .get(..9)
            .is_some_and(|h| h.eq_ignore_ascii_case(b"CONVERT('"))
        {
            // The string literal, then ` USING cs)`, then ` COLLATE c`.
            let mut j = i + 9;
            while j < b.len() {
                if b[j] == b'\\' {
                    j += 2;
                    continue;
                }
                if b[j] == b'\'' {
                    if b.get(j + 1) == Some(&b'\'') {
                        j += 2;
                        continue;
                    }
                    break;
                }
                j += 1;
            }
            let lit = &sql[i + 8..=j.min(b.len() - 1)];
            let after = &sql[(j + 1).min(b.len())..];
            if let Some(using) = after.strip_prefix(" USING ")
                && let Some(close) = using.find(')')
            {
                let mut k = j + 1 + 7 + close + 1;
                let tail = &sql[k..];
                if tail.len() > 9 && tail.as_bytes()[..9].eq_ignore_ascii_case(b" COLLATE ") {
                    let name_len = tail[9..]
                        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                        .unwrap_or(tail.len() - 9);
                    k += 9 + name_len;
                }
                out.push_str(lit);
                i = k;
                continue;
            }
        }
        if rest.starts_with(" AND (`")
            && let Some(p) = rest.find(") NOT IN (SELECT ")
        {
            let head = &rest[6..p];
            if head.starts_with('`') && !head.contains('(') {
                // Skip to the parenthesis that closes the subquery.
                let start = i + p + ") NOT IN (".len();
                let mut depth = 1;
                let mut k = start;
                let mut in_str = false;
                while k < b.len() && depth > 0 {
                    match b[k] {
                        b'\'' => in_str = !in_str,
                        b'(' if !in_str => depth += 1,
                        b')' if !in_str => depth -= 1,
                        _ => {}
                    }
                    k += 1;
                }
                i = k;
                continue;
            }
        }
        let ch = rest.chars().next().unwrap_or(' ');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Whether `sql` reads one of the tables built here.
pub(crate) fn reads_tables(sql: &str) -> bool {
    reads_any(sql, &TABLES)
}

/// Whether `sql` reads one of the tables built only for a tenant without
/// MariaDB ([`EXTRA_TABLES`]).
pub(crate) fn reads_extra(sql: &str) -> bool {
    reads_any(sql, &EXTRA_TABLES)
}

fn reads_any(sql: &str, tables: &[&str]) -> bool {
    let l = sql.to_ascii_lowercase();
    l.contains("information_schema")
        && tables.iter().any(|t| {
            let t = t.to_ascii_lowercase();
            ends_word(&l, &format!("information_schema.{t}"))
                || l.contains(&format!("information_schema`.`{t}`"))
        })
}

/// Whether `pat` occurs in `l` not followed by a name character (so
/// `information_schema.tables` doesn't match `..._extensions`).
fn ends_word(l: &str, pat: &str) -> bool {
    l.match_indices(pat).any(|(i, _)| {
        l[i + pat.len()..]
            .chars()
            .next()
            .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_' || c == '$'))
    })
}

/// The name of a column definition payload made by [`coldef`].
fn coldef_name(d: &[u8]) -> Option<String> {
    let mut i = 0;
    let mut field = || -> Option<&[u8]> {
        let n = usize::from(*d.get(i)?);
        if n >= 0xfb {
            return None;
        }
        let v = d.get(i + 1..i + 1 + n)?;
        i += 1 + n;
        Some(v)
    };
    for _ in 0..4 {
        field()?;
    }
    field().map(|n| String::from_utf8_lossy(n).into_owned())
}

/// The rows of a `SHOW` answer that `filter` (`WHERE ...` over the
/// answer's column names, as the server takes it) keeps, run on the
/// planner over the answer as a table of strings. `None`: the planner
/// can't run the condition (the backend's answer stands, as before).
pub(crate) fn filter_answer(answer: Answer, filter: &str) -> Option<Answer> {
    use sqlparser::dialect::MySqlDialect;
    use sqlparser::parser::Parser;
    let names: Vec<String> = answer
        .defs
        .iter()
        .map(|d| coldef_name(d))
        .collect::<Option<_>>()?;
    let ci = collation_named("utf8mb4_general_ci")?;
    let table = "_sprig_show";
    let columns = names
        .iter()
        .map(|n| {
            ColumnDef::new(
                n,
                ColType::VarChar {
                    chars: 16_383,
                    collation: ci,
                },
            )
        })
        .collect();
    let mut db = MemDb::new("information_schema");
    db.create_table(TableDef {
        schema: "information_schema".into(),
        name: table.into(),
        columns,
        primary: None,
        indexes: Vec::new(),
    });
    for row in &answer.rows {
        let vals = sprig_proto_mysql::resultset::decode_text_row(row, names.len()).ok()?;
        let datums = vals
            .iter()
            .map(|v| match v {
                Some(b) => Datum::Str(Bytes::copy_from_slice(b)),
                None => Datum::Null,
            })
            .collect();
        db.insert(table, datums).ok()?;
    }
    let sql = format!("SELECT * FROM information_schema.`{table}` {filter}");
    let stmts = Parser::parse_sql(&MySqlDialect {}, &sql).ok()?;
    let [stmt] = stmts.as_slice() else {
        return None;
    };
    let session = sprig_exec::Session::new(sprig_exec::Persona::MariaDb);
    let storage: Arc<dyn sprig_plan::access::Storage> = Arc::new(db.clone());
    let planner = sprig_plan::Planner::new(&db, storage, &session);
    let mut plan = planner.plan(stmt, &[]).ok()?;
    let mut ctx = sprig_exec::Ctx::with_params(&session, &[]);
    let mut rows = Vec::new();
    while let Some(r) = plan.source.next(&mut ctx).ok()? {
        let vals: Vec<Option<Bytes>> = r
            .iter()
            .map(|v| match v {
                Datum::Str(b) | Datum::Bytes(b) => Some(b.clone()),
                _ => None,
            })
            .collect();
        rows.push(sprig_proto_mysql::resultset::encode_text_row(
            vals.iter().map(|v| v.as_deref()),
        ));
    }
    Some(Answer {
        defs: answer.defs,
        rows,
        no_index: answer.no_index,
        conds: Vec::new(),
    })
}

/// What the engine needs to answer: the tables' definitions per database
/// and their counters.
pub(crate) struct Source<'a> {
    /// The session's grants, roles, variables and status, for the tables
    /// of [`SESSION_TABLES`] (a tenant without MariaDB); `None`: those
    /// tables have no rows.
    pub session: Option<&'a SessionFacts>,
    /// The session's temporary tables in `eng` (the MariaDB port lists
    /// them): object, the engine each was created with (SE643).
    pub temps: &'a HashMap<u64, &'static str>,
    pub eng: &'a EngineCatalog,
    pub tenant: u64,
    /// The next `AUTO_INCREMENT` value per table object.
    pub counters: &'a HashMap<u64, u64>,
    /// Each table's row count (`TABLE_ROWS`), when the query asks for it.
    pub rows: &'a HashMap<u64, u64>,
    /// Each table's stored bytes as the store estimates them, (rows,
    /// indexes and the rest), when the query asks for sizes (SE768).
    pub bytes: &'a HashMap<u64, (u64, u64)>,
    /// A partitioned table's rows per partition (`PARTITIONS.TABLE_ROWS`),
    /// when the query asks for them.
    pub part_rows: &'a HashMap<u64, Vec<u64>>,
    /// The tenant's logic functions and procedures (engine-tier code).
    pub logic: &'a [LogicRoutine],
    /// `@sprig_show_auto_indexes = 1`: automatic indexes (`sprig_auto_*`)
    /// are listed in `STATISTICS` and count in `COLUMN_KEY`; otherwise
    /// they are left out, as schema tools expect.
    pub show_auto_indexes: bool,
}

/// A function or procedure of a logic module (`CREATE FUNCTION ...
/// LANGUAGE kirun | javascript | lua`): engine-tier code, listed in
/// `ROUTINES` and `PARAMETERS` beside the SQL routines, with
/// `ROUTINE_BODY` `EXTERNAL` and its language in `EXTERNAL_LANGUAGE`.
#[derive(Debug, Clone)]
pub(crate) struct LogicRoutine {
    /// The database.
    pub db: DbId,
    /// The name.
    pub name: String,
    /// A function (else a procedure).
    pub function: bool,
    /// `kirun`, `javascript`, `lua`.
    pub runtime: String,
    /// `SQL SECURITY INVOKER`.
    pub invoker: bool,
    /// Declared `DETERMINISTIC`.
    pub deterministic: bool,
    /// The parameters: name and SQL type.
    pub params: Vec<(String, String)>,
    /// A function's SQL return type, when it declares one.
    pub returns: Option<String>,
    /// `user@host`.
    pub definer: String,
    /// When it was created (`YYYY-MM-DD hh:mm:ss`, UTC).
    pub created: String,
}

/// The SQL type a logic parameter of type `ty` (the runtime's name) is
/// declared with, when the module records none.
pub(crate) fn logic_sql_type(ty: &str) -> &'static str {
    match ty {
        "i8" | "i16" | "i32" | "i64" | "int" | "integer" | "long" => "bigint(20)",
        "u8" | "u16" | "u32" | "u64" => "bigint(20) unsigned",
        "f32" | "f64" | "float" | "double" | "number" => "double",
        "bool" | "boolean" => "tinyint(1)",
        _ => "longtext",
    }
}

/// A logic routine's `ROUTINES` and `PARAMETERS` rows.
fn add_logic_routine(db: &mut MemDb, schema: &str, r: &LogicRoutine, db_cs: &(String, String)) {
    let mut put = |t: &str, vals: HashMap<&str, V>| {
        if let Err(e) = db.insert(t, row_of(t, &vals)) {
            tracing::warn!(table = t, error = %e.message, "information_schema: a row doesn't fit its table");
        }
    };
    let kind = if r.function { "FUNCTION" } else { "PROCEDURE" };
    let names = [
        "DATA_TYPE",
        "CHARACTER_MAXIMUM_LENGTH",
        "CHARACTER_OCTET_LENGTH",
        "NUMERIC_PRECISION",
        "NUMERIC_SCALE",
        "DATETIME_PRECISION",
        "CHARACTER_SET_NAME",
        "COLLATION_NAME",
        "DTD_IDENTIFIER",
    ];
    let mut v = HashMap::new();
    v.insert("SPECIFIC_NAME", s(r.name.clone()));
    v.insert("ROUTINE_CATALOG", s("def"));
    v.insert("ROUTINE_SCHEMA", s(schema));
    v.insert("ROUTINE_NAME", s(r.name.clone()));
    v.insert("ROUTINE_TYPE", s(kind));
    v.insert("DATA_TYPE", s(""));
    if let Some(ty) = r.returns.as_deref()
        && let Some(f) = type_facts(ty, db_cs)
    {
        for (n, x) in names.into_iter().zip(f) {
            v.insert(n, x);
        }
    }
    v.insert("ROUTINE_BODY", s("EXTERNAL"));
    v.insert("EXTERNAL_NAME", s(r.name.clone()));
    v.insert("EXTERNAL_LANGUAGE", s(r.runtime.to_ascii_uppercase()));
    v.insert("PARAMETER_STYLE", s("SQL"));
    v.insert(
        "IS_DETERMINISTIC",
        s(if r.deterministic { "YES" } else { "NO" }),
    );
    v.insert("SQL_DATA_ACCESS", s("CONTAINS SQL"));
    v.insert(
        "SECURITY_TYPE",
        s(if r.invoker { "INVOKER" } else { "DEFINER" }),
    );
    v.insert("CREATED", s(r.created.clone()));
    v.insert("LAST_ALTERED", s(r.created.clone()));
    v.insert("SQL_MODE", s(""));
    v.insert("ROUTINE_COMMENT", s(""));
    v.insert("DEFINER", s(r.definer.clone()));
    v.insert("CHARACTER_SET_CLIENT", s(db_cs.0.clone()));
    v.insert("COLLATION_CONNECTION", s(db_cs.1.clone()));
    v.insert("DATABASE_COLLATION", s(db_cs.1.clone()));
    put("ROUTINES", v);
    let base = |v: &mut HashMap<&str, V>| {
        v.insert("SPECIFIC_CATALOG", s("def"));
        v.insert("SPECIFIC_SCHEMA", s(schema));
        v.insert("SPECIFIC_NAME", s(r.name.clone()));
        v.insert("ROUTINE_TYPE", s(kind));
    };
    if let Some(ty) = r.returns.as_deref() {
        let mut v = HashMap::new();
        base(&mut v);
        v.insert("ORDINAL_POSITION", V::U(0));
        if let Some(f) = type_facts(ty, db_cs) {
            for (n, x) in names.into_iter().zip(f) {
                v.insert(n, x);
            }
        }
        put("PARAMETERS", v);
    }
    for (i, (name, ty)) in r.params.iter().enumerate() {
        let mut v = HashMap::new();
        base(&mut v);
        v.insert("ORDINAL_POSITION", V::U(i as u64 + 1));
        v.insert("PARAMETER_MODE", s("IN"));
        v.insert("PARAMETER_NAME", s(name.clone()));
        if let Some(f) = type_facts(ty, db_cs) {
            for (n, x) in names.into_iter().zip(f) {
                v.insert(n, x);
            }
        }
        put("PARAMETERS", v);
    }
}

/// The answer to `sql`, or `None` when the engine leaves it to the
/// backend.
/// What the result metadata of a query over these tables depends on,
/// from its outer `SELECT`.
#[derive(Debug, Default, PartialEq, Eq)]
struct OuterShape {
    /// MySQL 8.4 reads it through a temporary table: `DISTINCT`,
    /// `GROUP BY`, or an `ORDER BY` on a column the `WHERE` doesn't fix
    /// to one value.
    temp: bool,
    /// It has a `GROUP BY`.
    grouped: bool,
    /// Result names given by an alias, with the column each reads.
    aliases: HashMap<String, String>,
    /// Columns the select list reads as themselves (upper case).
    plain: HashSet<String>,
}

fn outer_shape(stmt: &sqlparser::ast::Statement) -> OuterShape {
    use sqlparser::ast::{
        BinaryOperator, Distinct, Expr, GroupByExpr, OrderByKind, SelectItem, SetExpr, Statement,
        Value,
    };
    let mut out = OuterShape::default();
    let Statement::Query(q) = stmt else {
        return out;
    };
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return out;
    };
    let column_of = |e: &Expr| match e {
        Expr::Identifier(i) => Some(i.value.to_ascii_uppercase()),
        Expr::CompoundIdentifier(p) => p.last().map(|i| i.value.to_ascii_uppercase()),
        _ => None,
    };
    for item in &sel.projection {
        match item {
            SelectItem::ExprWithAlias { expr, alias } => {
                if let Some(col) = column_of(expr) {
                    out.aliases.insert(alias.value.clone(), col);
                }
            }
            SelectItem::UnnamedExpr(e) => {
                if let Some(col) = column_of(e) {
                    out.plain.insert(col);
                }
            }
            // `*` names every column as itself.
            _ => {}
        }
    }
    // Columns the WHERE fixes: `col = constant` conjuncts.
    let mut fixed = Vec::new();
    let mut stack: Vec<&Expr> = sel.selection.iter().collect();
    while let Some(e) = stack.pop() {
        match e {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                stack.push(left.as_ref());
                stack.push(right.as_ref());
            }
            Expr::Nested(x) => stack.push(x.as_ref()),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                for (a, b) in [(left, right), (right, left)] {
                    if let (Some(c), Expr::Value(_)) = (column_of(a), b.as_ref()) {
                        fixed.push(c);
                    }
                }
            }
            _ => {}
        }
    }
    let grouped = matches!(&sel.group_by, GroupByExpr::Expressions(l, _) if !l.is_empty())
        || matches!(&sel.group_by, GroupByExpr::All(_));
    out.grouped = grouped;
    let distinct = matches!(sel.distinct, Some(Distinct::Distinct));
    let ordered = q.order_by.as_ref().is_some_and(|ob| match &ob.kind {
        OrderByKind::Expressions(list) => list.iter().any(|o| match &o.expr {
            Expr::Value(v) if matches!(v.value, Value::Null) => false,
            x => column_of(x).is_none_or(|c| !fixed.contains(&c)),
        }),
        OrderByKind::All(_) => true,
    });
    out.temp = grouped || distinct || ordered;
    out
}

/// The engine's answer to an `information_schema` query: a query the
/// planner refuses with one of the servers' errors (an unknown column,
/// say) gets that error, worded as the port's server words it. `None`
/// when it isn't one of the tables answered here.
pub(crate) fn answer_or_error(
    sql: &str,
    src: &Source<'_>,
    mysql: bool,
) -> Option<sprig_common::Result<Answer>> {
    match try_answer(sql, src, mysql) {
        Ok(a) => Some(Ok(a)),
        Err(Unanswered {
            error: Some(mut e), ..
        }) => {
            if mysql && e.code == 1054 {
                e.message = mysql_clause_words(&e.message);
            }
            Some(Err(super::general::sql_error(e)))
        }
        Err(why) => {
            tracing::info!(why = %why, sql, "information_schema: not answered");
            None
        }
    }
}

/// MariaDB's clause names in a 1054 message as MySQL writes them (the
/// name layer's statement is planned under MariaDB's rules on both ports).
fn mysql_clause_words(message: &str) -> String {
    const WORDS: [(&str, &str); 6] = [
        ("in 'SELECT'", "in 'field list'"),
        ("in 'WHERE'", "in 'where clause'"),
        ("in 'ON'", "in 'on clause'"),
        ("in 'GROUP BY'", "in 'group statement'"),
        ("in 'HAVING'", "in 'having clause'"),
        ("in 'ORDER BY'", "in 'order clause'"),
    ];
    for (maria, my) in WORDS {
        if let Some(head) = message.strip_suffix(maria) {
            return format!("{head}{my}");
        }
    }
    message.to_owned()
}

/// Why the engine didn't answer a query: a note for the log, and the
/// planner's or executor's error when it gave one.
#[derive(Debug)]
struct Unanswered {
    why: String,
    error: Option<sprig_exec::SqlError>,
}

impl std::fmt::Display for Unanswered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why)
    }
}

impl From<String> for Unanswered {
    fn from(why: String) -> Self {
        Self { why, error: None }
    }
}

impl From<&str> for Unanswered {
    fn from(why: &str) -> Self {
        Self {
            why: why.to_owned(),
            error: None,
        }
    }
}

#[allow(clippy::too_many_lines)] // build, plan, run, describe: one pass
fn try_answer(sql: &str, src: &Source<'_>, mysql: bool) -> Result<Answer, Unanswered> {
    use sqlparser::dialect::MySqlDialect;
    use sqlparser::parser::Parser;
    let simplified = simplify(sql);
    let sql = simplified.as_str();
    let stmts = Parser::parse_sql(&MySqlDialect {}, sql).map_err(|e| format!("parse: {e}"))?;
    let [stmt] = stmts.as_slice() else {
        return Err("not one statement".into());
    };
    let mut db = MemDb::new("information_schema");
    for t in TABLES {
        db.create_table(plan_def(t));
    }
    // The tables that name no schema (a tenant without MariaDB): built
    // when the query reads one.
    let extra = reads_extra(sql);
    if extra {
        for t in EXTRA_TABLES {
            db.create_table(plan_def(t));
        }
        add_static(&mut db, mysql);
        if let Some(f) = src.session {
            add_session(&mut db, f, mysql);
        }
    }
    for (schema, dbid) in schemas_named(sql, src.tenant) {
        if !src.eng.dbs.contains(&dbid) {
            continue;
        }
        if extra
            && let Some(f) = src.session
            && let Some(name) = f.db_names.get(&dbid)
        {
            add_privileges_on(&mut db, &schema, name, f);
        }
        let mut objs: Vec<(&String, &sprig_common::ids::ObjectId)> = src
            .eng
            .by_name
            .iter()
            .filter(|((d, _), _)| *d == dbid)
            .map(|((_, n), o)| (n, o))
            .collect();
        objs.sort();
        for (name, o) in objs {
            if name.starts_with("__sprig_") {
                continue;
            }
            let Some(text) = src.eng.texts.get(o) else {
                continue;
            };
            let Ok(def) = define::parse_stored(text) else {
                continue;
            };
            let def = super::show::visible(def, src.show_auto_indexes);
            let created = src.eng.created.get(o).map(|t| {
                let secs = t
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs());
                utc_datetime(secs)
            });
            add_table(
                &mut db,
                &schema,
                &def,
                src.counters.get(&o.0).copied(),
                created,
                src.rows.get(&o.0).copied(),
                src.bytes.get(&o.0).copied(),
                src.part_rows.get(&o.0),
                src.temps.get(&o.0).copied(),
            );
        }
        let mut views: Vec<_> = src
            .eng
            .views
            .iter()
            .filter(|((d, _), _)| *d == dbid)
            .filter_map(|(_, v)| v.as_ref().as_ref().ok())
            .collect();
        views.sort_by(|a, b| a.name.cmp(&b.name));
        let table_def = |n: &str| -> Option<Def> {
            let o = src
                .eng
                .by_name
                .iter()
                .find(|((d, t), _)| *d == dbid && t.eq_ignore_ascii_case(n))
                .map(|(_, o)| o)?;
            define::parse_stored(src.eng.texts.get(o)?).ok()
        };
        for v in views {
            add_view(&mut db, &schema, v, mysql, &table_def);
        }
        let (cs, coll) = src
            .eng
            .charsets
            .get(&dbid)
            .filter(|(cs, co)| !cs.is_empty() && !co.is_empty())
            .map_or_else(
                || {
                    (
                        "utf8mb4".to_owned(),
                        define::default_collation("utf8mb4").to_owned(),
                    )
                },
                Clone::clone,
            );
        add_schema(&mut db, &schema, &cs, &coll);
        let mut routines: Vec<_> = src
            .eng
            .routines
            .iter()
            .filter(|((d, _, _), _)| *d == dbid)
            .map(|(_, r)| r)
            .collect();
        routines.sort_by(|a, b| a.name.cmp(&b.name));
        for r in routines {
            add_routine(&mut db, &schema, r, &(cs.clone(), coll.clone()));
        }
        for r in src.logic.iter().filter(|r| r.db == dbid) {
            // A SQL routine of the same name is the one the database runs.
            if src.eng.routines.keys().any(|(d, k, n)| {
                *d == dbid
                    && n.eq_ignore_ascii_case(&r.name)
                    && (*k == super::routine::Kind::Function) == r.function
            }) {
                continue;
            }
            add_logic_routine(&mut db, &schema, r, &(cs.clone(), coll.clone()));
        }
        add_triggers(&mut db, &schema, src.eng, dbid);
        add_events(&mut db, &schema, src, dbid, mysql);
        let mut seqs: Vec<&String> = src
            .eng
            .seq_names
            .keys()
            .filter(|(d, _)| *d == dbid)
            .map(|(_, n)| n)
            .collect();
        seqs.sort();
        for n in seqs {
            add_sequence(&mut db, &schema, n);
            if extra
                && let Some(e) = src
                    .eng
                    .seq_names
                    .get(&(dbid, n.clone()))
                    .and_then(|o| src.eng.seq_by_object.get(o))
                && let Ok(d) = &e.def
            {
                add_sequence_row(&mut db, &schema, d);
            }
        }
    }
    // `performance_schema`'s tables, where the name layer's view has
    // their branch (SE1350).
    if sql.contains("information_schema.TABLES WHERE `TABLE_SCHEMA` = 'performance_schema'") {
        add_ps_tables(&mut db, mysql);
    }
    // The name layer wrote the statement for MariaDB, whichever port the
    // client is on: it runs under MariaDB's rules.
    let session = sprig_exec::Session::new(sprig_exec::Persona::MariaDb);
    let storage: Arc<dyn sprig_plan::access::Storage> = Arc::new(db.clone());
    let planner = sprig_plan::Planner::new(&db, storage, &session);
    let mut plan = planner.plan(stmt, &[]).map_err(|e| Unanswered {
        why: format!("plan: {}", e.message),
        error: Some(e),
    })?;
    let mut ctx = sprig_exec::Ctx::with_params(&session, &[]);
    let mut rows = Vec::new();
    while let Some(r) = plan.source.next(&mut ctx).map_err(|e| Unanswered {
        why: format!("run: {}", e.message),
        error: Some(e),
    })? {
        rows.push(r);
    }
    // Every result column must be one of the tables' own columns.
    let l = sql.to_ascii_lowercase();
    // The table the outer query reads: the name layer names its derived
    // table after it.
    let all = || TABLES.iter().chain(EXTRA_TABLES.iter().filter(|_| extra));
    let table = all()
        .find(|t| l.contains(&format!(") as `{}`", t.to_ascii_lowercase())))
        .or_else(|| {
            all().find(|t| {
                ends_word(
                    &l,
                    &format!("information_schema.{}", t.to_ascii_lowercase()),
                )
            })
        })
        .ok_or("no table")?;
    // The table as the query writes it: the servers name it so.
    let written = [
        format!(") as `{}`", table.to_ascii_lowercase()),
        format!("information_schema.{}", table.to_ascii_lowercase()),
    ]
    .iter()
    .find_map(|pat| {
        let at = l.find(pat.as_str())?;
        let from = at + pat.len() - table.len() - usize::from(pat.starts_with(')'));
        sql.get(from..from + table.len()).map(str::to_owned)
    })
    .unwrap_or_else(|| (*table).to_owned());
    // MariaDB's own tables on the MySQL port: MySQL has no such table.
    if mysql && MARIADB_ONLY.contains(table) {
        return Err(Unanswered {
            why: format!("{table}: not a MySQL table"),
            error: Some(sprig_exec::SqlError::new(
                1109,
                "42S02",
                format!("Unknown table '{written}' in information_schema"),
            )),
        });
    }
    let shape = outer_shape(stmt);
    let mut defs = Vec::new();
    for c in &plan.columns {
        // A column under an alias is described as the column it reads.
        let column = shape
            .aliases
            .get(&c.name)
            .map_or(c.name.as_str(), String::as_str);
        // The MySQL port: MySQL 8.4's view columns (`infoschema_mysql`).
        if mysql {
            // A column read as itself is named as the view names it.
            let alias =
                (!shape.plain.contains(&c.name.to_ascii_uppercase())).then_some(c.name.as_str());
            if let Some(d) =
                super::infoschema_mysql::coldef(table, &written, column, alias, shape.temp)
            {
                defs.push(d);
                continue;
            }
        }
        match cols_of(table).find(|x| x.1.eq_ignore_ascii_case(column)) {
            Some(&(_, org, cs, len, ty, flags)) => {
                defs.push(coldef_in(
                    "information_schema",
                    &written,
                    table,
                    &c.name,
                    org,
                    cs,
                    len,
                    ty,
                    flags,
                    0,
                ));
            }
            // A number the query computes (`COUNT(*)`, an `ORDINAL_POSITION`
            // sum): described by its type, as the servers do.
            None if c.ty.kind != sprig_exec::types::Kind::Str
                && c.ty.kind != sprig_exec::types::Kind::Null =>
            {
                let results = crate::engine::meta::Results { cs: None, mysql };
                let d = crate::engine::general::results::value_def(&c.name, &c.ty, results);
                defs.push(coldef(
                    "",
                    "",
                    &c.name,
                    "",
                    d.charset,
                    d.length,
                    d.col_type,
                    // A grouped count is read back from the grouping's
                    // temporary table, which drops `BINARY`.
                    if shape.grouped {
                        d.flags & !0x0080
                    } else {
                        d.flags
                    },
                    d.decimals,
                ));
            }
            // A column the name layer computes (the MySQL port's
            // `IS_VISIBLE`, `EXPRESSION`): a string of the derived table.
            None => defs.push(coldef("", table, &c.name, "", 224, 256, 0xfd, 0x0000, 0)),
        }
    }
    let mut out = Vec::new();
    for r in rows {
        let vals: Vec<Option<Bytes>> = r
            .iter()
            .map(|v| match v {
                Datum::Null => None,
                // A time (`CREATED`, an event's `STARTS`): its text.
                Datum::DateTime(d) => {
                    let fsp = if d.micros == 0 { 0 } else { 6 };
                    Some(Bytes::from(super::temporal::datetime_text(*d, fsp)))
                }
                Datum::Str(b) | Datum::Bytes(b) => Some(b.clone()),
                Datum::UInt(n) => Some(Bytes::from(n.to_string())),
                Datum::Int(n) => Some(Bytes::from(n.to_string())),
                // A number merged from signed and unsigned branches (an
                // inherited table's `CASE ... END AS ORDINAL_POSITION`).
                Datum::Decimal(d) => Some(Bytes::from(d.to_string())),
                other => Some(Bytes::from(format!("{other:?}"))),
            })
            .collect();
        out.push(sprig_proto_mysql::resultset::encode_text_row(
            vals.iter().map(|v| v.as_deref()),
        ));
    }
    Ok(Answer {
        defs,
        rows: out,
        no_index: true,
        conds: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use sprig_common::ids::{DbId, ObjectId};

    use super::{Answer, Source, innodb_lengths};
    use crate::engine::catalog::EngineCatalog;

    /// SE1379: names of more than one byte before or inside the text the
    /// simplifier rewrites (a session's connection panicked on them).
    #[test]
    fn simplifying_non_ascii_text() {
        for sql in [
            "SELECT * FROM t WHERE `TABLE_NAME` = 'Unitéble2'",
            "SELECT 1 FROM t WHERE (`a`) IN ('méil') AND b = CONVERT('é' USING utf8mb4)",
            "SELECT CONVERT('x' USING utf8mb4) COLLATE utf8mb4_bin, 'ñ'",
        ] {
            let out = super::simplify(sql);
            assert!(
                out.contains('é') || out.contains('ñ') || out.contains('x'),
                "{out}"
            );
        }
    }

    /// The engine's answer, if it gives one.
    fn answer(sql: &str, src: &Source<'_>, mysql: bool) -> Option<Answer> {
        super::try_answer(sql, src, mysql).ok()
    }

    /// SE2313: a TEXT's `CHARACTER_MAXIMUM_LENGTH` is its byte length in
    /// every character set, as mysql:8.4 and mariadb:11.8 show it (in
    /// `COLUMNS` and `PARAMETERS`); a VARCHAR's stays its characters.
    #[test]
    fn text_character_lengths_are_bytes() {
        let db_cs = ("utf8mb4".to_owned(), "utf8mb4_uca1400_ai_ci".to_owned());
        for (ty, chars, octets) in [
            ("TEXT", 65_535u64, 65_535u64),
            ("TEXT CHARACTER SET latin1", 65_535, 65_535),
            ("TEXT CHARACTER SET utf8mb3", 65_535, 65_535),
            ("TINYTEXT", 255, 255),
            ("MEDIUMTEXT", 16_777_215, 16_777_215),
            ("LONGTEXT", 4_294_967_295, 4_294_967_295),
            ("VARCHAR(20)", 20, 80),
            ("CHAR(5)", 5, 20),
        ] {
            let f = super::type_facts(ty, &db_cs).expect(ty);
            let n = |v: &super::V| match v {
                super::V::U(n) => Some(*n),
                _ => None,
            };
            assert_eq!((n(&f[1]), n(&f[2])), (Some(chars), Some(octets)), "{ty}");
        }
    }

    /// SE768: sizes in whole InnoDB pages from the store's estimate.
    #[test]
    fn lengths_are_whole_pages_from_the_estimate() {
        assert_eq!(innodb_lengths(None, 0), (16_384, 0));
        assert_eq!(innodb_lengths(None, 2), (16_384, 32_768));
        assert_eq!(innodb_lengths(Some((0, 900)), 0), (16_384, 0));
        assert_eq!(innodb_lengths(Some((40_000, 900)), 1), (49_152, 16_384));
        assert_eq!(
            innodb_lengths(Some((5_000_000, 3_000_000)), 2),
            (5_013_504, 3_014_656)
        );
    }

    #[test]
    fn a_rewritten_query_runs_over_the_tables() {
        let text = "CREATE TABLE `k2` (\n  `id` int(11) NOT NULL,\n  `a` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `ua` (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
        let mut eng = EngineCatalog::default();
        eng.dbs.insert(DbId(3));
        eng.by_name.insert((DbId(3), "k2".into()), ObjectId(20));
        eng.texts.insert(ObjectId(20), Arc::from(text));
        let counters = HashMap::new();
        let src = Source {
            session: None,
            temps: &HashMap::new(),
            eng: &eng,
            tenant: 7,
            counters: &counters,
            rows: &counters,
            bytes: &HashMap::new(),
            part_rows: &HashMap::new(),
            logic: &[],
            show_auto_indexes: false,
        };
        let sql = "SELECT CONSTRAINT_NAME, CONSTRAINT_TYPE FROM (SELECT `CONSTRAINT_CATALOG`, 'cc_ddl' AS `CONSTRAINT_SCHEMA`, `CONSTRAINT_NAME`, 'cc_ddl' AS `TABLE_SCHEMA`, `TABLE_NAME`, `CONSTRAINT_TYPE` FROM information_schema.TABLE_CONSTRAINTS WHERE `TABLE_SCHEMA` = 't7_d3_g1_s1' AND `TABLE_NAME` = 'k2' AND LEFT(`TABLE_NAME`, 8) <> '__sprig_') AS `TABLE_CONSTRAINTS` WHERE table_schema = 'cc_ddl' AND table_name = 'k2' ORDER BY CONSTRAINT_NAME";
        let a = answer(sql, &src, false).expect("answered");
        assert_eq!(a.rows.len(), 2);
    }

    #[test]
    fn the_tables_that_name_no_schema_answer_from_the_engine() {
        let eng = EngineCatalog::default();
        let counters = HashMap::new();
        let src = Source {
            session: None,
            temps: &HashMap::new(),
            eng: &eng,
            tenant: 7,
            counters: &counters,
            rows: &counters,
            bytes: &HashMap::new(),
            part_rows: &HashMap::new(),
            logic: &[],
            show_auto_indexes: false,
        };
        let rows = |sql: &str, mysql: bool| answer(sql, &src, mysql).map(|a| a.rows.len());
        assert_eq!(
            rows(
                "SELECT ENGINE, SUPPORT FROM information_schema.ENGINES",
                false
            ),
            Some(1)
        );
        // Collations the engine compares, and their character sets.
        let n = rows(
            "SELECT * FROM information_schema.COLLATIONS WHERE COLLATION_NAME = 'utf8mb4_bin'",
            false,
        );
        assert_eq!(n, Some(1));
        let n = rows(
            "SELECT * FROM information_schema.CHARACTER_SETS WHERE CHARACTER_SET_NAME = 'utf8mb4'",
            false,
        );
        assert_eq!(n, Some(1));
        assert!(rows("SELECT * FROM information_schema.KEYWORDS", false).unwrap_or(0) > 600);
        for t in ["PLUGINS", "FILES", "PROFILING"] {
            assert_eq!(
                rows(&format!("SELECT * FROM information_schema.{t}"), false),
                Some(0),
                "{t}"
            );
        }
        // MariaDB's own tables on the MySQL port: MySQL's 1109.
        let Some(Err(e)) =
            super::answer_or_error("SELECT * FROM information_schema.SQL_FUNCTIONS", &src, true)
        else {
            panic!("SQL_FUNCTIONS on the MySQL port: not 1109");
        };
        assert!(
            e.to_string().contains("Unknown table 'SQL_FUNCTIONS'"),
            "{e}"
        );
        // A word `TABLES` begins is another table.
        assert!(!super::reads_tables(
            "SELECT * FROM information_schema.TABLES_EXTENSIONS"
        ));
        assert!(super::reads_extra(
            "select * from information_schema.engines"
        ));
    }

    #[test]
    fn ordinal_positions_are_numbers() {
        let text = "CREATE TABLE `k2` (\n  `id` int(11) NOT NULL,\n  `a` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
        let mut eng = EngineCatalog::default();
        eng.dbs.insert(DbId(3));
        eng.by_name.insert((DbId(3), "k2".into()), ObjectId(20));
        eng.texts.insert(ObjectId(20), Arc::from(text));
        eng.dbs.insert(DbId(4));
        eng.by_name.insert((DbId(4), "k2".into()), ObjectId(21));
        eng.texts.insert(ObjectId(21), Arc::from(text));
        let counters = HashMap::new();
        let src = Source {
            session: None,
            temps: &HashMap::new(),
            eng: &eng,
            tenant: 7,
            counters: &counters,
            rows: &counters,
            bytes: &HashMap::new(),
            part_rows: &HashMap::new(),
            logic: &[],
            show_auto_indexes: false,
        };
        let branch = |s: &str, d: &str| {
            format!(
                "SELECT `TABLE_CATALOG`, '{s}' AS `TABLE_SCHEMA`, `TABLE_NAME`, `COLUMN_NAME`, `ORDINAL_POSITION` FROM information_schema.COLUMNS WHERE `TABLE_SCHEMA` = '{d}' AND LEFT(`TABLE_NAME`, 8) <> '__sprig_' AND NOT (LEFT(`COLUMN_NAME`, 7) = '_sprig_' OR `COLUMN_NAME` = 'my_row_id')"
            )
        };
        let sql = format!(
            "SELECT COLUMN_NAME, ORDINAL_POSITION FROM (SELECT * FROM ({} UNION ALL {}) AS `COLUMNS`) AS `COLUMNS` WHERE table_schema = 'cc_ddl' AND table_name = 'k2'",
            branch("cc_ddl", "t7_d3_g1_s1"),
            branch("other", "t7_d4_g1_s1")
        );
        let sql = sql.as_str();
        let a = answer(sql, &src, false).expect("answered");
        let rows: Vec<String> = a
            .rows
            .iter()
            .map(|r| String::from_utf8_lossy(r).into_owned())
            .collect();
        assert!(rows[0].ends_with("\u{1}1"), "{rows:?}");
    }

    #[test]
    fn the_statistics_view_of_both_ports_runs() {
        let text = "CREATE TABLE `v1` (\n  `id` int(11) NOT NULL,\n  `a` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `ka` (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
        let mut eng = EngineCatalog::default();
        eng.dbs.insert(DbId(37));
        eng.by_name.insert((DbId(37), "v1".into()), ObjectId(20));
        eng.texts.insert(ObjectId(20), Arc::from(text));
        let counters = HashMap::new();
        let src = Source {
            session: None,
            temps: &HashMap::new(),
            eng: &eng,
            tenant: 61_306_000_000,
            counters: &counters,
            rows: &counters,
            bytes: &HashMap::new(),
            part_rows: &HashMap::new(),
            logic: &[],
            show_auto_indexes: false,
        };
        if let Ok(sql) = std::fs::read_to_string("../../target/agent-c-catalog/obs/stat.sql") {
            let a = super::try_answer(&sql, &src, true).unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(a.rows.len(), 2);
        }
        let maria = "SELECT INDEX_NAME, SEQ_IN_INDEX, COLUMN_NAME, NON_UNIQUE FROM (SELECT `TABLE_CATALOG`, CONVERT('cc_ddl' USING utf8mb3) COLLATE utf8mb3_general_ci AS `TABLE_SCHEMA`, `TABLE_NAME`, `NON_UNIQUE`, `INDEX_NAME`, `SEQ_IN_INDEX`, `COLUMN_NAME` FROM information_schema.STATISTICS WHERE `TABLE_SCHEMA` = 't61306000000_d37_g37_s37' AND LEFT(`TABLE_NAME`, 8) <> '__sprig_' AND (`TABLE_NAME`, `INDEX_NAME`) NOT IN (SELECT `TABLE_NAME`, `INDEX_NAME` FROM information_schema.STATISTICS WHERE `TABLE_SCHEMA` = 't61306000000_d37_g37_s37' AND LEFT(`COLUMN_NAME`, 7) = '_sprig_') AND `TABLE_NAME` = 'v1') AS `STATISTICS` WHERE table_schema = 'cc_ddl' AND table_name = 'v1' ORDER BY INDEX_NAME, SEQ_IN_INDEX";
        let a = super::try_answer(maria, &src, false).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(a.rows.len(), 2);
    }

    #[test]
    fn automatic_indexes_are_listed_only_when_the_session_shows_them() {
        let text = "CREATE TABLE `v1` (\n  `id` int(11) NOT NULL,\n  `a` int(11) DEFAULT NULL,\n  `b` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `ka` (`a`),\n  KEY `sprig_auto_00c0ffee` (`b`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
        let mut eng = EngineCatalog::default();
        eng.dbs.insert(DbId(37));
        eng.by_name.insert((DbId(37), "v1".into()), ObjectId(20));
        eng.texts.insert(ObjectId(20), Arc::from(text));
        let counters = HashMap::new();
        let stats = "SELECT INDEX_NAME FROM (SELECT `TABLE_CATALOG`, 'cc_ddl' AS `TABLE_SCHEMA`, `TABLE_NAME`, `INDEX_NAME` FROM information_schema.STATISTICS WHERE `TABLE_SCHEMA` = 't7_d37_g37_s37' AND LEFT(`TABLE_NAME`, 8) <> '__sprig_') AS `STATISTICS` WHERE table_schema = 'cc_ddl' AND table_name = 'v1' ORDER BY INDEX_NAME";
        let keys = "SELECT COLUMN_KEY FROM (SELECT `TABLE_CATALOG`, 'cc_ddl' AS `TABLE_SCHEMA`, `TABLE_NAME`, `COLUMN_NAME`, `COLUMN_KEY` FROM information_schema.COLUMNS WHERE `TABLE_SCHEMA` = 't7_d37_g37_s37') AS `COLUMNS` WHERE table_schema = 'cc_ddl' AND table_name = 'v1' AND column_name = 'b'";
        for (shown, names, key) in [
            (false, vec!["PRIMARY", "ka"], ""),
            (true, vec!["PRIMARY", "ka", "sprig_auto_00c0ffee"], "MUL"),
        ] {
            let src = Source {
                session: None,
                temps: &HashMap::new(),
                eng: &eng,
                tenant: 7,
                counters: &counters,
                rows: &counters,
                bytes: &HashMap::new(),
                part_rows: &HashMap::new(),
                logic: &[],
                show_auto_indexes: shown,
            };
            let a = super::try_answer(stats, &src, false).unwrap_or_else(|e| panic!("{e}"));
            let mut got: Vec<String> = a
                .rows
                .iter()
                .map(|r| {
                    let v = sprig_proto_mysql::resultset::decode_text_row(r, 1).expect("row");
                    String::from_utf8_lossy(v[0].unwrap_or_default()).into_owned()
                })
                .collect();
            got.sort();
            assert_eq!(got, names, "shown = {shown}");
            let a = super::try_answer(keys, &src, false).unwrap_or_else(|e| panic!("{e}"));
            let v = sprig_proto_mysql::resultset::decode_text_row(&a.rows[0], 1).expect("row");
            assert_eq!(v[0].unwrap_or_default(), key.as_bytes(), "shown = {shown}");
        }
    }

    /// SE2314: a check naming a hidden column (a functional key part's
    /// `_sprig_fxck_` check) shows in neither `CHECK_CONSTRAINTS` nor
    /// `TABLE_CONSTRAINTS` of an engine table; a visible check shows in
    /// both.
    #[test]
    fn hidden_checks_leave_table_constraints() {
        let text = "CREATE TABLE `ts` (\n  `id` int(11) NOT NULL,\n  `s` varchar(30) DEFAULT NULL,\n  `_sprig_fx_0a1b2c3d` bigint(20) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  CONSTRAINT `_sprig_fxck_0a1b2c3d` CHECK (`_sprig_fx_0a1b2c3d` IS NULL OR `_sprig_fx_0a1b2c3d` > 0),\n  CONSTRAINT `c_ok` CHECK (`id` > 0)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";
        let mut eng = EngineCatalog::default();
        eng.dbs.insert(DbId(37));
        eng.by_name.insert((DbId(37), "ts".into()), ObjectId(20));
        eng.texts.insert(ObjectId(20), Arc::from(text));
        let counters = HashMap::new();
        let src = Source {
            session: None,
            temps: &HashMap::new(),
            eng: &eng,
            tenant: 7,
            counters: &counters,
            rows: &counters,
            bytes: &HashMap::new(),
            part_rows: &HashMap::new(),
            logic: &[],
            show_auto_indexes: false,
        };
        let p = "'t7_d37_g37_s37'";
        let tc = format!(
            "SELECT CONSTRAINT_NAME, CONSTRAINT_TYPE FROM (SELECT `CONSTRAINT_CATALOG`, 'cc' AS `CONSTRAINT_SCHEMA`, `CONSTRAINT_NAME`, 'cc' AS `TABLE_SCHEMA`, `TABLE_NAME`, `CONSTRAINT_TYPE` FROM information_schema.TABLE_CONSTRAINTS WHERE `TABLE_SCHEMA` = {p} AND LEFT(`TABLE_NAME`, 8) <> '__sprig_' AND (`TABLE_NAME`, `CONSTRAINT_NAME`) NOT IN (SELECT `TABLE_NAME`, `CONSTRAINT_NAME` FROM information_schema.CHECK_CONSTRAINTS WHERE `CONSTRAINT_SCHEMA` = {p} AND INSTR(`CHECK_CLAUSE`, '`_sprig_') > 0)) AS `TABLE_CONSTRAINTS` WHERE table_schema = 'cc' ORDER BY CONSTRAINT_NAME"
        );
        let cc = format!(
            "SELECT CONSTRAINT_NAME, CHECK_CLAUSE FROM (SELECT `CONSTRAINT_CATALOG`, 'cc' AS `CONSTRAINT_SCHEMA`, `CONSTRAINT_NAME`, `TABLE_NAME`, `CHECK_CLAUSE` FROM information_schema.CHECK_CONSTRAINTS WHERE `CONSTRAINT_SCHEMA` = {p} AND INSTR(`CHECK_CLAUSE`, '`_sprig_') = 0) AS `CHECK_CONSTRAINTS` WHERE constraint_schema = 'cc' ORDER BY CONSTRAINT_NAME"
        );
        let names = |sql: &str, n: usize| -> Vec<String> {
            let a = super::try_answer(sql, &src, false).unwrap_or_else(|e| panic!("{e}"));
            let mut got: Vec<String> = a
                .rows
                .iter()
                .map(|r| {
                    let v = sprig_proto_mysql::resultset::decode_text_row(r, n).expect("row");
                    String::from_utf8_lossy(v[0].unwrap_or_default()).into_owned()
                })
                .collect();
            got.sort();
            got
        };
        assert_eq!(names(&tc, 2), ["PRIMARY", "c_ok"]);
        assert_eq!(names(&cc, 2), ["c_ok"]);
    }

    #[test]
    fn the_name_layers_forms_are_simplified() {
        assert_eq!(
            super::simplify(
                "SELECT CONVERT('cc_ddl' USING utf8mb3) COLLATE utf8mb3_general_ci AS `TABLE_SCHEMA` FROM x WHERE a = 1 AND (`TABLE_NAME`, `INDEX_NAME`) NOT IN (SELECT `TABLE_NAME`, `INDEX_NAME` FROM y WHERE c IN ('a)', 'b')) ORDER BY 1"
            ),
            "SELECT 'cc_ddl' AS `TABLE_SCHEMA` FROM x WHERE a = 1 ORDER BY 1"
        );
    }

    /// The MySQL port's `SHOW COLUMNS` query runs without a regular
    /// expression: the name layer's three expressions become the computed
    /// columns, for either escape mode.
    #[test]
    fn show_columns_needs_no_regular_expression() {
        for nbe in [false, true] {
            let lit = |v: &str| sprig_sql::names::rewrite::sql_string(v, nbe);
            for full in [false, true] {
                let sql = sprig_sql::compat::schema::show_columns_sql(
                    "t7_d3_g1_s1",
                    "k2",
                    full,
                    None,
                    None,
                    &lit,
                );
                let out = super::simplify(std::str::from_utf8(&sql).unwrap());
                assert!(!out.contains("REGEXP"), "{out}");
                assert!(out.contains("`_sprig_my_type`"), "{out}");
            }
        }
    }

    #[test]
    fn mysql_forms_of_three_columns() {
        use super::{mysql_default, mysql_extra, mysql_type};
        assert_eq!(mysql_type("int(11) unsigned"), "int unsigned");
        assert_eq!(mysql_type("tinyint(1)"), "tinyint(1)");
        assert_eq!(mysql_type("tinyint(4)"), "tinyint");
        assert_eq!(mysql_type("year(4)"), "year");
        assert_eq!(
            mysql_type("smallint(5) unsigned zerofill"),
            "smallint(5) unsigned zerofill"
        );
        assert_eq!(mysql_type("decimal(10,2)"), "decimal(10,2)");
        assert_eq!(mysql_type("varchar(20)"), "varchar(20)");
        assert_eq!(mysql_default("NULL"), None);
        assert_eq!(mysql_default("'it''s\\\\x'").as_deref(), Some("it's\\x"));
        assert_eq!(mysql_default("'a\\nb'").as_deref(), Some("a\nb"));
        assert_eq!(
            mysql_default("current_timestamp()").as_deref(),
            Some("CURRENT_TIMESTAMP")
        );
        assert_eq!(
            mysql_default("current_timestamp(3)").as_deref(),
            Some("CURRENT_TIMESTAMP(3)")
        );
        assert_eq!(
            mysql_default("localtimestamp(2)").as_deref(),
            Some("now(2)")
        );
        assert_eq!(mysql_default("-5").as_deref(), Some("-5"));
        assert_eq!(mysql_extra(Some("-5"), ""), "");
        assert_eq!(mysql_extra(Some("1.5e3"), ""), "");
        assert_eq!(mysql_extra(Some("b'101'"), ""), "");
        assert_eq!(mysql_extra(Some("'x'"), ""), "");
        assert_eq!(mysql_extra(None, "auto_increment"), "auto_increment");
        assert_eq!(
            mysql_extra(
                Some("current_timestamp(3)"),
                "on update current_timestamp(3)"
            ),
            "DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)"
        );
        assert_eq!(
            mysql_extra(Some("current_timestamp()"), "on update current_timestamp()"),
            "DEFAULT_GENERATED on update CURRENT_TIMESTAMP"
        );
        assert_eq!(mysql_extra(Some("(`a` + 1)"), ""), "DEFAULT_GENERATED");
    }

    /// `SHOW ... WHERE`: the condition runs over the answer's columns.
    #[test]
    fn a_show_answer_is_filtered_by_its_where() {
        use super::super::show::{Answer, coldef};
        use sprig_proto_mysql::resultset::{decode_text_row, encode_text_row};
        let answer = Answer {
            defs: vec![
                coldef(
                    "information_schema",
                    "COLUMNS",
                    "Field",
                    "COLUMN_NAME",
                    224,
                    256,
                    0xfd,
                    1,
                    0,
                ),
                coldef(
                    "information_schema",
                    "COLUMNS",
                    "Key",
                    "COLUMN_KEY",
                    224,
                    12,
                    0xfd,
                    1,
                    0,
                ),
                coldef(
                    "information_schema",
                    "COLUMNS",
                    "Default",
                    "COLUMN_DEFAULT",
                    224,
                    12,
                    0xfd,
                    0,
                    0,
                ),
            ],
            rows: vec![
                encode_text_row([Some(&b"id"[..]), Some(&b"PRI"[..]), None]),
                encode_text_row([Some(&b"a"[..]), Some(&b""[..]), Some(&b"7"[..])]),
                encode_text_row([Some(&b"b"[..]), Some(&b"MUL"[..]), None]),
            ],
            no_index: true,
            conds: Vec::new(),
        };
        let out = super::filter_answer(answer, "WHERE `Key` <> '' AND `default` IS NULL").unwrap();
        let names: Vec<String> = out
            .rows
            .iter()
            .map(|r| {
                String::from_utf8_lossy(decode_text_row(r, 3).unwrap()[0].unwrap()).into_owned()
            })
            .collect();
        assert_eq!(names, ["id", "b"]);
        assert_eq!(out.defs.len(), 3);
    }

    #[test]
    fn defaults_are_quoted_as_mariadb_quotes_them() {
        assert_eq!(super::mariadb_quoted("'it\\'s\\\\x'"), "'it''s\\\\x'");
        assert_eq!(super::mariadb_quoted("'it''s'"), "'it''s'");
        assert_eq!(super::mariadb_quoted("'a\\nb'"), "'a\\nb'");
        assert_eq!(super::mariadb_quoted("-5"), "-5");
    }
}
