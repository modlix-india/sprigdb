//! A session's prepared statements.
//!
//! The front end maps the client's statement ids to [`StmtRef`]s; this
//! module keeps what each [`StmtRef`] needs: the SQL text, the parameter
//! count, the column definitions, the engine's plan (or the text the
//! gateway answers at each execute), and long data buffered until the
//! execute.
//!
//! **Long data** is buffered here and folded into the execute's
//! parameters. More than `gateway.long_data_max_bytes` for one statement
//! fails the next execute with 39011.

use std::collections::HashMap;

use bytes::{Bytes, BytesMut};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::command::{BoundParam, ExecuteParams, ParamValue};
use sprig_proto_mysql::resultset::column_type;
use sprig_proto_mysql::{ColumnDef, Persona, Value};

use crate::pipeline::StmtRef;
use crate::session::classify::StmtInfo;

/// One prepared statement of a session.
#[derive(Debug)]
#[allow(clippy::struct_excessive_bools)] // flags of one statement
pub(crate) struct Stmt {
    /// The SQL text.
    pub sql: Bytes,
    /// Routing and session-state facts of the text.
    pub info: StmtInfo,
    /// Parameters, as `PREPARE_OK` reports them.
    pub params: u16,
    /// Column definitions, as `PREPARE_OK` reports them.
    pub columns: Vec<ColumnDef>,
    /// Long data since the last execute, by parameter.
    pub long_data: HashMap<u16, BytesMut>,
    /// Bytes in `long_data`.
    pub long_data_bytes: usize,
    /// Long data went past the limit: the next execute fails with 39011.
    pub long_data_over: bool,
    /// Tenant sessions: a statement the gateway answers itself (DDL,
    /// settings, a local answer), kept as the client's text and planned
    /// again at each execute. Never prepared on a backend.
    pub deferred: Option<Bytes>,
    /// Tenant sessions: the client's text (logical names), which workload
    /// capture fingerprints.
    pub logical: Option<Bytes>,
    /// Tenant sessions: what the statement's privileges were checked with
    /// at prepare, checked again at execute.
    pub recheck: Option<crate::tenant::authz::Recheck>,
    /// Tenant sessions: the client's text as it came, before any rewrite
    /// (prepared again when its row-level security predicates change).
    pub client: Option<Bytes>,
    /// Tenant sessions: `deferred` holds a text
    /// with placeholders (`MATCH ... AGAINST (?)` on a search index), run
    /// at each execute with the bound values as literals.
    pub deferred_params: bool,
    /// Tenant sessions: `deferred`
    /// holds a statement with `GRAPH_TABLE` and `?` placeholders, run at
    /// each execute with the bound values written in (SQL literals
    /// outside the calls, Cypher literals inside them).
    pub graph_params: bool,
    /// Tenant sessions: the fingerprint workload capture made
    /// of `logical`, with what it was made under; the next execute under
    /// the same reuses it instead of normalizing the text again.
    pub fp: Option<(
        super::capture::FpKey,
        sprig_workload::fingerprint::Fingerprint,
    )>,
    /// 3306: the table MySQL names in a duplicate-key error of `logical`
    /// (`errmap::dup_key_table`), with the lexer's options it was found
    /// under: worked out at the first execute, not at each.
    pub dup_table: Option<(sprig_sql::lex::LexOptions, Option<String>)>,
    /// The `Com_*` counter an execute of `sql` bumps besides
    /// `Com_stmt_execute` (`SHOW STATUS`), found at the first execute.
    #[allow(clippy::option_option)] // not looked up yet / no counter / the counter
    pub com: Option<Option<&'static str>>,
    /// Tenant sessions: the plan of a statement on an engine database
    /// (`engine_seam`); never prepared on a backend.
    pub engine: Option<Box<super::engine_seam::EnginePrepared>>,
    /// Tenant sessions: `SET STATEMENT ... FOR` prepared (3307), or 3306's
    /// `SET_VAR` hints: the `SET` each execute runs first, its variables
    /// put back afterwards (SE1560).
    pub scoped: Option<Bytes>,
}

impl Stmt {
    /// A statement the gateway answers itself (see [`Stmt::deferred`]):
    /// no parameters, `columns` as `PREPARE_OK` reports them.
    pub(crate) fn deferred(sql: Bytes, columns: Vec<ColumnDef>) -> Self {
        Self {
            info: StmtInfo::write(),
            params: 0,
            columns,
            long_data: HashMap::new(),
            long_data_bytes: 0,
            long_data_over: false,
            deferred: Some(sql.clone()),
            logical: None,
            recheck: None,
            client: None,
            deferred_params: false,
            graph_params: false,
            fp: None,
            dup_table: None,
            com: None,
            engine: None,
            scoped: None,
            sql,
        }
    }

    /// A statement on an engine database: `params` parameters, `columns`
    /// as `PREPARE_OK` reports them; its plan goes in [`Stmt::engine`].
    pub(crate) fn engine(sql: Bytes, info: StmtInfo, params: u16, columns: Vec<ColumnDef>) -> Self {
        let mut s = Self::deferred(sql, columns);
        s.deferred = None;
        s.info = info;
        s.params = params;
        s
    }

    /// Buffers a piece of long data (`COM_STMT_SEND_LONG_DATA`).
    pub(crate) fn add_long_data(&mut self, param: u16, data: &[u8], limit: usize) {
        if self.long_data_over {
            return;
        }
        if self.long_data_bytes.saturating_add(data.len()) > limit {
            self.long_data_over = true;
            self.long_data.clear();
            self.long_data_bytes = 0;
            return;
        }
        self.long_data_bytes += data.len();
        self.long_data
            .entry(param)
            .or_default()
            .extend_from_slice(data);
    }

    /// Drops buffered long data (after an execute, `COM_STMT_RESET`).
    pub(crate) fn clear_long_data(&mut self) {
        self.long_data.clear();
        self.long_data_bytes = 0;
        self.long_data_over = false;
    }

    /// The parameters to send: the statement's own (query attributes
    /// dropped), with long data folded in. Fails with 39011 past the limit.
    pub(crate) fn bound_params(
        &mut self,
        decoded: &ExecuteParams,
        persona: Persona,
    ) -> Result<Vec<BoundParam>> {
        if self.long_data_over {
            self.clear_long_data();
            return Err(SprigError::new(
                SprigCode::LongDataLimit,
                "long data for a prepared statement exceeds gateway.long_data_max_bytes",
            ));
        }
        let n = usize::from(self.params);
        let mut out: Vec<BoundParam> = decoded.params.iter().take(n).cloned().collect();
        for (i, p) in out.iter_mut().enumerate() {
            let idx = u16::try_from(i).unwrap_or(u16::MAX);
            if matches!(p.value, ParamValue::LongData) {
                let data = self
                    .long_data
                    .remove(&idx)
                    .map(BytesMut::freeze)
                    .unwrap_or_default();
                p.value = ParamValue::Value(Value::Bytes(data));
                if !is_lenenc_type(p.type_code()) {
                    // Long data for a numeric parameter: send it as the
                    // bytes the server would have read.
                    p.param_type = u16::from(column_type::LONG_BLOB);
                }
            }
            // MySQL 8 clients bind JSON values as type 245 (mysql2 does for
            // arrays and objects); MariaDB refuses that parameter type with
            // 1210 ("Incorrect arguments to mysqld_stmt_execute"). The value
            // is the JSON text, so it goes as a string.
            if p.type_code() == column_type::JSON {
                p.param_type = u16::from(column_type::VAR_STRING);
            }
            p.name = Bytes::new();
            let _ = persona;
        }
        self.clear_long_data();
        Ok(out)
    }
}

/// Types whose binary value is a length-encoded string.
fn is_lenenc_type(t: u8) -> bool {
    matches!(
        t,
        column_type::VARCHAR
            | column_type::VAR_STRING
            | column_type::STRING
            | column_type::TINY_BLOB
            | column_type::MEDIUM_BLOB
            | column_type::LONG_BLOB
            | column_type::BLOB
            | column_type::DECIMAL
            | column_type::NEWDECIMAL
            | column_type::JSON
            | column_type::ENUM
            | column_type::SET
            | column_type::BIT
            | column_type::GEOMETRY
    )
}

/// The session's statements, by [`StmtRef`].
#[derive(Debug, Default)]
pub(crate) struct Stmts {
    next: u64,
    map: HashMap<StmtRef, Stmt, RefHash>,
}

/// Hashes a [`StmtRef`] (a counter the session hands out) with one
/// multiply: an execute looks its statement up several times, and the
/// standard hasher's rounds showed in its profile.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct RefHash;

impl std::hash::BuildHasher for RefHash {
    type Hasher = RefHasher;
    fn build_hasher(&self) -> RefHasher {
        RefHasher(0)
    }
}

/// The hasher of [`RefHash`].
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct RefHasher(u64);

impl std::hash::Hasher for RefHasher {
    fn finish(&self) -> u64 {
        // Spread a small counter over the high bits the table probes by.
        self.0.wrapping_mul(0x9E37_79B9_7F4A_7C15)
    }
    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(*b);
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 ^= n;
    }
}

impl Stmts {
    pub(crate) fn insert(&mut self, s: Stmt) -> StmtRef {
        self.next += 1;
        let r = StmtRef(self.next);
        self.map.insert(r, s);
        r
    }

    pub(crate) fn get_mut(&mut self, r: StmtRef) -> Result<&mut Stmt> {
        self.map.get_mut(&r).ok_or_else(|| unknown_stmt(r))
    }

    pub(crate) fn remove(&mut self, r: StmtRef) -> Option<Stmt> {
        self.map.remove(&r)
    }

    pub(crate) fn clear(&mut self) {
        self.map.clear();
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }
}

/// 1243: a statement the executor doesn't know (the front end maps ids,
/// so this means the two disagree).
fn unknown_stmt(r: StmtRef) -> SprigError {
    SprigError::standard(
        1243,
        *b"HY000",
        format!(
            "Unknown prepared statement handler ({}) given to the executor",
            r.0
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::classify::StmtInfo;

    fn param(t: u8, v: ParamValue) -> BoundParam {
        BoundParam {
            param_type: u16::from(t),
            name: Bytes::new(),
            value: v,
        }
    }

    #[test]
    fn long_data_folds_into_the_execute_and_respects_the_limit() {
        let mut s = Stmt::engine(
            Bytes::from_static(b"INSERT INTO t VALUES (?, ?)"),
            StmtInfo::write(),
            2,
            Vec::new(),
        );
        s.add_long_data(1, b"hello ", 100);
        s.add_long_data(1, b"world", 100);
        let decoded = ExecuteParams {
            new_params_bound: true,
            params: vec![
                param(column_type::LONGLONG, ParamValue::Value(Value::Int(5))),
                param(column_type::BLOB, ParamValue::LongData),
            ],
        };
        let out = s.bound_params(&decoded, Persona::MariaDb).unwrap();
        assert_eq!(
            out[1].value,
            ParamValue::Value(Value::Bytes(Bytes::from_static(b"hello world")))
        );
        assert_eq!(s.long_data_bytes, 0);

        s.add_long_data(0, &[0u8; 60], 100);
        s.add_long_data(0, &[0u8; 60], 100);
        let e = s.bound_params(&decoded, Persona::MariaDb).unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::LongDataLimit));
        // The next execute starts clean.
        assert!(s.bound_params(&decoded, Persona::MariaDb).is_ok());
    }
}
