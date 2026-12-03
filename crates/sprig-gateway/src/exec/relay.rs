//! Answers the gateway makes itself in MariaDB's packet shape (the storage
//! engine's `SHOW` results with physical names), sent to the client:
//!
//! - **Column definitions** pass unchanged when the client and the answer
//!   encode them alike (MariaDB extended metadata on both or neither);
//!   otherwise they are decoded and re-encoded for the client's
//!   capabilities (extended metadata stripped on 3306, JSON as MySQL's
//!   type 245).
//! - **Rows** pass as their bytes, or through the statement's name mapping
//!   when it needs them.
//!
//! Also here: the client connection's status rows (TLS, compression), and
//! physical names in errors mapped back to logical ones.

use bytes::Bytes;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::codec::Framing;
use sprig_proto_mysql::resultset::{decode_text_row, encode_text_row};
use sprig_proto_mysql::state::ProtoState;
use sprig_proto_mysql::{Caps, ColumnDef, ErrPacket, Persona, StatusFlags};

use sprig_sql::names::{OutputCtx, ResultMapper, map_message};

use crate::pipeline::{EndOfRows, ResultSink, RowFormat};
use crate::tenant::aliases::AccountAliases;

/// How to send one answer.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Relay {
    /// Another result of the client's text follows this answer.
    pub more: bool,
    /// Text or binary rows.
    pub format: RowFormat,
    /// The answer's column definitions are encoded with these capabilities
    /// (only `MARIADB_CLIENT_EXTENDED_METADATA` matters).
    pub backend_caps: Caps,
}

/// The status variables that describe the client's connection (TLS,
/// compression), with the client's values.
pub(crate) fn conn_rows(proto: &ProtoState) -> Vec<(&'static str, String)> {
    let (cipher, version) = proto
        .tls
        .as_ref()
        .map_or((String::new(), String::new()), |t| {
            (t.cipher.to_owned(), format!("TLSv{}", t.version))
        });
    let (on, algorithm, level) = match proto.framing {
        Framing::Plain => ("OFF", String::new(), "0".to_owned()),
        Framing::Zlib { level } => ("ON", "zlib".to_owned(), level.to_string()),
        Framing::Zstd { level } => ("ON", "zstd".to_owned(), level.to_string()),
    };
    vec![
        ("Ssl_cipher", cipher),
        ("Ssl_version", version),
        ("Compression", on.to_owned()),
        ("Compression_algorithm", algorithm),
        ("Compression_level", level),
    ]
}

/// The name layer's output mapping for one answer: column definitions
/// through the statement's [`ResultMapper`], rows through it when it needs
/// them (else sent as bytes).
pub(crate) struct NamesOut<'a> {
    /// The statement's mapper.
    pub mapper: &'a mut ResultMapper,
    /// The tenant's names and accounts.
    pub ctx: OutputCtx<'a>,
    /// Accounts to show as the session's user.
    pub aliases: Option<&'a AccountAliases>,
}

impl NamesOut<'_> {
    /// A text row with accounts replaced in its values.
    fn alias_text(&self, row: Bytes, columns: usize) -> Bytes {
        let Some(a) = self.aliases else { return row };
        let Ok(vals) = decode_text_row(&row, columns) else {
            return row;
        };
        let mapped: Vec<Option<Vec<u8>>> =
            vals.iter().map(|v| v.and_then(|b| a.apply(b))).collect();
        if mapped.iter().all(Option::is_none) {
            return row;
        }
        let out: Vec<Option<&[u8]>> = vals
            .iter()
            .zip(&mapped)
            .map(|(v, m)| m.as_deref().or(*v))
            .collect();
        encode_text_row(out)
    }

    fn defs(&mut self, defs: &[Bytes], caps: Caps) -> Result<Vec<ColumnDef>> {
        let mut cols = decode_defs(defs, caps)?;
        self.mapper.column_defs(&mut cols, &self.ctx);
        let foreign = self.mapper.foreign_names();
        if foreign > 0 {
            metrics::counter!("sprig_names_foreign_names_total").increment(foreign);
        }
        Ok(cols)
    }
}

/// `e` with physical names in its message mapped to logical ones.
pub(crate) fn map_error(mut e: SprigError, ctx: &OutputCtx<'_>) -> SprigError {
    if let std::borrow::Cow::Owned(m) = map_message(&e.message, ctx) {
        e.message = m;
    }
    // A validation's CHECK failure is 39863.
    sprig_logic::triggers::map_check_error(e)
}

/// 39012: the backend sent something the protocol doesn't allow here.
pub(crate) fn protocol_error(what: &str) -> SprigError {
    SprigError::new(
        SprigCode::BackendProtocol,
        format!("unexpected backend packet: {what}"),
    )
}

/// A backend ERR as the client sees it: code, SQLSTATE and message kept.
pub(crate) fn backend_error(e: &ErrPacket) -> SprigError {
    SprigError::backend(e.code, e.sqlstate, e.message.clone())
}

impl Relay {
    fn status(&self, s: StatusFlags) -> StatusFlags {
        let mut s = s;
        if self.more {
            s |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        s
    }

    /// Column definitions can pass unchanged.
    fn raw_defs(&self, client: Caps) -> bool {
        let ext = Caps::MARIADB_CLIENT_EXTENDED_METADATA;
        client.contains(ext) == self.backend_caps.contains(ext)
    }
}

fn decode_defs(defs: &[Bytes], caps: Caps) -> Result<Vec<ColumnDef>> {
    let mut out = Vec::with_capacity(defs.len());
    for d in defs {
        out.push(ColumnDef::decode(d, caps)?);
    }
    Ok(out)
}

/// Column definitions as a MySQL 8.4 client gets them: JSON as type 245
/// ([`sprig_sql::compat::meta`]).
fn mysql_defs(cols: &mut [ColumnDef]) {
    for c in cols {
        sprig_sql::compat::meta::mysql_column(c);
    }
}

async fn begin(
    out: &mut dyn ResultSink,
    defs: &[Bytes],
    r: &Relay,
    client: Caps,
    names: Option<&mut NamesOut<'_>>,
    cols: &mut Vec<ColumnDef>,
) -> Result<()> {
    let mysql = out.wire().persona == Persona::MySql84;
    if let Some(n) = names {
        *cols = n.defs(defs, r.backend_caps)?;
        if mysql {
            mysql_defs(cols);
        }
        return out.begin_rows(cols, r.format).await;
    }
    if r.raw_defs(client) {
        out.begin_rows_raw(defs, r.format).await
    } else {
        metrics::counter!("sprig_mysql_rewritten_packets_total", "kind" => "column_def")
            .increment(defs.len() as u64);
        let mut cols = decode_defs(defs, r.backend_caps)?;
        if mysql {
            mysql_defs(&mut cols);
        }
        out.begin_rows(&cols, r.format).await
    }
}

/// A text result the gateway made itself in MariaDB's shape (the storage
/// engine answering a `SHOW` for its tables with physical names):
/// definitions and rows through the statement's name mapping, then the end
/// of rows with `status` and `warnings`. The status sent is returned.
///
/// # Errors
/// The client connection's, or a row the mapping can't read.
pub(crate) async fn relay_local(
    out: &mut dyn ResultSink,
    r: &Relay,
    defs: &[Bytes],
    rows: Vec<Bytes>,
    status: StatusFlags,
    warnings: u16,
    mut names: Option<&mut NamesOut<'_>>,
) -> Result<StatusFlags> {
    let client_caps = out.wire().caps;
    let mut cols: Vec<ColumnDef> = Vec::new();
    begin(out, defs, r, client_caps, names.as_deref_mut(), &mut cols).await?;
    for p in rows {
        if let Some(n) = names.as_deref_mut().filter(|n| n.mapper.needs_rows()) {
            let mut mapped = Vec::new();
            n.mapper
                .row_packet(&p, cols.len(), &n.ctx, &mut mapped)
                .map_err(|e| protocol_error(&format!("text row: {e}")))?;
            for row in mapped {
                out.raw_row(n.alias_text(row, cols.len())).await?;
            }
        } else {
            out.raw_row(p).await?;
        }
    }
    if let Some(n) = names.filter(|n| n.mapper.needs_rows()) {
        let mut mapped = Vec::new();
        n.mapper.finish_packets(&n.ctx, &mut mapped);
        for row in mapped {
            out.raw_row(n.alias_text(row, cols.len())).await?;
        }
    }
    let status = r.status(status);
    out.end_rows(EndOfRows { status, warnings }).await?;
    Ok(status)
}
