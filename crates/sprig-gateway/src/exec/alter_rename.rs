//! `ALTER TABLE t <changes>, RENAME [TO | AS] u` on an engine database
//! (SE1261): the changes, then the rename, as two statements of the
//! session.
//!
//! The engine changes a table's definition and renames it in separate
//! catalog steps (a rename moves only the name: rows are keyed by the
//! table's object number), so the statement runs as
//! `ALTER TABLE t <changes>` and then `RENAME TABLE t TO u`, each through
//! the session's own path (its privileges, its name layer), and the client
//! gets one answer. What the rename would refuse is checked first, so a
//! refusal leaves the table unchanged: the new name taken (1050) or its
//! database missing (1049). A failure of the rename after the changes
//! (another session took the name in between) is the client's error, with
//! the changes kept, as two statements would leave them.

use async_trait::async_trait;
use bytes::Bytes;
use sprig_catalog::Namespace;
use sprig_catalog::ddl::{database_key, object_key};
use sprig_catalog::store::ObjectKind;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::{ColumnDef, StatusFlags};
use sprig_sql::names::{AlterOp, DdlKind, DdlTarget};

use super::PassSession;
use super::tenant::Step;
use crate::pipeline::{EndOfRows, ExecCtx, ResultSink, RowFormat, RowValues, Wire};

impl PassSession {
    /// Runs `ALTER TABLE ..., RENAME TO ...` of an engine table as its
    /// changes and then its rename (see the module docs); `None` for any
    /// other statement.
    pub(super) async fn engine_alter_rename(
        &mut self,
        cx: &mut ExecCtx<'_>,
        target: &DdlTarget,
        text: &[u8],
        status: StatusFlags,
        out: &mut dyn ResultSink,
    ) -> Option<Result<Step>> {
        let DdlTarget::AlterObject {
            kind: DdlKind::Table,
            name,
            if_exists: false,
            op: AlterOp::Change {
                rename_to: Some(to),
            },
        } = target
        else {
            return None;
        };
        let db = name.db.as_deref()?;
        if !self.engine_database_named(db) {
            return None;
        }
        let changes = strip_rename(text)?;
        let to_db = to.db.as_deref().unwrap_or(db).to_owned();
        if let Err(e) = self.rename_free(&to_db, &to.name) {
            return Some(self.fail(out, &e).await);
        }
        let rename = format!(
            "RENAME TABLE {} TO {}",
            qualified(db, &name.name),
            qualified(&to_db, &to.name)
        );
        for sql in [changes, rename.into_bytes()] {
            let mut sink = Quiet::new(out.wire());
            let r = Box::pin(self.tenant_text(
                cx,
                &Bytes::from(sql),
                &QueryAttrs::default(),
                false,
                RowFormat::Text,
                &mut sink,
            ))
            .await;
            let failed = match r {
                Err(e) => Some(e),
                Ok(_) => sink.error,
            };
            if let Some(e) = failed {
                return Some(self.fail(out, &e).await);
            }
        }
        Some(
            async {
                out.ok(OkPacket::new(status)).await?;
                Ok(Step {
                    errored: false,
                    status: Some(status),
                })
            }
            .await,
        )
    }

    /// The rename's refusals, before anything changed: its database must
    /// exist and the name must be free.
    fn rename_free(&self, db: &str, table: &str) -> Result<()> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(());
        };
        let Some(cat) = Self::session_catalog(ts) else {
            return Ok(());
        };
        let lctn = ts.lower_case_table_names();
        let Some(d) = cat.database(&database_key(db, lctn)) else {
            return Err(SprigError::standard(
                1049,
                *b"42000",
                format!("Unknown database '{db}'"),
            ));
        };
        if cat
            .object(
                d.db_id,
                Namespace::Relation,
                &object_key(ObjectKind::Table, table, lctn),
            )
            .is_some()
        {
            return Err(SprigError::standard(
                1050,
                *b"42S01",
                format!("Table '{table}' already exists"),
            ));
        }
        Ok(())
    }
}

/// `db`.`name`, quoted.
fn qualified(db: &str, name: &str) -> String {
    let q = |s: &str| format!("`{}`", s.replace('`', "``"));
    format!("{}.{}", q(db), q(name))
}

/// A token of the statement: its byte range, and its upper-cased text when
/// it is a bare word.
struct Tok {
    start: usize,
    end: usize,
    word: Option<String>,
}

/// The top-level tokens of `text` (outside parentheses): words, quoted
/// names and strings, `,` and `.`; comments are skipped.
fn tokens(text: &[u8]) -> Vec<Tok> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut i = 0;
    while i < text.len() {
        let c = text[i];
        match c {
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            b'-' if text.get(i + 1) == Some(&b'-') => {
                while i < text.len() && text[i] != b'\n' {
                    i += 1;
                }
            }
            b'#' => {
                while i < text.len() && text[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if text.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < text.len() && !(text[i] == b'*' && text[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(text.len());
            }
            b'\'' | b'"' | b'`' => {
                let start = i;
                i += 1;
                while i < text.len() {
                    if text[i] == b'\\' && c != b'`' {
                        i += 2;
                        continue;
                    }
                    if text[i] == c {
                        if text.get(i + 1) == Some(&c) {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                if depth == 0 {
                    out.push(Tok {
                        start,
                        end: i.min(text.len()),
                        word: None,
                    });
                }
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ if c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80 => {
                let start = i;
                while i < text.len()
                    && (text[i].is_ascii_alphanumeric()
                        || text[i] == b'_'
                        || text[i] == b'$'
                        || text[i] >= 0x80)
                {
                    i += 1;
                }
                if depth == 0 {
                    out.push(Tok {
                        start,
                        end: i,
                        word: Some(String::from_utf8_lossy(&text[start..i]).to_ascii_uppercase()),
                    });
                }
            }
            _ => {
                if depth == 0 {
                    out.push(Tok {
                        start: i,
                        end: i + 1,
                        word: None,
                    });
                }
                i += 1;
            }
        }
    }
    out
}

/// `text` without its `RENAME [TO | AS] name` clause (a table's rename,
/// not `RENAME COLUMN | INDEX | KEY`) and the comma that joins it to the
/// other changes; `None` when there is no such clause or nothing else.
fn strip_rename(text: &[u8]) -> Option<Vec<u8>> {
    let t = tokens(text);
    let is = |i: usize, w: &str| t.get(i).and_then(|x| x.word.as_deref()) == Some(w);
    let punct = |i: usize, p: u8| {
        t.get(i)
            .is_some_and(|x| x.word.is_none() && x.end == x.start + 1 && text[x.start] == p)
    };
    let at = (0..t.len()).find(|&i| {
        is(i, "RENAME") && !(is(i + 1, "COLUMN") || is(i + 1, "INDEX") || is(i + 1, "KEY"))
    })?;
    let mut j = at + 1;
    if is(j, "TO") || is(j, "AS") {
        j += 1;
    }
    // The name: one part, or two joined by a dot.
    t.get(j)?;
    j += 1;
    if punct(j, b'.') {
        t.get(j + 1)?;
        j += 2;
    }
    let (from, to) = if at > 0 && punct(at - 1, b',') {
        (t[at - 1].start, t[j - 1].end)
    } else if punct(j, b',') {
        (t[at].start, t[j].end)
    } else {
        // The rename is the only change.
        return None;
    };
    let mut out = text[..from].to_vec();
    out.push(b' ');
    out.extend_from_slice(&text[to..]);
    Some(out)
}

/// One sub-statement's answer: kept only for its error.
struct Quiet {
    wire: Wire,
    error: Option<SprigError>,
    done: bool,
}

impl Quiet {
    fn new(wire: Wire) -> Self {
        Self {
            wire,
            error: None,
            done: false,
        }
    }
}

#[async_trait]
impl ResultSink for Quiet {
    fn wire(&self) -> Wire {
        self.wire
    }

    async fn begin_rows(&mut self, _columns: &[ColumnDef], _format: RowFormat) -> Result<()> {
        Ok(())
    }

    async fn row(&mut self, _values: RowValues<'_>) -> Result<()> {
        Ok(())
    }

    async fn raw_row(&mut self, _payload: Bytes) -> Result<()> {
        Ok(())
    }

    async fn end_rows(&mut self, _end: EndOfRows) -> Result<()> {
        self.done = true;
        Ok(())
    }

    async fn ok(&mut self, _ok: OkPacket) -> Result<()> {
        self.done = true;
        Ok(())
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        self.error = Some(SprigError {
            kind: err.kind,
            message: err.message.clone(),
            retryable: err.retryable,
            source: None,
        });
        self.done = true;
        Ok(())
    }

    async fn column_list(&mut self, _columns: &[ColumnDef], _end: EndOfRows) -> Result<()> {
        Ok(())
    }

    async fn local_infile_request(&mut self, _file_name: &[u8]) -> Result<()> {
        Err(SprigError::internal("LOAD DATA LOCAL inside ALTER TABLE"))
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        Err(SprigError::internal("LOAD DATA LOCAL inside ALTER TABLE"))
    }

    async fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    fn finished(&self) -> bool {
        self.done
    }
}

#[cfg(test)]
mod tests {
    use super::strip_rename;

    fn s(t: &str) -> Option<String> {
        strip_rename(t.as_bytes()).map(|v| String::from_utf8(v).unwrap())
    }

    #[test]
    fn the_rename_clause_and_its_comma_go() {
        assert_eq!(
            s("ALTER TABLE t ADD COLUMN z INT, RENAME TO t2").as_deref(),
            Some("ALTER TABLE t ADD COLUMN z INT ")
        );
        assert_eq!(
            s("alter table t rename as `d`.`t 2`, add z int default 'a, rename to x'").as_deref(),
            Some("alter table t   add z int default 'a, rename to x'")
        );
        assert_eq!(
            s("ALTER TABLE t ADD z INT, RENAME t2, DROP COLUMN y").as_deref(),
            Some("ALTER TABLE t ADD z INT , DROP COLUMN y")
        );
        // Other renames, or the rename alone: not split.
        assert_eq!(s("ALTER TABLE t RENAME COLUMN a TO b, ADD z INT"), None);
        assert_eq!(s("ALTER TABLE t RENAME TO t2"), None);
        assert_eq!(s("ALTER TABLE t ADD CHECK (x <> 'RENAME TO y')"), None);
    }
}
