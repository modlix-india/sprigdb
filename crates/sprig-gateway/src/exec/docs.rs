//! The `sprig_docs` step of a tenant statement: statements naming the
//! virtual docs database are answered from the local docs pack
//! (`crate::docs::sql` has the rules, `crate::docs::memsql` runs them),
//! never on the tenant's data.

use std::time::Instant;

use bytes::Bytes;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::StatusFlags;
use sprig_proto_mysql::packets::OkPacket;

use super::PassSession;
use super::tenant::Step;
use crate::docs::sql::{self, Kind, Refusal};
use crate::pipeline::{ExecCtx, ResultSink, RowFormat};

impl PassSession {
    /// Answers a statement that names `sprig_docs`; `None` for any other.
    pub(super) async fn tenant_docs(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        if !sql::mentions(text) {
            return Ok(None);
        }
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        // Sandbox sessions and the gateway's own statements go on as usual.
        if ts.types.internal || ts.principal.must_change_password {
            return Ok(None);
        }
        let (user, host) = (ts.principal.user.clone(), ts.principal.host.clone());
        let (lex, _) = self.lex_opts();
        let analysis = match sql::analyze(text, &lex) {
            None => return Ok(None),
            Some(Ok(a)) => a,
            Some(Err(Refusal::Write)) => {
                metrics::counter!("sprig_docs_search_total", "result" => "refused").increment(1);
                return self
                    .fail(out, &sql::write_denied(&user, &host))
                    .await
                    .map(Some);
            }
            Some(Err(Refusal::Error(e))) => {
                metrics::counter!("sprig_docs_search_total", "result" => "invalid").increment(1);
                return self.fail(out, &e).await.map(Some);
            }
        };
        if format == RowFormat::Binary {
            let e = SprigError::new(
                SprigCode::NameRewriteUnsupported,
                "sprig_docs in a prepared statement: run it as a plain statement",
            );
            return self.fail(out, &e).await.map(Some);
        }
        let started = Instant::now();
        let handle = std::sync::Arc::clone(cx.session.handle());
        let r = self.docs_rows(&analysis, text, handle).await;
        let mut status = self.status();
        if more {
            status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        let result = match &r {
            Ok(_) => "ok",
            Err(e) if e.code() == Some(SprigCode::DocsUnavailable) => "unavailable",
            Err(_) => "error",
        };
        metrics::counter!("sprig_docs_search_total", "result" => result).increment(1);
        if analysis.kind == Kind::Read {
            metrics::histogram!("sprig_docs_search_seconds", "mode" => "sql")
                .record(started.elapsed().as_secs_f64());
        }
        match r {
            Err(e) => self.fail(out, &e).await.map(Some),
            Ok(None) => {
                out.ok(OkPacket::new(status)).await?;
                Ok(Some(Step {
                    errored: false,
                    status: Some(status),
                }))
            }
            Ok(Some(rows)) => {
                super::types::send_rows(out, &rows, format, status).await?;
                Ok(Some(Step {
                    errored: false,
                    status: Some(status),
                }))
            }
        }
    }

    /// Runs the statement over the local docs pack: its rows, or `None`
    /// for an OK; 39989 without a pack.
    async fn docs_rows(
        &self,
        analysis: &sql::Analysis,
        text: &[u8],
        handle: std::sync::Arc<crate::session::SessionHandle>,
    ) -> Result<Option<sprig_types::Rows>> {
        let svc = crate::docs::service()
            .ok_or_else(|| crate::docs::unavailable("this gateway has no tenant logins"))?;
        let mut embeds = Vec::new();
        for t in sql::embed_texts(analysis) {
            let v = svc.embed_query(t).await.ok_or_else(|| {
                crate::docs::unavailable(
                    "sprig_docs.embed needs the embedding model (docs.embed_queries, docs.model_dir)",
                )
            })?;
            embeds.push(v);
        }
        // The local pack, in memory: the engine's planner runs the
        // statement over it (crate::docs::memsql).
        if let Some(ix) = svc.local() {
            return match analysis.kind {
                Kind::Describe if crate::docs::memsql::describes_columns(text) => {
                    Ok(Some(crate::docs::memsql::describe()))
                }
                Kind::Describe => Err(crate::docs::unavailable(
                    "on this node sprig_docs answers DESCRIBE and SHOW COLUMNS; \
                     SHOW INDEX and SHOW CREATE TABLE aren't served",
                )),
                Kind::Read => {
                    crate::docs::memsql::check_refs(analysis)?;
                    let sql = crate::docs::memsql::render(text, analysis, &embeds);
                    let mysql = self.persona == sprig_proto_mysql::Persona::MySql84;
                    // Off the runtime's worker: a statement may read up to
                    // a million rows.
                    // At most 30 s, and a KILL QUERY stops it at its next row.
                    let guard = crate::docs::memsql::Guard::new(crate::docs::memsql::TIME_LIMIT);
                    let watch = {
                        let g = std::sync::Arc::clone(&guard);
                        tokio::spawn(async move {
                            handle.flags().query_killed().await;
                            g.stop.store(true, std::sync::atomic::Ordering::Relaxed);
                        })
                    };
                    let run = || crate::docs::memsql::query(&ix, &sql, mysql, &guard);
                    let r = if tokio::runtime::Handle::try_current().is_ok_and(|h| {
                        h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
                    }) {
                        crate::offload::block_in_place(run)
                    } else {
                        run()
                    };
                    watch.abort();
                    r.map(Some)
                }
            };
        }
        Err(svc.unloaded(None))
    }
}
