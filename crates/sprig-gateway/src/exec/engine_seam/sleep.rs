//! `SELECT SLEEP(n)` on a tenant without MariaDB (SE1343).
//!
//! The expression engine has no `SLEEP`: a statement that is only
//! `SELECT SLEEP(<number>) [[AS] alias] [FROM DUAL]` is answered here. The
//! session waits `n` seconds without holding a worker; `KILL QUERY` (or the
//! session's statement time limit) ends the wait early, and the value is
//! then 1, else 0, as both servers answer. JDBC drivers' query timeouts
//! (Connector/J's `KILL QUERY` from a second connection) and health checks
//! use this form.
//!
//! `SLEEP` inside any other query (SE1371) is the expression engine's,
//! which waits through [`EngineSleeper`]: in steps of at most 10 ms, each
//! checking `KILL QUERY` and the statement's time limit, on the session's
//! thread with the runtime worker's queue handed to another thread
//! (`offload::block_in_place`), so no worker is held and the stall
//! watchdog doesn't take the wait for a stuck poll.

use std::time::Duration;

use sprig_common::Result;
use sprig_proto_mysql::StatusFlags;
use sprig_sql::lex::{LexOptions, TokenKind, lex};

use crate::exec::PassSession;
use crate::exec::tenant::Step;
use crate::pipeline::{EndOfRows, ExecCtx, ResultSink, RowFormat, RowValues, int_column};

/// The wait and the result column's name of a statement that is only
/// `SELECT SLEEP(<number>)` (an alias, `FROM DUAL` and a trailing `;`
/// allowed). `None` for anything else, a negative or a non-number
/// argument included (the servers differ there).
pub(super) fn sleep_query(text: &str) -> Option<(Duration, String)> {
    let b = text.as_bytes();
    let toks: Vec<_> = lex(b, &LexOptions::mariadb())
        .ok()?
        .into_iter()
        .filter(|t| !t.kind.is_trivia())
        .collect();
    let word = |i: usize, w: &str| {
        toks.get(i).is_some_and(|t| {
            t.kind == TokenKind::Word && t.bytes(b).eq_ignore_ascii_case(w.as_bytes())
        })
    };
    let punct = |i: usize, p: &[u8]| {
        toks.get(i)
            .is_some_and(|t| t.kind == TokenKind::Punct && t.bytes(b) == p)
    };
    if !(word(0, "SELECT") && word(1, "SLEEP") && punct(2, b"(") && punct(4, b")")) {
        return None;
    }
    let n = toks.get(3)?;
    if n.kind != TokenKind::Number {
        return None;
    }
    let secs: f64 = std::str::from_utf8(n.bytes(b)).ok()?.parse().ok()?;
    if !secs.is_finite() || secs < 0.0 {
        return None;
    }
    let item_end = toks[4].end as usize;
    let mut name = text.get(toks[1].start as usize..item_end)?.to_owned();
    let mut i = 5;
    // `[AS] alias`.
    if word(i, "AS") {
        i += 1;
    }
    if let Some(t) = toks.get(i)
        && !word(i, "FROM")
        && !punct(i, b";")
    {
        let raw = std::str::from_utf8(t.bytes(b)).ok()?;
        name = match t.kind {
            TokenKind::Word => raw.to_owned(),
            TokenKind::QuotedIdent if raw.len() >= 2 => raw[1..raw.len() - 1].replace("``", "`"),
            TokenKind::String if raw.len() >= 2 => raw[1..raw.len() - 1].to_owned(),
            _ => return None,
        };
        i += 1;
    } else if word(5, "AS") {
        return None;
    }
    if word(i, "FROM") && word(i + 1, "DUAL") {
        i += 2;
    }
    if punct(i, b";") {
        i += 1;
    }
    if i != toks.len() {
        return None;
    }
    Some((Duration::from_secs_f64(secs.min(1e9)), name))
}

/// The wait behind the expression engine's `SLEEP(n)` (SE1371).
pub(super) struct EngineSleeper {
    /// The session: its pending `KILL QUERY`.
    pub(super) handle: std::sync::Arc<crate::session::SessionHandle>,
    /// When the statement's time limit passes, if it has one.
    pub(super) deadline: Option<std::time::Instant>,
    /// The MariaDB port: a wait the time limit ended fails the statement
    /// with 1969 (MySQL's `SLEEP` gives 1 and the statement goes on).
    pub(super) maria: bool,
    /// The time limit ended a wait.
    pub(super) cut: std::sync::atomic::AtomicBool,
    /// A wait began after the limit had passed: MySQL's statement is
    /// already interrupted there (3024 at its next row).
    pub(super) late: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for EngineSleeper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineSleeper")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl sprig_exec::Sleeper for EngineSleeper {
    fn sleep(&self, d: Duration) -> bool {
        if self
            .deadline
            .is_some_and(|x| std::time::Instant::now() >= x)
        {
            self.late.store(true, std::sync::atomic::Ordering::Relaxed);
            self.cut.store(true, std::sync::atomic::Ordering::Relaxed);
            return true;
        }
        let wait = || {
            let end = std::time::Instant::now() + d;
            loop {
                if self.handle.flags().kill_query_requested() {
                    return true;
                }
                let now = std::time::Instant::now();
                if self.deadline.is_some_and(|x| now >= x) {
                    self.cut.store(true, std::sync::atomic::Ordering::Relaxed);
                    return true;
                }
                if now >= end {
                    return false;
                }
                let mut step = (end - now).min(Duration::from_millis(10));
                if let Some(x) = self.deadline {
                    step = step.min(x.saturating_duration_since(now));
                }
                std::thread::sleep(step);
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                crate::offload::block_in_place(wait)
            }
            _ => wait(),
        }
    }

    fn cut_error(&self) -> Option<sprig_exec::SqlError> {
        use std::sync::atomic::Ordering::Relaxed;
        if self.maria && self.cut.load(Relaxed) {
            let e = sprig_engine::txn::errors::statement_timeout_mariadb();
            return Some(sprig_exec::SqlError::new(1969, "70100", e.message));
        }
        // MySQL: the `SLEEP` the limit cut gives 1; the statement fails at
        // its next row (here: the next `SLEEP`), as MySQL's 3024.
        if !self.maria && self.late.load(Relaxed) {
            let e = sprig_engine::txn::errors::statement_timeout_mysql();
            return Some(sprig_exec::SqlError::new(
                e.protocol().mysql_errno,
                "HY000",
                e.message,
            ));
        }
        None
    }
}

impl PassSession {
    /// Waits as `SELECT SLEEP(n)` does and answers its one row: 0 after
    /// the whole wait, 1 when `KILL QUERY` or the statement time limit
    /// ended it.
    pub(super) async fn engine_sleep(
        &mut self,
        cx: &mut ExecCtx<'_>,
        wait: Duration,
        name: &str,
        more: bool,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        let sv = self.engine_vars(cx);
        let handle = std::sync::Arc::clone(cx.session.handle());
        let limit = sv.time_limit.unwrap_or(Duration::MAX);
        let (interrupted, timed_out) = tokio::select! {
            () = tokio::time::sleep(wait) => (false, false),
            () = handle.flags().query_killed() => (true, false),
            () = tokio::time::sleep(limit) => (true, true),
        };
        // MariaDB fails the statement once its `max_statement_time`
        // passes (1969); MySQL's `SLEEP` gives 1 (SE1562).
        if timed_out && !sv.mysql {
            let e = sprig_engine::txn::errors::statement_timeout_mariadb();
            return self.fail(out, &e).await;
        }
        let columns = [int_column(name, false)];
        out.begin_rows(&columns, RowFormat::Text).await?;
        let v: &[u8] = if interrupted { b"1" } else { b"0" };
        out.row(RowValues::Text(&[Some(v)])).await?;
        let mut status: StatusFlags = self.engine_status(&sv);
        if more {
            status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        out.end_rows(EndOfRows {
            status,
            warnings: 0,
        })
        .await?;
        Ok(Step {
            errored: false,
            status: Some(status),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::sleep_query;
    use std::time::Duration;

    #[test]
    fn only_a_lone_sleep_of_a_number_is_taken() {
        assert_eq!(
            sleep_query("select sleep(10)"),
            Some((Duration::from_secs(10), "sleep(10)".to_owned()))
        );
        assert_eq!(
            sleep_query("SELECT SLEEP(0.5) AS z FROM DUAL;"),
            Some((Duration::from_millis(500), "z".to_owned()))
        );
        assert_eq!(
            sleep_query("select sleep(1) `w x`"),
            Some((Duration::from_secs(1), "w x".to_owned()))
        );
        assert!(sleep_query("select sleep(1), 2").is_none());
        assert!(sleep_query("select sleep(a) from t").is_none());
        assert!(sleep_query("select sleep(-1)").is_none());
        assert!(sleep_query("select sleep(null)").is_none());
        assert!(sleep_query("select sleep(1) from t").is_none());
    }
}
