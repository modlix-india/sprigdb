//! The gateway's side of hiding automatic indexes from metadata, next to
//! the hiding in `sprig-sql`:
//!
//! - [`session_flag`]: `SET @sprig_show_auto_indexes = 1|0` is kept in the
//!   session ([`TenantSession::show_auto_indexes`]) and answered with OK.
//!   Plans then use
//!   [`TenantSession::visibility`], so `SHOW INDEX`, `SHOW CREATE TABLE`
//!   and `information_schema.STATISTICS` show automatic indexes, and the
//!   session may `DROP INDEX sprig_auto_...`.

use sprig_common::Result;
use sprig_sql::lex::LexOptions;

use super::session::TenantSession;

/// `SET @sprig_show_auto_indexes = <v>`: applies it to `ts`. `None` when
/// the statement is anything else.
///
/// # Errors
/// 39051 for the variable set together with others or to a value that
/// isn't `1`, `0`, `ON`, `OFF`, `TRUE` or `FALSE`.
pub fn session_flag(ts: &mut TenantSession, text: &[u8], lex: &LexOptions) -> Option<Result<()>> {
    let r = sprig_sql::names::session_flag(text, lex)?;
    Some(match r {
        Ok(v) => {
            ts.show_auto_indexes = v;
            Ok(())
        }
        Err(e) => Err(e.into()),
    })
}
