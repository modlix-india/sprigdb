//! raft-rs logs through slog; this forwards its records to tracing.

use std::fmt::Write as _;

use slog::{Drain, KV, Level, OwnedKVList, Record};

/// A slog drain writing to tracing under the `raft` target: errors and
/// critical records as warnings, everything else at debug or trace. The
/// record's key-values and the logger's own (`node`, `group`, raft-rs's
/// `raft_id`) follow the message, so a line says which group it is about
/// and, for a message raft-rs received, its type and terms.
struct ToTracing;

/// Writes key-values as ` key=value`.
struct Kv(String);

impl slog::Serializer for Kv {
    fn emit_arguments(&mut self, key: slog::Key, val: &std::fmt::Arguments<'_>) -> slog::Result {
        let _ = write!(self.0, " {key}={val}");
        Ok(())
    }
}

fn line(record: &Record<'_>, values: &OwnedKVList) -> String {
    let mut kv = Kv(record.msg().to_string());
    let _ = record.kv().serialize(record, &mut kv);
    let _ = values.serialize(record, &mut kv);
    kv.0
}

impl Drain for ToTracing {
    type Ok = ();
    type Err = slog::Never;

    fn log(&self, record: &Record<'_>, values: &OwnedKVList) -> Result<(), slog::Never> {
        match record.level() {
            Level::Critical | Level::Error => {
                tracing::warn!(target: "raft", "{}", line(record, values));
            }
            Level::Warning | Level::Info => {
                if tracing::enabled!(target: "raft", tracing::Level::DEBUG) {
                    tracing::debug!(target: "raft", "{}", line(record, values));
                }
            }
            Level::Debug | Level::Trace => {
                if tracing::enabled!(target: "raft", tracing::Level::TRACE) {
                    tracing::trace!(target: "raft", "{}", line(record, values));
                }
            }
        }
        Ok(())
    }
}

/// The logger handed to every raft-rs group of a node.
pub(crate) fn logger(node: u64) -> slog::Logger {
    slog::Logger::root(ToTracing, slog::o!("node" => node))
}

/// `node`'s logger for one group: its lines name the group.
pub(crate) fn for_group(node: &slog::Logger, group: u64) -> slog::Logger {
    node.new(slog::o!("group" => group))
}
