//! `sprigctl node keys list|rotate|rewrap|sweep`: the data keys that seal
//! one node's engine files (encryption at rest). These go to the gateway
//! at `--endpoint` (the node whose keys they are), which serves the
//! node-local routes under `/admin/v1/engine/keys`.
//!
//! - `list`: every data key (its id, `node` or the tenant it seals, and
//!   whether it is the newest of its purpose), the KEK's id, and the last
//!   sweep's counts;
//! - `rotate [--tenant <name>]`: a new data key for the tenant, or for the
//!   node's shared files; new files are sealed with it, older files keep
//!   their key until they are rewritten;
//! - `rewrap --kek-file <path>`: wraps every data key again with the KEK
//!   in `<path>` (a file on the node, 64 hex characters); no data is
//!   rewritten. Set `SPRIGDB_KEK_FILE=<path>` before the node's next
//!   start: it refuses the old KEK;
//! - `sweep [--forget-unused]`: counts the files and bytes each key seals,
//!   and lists the older keys no file names; with `--forget-unused`
//!   destroys them.

use std::fmt::Write as _;

use clap::{Arg, ArgAction, ArgMatches, Command};
use serde_json::{Value, json};

use crate::client::AdminClient;
use crate::render::table;
use crate::{Failed, Output, print};

const ROUTE: &str = "/admin/v1/engine/keys";

/// `sprigctl node keys`.
pub(crate) fn command() -> Command {
    Command::new("keys")
        .about("The data keys sealing this node's engine files (on the gateway at --endpoint)")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(Command::new("list").about("List the node's data keys and its KEK's id"))
        .subcommand(
            Command::new("rotate")
                .about("Add a new data key that seals new files (a tenant's, or the node's)")
                .arg(
                    Arg::new("tenant")
                        .long("tenant")
                        .help("The tenant whose key rotates (default: the node's shared files)"),
                ),
        )
        .subcommand(
            Command::new("rewrap")
                .about("Wrap every data key with a new KEK (no data is rewritten)")
                .arg(
                    Arg::new("kek-file")
                        .long("kek-file")
                        .required(true)
                        .help("The new KEK's file on the node (64 hex characters)"),
                ),
        )
        .subcommand(
            Command::new("sweep")
                .about("Count the files each data key seals; list the older keys no file names")
                .arg(
                    Arg::new("forget-unused")
                        .long("forget-unused")
                        .action(ArgAction::SetTrue)
                        .help("Destroy the older keys no file names"),
                ),
        )
}

fn s(v: &Value, k: &str) -> String {
    match &v[k] {
        Value::String(x) => x.clone(),
        Value::Null => "-".into(),
        x => x.to_string(),
    }
}

fn keys_text(v: &Value) -> String {
    let rows: Vec<[String; 4]> = v["keys"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|k| {
            [
                s(k, "id"),
                s(k, "purpose"),
                s(k, "tenant"),
                if k["newest"].as_bool().unwrap_or(false) {
                    "yes".into()
                } else {
                    "no".into()
                },
            ]
        })
        .collect();
    let mut t = format!("KEK {}\n", s(v, "kek"));
    t.push_str(&table(["KEY", "PURPOSE", "TENANT", "NEWEST"], &rows));
    match &v["last_sweep"] {
        Value::Null => {
            t.push_str("no sweep since the node started (run `sprigctl node keys sweep`)\n");
        }
        r => t.push_str(&sweep_text(r)),
    }
    t
}

fn sweep_text(v: &Value) -> String {
    let rows: Vec<[String; 3]> = v["keys"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|k| [s(k, "id"), s(k, "files"), s(k, "bytes")])
        .collect();
    let mut t = table(["KEY", "FILES", "BYTES"], &rows);
    let _ = writeln!(
        t,
        "plaintext files: {} ({} bytes)",
        s(&v["plain"], "files"),
        s(&v["plain"], "bytes")
    );
    for d in v["damaged"].as_array().map_or(&[][..], Vec::as_slice) {
        let _ = writeln!(t, "damaged header: {}", d.as_str().unwrap_or_default());
    }
    let unused: Vec<&str> = v["unused"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .filter_map(Value::as_str)
        .collect();
    if unused.is_empty() {
        t.push_str("no older key is unused\n");
    } else if v["forgot"].as_bool().unwrap_or(false) {
        let _ = writeln!(
            t,
            "forgot {} unused older key(s): {}",
            unused.len(),
            unused.join(", ")
        );
    } else {
        let _ = writeln!(
            t,
            "{} older key(s) no file names: {} (--forget-unused destroys them)",
            unused.len(),
            unused.join(", ")
        );
    }
    t
}

/// Runs `sprigctl node keys <cmd>`.
pub(crate) async fn run(c: &AdminClient, group: &ArgMatches, out: Output) -> Result<(), Failed> {
    let Some((cmd, sub)) = group.subcommand() else {
        return Err(Failed("expected a subcommand".into()));
    };
    match cmd {
        "list" => {
            let v: Value = c.post(&format!("{ROUTE}:list"), &json!({})).await?;
            print(out, &v, keys_text);
        }
        "rotate" => {
            let body = match sub.get_one::<String>("tenant") {
                Some(name) => json!({"tenant": crate::backup::tenant_id(c, name).await?}),
                None => json!({}),
            };
            let v: Value = c.post(&format!("{ROUTE}:rotate"), &body).await?;
            print(out, &v, |v| {
                format!(
                    "new {} key {}{}: it seals new files from now on\n",
                    s(v, "purpose"),
                    s(v, "id"),
                    v["tenant"]
                        .as_u64()
                        .map(|t| format!(" (tenant {t})"))
                        .unwrap_or_default()
                )
            });
        }
        "rewrap" => {
            let file = sub
                .get_one::<String>("kek-file")
                .cloned()
                .unwrap_or_default();
            let v: Value = c
                .post(&format!("{ROUTE}:rewrap"), &json!({"kek_file": file}))
                .await?;
            print(out, &v, |v| {
                format!(
                    "{} key(s) wrapped with KEK {} (was {})\n{}\n",
                    s(v, "keys"),
                    s(v, "kek"),
                    s(v, "previous_kek"),
                    s(v, "next")
                )
            });
        }
        "sweep" => {
            let forget = sub.get_flag("forget-unused");
            let v: Value = c
                .post(&format!("{ROUTE}:sweep"), &json!({"forget_unused": forget}))
                .await?;
            print(out, &v, sweep_text);
        }
        other => return Err(Failed(format!("unknown subcommand {other}"))),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sweep_text_names_unused_keys_and_damaged_files() {
        let v = json!({
            "keys": [{"id": "00000000000000aa", "files": 3, "bytes": 300}],
            "plain": {"files": 1, "bytes": 10},
            "damaged": ["/d/x.seg"],
            "unused": ["00000000000000bb"],
            "forgot": false,
        });
        let t = sweep_text(&v);
        assert!(t.contains("00000000000000aa"), "{t}");
        assert!(t.contains("plaintext files: 1 (10 bytes)"), "{t}");
        assert!(t.contains("damaged header: /d/x.seg"), "{t}");
        assert!(
            t.contains("1 older key(s) no file names: 00000000000000bb"),
            "{t}"
        );
        let mut f = v.clone();
        f["forgot"] = json!(true);
        assert!(sweep_text(&f).contains("forgot 1 unused older key(s)"));
    }
}
