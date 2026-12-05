//! `sprigctl space`:
//!
//! - `list --tenant t` and `show [space] --tenant t`: the Admin API's
//!   `GET /admin/v1/tenants/{t}/spaces` (the tenant's catalog records).
//!   `show` prints the space tree, every share with its filter and merge
//!   mode, and the inheritable tables; with `--gateway` it also asks
//!   `SHOW SHARES` as that user for each copy's state (`serving` or
//!   `seeding`, and how far behind it may be), the shares received from the
//!   parent tenant included, and `SHOW INHERITABLE LAYERS` for the count of
//!   each layer state (own, ovr, hide, orphan) per table and space;
//! - `create`, `share` and `unshare` send `CREATE SPACE`, `CREATE SHARE`
//!   and `DROP SHARE` through a gateway as the user in `--gateway
//!   mysql://tenant.user:password@host:port`, so the user's privileges
//!   and every check of the SQL path apply.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use clap::{Arg, ArgAction, ArgMatches, Command};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, Row};
use serde_json::Value;

use crate::client::AdminClient;
use crate::settings::escape;
use crate::{Failed, Output};

/// `sprigctl space`.
pub(crate) fn group() -> Command {
    let tenant = || {
        Arg::new("tenant")
            .long("tenant")
            .required(true)
            .help("The tenant")
    };
    let gateway = || {
        Arg::new("gateway")
            .long("gateway")
            .required(true)
            .help("mysql://tenant.user:password@host:port")
    };
    Command::new("space")
        .about("Spaces and shares")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(
            Command::new("list")
                .about("List the tenant's spaces")
                .arg(tenant()),
        )
        .subcommand(
            Command::new("show")
                .about("Show the space tree, shares, copies and layer counts (with --gateway)")
                .arg(Arg::new("space").help("Only this space and the shares into and out of it"))
                .arg(tenant())
                .arg(
                    Arg::new("gateway").long("gateway").help(
                        "mysql://tenant.user:password@host:port: also show each copy's state and the layer counts",
                    ),
                ),
        )
        .subcommand(
            Command::new("create")
                .about("Create a space (CREATE SPACE ... UNDER ...)")
                .arg(Arg::new("name").required(true))
                .arg(
                    Arg::new("under")
                        .long("under")
                        .help("The parent space (default: the root)"),
                )
                .arg(gateway()),
        )
        .subcommand(
            Command::new("share")
                .about("Share an inheritable table (CREATE SHARE)")
                .arg(Arg::new("name").required(true).help("The share's name"))
                .arg(
                    Arg::new("table")
                        .long("table")
                        .required(true)
                        .help("db.table"),
                )
                .arg(
                    Arg::new("to")
                        .long("to")
                        .required(true)
                        .help("A child space or child tenant, or 'all' for ALL CHILDREN"),
                )
                .arg(
                    Arg::new("from")
                        .long("from")
                        .help("The sharing space (default: the user's home)"),
                )
                .arg(Arg::new("where").long("where").help("The row filter"))
                .arg(
                    Arg::new("columns")
                        .long("columns")
                        .help("Shared columns: a,b,c"),
                )
                .arg(
                    Arg::new("reshare")
                        .long("reshare")
                        .action(ArgAction::SetTrue)
                        .help("WITH RESHARE"),
                )
                .arg(gateway()),
        )
        .subcommand(
            Command::new("unshare")
                .about("Drop a share (DROP SHARE)")
                .arg(Arg::new("name").required(true))
                .arg(
                    Arg::new("from")
                        .long("from")
                        .help("The sharing space (default: the user's home)"),
                )
                .arg(gateway()),
        )
}

fn ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

async fn conn(url: &str) -> Result<Conn, Failed> {
    let opts = Opts::from_url(url).map_err(|e| format!("bad URL: {e}"))?;
    Conn::new(opts).await.map_err(|e| Failed(e.to_string()))
}

async fn send(m: &ArgMatches, from: Option<&String>, sql: &str) -> Result<(), Failed> {
    let url = m.get_one::<String>("gateway").cloned().unwrap_or_default();
    let mut c = conn(&url).await?;
    if let Some(f) = from {
        c.query_drop(format!("USE SPACE {}", ident(f)))
            .await
            .map_err(|e| Failed(e.to_string()))?;
    }
    c.query_drop(sql).await.map_err(|e| Failed(e.to_string()))?;
    println!("{sql}: OK");
    let _ = c.disconnect().await;
    Ok(())
}

/// The `CREATE SHARE` statement of `sprigctl space share`.
pub(crate) fn share_sql(m: &ArgMatches) -> Result<String, Failed> {
    let name = m.get_one::<String>("name").cloned().unwrap_or_default();
    let table = m.get_one::<String>("table").cloned().unwrap_or_default();
    let (db, t) = table
        .split_once('.')
        .ok_or_else(|| "--table takes db.table".to_owned())?;
    let to = m.get_one::<String>("to").cloned().unwrap_or_default();
    let to = if to.eq_ignore_ascii_case("all") {
        "ALL CHILDREN".to_owned()
    } else {
        format!("SPACE {}", ident(&to))
    };
    let mut sql = format!(
        "CREATE SHARE {} ON {}.{} TO {to}",
        ident(&name),
        ident(db),
        ident(t)
    );
    if let Some(w) = m.get_one::<String>("where") {
        let _ = write!(sql, " WHERE {w}");
    }
    if let Some(cs) = m.get_one::<String>("columns") {
        let cols: Vec<String> = cs.split(',').map(|c| ident(c.trim())).collect();
        let _ = write!(sql, " COLUMNS ({})", cols.join(", "));
    }
    if m.get_flag("reshare") {
        sql.push_str(" WITH RESHARE");
    }
    Ok(sql)
}

/// `sql` (`SHOW SHARES`, `SHOW INHERITABLE LAYERS`) through a gateway as
/// the user in `url`: one JSON object per row, by column name.
async fn gateway_rows(url: &str, sql: &str) -> Result<Vec<Value>, Failed> {
    let mut c = conn(url).await?;
    let rows: Vec<Row> = c.query(sql).await.map_err(|e| Failed(e.to_string()))?;
    let _ = c.disconnect().await;
    Ok(rows
        .into_iter()
        .map(|r| {
            let cols: Vec<String> = r
                .columns_ref()
                .iter()
                .map(|c| c.name_str().into_owned())
                .collect();
            let vals: Vec<Option<String>> = r
                .unwrap()
                .into_iter()
                .map(|v| match v {
                    mysql_async::Value::NULL => None,
                    mysql_async::Value::Bytes(b) => Some(String::from_utf8_lossy(&b).into_owned()),
                    other => Some(other.as_sql(true).trim_matches('\'').to_owned()),
                })
                .collect();
            Value::Object(
                cols.into_iter()
                    .zip(vals)
                    .map(|(k, v)| (k, v.map_or(Value::Null, Value::String)))
                    .collect(),
            )
        })
        .collect())
}

fn text(v: &Value) -> String {
    match v {
        Value::Null => "-".into(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// `space list`'s table, from the Admin API's answer.
fn list_text(v: &Value) -> String {
    let mut out = format!("{:<8} {:<24} {:<24} DEPTH\n", "ID", "NAME", "PARENT");
    for s in v["spaces"].as_array().into_iter().flatten() {
        let _ = writeln!(
            out,
            "{:<8} {:<24} {:<24} {}",
            text(&s["space_id"]),
            text(&s["name"]),
            text(&s["parent_name"]),
            text(&s["depth"])
        );
    }
    out
}

/// The space tree under `at`, indented by depth.
fn walk(
    out: &mut String,
    kids: &BTreeMap<Option<u64>, Vec<&Value>>,
    at: Option<u64>,
    depth: usize,
) {
    for s in kids.get(&at).into_iter().flatten() {
        let _ = writeln!(
            out,
            "  {}{} ({})",
            "  ".repeat(depth),
            text(&s["name"]),
            text(&s["space_id"])
        );
        walk(out, kids, s["space_id"].as_u64(), depth + 1);
    }
}

/// `space show`'s text: the tree, the shares (with each copy's state when
/// `copies`, `SHOW SHARES`' rows, has them), the inheritable tables and,
/// from `layers` (`SHOW INHERITABLE LAYERS`' rows), each table's layer rows
/// per space.
fn show_text(v: &Value, copies: &[Value], layers: &[Value], only: Option<&str>) -> String {
    let spaces: Vec<&Value> = v["spaces"].as_array().into_iter().flatten().collect();
    let mut kids: BTreeMap<Option<u64>, Vec<&Value>> = BTreeMap::new();
    for s in &spaces {
        kids.entry(s["parent"].as_u64()).or_default().push(s);
    }
    let mut out = String::from("Spaces:\n");
    walk(&mut out, &kids, None, 0);
    let shown = |name: &Value| {
        only.is_none_or(|o| name.as_str().is_some_and(|n| n.eq_ignore_ascii_case(o)))
    };
    let copy_of = |share: &str| {
        copies
            .iter()
            .find(|c| c["Share"].as_str() == Some(share) && c["Role"].as_str() == Some("granted"))
    };
    out.push_str("\nShares:\n");
    let _ = writeln!(
        out,
        "  {:<16} {:<28} {:<14} {:<16} {:<13} {:<9} {:<8} FILTER",
        "NAME", "OBJECT", "FROM", "TO", "MODE", "COPY", "LAG_MS"
    );
    for s in v["shares"].as_array().into_iter().flatten() {
        if !(shown(&s["from"]) || shown(&s["to"])) {
            continue;
        }
        let c = s["share"].as_str().and_then(copy_of);
        let _ = writeln!(
            out,
            "  {:<16} {:<28} {:<14} {:<16} {:<13} {:<9} {:<8} {}",
            text(&s["share"]),
            text(&s["object"]),
            text(&s["from"]),
            text(&s["to"]),
            text(&s["mode"]),
            c.map_or_else(|| "-".into(), |c| text(&c["Copy"])),
            c.map_or_else(|| "-".into(), |c| text(&c["Lag_ms"])),
            s["filter"].as_str().unwrap_or("")
        );
    }
    for c in copies
        .iter()
        .filter(|c| c["Role"].as_str() == Some("received"))
    {
        let _ = writeln!(
            out,
            "  {:<16} {:<28} {:<14} {:<16} {:<13} {:<9} {:<8} {}",
            text(&c["Share"]),
            text(&c["Object"]),
            text(&c["From"]),
            text(&c["To"]),
            text(&c["Mode"]),
            text(&c["Copy"]),
            text(&c["Lag_ms"]),
            c["Filter"].as_str().unwrap_or("")
        );
    }
    out.push_str("\nInheritable tables:\n");
    for o in v["objects"].as_array().into_iter().flatten() {
        let key: Vec<String> = o["key"]
            .as_array()
            .into_iter()
            .flatten()
            .map(text)
            .collect();
        let _ = writeln!(out, "  {:<28} key ({})", text(&o["object"]), key.join(", "));
    }
    if !layers.is_empty() {
        out.push_str("\nLayer rows:\n");
        let _ = writeln!(
            out,
            "  {:<28} {:<14} {:>8} {:>8} {:>8} {:>8}",
            "TABLE", "SPACE", "OWN", "OVR", "HIDE", "ORPHAN"
        );
        for l in layers.iter().filter(|l| shown(&l["Space"])) {
            let _ = writeln!(
                out,
                "  {:<28} {:<14} {:>8} {:>8} {:>8} {:>8}",
                text(&l["Table"]),
                text(&l["Space"]),
                text(&l["Own"]),
                text(&l["Ovr"]),
                text(&l["Hide"]),
                text(&l["Orphan"])
            );
        }
    }
    out
}

/// Runs `sprigctl space <sub>`.
#[allow(clippy::too_many_lines)]
pub(crate) async fn run(api: &AdminClient, sub: &ArgMatches, out: Output) -> Result<(), Failed> {
    match sub.subcommand() {
        Some(("create", m)) => {
            let name = m.get_one::<String>("name").cloned().unwrap_or_default();
            let under = m
                .get_one::<String>("under")
                .map(|u| format!(" UNDER {}", ident(u)))
                .unwrap_or_default();
            send(m, None, &format!("CREATE SPACE {}{under}", ident(&name))).await
        }
        Some(("share", m)) => send(m, m.get_one::<String>("from"), &share_sql(m)?).await,
        Some(("unshare", m)) => {
            let name = m.get_one::<String>("name").cloned().unwrap_or_default();
            send(
                m,
                m.get_one::<String>("from"),
                &format!("DROP SHARE {}", ident(&name)),
            )
            .await
        }
        Some((cmd @ ("list" | "show"), m)) => {
            let tenant = m.get_one::<String>("tenant").cloned().unwrap_or_default();
            let v: Value = api
                .get(&format!("/admin/v1/tenants/{}/spaces", escape(&tenant)))
                .await?;
            if cmd == "list" {
                if out == Output::Json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&v["spaces"]).unwrap_or_default()
                    );
                } else {
                    print!("{}", list_text(&v));
                }
                return Ok(());
            }
            let (copies, layers) = match m.get_one::<String>("gateway") {
                Some(url) => (
                    gateway_rows(url, "SHOW SHARES").await?,
                    gateway_rows(url, "SHOW INHERITABLE LAYERS").await?,
                ),
                None => (Vec::new(), Vec::new()),
            };
            let only = m.get_one::<String>("space").map(String::as_str);
            if out == Output::Json {
                let mut v = v;
                v["copies"] = Value::Array(copies);
                v["layers"] = Value::Array(layers);
                println!("{}", serde_json::to_string_pretty(&v).unwrap_or_default());
            } else {
                print!("{}", show_text(&v, &copies, &layers, only));
            }
            Ok(())
        }
        _ => Err("space takes list, show, create, share or unshare"
            .to_owned()
            .into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn share_statement() {
        let m = group().get_matches_from([
            "space",
            "share",
            "in_products",
            "--table",
            "shop.products",
            "--to",
            "acme",
            "--where",
            "region = 'IN'",
            "--columns",
            "name, price",
            "--reshare",
            "--gateway",
            "mysql://x",
        ]);
        let (_, s) = m.subcommand().unwrap();
        assert_eq!(
            share_sql(s).unwrap(),
            "CREATE SHARE `in_products` ON `shop`.`products` TO SPACE `acme` WHERE region = \
             'IN' COLUMNS (`name`, `price`) WITH RESHARE"
        );
    }

    #[test]
    fn spaces_render_from_the_admin_api() {
        let v = serde_json::json!({
            "spaces": [
                {"space_id": 1, "name": "acme", "parent": null, "parent_name": null, "depth": 0},
                {"space_id": 2, "name": "eu", "parent": 1, "parent_name": "acme", "depth": 1},
                {"space_id": 3, "name": "de", "parent": 2, "parent_name": "eu", "depth": 2}
            ],
            "shares": [{"share": "products-eu", "object": "shop.products", "from": "acme",
                        "to": "eu", "filter": "region = 'EU'", "mode": "materialized"}],
            "objects": [{"object": "shop.products", "key": ["id"]}]
        });
        let l = list_text(&v);
        assert!(
            l.contains("2        eu                       acme                     1"),
            "{l}"
        );
        let copies = vec![
            serde_json::json!({"Share": "products-eu", "Role": "granted", "Copy": "serving", "Lag_ms": "12"}),
            serde_json::json!({"Share": "catalog", "Role": "received", "Object": "shop.catalog",
                               "From": "parent", "To": "acme", "Mode": "materialized",
                               "Copy": "seeding", "Lag_ms": "900", "Filter": null}),
        ];
        let layers = vec![
            serde_json::json!({"Table": "shop.products", "Space": "eu", "Own": "1", "Ovr": "2",
                               "Hide": "3", "Orphan": "4"}),
        ];
        let s = show_text(&v, &copies, &layers, None);
        assert!(s.contains("Layer rows:"), "{s}");
        assert!(
            s.contains(
                "shop.products                eu                    1        2        3        4"
            ),
            "{s}"
        );
        assert!(s.contains("  acme (1)\n    eu (2)\n      de (3)\n"), "{s}");
        assert!(s.contains("serving") && s.contains("region = 'EU'"), "{s}");
        assert!(s.contains("catalog") && s.contains("seeding"), "{s}");
        assert!(s.contains("shop.products                key (id)"), "{s}");
        // Only one space: shares into or out of it.
        assert!(!show_text(&v, &[], &[], Some("de")).contains("products-eu"));
    }
}
