//! `sprigctl shard split|merge|list`: the storage engine's shard units,
//! over a gateway's `/admin/v1/engine/shards:{split,merge,list}`.
//! (`sprigctl shard move` and the mover's `sprigctl job` commands went
//! with the MariaDB mover in P3 slice 13.)

use clap::{Arg, ArgAction, ArgMatches, Command};

use crate::Failed;
use crate::client::AdminClient;

/// `--by`: one comma-separated column list for every table, or
/// `<object>=<columns>` per table.
fn by_arg(by: &[&String]) -> Result<serde_json::Value, Failed> {
    let cols =
        |c: &str| -> Vec<serde_json::Value> { c.split(',').map(|n| n.trim().into()).collect() };
    if by.iter().any(|b| b.contains('=')) {
        let mut per = serde_json::Map::new();
        for b in by {
            let (o, c) = b
                .split_once('=')
                .ok_or_else(|| Failed("--by: give `<object>=<columns>` for every table".into()))?;
            o.trim()
                .parse::<u64>()
                .map_err(|_| Failed(format!("--by {b}: {o} is not an object id")))?;
            per.insert(o.trim().to_owned(), cols(c).into());
        }
        Ok(per.into())
    } else if let [one] = by {
        Ok(cols(one).into())
    } else {
        Err(Failed(
            "--by: one column list, or `<object>=<columns>` per table".into(),
        ))
    }
}

/// `sprigctl shard`.
pub(crate) fn shard_group() -> Command {
    Command::new("shard")
        .about("Shards")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(
            Command::new("split")
                .about("Split a table out of its tenant's unit into shard units, or split one of its shards (run against the tenant's home gateway with --endpoint)")
                .arg(Arg::new("tenant").required(true).help("The tenant's id"))
                .arg(Arg::new("object").long("object").help("The table's object id, `largest` (the largest SQL table not split yet), `redis:<n>` (Redis database n, split by hash slot), `graph:<id>` or a graph's catalog id (its data split by graph slot), or `queues` (every vhost's queues of the tenant, split by queue slot). A MongoDB collection splits through MongoDB's shardCollection instead; streams stay in the tenant's unit (39471)"))
                .arg(Arg::new("shard").long("shard").help("A shard of a sharded table, to split again"))
                .arg(Arg::new("ways").long("ways").help("New shards, 2 to 4 (default 2)"))
                .arg(Arg::new("by").long("by").action(ArgAction::Append).help("Distribution key: leading primary-key columns, comma-separated (`w_id`), for every table split; or `<object>=<columns>` once per table of a group. Rows with equal values land in one shard (SE1617)"))
                .arg(Arg::new("with").long("with").help("More tables (object ids, comma-separated) to split together with --object as a table group; needs --by")),
        )
        .subcommand(
            Command::new("merge")
                .about("Merge two neighbouring shards of a table (against the tenant's home gateway)")
                .arg(Arg::new("tenant").required(true).help("The tenant's id"))
                .arg(Arg::new("a").required(true).help("A shard"))
                .arg(Arg::new("b").required(true).help("Its neighbour")),
        )
        .subcommand(
            Command::new("list")
                .about("A tenant's split and merge jobs and its tables' shard maps (against a gateway holding its units)")
                .arg(Arg::new("tenant").required(true).help("The tenant's id")),
        )
}

/// Runs a `shard` command.
pub(crate) async fn run(c: &AdminClient, sub: &ArgMatches) -> Result<(), Failed> {
    let Some((cmd, m)) = sub.subcommand() else {
        return Err(Failed("missing subcommand".into()));
    };
    let tenant_id = || -> Result<u64, Failed> {
        m.get_one::<String>("tenant")
            .and_then(|t| t.parse().ok())
            .ok_or_else(|| Failed("the tenant must be given by its id".into()))
    };
    let num_arg = |k: &str| m.get_one::<String>(k).and_then(|v| v.parse::<u64>().ok());
    match cmd {
        "split" | "merge" | "list" => {
            let body = match cmd {
                "split" => {
                    let mut b = serde_json::json!({"tenant": tenant_id()?, "ways": num_arg("ways").unwrap_or(2)});
                    if let Some(s) = num_arg("shard") {
                        b["shard"] = s.into();
                    } else {
                        match m.get_one::<String>("object").map(String::as_str) {
                            Some("largest") | None => b["object"] = "largest".into(),
                            Some(o)
                                if o.starts_with("redis:")
                                    || o.starts_with("graph:")
                                    || o == "queues" =>
                            {
                                b["object"] = o.into();
                            }
                            Some(o) => {
                                b["object"] = o
                                    .parse::<u64>()
                                    .map_err(|_| {
                                        Failed(
                                            "--object is an object id, `largest`, `redis:<n>`, `graph:<id>` or `queues`"
                                                .into(),
                                        )
                                    })?
                                    .into();
                            }
                        }
                        if let Some(w) = m.get_one::<String>("with") {
                            let ids = w
                                .split(',')
                                .map(|o| o.trim().parse::<u64>())
                                .collect::<Result<Vec<_>, _>>()
                                .map_err(|_| Failed("--with is a list of object ids".into()))?;
                            b["with"] = ids.into();
                        }
                        let by: Vec<&String> =
                            m.get_many::<String>("by").into_iter().flatten().collect();
                        if !by.is_empty() {
                            b["by"] = by_arg(&by)?;
                        }
                    }
                    b
                }
                "merge" => serde_json::json!({
                    "tenant": tenant_id()?,
                    "shards": [num_arg("a").unwrap_or(0), num_arg("b").unwrap_or(0)],
                }),
                _ => serde_json::json!({"tenant": tenant_id()?}),
            };
            let v: serde_json::Value = c
                .post(&format!("/admin/v1/engine/shards:{cmd}"), &body)
                .await?;
            println!("{}", serde_json::to_string_pretty(&v).unwrap_or_default());
        }
        _ => {
            return Err(Failed(format!(
                "shard {cmd}: not available in this version"
            )));
        }
    }
    Ok(())
}
