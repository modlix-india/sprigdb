//! `sprigctl`: the operator command-line tool.
//!
//! Layer 4 (binaries).
//!
//! Implemented, over the Admin API, never etcd:
//! - `sprigctl dc register|list|show`;
//! - `sprigctl tenant create|list|show|delete`: `create <name> [--under <parent>] [--cluster <id>]`
//!   bootstraps the tenant's catalog and returns once it is active;
//!   `delete` removes a leaf tenant (it asks for the name unless `--yes`);
//!   `settings <name> [--all]` lists the tenant's setting rows;
//!   `export <name> --to <dir>` and `import <dir> --into <tenant>` copy a
//!   tenant (schemas, rows, users and grants, settings) and verify it
//!   (see [`export`]);
//!   `user add <tenant> <user> --password ...` creates a user in the
//!   tenant's catalog (a stopgap from before SQL `CREATE USER`);
//! - `sprigctl settings list|describe|get|set|reset|bounds|lock|unlock`
//!   (alias `config`): see where a value comes from and change it at any of the six
//!   scopes (see [`settings`]);
//! - `sprigctl shard split|merge|list`: the engine's shard units, see
//!   [`shard`];
//! - `sprigctl index list|events`: automatic indexes and the loop's
//!   decisions, see [`index`];
//!   `sprigctl explain decision`: see [`explain`].
//!
//! - `sprigctl logic compile|deploy|list|show`: see [`logic`].
//! - `sprigctl check no-restart`: settings, listener
//!   and certificate changes under load with no restart; see [`check`].
//! - `sprigctl ai provider add|list|test|remove`: the AI assistants'
//!   providers; see [`ai`].
//! - `sprigctl catalog contracts [show|run]`: catalog contract
//!   migrations and their audited early run; see [`catalog`].
//!
//! Every other command group is hidden, and prints "not available in this version",
//! exiting with status 1.
//!
//! The Admin API is served by the DC's controllers on
//! `[controller] admin_addr` (default `http://127.0.0.1:7480`) until the
//! gateway's 8443 listener serves it; `--endpoint` or `SPRIGCTL_ENDPOINT`
//! names it, and `--token-file` or `SPRIGCTL_TOKEN_FILE` its bearer token.
//! An `https://` endpoint (`[controller] admin_tls_cert`) needs `--ca-file`
//! (`SPRIGCTL_CA_FILE`), plus `--client-cert` and `--client-key` when the
//! controller requires a client certificate.

// AI providers.
mod ai;
mod backup;
mod ca;
mod catalog;
mod check;
mod client;
mod export;
mod gateway;
mod graph;
mod index;
mod inherit;
mod keys;
mod node;
mod unit;
// Token issuers (external tokens).
mod issuer;
// Approvals and recommendations.
mod logic;
mod shard;
// Named operators, login and tokens.
mod explain;
mod operator;
mod recommendations;
mod render;
mod residency;
mod settings;
mod sink;
mod space;
// Tenant suspension.
mod suspend;

use std::io::{BufRead, IsTerminal, Write};
use std::process::ExitCode;

use clap::{Arg, ArgAction, ArgMatches, Command};
use serde::Serialize;
use sprig_controller::admin::types::{
    CreateTenantRequest, CreateTenantResponse, GetDcResponse, ListDcsResponse, ListTenantsResponse,
    RegisterDcRequest, RegisterDcResponse, TenantView,
};
use sprig_controller::dc;
use sprig_controller::users::{CreateUserRequest, CreateUserResponse};

use crate::client::{AdminClient, CallError, DEFAULT_ENDPOINT};

/// Command groups not available in this version, and their subcommands:
/// hidden from help (writing guide, 5.10).
const GROUPS: &[(&str, &str, &[&str])] = &[
    ("feed", "Change feeds", &["list", "show", "lag"]),
    (
        "import",
        "Copy data and index definitions from a live source",
        &["mongodb", "mysql"],
    ),
];

/// `sprigctl tenant` subcommands not implemented yet.
const TENANT_LATER: &[&str] = &[];

/// `sprigctl tenant`.
#[allow(clippy::too_many_lines)]
fn tenant_group() -> Command {
    let name = || {
        Arg::new("name")
            .required(true)
            .help("Tenant name, a lowercase DNS label")
    };
    let mut g = Command::new("tenant")
        .about("Tenants")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(
            Command::new("create")
                .about("Create a tenant and bootstrap its catalog (returns once active)")
                .arg(name())
                .arg(
                    Arg::new("under")
                        .long("under")
                        .help("The parent tenant; a root tenant without it"),
                )
                .arg(
                    Arg::new("cluster")
                        .long("cluster")
                        .help("The cluster for the catalog, such as mum1-c7 (default: the active cluster with the fewest tenants)"),
                ),
        )
        .subcommand(Command::new("list").about("List tenants"))
        .subcommand(
            Command::new("show")
                .about("Show a tenant: state, ancestry, catalog cluster and versions")
                .arg(name()),
        )
        .subcommand(
            Command::new("delete")
                .about("Delete a leaf tenant and drop its catalog")
                .arg(name()),
        )
        .subcommand(
            Command::new("user")
                .about("A tenant's users, created by an operator (inside the tenant, CREATE USER does the same)")
                .subcommand_required(true)
                .arg_required_else_help(true)
                .subcommand(
                    Command::new("add")
                        .about("Create a user with a password in the tenant's catalog")
                        .arg(name())
                        .arg(
                            Arg::new("user")
                                .required(true)
                                .help("The user name, without the tenant prefix"),
                        )
                        .arg(
                            Arg::new("password")
                                .long("password")
                                .required(true)
                                .help("The password"),
                        )
                        .arg(
                            Arg::new("host")
                                .long("host")
                                .help("The host pattern (default %)"),
                        )
                        .arg(
                            Arg::new("if-not-exists")
                                .long("if-not-exists")
                                .action(ArgAction::SetTrue)
                                .help("Succeed without a change if the user exists (1396)"),
                        )
                        .arg(
                            Arg::new("native")
                                .long("native")
                                .action(ArgAction::SetTrue)
                                .help("Also store a mysql_native_password verifier (used where the tenant's auth.mysql_native_password is on)"),
                        ),
                ),
        )
        .subcommand(crate::export::export_command())
        .subcommand(crate::export::import_command())
        .subcommand(
            Command::new("settings")
                .about("The tenant's own setting rows (tenant, database and object scope)")
                .arg(name())
                .arg(
                    Arg::new("all")
                        .long("all")
                        .action(ArgAction::SetTrue)
                        .help("Also its copies of its ancestors' rows"),
                ),
        );
    g = suspend::add_cmds(g);
    // Backups and point-in-time restore (crate::backup).
    g = backup::add_cmds(g);
    g = issuer::add_cmds(g);
    // Residency (crate::residency).
    g = g.subcommand(residency::residency_command());
    for &sub in TENANT_LATER {
        g = g.subcommand(
            Command::new(sub).arg(
                Arg::new("args")
                    .num_args(0..)
                    .trailing_var_arg(true)
                    .allow_hyphen_values(true)
                    .help("Arguments (not parsed yet)"),
            ),
        );
    }
    g
}

/// `sprigctl dc`.
fn dc_group() -> Command {
    let dc_arg = || {
        Arg::new("id")
            .required(true)
            .help("Data center id, such as ams1")
    };
    Command::new("dc")
        .about("Data centers")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(
            Command::new("register")
                .about("Register a DC as joining (the global leader activates it)")
                .arg(dc_arg())
                .arg(
                    Arg::new("tags")
                        .long("tags")
                        .value_delimiter(',')
                        .action(ArgAction::Append)
                        .help("Tags as key=value, comma-separated or repeated"),
                )
                .arg(
                    Arg::new("kind")
                        .long("kind")
                        .value_parser(["full", "witness"])
                        .default_value("full")
                        .help("full or witness"),
                )
                .arg(
                    Arg::new("global-voter")
                        .long("global-voter")
                        .action(ArgAction::SetTrue)
                        .help("A global etcd voter runs in this DC"),
                ),
        )
        .subcommand(Command::new("list").about("List DCs"))
        .subcommand(
            Command::new("show")
                .about("Show a DC and its current leader")
                .arg(dc_arg()),
        )
        // The DC lifecycle.
        .subcommand(
            Command::new("drain")
                .about("Take no new tenants; the DC is retired once migration empties it")
                .arg(dc_arg()),
        )
        .subcommand(
            Command::new("undrain")
                .about("Make a draining DC active again")
                .arg(dc_arg()),
        )
        .subcommand(
            Command::new("latency").about("The measured latency matrix between DCs (p50, p90, p99)"),
        )
}

#[allow(clippy::too_many_lines)] // the whole command tree, one subcommand after another
fn cli() -> Command {
    let mut cmd = Command::new("sprigctl")
        .about("SprigDB operator CLI")
        .version(env!("CARGO_PKG_VERSION"))
        .subcommand_required(true)
        .arg_required_else_help(true)
        .arg(
            Arg::new("endpoint")
                .long("endpoint")
                .env("SPRIGCTL_ENDPOINT")
                .global(true)
                .help("Admin API endpoint [default: http://127.0.0.1:7480]"),
        )
        .arg(
            Arg::new("token-file")
                .long("token-file")
                .env("SPRIGCTL_TOKEN_FILE")
                .global(true)
                .help("A file holding the Admin API bearer token"),
        )
        .arg(
            Arg::new("ca-file")
                .long("ca-file")
                .env("SPRIGCTL_CA_FILE")
                .global(true)
                .help("For an https:// endpoint: the CA (PEM) its certificate is checked against"),
        )
        .arg(
            Arg::new("client-cert")
                .long("client-cert")
                .env("SPRIGCTL_CLIENT_CERT")
                .global(true)
                .requires("client-key")
                .help("For an https:// endpoint that requires one: a client certificate (PEM)"),
        )
        .arg(
            Arg::new("client-key")
                .long("client-key")
                .env("SPRIGCTL_CLIENT_KEY")
                .global(true)
                .requires("client-cert")
                .help("The private key (PEM) of --client-cert"),
        )
        .arg(
            Arg::new("dc")
                .long("dc")
                .global(true)
                .help("Data center to act in"),
        )
        .arg(
            Arg::new("output")
                .short('o')
                .long("output")
                .global(true)
                .value_parser(["table", "json", "yaml"])
                .default_value("table")
                .help("Output format"),
        )
        .arg(
            Arg::new("dry-run")
                .long("dry-run")
                .global(true)
                .action(ArgAction::SetTrue)
                .help("Show what would change"),
        )
        .arg(
            Arg::new("yes")
                .long("yes")
                .global(true)
                .action(ArgAction::SetTrue)
                .help("Don't ask for confirmation"),
        )
        .subcommand(dc_group())
        .subcommand(tenant_group())
        .subcommand(settings::group())
        .subcommand(recommendations::group())
        .subcommand(index::group())
        .subcommand(explain::explain_group())
        .subcommand(shard::shard_group())
        .subcommand(gateway::group())
        .subcommand(unit::group())
        .subcommand(node::group())
        .subcommand(check::group())
        .subcommand(logic::group())
        .subcommand(space::group())
        .subcommand(inherit::group())
        .subcommand(catalog::group())
        .subcommand(ca::group())
        .subcommand(ai::group())
        .subcommand(sink::group())
        .subcommand(graph::group())
        .subcommand(operator::login_cmd())
        .subcommand(operator::logout_cmd())
        .subcommand(operator::whoami_cmd())
        .subcommand(operator::operator_group())
        .subcommand(operator::token_group());
    for &(group, about, subs) in GROUPS {
        // Not available in this version: hidden from help, and running one
        // says so and exits non-zero.
        let mut g = Command::new(group)
            .about(about)
            .hide(true)
            .subcommand_required(true)
            .arg_required_else_help(true);
        for &sub in subs {
            g = g.subcommand(
                Command::new(sub).arg(
                    Arg::new("args")
                        .num_args(0..)
                        .trailing_var_arg(true)
                        .allow_hyphen_values(true)
                        .help("Arguments"),
                ),
            );
        }
        cmd = cmd.subcommand(g);
    }
    cmd
}

/// A failed command: what to print.
#[derive(Debug)]
struct Failed(String);

impl From<CallError> for Failed {
    fn from(e: CallError) -> Self {
        Failed(e.to_string())
    }
}

impl From<String> for Failed {
    fn from(e: String) -> Self {
        Failed(e)
    }
}

#[allow(clippy::too_many_lines)] // one arm per command group
fn main() -> ExitCode {
    let matches = cli().get_matches();
    let Some((group, sub)) = matches.subcommand() else {
        return ExitCode::FAILURE;
    };
    let name = sub.subcommand_name().unwrap_or_default().to_owned();
    let implemented = match group {
        "dc" | "settings" | "index" | "job" | "gateway" | "unit" | "node" | "check" | "advisor"
        | "shard" | "space" | "sink" | "graph" | "recommendations" | "inherit" | "login"
        | "logout" | "whoami" | "operator" | "token" | "ai" | "catalog" | "ca" => true,
        "explain" => matches!(name.as_str(), "query" | "decision"),
        "tenant" => !TENANT_LATER.contains(&name.as_str()),
        "logic" => logic::implemented(&name),
        _ => false,
    };
    if !implemented {
        eprintln!("sprigctl {group} {name}: not available in this version");
        return ExitCode::FAILURE;
    }
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("sprigctl: can't start the runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let r = runtime.block_on(async {
        let client = client(&matches)?;
        match group {
            "dc" => run_dc(&client, &matches, sub).await,
            "login" | "logout" | "whoami" | "operator" | "token" => {
                operator::run(&client, &matches, group, sub, output(&matches))
                    .await
                    .map(|()| ExitCode::SUCCESS)
            }
            "tenant" => run_tenant(&client, &matches, sub).await,
            "settings" => settings::run(&client, &matches, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "recommendations" => recommendations::run(&client, &matches, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "index" => index::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "explain" => explain::explain(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "check" => check::no_restart(&client, sub, output(&matches))
                .await
                .map(|passed| {
                    if passed {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::FAILURE
                    }
                }),
            "gateway" => gateway::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "unit" => unit::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "node" => node::run(&client, sub, output(&matches)).await.map(|ok| {
                if ok {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                }
            }),
            "logic" => logic::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "inherit" => inherit::run(sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "space" => space::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "sink" => sink::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "graph" => graph::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "ca" => ca::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "catalog" => catalog::run(&client, sub, output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "ai" => ai::run(&client, sub, matches.get_flag("dry-run"), output(&matches))
                .await
                .map(|()| ExitCode::SUCCESS),
            "shard" => shard::run(&client, sub).await.map(|()| ExitCode::SUCCESS),
            _ => Ok(ExitCode::FAILURE),
        }
    });
    match r {
        Ok(code) => code,
        Err(Failed(e)) => {
            eprintln!("sprigctl {group} {name}: {e}");
            ExitCode::FAILURE
        }
    }
}

fn client(m: &ArgMatches) -> Result<AdminClient, Failed> {
    let endpoint = m
        .get_one::<String>("endpoint")
        .map_or(DEFAULT_ENDPOINT, String::as_str);
    let token = match m.get_one::<String>("token-file") {
        Some(p) => Some(
            std::fs::read_to_string(p)
                .map_err(|e| format!("--token-file {p}: {e}"))?
                .trim()
                .to_owned(),
        ),
        // The login session `sprigctl login` keeps for this
        // endpoint.
        None => operator::session_token(endpoint),
    };
    let tls = client::TlsFiles {
        ca_file: m.get_one::<String>("ca-file").map(Into::into),
        client: m
            .get_one::<String>("client-cert")
            .zip(m.get_one::<String>("client-key"))
            .map(|(c, k)| (c.into(), k.into())),
    };
    Ok(AdminClient::with_tls(endpoint, token, &tls)?)
}

/// Output formats. YAML is printed as JSON, which every YAML 1.2 parser
/// reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Output {
    Table,
    Json,
}

fn output(m: &ArgMatches) -> Output {
    match m.get_one::<String>("output").map(String::as_str) {
        Some("json" | "yaml") => Output::Json,
        _ => Output::Table,
    }
}

/// Prints `v` as JSON, or `text(v)`.
fn print<T: Serialize>(out: Output, v: &T, text: impl FnOnce(&T) -> String) {
    match out {
        Output::Json => println!("{}", serde_json::to_string_pretty(v).unwrap_or_default()),
        Output::Table => print!("{}", text(v)),
    }
}

async fn run_dc(c: &AdminClient, m: &ArgMatches, group: &ArgMatches) -> Result<ExitCode, Failed> {
    let out = output(m);
    let Some((cmd, sub)) = group.subcommand() else {
        return Ok(ExitCode::FAILURE);
    };
    let id = || sub.get_one::<String>("id").cloned().unwrap_or_default();
    match cmd {
        "register" => {
            let tags = dc::parse_tags(
                sub.get_many::<String>("tags")
                    .into_iter()
                    .flatten()
                    .map(String::as_str),
            )
            .map_err(|e| e.message)?;
            let req = RegisterDcRequest {
                dc: sprig_common::ids::DcId::new(id().as_str()).map_err(|e| e.to_string())?,
                kind: sub
                    .get_one::<String>("kind")
                    .cloned()
                    .unwrap_or_else(|| "full".into()),
                tags,
                global_voter: sub.get_flag("global-voter"),
            };
            if m.get_flag("dry-run") {
                println!(
                    "would register {} ({}) as joining, tags {}",
                    req.dc,
                    req.kind,
                    serde_json::Value::Object(req.tags.clone())
                );
                return Ok(ExitCode::SUCCESS);
            }
            let r: RegisterDcResponse = c.post("/admin/v1/dcs", &req).await?;
            if !r.created {
                eprintln!(
                    "dc {} is already registered ({})",
                    r.record.dc_id, r.record.state
                );
            }
            print(out, &[r.record], |r| render::dc_list(r));
            Ok(if r.created {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
        "list" => {
            let r: ListDcsResponse = c.get("/admin/v1/dcs").await?;
            print(out, &r.dcs, |d| render::dc_list(d));
            Ok(ExitCode::SUCCESS)
        }
        "show" => {
            let r: GetDcResponse = c.get(&format!("/admin/v1/dcs/{}", id())).await?;
            print(out, &r, render::dc_show);
            Ok(ExitCode::SUCCESS)
        }
        "drain" | "undrain" => {
            if m.get_flag("dry-run") {
                println!("would {cmd} dc {}", id());
                return Ok(ExitCode::SUCCESS);
            }
            let r: sprig_meta::bootstrap::DcRecord = c
                .post(
                    &format!("/admin/v1/dcs/{}:{cmd}", id()),
                    &serde_json::json!({}),
                )
                .await?;
            print(out, &[r], |r| render::dc_list(r));
            Ok(ExitCode::SUCCESS)
        }
        "latency" => {
            let r: serde_json::Value = c.get("/admin/v1/dcs:latency").await?;
            print(out, &r, |v| {
                let rows: Vec<[String; 6]> = v["rows"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|x| {
                        let f = |k: &str| {
                            x[k].as_f64()
                                .map_or_else(|| "-".to_owned(), |n| format!("{n:.2} ms"))
                        };
                        [
                            x["from"].as_str().unwrap_or_default().to_owned(),
                            x["to"].as_str().unwrap_or_default().to_owned(),
                            f("p50_ms"),
                            f("p90_ms"),
                            f("p99_ms"),
                            x["reachable"].to_string(),
                        ]
                    })
                    .collect();
                render::table(["FROM", "TO", "P50", "P90", "P99", "REACHABLE"], &rows)
            });
            Ok(ExitCode::SUCCESS)
        }
        _ => Ok(ExitCode::FAILURE),
    }
}

/// Asks for the tenant name unless `--yes`.
fn confirm(m: &ArgMatches, what: &str, id: &str) -> Result<(), Failed> {
    if m.get_flag("yes") {
        return Ok(());
    }
    if !std::io::stdin().is_terminal() {
        return Err(Failed(format!(
            "{what} {id} needs --yes when not run interactively"
        )));
    }
    print!("{what} {id}? Type {id} to confirm: ");
    let _ = std::io::stdout().flush();
    let mut line = String::new();
    std::io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|e| e.to_string())?;
    if line.trim() == id {
        Ok(())
    } else {
        Err(Failed("not confirmed".into()))
    }
}

#[allow(clippy::too_many_lines)] // one arm per subcommand
async fn run_tenant(
    c: &AdminClient,
    m: &ArgMatches,
    group: &ArgMatches,
) -> Result<ExitCode, Failed> {
    let out = output(m);
    let Some((cmd, sub)) = group.subcommand() else {
        return Ok(ExitCode::FAILURE);
    };
    let name = || sub.get_one::<String>("name").cloned().unwrap_or_default();
    match cmd {
        "suspend" | "resume" => {
            suspend::run(c, cmd, sub, m.get_flag("dry-run"), out).await?;
            Ok(ExitCode::SUCCESS)
        }
        "backup" | "backups" | "restore" | "backup-check" | "backup-shred" | "restore-status"
        | "restore-cancel" => {
            backup::run(c, cmd, sub, out).await?;
            Ok(ExitCode::SUCCESS)
        }
        "issuer" => {
            issuer::run_issuer(c, sub, m.get_flag("dry-run"), out).await?;
            Ok(ExitCode::SUCCESS)
        }
        "token-login" => {
            issuer::run_token_login(c, sub, m.get_flag("dry-run"), out).await?;
            Ok(ExitCode::SUCCESS)
        }
        "residency" => {
            residency::run(c, sub, out).await?;
            Ok(ExitCode::SUCCESS)
        }
        "create" => {
            let cluster = sub
                .get_one::<String>("cluster")
                .map(|c| sprig_common::ids::ClusterId::new(c.as_str()))
                .transpose()
                .map_err(|e| format!("--cluster: {e}"))?;
            let req = CreateTenantRequest {
                name: name(),
                parent: sub.get_one::<String>("under").cloned(),
                cluster,
            };
            if m.get_flag("dry-run") {
                println!(
                    "would create tenant {}{}{} and bootstrap its catalog",
                    req.name,
                    req.parent
                        .as_ref()
                        .map_or(String::new(), |p| format!(" under {p}")),
                    req.cluster
                        .as_ref()
                        .map_or(String::new(), |c| format!(" on {c}")),
                );
                return Ok(ExitCode::SUCCESS);
            }
            let r: CreateTenantResponse = c.post("/admin/v1/tenants", &req).await?;
            if !r.created {
                eprintln!(
                    "tenant {} already existed; its bootstrap was continued",
                    r.tenant.name
                );
            }
            print(out, &r, |r| {
                let mut s = render::tenant_show(&r.tenant);
                if let Some(p) = &r.placement {
                    s.push_str("placement:         ");
                    s.push_str(p);
                    s.push('\n');
                }
                s
            });
            Ok(ExitCode::SUCCESS)
        }
        "list" => {
            let r: ListTenantsResponse = c.get("/admin/v1/tenants").await?;
            print(out, &r, |r| render::tenant_list(&r.tenants));
            Ok(ExitCode::SUCCESS)
        }
        "show" => {
            let r: TenantView = c.get(&format!("/admin/v1/tenants/{}", name())).await?;
            print(out, &r, render::tenant_show);
            Ok(ExitCode::SUCCESS)
        }
        "delete" => {
            let name = name();
            if m.get_flag("dry-run") {
                println!("would delete tenant {name} and drop its catalog");
                return Ok(ExitCode::SUCCESS);
            }
            confirm(m, "delete tenant", &name)?;
            let r: TenantView = c.delete(&format!("/admin/v1/tenants/{name}")).await?;
            print(out, &r, render::tenant_show);
            Ok(ExitCode::SUCCESS)
        }
        "settings" => {
            settings::tenant(c, sub, out).await?;
            Ok(ExitCode::SUCCESS)
        }
        "export" => {
            export::export(c, sub, out).await?;
            Ok(ExitCode::SUCCESS)
        }
        "import" => {
            export::import(c, sub, out).await?;
            Ok(ExitCode::SUCCESS)
        }
        "user" => {
            let Some(("add", add)) = sub.subcommand() else {
                return Ok(ExitCode::FAILURE);
            };
            let tenant = add.get_one::<String>("name").cloned().unwrap_or_default();
            let req = CreateUserRequest {
                user: add.get_one::<String>("user").cloned().unwrap_or_default(),
                host: add.get_one::<String>("host").cloned(),
                password: add
                    .get_one::<String>("password")
                    .cloned()
                    .unwrap_or_default(),
                native: add.get_flag("native"),
            };
            if m.get_flag("dry-run") {
                println!(
                    "would create user {}@{} in tenant {tenant}",
                    req.user,
                    req.host.as_deref().unwrap_or("%")
                );
                return Ok(ExitCode::SUCCESS);
            }
            let r: Result<CreateUserResponse, client::CallError> = c
                .post(&format!("/admin/v1/tenants/{tenant}/users"), &req)
                .await;
            let r = match r {
                Err(client::CallError::Api(e))
                    if add.get_flag("if-not-exists") && e.code == 1396 =>
                {
                    eprintln!("user {} already exists in tenant {tenant}", req.user);
                    return Ok(ExitCode::SUCCESS);
                }
                other => other?,
            };
            print(out, &r, |r| {
                format!(
                    "created user '{}'@'{}' (id {}) in tenant {} ({})\nlog in as:        {}\n",
                    r.user, r.host, r.user_id, r.tenant, r.tenant_id, r.login
                )
            });
            Ok(ExitCode::SUCCESS)
        }
        _ => Ok(ExitCode::FAILURE),
    }
}

#[cfg(test)]
mod tests;
