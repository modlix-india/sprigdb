//! `sprigctl explain decision <id> --tenant <tenant>`, over the Admin
//! API's `GET /admin/v1/tenants/{name}/decisions/{id}`. (`explain
//! placement` explained the MariaDB cluster balancer's plan; it went with
//! it in P3 slice 5b. The cluster pins, `tenant pin|unpin`, went with
//! the balancer crate in slice 15.)

use std::fmt::Write as _;
use std::time::{Duration, UNIX_EPOCH};

use clap::{Arg, ArgMatches, Command};
use sprig_controller::decisions::DecisionRow;

use crate::client::AdminClient;
use crate::settings::escape;
use crate::{Failed, Output, print};

/// `explain decision`.
pub(crate) fn decision_cmd() -> Command {
    Command::new("decision")
        .about("Show one decision from a tenant's decision log")
        .arg(Arg::new("id").required(true).help("The decision id"))
        .arg(
            Arg::new("tenant")
                .long("tenant")
                .env("SPRIGCTL_TENANT")
                .required(true)
                .help("The tenant"),
        )
}

/// Runs `explain decision`.
pub(crate) async fn run(c: &AdminClient, sub: &ArgMatches, out: Output) -> Result<(), Failed> {
    let tenant = sub.get_one::<String>("tenant").cloned().unwrap_or_default();
    let id = sub.get_one::<String>("id").cloned().unwrap_or_default();
    if id.parse::<u64>().is_err() {
        return Err(Failed(format!("decision id {id:?} is not a number")));
    }
    let r: DecisionRow = c
        .get(&format!(
            "/admin/v1/tenants/{}/decisions/{}",
            escape(&tenant),
            escape(&id)
        ))
        .await?;
    print(out, &r, decision_text);
    Ok(())
}

/// The text form of `explain decision`.
#[must_use]
pub(crate) fn decision_text(r: &DecisionRow) -> String {
    let at = |us: i64| {
        let secs = u64::try_from(us / 1_000_000).unwrap_or(0);
        sprig_meta::bootstrap::rfc3339(UNIX_EPOCH + Duration::from_secs(secs))
    };
    let mut s = String::new();
    let _ = writeln!(
        s,
        "decision {}  {} {}",
        r.decision_id, r.d.component, r.d.kind
    );
    let _ = writeln!(s, "subject   {} {}", r.d.subject_type, r.d.subject_id);
    let _ = writeln!(
        s,
        "decided   {} by {} in {}",
        at(r.d.decided_at_us),
        r.d.actor,
        r.d.dc_id
    );
    let _ = writeln!(s, "mode      {}", r.d.mode);
    let _ = writeln!(
        s,
        "outcome   {} (updated {})",
        r.d.outcome,
        at(r.updated_at_us)
    );
    let _ = writeln!(s, "reason    {}", r.d.reason_code);
    let _ = writeln!(s, "summary   {}", r.d.summary);
    if let Some(p) = r.d.parent_id {
        let _ = writeln!(s, "parent    {p}");
    }
    let _ = writeln!(
        s,
        "evidence  {}",
        serde_json::to_string_pretty(&r.d.evidence).unwrap_or_default()
    );
    if let Some(a) = &r.d.alternatives {
        let _ = writeln!(
            s,
            "alternatives {}",
            serde_json::to_string_pretty(a).unwrap_or_default()
        );
    }
    s
}

/// `sprigctl explain`: `decision`.
pub(crate) fn explain_group() -> Command {
    Command::new("explain")
        .about("Explain a decision")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(decision_cmd())
}

/// Runs `sprigctl explain <cmd>`.
pub(crate) async fn explain(
    c: &AdminClient,
    group: &ArgMatches,
    out: Output,
) -> Result<(), Failed> {
    match group.subcommand() {
        Some(("decision", sub)) => run(c, sub, out).await,
        _ => Err(Failed("not available in this version".into())),
    }
}
