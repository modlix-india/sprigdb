//! `sprigctl tenant backup|backups|restore|backup-check`: a tenant's
//! backups on the storage engine. These go to a gateway's own HTTP
//! endpoint (`--endpoint`, the gateway whose engine holds the tenant),
//! which serves the node-local routes under `/admin/v1/engine/backups`
//! and passes tenant lookups and creation on to the controller.
//!
//! - `backup <tenant>`: a backup now (daily backups run on their own). A
//!   refusal that says to retry (39470: the stream log on the gateway
//!   hasn't caught up with a unit yet, as after a restart) is retried for
//!   up to a minute.
//! - `backups <tenant>`: the tenant's backups.
//! - `restore <tenant> --to <time> [--as <name>]`: creates tenant `<name>`
//!   (default `<tenant>-restored`) and restores into it the tenant as it
//!   stood at `<time>`: the newest backup at or before it plus the
//!   archived changes up to it.
//!   With `--retry`, `<name>` is a tenant an unfinished restore holds
//!   (SE1960): the restore runs again into it, replacing it.
//!   A refusal that says to retry (39110: a unit's leadership is moving)
//!   is retried for up to a minute (SE1944).
//! - `restore-status <tenant>`: whether an unfinished restore holds the
//!   tenant (clients then get 39561 on every protocol) and whether a
//!   restore into it runs now.
//! - `restore-cancel <tenant> --reason <why> --empty`: cancels its
//!   unfinished restore. The tenant is left empty of data, with its own
//!   catalog records from before the restore (accounts, settings), and
//!   takes clients again. Audited.
//! - `backup-check <tenant> [--to <time>]`: rebuilds the tenant as of
//!   `<time>` in a scratch engine on the gateway and prints its checksum.
//! - `backup-shred <tenant> --acknowledge-unreadable`: destroys the
//!   tenant's backup keys in the backup location (crypto-shredding,
//!   SE2026): every backup of the tenant, every copy of it anywhere, can't
//!   be read any more. It can't be undone.
//!
//! A deleted tenant's backups stay until their retention ends (SE2228):
//! `backups`, `restore`, `backup-check` and `backup-shred` take
//! `--tenant-id <id>` in place of the name, which no longer resolves after
//! `sprigctl tenant delete` (SE2337).
//!
//! `<time>`: `now`, an RFC 3339 time (`2026-11-23T10:15:00Z`,
//! `2026-11-23T15:45:00+05:30`), milliseconds since the epoch, or a
//! duration ago (`-30s`, `-15m`, `-2h`, `-1d`).

use std::fmt::Write as _;

use clap::{Arg, ArgMatches, Command};
use serde_json::{Value, json};
use sprig_controller::admin::types::{CreateTenantRequest, CreateTenantResponse};

use crate::client::AdminClient;
use crate::render::table;
use crate::{Failed, Output, print};

const ROUTE: &str = "/admin/v1/engine/backups";
/// How long `tenant restore` and `tenant backup` retry a refusal that says
/// to retry.
const RESTORE_RETRY_FOR: std::time::Duration = std::time::Duration::from_secs(60);

/// The tenant's name, or with [`tenant_id_arg`] its id: a deleted tenant's
/// backups stay until their retention ends, and its name no longer
/// resolves (SE2337).
fn name_or_id() -> Arg {
    Arg::new("name")
        .required_unless_present("tenant-id")
        .conflicts_with("tenant-id")
        .help("Tenant name")
}

/// `--tenant-id <id>`, in place of the name.
fn tenant_id_arg() -> Arg {
    Arg::new("tenant-id")
        .long("tenant-id")
        .value_parser(clap::value_parser!(u64))
        .help(
            "The tenant's id instead of its name, as for a deleted tenant (its backups stay \
             until their retention ends)",
        )
}

/// Adds the commands to `sprigctl tenant`.
pub(crate) fn add_cmds(g: Command) -> Command {
    let name = || Arg::new("name").required(true).help("Tenant name");
    let to = |required: bool| {
        Arg::new("to")
            .long("to")
            .required(required)
            .help("The moment: now, RFC 3339, ms since the epoch, or -30s/-15m/-2h/-1d")
    };
    g.subcommand(
        Command::new("backup")
            .about("Take a backup of the tenant's engine data now (on the gateway at --endpoint)")
            .arg(name()),
    )
    .subcommand(
        Command::new("backups")
            .about("List the tenant's backups")
            .arg(name_or_id())
            .arg(tenant_id_arg()),
    )
    .subcommand(
        Command::new("restore")
            .about("Restore the tenant as it stood at a moment into a new tenant")
            .arg(name_or_id())
            .arg(tenant_id_arg())
            .arg(to(true))
            .arg(Arg::new("as").long("as").help(
                "The new tenant's name (default <tenant>-restored, or \
                         tenant-<id>-restored with --tenant-id)",
            ))
            .arg(
                Arg::new("retry")
                    .long("retry")
                    .action(clap::ArgAction::SetTrue)
                    .help("Run the restore again into --as, a tenant an unfinished restore holds"),
            ),
    )
    .subcommand(
        Command::new("restore-status")
            .about("Whether an unfinished restore holds the tenant (it then refuses clients)")
            .arg(name()),
    )
    .subcommand(
        Command::new("restore-cancel")
            .about(
                "Cancel the tenant's unfinished restore: it is left empty of data, with its own \
                 catalog records from before the restore, and takes clients again",
            )
            .arg(name())
            .arg(
                Arg::new("reason")
                    .long("reason")
                    .required(true)
                    .help("Why (written to the audit log)"),
            )
            .arg(
                Arg::new("empty")
                    .long("empty")
                    .action(clap::ArgAction::SetTrue)
                    .help("Acknowledge that the tenant is left empty of data (required)"),
            ),
    )
    .subcommand(
        Command::new("backup-check")
            .about("Rebuild the tenant as of a moment in a scratch engine and print its checksum")
            .arg(name_or_id())
            .arg(tenant_id_arg())
            .arg(to(false)),
    )
    .subcommand(
        Command::new("backup-shred")
            .about(
                "Destroy the tenant's backup keys: every backup of the tenant becomes unreadable, \
                 wherever it is copied (can't be undone)",
            )
            .arg(name_or_id())
            .arg(tenant_id_arg())
            .arg(
                Arg::new("acknowledge-unreadable")
                    .long("acknowledge-unreadable")
                    .action(clap::ArgAction::SetTrue)
                    .help(
                        "Acknowledge that every backup of the tenant becomes unreadable (required)",
                    ),
            ),
    )
}

/// Days since 1970-01-01 of a civil date (H. Hinnant's algorithm).
#[allow(clippy::many_single_char_names)]
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Parses a moment; `None` is "now" (the newest archived state).
#[allow(clippy::many_single_char_names)]
pub(crate) fn parse_time(s: &str, now_ms: u64) -> Result<Option<u64>, String> {
    let s = s.trim();
    let bad = || {
        format!(
            "--to {s:?}: expected now, RFC 3339 (2026-11-23T10:15:00Z), ms since the epoch, or -15m/-2h/-1d"
        )
    };
    if s.eq_ignore_ascii_case("now") || s.eq_ignore_ascii_case("latest") {
        return Ok(None);
    }
    if let Some(d) = s.strip_prefix('-') {
        let (n, unit) = d.split_at(d.find(|c: char| !c.is_ascii_digit()).unwrap_or(d.len()));
        let n: u64 = n.parse().map_err(|_| bad())?;
        let ms = match unit {
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            _ => return Err(bad()),
        };
        return Ok(Some(now_ms.saturating_sub(n.saturating_mul(ms))));
    }
    if s.bytes().all(|b| b.is_ascii_digit()) {
        return s.parse().map(Some).map_err(|_| bad());
    }
    // RFC 3339: YYYY-MM-DDTHH:MM[:SS[.fff]](Z|±HH:MM)
    let b = s.as_bytes();
    if b.len() < 17
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't' | b' ')
        || b[13] != b':'
    {
        return Err(bad());
    }
    let num = |r: std::ops::Range<usize>| -> Result<i64, String> {
        s.get(r).and_then(|x| x.parse().ok()).ok_or_else(bad)
    };
    let (y, mo, d, h, mi) = (
        num(0..4)?,
        num(5..7)?,
        num(8..10)?,
        num(11..13)?,
        num(14..16)?,
    );
    let mut at = 16;
    let mut sec = 0i64;
    let mut frac_ms = 0i64;
    if b.get(at) == Some(&b':') {
        sec = num(at + 1..at + 3)?;
        at += 3;
        if b.get(at) == Some(&b'.') {
            let end = s[at + 1..]
                .find(|c: char| !c.is_ascii_digit())
                .map_or(s.len(), |i| at + 1 + i);
            let digits = &s[at + 1..end];
            let mut f = String::from(digits);
            f.truncate(3);
            while f.len() < 3 {
                f.push('0');
            }
            frac_ms = f.parse().map_err(|_| bad())?;
            at = end;
        }
    }
    let offset_min = match s.get(at..) {
        Some("Z" | "z") => 0,
        Some(o) if o.len() == 6 && (o.starts_with('+') || o.starts_with('-')) => {
            let oh: i64 = o[1..3].parse().map_err(|_| bad())?;
            let om: i64 = o[4..6].parse().map_err(|_| bad())?;
            let v = oh * 60 + om;
            if o.starts_with('-') { -v } else { v }
        }
        _ => return Err(bad()),
    };
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 60 {
        return Err(bad());
    }
    let secs = days_from_civil(y, mo, d) * 86_400 + h * 3600 + mi * 60 + sec - offset_min * 60;
    let ms = secs * 1000 + frac_ms;
    u64::try_from(ms).map(Some).map_err(|_| bad())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// `YYYY-MM-DD HH:MM:SS.mmm UTC` of a time in ms.
#[allow(clippy::many_single_char_names)]
fn utc(ms: u64) -> String {
    let secs = ms / 1000;
    let days = i64::try_from(secs / 86_400).unwrap_or(0);
    // Inverse of days_from_civil.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    let sod = secs % 86_400;
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:03} UTC",
        sod / 3600,
        (sod / 60) % 60,
        sod % 60,
        ms % 1000
    )
}

/// The physical milliseconds of an engine commit timestamp.
fn ts_ms(ts: u64) -> u64 {
    ts >> 16
}

pub(crate) async fn tenant_id(c: &AdminClient, name: &str) -> Result<u64, Failed> {
    let v: Value = c.get(&format!("/admin/v1/tenants/{name}")).await?;
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["tenant_id"].as_str().and_then(|s| s.parse().ok()))
        .ok_or_else(|| Failed(format!("tenant {name}: no tenant_id in the answer")))
}

fn backups_text(v: &Value) -> String {
    let rows: Vec<[String; 6]> = v["backups"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|b| {
            let u = &b["units"][0];
            [
                b["taken_ms"].to_string(),
                utc(b["taken_ms"].as_u64().unwrap_or(0)),
                utc(ts_ms(b["ts"].as_u64().unwrap_or(0))),
                u["index"].to_string(),
                format!(
                    "{}/{}",
                    b["new_chunks"],
                    u["chunks"].as_array().map_or(0, Vec::len)
                        + u["parts"].as_array().map_or(0, Vec::len)
                ),
                format!("{} KiB", b["total_bytes"].as_u64().unwrap_or(0) / 1024),
            ]
        })
        .collect();
    table(
        ["ID", "TAKEN", "STATE AT", "LOG INDEX", "NEW/CHUNKS", "SIZE"],
        &rows,
    )
}

fn restore_text(v: &Value) -> String {
    let mut s = String::new();
    if v["tenant"] == v["into"] {
        let _ = writeln!(s, "rebuilt tenant {} in a scratch engine", v["tenant"]);
    } else {
        let _ = writeln!(
            s,
            "restored tenant {} into tenant {} ({})",
            v["tenant"],
            v["into"],
            v["mode"].as_str().unwrap_or("")
        );
    }
    let _ = writeln!(
        s,
        "from backup {} (log index {}), {} archived change(s) replayed",
        utc(v["backup"].as_u64().unwrap_or(0)),
        v["backup_index"],
        v["replayed"]
    );
    let _ = writeln!(
        s,
        "state as of the last change at {} (log index {})",
        utc(ts_ms(v["ts"].as_u64().unwrap_or(0))),
        v["index"]
    );
    if !v["reached"].as_bool().unwrap_or(true) && !v["to_ms"].is_null() {
        let _ = writeln!(
            s,
            "note: the archive ends before the requested moment; changes after the last archived one are not in it"
        );
    }
    let _ = writeln!(
        s,
        "checksum: {} entries, {} bytes, crc {:08x}",
        v["entries"],
        v["bytes"],
        v["crc"].as_u64().unwrap_or(0)
    );
    let units = v["units"].as_array().map_or(0, Vec::len);
    if units > 1 {
        let _ = writeln!(
            s,
            "{units} units (the tenant's own, its shard units and stream partition groups): each \
             unit is consistent at that moment; a commit across units is whole only once restores \
             resolve them across units (N2 M17 step 6)"
        );
    }
    s
}

fn status_text(name: &str, v: &Value) -> String {
    let m = &v["unfinished"];
    if m.is_null() {
        return format!("tenant {name}: no unfinished restore\n");
    }
    let mut s = format!(
        "tenant {name}: an unfinished restore holds it; clients get 39561 \
         (ER_SPRIG_RESTORE_UNFINISHED) on every protocol\n"
    );
    let _ = writeln!(
        s,
        "restore of tenant {} ({}) started {}{}",
        m["tenant"],
        m["mode"].as_str().unwrap_or(""),
        utc(m["started_ms"].as_u64().unwrap_or(0)),
        m["to_ms"]
            .as_u64()
            .map_or_else(String::new, |t| format!(", to {}", utc(t)))
    );
    if let Some(at) = m["stopped_ms"].as_u64() {
        let _ = writeln!(
            s,
            "the node stopped during it; emptied at restart {}",
            utc(at)
        );
    }
    if v["running"].as_bool() == Some(true) {
        let _ = writeln!(s, "a restore into it is running now");
    } else {
        let _ = writeln!(
            s,
            "retry: sprigctl tenant restore <source> --to <time> --as {name} --retry (the source \
             is tenant id {})\n\
             cancel (leaves it empty of data, its own catalog records back): sprigctl tenant \
             restore-cancel {name} --reason <why> --empty",
            m["tenant"]
        );
    }
    s
}

/// `sprigctl tenant restore`: into a new tenant, or with `--retry` into
/// one an unfinished restore holds (SE1963).
async fn restore(
    c: &AdminClient,
    name: &str,
    id: u64,
    to: Option<u64>,
    sub: &ArgMatches,
    out: Output,
) -> Result<(), Failed> {
    // The source as the command line names it: a deleted tenant by its id.
    let by_id = sub.try_get_one::<u64>("tenant-id").ok().flatten().is_some();
    let source = if by_id {
        format!("--tenant-id {id}")
    } else {
        name.to_owned()
    };
    let as_name = sub.get_one::<String>("as").cloned().unwrap_or_else(|| {
        if by_id {
            format!("tenant-{id}-restored")
        } else {
            format!("{name}-restored")
        }
    });
    let exists = c
        .get::<Value>(&format!("/admin/v1/tenants/{as_name}"))
        .await
        .is_ok();
    let into = if sub.get_flag("retry") {
        if !exists {
            return Err(Failed(format!("--retry: there is no tenant {as_name}")));
        }
        let into = tenant_id(c, &as_name).await?;
        let st: Value = c
            .post(&format!("{ROUTE}:status"), &json!({"tenant": into}))
            .await?;
        if st["unfinished"].is_null() {
            return Err(Failed(format!(
                "--retry: no unfinished restore holds tenant {as_name}; restore into a new \
                 tenant with --as"
            )));
        }
        into
    } else {
        if exists {
            return Err(Failed(format!(
                "tenant {as_name} exists already; choose another name with --as (or \
                 --retry, when an unfinished restore holds it)"
            )));
        }
        let created: CreateTenantResponse = c
            .post(
                "/admin/v1/tenants",
                &CreateTenantRequest {
                    name: as_name.clone(),
                    parent: None,
                    cluster: None,
                },
            )
            .await?;
        created.tenant.tenant_id.0
    };
    // A refusal that says to retry (39110: a target unit's leadership
    // moved, as placement may do while a new tenant's units start) is
    // retried with the same call, as `--retry` would make it (SE1944).
    let body = json!({"tenant": id, "into": into, "to_ms": to, "replace": true});
    let deadline = std::time::Instant::now() + RESTORE_RETRY_FOR;
    let r = loop {
        let r = c.post::<_, Value>(&format!("{ROUTE}:restore"), &body).await;
        match &r {
            Err(e) if e.retryable() && std::time::Instant::now() < deadline => {
                eprintln!("sprigctl: the restore was refused for now, retrying: {e}");
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            _ => break r,
        }
    };
    let v = match r {
        Ok(v) => v,
        Err(e) => {
            // Marked: it refuses clients until a retry or a cancel.
            let st: Option<Value> = c
                .post(&format!("{ROUTE}:status"), &json!({"tenant": into}))
                .await
                .ok();
            let hint = if st.is_some_and(|s| !s["unfinished"].is_null()) {
                format!(
                    "tenant {as_name} refuses clients (39561) until a restore into it \
                     finishes: retry with `sprigctl tenant restore {source} --to <time> --as \
                     {as_name} --retry`, or leave it empty with `sprigctl tenant \
                     restore-cancel {as_name} --reason <why> --empty`"
                )
            } else {
                format!(
                    "tenant {as_name} was created for the restore and holds nothing \
                     usable; delete it or rerun with --as {as_name}-2"
                )
            };
            return Err(Failed(format!("{e}\n({hint})")));
        }
    };
    print(out, &v, |v| {
        format!("tenant {as_name} (id {into}):\n{}", restore_text(v))
    });
    Ok(())
}

/// `sprigctl tenant backup-shred`: destroys the tenant's backup keys
/// (`--acknowledge-unreadable` required).
async fn shred(
    c: &AdminClient,
    name: &str,
    id: u64,
    sub: &ArgMatches,
    out: Output,
) -> Result<(), Failed> {
    if !sub.get_flag("acknowledge-unreadable") {
        return Err(Failed(format!(
            "shredding makes every backup of tenant {name} unreadable, for good; add \
             --acknowledge-unreadable to confirm"
        )));
    }
    let v: Value = c
        .post(
            &format!("{ROUTE}:shred"),
            &json!({"tenant": id, "acknowledge_unreadable": true}),
        )
        .await?;
    print(out, &v, |v| {
        format!(
            "destroyed {} backup key(s) of tenant {name}: its backups can't be read any more\n",
            v["keys_destroyed"]
        )
    });
    Ok(())
}

/// Runs `sprigctl tenant <cmd>` for the backup commands.
pub(crate) async fn run(
    c: &AdminClient,
    cmd: &str,
    sub: &ArgMatches,
    out: Output,
) -> Result<(), Failed> {
    // `--tenant-id`: a tenant by its id, as a deleted one (SE2337).
    let by_id = sub.try_get_one::<u64>("tenant-id").ok().flatten().copied();
    let name = match by_id {
        Some(id) => id.to_string(),
        None => sub.get_one::<String>("name").cloned().unwrap_or_default(),
    };
    // `restore-status` and `restore-cancel` take no --to (clap panics on
    // an id a command doesn't define).
    let to = match sub.try_get_one::<String>("to").ok().flatten() {
        Some(t) => parse_time(t, now_ms()).map_err(Failed)?,
        None => None,
    };
    let id = match by_id {
        Some(id) => id,
        None => tenant_id(c, &name).await?,
    };
    match cmd {
        "backup" => {
            let deadline = std::time::Instant::now() + RESTORE_RETRY_FOR;
            let v: Value = loop {
                let r = c
                    .post::<_, Value>(&format!("{ROUTE}:take"), &json!({"tenant": id}))
                    .await;
                match r {
                    Err(e) if e.retryable() && std::time::Instant::now() < deadline => {
                        eprintln!("sprigctl: the backup was refused for now, retrying: {e}");
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                    r => break r?,
                }
            };
            print(out, &v, |v| {
                let m = &v["manifest"];
                format!(
                    "backup {} of tenant {name}: log index {}, {} new chunk(s) of {}, {} KiB new, {} ms\n",
                    m["taken_ms"],
                    m["units"][0]["index"],
                    m["new_chunks"],
                    m["units"][0]["chunks"].as_array().map_or(0, Vec::len),
                    m["new_bytes"].as_u64().unwrap_or(0) / 1024,
                    v["took_ms"]
                )
            });
        }
        "backups" => {
            let v: Value = c
                .post(&format!("{ROUTE}:list"), &json!({"tenant": id}))
                .await?;
            print(out, &v, backups_text);
        }
        "backup-check" => {
            let v: Value = c
                .post(
                    &format!("{ROUTE}:verify"),
                    &json!({"tenant": id, "to_ms": to}),
                )
                .await?;
            print(out, &v, restore_text);
        }
        "restore-status" => {
            let v: Value = c
                .post(&format!("{ROUTE}:status"), &json!({"tenant": id}))
                .await?;
            print(out, &v, |v| status_text(&name, v));
        }
        "restore-cancel" => {
            if !sub.get_flag("empty") {
                return Err(Failed(format!(
                    "cancelling leaves tenant {name} empty of data (its own catalog records from \
                     before the restore come back); add --empty to confirm"
                )));
            }
            let reason = sub.get_one::<String>("reason").cloned().unwrap_or_default();
            let v: Value = c
                .post(
                    &format!("{ROUTE}:cancel"),
                    &json!({"tenant": id, "reason": reason, "acknowledge_empty": true}),
                )
                .await?;
            print(out, &v, |v| {
                format!(
                    "cancelled the unfinished restore of tenant {name}: {} unit(s) emptied, {} of \
                     its own catalog record(s) back; it takes clients again\n",
                    v["units"].as_array().map_or(0, Vec::len),
                    v["prior_records"]
                )
            });
        }
        "backup-shred" => shred(c, &name, id, sub, out).await?,
        "restore" => restore(c, &name, id, to, sub, out).await?,
        _ => return Err(Failed(format!("unknown command {cmd}"))),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SE2026: `backup-shred` takes a tenant and the acknowledgement flag.
    #[test]
    fn backup_shred_args() {
        let cmd = add_cmds(Command::new("tenant"));
        let m = cmd
            .clone()
            .try_get_matches_from(["tenant", "backup-shred", "t2", "--acknowledge-unreadable"])
            .unwrap();
        let (name, sub) = m.subcommand().unwrap();
        assert_eq!(name, "backup-shred");
        assert!(sub.get_flag("acknowledge-unreadable"));
        let m = cmd
            .try_get_matches_from(["tenant", "backup-shred", "t2"])
            .unwrap();
        assert!(!m.subcommand().unwrap().1.get_flag("acknowledge-unreadable"));
    }

    /// SE2337: the commands that read a tenant's backups take a deleted
    /// tenant's id in place of its name; never both, and one is needed.
    #[test]
    fn backup_commands_take_a_tenant_id() {
        let cmd = add_cmds(Command::new("tenant"));
        for args in [
            &[
                "tenant",
                "backup-shred",
                "--tenant-id",
                "4117",
                "--acknowledge-unreadable",
            ][..],
            &["tenant", "backups", "--tenant-id", "4117"],
            &["tenant", "backup-check", "--tenant-id", "4117"],
            &[
                "tenant",
                "restore",
                "--tenant-id",
                "4117",
                "--to",
                "now",
                "--as",
                "back",
            ],
        ] {
            let m = cmd
                .clone()
                .try_get_matches_from(args)
                .unwrap_or_else(|e| panic!("{args:?}: {e}"));
            let sub = m.subcommand().unwrap().1;
            assert_eq!(sub.try_get_one::<u64>("tenant-id").unwrap(), Some(&4117));
            assert!(sub.get_one::<String>("name").is_none());
        }
        let m = cmd
            .clone()
            .try_get_matches_from(["tenant", "backup-shred", "t2", "--acknowledge-unreadable"])
            .unwrap();
        assert!(
            m.subcommand()
                .unwrap()
                .1
                .try_get_one::<u64>("tenant-id")
                .unwrap()
                .is_none()
        );
        for bad in [
            &["tenant", "backup-shred", "t2", "--tenant-id", "4117"][..],
            &["tenant", "backup-shred", "--acknowledge-unreadable"],
            &["tenant", "backup-shred", "--tenant-id", "acme"],
        ] {
            assert!(cmd.clone().try_get_matches_from(bad).is_err(), "{bad:?}");
        }
        // The guard stays: without --acknowledge-unreadable, no shred.
        let m = cmd
            .clone()
            .try_get_matches_from(["tenant", "backup-shred", "--tenant-id", "4117"])
            .unwrap();
        assert!(!m.subcommand().unwrap().1.get_flag("acknowledge-unreadable"));
        // `backup` (a new backup) still needs a live tenant's name.
        assert!(
            cmd.try_get_matches_from(["tenant", "backup", "--tenant-id", "4117"])
                .is_err()
        );
    }

    /// SE1960: `restore-status` says what holds the tenant and how to get
    /// out; `restore-cancel` needs a reason.
    #[test]
    fn unfinished_restore_status_and_cancel_args() {
        let none = status_text(
            "t2",
            &json!({"tenant": 9, "unfinished": null, "running": false}),
        );
        assert!(none.contains("no unfinished restore"), "{none}");
        let held = status_text(
            "t2",
            &json!({"tenant": 9, "running": false, "unfinished": {
                "tenant": 7, "into": 9, "started_ms": 1_000, "mode": "log",
                "units": [9], "prior_records": 3, "stopped_ms": 2_000}}),
        );
        assert!(held.contains("39561") && held.contains("--retry"), "{held}");
        assert!(
            held.contains("restore-cancel t2 --reason <why> --empty"),
            "{held}"
        );
        assert!(held.contains("emptied at restart"), "{held}");
        let cmd = add_cmds(Command::new("tenant"));
        assert!(
            cmd.clone()
                .try_get_matches_from(["tenant", "restore-cancel", "t2", "--empty"])
                .is_err()
        );
        let m = cmd
            .try_get_matches_from(["tenant", "restore-cancel", "t2", "--reason", "x", "--empty"])
            .unwrap();
        let (_, sub) = m.subcommand().unwrap();
        assert!(sub.get_flag("empty"));
        // `run` reads --to with try_get_one: absent here, not a panic.
        assert!(sub.try_get_one::<String>("to").ok().flatten().is_none());
    }

    /// SE1944: an engine route's refusal that says to retry is retried;
    /// others are final.
    #[test]
    fn restore_retries_only_retryable_refusals() {
        use crate::client::CallError;
        let moved = CallError::Transport(
            "http://127.0.0.1:24101/admin/v1/engine/backups:restore: HTTP 409 Conflict: \
             {\"code\":39110,\"name\":\"ER_SPRIG_SHARD_MOVED\",\"message\":\"this node doesn't \
             lead the data's unit; retry\",\"sqlstate\":\"40001\",\"retryable\":true}"
                .into(),
        );
        assert!(moved.retryable());
        let bad = CallError::Transport(
            "http://x/admin/v1/engine/backups:restore: HTTP 400 Bad Request: \
             {\"code\":39000,\"retryable\":false}"
                .into(),
        );
        assert!(!bad.retryable());
        assert!(!CallError::Transport("http://x: connection refused".into()).retryable());
        // A unit's export ahead of the stream log (after a restart): a
        // backup or a restore retries it.
        let behind = CallError::Transport(
            "http://x/admin/v1/engine/backups:take: HTTP 409 Conflict: \
             {\"code\":39470,\"name\":\"ER_SPRIG_SHARD_BUSY\",\"message\":\"stream log: not \
             caught up with unit 5's snapshot index 9; retry\",\"retryable\":true}"
                .into(),
        );
        assert!(behind.retryable());
    }

    #[test]
    fn times() {
        let now = 1_763_900_000_000;
        assert_eq!(parse_time("now", now).unwrap(), None);
        assert_eq!(parse_time("-15m", now).unwrap(), Some(now - 900_000));
        assert_eq!(parse_time("-1d", now).unwrap(), Some(now - 86_400_000));
        assert_eq!(
            parse_time("1700000000123", now).unwrap(),
            Some(1_700_000_000_123)
        );
        assert_eq!(
            parse_time("1970-01-01T00:00:01Z", now).unwrap(),
            Some(1_000)
        );
        assert_eq!(
            parse_time("2026-11-23T10:15:00.25Z", now).unwrap(),
            parse_time("2026-11-23T15:45:00.250+05:30", now).unwrap()
        );
        let t = parse_time("2026-11-23T10:15:00Z", now).unwrap().unwrap();
        assert_eq!(utc(t), "2026-11-23 10:15:00.000 UTC");
        assert!(parse_time("yesterday", now).is_err());
        assert!(parse_time("2026-13-01T00:00:00Z", now).is_err());
        assert!(parse_time("-5w", now).is_err());
    }
}
