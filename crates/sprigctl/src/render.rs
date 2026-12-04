//! Text output of `sprigctl` (`-o table`, the default). `-o json` prints
//! the API's JSON instead. Every renderer returns a `String` so the golden
//! tests can compare it.

use std::fmt::Write as _;

use serde_json::Value;
use sprig_controller::admin::types::{
    SettingExplanation, SettingKeyView, SettingRowView, SettingStepView, SettingWriteResponse,
    TenantSettingsResponse, TenantView,
};
use sprig_controller::dc::DcView;
use sprig_meta::bootstrap::DcRecord;
use sprig_settings::{Bounds, Value as SettingValue, show_bounds, show_value};

fn yes(b: bool) -> &'static str {
    if b { "yes" } else { "no" }
}

/// Columns padded to their widest cell; trailing spaces trimmed.
pub(crate) fn table<const N: usize>(header: [&str; N], rows: &[[String; N]]) -> String {
    let mut widths = header.map(str::len);
    for row in rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.len());
        }
    }
    let mut s = String::new();
    let header = header.map(str::to_owned);
    for row in std::iter::once(&header).chain(rows) {
        let cells: Vec<String> = row
            .iter()
            .zip(widths)
            .map(|(c, w)| format!("{c:<w$}"))
            .collect();
        s.push_str(cells.join("  ").trim_end());
        s.push('\n');
    }
    s
}

fn tags(t: &serde_json::Map<String, Value>) -> String {
    if t.is_empty() {
        return "-".to_owned();
    }
    // By key: serde_json's `preserve_order` (turned on in the workspace by
    // KIRun) keeps insertion order otherwise.
    let mut kv: Vec<String> = t
        .iter()
        .map(|(k, v)| {
            format!(
                "{k}={}",
                v.as_str().map_or_else(|| v.to_string(), str::to_owned)
            )
        })
        .collect();
    kv.sort();
    kv.join(",")
}

/// `sprigctl dc list`.
#[must_use]
pub(crate) fn dc_list(records: &[DcRecord]) -> String {
    let rows: Vec<[String; 6]> = records
        .iter()
        .map(|r| {
            [
                r.dc_id.to_string(),
                r.kind.clone(),
                r.state.clone(),
                r.dc_epoch.to_string(),
                yes(r.global_voter).to_owned(),
                tags(&r.tags),
            ]
        })
        .collect();
    table(["DC", "KIND", "STATE", "EPOCH", "VOTER", "TAGS"], &rows)
}

/// `sprigctl dc show`.
#[must_use]
pub(crate) fn dc_show(v: &DcView) -> String {
    let r = &v.record;
    let mut s = String::new();
    let _ = writeln!(s, "dc:            {}", r.dc_id);
    let _ = writeln!(s, "kind:          {}", r.kind);
    let _ = writeln!(s, "state:         {}", r.state);
    let _ = writeln!(s, "dc_epoch:      {}", r.dc_epoch);
    let _ = writeln!(s, "global_voter:  {}", r.global_voter);
    let _ = writeln!(s, "tags:          {}", tags(&r.tags));
    match &v.leader {
        Some(l) => {
            let _ = writeln!(
                s,
                "leader:        {} (token {}, build {})",
                l.holder, l.token, l.build
            );
        }
        None => s.push_str("leader:        none\n"),
    }
    s
}

/// `sprigctl tenant list`.
#[must_use]
pub(crate) fn tenant_list(tenants: &[TenantView]) -> String {
    let rows: Vec<[String; 8]> = tenants
        .iter()
        .map(|t| {
            [
                t.tenant_id.to_string(),
                t.name.clone(),
                if t.suspended {
                    format!("{},suspended", t.state)
                } else {
                    t.state.clone()
                },
                t.parent.clone().unwrap_or_else(|| "-".to_owned()),
                t.home_dc.to_string(),
                t.depth.to_string(),
                t.child_count.to_string(),
                format!("{}/{}", t.catalog_version, t.settings_version),
            ]
        })
        .collect();
    table(
        [
            "ID", "NAME", "STATE", "PARENT", "HOME", "DEPTH", "CHILDREN", "VERSIONS",
        ],
        &rows,
    )
}

/// `sprigctl tenant show` and `create`.
#[must_use]
pub(crate) fn tenant_show(t: &TenantView) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "tenant:            {} ({})", t.name, t.tenant_id);
    let _ = writeln!(s, "state:             {}", t.state);
    if t.suspended {
        let _ = writeln!(
            s,
            "suspended:         yes ({})",
            t.suspended_reason.as_deref().unwrap_or("no reason given")
        );
    }
    let _ = writeln!(s, "home dc:           {}", t.home_dc);
    let _ = writeln!(
        s,
        "parent:            {}",
        t.parent.as_deref().unwrap_or("- (a root tenant)")
    );
    if !t.ancestry.is_empty() {
        let _ = writeln!(s, "ancestry:          {}", t.ancestry.join(" > "));
    }
    let _ = writeln!(s, "path:              {} (depth {})", t.path, t.depth);
    let _ = writeln!(s, "children:          {}", t.child_count);
    let _ = writeln!(
        s,
        "catalog cluster:   {}",
        t.cluster
            .as_ref()
            .map_or("-".to_owned(), ToString::to_string)
    );
    let _ = writeln!(s, "catalog version:   {}", t.catalog_version);
    let _ = writeln!(s, "auth version:      {}", t.auth_version);
    let _ = writeln!(s, "settings version:  {}", t.settings_version);
    if !t.created_at.is_empty() {
        let _ = writeln!(s, "created:           {}", t.created_at);
    }
    s
}

// ---- settings ----

fn show_opt_value(v: Option<&SettingValue>) -> String {
    v.map_or_else(|| "-".to_owned(), show_value)
}

fn show_opt_bounds(b: Option<&Bounds>) -> String {
    b.map_or_else(|| "-".to_owned(), show_bounds)
}

/// Scope kinds, compactly: `all`, or the list.
fn scopes(s: &[String]) -> String {
    if s.len() == 6 {
        "all".to_owned()
    } else {
        s.iter()
            .map(|x| if x == "database" { "db" } else { x.as_str() })
            .collect::<Vec<_>>()
            .join(",")
    }
}

/// `sprigctl settings list`.
#[must_use]
pub(crate) fn settings_list(keys: &[SettingKeyView]) -> String {
    let rows: Vec<[String; 6]> = keys
        .iter()
        .map(|k| {
            [
                k.key.clone(),
                k.kind.clone(),
                show_value(&k.default),
                scopes(&k.scopes),
                if k.tenant_settable {
                    "tenants"
                } else {
                    "operators"
                }
                .to_owned(),
                k.doc.clone(),
            ]
        })
        .collect();
    let mut s = table(
        ["KEY", "TYPE", "DEFAULT", "SCOPES", "WHO", "MEANING"],
        &rows,
    );
    let _ = writeln!(s, "{} keys", keys.len());
    s
}

/// `sprigctl settings describe`.
#[must_use]
pub(crate) fn settings_describe(k: &SettingKeyView) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "key:            {}", k.key);
    let _ = writeln!(s, "meaning:        {}", k.doc);
    let _ = writeln!(s, "type:           {}", k.kind);
    let _ = writeln!(s, "default:        {}", show_value(&k.default));
    let _ = writeln!(s, "scopes:         {}", k.scopes.join(", "));
    let _ = writeln!(s, "hard bounds:    {}", show_bounds(&k.hard_bounds));
    let _ = writeln!(
        s,
        "applies:        {}",
        match k.apply.as_str() {
            "live" => "live (next read)",
            "new_sessions" => "new sessions",
            "rebind" => "rebind (listeners re-bind)",
            other => other,
        }
    );
    let _ = writeln!(
        s,
        "who may set it: {}",
        match (k.operator_only, k.tenant_settable) {
            (true, _) => "operators only (operator_only)",
            (false, false) => "operators only (no tenant scope accepts it)",
            (false, true) => "operators, and tenants within bounds",
        }
    );
    s
}

fn step_note(st: &SettingStepView) -> String {
    let mut note = match st.outcome.as_str() {
        "effective" => match &st.clamped_to {
            Some(c) => format!("◄ effective, clamped to {}", show_value(c)),
            None => "◄ effective".to_owned(),
        },
        "overridden" => "overridden".to_owned(),
        "unset" => "(unset)".to_owned(),
        "bounds_only" => "bounds only".to_owned(),
        "not_accepted" => "(n/a: scope not accepted)".to_owned(),
        "ignored_locked" => "ignored: locked by a wider scope".to_owned(),
        "ignored_not_allowed" => "ignored: not in an allowed list".to_owned(),
        "ignored_wrong_type" => "ignored: wrong type".to_owned(),
        other => other.to_owned(),
    };
    if let Some(by) = &st.set_by {
        let _ = write!(note, "  set by {by}");
        if let Some(at) = &st.set_at {
            let _ = write!(note, " {at}");
        }
    }
    if let Some(r) = st.reason.as_ref().filter(|r| !r.is_empty()) {
        let _ = write!(note, " ({r})");
    }
    note
}

fn context(e: &SettingExplanation) -> String {
    let c = &e.context;
    match (&c.tenant, &c.db, &c.object) {
        (Some(tenant), Some(db), Some(object)) => format!("object {tenant}.{db}.{object}"),
        (Some(tenant), Some(db), None) => format!("database {tenant}.{db}"),
        (Some(tenant), _, _) => format!("tenant {tenant}"),
        _ => match &c.cluster {
            Some(cl) => format!("cluster {cl}"),
            None => format!("dc {}", c.dc),
        },
    }
}

/// `sprigctl settings get`: the explanation, narrowest scope
/// first.
#[must_use]
pub(crate) fn settings_get(e: &SettingExplanation) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "{} for {} = {}", e.key, context(e), show_value(&e.value));
    let from = match &e.source_target {
        Some(t) => format!("{} {t}", e.source),
        None => e.source.clone(),
    };
    let _ = writeln!(
        s,
        "from {from}{}; bounds in force below: {}",
        if e.clamped { ", clamped" } else { "" },
        show_bounds(&e.bounds)
    );
    let rows: Vec<[String; 6]> = e
        .chain
        .iter()
        .rev()
        .map(|st| {
            [
                st.scope.clone(),
                st.target.clone().unwrap_or_default(),
                show_opt_value(st.value.as_ref()),
                show_opt_bounds(st.bounds.as_ref()),
                show_bounds(&st.bounds_in_force),
                step_note(st),
            ]
        })
        .collect();
    s.push_str(&table(
        ["SCOPE", "TARGET", "VALUE", "BOUNDS", "LIMITS HERE", "NOTE"],
        &rows,
    ));
    s
}

fn row_text(r: Option<&SettingRowView>) -> String {
    match r {
        None => "(nothing)".to_owned(),
        Some(r) => {
            let mut parts = vec![format!("value {}", show_opt_value(r.value.as_ref()))];
            if let Some(b) = &r.bounds {
                parts.push(format!("bounds {}", show_bounds(b)));
            }
            parts.join(", ")
        }
    }
}

/// `sprigctl settings set|reset|bounds|lock|unlock`.
#[must_use]
pub(crate) fn settings_write(r: &SettingWriteResponse) -> String {
    let mut s = String::new();
    if !r.changed {
        match &r.current {
            Some(c) => {
                let _ = writeln!(
                    s,
                    "{} at {}: nothing to change ({})",
                    r.key,
                    r.scope,
                    row_text(Some(c))
                );
            }
            None => {
                let _ = writeln!(
                    s,
                    "{} at {}: nothing to change; no value or bounds are stored there",
                    r.key, r.scope
                );
            }
        }
        return s;
    }
    let _ = writeln!(s, "{} {} at {} by {}", r.action, r.key, r.scope, r.set_by);
    let _ = writeln!(s, "  before:  {}", row_text(r.previous.as_ref()));
    let _ = writeln!(s, "  after:   {}", row_text(r.current.as_ref()));
    if let Some(v) = r.version {
        let _ = writeln!(s, "  catalog version {v}");
    }
    if let Some(sum) = &r.summary {
        let _ = writeln!(s, "warning: {sum}");
    }
    for w in &r.warnings {
        let _ = writeln!(s, "  {} = {}: {}", w.scope, show_value(&w.value), w.message);
    }
    s
}

/// `sprigctl tenant settings`.
#[must_use]
pub(crate) fn tenant_settings(r: &TenantSettingsResponse) -> String {
    let rows: Vec<[String; 7]> = r
        .rows
        .iter()
        .map(|x| {
            [
                x.scope.clone(),
                x.target.clone(),
                x.key.clone(),
                show_opt_value(x.value.as_ref()),
                show_opt_bounds(x.bounds.as_ref()),
                x.set_by.clone(),
                x.version.to_string(),
            ]
        })
        .collect();
    let mut s = format!(
        "tenant {} ({}), catalog version {}\n",
        r.tenant, r.tenant_id, r.catalog_version
    );
    if rows.is_empty() {
        s.push_str("no settings rows: every key inherits\n");
    } else {
        s.push_str(&table(
            [
                "SCOPE", "TARGET", "KEY", "VALUE", "BOUNDS", "SET BY", "VERSION",
            ],
            &rows,
        ));
    }
    s
}
