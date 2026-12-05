//! A deploy, end to end: find or create the module, compile the code for
//! its signature and the compiler's notes, place it (always the engine
//! tier), record the version and activate it, or stage it as a rollout's
//! candidate. Everything is catalog records: the gateway answers `CALL`
//! and `SELECT f(...)` from them on the engine tier.

use serde::Serialize;
use sprig_catalog::records::RecordTx;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_logic_compile::{Options, Reason, StaticColumns, compile};

use crate::catalog::{LogicStore, ModuleRow, NewVersion};
use crate::declare::Declaration;
use crate::placement::{self, Placement};

/// Where a declaration deploys.
pub struct Target<'a> {
    /// The tenant's catalog writer.
    pub catalog: &'a mut dyn RecordTx,
    /// The catalog version the session saw.
    pub catalog_version: u64,
    /// The database's id.
    pub db_id: u32,
    /// The deploying user.
    pub user_id: u32,
    /// `logic.max_loop_iterations`.
    pub max_loop_iterations: u64,
    /// `logic.compile_max_cost`.
    pub compile_max_cost: u64,
}

/// What a deploy did.
#[derive(Debug, Clone, Serialize)]
pub struct Outcome {
    /// The module.
    pub module_id: u64,
    /// The new version.
    pub version: u64,
    /// Where it runs, and what the compiler found.
    pub placement: Placement,
    /// The version is a staged rollout's candidate: `SELECT f(...)`
    /// keeps the active version.
    pub staged: Option<crate::rollout::RolloutSpec>,
    /// Notes about the rollout, for the client.
    pub rollout_notes: Vec<String>,
}

impl Outcome {
    /// Notes for the client (`SHOW WARNINGS`): the tier and each reason.
    #[must_use]
    pub fn notes(&self) -> Vec<String> {
        let mut v = vec![format!(
            "module {} version {}: {}",
            self.module_id,
            self.version,
            placement::explain(&self.placement).replace('\n', ";")
        )];
        v.extend(self.placement.reasons.iter().map(Reason::to_string));
        v.extend(self.rollout_notes.iter().cloned());
        v
    }
}

/// What the engine tier must be able to run before a KIRun version is
/// placed there (a definition calling a function the `kirun` crate
/// lacks is refused).
///
/// # Errors
/// 39861 when KIRun can't read the definition; 39862 for functions the
/// runtime doesn't have (or refuses, such as `System.Wait`), and for
/// `SQL SECURITY DEFINER`, which the engine tier can't honour yet.
pub async fn engine_check(d: &Declaration) -> Result<()> {
    let p = sprig_logic_js::kirun::Prepared::new(&d.body)?;
    let missing = p.missing_functions().await;
    if !missing.is_empty() {
        return Err(SprigError::new(
            SprigCode::LogicUnsupported,
            format!(
                "{} calls functions no tier can run: {}",
                d.name,
                missing.join(", ")
            ),
        ));
    }
    if d.definer_security {
        return Err(SprigError::new(
            SprigCode::LogicUnsupported,
            format!(
                "{} runs in the engine tier, which can't run SQL SECURITY DEFINER code yet; \
                 deploy it SQL SECURITY INVOKER",
                d.name
            ),
        ));
    }
    Ok(())
}

/// The signature-only IR of a JavaScript or Lua function: its declared
/// parameters, and `output {value}` when it declares `RETURNS`. The
/// wrapper procedure and the engine-tier call read only these.
#[must_use]
pub fn script_function(d: &Declaration) -> sprig_logic_compile::Function {
    use crate::declare::Param;
    use sprig_logic_compile::ir::{EventDef, Param as IrParam};
    sprig_logic_compile::Function {
        name: d.name.clone(),
        params: d
            .params
            .iter()
            .map(|p| IrParam {
                name: p.name.clone(),
                ty: Param::ir_ty(&p.ty),
                min: None,
                max: None,
            })
            .collect(),
        events: d
            .returns
            .as_deref()
            .map(|r| {
                vec![EventDef {
                    name: "output".to_owned(),
                    fields: vec![("value".to_owned(), Param::ir_ty(r))],
                }]
            })
            .unwrap_or_default(),
        locals: Vec::new(),
        body: Vec::new(),
    }
}

/// The engine's signature of a JavaScript or Lua declaration.
#[must_use]
pub fn script_sig(d: &Declaration) -> sprig_logic_js::ScriptSig {
    sprig_logic_js::ScriptSig {
        params: d
            .params
            .iter()
            .map(|p| {
                (
                    p.name.clone(),
                    param_ty(crate::declare::Param::ir_ty(&p.ty)),
                )
            })
            .collect(),
        scalar: d.returns.is_some(),
    }
}

/// The JavaScript front end's signature of a declaration.
#[must_use]
pub fn js_signature(d: &Declaration) -> sprig_logic_compile::js::Signature {
    sprig_logic_compile::js::Signature {
        params: d
            .params
            .iter()
            .map(|p| (p.name.clone(), crate::declare::Param::ir_ty(&p.ty)))
            .collect(),
        returns: d.returns.as_deref().map(crate::declare::Param::ir_ty),
        row: None,
        on: None,
    }
}

/// The JavaScript front end's signature of a recorded version: its
/// `logic_versions.signature` (the declared SQL types in `params[].sql`
/// and `returns`, else the IR type names).
#[must_use]
pub fn js_signature_of(sig: &serde_json::Value) -> sprig_logic_compile::js::Signature {
    use sprig_logic_compile::ir::Ty;
    let ty_name = |n: &str| match n {
        "i64" => Ty::Int,
        "f64" => Ty::Float,
        "bool" => Ty::Bool,
        "json" => Ty::Json,
        _ => Ty::Str,
    };
    sprig_logic_compile::js::Signature {
        params: sig["params"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|p| {
                let name = p["name"].as_str().unwrap_or_default().to_owned();
                let ty = p["sql"].as_str().map_or_else(
                    || ty_name(p["type"].as_str().unwrap_or("")),
                    crate::declare::Param::ir_ty,
                );
                (name, ty)
            })
            .collect(),
        returns: sig["returns"]
            .as_str()
            .map(crate::declare::Param::ir_ty)
            .or_else(|| {
                // A version recorded before `returns` was: `scalar` and the
                // output's one field.
                (sig["scalar"].as_bool() == Some(true)).then(|| {
                    sig["events"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|e| e["name"] == "output")
                        .and_then(|e| e["fields"][0]["type"].as_str())
                        .map_or(Ty::Json, ty_name)
                })
            }),
        row: None,
        on: None,
    }
}

/// Compiles a recorded version of a function in its own language: KIRun
/// from its definition, JavaScript with the version's signature (the
/// front end needs the declared parameter types), Lua and SQL to their
/// reasons. Computed columns compile the active version of the function
/// they call this way.
///
/// # Errors
/// As [`compile`] and [`sprig_logic_compile::js::compile_with`].
pub fn compile_version(
    runtime: sprig_logic_compile::Runtime,
    name: &str,
    source: &str,
    signature: &serde_json::Value,
    cat: &dyn sprig_logic_compile::Columns,
    opts: &Options,
) -> Result<sprig_logic_compile::Compiled> {
    match runtime {
        sprig_logic_compile::Runtime::Javascript => sprig_logic_compile::js::compile_with(
            name,
            source,
            &js_signature_of(signature),
            cat,
            opts,
        ),
        sprig_logic_compile::Runtime::Lua => sprig_logic_compile::lua::compile_with(
            name,
            source,
            &js_signature_of(signature),
            cat,
            opts,
        ),
        _ => compile(runtime, source, cat, opts),
    }
}

/// A computed column's generation expression (the gateway
/// puts it in place of the call with [`enforce::rewrite_computed`]): the active
/// version of function `name` (its `runtime` text, `source` and recorded
/// `signature`) compiled, then written as one expression over the call's
/// arguments ([`enforce::computed_expr`]).
///
/// Only code that compiles with no reason qualifies: a version with
/// reasons has placeholder parts, and the routine and engine-tier forms
/// of a computed column aren't built. Among the reasons is
/// `js.nondeterministic` (`Math.random()`, `Date.now()`, `new Date()`)
/// and KIRun's random steps: a generated column, stored or virtual, must
/// give the same value for the same row on every shard and replica.
///
/// # Errors
/// 39862 for code with no expression form; 39874 for the wrong number of
/// arguments; 39861 for a definition that doesn't parse.
pub fn computed_column(
    name: &str,
    runtime: &str,
    source: &str,
    signature: &serde_json::Value,
    call: &enforce::ComputedCall,
) -> Result<String> {
    let runtime =
        sprig_logic_compile::Runtime::parse(runtime).unwrap_or(sprig_logic_compile::Runtime::Kirun);
    let compiled = compile_version(
        runtime,
        name,
        source,
        signature,
        &StaticColumns::new(),
        &Options::default(),
    )?;
    let (Some(f), true) = (&compiled.ir, compiled.analysis.reasons.is_empty()) else {
        let why: Vec<String> = compiled
            .analysis
            .reasons
            .iter()
            .map(ToString::to_string)
            .collect();
        return Err(unsupported(format!(
            "{name} can't make computed column {}: a computed column needs code that compiles \
             into one SQL expression, and {name} has no compiled form ({}); computed columns \
             that run code on the engine tier aren't built",
            call.column,
            if why.is_empty() {
                "no compiled form".to_owned()
            } else {
                why.join("; ")
            }
        )));
    };
    enforce::computed_expr(f, call)
}

/// Compiles a validation's or after-commit trigger's body against `table`
/// (JavaScript binds the row by name, see
/// [`sprig_logic_compile::js::compile_with`]; KIRun's parameters bind by
/// name too).
///
/// # Errors
/// As [`compile`].
pub fn compile_bound(
    d: &Declaration,
    table: &str,
    cat: &dyn sprig_logic_compile::Columns,
    opts: &Options,
) -> Result<sprig_logic_compile::Compiled> {
    match d.runtime {
        sprig_logic_compile::Runtime::Javascript => sprig_logic_compile::js::compile_with(
            &d.name,
            &d.body,
            &sprig_logic_compile::js::Signature::row_of(table),
            cat,
            opts,
        ),
        // Lua code sees the row through `ctx`, as its test runs give it.
        sprig_logic_compile::Runtime::Lua => sprig_logic_compile::lua::compile_with(
            &d.name,
            &d.body,
            &sprig_logic_compile::js::Signature::row_of(table),
            cat,
            opts,
        ),
        _ => compile(d.runtime, &d.body, cat, opts),
    }
}

/// The engine tier must accept a validation's or trigger's source too
/// (it defines the language, and test runs run it there): QuickJS with
/// the row's names, Lua with `ctx`.
///
/// # Errors
/// 39861 for source the engine tier refuses.
fn bound_engine_check(d: &Declaration) -> Result<()> {
    let sig = match d.runtime {
        sprig_logic_compile::Runtime::Javascript => crate::testrun::js_row_sig(&d.body),
        sprig_logic_compile::Runtime::Lua => sprig_logic_js::ScriptSig {
            params: vec![("ctx".to_owned(), sprig_logic_js::ParamTy::Json)],
            scalar: false,
        },
        _ => return Ok(()),
    };
    sprig_logic_js::Program::new(d.runtime.as_str(), &d.name, &d.body, sig)?;
    Ok(())
}

/// A validation's or after-commit trigger's deploy checks against
/// `table`, without recording or deploying anything: the table exists,
/// the body compiles (and the engine tier's runtime accepts it), and,
/// when the whole body has a compiled form, its parameters name the
/// table's columns. The notes say how it would run.
///
/// # Errors
/// 1146, the compiler's, the runtime's, 39868 for `SPRIG_TIER =
/// 'mariadb'`, 39874.
pub fn check_bound(
    d: &Declaration,
    db: &str,
    table: &str,
    cols: &StaticColumns,
    opts: &Options,
) -> Result<Vec<String>> {
    if !sprig_logic_compile::Columns::has_table(cols, table) {
        return Err(SprigError::standard(
            1146,
            *b"42S02",
            format!("Table '{db}.{table}' doesn't exist"),
        ));
    }
    let compiled = compile_bound(d, table, cols, opts)?;
    bound_engine_check(d)?;
    let placed = placement::place(&compiled, d.tier)?;
    let check = match (&compiled.ir, placed.reasons.is_empty()) {
        (Some(f), true) => {
            let bound = enforce::bind_row(f, table, cols)?;
            d.kind == Kind::Validation
                && matches!(
                    enforce::plan_validation(f, &bound, &d.events, 0, 0).0,
                    Enforcement::Check { .. }
                )
        }
        _ => false,
    };
    let mut notes = Vec::new();
    if d.kind == Kind::Validation {
        notes.push("checked before each row is written".to_owned());
        if check {
            notes.push("also the table's own CHECK constraint".to_owned());
        }
    } else {
        notes.push("runs after each commit, from the change feed".to_owned());
    }
    notes.extend(placed.reasons.iter().map(Reason::to_string));
    Ok(notes)
}

/// The engine's parameter type for an IR type.
#[must_use]
pub fn param_ty(t: sprig_logic_compile::ir::Ty) -> sprig_logic_js::ParamTy {
    use sprig_logic_compile::ir::Ty;
    use sprig_logic_js::ParamTy;
    match t {
        Ty::Int => ParamTy::Int,
        Ty::Float => ParamTy::Float,
        Ty::Bool => ParamTy::Bool,
        Ty::Json => ParamTy::Json,
        Ty::Str | Ty::Null => ParamTy::Str,
    }
}

/// What a JavaScript or Lua version must pass before it is recorded: its
/// source compiles in its runtime, and it isn't `SQL SECURITY DEFINER`
/// (the engine tier runs with the caller's session only, as for KIRun).
///
/// # Errors
/// 39861 for source that doesn't compile; 39862 for `DEFINER`.
pub fn script_check(d: &Declaration) -> Result<()> {
    sprig_logic_js::Program::new(d.runtime.as_str(), &d.name, &d.body, script_sig(d))?;
    if d.definer_security {
        return Err(SprigError::new(
            SprigCode::LogicUnsupported,
            format!(
                "{} runs in the engine tier, which can't run SQL SECURITY DEFINER code yet; \
                 deploy it SQL SECURITY INVOKER",
                d.name
            ),
        ));
    }
    Ok(())
}

/// Computed columns made from function `prev` hold a copy of
/// its body as their generation expression, made for its signature. A new
/// version `f` that takes other parameter types, or returns another type,
/// would no longer fit the calls in those columns: 39875 naming them. With
/// the same signature the columns keep the expression they were made from,
/// and the notes say so.
///
/// # Errors
/// 39875; the catalog's.
async fn computed_dependents(
    c: &mut dyn RecordTx,
    store: &LogicStore,
    prev: &ModuleRow,
    f: &sprig_logic_compile::Function,
    engine: Option<&[(String, String)]>,
) -> Result<Vec<String>> {
    let Some(active) = prev.active_version else {
        return Ok(Vec::new());
    };
    // Only columns that still exist: a dropped column leaves its binding.
    // The columns are the engine catalog's; without them every binding
    // counts.
    let exists = |t: &str, col: &str| match engine {
        Some(e) => {
            let (t, col) = (t.to_lowercase(), col.to_lowercase());
            e.iter().any(|(a, b)| *a == t && *b == col)
        }
        None => true,
    };
    let columns: Vec<String> = crate::drop::computed_columns(c, store, prev.module_id)
        .await?
        .into_iter()
        .map(|(_, n)| n)
        .filter(|n| match n.split_once('.') {
            Some(("?", _)) | None => true,
            Some((t, col)) => exists(t, col),
        })
        .collect();
    if columns.is_empty() {
        return Ok(Vec::new());
    }
    let (sig, _) = store.version_signature(c, prev.module_id, active).await?;
    let old = crate::rollout::function_of(&prev.name, &sig);
    let shape = |g: &sprig_logic_compile::Function| {
        (
            g.params.iter().map(|p| p.ty).collect::<Vec<_>>(),
            g.event("output")
                .map(|e| e.fields.iter().map(|(_, t)| *t).collect::<Vec<_>>()),
        )
    };
    let (op, oo) = shape(&old);
    let (np, no) = shape(f);
    if op != np || oo != no {
        let show = |ps: &[sprig_logic_compile::ir::Ty]| {
            ps.iter().map(|t| t.name()).collect::<Vec<_>>().join(", ")
        };
        return Err(SprigError::new(
            SprigCode::LogicInUse,
            format!(
                "{} is used by computed columns {}, made for its signature ({}) of version \
                 {active}; this version takes ({}){}. Drop or re-create those columns first, \
                 or keep the signature",
                prev.name,
                columns.join(", "),
                show(&op),
                show(&np),
                if oo == no {
                    ""
                } else {
                    " and returns another type"
                },
            ),
        ));
    }
    Ok(columns
        .iter()
        .map(|c| {
            format!(
                "computed column {c} keeps the expression of version {active}: a generated \
                 column holds its own copy; re-create it to use this version"
            )
        })
        .collect())
}

/// Where and as what [`deploy_at`] deploys.
#[derive(Default)]
pub struct At {
    /// Re-deploy this existing version (a rollback) instead of adding
    /// version n+1.
    pub version: Option<u64>,
    /// The tenant, for a staged rollout `BY TENANT` (decided at deploy).
    pub tenant: u64,
    /// The database's columns, as (table, column) in lower case: which
    /// computed columns made from a function still exist. `None`: every
    /// one counts.
    pub engine_columns: Option<Vec<(String, String)>>,
}

/// Deploys `d` (see the module docs), at the version `at` names (a
/// rollback) or as version n+1.
///
/// # Errors
/// 39861 or 39874 from the compiler; 39868 for `SPRIG_TIER = 'mariadb'`;
/// 39862 for code the engine tier can't run; 1304 for an existing name
/// without `OR REPLACE`; 39875 for computed columns the new signature
/// breaks; 39872 for a staged rollout that can't hold both versions;
/// catalog errors.
#[allow(clippy::too_many_lines)]
pub async fn deploy_at(d: &Declaration, t: Target<'_>, at: At) -> Result<Outcome> {
    let store = LogicStore::new();
    let kind = d.kind.as_str();
    let existing = store.module(t.catalog, t.db_id, kind, &d.name).await?;
    if existing.is_some() && !d.or_replace {
        return Err(SprigError::standard(
            1304,
            *b"42000",
            format!("{} {} already exists", kind.to_ascii_uppercase(), d.name),
        ));
    }
    let previous = existing.clone();
    let module = match existing {
        Some(mut m) => {
            m.runtime = d.runtime.as_str().to_owned();
            m.security = if d.definer_security {
                "definer"
            } else {
                "invoker"
            }
            .to_owned();
            m.tier_pref = d.tier.as_str().to_owned();
            m
        }
        None => ModuleRow {
            module_id: sprig_catalog::store::rec::CoreRecords::next_ids(
                t.catalog,
                sprig_catalog::store::Counter::Object,
                1,
            )
            .await?,
            db_id: t.db_id,
            name: d.name.clone(),
            kind: kind.to_owned(),
            runtime: d.runtime.as_str().to_owned(),
            security: if d.definer_security {
                "definer"
            } else {
                "invoker"
            }
            .to_owned(),
            tier_pref: d.tier.as_str().to_owned(),
            active_version: None,
            state: "active".to_owned(),
            created_by: t.user_id,
        },
    };
    let version = match at.version {
        Some(v) => v,
        None => store.next_version(t.catalog, module.module_id).await?,
    };
    // Compiled for the signature and the compiler's notes: code runs on
    // the engine tier, so the compiler sees no columns, callees or streams.
    let env = StaticColumns::new();
    let opts = Options {
        module_id: module.module_id,
        version,
        max_loop_iterations: t.max_loop_iterations,
        compile_max_cost: t.compile_max_cost,
        definer_security: d.definer_security,
    };
    let mut compiled = if d.runtime == sprig_logic_compile::Runtime::Javascript {
        // The JavaScript front end: the declaration gives
        // the parameters' types and `RETURNS`.
        sprig_logic_compile::js::compile_with(&d.name, &d.body, &js_signature(d), &env, &opts)?
    } else if d.runtime == sprig_logic_compile::Runtime::Lua {
        // The Lua front end takes the same signature.
        sprig_logic_compile::lua::compile_with(&d.name, &d.body, &js_signature(d), &env, &opts)?
    } else {
        compile(d.runtime, &d.body, &env, &opts)?
    };
    let script = matches!(
        d.runtime,
        sprig_logic_compile::Runtime::Javascript | sprig_logic_compile::Runtime::Lua
    );
    if script && !compiled.compilable() {
        // The declaration gives the signature (parameters, `RETURNS`);
        // code with a compiled form records its source's (every event it
        // can raise).
        compiled.ir = Some(script_function(d));
    }
    let placed = placement::place(&compiled, d.tier)?;
    if d.runtime == sprig_logic_compile::Runtime::Kirun {
        engine_check(d).await?;
    }
    if script {
        script_check(d)?;
    }
    let computed_notes = match (&previous, &compiled.ir) {
        (Some(prev), Some(f)) if d.kind == Kind::Function => {
            computed_dependents(t.catalog, &store, prev, f, at.engine_columns.as_deref()).await?
        }
        _ => Vec::new(),
    };
    // A staged rollout: the active version stays for most
    // callers; it must take the same parameters, in the same language,
    // with the same rights, so every caller can be given either.
    let mut rollout_notes = computed_notes;
    let stage = match (d.rollout, &previous) {
        (Some(spec), Some(prev))
            if matches!(d.kind, Kind::Function | Kind::Procedure)
                && prev.active_version.is_some_and(|a| a != version) =>
        {
            let active = prev.active_version.unwrap_or_default();
            let blocked = |why: String| {
                SprigError::new(
                    SprigCode::LogicRolloutBlocked,
                    format!(
                        "{}: a staged rollout {why}; deploy without SPRIG_ROLLOUT to switch at once",
                        d.name
                    ),
                )
            };
            if prev.runtime != d.runtime.as_str() {
                return Err(blocked(format!(
                    "keeps the language ({} now)",
                    prev.runtime
                )));
            }
            if (prev.security == "definer") != d.definer_security {
                return Err(blocked(format!(
                    "keeps SQL SECURITY ({} now)",
                    prev.security.to_ascii_uppercase()
                )));
            }
            let versions = store.versions(t.catalog, module.module_id).await?;
            let av = versions
                .iter()
                .find(|v| v.version == active)
                .cloned()
                .ok_or_else(|| blocked(format!("needs the active version {active}")))?;
            let mut spec = spec;
            if spec.by == crate::rollout::RolloutBy::Key(None) {
                // `BY KEY p`: the pick reads argument p, a whole number
                // or text.
                let name = d.rollout_key.clone().unwrap_or_default();
                let at = compiled.ir.as_ref().and_then(|f| {
                    f.params
                        .iter()
                        .position(|p| p.name.eq_ignore_ascii_case(&name))
                        .map(|i| (i, f.params[i].ty))
                });
                match at {
                    Some((
                        i,
                        sprig_logic_compile::ir::Ty::Int | sprig_logic_compile::ir::Ty::Str,
                    )) => {
                        spec.by = crate::rollout::RolloutBy::Key(u16::try_from(i).ok());
                    }
                    Some(_) => {
                        return Err(blocked(format!(
                            "by key reads a whole-number or text parameter ({name} isn't)"
                        )));
                    }
                    None => {
                        return Err(blocked(format!("by key needs a parameter {name}")));
                    }
                }
            }
            if let Some(f) = &compiled.ir {
                let active_f = crate::rollout::function_of(&d.name, &av.signature);
                if !crate::rollout::same_params(&active_f, f) {
                    return Err(SprigError::new(
                        SprigCode::LogicRolloutBlocked,
                        format!(
                            "{}: a staged rollout keeps the parameters (version {} takes ({})); \
                             deploy without SPRIG_ROLLOUT to switch at once",
                            d.name,
                            av.version,
                            active_f
                                .params
                                .iter()
                                .map(|p| format!("{} {}", p.name, p.ty.name()))
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    ));
                }
            }
            // `BY TENANT` is decided here: one tenant, one pick.
            if spec.by == crate::rollout::RolloutBy::Tenant {
                let cand = crate::rollout::picks_candidate(spec, "", at.tenant, module.module_id);
                rollout_notes.push(format!(
                    "this tenant gets version {} (rollout by tenant at {}%)",
                    if cand { version } else { av.version },
                    spec.pct
                ));
            }
            Some((spec, av))
        }
        (Some(_), _) => {
            rollout_notes.push(format!(
                "SPRIG_ROLLOUT ignored: {} has no other active version, so this one is active at once",
                d.name
            ));
            None
        }
        (None, _) => None,
    };
    if store
        .module(t.catalog, t.db_id, kind, &d.name)
        .await?
        .is_none()
    {
        store
            .create_module(t.catalog, &module, t.catalog_version)
            .await?;
    } else {
        store
            .update_options(t.catalog, &module, t.catalog_version)
            .await?;
    }
    let mut signature = compiled.ir.as_ref().map_or(serde_json::Value::Null, |f| {
        serde_json::json!({
            "params": f.params.iter().map(|p| serde_json::json!({"name": p.name, "type": p.ty.name()})).collect::<Vec<_>>(),
            "events": f.events.iter().map(|e| serde_json::json!({
                "name": e.name,
                "fields": e.fields.iter().map(|(n, t)| serde_json::json!({"name": n, "type": t.name()})).collect::<Vec<_>>(),
            })).collect::<Vec<_>>(),
        })
    });
    if script {
        // The declared SQL types, so a rollback rebuilds the same signature.
        if let Some(ps) = signature["params"].as_array_mut() {
            for (p, dp) in ps.iter_mut().zip(&d.params) {
                p["sql"] = serde_json::Value::String(dp.ty.clone());
            }
        }
        signature["scalar"] = serde_json::Value::Bool(d.returns.is_some());
        if let Some(r) = &d.returns {
            signature["returns"] = serde_json::Value::String(r.clone());
        }
    }
    // `DETERMINISTIC` is recorded with the version, so a sink
    // with `EXACTLY ONCE` can check its `TRANSFORM`.
    if d.deterministic {
        if !signature.is_object() {
            signature = serde_json::json!({});
        }
        signature["deterministic"] = serde_json::Value::Bool(true);
    }
    if at.version.is_none() {
        store
            .add_version(
                t.catalog,
                module.module_id,
                version,
                &NewVersion {
                    source: &d.body,
                    signature,
                    catalog_version: t.catalog_version,
                    tier: placed.tier.as_str(),
                    placement: serde_json::to_value(&placed).unwrap_or_default(),
                    plsql: None,
                    created_by: t.user_id,
                },
            )
            .await?;
    }
    let staged = stage.as_ref().map(|(spec, _)| *spec);
    if let Some((spec, av)) = &stage {
        crate::rollout::put(t.catalog, module.module_id, av.version, version, *spec).await?;
        rollout_notes.push(format!(
            "version {version} is the candidate for {}% of callers (by {}); version {} answers the rest. \
             ALTER {} {} ROLLOUT TO n | PROMOTE | ABORT",
            spec.pct,
            spec.by.as_str(),
            av.version,
            kind.to_ascii_uppercase(),
            d.name
        ));
    } else {
        store
            .activate(t.catalog, module.module_id, version, t.catalog_version)
            .await?;
        if matches!(d.kind, Kind::Function | Kind::Procedure)
            && let Some(r) = crate::rollout::clear(t.catalog, module.module_id).await?
        {
            rollout_notes.push(format!(
                "the rollout of version {} ended; version {version} is active",
                r.candidate_version
            ));
        }
    }
    store
        .set_exposure(t.catalog, module.module_id, &d.exposure)
        .await?;
    tracing::info!(
        module = module.module_id,
        version,
        tier = placed.tier.as_str(),
        name = %d.name,
        staged = staged.map(|s| s.pct),
        "logic version deployed"
    );
    Ok(Outcome {
        module_id: module.module_id,
        version,
        placement: placed,
        staged,
        rollout_notes,
    })
}

use crate::declare::Kind;
use crate::enforce::{self, Enforcement};

/// A refusal of what the logic layer doesn't support (39862).
fn unsupported(m: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::LogicUnsupported, m)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use sprig_logic_compile::ir::Ty;

    /// The signature `deploy_at` records for
    /// `net(price DOUBLE, stock INT) RETURNS DOUBLE` in JavaScript.
    fn net_sig() -> serde_json::Value {
        serde_json::json!({
            "params": [
                {"name": "price", "type": "f64", "sql": "double"},
                {"name": "stock", "type": "i64", "sql": "int"}
            ],
            "events": [{"name": "output", "fields": [{"name": "value", "type": "f64"}]}],
            "scalar": true,
            "returns": "double"
        })
    }

    fn call(sql: &str) -> enforce::ComputedCall {
        enforce::parse_computed(sql).unwrap()
    }

    #[test]
    fn javascript_signatures_come_from_the_version() {
        let s = js_signature_of(&net_sig());
        assert_eq!(
            s.params,
            [
                ("price".to_owned(), Ty::Float),
                ("stock".to_owned(), Ty::Int)
            ]
        );
        assert_eq!(s.returns, Some(Ty::Float));
        // Recorded before `returns` was: `scalar` and the output's field.
        let mut old = net_sig();
        old.as_object_mut().unwrap().remove("returns");
        old["params"][1].as_object_mut().unwrap().remove("sql");
        let s = js_signature_of(&old);
        assert_eq!(s.params[1].1, Ty::Int);
        assert_eq!(s.returns, Some(Ty::Float));
    }

    #[test]
    fn a_javascript_function_makes_a_computed_column() {
        let c = call("ALTER TABLE products ADD COLUMN c DOUBLE AS (net(price, stock)) STORED");
        let body = "export default function (price, stock) { return price * stock; }";
        let expr = computed_column("net", "javascript", body, &net_sig(), &c).unwrap();
        assert!(
            expr.contains("(price)") && expr.contains("(stock)"),
            "{expr}"
        );
        // Every JavaScript function used to be 39862 here.
        let wrong = call("ALTER TABLE products ADD COLUMN c DOUBLE AS (net(price)) VIRTUAL");
        let e = computed_column("net", "javascript", body, &net_sig(), &wrong).unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::LogicSignatureMismatch));
    }

    #[test]
    fn javascript_helpers_make_a_computed_column_and_try_does_not() {
        let c = call("ALTER TABLE products ADD COLUMN c DOUBLE AS (net(price, stock)) STORED");
        // An arrow helper and a helper with several returns: one CASE.
        let body = "const tax = (x) => x * 0.2;
            function gross(a) { if (a > 100) return a * 0.95; return a; }
            return gross(price * stock) + tax(price * stock);";
        let expr = computed_column("net", "javascript", body, &net_sig(), &c).unwrap();
        assert!(expr.contains("CASE") && expr.contains("(price)"), "{expr}");
        // `try` and loops have no expression form: 39862 with the reason.
        for (body, why) in [
            (
                "try { return price * stock; } catch (e) { return 0; }",
                "try/catch",
            ),
            (
                "let n = 0; do { n++; } while (n < stock); return n * price;",
                "a loop",
            ),
        ] {
            let e = computed_column("net", "javascript", body, &net_sig(), &c).unwrap_err();
            assert_eq!(e.code(), Some(SprigCode::LogicUnsupported), "{body}");
            assert!(e.message.contains(why), "{}", e.message);
        }
    }

    #[test]
    fn nondeterministic_code_makes_no_computed_column() {
        for (stored, sql) in [
            (
                true,
                "ALTER TABLE p ADD COLUMN c DOUBLE AS (net(price, stock)) STORED",
            ),
            (
                false,
                "ALTER TABLE p ADD COLUMN c DOUBLE AS (net(price, stock)) VIRTUAL",
            ),
        ] {
            let c = call(sql);
            assert_eq!(c.stored, stored);
            for body in [
                "return price * stock * Math.random();",
                "return Date.now() + price;",
            ] {
                let e = computed_column("net", "javascript", body, &net_sig(), &c).unwrap_err();
                assert_eq!(e.code(), Some(SprigCode::LogicUnsupported), "{body}");
                assert!(e.message.contains("js.nondeterministic"), "{}", e.message);
            }
        }
        // Lua: arithmetic on a NULL argument (sprig.null) is Lua's error,
        // which a generated column can't raise; tested first, it computes.
        let c = call("ALTER TABLE p ADD COLUMN c DOUBLE AS (net(price, stock))");
        let e = computed_column("net", "lua", "return price * stock", &net_sig(), &c).unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::LogicUnsupported), "{}", e.message);
        assert!(e.message.contains("39865"), "{}", e.message);
        let expr = computed_column(
            "net",
            "lua",
            "if price == sprig.null or stock == sprig.null then return nil end
             return price * stock * 2",
            &net_sig(),
            &c,
        )
        .unwrap();
        assert!(expr.contains("(price)") && expr.contains("CASE"), "{expr}");
        let e = computed_column("net", "lua", "return math.random() * price", &net_sig(), &c)
            .unwrap_err();
        assert!(e.message.contains("lua.nondeterministic"), "{}", e.message);
    }

    fn sales() -> StaticColumns {
        StaticColumns::new().table(
            "sales",
            &[("id", Ty::Int), ("qty", Ty::Int), ("status", Ty::Str)],
        )
    }

    #[test]
    fn javascript_validations_bind_the_row() {
        let opts = Options::default();
        // One message from the new row only: a CHECK.
        let d = crate::declare::parse(
            "CREATE VALIDATION qty_ok ON sales FOR INSERT, UPDATE LANGUAGE javascript AS $$
             export default function (row) { if (row.qty <= 0) sprig.reject('qty must be positive'); }
             $$",
        )
        .unwrap();
        let c = compile_bound(&d, "sales", &sales(), &opts).unwrap();
        assert!(c.compilable(), "{:?}", c.analysis.reasons);
        let f = c.ir.as_ref().unwrap();
        let bound = enforce::bind_row(f, "sales", &sales()).unwrap();
        let (en, _) = enforce::plan_validation(f, &bound, &d.events, 7, 1);
        match en {
            Enforcement::Check { message, expr, .. } => {
                assert_eq!(message, "qty must be positive");
                assert!(expr.contains("`qty`"), "{expr}");
            }
            Enforcement::Triggers => panic!("not a CHECK"),
        }
        // Reading old: BEFORE triggers with NEW, OLD and the operation.
        let d = crate::declare::parse(
            "CREATE VALIDATION grows ON sales FOR UPDATE LANGUAGE javascript AS $$
             if (old !== null && old.qty > row.qty) sprig.reject(`qty ${old.qty} can't fall to ${row.qty}`);
             $$",
        )
        .unwrap();
        let c = compile_bound(&d, "sales", &sales(), &opts).unwrap();
        assert!(c.compilable(), "{:?}", c.analysis.reasons);
        let f = c.ir.as_ref().unwrap();
        let bound = enforce::bind_row(f, "sales", &sales()).unwrap();
        assert!(matches!(
            enforce::plan_validation(f, &bound, &d.events, 7, 1).0,
            Enforcement::Triggers
        ));
        // An after-commit trigger, and Lua's refusal.
        let d = crate::declare::parse(
            "CREATE TRIGGER audit AFTER COMMIT ON sales FOR INSERT, DELETE LANGUAGE javascript AS $$
             export default function (row, op) {
               db.exec('INSERT INTO sales (id, qty, status) VALUES (?, ?, ?)', [row.id + 1000, row.qty, op]);
             }
             $$",
        )
        .unwrap();
        let c = compile_bound(&d, "sales", &sales(), &opts).unwrap();
        assert!(c.compilable(), "{:?}", c.analysis.reasons);
        let names: Vec<&str> =
            c.ir.as_ref()
                .unwrap()
                .params
                .iter()
                .map(|p| p.name.as_str())
                .collect();
        assert_eq!(names, ["id", "qty", "op"]);
        let mut d = d;
        d.runtime = sprig_logic_compile::Runtime::Lua;
        let c = compile_bound(&d, "sales", &sales(), &opts).unwrap();
        assert!(!c.compilable());
        // Lua sees the row through `ctx`, as its test runs give it.
        d.body = "if ctx.old ~= sprig.null and ctx.old.qty ~= sprig.null
                     and ctx.row.qty ~= sprig.null and ctx.row.qty < ctx.old.qty then
                    sprig.reject('qty went down')
                  end"
        .to_owned();
        let c = compile_bound(&d, "sales", &sales(), &opts).unwrap();
        assert!(c.compilable(), "{:?}", c.analysis.reasons);
        let names: Vec<&str> =
            c.ir.as_ref()
                .unwrap()
                .params
                .iter()
                .map(|p| p.name.as_str())
                .collect();
        assert_eq!(names, ["old_qty", "qty", "op"]);
    }

    #[test]
    fn javascript_try_helpers_and_do_while_in_validations_and_triggers() {
        let opts = Options::default();
        // A helper with several returns over the new row only: still a
        // CHECK with one message.
        let d = crate::declare::parse(
            "CREATE VALIDATION qty_cap ON sales FOR INSERT, UPDATE LANGUAGE javascript AS $$
             function cap(status) { if (status === 'bulk') return 1000; return 10; }
             export default function (row) { if (row.qty > cap(row.status)) sprig.reject('too many'); }
             $$",
        )
        .unwrap();
        let c = compile_bound(&d, "sales", &sales(), &opts).unwrap();
        assert!(c.compilable(), "{:?}", c.analysis.reasons);
        let f = c.ir.as_ref().unwrap();
        let bound = enforce::bind_row(f, "sales", &sales()).unwrap();
        assert!(matches!(
            enforce::plan_validation(f, &bound, &d.events, 7, 1).0,
            Enforcement::Check { .. }
        ));
        // `try`, `finally` and `do`: BEFORE triggers calling the routine.
        let d = crate::declare::parse(
            "CREATE VALIDATION steps ON sales FOR INSERT, UPDATE LANGUAGE javascript AS $$
             export default function (row, old) {
               let n = 0;
               do { n++; } while (n < row.qty && n < 5);
               try {
                 if (old !== null && old.qty > row.qty) throw new Error('falls');
               } catch (e) {
                 sprig.reject(`qty ${e.message} after ${n} steps`);
               } finally {
                 n = 0;
               }
             }
             $$",
        )
        .unwrap();
        let c = compile_bound(&d, "sales", &sales(), &opts).unwrap();
        assert!(c.compilable(), "{:?}", c.analysis.reasons);
        let f = c.ir.as_ref().unwrap();
        let bound = enforce::bind_row(f, "sales", &sales()).unwrap();
        assert!(matches!(
            enforce::plan_validation(f, &bound, &d.events, 7, 1).0,
            Enforcement::Triggers
        ));
        // An after-commit trigger catching a duplicate key.
        let d = crate::declare::parse(
            "CREATE TRIGGER copy AFTER COMMIT ON sales FOR INSERT LANGUAGE javascript AS $$
             export default function (row) {
               const twice = (q) => q * 2;
               try {
                 db.exec('INSERT INTO sales (id, qty, status) VALUES (?, ?, ?)', [row.id + 1000, twice(row.qty), 'copy']);
               } catch {
                 db.exec('UPDATE sales SET qty = qty + 1 WHERE id = ?', [row.id + 1000]);
               }
             }
             $$",
        )
        .unwrap();
        let c = compile_bound(&d, "sales", &sales(), &opts).unwrap();
        assert!(c.compilable(), "{:?}", c.analysis.reasons);
    }
}
