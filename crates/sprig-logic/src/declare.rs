//! The declaration surface of functions and procedures:
//!
//! ```text
//! CREATE [OR REPLACE] {FUNCTION | PROCEDURE} [db.]name [(params)] [RETURNS type]
//!   LANGUAGE {kirun | javascript}
//!   [SQL SECURITY {INVOKER | DEFINER}] [[NOT] DETERMINISTIC]
//!   [EXPOSE (sql, http, ...)] [WITH (SPRIG_TIER = 'auto' | 'mariadb' | 'engine')]
//!   [COMMENT 'text']
//! AS {'text' | "text" | $$ text $$}
//! ```
//!
//! Clauses may come in any order before `AS`. A KIRun procedure's
//! signature comes from its definition, so its parameter list is ignored.
//! Code runs on the engine tier: `SPRIG_TIER = 'mariadb'` still parses,
//! and every deploy refuses it with 39868 ([`TierPref::refuse_mariadb`]).
//! `LANGUAGE sql` (or no `LANGUAGE`) is ordinary DDL and not parsed here.

use serde::Serialize;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_logic_compile::Runtime;

/// What a declaration declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    /// `CREATE FUNCTION`.
    Function,
    /// `CREATE PROCEDURE`.
    Procedure,
    /// `CREATE VALIDATION v ON t FOR INSERT, UPDATE`.
    Validation,
    /// `CREATE TRIGGER g AFTER COMMIT ON t FOR ...`.
    Trigger,
    /// `CREATE SCHEDULE s CRON '...' DO CALL p(...)`.
    Schedule,
}

impl Kind {
    /// The catalog's text.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Kind::Function => "function",
            Kind::Procedure => "procedure",
            Kind::Validation => "validation",
            Kind::Trigger => "trigger",
            Kind::Schedule => "schedule",
        }
    }

    /// Whether code of this kind always runs with its definer's rights.
    #[must_use]
    pub const fn definer_only(self) -> bool {
        matches!(self, Kind::Validation | Kind::Trigger | Kind::Schedule)
    }
}

/// A table a validation or trigger is bound to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableRef {
    /// The database, if the name was qualified.
    pub db: Option<String>,
    /// The table.
    pub name: String,
}

/// What a trigger `ON STREAM` or `ON QUEUE` reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKind {
    /// An event stream: every record, in each partition's
    /// order, with the trigger's own consumer group.
    Stream,
    /// A queue: the trigger is one more competing consumer.
    Queue,
}

impl SourceKind {
    /// The catalog's text.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            SourceKind::Stream => "stream",
            SourceKind::Queue => "queue",
        }
    }
}

/// `ON STREAM [db.]s` or `ON QUEUE [db.]q`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MessageSource {
    /// Stream or queue.
    pub kind: SourceKind,
    /// The stream's database, or the queue's vhost database, if named.
    pub db: Option<String>,
    /// The stream or queue.
    pub name: String,
    /// `ON STREAM s FAN IN`: `s` is an
    /// inherited stream's definition, and the trigger reads every member's
    /// instance below its tenant.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub fan_in: bool,
}

/// `CREATE SCHEDULE`'s clauses.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ScheduleSpec {
    /// The cron text (five fields).
    pub cron: String,
    /// `TIME ZONE`, IANA name; `UTC` by default.
    pub time_zone: String,
    /// `OVERLAP SKIP` (default) or `OVERLAP QUEUE`.
    pub queue_one: bool,
    /// The procedure it calls.
    pub target: TableRef,
    /// The call's arguments, as JSON values.
    pub args: Vec<serde_json::Value>,
}

/// `SPRIG_TIER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TierPref {
    /// Placement decides (the engine tier).
    Auto,
    /// The MariaDB tier, which was removed: always refused (39868).
    Mariadb,
    /// Always the engine tier.
    Engine,
}

impl TierPref {
    /// The catalog's text.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            TierPref::Auto => "auto",
            TierPref::Mariadb => "mariadb",
            TierPref::Engine => "engine",
        }
    }

    /// 39868 for `SPRIG_TIER = 'mariadb'`: the MariaDB tier was removed.
    /// Every other preference runs on the engine tier.
    ///
    /// # Errors
    /// 39868 for [`TierPref::Mariadb`].
    pub fn refuse_mariadb(self) -> Result<()> {
        if self == TierPref::Mariadb {
            return Err(SprigError::new(
                SprigCode::LogicTierUnavailable,
                "SPRIG_TIER = 'mariadb': the MariaDB tier was removed; code runs on the engine tier",
            ));
        }
        Ok(())
    }
}

/// A parsed declaration.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Declaration {
    /// Function or procedure.
    pub kind: Kind,
    /// `OR REPLACE` was given.
    pub or_replace: bool,
    /// The database, if the name was qualified.
    pub db: Option<String>,
    /// The name.
    pub name: String,
    /// The language.
    pub runtime: Runtime,
    /// `SQL SECURITY DEFINER`.
    pub definer_security: bool,
    /// `DETERMINISTIC`.
    pub deterministic: bool,
    /// `EXPOSE (...)`, lower case; `["sql"]` by default.
    pub exposure: Vec<String>,
    /// `SPRIG_TIER`.
    pub tier: TierPref,
    /// The body.
    pub body: String,
    /// Validations and triggers: the table.
    pub table: Option<TableRef>,
    /// Triggers on streams and queues: what they read. `table` is then
    /// `None`.
    pub source: Option<MessageSource>,
    /// Validations and triggers: `insert`, `update`, `delete`.
    pub events: Vec<String>,
    /// Triggers: `FOR UPDATE OF (c, ...)`, fire only when these changed.
    pub when_fields: Vec<String>,
    /// Schedules.
    pub schedule: Option<ScheduleSpec>,
    /// Functions and procedures: the declared parameters, in order. A
    /// KIRun definition's own parameters win; JavaScript and Lua
    /// functions take theirs from here.
    pub params: Vec<Param>,
    /// Functions: the `RETURNS` type's text, lower case (`double`,
    /// `decimal(12,2)`).
    pub returns: Option<String>,
    /// Functions and procedures: `WITH (SPRIG_ROLLOUT = n [,
    /// SPRIG_ROLLOUT_BY = 'user' | 'tenant'])`, a staged rollout
    /// ([`crate::rollout`]): the new version is the candidate
    /// for n% of callers.
    pub rollout: Option<crate::rollout::RolloutSpec>,
    /// `SPRIG_ROLLOUT_BY = 'key:<parameter>'`: the parameter, lower case
    /// (the deploy finds its position).
    pub rollout_key: Option<String>,
}

/// One declared parameter: `[IN] name type`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Param {
    /// The name.
    pub name: String,
    /// The type's text, lower case (`bigint`, `varchar(64)`).
    pub ty: String,
}

impl Param {
    /// The engine's type for the SQL type `ty`.
    #[must_use]
    pub fn ir_ty(ty: &str) -> sprig_logic_compile::ir::Ty {
        use sprig_logic_compile::ir::Ty;
        let t = ty.trim().to_ascii_lowercase();
        let word: String = t.chars().take_while(char::is_ascii_alphabetic).collect();
        match word.as_str() {
            "bool" | "boolean" => Ty::Bool,
            "tinyint" if t.starts_with("tinyint(1)") => Ty::Bool,
            "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "year"
            | "serial" => Ty::Int,
            "decimal" | "dec" | "numeric" | "fixed" | "float" | "double" | "real" => Ty::Float,
            "json" => Ty::Json,
            _ => Ty::Str,
        }
    }
}

fn syntax(m: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::LogicSyntax, m)
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Word(String),
    /// A quoted name.
    Name(String),
    Str(String),
    Punct(char),
    Body(String),
}

fn lex(src: &str) -> Result<Vec<Tok>> {
    let mut out = Vec::new();
    let cs: Vec<char> = src.chars().collect();
    let mut i = 0;
    while i < cs.len() {
        let c = cs[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c == '-' && cs.get(i + 1) == Some(&'-') {
            while i < cs.len() && cs[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if c == '/' && cs.get(i + 1) == Some(&'*') {
            i += 2;
            while i + 1 < cs.len() && !(cs[i] == '*' && cs[i + 1] == '/') {
                i += 1;
            }
            i += 2;
            continue;
        }
        if c == '$' && cs.get(i + 1) == Some(&'$') {
            let start = i + 2;
            let mut j = start;
            while j + 1 < cs.len() && !(cs[j] == '$' && cs[j + 1] == '$') {
                j += 1;
            }
            if j + 1 >= cs.len() {
                return Err(syntax("unterminated $$ body"));
            }
            out.push(Tok::Body(cs[start..j].iter().collect()));
            i = j + 2;
            continue;
        }
        if c == '\'' || c == '"' || c == '`' {
            let q = c;
            let mut s = String::new();
            i += 1;
            loop {
                let Some(&ch) = cs.get(i) else {
                    return Err(syntax("unterminated quoted text"));
                };
                i += 1;
                if ch == q {
                    if cs.get(i) == Some(&q) {
                        s.push(q);
                        i += 1;
                        continue;
                    }
                    break;
                }
                if ch == '\\' && q != '`' {
                    let Some(&e) = cs.get(i) else {
                        return Err(syntax("unterminated quoted text"));
                    };
                    i += 1;
                    s.push(match e {
                        'n' => '\n',
                        't' => '\t',
                        'r' => '\r',
                        '0' => '\0',
                        other => other,
                    });
                    continue;
                }
                s.push(ch);
            }
            out.push(if q == '`' { Tok::Name(s) } else { Tok::Str(s) });
            continue;
        }
        if c.is_alphanumeric() || c == '_' {
            let start = i;
            while i < cs.len() && (cs[i].is_alphanumeric() || cs[i] == '_' || cs[i] == '$') {
                i += 1;
            }
            out.push(Tok::Word(cs[start..i].iter().collect()));
            continue;
        }
        out.push(Tok::Punct(c));
        i += 1;
    }
    Ok(out)
}

fn is_kw(t: Option<&Tok>, kw: &str) -> bool {
    matches!(t, Some(Tok::Word(w)) if w.eq_ignore_ascii_case(kw))
}

/// Whether `sql` is a logic declaration, cheaply, without full parsing:
/// `CREATE [OR REPLACE] FUNCTION | PROCEDURE ... LANGUAGE kirun |
/// javascript`, `CREATE [OR REPLACE] VALIDATION`, `CREATE [OR REPLACE]
/// TRIGGER ... AFTER COMMIT` or `CREATE [OR REPLACE] SCHEDULE`.
#[must_use]
pub fn is_declaration(sql: &str) -> bool {
    let head: String = sql
        .chars()
        .take(4096)
        .collect::<String>()
        .to_ascii_lowercase();
    let t = head.trim_start();
    // `ALTER FUNCTION f ROLLBACK [TO VERSION n]`.
    if crate::rollback::is_rollback(t) {
        return true;
    }
    if !t.starts_with("create") {
        return false;
    }
    let words: Vec<&str> = t
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|w| !w.is_empty())
        .collect();
    let kind = match words.get(1) {
        Some(&"or") if words.get(2) == Some(&"replace") => words.get(3),
        w => w,
    };
    match kind {
        Some(&"validation" | &"schedule") => true,
        Some(&"trigger") => words
            .windows(2)
            .any(|w| w == ["after", "commit"] || w == ["on", "stream"] || w == ["on", "queue"]),
        Some(&"function" | &"procedure") => words
            .windows(2)
            .any(|w| w[0] == "language" && matches!(w[1], "kirun" | "javascript" | "js" | "lua")),
        _ => false,
    }
}

struct P {
    toks: Vec<Tok>,
    i: usize,
}

impl P {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.i)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.i).cloned();
        self.i += 1;
        t
    }

    fn kw(&self, kw: &str) -> bool {
        is_kw(self.peek(), kw)
    }

    fn eat(&mut self, kw: &str) -> bool {
        if self.kw(kw) {
            self.i += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, kw: &str) -> Result<()> {
        if self.eat(kw) {
            Ok(())
        } else {
            Err(syntax(format!("expected {}", kw.to_ascii_uppercase())))
        }
    }

    fn punct(&mut self, c: char) -> bool {
        if self.peek() == Some(&Tok::Punct(c)) {
            self.i += 1;
            true
        } else {
            false
        }
    }

    fn ident(&mut self) -> Result<String> {
        match self.next() {
            Some(Tok::Word(w) | Tok::Name(w)) => Ok(w),
            _ => Err(syntax("expected a name")),
        }
    }

    /// `[db.]name`.
    fn qualified(&mut self) -> Result<TableRef> {
        let first = self.ident()?;
        if self.punct('.') {
            Ok(TableRef {
                db: Some(first),
                name: self.ident()?,
            })
        } else {
            Ok(TableRef {
                db: None,
                name: first,
            })
        }
    }

    /// `(a, b, ...)` of names.
    fn name_list(&mut self) -> Result<Vec<String>> {
        if !self.punct('(') {
            return Err(syntax("expected ("));
        }
        let mut out = Vec::new();
        loop {
            out.push(self.ident()?);
            if self.punct(')') {
                return Ok(out);
            }
            if !self.punct(',') {
                return Err(syntax("expected , or )"));
            }
        }
    }

    /// `FOR INSERT, UPDATE [OF (c, ...)], DELETE`.
    fn events(&mut self, allow_delete: bool, allow_of: bool) -> Result<(Vec<String>, Vec<String>)> {
        self.expect("for")?;
        let mut events = Vec::new();
        let mut when = Vec::new();
        loop {
            let ev = match self.next() {
                Some(Tok::Word(w)) => w.to_ascii_lowercase(),
                _ => return Err(syntax("expected INSERT, UPDATE or DELETE")),
            };
            match ev.as_str() {
                "insert" | "update" => {}
                "delete" if allow_delete => {}
                _ => {
                    return Err(syntax(format!(
                        "FOR takes INSERT, UPDATE{}",
                        if allow_delete { " or DELETE" } else { "" }
                    )));
                }
            }
            if ev == "update" && allow_of && self.eat("of") {
                when = self.name_list()?;
            }
            if !events.contains(&ev) {
                events.push(ev);
            }
            if !self.punct(',') {
                return Ok((events, when));
            }
        }
    }

    /// One literal argument of `DO CALL p(...)`.
    fn literal(&mut self) -> Result<serde_json::Value> {
        let neg = self.punct('-');
        match self.next() {
            Some(Tok::Str(s)) if !neg => Ok(serde_json::Value::String(s)),
            Some(Tok::Word(w)) => {
                let l = w.to_ascii_lowercase();
                match l.as_str() {
                    "null" if !neg => Ok(serde_json::Value::Null),
                    "true" if !neg => Ok(serde_json::Value::Bool(true)),
                    "false" if !neg => Ok(serde_json::Value::Bool(false)),
                    _ => {
                        // A number; `1.5` lexes as `1`, `.`, `5`.
                        let mut text = if neg { format!("-{w}") } else { w };
                        if self.peek() == Some(&Tok::Punct('.')) {
                            self.i += 1;
                            if let Some(Tok::Word(f)) = self.next() {
                                text = format!("{text}.{f}");
                            }
                        }
                        if let Ok(i) = text.parse::<i64>() {
                            Ok(serde_json::Value::from(i))
                        } else if let Ok(f) = text.parse::<f64>() {
                            Ok(serde_json::Value::from(f))
                        } else {
                            Err(syntax(format!("CALL takes constant arguments, not {text}")))
                        }
                    }
                }
            }
            _ => Err(syntax("CALL takes constant arguments")),
        }
    }

    fn string(&mut self, what: &str) -> Result<String> {
        match self.next() {
            Some(Tok::Str(s)) => Ok(s),
            _ => Err(syntax(format!("{what} takes a string"))),
        }
    }
}

/// One parameter's tokens: `[IN] name type ...`.
fn param(toks: Vec<Tok>) -> Result<Param> {
    let mut it = toks.into_iter().peekable();
    if let Some(Tok::Word(w)) = it.peek() {
        match w.to_ascii_lowercase().as_str() {
            "in" => {
                it.next();
            }
            "out" | "inout" => {
                return Err(syntax(
                    "logic functions take IN parameters only; return values instead of OUT",
                ));
            }
            _ => {}
        }
    }
    let Some(Tok::Word(name) | Tok::Name(name)) = it.next() else {
        return Err(syntax("expected a parameter name"));
    };
    let mut ty = String::new();
    for t in it {
        match t {
            Tok::Word(w) => {
                if !ty.is_empty() && !ty.ends_with('(') && !ty.ends_with(',') {
                    ty.push(' ');
                }
                ty.push_str(&w.to_ascii_lowercase());
            }
            Tok::Punct(c) => ty.push(c),
            Tok::Str(s) | Tok::Name(s) => {
                ty.push(' ');
                ty.push_str(&s);
            }
            Tok::Body(_) => return Err(syntax("unexpected $$ in a parameter")),
        }
    }
    if ty.is_empty() {
        return Err(syntax(format!("parameter {name} has no type")));
    }
    Ok(Param { name, ty })
}

/// Parses a declaration.
///
/// # Errors
/// 39861 for text that is not a declaration of this form.
pub fn parse(sql: &str) -> Result<Declaration> {
    let mut p = P {
        toks: lex(sql.trim().trim_end_matches(';'))?,
        i: 0,
    };
    if !p.eat("create") {
        return Err(syntax("a declaration starts with CREATE"));
    }
    let or_replace = if p.kw("or") {
        p.i += 1;
        p.expect("replace")?;
        true
    } else {
        false
    };
    let kind = match p.next() {
        Some(Tok::Word(w)) => match w.to_ascii_lowercase().as_str() {
            "function" => Kind::Function,
            "procedure" => Kind::Procedure,
            "validation" => Kind::Validation,
            "trigger" => Kind::Trigger,
            "schedule" => Kind::Schedule,
            _ => {
                return Err(syntax(
                    "expected FUNCTION, PROCEDURE, VALIDATION, TRIGGER or SCHEDULE \
                     (DEFINER= isn't allowed here)",
                ));
            }
        },
        _ => return Err(syntax("expected FUNCTION or PROCEDURE")),
    };
    let named = p.qualified()?;
    if named.name.is_empty() || named.name.chars().count() > 64 {
        return Err(syntax("a routine name has 1 to 64 characters"));
    }
    let mut d = Declaration {
        kind,
        or_replace,
        db: named.db,
        name: named.name,
        runtime: Runtime::Sql,
        definer_security: kind.definer_only(),
        deterministic: false,
        exposure: vec!["sql".to_owned()],
        tier: TierPref::Auto,
        body: String::new(),
        table: None,
        source: None,
        events: Vec::new(),
        when_fields: Vec::new(),
        schedule: None,
        params: Vec::new(),
        returns: None,
        rollout: None,
        rollout_key: None,
    };
    // `SPRIG_ROLLOUT_BY = 'user' | 'tenant'` was given.
    let mut by_caller = false;
    match kind {
        Kind::Function | Kind::Procedure => {
            // The parameter list: `[IN] name type`, split at top-level
            // commas (KIRun takes its parameters from the definition).
            if p.peek() == Some(&Tok::Punct('(')) {
                let mut depth = 0;
                let mut cur: Vec<Tok> = Vec::new();
                let mut parts: Vec<Vec<Tok>> = Vec::new();
                loop {
                    match p.next() {
                        Some(Tok::Punct('(')) => {
                            depth += 1;
                            if depth > 1 {
                                cur.push(Tok::Punct('('));
                            }
                        }
                        Some(Tok::Punct(')')) => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                            cur.push(Tok::Punct(')'));
                        }
                        Some(Tok::Punct(',')) if depth == 1 => parts.push(std::mem::take(&mut cur)),
                        Some(t) => cur.push(t),
                        None => return Err(syntax("unbalanced parameter list")),
                    }
                }
                if !cur.is_empty() {
                    parts.push(cur);
                }
                for part in parts {
                    d.params.push(param(part)?);
                }
            }
        }
        Kind::Validation => {
            p.expect("on")?;
            d.table = Some(p.qualified()?);
            let (ev, _) = p.events(false, false)?;
            d.events = ev;
        }
        Kind::Trigger if p.kw("on") => {
            // `ON STREAM [db.]s` or `ON QUEUE [db.]q`.
            p.i += 1;
            let kind = if p.eat("stream") {
                SourceKind::Stream
            } else if p.eat("queue") {
                SourceKind::Queue
            } else {
                return Err(syntax("expected ON STREAM, ON QUEUE or AFTER COMMIT ON"));
            };
            let r = p.qualified()?;
            if r.name.is_empty() {
                return Err(syntax("a trigger reads a named stream or queue"));
            }
            // `ON STREAM s FAN IN`.
            let mut fan_in = false;
            if p.eat("fan") {
                p.expect("in")?;
                if kind != SourceKind::Stream {
                    return Err(syntax(
                        "FAN IN triggers read streams; a queue's members are read by an AMQP \
                         consumer with x-sprig-fan-in",
                    ));
                }
                fan_in = true;
            }
            d.source = Some(MessageSource {
                kind,
                db: r.db,
                name: r.name,
                fan_in,
            });
        }
        Kind::Trigger => {
            p.expect("after")?;
            p.expect("commit")?;
            p.expect("on")?;
            d.table = Some(p.qualified()?);
            let (ev, when) = p.events(true, true)?;
            d.events = ev;
            d.when_fields = when;
        }
        Kind::Schedule => {
            p.expect("cron")?;
            let cron = p.string("CRON")?;
            let mut time_zone = "UTC".to_owned();
            let mut queue_one = false;
            loop {
                if p.eat("time") {
                    p.expect("zone")?;
                    time_zone = p.string("TIME ZONE")?;
                } else if p.eat("overlap") {
                    queue_one = match p.next() {
                        Some(Tok::Word(w)) if w.eq_ignore_ascii_case("skip") => false,
                        Some(Tok::Word(w)) if w.eq_ignore_ascii_case("queue") => true,
                        _ => return Err(syntax("OVERLAP takes SKIP or QUEUE")),
                    };
                } else {
                    break;
                }
            }
            p.expect("do")?;
            p.expect("call")?;
            let target = p.qualified()?;
            let mut args = Vec::new();
            if p.punct('(') && !p.punct(')') {
                loop {
                    args.push(p.literal()?);
                    if p.punct(')') {
                        break;
                    }
                    if !p.punct(',') {
                        return Err(syntax("expected , or ) in CALL"));
                    }
                }
            }
            if p.peek().is_some() {
                return Err(syntax("text after the CALL"));
            }
            d.runtime = Runtime::Sql;
            d.schedule = Some(ScheduleSpec {
                cron,
                time_zone,
                queue_one,
                target,
                args,
            });
            return Ok(d);
        }
    }
    let mut language = None;
    loop {
        let Some(t) = p.next() else {
            return Err(syntax("expected AS and a body"));
        };
        let Tok::Word(w) = t else {
            return Err(syntax(format!("unexpected {t:?}")));
        };
        match w.to_ascii_lowercase().as_str() {
            "returns" => {
                // A type: a word and an optional (n[, m]).
                let mut ty = match p.next() {
                    Some(Tok::Word(w)) => w.to_ascii_lowercase(),
                    _ => return Err(syntax("RETURNS takes a type")),
                };
                if p.peek() == Some(&Tok::Punct('(')) {
                    loop {
                        match p.next() {
                            Some(Tok::Punct(')')) => {
                                ty.push(')');
                                break;
                            }
                            Some(Tok::Punct(c)) => ty.push(c),
                            Some(Tok::Word(w)) => ty.push_str(&w),
                            Some(_) => {}
                            None => return Err(syntax("unbalanced RETURNS type")),
                        }
                    }
                }
                d.returns = Some(ty);
            }
            "language" => {
                let l = p.ident()?;
                language = Some(
                    sprig_logic_compile::Runtime::parse(&l)
                        .ok_or_else(|| syntax(format!("unknown LANGUAGE {l}")))?,
                );
            }
            "sql" => {
                p.expect("security")?;
                let v = p.ident()?.to_ascii_lowercase();
                d.definer_security = match v.as_str() {
                    "definer" => true,
                    "invoker" if kind.definer_only() => {
                        return Err(syntax(format!(
                            "a {} always runs with its definer's rights",
                            kind.as_str()
                        )));
                    }
                    "invoker" => false,
                    _ => return Err(syntax("SQL SECURITY takes INVOKER or DEFINER")),
                };
            }
            "deterministic" => d.deterministic = true,
            "not" => p.expect("deterministic")?,
            "comment" => {
                p.string("COMMENT")?;
            }
            "expose" => {
                if !p.punct('(') {
                    return Err(syntax("EXPOSE takes a list"));
                }
                let mut list = Vec::new();
                loop {
                    match p.next() {
                        Some(Tok::Word(x)) => {
                            let x = x.to_ascii_lowercase();
                            if !matches!(x.as_str(), "sql" | "http" | "grpc" | "mongo" | "redis") {
                                return Err(syntax(format!("EXPOSE: unknown protocol {x}")));
                            }
                            list.push(x);
                        }
                        Some(Tok::Punct(',')) => {}
                        Some(Tok::Punct(')')) => break,
                        _ => return Err(syntax("EXPOSE: bad list")),
                    }
                }
                d.exposure = list;
            }
            "with" => {
                // `WITH (SPRIG_TIER = ..., SPRIG_ROLLOUT = n, SPRIG_ROLLOUT_BY = ...)`,
                // in any order.
                if !p.punct('(') {
                    return Err(syntax(
                        "expected WITH (SPRIG_TIER = ... | SPRIG_ROLLOUT = n)",
                    ));
                }
                let mut pct: Option<u8> = None;
                let mut by: Option<crate::rollout::RolloutBy> = None;
                loop {
                    let key = p.ident()?.to_ascii_lowercase();
                    if !p.punct('=') {
                        return Err(syntax(format!(
                            "expected {} = ...",
                            key.to_ascii_uppercase()
                        )));
                    }
                    let Some(Tok::Str(val) | Tok::Word(val)) = p.next() else {
                        return Err(syntax(format!(
                            "{} takes a value",
                            key.to_ascii_uppercase()
                        )));
                    };
                    match key.as_str() {
                        "sprig_tier" => {
                            d.tier = match val.to_ascii_lowercase().as_str() {
                                "auto" => TierPref::Auto,
                                "mariadb" => TierPref::Mariadb,
                                "engine" => TierPref::Engine,
                                _ => {
                                    return Err(syntax(
                                        "SPRIG_TIER is 'auto', 'mariadb' or 'engine'",
                                    ));
                                }
                            };
                        }
                        "sprig_rollout" => {
                            let n: u8 = val
                                .trim_end_matches('%')
                                .parse()
                                .ok()
                                .filter(|n| (1..=100).contains(n))
                                .ok_or_else(|| syntax("SPRIG_ROLLOUT is a percentage, 1 to 100"))?;
                            pct = Some(n);
                        }
                        "sprig_rollout_by" => {
                            by = Some(crate::rollout::RolloutBy::parse(&val).ok_or_else(|| {
                                syntax(
                                    "SPRIG_ROLLOUT_BY is 'user', 'tenant' or \
                                         'key:<parameter>'",
                                )
                            })?);
                            d.rollout_key = crate::rollout::key_param(&val);
                            by_caller = matches!(
                                by,
                                Some(
                                    crate::rollout::RolloutBy::User
                                        | crate::rollout::RolloutBy::Tenant
                                )
                            );
                        }
                        other => {
                            return Err(syntax(format!(
                                "unknown option {}: WITH takes SPRIG_TIER, SPRIG_ROLLOUT and \
                                 SPRIG_ROLLOUT_BY",
                                other.to_ascii_uppercase()
                            )));
                        }
                    }
                    if p.punct(')') {
                        break;
                    }
                    if !p.punct(',') {
                        return Err(syntax("expected , or )"));
                    }
                }
                // 100% is an ordinary deploy.
                if let Some(n) = pct.filter(|n| *n < 100) {
                    d.rollout = Some(crate::rollout::RolloutSpec {
                        pct: n,
                        by: by.unwrap_or_default(),
                    });
                } else if by.is_some() && pct.is_none() {
                    return Err(syntax("SPRIG_ROLLOUT_BY goes with SPRIG_ROLLOUT"));
                }
            }
            "as" => {
                d.body = match p.next() {
                    Some(Tok::Str(b) | Tok::Body(b)) => b,
                    _ => return Err(syntax("AS takes a quoted or $$ body")),
                };
                if p.peek().is_some() {
                    return Err(syntax("text after the body"));
                }
                break;
            }
            other => return Err(syntax(format!("unexpected {other}"))),
        }
    }
    d.runtime = language.ok_or_else(|| syntax("LANGUAGE is missing"))?;
    let on_message = kind == Kind::Trigger && d.source.is_some();
    if let Some(r) = d.rollout.as_mut() {
        use crate::rollout::RolloutBy;
        if kind == Kind::Trigger {
            // A trigger rolls out by key: a stream record's key, a queue
            // message's id, an after-commit trigger's row's primary key.
            if by_caller || d.rollout_key.is_some() {
                return Err(syntax(if on_message {
                    "a trigger on a stream or queue rolls out by key: SPRIG_ROLLOUT_BY = 'key'"
                } else {
                    "an after-commit trigger rolls out by its row's key: SPRIG_ROLLOUT_BY = 'key'"
                }));
            }
            r.by = RolloutBy::Key(None);
            d.rollout_key = None;
        } else if !matches!(kind, Kind::Function | Kind::Procedure) {
            return Err(syntax(
                "SPRIG_ROLLOUT stages functions, procedures and triggers; validations, \
                 computed columns and schedules switch at once",
            ));
        } else if r.by == RolloutBy::Key(None) && d.rollout_key.is_none() {
            return Err(syntax(
                "SPRIG_ROLLOUT_BY = 'key:<parameter>' names the parameter that keys the pick",
            ));
        }
    }
    Ok(d)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn fan_in_trigger_source() {
        let s = "CREATE TRIGGER audit ON STREAM security.user_events FAN IN LANGUAGE javascript \
                 AS $$ return 1; $$";
        let d = parse(s).unwrap();
        let src = d.source.unwrap();
        assert!(src.fan_in);
        assert_eq!(src.db.as_deref(), Some("security"));
        assert_eq!(src.name, "user_events");
        let d = parse("CREATE TRIGGER t ON STREAM s LANGUAGE javascript AS $$ 1 $$").unwrap();
        assert!(!d.source.unwrap().fan_in);
        assert!(
            parse("CREATE TRIGGER t ON QUEUE q FAN IN LANGUAGE javascript AS $$ 1 $$").is_err()
        );
    }

    #[test]
    fn staged_rollout_options() {
        let d = parse(
            "CREATE OR REPLACE FUNCTION f(a INT) RETURNS INT LANGUAGE javascript \
             WITH (SPRIG_ROLLOUT = 10, SPRIG_TIER = 'engine', SPRIG_ROLLOUT_BY = 'tenant') AS $$ return a; $$",
        )
        .unwrap();
        assert_eq!(
            d.rollout,
            Some(crate::rollout::RolloutSpec {
                pct: 10,
                by: crate::rollout::RolloutBy::Tenant
            })
        );
        assert_eq!(d.tier, TierPref::Engine);
        let d = parse(
            "CREATE FUNCTION f() LANGUAGE lua WITH (SPRIG_ROLLOUT = '25%') AS $$ return 1 $$",
        )
        .unwrap();
        assert_eq!(d.rollout.unwrap().pct, 25);
        assert_eq!(d.rollout.unwrap().by, crate::rollout::RolloutBy::User);
        // 100% is an ordinary deploy.
        let d =
            parse("CREATE FUNCTION f() LANGUAGE lua WITH (SPRIG_ROLLOUT = 100) AS $$ return 1 $$")
                .unwrap();
        assert!(d.rollout.is_none());
        for bad in [
            "CREATE FUNCTION f() LANGUAGE lua WITH (SPRIG_ROLLOUT = 0) AS $$ 1 $$",
            "CREATE FUNCTION f() LANGUAGE lua WITH (SPRIG_ROLLOUT = 10, SPRIG_ROLLOUT_BY = 'row') AS $$ 1 $$",
            "CREATE FUNCTION f() LANGUAGE lua WITH (SPRIG_ROLLOUT_BY = 'user') AS $$ 1 $$",
            "CREATE FUNCTION f() LANGUAGE lua WITH (SPRIG_COLOUR = 'red') AS $$ 1 $$",
            "CREATE VALIDATION v ON t FOR INSERT LANGUAGE kirun WITH (SPRIG_ROLLOUT = 5) AS '{}'",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn rollout_by_key() {
        use crate::rollout::RolloutBy;
        let d = parse(
            "CREATE OR REPLACE FUNCTION f(cust BIGINT) LANGUAGE javascript \
             WITH (SPRIG_ROLLOUT = 20, SPRIG_ROLLOUT_BY = 'key:Cust') AS $$ return 1; $$",
        )
        .unwrap();
        assert_eq!(d.rollout.unwrap().by, RolloutBy::Key(None));
        assert_eq!(d.rollout_key.as_deref(), Some("cust"));
        let d = parse(
            "CREATE OR REPLACE TRIGGER g ON STREAM s LANGUAGE javascript \
             WITH (SPRIG_ROLLOUT = 10) AS $$ 1 $$",
        )
        .unwrap();
        assert_eq!(d.rollout.unwrap().by, RolloutBy::Key(None));
        for bad in [
            "CREATE FUNCTION f(k INT) LANGUAGE javascript WITH (SPRIG_ROLLOUT = 5, \
             SPRIG_ROLLOUT_BY = 'key') AS $$ 1 $$",
            "CREATE TRIGGER g ON QUEUE q LANGUAGE javascript WITH (SPRIG_ROLLOUT = 5, \
             SPRIG_ROLLOUT_BY = 'user') AS $$ 1 $$",
            "CREATE TRIGGER g AFTER COMMIT ON t FOR INSERT LANGUAGE javascript \
             WITH (SPRIG_ROLLOUT = 5, SPRIG_ROLLOUT_BY = 'user') AS $$ 1 $$",
            "CREATE VALIDATION v ON t FOR INSERT LANGUAGE javascript \
             WITH (SPRIG_ROLLOUT = 5) AS $$ 1 $$",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        // An after-commit trigger rolls out by its row's key.
        let d = parse(
            "CREATE OR REPLACE TRIGGER g AFTER COMMIT ON t FOR INSERT LANGUAGE javascript \
             WITH (SPRIG_ROLLOUT = 20) AS $$ 1 $$",
        )
        .unwrap();
        assert_eq!(d.rollout.unwrap().by, RolloutBy::Key(None));
    }

    #[test]
    fn kirun_procedure() {
        let s = "CREATE OR REPLACE PROCEDURE shop.quote LANGUAGE kirun SQL SECURITY DEFINER \
                 WITH (SPRIG_TIER = 'mariadb') EXPOSE (sql, http) AS '{\"name\": \"Q\", \"x\": \"it''s\"}';";
        assert!(is_declaration(s));
        let d = parse(s).unwrap();
        assert_eq!(d.kind, Kind::Procedure);
        assert!(d.or_replace);
        assert_eq!(d.db.as_deref(), Some("shop"));
        assert_eq!(d.name, "quote");
        assert_eq!(d.runtime, Runtime::Kirun);
        assert!(d.definer_security);
        assert_eq!(d.tier, TierPref::Mariadb);
        let e = d.tier.refuse_mariadb().unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::LogicTierUnavailable));
        assert!(e.message.contains("was removed"), "{}", e.message);
        assert!(TierPref::Auto.refuse_mariadb().is_ok());
        assert_eq!(d.exposure, vec!["sql", "http"]);
        assert_eq!(d.body, "{\"name\": \"Q\", \"x\": \"it's\"}");
    }

    #[test]
    fn javascript_function_with_dollar_body() {
        let s = "create function `order total`(id BIGINT) returns decimal(12, 2) language javascript \
                 deterministic as $$ export default (id) => id * 2; $$";
        let d = parse(s).unwrap();
        assert_eq!(d.kind, Kind::Function);
        assert_eq!(d.name, "order total");
        assert_eq!(d.runtime, Runtime::Javascript);
        assert!(d.deterministic);
        assert_eq!(d.body.trim(), "export default (id) => id * 2;");
        assert_eq!(
            d.params,
            vec![Param {
                name: "id".into(),
                ty: "bigint".into()
            }]
        );
        assert_eq!(d.returns.as_deref(), Some("decimal(12,2)"));
        let s = "CREATE PROCEDURE q(IN a DECIMAL(10, 2) UNSIGNED, b VARCHAR(64) CHARACTER SET utf8mb4,                  `c d` JSON, e TINYINT(1)) LANGUAGE lua AS $$ return a $$";
        assert!(is_declaration(s));
        let d = parse(s).unwrap();
        assert_eq!(d.runtime, Runtime::Lua);
        let tys: Vec<(&str, &str)> = d
            .params
            .iter()
            .map(|p| (p.name.as_str(), p.ty.as_str()))
            .collect();
        assert_eq!(
            tys,
            [
                ("a", "decimal(10,2) unsigned"),
                ("b", "varchar(64) character set utf8mb4"),
                ("c d", "json"),
                ("e", "tinyint(1)")
            ]
        );
        let irs: Vec<sprig_logic_compile::ir::Ty> =
            d.params.iter().map(|p| Param::ir_ty(&p.ty)).collect();
        assert_eq!(
            irs,
            [
                sprig_logic_compile::ir::Ty::Float,
                sprig_logic_compile::ir::Ty::Str,
                sprig_logic_compile::ir::Ty::Json,
                sprig_logic_compile::ir::Ty::Bool
            ]
        );
        assert!(parse("CREATE PROCEDURE q(OUT a INT) LANGUAGE js AS $$ $$").is_err());
    }

    #[test]
    fn ordinary_ddl_is_not_a_declaration() {
        assert!(!is_declaration("CREATE PROCEDURE p() BEGIN SELECT 1; END"));
        assert!(!is_declaration(
            "CREATE FUNCTION f() RETURNS INT LANGUAGE SQL RETURN 1"
        ));
        assert!(!is_declaration("SELECT 'language kirun'"));
    }

    #[test]
    fn validations_triggers_and_schedules() {
        let v = "CREATE OR REPLACE VALIDATION shop.discount_rules ON shop.orders FOR INSERT, UPDATE \
                 LANGUAGE kirun AS '{}'";
        assert!(is_declaration(v));
        let d = parse(v).unwrap();
        assert_eq!(d.kind, Kind::Validation);
        assert!(d.definer_security);
        assert_eq!(d.table.as_ref().unwrap().name, "orders");
        assert_eq!(d.events, ["insert", "update"]);

        let t = "create trigger notify after commit on orders for insert, update of (status, total), delete \
                 language kirun as '{}'";
        assert!(is_declaration(t));
        let d = parse(t).unwrap();
        assert_eq!(d.kind, Kind::Trigger);
        assert_eq!(d.events, ["insert", "update", "delete"]);
        assert_eq!(d.when_fields, ["status", "total"]);
        assert!(!is_declaration(
            "CREATE TRIGGER t AFTER INSERT ON x FOR EACH ROW SET @a = 1"
        ));

        let s = "CREATE SCHEDULE shop.nightly CRON '0 2 * * *' TIME ZONE 'Asia/Kolkata' OVERLAP QUEUE \
                 DO CALL shop.report(7, -1.5, 'x', NULL)";
        assert!(is_declaration(s));
        let d = parse(s).unwrap();
        assert_eq!(d.kind, Kind::Schedule);
        let sc = d.schedule.unwrap();
        assert_eq!(sc.cron, "0 2 * * *");
        assert_eq!(sc.time_zone, "Asia/Kolkata");
        assert!(sc.queue_one);
        assert_eq!(sc.target.name, "report");
        assert_eq!(
            serde_json::Value::from(sc.args),
            serde_json::json!([7, -1.5, "x", null])
        );
        assert_eq!(
            parse("CREATE VALIDATION v ON t FOR INSERT LANGUAGE kirun SQL SECURITY INVOKER AS '1'")
                .unwrap_err()
                .code(),
            Some(SprigCode::LogicSyntax)
        );
    }

    #[test]
    fn errors() {
        for s in [
            "CREATE PROCEDURE p LANGUAGE kirun",
            "CREATE PROCEDURE p LANGUAGE cobol AS '1'",
            "CREATE PROCEDURE p AS '1'",
            "CREATE PROCEDURE p LANGUAGE kirun WITH (SPRIG_TIER = 'gpu') AS '1'",
            "CREATE PROCEDURE p LANGUAGE kirun AS '1' extra",
            "CREATE DEFINER=x PROCEDURE p LANGUAGE kirun AS '1'",
        ] {
            assert_eq!(
                parse(s).unwrap_err().code(),
                Some(SprigCode::LogicSyntax),
                "{s}"
            );
        }
    }
}
