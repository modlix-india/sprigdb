//! The driver conformance suite (`drivers/conformance`): its cases, the
//! steps a driver runs for one, the recorder (against a live server,
//! through a proxy that keeps every frame) and the replay server (which
//! plays a case's server side to any driver and checks what it sends).
//!
//! The file format is described in `drivers/conformance/README.md`.

// Each user (the tests, the replay server) takes a part; its items are
// public to them only.
#![allow(dead_code, unreachable_pub)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use bytes::BytesMut;
use serde_json::{Value as J, json};
use sprig_driver::{Connection, Error, Limits, ResultSet, Session, Statement, Value};
use sprig_proto_mongo::scram::{Credential, ScramServer};
use sprig_proto_native::frame::{Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{
    AuthChallenge, AuthOk, AuthResponse, AuthStart, Hello, Request, request,
};
use sprig_proto_native::rows::{Date, Time};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// The suite's folder: `drivers/conformance` in the repository.
#[must_use]
pub fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../drivers/conformance")
}

/// Every case file, by name order.
#[must_use]
pub fn case_files() -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(root().join("cases"))
        .map(|d| {
            d.filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|x| x == "json"))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

/// One recorded frame.
#[derive(Debug, Clone)]
pub struct Rec {
    /// Sent by the client (`>`), or by the server (`<`).
    pub client: bool,
    pub frame: Frame,
}

/// A case: a login, steps with their results, and the frames.
#[derive(Debug, Clone)]
pub struct Case {
    pub name: String,
    pub about: String,
    pub user: String,
    pub password: String,
    /// The login asks to be told where the tenant is served
    /// (`sprig_redirect = 1` in `Hello`, SE2497); its first step is
    /// `login`, the login's outcome.
    pub redirect: bool,
    pub steps: Vec<J>,
    pub results: Vec<J>,
    pub frames: Vec<Rec>,
}

fn kind_named(name: &str) -> Option<Kind> {
    if name == "Layout" {
        return Some(Kind::LAYOUT);
    }
    (1..Kind::FIRST_OPTIONAL)
        .filter_map(|b| Kind::from_u8(b).ok())
        .find(|k| k.name() == name)
}

/// A frame kind's name in a case file (the optional kind 128 as `Layout`).
fn kind_name(k: Kind) -> &'static str {
    if k == Kind::LAYOUT {
        "Layout"
    } else {
        k.name()
    }
}

fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    b.iter()
        .fold(String::with_capacity(b.len() * 2), |mut s, x| {
            let _ = write!(s, "{x:02x}");
            s
        })
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).expect("hex"))
        .collect()
}

impl Case {
    /// Reads a case file.
    ///
    /// # Panics
    /// On a file that isn't a case.
    #[must_use]
    pub fn load(path: &Path) -> Self {
        let text = std::fs::read_to_string(path).expect("read the case");
        let j: J = serde_json::from_str(&text).expect("a case is JSON");
        let s = |k: &str| j[k].as_str().unwrap_or_default().to_owned();
        let frames = j["frames"]
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|f| {
                        let kind = kind_named(f["kind"].as_str().expect("kind"))
                            .unwrap_or_else(|| panic!("unknown kind in {f}"));
                        let mut frame = Frame::new(
                            kind,
                            u16::try_from(f["channel"].as_u64().unwrap_or(0)).expect("channel"),
                            u32::try_from(f["request"].as_u64().unwrap_or(0)).expect("request"),
                            unhex(f["body"].as_str().unwrap_or_default()),
                        );
                        if f["last"].as_bool().unwrap_or(false) {
                            frame = frame.last();
                        }
                        Rec {
                            client: f["dir"] == ">",
                            frame,
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        Self {
            name: s("name"),
            about: s("about"),
            user: j["login"]["user"].as_str().unwrap_or_default().to_owned(),
            password: j["login"]["password"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            redirect: j["login"]["redirect"].as_bool().unwrap_or(false),
            steps: j["steps"].as_array().cloned().unwrap_or_default(),
            results: j["results"].as_array().cloned().unwrap_or_default(),
            frames,
        }
    }

    /// The case as JSON, with its recorded results and frames.
    #[must_use]
    pub fn to_json(&self) -> J {
        let frames: Vec<J> = self
            .frames
            .iter()
            .map(|r| {
                json!({
                    "dir": if r.client { ">" } else { "<" },
                    "kind": kind_name(r.frame.kind),
                    "channel": r.frame.channel,
                    "request": r.frame.request,
                    "last": r.frame.last,
                    "body": hex(&r.frame.body),
                })
            })
            .collect();
        json!({
            "name": self.name,
            "about": self.about,
            "login": if self.redirect {
                json!({"user": self.user, "password": self.password, "redirect": true})
            } else {
                json!({"user": self.user, "password": self.password})
            },
            "steps": self.steps,
            "results": self.results,
            "frames": frames,
        })
    }
}

// ---------------------------------------------------------------------------
// Running a case's steps with the Rust driver
// ---------------------------------------------------------------------------

/// A value as the suite writes it (README, "Values").
#[must_use]
pub fn value_json(v: &Value, scale: u32) -> J {
    let date = |d: &Date| format!("{:04}-{:02}-{:02}", d.year, d.month, d.day);
    let frac = |micros: u32, scale: u32| {
        if scale == 0 {
            String::new()
        } else {
            let s = format!("{micros:06}");
            format!(".{}", &s[..usize::try_from(scale.min(6)).unwrap_or(6)])
        }
    };
    let time = |t: &Time| {
        format!(
            "{}{:02}:{:02}:{:02}{}",
            if t.negative { "-" } else { "" },
            u64::from(t.days) * 24 + u64::from(t.hour),
            t.minute,
            t.second,
            frac(t.micros, scale)
        )
    };
    match v {
        Value::Null => J::Null,
        Value::Int(i) => json!(i.to_string()),
        Value::UInt(u) => json!(u.to_string()),
        Value::Year(y) => json!(format!("{y:04}")),
        Value::Float32(f) => json!(format!("f32:{:08x}", f.to_bits())),
        Value::Float64(f) => json!(format!("f64:{:016x}", f.to_bits())),
        Value::Decimal(d) => json!(d.to_text(u8::try_from(scale).unwrap_or(0))),
        Value::Date(d) => json!(date(d)),
        Value::Time(t) => json!(time(t)),
        Value::DateTime(t) => json!(format!(
            "{} {:02}:{:02}:{:02}{}",
            date(&t.date),
            t.hour,
            t.minute,
            t.second,
            frac(t.micros, scale)
        )),
        Value::Text(s) => json!(s),
        Value::Bytes(b) => json!(format!("0x{}", hex(b))),
        Value::Vector(v) => json!(
            v.iter()
                .map(|f| format!("f32:{:08x}", f.to_bits()))
                .collect::<Vec<_>>()
        ),
    }
}

/// A parameter as the suite writes it: `{"type": ..., "value": ...}`.
///
/// # Panics
/// On a parameter of a type the suite doesn't define.
#[must_use]
pub fn param(p: &J) -> Value {
    let v = p["value"].as_str().unwrap_or_default();
    match p["type"].as_str().unwrap_or_default() {
        "null" => Value::Null,
        "int" => Value::Int(v.parse().expect("int")),
        "uint" => Value::UInt(v.parse().expect("uint")),
        "f64" => Value::Float64(v.parse().expect("f64")),
        "text" => Value::Text(v.to_owned()),
        "bytes" => Value::Bytes(unhex(v.trim_start_matches("0x")).into()),
        t => panic!("no parameter type {t}"),
    }
}

fn result_json(r: &ResultSet) -> J {
    let columns: Vec<J> = r
        .columns
        .iter()
        .map(|c| json!({"name": c.name, "type": format!("{:?}", c.wire), "sql_type": c.sql_type}))
        .collect();
    let rows: Vec<J> = r
        .rows
        .iter()
        .map(|row| {
            J::Array(
                row.iter()
                    .zip(&r.columns)
                    .map(|(v, c)| value_json(v, c.scale))
                    .collect(),
            )
        })
        .collect();
    json!({
        "columns": columns,
        "rows": rows,
        "affected_rows": r.affected_rows,
        "last_insert_id": r.last_insert_id,
        "warnings": r.warnings,
        "in_transaction": r.in_transaction,
        "truncated": r.truncated,
        "committed": r.commit_ts > 0,
    })
}

/// An error as the suite writes it; `leader` only when the server named
/// one (39110, 39502).
#[must_use]
pub fn error_json(e: &Error) -> J {
    match e {
        Error::Server(s) | Error::SessionEnded(s) | Error::Closed(Some(s)) => {
            let mut j = json!({
                "code": s.code,
                "sqlstate": s.sqlstate,
                "message": s.message,
                "retryable": s.retryable,
            });
            if !s.leader.is_empty() {
                j["leader"] = json!(s.leader);
            }
            json!({ "error": j })
        }
        other => json!({"error": {"driver": other.to_string()}}),
    }
}

/// The `layout` step's result: the answer to a layout request (SE2496).
fn layout_json(l: Option<&sprig_proto_native::messages::Layout>) -> J {
    let Some(l) = l else {
        return json!({ "layout": null });
    };
    let units: Vec<J> = l
        .units
        .iter()
        .map(|u| {
            json!({
                "unit": u.unit,
                "leader": u.leader,
                "voters": u.voters,
                "learners": u.learners,
            })
        })
        .collect();
    json!({"layout": {"node": l.node, "units": units}})
}

/// Runs `steps` on `conn` with this driver: one result per step.
pub async fn run_steps(conn: &Connection, steps: &[J]) -> Vec<J> {
    let mut sessions: HashMap<String, Session> = HashMap::new();
    let mut stmts: HashMap<String, Statement> = HashMap::new();
    let mut out = Vec::with_capacity(steps.len());
    for step in steps {
        let name = step["session"].as_str().unwrap_or("a").to_owned();
        let sql = step["sql"].as_str().unwrap_or_default();
        let params: Vec<Value> = step["params"]
            .as_array()
            .map(|a| a.iter().map(param).collect())
            .unwrap_or_default();
        let got = match step["op"].as_str().unwrap_or_default() {
            "open" => match conn.session(step["database"].as_str()).await {
                Ok(s) => {
                    sessions.insert(name, s);
                    json!({"ok": true})
                }
                Err(e) => error_json(&e),
            },
            "close" => match sessions.remove(&name) {
                Some(s) => s
                    .close()
                    .await
                    .map_or_else(|e| error_json(&e), |()| json!({"ok": true})),
                None => panic!("no session {name}"),
            },
            // The login already succeeded (a redirect case's login step).
            "login" => json!({"ok": true}),
            "layout" => conn
                .layout()
                .await
                .map_or_else(|e| error_json(&e), |l| layout_json(l.as_ref())),
            "limits" => {
                let s = sessions.get_mut(&name).expect("session");
                s.set_limits(Limits {
                    max_rows: step["max_rows"].as_u64().unwrap_or(0),
                    max_bytes: step["max_bytes"].as_u64().unwrap_or(0),
                    deadline: None,
                });
                json!({"ok": true})
            }
            op => {
                let s = sessions.get(&name).expect("session");
                match op {
                    "query" => s
                        .query(sql)
                        .await
                        .map_or_else(|e| error_json(&e), |r| result_json(&r)),
                    "query_params" => s
                        .query_params(sql, &params)
                        .await
                        .map_or_else(|e| error_json(&e), |r| result_json(&r)),
                    "prepare" => match s.prepare(sql).await {
                        Ok(st) => {
                            let r = json!({
                                "params": st.params.len(),
                                "columns": st.columns.iter().map(|c| c.name.clone()).collect::<Vec<_>>(),
                            });
                            stmts.insert(step["statement"].as_str().unwrap_or("s").to_owned(), st);
                            r
                        }
                        Err(e) => error_json(&e),
                    },
                    "execute" => {
                        let st = &stmts[step["statement"].as_str().unwrap_or("s")];
                        s.execute(st, &params)
                            .await
                            .map_or_else(|e| error_json(&e), |r| result_json(&r))
                    }
                    "close_statement" => {
                        let st = stmts
                            .remove(step["statement"].as_str().unwrap_or("s"))
                            .expect("statement");
                        s.close_statement(&st)
                            .await
                            .map_or_else(|e| error_json(&e), |()| json!({"ok": true}))
                    }
                    other => panic!("no step {other}"),
                }
            }
        };
        out.push(got);
    }
    assert!(
        sessions.is_empty(),
        "a case closes its sessions with close steps"
    );
    out
}

// ---------------------------------------------------------------------------
// The recorder: a proxy that keeps every frame
// ---------------------------------------------------------------------------

/// A proxy to `upstream` (a live native listener, TLS off): returns its
/// address and a handle that yields the frames of the one connection it
/// relays, in the order the proxy saw them.
pub async fn recording_proxy(upstream: String) -> (String, tokio::task::JoinHandle<Vec<Rec>>) {
    let l = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = l.local_addr().expect("addr").to_string();
    let task = tokio::spawn(async move {
        let (client, _) = l.accept().await.expect("accept");
        let server = TcpStream::connect(&upstream).await.expect("upstream");
        let (cr, cw) = client.into_split();
        let (sr, sw) = server.into_split();
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let up = tokio::spawn(pump(cr, sw, true, std::sync::Arc::clone(&log)));
        let down = tokio::spawn(pump(sr, cw, false, std::sync::Arc::clone(&log)));
        let _ = up.await;
        down.abort();
        let _ = down.await;
        std::mem::take(
            &mut *log
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    });
    (addr, task)
}

async fn pump<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    mut r: R,
    mut w: W,
    client: bool,
    log: std::sync::Arc<std::sync::Mutex<Vec<Rec>>>,
) {
    let codec = FrameCodec::default();
    let mut buf = BytesMut::new();
    let mut preface = client;
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        let n = match r.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        buf.extend_from_slice(&chunk[..n]);
        if preface && buf.len() >= PREFACE.len() {
            let _ = buf.split_to(PREFACE.len());
            preface = false;
        }
        // Logged before it is passed on, so an answer never comes first.
        if !preface {
            while let Ok(Some(f)) = codec.decode(&mut buf) {
                log.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(Rec { client, frame: f });
            }
        }
        if w.write_all(&chunk[..n]).await.is_err() {
            return;
        }
    }
}

// ---------------------------------------------------------------------------
// The replay server
// ---------------------------------------------------------------------------

/// How a driver's frames differed from the case's.
pub type Mismatch = String;

/// Serves `case` to the one client that connects to `l`: answers with the
/// recorded server frames, and checks the client's frames against the
/// recorded ones (README, "Replay"). The mismatches, empty when the client
/// conformed.
pub async fn replay(l: TcpListener, case: Case) -> Vec<Mismatch> {
    let Ok((s, _)) = l.accept().await else {
        return vec!["no client connected".into()];
    };
    replay_on(s, case).await
}

/// [`replay`] on an accepted connection.
#[allow(clippy::too_many_lines)] // one pass over the case's frames
pub async fn replay_on(mut s: TcpStream, case: Case) -> Vec<Mismatch> {
    let mut bad = Vec::new();
    let codec = FrameCodec::default();
    let mut buf = BytesMut::new();
    let mut preface = [0u8; 8];
    if s.read_exact(&mut preface).await.is_err() || preface != PREFACE {
        return vec!["the client didn't send the preface".into()];
    }
    // Recorded (channel, request) -> the client's.
    let mut channels: HashMap<u16, u16> = HashMap::from([(0, 0)]);
    let mut requests: HashMap<(u16, u32), u32> = HashMap::new();
    let mut scram = Scram::default();
    let frames: Vec<Rec> = case
        .frames
        .iter()
        .filter(|r| !matches!(r.frame.kind, Kind::Credit | Kind::Ping | Kind::Pong))
        // A client's goodbye is optional.
        .filter(|r| !(r.client && r.frame.kind == Kind::Goaway))
        .cloned()
        .collect();
    let mut i = 0;
    while i < frames.len() {
        let want = &frames[i];
        if !want.client {
            let mut f = want.frame.clone();
            f.channel = *channels.get(&f.channel).unwrap_or(&f.channel);
            f.request = *requests
                .get(&(want.frame.channel, want.frame.request))
                .unwrap_or(&f.request);
            // SCRAM: the replay is a real SCRAM server for the case's
            // password, with the recorded salt and iterations.
            let last = f.last;
            match f.kind {
                Kind::AuthChallenge => {
                    if let Some(sv) = scram.server.as_mut() {
                        let rec: AuthChallenge = f.decode().unwrap_or_default();
                        let Some((salt, iters)) = salt_and_iterations(&rec.payload) else {
                            bad.push(format!("frame {i}: the recorded challenge has no salt"));
                            return bad;
                        };
                        let cred = Credential::derive(case.password.as_bytes(), &salt, iters);
                        let payload = sv.server_first(cred);
                        f = Frame::message(
                            Kind::AuthChallenge,
                            f.channel,
                            f.request,
                            &AuthChallenge { payload },
                        );
                    }
                }
                Kind::AuthOk => {
                    if let Some(fin) = scram.server_final.take() {
                        let mut ok: AuthOk = f.decode().unwrap_or_default();
                        ok.payload = fin;
                        f = Frame::message(Kind::AuthOk, f.channel, f.request, &ok);
                    }
                }
                _ => {}
            }
            if last {
                f = f.last();
            }
            let mut out = BytesMut::new();
            if codec.encode(&f, &mut out).is_err() || s.write_all(&out).await.is_err() {
                bad.push(format!("frame {i}: the client went away"));
                return bad;
            }
            i += 1;
            continue;
        }
        // The client's next frame that counts.
        let got = loop {
            match next_frame(&mut s, &mut buf, &codec).await {
                Some(f) if matches!(f.kind, Kind::Credit | Kind::Pong | Kind::Goaway) => {}
                Some(f) if f.kind == Kind::Ping => {
                    let mut out = BytesMut::new();
                    let pong = Frame::new(Kind::Pong, f.channel, f.request, f.body.clone());
                    let _ = codec.encode(&pong, &mut out);
                    let _ = s.write_all(&out).await;
                }
                other => break other,
            }
        };
        let Some(got) = got else {
            bad.push(format!(
                "frame {i}: the client closed; it should send {}",
                want.frame.kind.name()
            ));
            return bad;
        };
        if got.kind != want.frame.kind {
            bad.push(format!(
                "frame {i}: the client sent {} where the case has {}",
                got.kind.name(),
                want.frame.kind.name()
            ));
            return bad;
        }
        requests.insert((want.frame.channel, want.frame.request), got.request);
        if let Some(m) = compare(&want.frame, &got, &mut channels, &mut scram) {
            bad.push(format!("frame {i} ({}): {m}", got.kind.name()));
        }
        i += 1;
    }
    bad
}

/// The replay's SCRAM server, and its server-final message for `AuthOk`.
#[derive(Default)]
struct Scram {
    server: Option<ScramServer>,
    server_final: Option<Vec<u8>>,
}

/// The salt and iteration count of a server-first-message.
fn salt_and_iterations(server_first: &[u8]) -> Option<(Vec<u8>, u32)> {
    let text = std::str::from_utf8(server_first).ok()?;
    let mut salt = None;
    let mut iters = None;
    for part in text.split(',') {
        if let Some(v) = part.strip_prefix("s=") {
            salt = base64::engine::general_purpose::STANDARD.decode(v).ok();
        } else if let Some(v) = part.strip_prefix("i=") {
            iters = v.parse().ok();
        }
    }
    Some((salt?, iters?))
}

async fn next_frame(s: &mut TcpStream, buf: &mut BytesMut, codec: &FrameCodec) -> Option<Frame> {
    loop {
        if let Ok(Some(f)) = codec.decode(buf) {
            return Some(f);
        }
        let n = s.read_buf(buf).await.ok()?;
        if n == 0 {
            return None;
        }
    }
}

/// How the client's frame `got` differs from the recorded `want`, if it
/// does; learns the channel a client chose from its `open_channel`.
fn compare(
    want: &Frame,
    got: &Frame,
    channels: &mut HashMap<u16, u16>,
    scram: &mut Scram,
) -> Option<String> {
    let want_channel = channels.get(&want.channel).copied();
    if want_channel.is_some_and(|c| c != got.channel) {
        return Some(format!(
            "channel {} where {} was expected",
            got.channel, want.channel
        ));
    }
    match got.kind {
        Kind::Hello => {
            let (w, g): (Hello, Hello) = (want.decode().ok()?, got.decode().ok()?);
            if g.min_version > w.min_version || g.max_version < w.max_version {
                return Some(format!("versions {}..={}", g.min_version, g.max_version));
            }
            // A case recorded asking for redirects (SE2497) needs the same.
            let asks = |h: &Hello| h.attributes.get("sprig_redirect").is_some_and(|v| v == "1");
            (asks(&w) && !asks(&g)).then(|| "no sprig_redirect = 1 in Hello".to_owned())
        }
        Kind::AuthStart => {
            let (w, g): (AuthStart, AuthStart) = (want.decode().ok()?, got.decode().ok()?);
            if w.mechanism != g.mechanism || w.login != g.login {
                return Some(format!(
                    "{} {} where {} {}",
                    g.mechanism, g.login, w.mechanism, w.login
                ));
            }
            if g.mechanism == "SCRAM-SHA-256" {
                let mut sv = ScramServer::new();
                if sv.client_first(&g.payload).is_err() {
                    return Some("a client-first-message that doesn't parse".into());
                }
                scram.server = Some(sv);
            }
            None
        }
        Kind::AuthResponse => {
            let g: AuthResponse = got.decode().ok()?;
            let sv = scram.server.as_mut()?;
            match sv.client_final(&g.payload) {
                Ok(fin) => {
                    scram.server_final = Some(fin);
                    None
                }
                Err(_) => Some("the SCRAM proof doesn't match the case's password".into()),
            }
        }
        Kind::Request => {
            let (mut w, g): (Request, Request) = (want.decode().ok()?, got.decode().ok()?);
            if let Some(request::Body::OpenChannel(o)) = w.body.as_mut() {
                // The client picks the channel number.
                if let Some(request::Body::OpenChannel(go)) = &g.body {
                    channels.insert(
                        u16::try_from(o.channel).unwrap_or(0),
                        u16::try_from(go.channel).unwrap_or(0),
                    );
                    o.channel = go.channel;
                }
            }
            if let Some(request::Body::CloseChannel(c)) = w.body.as_mut() {
                let rec = u16::try_from(c.channel).unwrap_or(0);
                c.channel = u32::from(*channels.get(&rec).unwrap_or(&rec));
            }
            (w != g).then(|| format!("{g:?} where the case has {w:?}"))
        }
        _ => (want.body != got.body).then(|| "a different body".to_owned()),
    }
}
