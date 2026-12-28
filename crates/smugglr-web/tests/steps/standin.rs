//! The stand-in endpoint: a local HTTP server that answers the place
//! operations from rows the test sets in a SQLite file, records every
//! request it receives, and can drop the connection. It
//! also serves the page, @smugglr/web, its store bridges, the engine and
//! SQLite to the tabs, from one origin, cross-origin isolated as SQLite's
//! OPFS needs; or, for an app that installed the packed package, that app's
//! own folder. It keeps what happened to every connection, for a scenario
//! that fails to print.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value as Json, json};
use smugglr_core::change::{Change, Op};
use smugglr_core::hex::{hex, unhex};
use smugglr_place::{LocalFile, Place, Table};

/// One request the endpoint received.
#[derive(Debug, Clone)]
pub(crate) struct Logged {
    /// Its body, as sent.
    pub(crate) body: String,
    /// The `x-tab` header the tab's app sent with it.
    pub(crate) tab: String,
}

/// What happened, each with its time in milliseconds since 1970: the clock
/// the browser's driver reads too.
pub(crate) type Happened = Vec<(u64, String)>;

/// Now, in milliseconds since 1970.
pub(crate) fn millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| u64::try_from(since.as_millis()).ok())
        .unwrap_or(0)
}

/// The connections every scenario's stand-in has accepted in this run.
static ACCEPTED: AtomicUsize = AtomicUsize::new(0);

/// The connections this run's stand-ins accepted and, on Windows, what may
/// have run out: the machine's TCP connections by state, the ports they hold,
/// the range Windows picks a client's port from, and the memory left.
pub(crate) fn connections() -> String {
    let mut told = format!(
        "this run's stand-ins accepted {} connections so far",
        ACCEPTED.load(Ordering::Relaxed)
    );
    if !cfg!(windows) {
        return told;
    }
    let run = |program: &str, args: &[&str]| match Command::new(program).args(args).output() {
        Ok(output) => String::from_utf8_lossy(&output.stdout).into_owned(),
        Err(err) => format!("{program} did not start: {err}"),
    };
    let netstat = run("netstat", &["-anoq", "-p", "TCP"]);
    told.push_str(&by_state(&netstat));
    let dynamic = ["interface", "ipv4", "show", "dynamicportrange", "tcp"];
    let excluded = ["interface", "ipv4", "show", "excludedportrange", "tcp"];
    told.push_str(&run("netsh", &dynamic));
    told.push_str(&run("netsh", &excluded));
    let memory = [
        r"\Memory\Available MBytes",
        r"\Memory\Pool Nonpaged Bytes",
        "-sc",
        "1",
    ];
    told.push_str(&run("typeperf", &memory));
    told
}

/// Counts the lines of Windows' `netstat -anoq` by state, and the local ports
/// they hold.
fn by_state(netstat: &str) -> String {
    let mut states = BTreeMap::<&str, usize>::new();
    let mut ports = BTreeSet::new();
    for line in netstat.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if let ["TCP", local, _, state, ..] = fields[..] {
            *states.entry(state).or_default() += 1;
            ports.extend(local.rsplit(':').next());
        }
    }
    format!(
        "\nTCP connections by state: {states:?}, on {} local ports\n",
        ports.len()
    )
}

/// The words of a caught panic.
fn words(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("a panic with no words")
}

/// One connection's number, and where what happens to it is kept.
struct Seen<'a> {
    number: usize,
    happened: &'a Mutex<Happened>,
}

impl Seen<'_> {
    fn note(&self, what: &str) {
        self.happened
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((millis(), format!("stand-in #{}: {what}", self.number)));
    }

    /// Keeps the error `result` holds, naming what the stand-in was doing.
    fn tried<T>(&self, doing: &str, result: std::io::Result<T>) -> std::io::Result<T> {
        if let Err(err) = &result {
            self.note(&format!("{doing} failed: {err} ({:?})", err.kind()));
        }
        result
    }
}

#[derive(Debug, Default)]
struct State {
    log: Vec<Logged>,
    /// Drops the connection on this `rows` request, counted from 1.
    drop_rows: Option<usize>,
    rows_seen: usize,
}

/// The stand-in endpoint and the origin the tabs load from.
#[derive(Debug)]
pub(crate) struct StandIn {
    /// `http://127.0.0.1:<port>`.
    pub(crate) origin: String,
    /// The SQLite file the endpoint answers from.
    pub(crate) db: PathBuf,
    state: Arc<Mutex<State>>,
    happened: Arc<Mutex<Happened>>,
}

impl StandIn {
    /// Starts the stand-in on a free port, answering from `db`. With `app`,
    /// the tabs load that app's folder instead of the repo's files.
    pub(crate) fn start(db: PathBuf, app: Option<PathBuf>) -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(|err| err.to_string())?;
        let origin = format!(
            "http://127.0.0.1:{}",
            listener.local_addr().map_err(|err| err.to_string())?.port()
        );
        let state = Arc::new(Mutex::new(State::default()));
        let happened = Arc::default();
        let (shared, seen, file) = (Arc::clone(&state), Arc::clone(&happened), db.clone());
        std::thread::spawn(move || {
            let mut number = 0;
            let ended = catch_unwind(AssertUnwindSafe(|| {
                for stream in listener.incoming() {
                    number += 1;
                    let connection = Seen {
                        number,
                        happened: &seen,
                    };
                    let Ok(stream) = connection.tried("accept", stream) else {
                        continue;
                    };
                    ACCEPTED.fetch_add(1, Ordering::Relaxed);
                    connection.note(&match stream.peer_addr() {
                        Ok(peer) => format!("accepted from {peer}"),
                        Err(err) => format!("accepted, its peer unknown: {err}"),
                    });
                    let (state, seen) = (Arc::clone(&shared), Arc::clone(&seen));
                    let (file, app) = (file.clone(), app.clone());
                    std::thread::spawn(move || {
                        let connection = Seen {
                            number,
                            happened: &seen,
                        };
                        let served = catch_unwind(AssertUnwindSafe(|| {
                            serve(stream, &state, &file, app.as_deref(), &connection)
                        }));
                        // `serve` owned the stream, so it is closed by now.
                        connection.note(&match served {
                            Ok(Ok(())) => "closed".to_owned(),
                            Ok(Err(err)) => format!("closed on the error {err}"),
                            Err(panic) => format!("closed on a panic: {}", words(&*panic)),
                        });
                    });
                }
            }));
            Seen {
                number,
                happened: &seen,
            }
            .note(&match ended {
                Ok(()) => "accepting ended".to_owned(),
                Err(panic) => format!("accepting ended on a panic: {}", words(&*panic)),
            });
        });
        Ok(Self {
            origin,
            db,
            state,
            happened,
        })
    }

    /// What happened to every connection so far.
    pub(crate) fn happened(&self) -> Happened {
        self.happened
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Every request recorded so far.
    pub(crate) fn log(&self) -> Vec<Logged> {
        self.state().log.clone()
    }

    /// Drops the connection on the `n`th `rows` request from now; `None`
    /// keeps every connection whole. Set it before a tab opens: a browser
    /// sends a request again when a connection it used before drops, so until
    /// it is `None` every answer closes its connection.
    pub(crate) fn drop_rows(&self, n: Option<usize>) {
        let mut state = self.state();
        state.drop_rows = n;
        state.rows_seen = 0;
    }
}

const ROOT: &str = env!("CARGO_MANIFEST_DIR");

/// The page the tabs load: the bridges import nanostores and zustand by
/// name, and nanostores reads `process.env.NODE_ENV`, as an app's bundler
/// would resolve and replace them.
const PAGE: &str = concat!(
    "<!doctype html><title>smugglr</title>",
    "<script>globalThis.process = { env: { NODE_ENV: 'development' } };</script>",
    r#"<script type="importmap">{"imports": {"#,
    r#""nanostores": "/node_modules/nanostores/index.js", "#,
    r#""zustand/vanilla": "/node_modules/zustand/esm/vanilla.mjs"}}</script>"#,
);

/// Where each path the tabs load is served from: the app's folder when
/// there is one, else the repo's files.
fn served(path: &str, app: Option<&Path>) -> Option<PathBuf> {
    if let Some(app) = app {
        let rest = path.trim_start_matches('/');
        let rest = if rest.is_empty() { "index.html" } else { rest };
        return (!rest.contains("..")).then(|| app.join(rest));
    }
    let packages = Path::new(ROOT).join("../../packages");
    let web = packages.join("web");
    let routes = [
        (
            "/node_modules/nanostores/",
            packages.join("nanostores/node_modules/nanostores"),
        ),
        (
            "/node_modules/zustand/",
            packages.join("zustand/node_modules/zustand"),
        ),
        ("/nanostores/", packages.join("nanostores/src")),
        ("/zustand/", packages.join("zustand/src")),
        ("/web/engine/", Path::new(ROOT).join("pkg")),
        (
            "/web/sqlite/",
            web.join("node_modules/@sqlite.org/sqlite-wasm/dist"),
        ),
        ("/web/", web.join("src")),
    ];
    let (prefix, folder) = routes
        .into_iter()
        .find(|(prefix, _)| path.starts_with(prefix))?;
    let rest = &path[prefix.len()..];
    (!rest.contains("..")).then(|| folder.join(rest))
}

/// The file `path` is served from, and its bytes.
fn file(path: &str, app: Option<&Path>, seen: &Seen<'_>) -> Option<(Vec<u8>, PathBuf)> {
    let file = served(path, app)?;
    let doing = format!("reading {}", file.display());
    let bytes = seen.tried(&doing, std::fs::read(&file)).ok()?;
    Some((bytes, file))
}

fn kind(path: &Path) -> &'static str {
    match path.extension().and_then(|ext| ext.to_str()) {
        Some("js" | "mjs") => "text/javascript",
        Some("wasm") => "application/wasm",
        Some("html") => "text/html",
        _ => "application/octet-stream",
    }
}

fn respond(
    stream: &mut TcpStream,
    seen: &Seen<'_>,
    keep: bool,
    status: &str,
    kind: &str,
    body: &[u8],
) -> std::io::Result<()> {
    seen.note(&format!("answering {status}, {} bytes", body.len()));
    let connection = if keep { "keep-alive" } else { "close" };
    let mut answer = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\
         Cross-Origin-Opener-Policy: same-origin\r\nCross-Origin-Embedder-Policy: require-corp\r\n\
         Cross-Origin-Resource-Policy: same-origin\r\nCache-Control: no-store\r\n\
         Connection: {connection}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    answer.extend_from_slice(body);
    // One write, so no part of an answer waits for the browser to
    // acknowledge the part before it.
    seen.tried("answering", stream.write_all(&answer))?;
    seen.note("answered");
    Ok(())
}

/// Answers a connection's requests, one after another, until the browser
/// closes it: a scenario then opens a few connections, not one per request.
fn serve(
    mut stream: TcpStream,
    state: &Mutex<State>,
    db: &Path,
    app: Option<&Path>,
    seen: &Seen<'_>,
) -> std::io::Result<()> {
    seen.tried("setting no delay", stream.set_nodelay(true))?;
    let mut reader = BufReader::new(seen.tried("cloning the stream", stream.try_clone())?);
    while serve_one(&mut stream, &mut reader, state, db, app, seen)? {}
    Ok(())
}

/// Reads a request's headers, their names in lower case.
fn headers(
    reader: &mut BufReader<TcpStream>,
    seen: &Seen<'_>,
) -> std::io::Result<BTreeMap<String, String>> {
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        let read = seen.tried("reading the headers", reader.read_line(&mut header))?;
        if read == 0 {
            seen.note("the request ended before its headers did");
        }
        if read == 0 || header.trim().is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    Ok(headers)
}

/// Answers the connection's next request; false when there is none, or the
/// connection closes after it.
fn serve_one(
    stream: &mut TcpStream,
    reader: &mut BufReader<TcpStream>,
    state: &Mutex<State>,
    db: &Path,
    app: Option<&Path>,
    seen: &Seen<'_>,
) -> std::io::Result<bool> {
    let mut line = String::new();
    if seen.tried("reading the request line", reader.read_line(&mut line))? == 0 {
        return Ok(false);
    }
    let keep = state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .drop_rows
        .is_none();
    let mut parts = line.split_whitespace();
    let (method, path) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    // A query string names no file.
    let path = path.split('?').next().unwrap_or(path);
    let headers = headers(reader, seen)?;
    seen.note(&format!(
        "asked {:?}, content-length {:?}",
        line.trim_end(),
        headers.get("content-length")
    ));
    let length = headers
        .get("content-length")
        .and_then(|length| length.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    seen.tried("reading the body", reader.read_exact(&mut body))?;
    match (method, path) {
        ("GET", "/") if app.is_none() => {
            respond(stream, seen, keep, "200 OK", "text/html", PAGE.as_bytes())
        }
        ("GET", _) => match file(path, app, seen) {
            Some((bytes, file)) => respond(stream, seen, keep, "200 OK", kind(&file), &bytes),
            None => respond(
                stream,
                seen,
                keep,
                "404 Not Found",
                "text/plain",
                b"missing",
            ),
        },
        ("POST", "/endpoint") => {
            let body = String::from_utf8_lossy(&body).into_owned();
            let request: Json = serde_json::from_str(&body).unwrap_or_else(|err| {
                seen.note(&format!("the body is not JSON: {err}"));
                Json::Null
            });
            let op = request["op"].as_str().unwrap_or_default().to_owned();
            seen.note(&format!("read the body, op {op:?}"));
            let drop = {
                let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
                state.log.push(Logged {
                    body,
                    tab: headers.get("x-tab").cloned().unwrap_or_default(),
                });
                if op == "rows" {
                    state.rows_seen += 1;
                }
                op == "rows" && state.drop_rows == Some(state.rows_seen)
            };
            if drop {
                // The connection drops with no answer.
                seen.note("dropping the connection, as the scenario asked");
                let shut = stream.shutdown(std::net::Shutdown::Both);
                return seen.tried("dropping the connection", shut).map(|()| false);
            }
            match answer(db, &request) {
                Ok(json) => respond(
                    stream,
                    seen,
                    keep,
                    "200 OK",
                    "application/json",
                    json.to_string().as_bytes(),
                ),
                Err(err) => {
                    seen.note(&format!("the endpoint refuses: {err}"));
                    respond(
                        stream,
                        seen,
                        keep,
                        "400 Bad Request",
                        "text/plain",
                        err.as_bytes(),
                    )
                }
            }
        }
        _ => respond(
            stream,
            seen,
            keep,
            "404 Not Found",
            "text/plain",
            b"missing",
        ),
    }?;
    Ok(keep)
}

fn texts(json: &Json) -> Result<Vec<String>, String> {
    json.as_array()
        .and_then(|items| {
            items
                .iter()
                .map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .ok_or_else(|| format!("{json} is not a list of text"))
}

fn hash(json: &Json) -> Result<Option<[u8; 16]>, String> {
    match json {
        Json::Null => Ok(None),
        json => json
            .as_str()
            .and_then(unhex)
            .and_then(|bytes| bytes.try_into().ok())
            .map(Some)
            .ok_or_else(|| format!("{json} is not a row hash")),
    }
}

/// Answers one place operation from the endpoint's SQLite file.
fn answer(db: &Path, request: &Json) -> Result<Json, String> {
    let mut place = LocalFile::open(db).map_err(|err| err.to_string())?;
    let tables = place.tables().map_err(|err| err.to_string())?;
    let table = || -> Result<&Table, String> {
        let name = request["table"].as_str().ok_or("no table named")?;
        tables
            .iter()
            .find(|table| table.name == name)
            .ok_or_else(|| format!("no table {name}"))
    };
    let failed = |err: smugglr_place::Error| err.to_string();
    Ok(match request["op"].as_str() {
        Some("tables") => json!(
            tables
                .iter()
                .map(|table| json!({
                    "name": table.name,
                    "columns": table.columns,
                    "types": table.types,
                    "key": table.key,
                    "self_keyed": table.self_keyed,
                }))
                .collect::<Vec<_>>()
        ),
        Some("hashes") => json!(
            place
                .hashes(table()?)
                .map_err(failed)?
                .into_iter()
                .map(|(key, hash)| json!([key, hex(&hash)]))
                .collect::<Vec<_>>()
        ),
        Some("weights") => json!(
            place
                .weights(table()?)
                .map_err(failed)?
                .into_iter()
                .map(|(key, weight)| json!([key, weight]))
                .collect::<Vec<_>>()
        ),
        Some("rows") => {
            let keys = request["keys"]
                .as_array()
                .ok_or("no keys")?
                .iter()
                .map(texts)
                .collect::<Result<Vec<_>, String>>()?;
            json!(place.rows(table()?, &keys).map_err(failed)?)
        }
        Some("write") => {
            let table = table()?;
            let changes = request["changes"]
                .as_array()
                .ok_or("no changes")?
                .iter()
                .map(|change| {
                    Ok(Change {
                        op: match change["op"].as_str() {
                            Some("up") => Op::Up,
                            Some("down") => Op::Down,
                            Some("upsert") => Op::Upsert,
                            _ => return Err(format!("{change} has no op")),
                        },
                        table: table.name.clone(),
                        key: texts(&change["key"])?,
                        from: hash(&change["from"])?,
                        to: hash(&change["to"])?,
                        values: texts(&change["values"])?,
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            json!(place.write(table, &changes).map_err(failed)?)
        }
        _ => return Err(format!("{request} names no place operation")),
    })
}
