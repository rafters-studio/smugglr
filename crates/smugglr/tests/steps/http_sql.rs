//! Steps for places that speak HTTP-SQL, and the local HTTP-SQL service they
//! run against: a SQLite file behind a small server in this test process.
//!
//! The server speaks the parts of HTTP-SQL 0.0.1 smugglr uses: one statement
//! or a batch, `atomic`, tagged `bigint` and `blob` parameters, and the success and
//! error envelopes, emitting integers beyond 2^53 as tagged `bigint`.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use rstest_bdd_macros::{given, then};
use rusqlite::types::Value;
use rusqlite::{Connection, params_from_iter};
use serde_json::{Value as Json, json};
use smugglr_place::{HttpSql, Place};

use crate::setup::{NOTES, World, rows_of};

/// The largest integer a JSON number carries exactly.
const JSON_SAFE: i64 = (1 << 53) - 1;

/// Serves the SQLite file at `path` over HTTP-SQL on this machine until the
/// test process ends, and returns its address.
fn serve(path: &str) -> Result<String, String> {
    serve_within(path, usize::MAX)
}

/// The largest answer each service gave, by its address.
static LARGEST: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

fn largest(address: &str) -> usize {
    LARGEST
        .lock()
        .map_or(0, |largest| largest.get(address).copied().unwrap_or(0))
}

/// Serves the SQLite file at `path` as [`serve`] does; an answer of more
/// than `most` bytes is refused with HTTP-SQL's `payload_too_large`.
fn serve_within(path: &str, most: usize) -> Result<String, String> {
    Server::start(path, most).map(|(url, _)| url)
}

/// What a server does with what it is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Power {
    /// It answers.
    On,
    /// It takes this many writes, and goes silent at the next, not made.
    SilentAt(usize),
    /// It takes this many writes, and goes silent once the last is made.
    SilentAfter(usize),
    /// It takes this many writes, then closes each connection unanswered.
    ClosesAfter(usize),
}

/// A server whose power the test holds.
#[derive(Debug, Clone)]
pub(crate) struct Server(Arc<Mutex<State>>);

#[derive(Debug)]
struct State {
    power: Power,
    /// The writes taken since the power was set.
    writes: usize,
    /// The connections it is silent on, open still.
    silent: Vec<TcpStream>,
}

/// What a server does with one request.
enum Act {
    Answer,
    Close,
    /// Runs it or not, and says nothing.
    Silent(bool),
}

impl Server {
    /// Serves the SQLite file at `path` until the test process ends.
    pub(crate) fn start(path: &str, most: usize) -> Result<(String, Self), String> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(|err| err.to_string())?;
        let address = listener.local_addr().map_err(|err| err.to_string())?;
        let url = format!("http://{address}/");
        let server = Self(Arc::new(Mutex::new(State {
            power: Power::On,
            writes: 0,
            silent: Vec::new(),
        })));
        let (path, at, state) = (path.to_owned(), url.clone(), server.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let _ = answer(stream, &path, &at, &state, most);
            }
        });
        Ok((url, server))
    }

    /// Sets the power, and closes the connections it was silent on.
    pub(crate) fn set(&self, power: Power) {
        if let Ok(mut state) = self.0.lock() {
            *state = State {
                power,
                writes: 0,
                silent: Vec::new(),
            };
        }
    }

    /// Whether it has gone silent on a request.
    pub(crate) fn is_silent(&self) -> bool {
        self.0.lock().is_ok_and(|state| !state.silent.is_empty())
    }

    fn act(&self, write: bool) -> Act {
        let Ok(mut state) = self.0.lock() else {
            return Act::Close;
        };
        let before = state.writes;
        state.writes += usize::from(write);
        match state.power {
            Power::SilentAt(taken) if write && before == taken => Act::Silent(false),
            Power::SilentAfter(taken) if write && before + 1 == taken => Act::Silent(true),
            Power::ClosesAfter(taken) if before >= taken => Act::Close,
            _ => Act::Answer,
        }
    }
}

/// Reads one request and does with it what `server` says.
fn answer(
    mut stream: TcpStream,
    path: &str,
    at: &str,
    server: &Server,
    most: usize,
) -> std::io::Result<()> {
    // Never a second handle (`try_clone`), as in the D1 stand-in's `answer`.
    let mut reader = BufReader::new(&stream);
    let mut length = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 || line.trim().is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap_or(0);
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    let request: Result<Json, String> =
        serde_json::from_slice(&body).map_err(|err| err.to_string());
    let atomic = request
        .as_ref()
        .is_ok_and(|request| request["atomic"].as_bool() == Some(true));
    let act = server.act(atomic);
    if matches!(act, Act::Close) {
        return Ok(());
    }
    if let Act::Silent(run) = act {
        if run {
            let _ = request.and_then(|request| execute(path, &request));
        }
        if let Ok(mut state) = server.0.lock() {
            state.silent.push(stream);
        }
        return Ok(());
    }
    let (status, envelope) = match request.and_then(|request| execute(path, &request)) {
        Ok(envelope) => ("200 OK", envelope),
        Err(message) => (
            "400 Bad Request",
            json!({"error": {"code": "sql_error", "message": message}}),
        ),
    };
    let (mut status, mut envelope) = (status, envelope.to_string());
    if envelope.len() > most {
        status = "413 Content Too Large";
        envelope = json!({"error": {
            "code": "payload_too_large", "message": format!("the answer is over {most} bytes"),
        }})
        .to_string();
    }
    if let Ok(mut largest) = LARGEST.lock() {
        let held = largest.entry(at.to_owned()).or_default();
        *held = envelope.len().max(*held);
    }
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: application/http-sql+json\r\n\
         Http-Sql-Version: 0.0.1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{envelope}",
        envelope.len()
    )
}

fn execute(path: &str, request: &Json) -> Result<Json, String> {
    let connection = Connection::open(path).map_err(|err| err.to_string())?;
    if let Some(sql) = request["sql"].as_str() {
        return statement(&connection, sql, &request["params"]);
    }
    let batch = request["batch"].as_array().ok_or("neither sql nor batch")?;
    let atomic = request["atomic"].as_bool().unwrap_or(false);
    let sql = |text: &str| {
        connection
            .execute_batch(text)
            .map_err(|err| err.to_string())
    };
    if atomic {
        sql("BEGIN")?;
    }
    let results = batch
        .iter()
        .map(|each| {
            statement(
                &connection,
                each["sql"].as_str().unwrap_or(""),
                &each["params"],
            )
        })
        .collect::<Result<Vec<Json>, String>>();
    match results {
        Ok(results) => {
            if atomic {
                sql("COMMIT")?;
            }
            Ok(json!({"results": results}))
        }
        Err(message) => {
            if atomic {
                sql("ROLLBACK")?;
            }
            Err(message)
        }
    }
}

fn param(value: &Json) -> Result<Value, String> {
    Ok(match value {
        Json::Null => Value::Null,
        Json::String(text) => Value::Text(text.clone()),
        Json::Number(n) => n
            .as_i64()
            .map(Value::Integer)
            .or_else(|| n.as_f64().map(Value::Real))
            .ok_or("an unreadable number")?,
        Json::Object(tagged) if tagged.get("$type") == Some(&json!("bigint")) => tagged["$value"]
            .as_str()
            .and_then(|digits| digits.parse().ok())
            .map(Value::Integer)
            .ok_or("an unreadable bigint")?,
        Json::Object(tagged) if tagged.get("$type") == Some(&json!("blob")) => tagged["$value"]
            .as_str()
            .and_then(smugglr_core::hex::unbase64)
            .map(Value::Blob)
            .ok_or("an unreadable blob")?,
        other => return Err(format!("this service does not take {other}")),
    })
}

fn emit(value: Value) -> Result<Json, String> {
    Ok(match value {
        Value::Null => Json::Null,
        Value::Integer(integer) if (-JSON_SAFE..=JSON_SAFE).contains(&integer) => json!(integer),
        Value::Integer(integer) => json!({"$type": "bigint", "$value": integer.to_string()}),
        Value::Real(real) => json!(real),
        Value::Text(text) => Json::String(text),
        Value::Blob(_) => return Err("this service does not return blobs".to_owned()),
    })
}

fn statement(connection: &Connection, sql: &str, params: &Json) -> Result<Json, String> {
    let error = |err: rusqlite::Error| err.to_string();
    let params = params
        .as_array()
        .map_or(Ok(Vec::new()), |params| params.iter().map(param).collect())?;
    let mut statement = connection.prepare(sql).map_err(error)?;
    let columns: Vec<String> = statement.column_names().map(str::to_owned).collect();
    if columns.is_empty() {
        let affected = statement.execute(params_from_iter(params)).map_err(error)?;
        return Ok(
            json!({"columns": [], "rows": [], "rowsAffected": affected, "lastInsertId": null}),
        );
    }
    let mut rows = Vec::new();
    let mut found = statement.query(params_from_iter(params)).map_err(error)?;
    while let Some(row) = found.next().map_err(error)? {
        rows.push(
            (0..columns.len())
                .map(|i| row.get::<_, Value>(i).map_err(error).and_then(emit))
                .collect::<Result<Vec<Json>, String>>()?,
        );
    }
    Ok(json!({"columns": columns, "rows": rows, "rowsAffected": 0, "lastInsertId": null}))
}

/// Makes the SQLite file `name` running `sql`, serves it over HTTP-SQL and
/// returns its address; the file's path is kept as the world's service.
pub(crate) fn service(world: &World, name: &str, sql: &str) -> Result<String, String> {
    let path = world.place(name, sql)?;
    world.service.set(path.clone());
    serve(&path)
}

/// Notes whose rows take about 300 kB of JSON.
const MANY_NOTES: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
     WHERE i < 3000) INSERT INTO notes SELECT 'n' || i, 'note ' || i, i FROM n";

/// The most bytes an answer carries in these scenarios.
const FEW: usize = 20_000;

#[given("a local file and a service whose answers are smaller than its table of notes")]
fn service_of_small_answers(world: &World) -> Result<(), String> {
    let path = world.place("service.db", &format!("{NOTES}; {MANY_NOTES}"))?;
    world.source.set(serve_within(&path, FEW)?);
    world.service.set(path);
    world.target.set(world.place("field.db", NOTES)?);
    Ok(())
}

#[given(
    "a service, and a config that sets max_answer for its address below what its table of notes needs"
)]
fn max_answer_for_a_service(world: &World) -> Result<(), String> {
    let address = service(world, "service.db", &format!("{NOTES}; {MANY_NOTES}"))?;
    let config = world.config()?;
    std::fs::create_dir_all(&config).map_err(|err| err.to_string())?;
    std::fs::write(
        config.join("config.toml"),
        format!("[places.\"{address}\"]\nmax_answer = \"20 kB\"\n"),
    )
    .map_err(|err| err.to_string())?;
    world.source.set(address);
    world.target.set(world.place("field.db", NOTES)?);
    Ok(())
}

#[then("the file holds every row of notes")]
fn file_holds_every_note(world: &World) -> Result<(), String> {
    let all = "SELECT * FROM notes ORDER BY id";
    let held = rows_of(&world.target.get().ok_or("no file")?, all)?;
    let want = rows_of(&world.service.get().ok_or("no service")?, all)?;
    if held.len() == 3000 && held == want {
        Ok(())
    } else {
        Err(format!("the file holds {} notes", held.len()))
    }
}

#[then("each row's hash is the same as when the table is read in one answer")]
fn hashes_as_in_one_answer(world: &World) -> Result<(), String> {
    let hashes = |address: &str| -> Result<_, String> {
        let mut place = HttpSql::open(address);
        let tables = place.tables().map_err(|err| err.to_string())?;
        let mut hashes = place.hashes(&tables[0]).map_err(|err| err.to_string())?;
        hashes.sort();
        Ok(hashes)
    };
    let limited = world.source.get().ok_or("no service")?;
    let whole = serve(&world.service.get().ok_or("no service")?)?;
    if hashes(&limited)? != hashes(&whole)? {
        return Err("the hashes differ".to_owned());
    }
    if largest(&limited) <= FEW && largest(&whole) > FEW {
        Ok(())
    } else {
        Err("the table was not read in pages, or fits one answer".to_owned())
    }
}

#[then("no answer the service gave is larger than max_answer")]
fn no_answer_is_larger(world: &World) -> Result<(), String> {
    match largest(&world.source.get().ok_or("no service")?) {
        1..=FEW => Ok(()),
        bytes => Err(format!("the service gave an answer of {bytes} bytes")),
    }
}
