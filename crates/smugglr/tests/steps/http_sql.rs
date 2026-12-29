//! Steps for places that speak HTTP-SQL, and the local HTTP-SQL service they
//! run against: a SQLite file behind a small server in this test process.
//!
//! The server speaks the parts of HTTP-SQL 0.0.1 smugglr uses: one statement
//! or a batch, `atomic`, tagged `bigint` parameters, and the success and
//! error envelopes, emitting integers beyond 2^53 as tagged `bigint`.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Mutex;

use rstest_bdd_macros::{given, then, when};
use rusqlite::types::Value;
use rusqlite::{Connection, params_from_iter};
use serde_json::{Value as Json, json};
use smugglr_place::{HttpSql, Place};

use crate::setup::{NOTES, THREE_NOTES, World, rows_of};

/// The largest integer a JSON number carries exactly.
const JSON_SAFE: i64 = (1 << 53) - 1;

/// Serves the SQLite file at `path` over HTTP-SQL on this machine until the
/// test process ends, and returns its address.
fn serve(path: &str) -> Result<String, String> {
    serve_until(path, false, usize::MAX)
}

/// The largest answer each service gave, by its address.
static LARGEST: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

fn largest(address: &str) -> usize {
    LARGEST
        .lock()
        .map_or(0, |largest| largest.get(address).copied().unwrap_or(0))
}

/// Serves the SQLite file at `path` as [`serve`] does; when `drops`, once it
/// has answered one atomic batch (a write) it drops every later connection
/// unanswered, as a service whose connection is lost. An answer of more than
/// `most` bytes is refused with HTTP-SQL's `payload_too_large`.
fn serve_until(path: &str, drops: bool, most: usize) -> Result<String, String> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|err| err.to_string())?;
    let address = listener.local_addr().map_err(|err| err.to_string())?;
    let url = format!("http://{address}/");
    let (path, at) = (path.to_owned(), url.clone());
    std::thread::spawn(move || {
        let mut written = false;
        for stream in listener.incoming().flatten() {
            let wrote = answer(stream, &path, &at, drops && written, most);
            written |= wrote.unwrap_or(false);
        }
    });
    Ok(url)
}

/// Reads one request and, unless `dropped`, answers it. Returns whether it
/// answered an atomic batch.
fn answer(
    mut stream: TcpStream,
    path: &str,
    at: &str,
    dropped: bool,
    most: usize,
) -> std::io::Result<bool> {
    let mut reader = BufReader::new(stream.try_clone()?);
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
    if dropped {
        return Ok(false);
    }
    let request: Result<Json, String> =
        serde_json::from_slice(&body).map_err(|err| err.to_string());
    let atomic = request
        .as_ref()
        .is_ok_and(|request| request["atomic"].as_bool() == Some(true));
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
    )?;
    Ok(atomic && status == "200 OK")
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

#[given("a target that drops its connection after the run has written some rows")]
fn dropping_target(world: &World) -> Result<(), String> {
    world
        .source
        .set(world.place("field.db", &format!("{NOTES}; {THREE_NOTES}"))?);
    let path = world.place("service.db", NOTES)?;
    world.service.set(path.clone());
    // The write lands; the read-back after it finds the connection gone.
    world.target.set(serve_until(&path, true, usize::MAX)?);
    Ok(())
}

#[when("the agent runs smugglr sync --json on the source and that target")]
fn sync_json_on_that_target(world: &World) -> Result<(), String> {
    world.sync(&["--json"]).map(|_| ())
}

#[then("the record names the tables and keys of the rows written before the connection dropped")]
fn names_what_was_written(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let record: Json = serde_json::from_str(&printed)
        .map_err(|err| format!("smugglr printed no record ({err}): {printed:?}"))?;
    let path = world.service.get().ok_or("no service")?;
    // The service held no notes before the run: each it holds now was written.
    let held: Vec<Json> = Connection::open(&path)
        .and_then(|connection| {
            connection
                .prepare("SELECT id FROM notes ORDER BY id")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<String>>>()
        })
        .map_err(|err| format!("{path}: {err}"))?
        .into_iter()
        .map(Json::String)
        .collect();
    // The table being written stops, naming the rows it wrote.
    let notes = &record["tables"]["notes"];
    let named = notes["rows"].as_array().cloned().unwrap_or_default();
    let tables = record["tables"].as_object().map(serde_json::Map::len);
    if !held.is_empty() && notes["status"] == "stopped" && named == held && tables == Some(1) {
        Ok(())
    } else {
        Err(format!(
            "the service holds {held:?}; the record is {record}, exit {:?}",
            output.status.code()
        ))
    }
}

#[given(
    "a local file and a service that speaks HTTP-SQL, where the file has rows the service lacks"
)]
fn file_and_service(world: &World) -> Result<(), String> {
    world
        .source
        .set(world.place("field.db", &format!("{NOTES}; {THREE_NOTES}"))?);
    world.target.set(service(world, "service.db", NOTES)?);
    Ok(())
}

#[given(
    "a service that speaks HTTP-SQL holding a row with the integer {integer}, and a local file without it"
)]
fn service_with_integer(world: &World, integer: i64) -> Result<(), String> {
    let rows = format!("{NOTES}; INSERT INTO notes VALUES ('big', 'whole', {integer})");
    world.source.set(service(world, "service.db", &rows)?);
    world.target.set(world.place("field.db", NOTES)?);
    Ok(())
}

#[when("the agent runs smugglr sync on the service and the file")]
fn sync_service_and_file(world: &World) -> Result<(), String> {
    world.sync_ok()
}

#[then("the file's row holds {integer}")]
fn file_row_holds(world: &World, integer: i64) -> Result<(), String> {
    let path = world.target.get().ok_or("no file")?;
    let held = rows_of(&path, "SELECT created_at FROM notes WHERE id = 'big'")?;
    let want = vec![vec![format!("{:?}", Value::Integer(integer))]];
    if held == want {
        Ok(())
    } else {
        Err(format!("the file holds {held:?}, not {integer}"))
    }
}

/// Notes whose rows take about 300 kB of JSON.
const MANY_NOTES: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
     WHERE i < 3000) INSERT INTO notes SELECT 'n' || i, 'note ' || i, i FROM n";

/// The most bytes an answer carries in these scenarios.
const FEW: usize = 20_000;

#[given("a local file and a service whose answers are smaller than its table of notes")]
fn service_of_small_answers(world: &World) -> Result<(), String> {
    let path = world.place("service.db", &format!("{NOTES}; {MANY_NOTES}"))?;
    world.source.set(serve_until(&path, false, FEW)?);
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
        bytes @ 1..=FEW => {
            // Pages, not single rows.
            if bytes > FEW / 10 {
                Ok(())
            } else {
                Err(format!("the largest answer was only {bytes} bytes"))
            }
        }
        bytes => Err(format!("the service gave an answer of {bytes} bytes")),
    }
}
