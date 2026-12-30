//! libSQL's adapter: a [`Transport`] for the HTTP-SQL place, so
//! `libsql://<host>` is a place, at Turso, at Bunny Database or on a server
//! of your own.
//!
//! The adapter takes each HTTP-SQL request and speaks `POST /v2/pipeline`
//! underneath, with the token as a bearer token. Every request stands alone:
//! a batch in one transaction is one libSQL `batch`, each step conditional
//! on the one before, and no session is held open, since Bunny offers none.
//!
//! libSQL's SQLite is an older one, whose `quote()` text of a REAL is not a
//! local file's for the same number, and can name another number when read
//! back. So the place reads and compares a REAL as the number
//! ([`HttpSql::typed_reals`]), and its text is the local SQLite's own.

use rusqlite::Connection;
use serde_json::{Value as Json, json};

use crate::http_sql::{TOO_LARGE, Transport};
use crate::{Error, HttpSql};

/// The variable holding the token, where the config names no other.
pub const AUTH_TOKEN: &str = "LIBSQL_AUTH_TOKEN";

/// The most bytes a libSQL server answers with, by default.
const ANSWER_LIMIT: u64 = 10_000_000;

/// The largest value whose `quote()` text a libSQL server makes: half of the
/// 5,000,000 bytes it allows a value or a sorted row, for a blob's hex, less
/// 5% headroom, as for D1.
const VALUE_LIMIT: u64 = 2_375_000;

/// What a libSQL address may be. The one refused is never printed, since it
/// may carry a token.
const ADDRESS: &str = "a libSQL place is libsql://<host>, or libsql://<host>:<port>?tls=0 for a \
     server without TLS. This address has something else in it, not shown here in case it is a \
     token; a token goes in a variable";

/// A libSQL database, by its server's host.
pub struct Libsql {
    url: String,
    token: Option<String>,
    /// The variable the token comes from.
    var: String,
    agent: ureq::Agent,
}

/// Without the token.
impl std::fmt::Debug for Libsql {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Libsql")
            .field("url", &self.url)
            .field("var", &self.var)
            .finish_non_exhaustive()
    }
}

impl Libsql {
    /// The place at `address`, its token from the variable `var`. Nothing is
    /// sent until the place is read.
    ///
    /// # Errors
    /// When `address` is not `libsql://<host>` or
    /// `libsql://<host>:<port>?tls=0`, and [`Error::Missing`], naming the
    /// variable, when a server with TLS has no token.
    pub fn open(address: &str, var: &str) -> Result<HttpSql, Error> {
        let (server, _) = server(address).ok_or_else(|| Error::Adapter(ADDRESS.to_owned()))?;
        let url = format!("{server}/v2/pipeline");
        // A token read from a file often brings the end of its line.
        let token = std::env::var(var).map(|token| token.trim().to_owned());
        let token = token.ok().filter(|token| !token.is_empty());
        if token.is_none() && url.starts_with("https") {
            return Err(Error::Missing {
                address: address.to_owned(),
                var: var.to_owned(),
            });
        }
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .build()
            .into();
        let service = Self {
            url,
            token,
            var: var.to_owned(),
            agent,
        };
        Ok(HttpSql::through(address, Box::new(service)).typed_reals(real_text))
    }
}

/// The server at an `address` of a host and `?tls=0` where it has no TLS, as
/// a URL, and its port when given; `None` when it is not one.
pub(crate) fn server(address: &str) -> Option<(String, Option<u16>)> {
    let (_, rest) = address.split_once("://")?;
    let (host, tls) = match rest.split_once('?') {
        None => (rest, true),
        Some((host, "tls=0")) => (host, false),
        Some(_) => return None,
    };
    let host = host.strip_suffix('/').unwrap_or(host);
    let (name, port) = match host.rsplit_once(':') {
        Some((name, port)) => (name, Some(port.parse().ok()?)),
        None => (host, None),
    };
    let named = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-');
    if name.is_empty() || !name.chars().all(named) || (!tls && port.is_none()) {
        return None;
    }
    let scheme = if tls { "https" } else { "http" };
    Some((format!("{scheme}://{host}"), port))
}

/// The `quote()` text of `real`, as the local SQLite writes it.
fn real_text(real: f64) -> Result<String, String> {
    thread_local! {
        static SQLITE: rusqlite::Result<Connection> = Connection::open_in_memory();
    }
    SQLITE.with(|sqlite| {
        let sqlite = sqlite.as_ref().map_err(ToString::to_string)?;
        sqlite
            .prepare_cached("SELECT quote(?1)")
            .and_then(|mut quote| quote.query_row([real], |row| row.get(0)))
            .map_err(|err| err.to_string())
    })
}

/// An HTTP-SQL statement as libSQL takes it.
fn statement(statement: &Json) -> Result<Json, String> {
    let params = statement["params"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    let args = params.iter().map(arg).collect::<Result<Vec<Json>, _>>()?;
    Ok(json!({"sql": statement["sql"], "args": args}))
}

/// An HTTP-SQL parameter as a libSQL value.
fn arg(param: &Json) -> Result<Json, String> {
    Ok(match param {
        Json::Null => json!({"type": "null"}),
        Json::Number(n) if n.is_f64() => json!({"type": "float", "value": n}),
        Json::Number(n) => json!({"type": "integer", "value": n.to_string()}),
        Json::String(text) => json!({"type": "text", "value": text}),
        tagged if tagged["$type"] == "bigint" => {
            json!({"type": "integer", "value": tagged["$value"]})
        }
        tagged if tagged["$type"] == "blob" => {
            json!({"type": "blob", "base64": tagged["$value"]})
        }
        other => return Err(format!("libSQL cannot take {other}")),
    })
}

/// A libSQL value as HTTP-SQL's: a REAL always a number with a fraction or
/// an exponent, whatever the service wrote, and an integer never one.
fn value(value: &Json) -> Result<Json, String> {
    let given = match value["type"].as_str() {
        Some("null") => Some(Json::Null),
        Some("integer") => value["value"]
            .as_str()
            .and_then(|digits| digits.parse::<i64>().ok())
            .map(Json::from),
        Some("float") => value["value"]
            .as_f64()
            .and_then(serde_json::Number::from_f64)
            .map(Json::Number),
        Some("text") => value["value"].as_str().map(Json::from),
        Some("blob") => value["base64"]
            .as_str()
            .map(|bytes| json!({"$type": "blob", "$value": bytes})),
        _ => None,
    };
    given.ok_or_else(|| format!("libSQL answered {value} where a value was due"))
}

/// A libSQL statement's result as HTTP-SQL's. Any other shape is an error,
/// never an empty result: rows read as missing would look deleted.
fn answer(result: &Json) -> Result<Json, String> {
    let rows = result["rows"]
        .as_array()
        .ok_or_else(|| format!("libSQL answered a statement without rows: {result}"))?
        .iter()
        .map(|row| {
            row.as_array()
                .ok_or_else(|| format!("libSQL answered with the row {row}"))?
                .iter()
                .map(value)
                .collect::<Result<Vec<Json>, String>>()
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(json!({"rows": rows, "rowsAffected": result["affected_row_count"]}))
}

/// `statements` as the steps of a libSQL batch: with `atomic`, in one
/// transaction, where a step runs only when the one before it did, and one
/// that is not committed is rolled back.
fn steps(statements: &[Json], atomic: bool) -> Result<Vec<Json>, String> {
    let given = statements.iter().map(statement);
    if !atomic {
        return given.map(|stmt| Ok(json!({"stmt": stmt?}))).collect();
    }
    let run = |sql: &str| Ok(json!({"sql": sql}));
    let mut steps = [run("BEGIN IMMEDIATE")]
        .into_iter()
        .chain(given)
        .chain([run("COMMIT")])
        .enumerate()
        .map(|(i, stmt)| {
            let mut step = json!({"stmt": stmt?});
            if let Some(before) = i.checked_sub(1) {
                step["condition"] = json!({"type": "ok", "step": before});
            }
            Ok(step)
        })
        .collect::<Result<Vec<Json>, String>>()?;
    let committed = json!({"type": "ok", "step": steps.len() - 1});
    steps.push(json!({
        "stmt": {"sql": "ROLLBACK"},
        "condition": {"type": "not", "cond": committed},
    }));
    Ok(steps)
}

/// What libSQL refused, as HTTP-SQL's error envelope.
fn refused(error: &Json) -> (bool, Json) {
    let code = match error["code"].as_str() {
        Some("RESPONSE_TOO_LARGE" | "SQLITE_TOOBIG") => TOO_LARGE,
        Some(code) => code,
        None => "error",
    };
    let message = error["message"]
        .as_str()
        .map_or_else(|| error.to_string(), str::to_owned);
    (false, json!({"error": {"code": code, "message": message}}))
}

impl Transport for Libsql {
    fn send(&self, request: &Json) -> Result<(bool, Json), String> {
        let (statements, single) = match request["batch"].as_array() {
            Some(batch) => (batch.as_slice(), false),
            None => (std::slice::from_ref(request), true),
        };
        let atomic = request["atomic"] == json!(true);
        let steps = steps(statements, atomic)?;
        let body = json!({"requests": [
            {"type": "batch", "batch": {"steps": steps}},
            {"type": "close"},
        ]});
        let mut post = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json");
        if let Some(token) = &self.token {
            post = post.header("Authorization", format!("Bearer {token}"));
        }
        let mut response = post.send(body.to_string()).map_err(|err| err.to_string())?;
        let status = response.status();
        if matches!(status.as_u16(), 401 | 403) {
            let var = &self.var;
            return Err(if self.token.is_some() {
                format!("the service refused the token in {var} ({status})")
            } else {
                format!("the service needs a token, and {var} is not set ({status})")
            });
        }
        let text = response
            .body_mut()
            .with_config()
            .limit(u64::MAX)
            .read_to_string()
            .map_err(|err| err.to_string())?;
        let envelope: Json = serde_json::from_str(&text)
            .map_err(|err| format!("libSQL answered {status} with no JSON ({err}): {text}"))?;
        if !status.is_success() {
            return Ok(refused(&envelope));
        }
        let first = &envelope["results"][0];
        if first["type"] == "error" {
            return Ok(refused(&first["error"]));
        }
        let result = &first["response"]["result"];
        // A step that failed is named here, in an answer that says ok.
        let errors = result["step_errors"].as_array().into_iter().flatten();
        if let Some(error) = errors.into_iter().find(|error| !error.is_null()) {
            return Ok(refused(error));
        }
        let results = result["step_results"]
            .as_array()
            .filter(|results| results.len() == steps.len())
            .ok_or("libSQL answered a batch without a result for each statement")?;
        let mut results = results[usize::from(atomic)..][..statements.len()]
            .iter()
            .map(answer)
            .collect::<Result<Vec<Json>, String>>()?;
        Ok((
            true,
            if single {
                results.remove(0)
            } else {
                json!({ "results": results })
            },
        ))
    }

    fn value_limit(&self) -> u64 {
        VALUE_LIMIT
    }

    fn answer_limit(&self) -> Option<u64> {
        Some(ANSWER_LIMIT)
    }
}
