//! rqlite's adapter: a [`Transport`] for the HTTP-SQL place, so
//! `rqlite://<host>:<port>` is a place, at any node of the cluster.
//!
//! The adapter takes each HTTP-SQL request and speaks `POST /db/request`
//! underneath, a batch in one transaction with `?transaction`. Each read is
//! linearizable: the leader answers it, with every write made before it, so
//! no row is read as missing.
//!
//! rqlite takes a text parameter that reads as a blob literal, such as
//! `X'00'`, for the blob. The place compares blobs by such text, so the
//! adapter sends it as its bytes and has the statement make them text again.
//!
//! rqlite writes a REAL of 12.0 as `12`, a blob as base64 and a DATETIME its
//! own way. The place selects every value as its `quote()` text, so none of
//! its reads meet this.

use serde_json::{Value as Json, json};

use crate::http_sql::Transport;
use crate::libsql::server;
use crate::queries::d1::{Kind, typed_params};
use crate::{Error, HttpSql};
use smugglr_core::hex::{base64, unbase64};

/// The variable holding the name and password, where the config names no
/// other.
pub const AUTH: &str = "RQLITE_AUTH";

/// What an rqlite address may be. The one refused is never printed, since it
/// may carry a password.
const ADDRESS: &str = "an rqlite place is rqlite://<host>:<port>, or rqlite://<host>:<port>?tls=0 \
     for a server without TLS. This address is something else, not shown here in case it holds a \
     password; a name and password go in a variable";

/// An rqlite database, by one of its nodes.
pub struct Rqlite {
    server: String,
    /// `name:password`.
    auth: Option<String>,
    /// The variable they come from.
    var: String,
    agent: ureq::Agent,
}

/// Without the name and password.
impl std::fmt::Debug for Rqlite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rqlite")
            .field("server", &self.server)
            .field("var", &self.var)
            .finish_non_exhaustive()
    }
}

impl Rqlite {
    /// The place at `address`, its name and password from the variable
    /// `var`, as `name:password`; none are sent when it is not set. Nothing
    /// is sent until the place is read.
    ///
    /// # Errors
    /// When `address` is not `rqlite://<host>:<port>` or
    /// `rqlite://<host>:<port>?tls=0`.
    pub fn open(address: &str, var: &str) -> Result<HttpSql, Error> {
        let server = server(address)
            .filter(|(_, port)| port.is_some())
            .map(|(server, _)| server)
            .ok_or_else(|| Error::Adapter(ADDRESS.to_owned()))?;
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .build()
            .into();
        // A password read from a file often brings the end of its line; a
        // space may be its own.
        let auth = std::env::var(var).map(|auth| auth.trim_end_matches(['\r', '\n']).to_owned());
        let service = Self {
            server,
            auth: auth.ok().filter(|auth| !auth.is_empty()),
            var: var.to_owned(),
            agent,
        };
        Ok(HttpSql::through(address, Box::new(service)))
    }
}

/// An HTTP-SQL statement as rqlite takes it: the SQL, then its parameters.
fn statement(statement: &Json) -> Result<Json, String> {
    let sql = statement["sql"].as_str().ok_or("a statement without sql")?;
    let params = statement["params"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    let (kinds, params): (Vec<Kind>, Vec<Json>) = params
        .iter()
        .map(param)
        .collect::<Result<Vec<_>, String>>()?
        .into_iter()
        .unzip();
    let sql = Json::from(typed_params(sql, &kinds));
    Ok([sql].into_iter().chain(params).collect())
}

/// An HTTP-SQL parameter as rqlite's: a blob as a list of its bytes, and an
/// integer of any size as a number.
fn param(param: &Json) -> Result<(Kind, Json), String> {
    let refused = || format!("rqlite cannot take {param}");
    let tagged = param["$value"].as_str();
    let given = match param {
        Json::String(text) if reads_as_a_blob(text) => {
            return Ok((Kind::Utf8, json!(text.as_bytes())));
        }
        Json::Null | Json::Number(_) | Json::String(_) => param.clone(),
        _ if param["$type"] == "bigint" => {
            let integer = tagged.and_then(|digits| digits.parse::<i64>().ok());
            json!(integer.ok_or_else(refused)?)
        }
        _ if param["$type"] == "blob" => json!(tagged.and_then(unbase64).ok_or_else(refused)?),
        _ => return Err(refused()),
    };
    Ok((Kind::Text, given))
}

/// Whether rqlite may take `text` for a blob literal; it trims it first.
fn reads_as_a_blob(text: &str) -> bool {
    let text = text.trim();
    (text.starts_with("x'") || text.starts_with("X'")) && text.ends_with('\'')
}

/// An rqlite statement's result as HTTP-SQL's. rqlite leaves out what is
/// empty. A read that finds no rows still names its columns, so a result
/// without them has no `rows` here: read as none found, they would look
/// deleted.
fn answer(result: &Json) -> Json {
    let mut answer = json!({"rowsAffected": result["rows_affected"].as_u64().unwrap_or(0)});
    if result["columns"].is_array() {
        answer["rows"] = result.get("values").cloned().unwrap_or_else(|| json!([]));
    }
    answer
}

impl Transport for Rqlite {
    fn send(&self, request: &Json) -> Result<(bool, Json), String> {
        let (statements, single) = match request["batch"].as_array() {
            Some(batch) => (batch.as_slice(), false),
            None => (std::slice::from_ref(request), true),
        };
        let body = statements
            .iter()
            .map(statement)
            .collect::<Result<Json, String>>()?;
        let transaction = if request["atomic"] == json!(true) {
            "&transaction"
        } else {
            ""
        };
        let mut post = self
            .agent
            .post(format!(
                "{}/db/request?level=linearizable{transaction}",
                self.server
            ))
            .header("Content-Type", "application/json");
        if let Some(auth) = &self.auth {
            post = post.header(
                "Authorization",
                format!("Basic {}", base64(auth.as_bytes())),
            );
        }
        let mut response = post.send(body.to_string()).map_err(|err| err.to_string())?;
        let status = response.status();
        if status.as_u16() == 401 {
            let var = &self.var;
            return Err(if self.auth.is_some() {
                format!(
                    "the service refused the name and password in {var}, written name:password, \
                     or they may not do this ({status})"
                )
            } else {
                format!("the service needs a name and password, and {var} is not set ({status})")
            });
        }
        let text = response
            .body_mut()
            .with_config()
            .limit(u64::MAX)
            .read_to_string()
            .map_err(|err| err.to_string())?;
        // What it refuses whole, it says in plain text.
        if !status.is_success() {
            return Err(format!("rqlite answered {status}: {}", text.trim()));
        }
        let envelope: Json = serde_json::from_str(&text)
            .map_err(|err| format!("rqlite answered {status} with no JSON ({err}): {text}"))?;
        let results = envelope["results"]
            .as_array()
            .map_or(&[][..], Vec::as_slice);
        // A statement that failed, or a COMMIT, is named in an answer that
        // says ok.
        let mut errors = results.iter().chain([&envelope]);
        if let Some(error) = errors.find_map(|result| result.get("error")) {
            return Ok((false, json!({"error": {"message": error}})));
        }
        if results.len() != statements.len() {
            return Err("rqlite answered without a result for each statement".to_owned());
        }
        let mut results = results.iter().map(answer).collect::<Vec<Json>>();
        Ok((
            true,
            if single {
                results.remove(0)
            } else {
                json!({ "results": results })
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::statement;

    /// The story's shop has no note that reads as a blob: rqlite would keep
    /// the blob.
    #[test]
    fn text_that_reads_as_a_blob_goes_as_text() {
        let sql = "INSERT INTO notes VALUES (?1, ?2)";
        assert_eq!(
            statement(&json!({"sql": sql, "params": ["it's x'41'", " x'41'\n"]})),
            Ok(json!([
                "INSERT INTO notes VALUES (?1, CAST(?2 AS TEXT))",
                "it's x'41'",
                [32, 120, 39, 52, 49, 39, 10]
            ]))
        );
    }
}
