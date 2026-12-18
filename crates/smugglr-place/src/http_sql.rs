//! A service that speaks HTTP-SQL as a place.
//!
//! The service cannot run the engine's row hash, so every read selects each
//! column's `quote()` text and the place hashes that text with the engine's
//! one hash. Every value then arrives as a JSON string, integers beyond 2^53
//! included, and nothing is lost; parameters going out use HTTP-SQL's tagged
//! values for what a JSON number cannot carry. A write is conditional on the
//! row as it was read: the statement names each column's `quote()` text, so
//! a row that moved on since is not written. smugglr runs no server.

use std::collections::BTreeSet;

use serde_json::{Value as Json, json};
use smugglr_core::change::{Change, Op};
use smugglr_core::hex::unhex;
use smugglr_core::ignore::Ignore;
use smugglr_core::row_hash::row_hash;

use crate::queries;
use crate::value::param;
use crate::{Error, ForeignKey, Key, Place, Table};

/// A service that speaks HTTP-SQL: at an `http://` or `https://` address,
/// or reached through an adapter ([`Transport`]).
#[derive(Debug)]
pub struct HttpSql {
    address: String,
    transport: Box<dyn Transport>,
    /// The tables found to reference themselves ([`Place::parents`]).
    self_referencing: BTreeSet<String>,
    /// Whether the service enforces foreign keys, once asked.
    enforced: Option<bool>,
}

/// How HTTP-SQL requests reach a service: an HTTP POST to its URL, or an
/// adapter that answers them by speaking another API underneath, as the D1
/// adapter speaks D1's REST API.
pub trait Transport: std::fmt::Debug {
    /// Sends one HTTP-SQL request body, and returns whether it succeeded and
    /// the HTTP-SQL response body. Bodies cross as parsed JSON, so an
    /// adapter in the process reads and answers them without encoding them
    /// again; [`Post`] encodes and parses each once, at the wire.
    ///
    /// # Errors
    /// When the request does not reach the service, or its answer is not
    /// JSON, in the transport's own words.
    fn send(&self, request: &Json) -> Result<(bool, Json), String>;

    /// The host's own tables, as names or patterns ([`Place::own_tables`]).
    fn own_tables(&self) -> &[&str] {
        &[]
    }

    /// The service's value limit ([`Place::value_limit`]); a local
    /// SQLite file's by default.
    fn value_limit(&self) -> u64 {
        crate::LOCAL_LIMIT
    }

    /// The service's table limit ([`Place::table_limit`]); none by default.
    fn table_limit(&self) -> Option<u64> {
        None
    }

    /// Who the service is, beside its address ([`Place::identity`]): for
    /// D1, the account and the database's uuid. None by default.
    ///
    /// # Errors
    /// When the service cannot be asked, in the transport's own words.
    fn identity(&self) -> Result<Option<String>, String> {
        Ok(None)
    }

    /// The service runs the engine's row hash as `smugglr_row_hash`, a
    /// function registered on its connection, as the browser's SQLite does:
    /// each row is then hashed where it lives. False by default.
    fn hashes_where_rows_live(&self) -> bool {
        false
    }
}

/// An HTTP POST to the service's URL.
#[cfg(feature = "native")]
#[derive(Debug)]
struct Post {
    url: String,
    agent: ureq::Agent,
}

#[cfg(feature = "native")]
impl Transport for Post {
    fn send(&self, request: &Json) -> Result<(bool, Json), String> {
        let mut response = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Http-Sql-Accept-Version", "0.0.1")
            .send(request.to_string())
            .map_err(|err| err.to_string())?;
        let status = response.status();
        let text = response
            .body_mut()
            .with_config()
            .limit(u64::MAX)
            .read_to_string()
            .map_err(|err| err.to_string())?;
        let envelope = serde_json::from_str(&text)
            .map_err(|err| format!("{status} with no JSON ({err}): {text}"))?;
        Ok((status.is_success(), envelope))
    }
}

/// One statement and its parameters.
pub type Statement = (String, Vec<Json>);

impl HttpSql {
    /// The service at `url`. Nothing is sent until the place is read.
    #[cfg(feature = "native")]
    #[must_use]
    pub fn open(url: &str) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .build()
            .into();
        Self::through(
            url,
            Box::new(Post {
                url: url.to_owned(),
                agent,
            }),
        )
    }

    /// The service at `address`, reached through `transport`. Nothing is
    /// sent until the place is read.
    #[must_use]
    pub fn through(address: &str, transport: Box<dyn Transport>) -> Self {
        Self {
            address: address.to_owned(),
            transport,
            self_referencing: BTreeSet::new(),
            enforced: None,
        }
    }

    fn failed(&self, what: impl std::fmt::Display) -> Error {
        Error::Adapter(format!("{}: {what}", self.address))
    }

    /// Sends `body` and returns the success envelope.
    fn post(&self, body: &Json) -> Result<Json, Error> {
        let (succeeded, envelope) = self.transport.send(body).map_err(|err| self.failed(err))?;
        if succeeded {
            Ok(envelope)
        } else {
            let error = &envelope["error"];
            Err(self.failed(format_args!(
                "{} {}",
                error["code"].as_str().unwrap_or("error"),
                error["message"]
                    .as_str()
                    .map_or_else(|| envelope.to_string(), str::to_owned)
            )))
        }
    }

    /// Runs one statement and returns its rows.
    ///
    /// # Errors
    /// When the service cannot be reached or refuses the statement.
    pub fn query(&self, sql: &str, params: &[Json]) -> Result<Vec<Vec<Json>>, Error> {
        let result = self.post(&json!({"sql": sql, "params": params}))?;
        self.rows_of(&result)
    }

    /// Runs the statements as one batch, in one transaction when `atomic`,
    /// and returns each one's result.
    ///
    /// # Errors
    /// When the service cannot be reached or refuses a statement.
    pub fn batch(&self, statements: &[Statement], atomic: bool) -> Result<Vec<Json>, Error> {
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        let batch: Vec<Json> = statements
            .iter()
            .map(|(sql, params)| json!({"sql": sql, "params": params}))
            .collect();
        let response = self.post(&json!({"batch": batch, "atomic": atomic}))?;
        match response["results"].as_array() {
            Some(results) if results.len() == statements.len() => Ok(results.clone()),
            _ => Err(self.failed("a batch answered without a result for each statement")),
        }
    }

    fn rows_of(&self, result: &Json) -> Result<Vec<Vec<Json>>, Error> {
        result["rows"]
            .as_array()
            .and_then(|rows| {
                rows.iter()
                    .map(|row| row.as_array().cloned())
                    .collect::<Option<Vec<_>>>()
            })
            .ok_or_else(|| self.failed("a result without rows"))
    }

    /// Each value as the `quote()` text it was selected as.
    fn texts(&self, row: &[Json]) -> Result<Vec<String>, Error> {
        row.iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| self.failed(format_args!("{value} is not quote() text")))
            })
            .collect()
    }

    /// The row each key names, as its columns' `quote()` text; `None` where
    /// the key holds no row.
    fn read(&self, table: &Table, keys: &[&Key]) -> Result<Vec<Option<Vec<String>>>, Error> {
        // A value over the place's limit is never quoted, so the service
        // never fails the read; the engine refuses and names it.
        let sql = queries::row_within(table, self.value_limit());
        let statements = keys
            .iter()
            .map(|key| Ok((sql.clone(), params(key)?)))
            .collect::<Result<Vec<Statement>, Error>>()?;
        self.batch(&statements, false)?
            .iter()
            .map(|result| {
                self.rows_of(result)?
                    .first()
                    .map(|row| self.texts(row))
                    .transpose()
            })
            .collect()
    }
}

fn params(texts: &[String]) -> Result<Vec<Json>, Error> {
    texts.iter().map(|text| param(text)).collect()
}

/// The statement that writes `change` where its row is still `here` (each
/// column's `quote()` text as read; `None` for no row); `None` when the row
/// is not at the change's `from`, so nothing is to be written.
fn statement(
    table: &Table,
    change: &Change,
    here: Option<&Vec<String>>,
) -> Result<Option<Statement>, Error> {
    let at_from = |row: &Vec<String>| {
        let columns: Vec<&str> = row.iter().map(String::as_str).collect();
        change.from == Some(row_hash(&columns))
    };
    let quoted = |row: &[String]| row.iter().cloned().map(Json::String).collect::<Vec<_>>();
    Ok(match (change.op, change.from, here) {
        (Op::Up, ..) | (Op::Upsert, None, _) => {
            Some((queries::insert(table), params(&change.values)?))
        }
        (Op::Upsert, Some(_), Some(row)) if at_from(row) => {
            let mut values = params(&change.values)?;
            values.extend(quoted(row));
            Some((queries::update_at_quoted(table), values))
        }
        (Op::Down, Some(_), Some(row)) if at_from(row) => {
            let mut values = params(&change.key)?;
            values.extend(quoted(row));
            Some((queries::delete_at_quoted(table), values))
        }
        _ => None,
    })
}

impl Place for HttpSql {
    fn address(&self) -> &str {
        &self.address
    }

    fn own_tables(&self) -> &[&str] {
        self.transport.own_tables()
    }

    fn value_limit(&self) -> u64 {
        self.transport.value_limit()
    }

    fn table_limit(&self) -> Option<u64> {
        self.transport.table_limit()
    }

    fn identity(&mut self) -> Result<String, Error> {
        Ok(
            match self.transport.identity().map_err(|err| self.failed(err))? {
                Some(who) => format!("{}, {who}", self.address),
                None => self.address.clone(),
            },
        )
    }

    fn parents(&mut self, table: &str) -> Result<Vec<String>, Error> {
        let parents = self
            .query(queries::PARENTS, &[json!(table)])?
            .iter()
            .map(|row| {
                row.first()
                    .and_then(Json::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| self.failed(format_args!("the parents of {table}")))
            })
            .collect::<Result<Vec<String>, Error>>()?;
        if parents.iter().any(|name| name.eq_ignore_ascii_case(table)) {
            self.self_referencing.insert(table.to_owned());
        }
        Ok(parents)
    }

    fn foreign_keys(&mut self, table: &str) -> Result<Vec<ForeignKey>, Error> {
        if self.enforced.is_none() {
            // A service that will not say enforces them, as D1 does.
            let enforced = self.query(queries::ENFORCED, &[]).map_or(true, |rows| {
                rows.first()
                    .and_then(|row| row.first())
                    .and_then(Json::as_i64)
                    != Some(0)
            });
            self.enforced = Some(enforced);
        }
        if self.enforced == Some(false) {
            return Ok(Vec::new());
        }
        let rows = self
            .query(queries::FOREIGN_KEYS, &[json!(table)])?
            .iter()
            .map(|row| {
                let text = |i: usize| row.get(i).and_then(Json::as_str).map(str::to_owned);
                Some((row.first()?.as_i64()?, text(1)?, text(2)?, text(3)))
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| self.failed(format_args!("the foreign keys of {table}")))?;
        Ok(queries::foreign_keys(rows))
    }

    fn tables(&mut self) -> Result<Vec<Table>, Error> {
        let own = Ignore::new(self.own_tables().iter().copied());
        let names = self.query(queries::TABLES, &[])?;
        names
            .iter()
            .map(|row| {
                let name = row
                    .first()
                    .and_then(Json::as_str)
                    .ok_or_else(|| self.failed("a table without a name"))?;
                if own.ignores(name) {
                    // The host's own: named, never read.
                    return Ok(Table {
                        name: name.to_owned(),
                        columns: Vec::new(),
                        types: Vec::new(),
                        key: Vec::new(),
                        self_keyed: false,
                    });
                }
                let mut columns = Vec::new();
                let mut types = Vec::new();
                let mut key = Vec::new();
                for info in self.query(queries::COLUMNS, &[json!(name)])? {
                    let (Some(column), Some(position)) = (
                        info.first().and_then(Json::as_str),
                        info.get(1).and_then(Json::as_i64),
                    ) else {
                        return Err(self.failed(format_args!("the columns of {name}")));
                    };
                    if position > 0 {
                        let declared = info.get(2).and_then(Json::as_str).unwrap_or("");
                        key.push((position, column.to_owned(), declared.to_owned()));
                    }
                    columns.push(column.to_owned());
                    types.push(info.get(2).and_then(Json::as_str).unwrap_or("").to_owned());
                }
                key.sort();
                let declared: Vec<&str> = key
                    .iter()
                    .map(|(_, _, declared)| declared.as_str())
                    .collect();
                let self_keyed = queries::self_keyed(&declared, || {
                    let indexed = self.query(queries::KEY_INDEXED, &[json!(name)])?;
                    Ok(matches!(
                        indexed.first().and_then(|row| row.first()),
                        Some(Json::Number(n)) if n.as_i64() != Some(0)
                    ))
                })?;
                Ok(Table {
                    name: name.to_owned(),
                    columns,
                    types,
                    key: key.into_iter().map(|(_, column, _)| column).collect(),
                    self_keyed,
                })
            })
            .collect()
    }

    fn hashes(&mut self, table: &Table) -> Result<Vec<(Key, [u8; 16])>, Error> {
        let width = table.key.len();
        if self.transport.hashes_where_rows_live() {
            return self
                .query(&queries::hex_hashes(table, self.value_limit()), &[])?
                .iter()
                .map(|row| {
                    let mut texts = self.texts(row)?;
                    let hash = texts
                        .pop()
                        .and_then(|hash| unhex(&hash))
                        .and_then(|bytes| bytes.try_into().ok())
                        .ok_or_else(|| self.failed("a row without its row hash"))?;
                    Ok((texts, hash))
                })
                .collect();
        }
        self.query(&queries::quoted_rows(table, self.value_limit()), &[])?
            .iter()
            .map(|row| {
                let mut texts = self.texts(row)?;
                let columns = texts.split_off(width.min(texts.len()));
                let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
                Ok((texts, row_hash(&columns)))
            })
            .collect()
    }

    fn select(&mut self, sql: &str, texts: &[String]) -> Result<Vec<Vec<String>>, Error> {
        self.query(sql, &params(texts)?)?
            .iter()
            .map(|row| self.texts(row))
            .collect()
    }

    fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, Error> {
        let keys: Vec<&Key> = keys.iter().collect();
        Ok(self.read(table, &keys)?.into_iter().flatten().collect())
    }

    fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, Error> {
        let conditional: Vec<&Key> = changes
            .iter()
            .filter(|change| change.from.is_some())
            .map(|change| &change.key)
            .collect();
        let mut read = self.read(table, &conditional)?.into_iter();
        let mut statements = Vec::new();
        let mut keys = Vec::new();
        for change in changes {
            let here = if change.from.is_some() {
                read.next().flatten()
            } else {
                None
            };
            if let Some(statement) = statement(table, change, here.as_ref())? {
                statements.push(statement);
                keys.push(change.key.clone());
            }
        }
        // Asked only where rows of one table may be written or deleted before
        // those they reference or that reference them, since a service may
        // refuse a PRAGMA.
        let deferred = self.self_referencing.contains(&table.name) && !statements.is_empty();
        if deferred {
            let defer = (queries::DEFER_FOREIGN_KEYS.to_owned(), Vec::new());
            statements.insert(0, defer);
        }
        let results = self.batch(&statements, true)?;
        Ok(keys
            .into_iter()
            .zip(results.into_iter().skip(usize::from(deferred)))
            .filter(|(_, result)| result["rowsAffected"].as_u64().unwrap_or(0) > 0)
            .map(|(key, _)| key)
            .collect())
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use smugglr_core::change::{Change, Op};
    use smugglr_core::row_hash::row_hash;

    use super::{Json, Transport, json, statement};
    use crate::{Error, HttpSql, Place, Table};

    /// An HTTP-SQL service over a `SQLite` database in memory that enforces
    /// foreign keys, answering text parameters and text columns; `pragmas`
    /// says whether it takes a PRAGMA statement.
    #[derive(Debug)]
    struct Service {
        connection: rusqlite::Connection,
        pragmas: bool,
    }

    impl Service {
        fn run(&self, statement: &Json) -> Result<Json, String> {
            let sql = statement["sql"].as_str().ok_or("no sql")?;
            if sql.starts_with("PRAGMA") && !self.pragmas {
                return Err("not authorized".to_owned());
            }
            let words = |err: rusqlite::Error| err.to_string();
            let params = statement["params"].as_array().ok_or("no params")?;
            let params = params.iter().map(|param| param.as_str());
            let mut prepared = self.connection.prepare(sql).map_err(words)?;
            let width = prepared.column_count();
            let rows = prepared
                .query_map(rusqlite::params_from_iter(params), |row| {
                    (0..width)
                        .map(|i| {
                            Ok(match row.get::<_, rusqlite::types::Value>(i)? {
                                rusqlite::types::Value::Integer(n) => json!(n),
                                rusqlite::types::Value::Text(text) => json!(text),
                                _ => Json::Null,
                            })
                        })
                        .collect::<rusqlite::Result<Vec<Json>>>()
                })
                .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
                .map_err(words)?;
            let wrote = if width == 0 {
                self.connection.changes()
            } else {
                0
            };
            Ok(json!({"rows": rows, "rowsAffected": wrote}))
        }
    }

    impl Transport for Service {
        fn send(&self, request: &Json) -> Result<(bool, Json), String> {
            let Some(batch) = request["batch"].as_array() else {
                return Ok((true, self.run(request)?));
            };
            let words = |err: rusqlite::Error| err.to_string();
            let transaction = self.connection.unchecked_transaction().map_err(words)?;
            let results = batch
                .iter()
                .map(|statement| self.run(statement))
                .collect::<Result<Vec<Json>, String>>()?;
            transaction.commit().map_err(words)?;
            Ok((true, json!({ "results": results })))
        }
    }

    /// Deletes every row of `table` in key order from a service holding
    /// `shape`, and returns how many rows it deleted and how many are left.
    fn deleted(shape: &str, table: &str, pragmas: bool) -> Result<(usize, usize), Error> {
        let sqlite = |source| Error::Sqlite {
            address: "memory".to_owned(),
            source,
        };
        let connection = rusqlite::Connection::open_in_memory().map_err(sqlite)?;
        connection
            .execute_batch(&format!("PRAGMA foreign_keys = ON; {shape}"))
            .map_err(sqlite)?;
        let mut place = HttpSql::through(
            "memory",
            Box::new(Service {
                connection,
                pragmas,
            }),
        );
        let tables = place.tables()?;
        let Some(table) = tables.into_iter().find(|found| found.name == table) else {
            return Err(Error::Adapter("no table".to_owned()));
        };
        place.parents(&table.name)?;
        let mut held = place.hashes(&table)?;
        held.sort();
        let changes: Vec<Change> = held
            .into_iter()
            .map(|(key, hash)| Change {
                op: Op::Down,
                table: table.name.clone(),
                key,
                from: Some(hash),
                to: None,
                values: Vec::new(),
            })
            .collect();
        Ok((
            place.write(&table, &changes)?.len(),
            place.hashes(&table)?.len(),
        ))
    }

    /// Rows of one table that reference each other are deleted together in
    /// any order (#707), and a service that takes no PRAGMA is sent one only
    /// for such a table.
    #[test]
    fn rows_that_reference_each_other_are_deleted_together() -> Result<(), Error> {
        let thread = "CREATE TABLE comment (id TEXT PRIMARY KEY, \
                 reply_to TEXT REFERENCES Comment(id)); \
             INSERT INTO comment VALUES ('c1', NULL), ('c2', 'c1'), ('c3', 'c2');";
        assert_eq!(deleted(thread, "comment", true)?, (3, 0));
        let plain = "CREATE TABLE note (id TEXT PRIMARY KEY); \
             INSERT INTO note VALUES ('n1'), ('n2');";
        assert_eq!(deleted(plain, "note", false)?, (2, 0));
        Ok(())
    }

    /// Rows of one table that reference each other are written together in
    /// any order: a reply whose key sorts before the comment it answers
    /// (#712).
    #[test]
    fn rows_that_reference_each_other_are_written_together() -> Result<(), Error> {
        let sqlite = |source| Error::Sqlite {
            address: "memory".to_owned(),
            source,
        };
        let connection = rusqlite::Connection::open_in_memory().map_err(sqlite)?;
        connection
            .execute_batch(
                "PRAGMA foreign_keys = ON; CREATE TABLE comment (id TEXT PRIMARY KEY, \
                 reply_to TEXT REFERENCES comment(id));",
            )
            .map_err(sqlite)?;
        let mut place = HttpSql::through(
            "memory",
            Box::new(Service {
                connection,
                pragmas: true,
            }),
        );
        let tables = place.tables()?;
        let Some(table) = tables.into_iter().find(|found| found.name == "comment") else {
            return Err(Error::Adapter("no table".to_owned()));
        };
        place.parents(&table.name)?;
        let changes: Vec<Change> = [["'a'", "'m'"], ["'m'", "NULL"], ["'z'", "'a'"]]
            .iter()
            .map(|row| Change {
                op: Op::Up,
                table: table.name.clone(),
                key: vec![row[0].to_owned()],
                from: None,
                to: Some(row_hash(row)),
                values: row.iter().map(|value| (*value).to_owned()).collect(),
            })
            .collect();
        assert_eq!(place.write(&table, &changes)?.len(), 3);
        assert_eq!(place.hashes(&table)?.len(), 3);
        Ok(())
    }

    /// A place names the foreign keys it enforces, a composite one's columns
    /// in its order and one to a primary key with no referenced column, and
    /// none when it does not enforce them (#715).
    #[test]
    fn foreign_keys_are_named_where_they_are_enforced() -> Result<(), Error> {
        let shape = "CREATE TABLE p (a TEXT, b TEXT, PRIMARY KEY (a, b)); \
             CREATE TABLE c (id TEXT PRIMARY KEY, x TEXT, y TEXT, z TEXT REFERENCES p, \
                 FOREIGN KEY (y, x) REFERENCES p (b, a));";
        for enforced in [true, false] {
            let sqlite = |source| Error::Sqlite {
                address: "memory".to_owned(),
                source,
            };
            let connection = rusqlite::Connection::open_in_memory().map_err(sqlite)?;
            connection
                .execute_batch(&format!(
                    "PRAGMA foreign_keys = {}; {shape}",
                    if enforced { "ON" } else { "OFF" }
                ))
                .map_err(sqlite)?;
            let mut place = HttpSql::through(
                "memory",
                Box::new(Service {
                    connection,
                    pragmas: true,
                }),
            );
            let keys = place.foreign_keys("c")?;
            if !enforced {
                assert!(keys.is_empty(), "{keys:?}");
                continue;
            }
            let found: Vec<(Vec<String>, Vec<Option<String>>)> = keys
                .into_iter()
                .map(|key| {
                    assert_eq!(key.parent, "p");
                    (key.columns, key.to)
                })
                .collect();
            assert!(found.contains(&(
                vec!["y".to_owned(), "x".to_owned()],
                vec![Some("b".to_owned()), Some("a".to_owned())]
            )));
            assert!(found.contains(&(vec!["z".to_owned()], vec![None])));
        }
        Ok(())
    }

    fn notes() -> Table {
        Table {
            name: "notes".to_owned(),
            columns: vec!["id".to_owned(), "n".to_owned()],
            types: vec!["TEXT".to_owned(), "INTEGER".to_owned()],
            key: vec!["id".to_owned()],
            self_keyed: false,
        }
    }

    fn edit(from: [u8; 16]) -> Change {
        Change {
            op: Op::Upsert,
            table: "notes".to_owned(),
            key: vec!["'a'".to_owned()],
            from: Some(from),
            to: Some(row_hash(&["'a'", "9223372036854775807"])),
            values: vec!["'a'".to_owned(), "9223372036854775807".to_owned()],
        }
    }

    #[test]
    fn an_edit_is_conditional_on_the_row_as_read() -> Result<(), Error> {
        let here = vec!["'a'".to_owned(), "1".to_owned()];
        let change = edit(row_hash(&["'a'", "1"]));
        let Some((_, params)) = statement(&notes(), &change, Some(&here))? else {
            return Err(Error::Adapter("no statement".to_owned()));
        };
        assert_eq!(
            params,
            vec![
                serde_json::json!("a"),
                serde_json::json!({"$type": "bigint", "$value": "9223372036854775807"}),
                serde_json::json!("'a'"),
                serde_json::json!("1"),
            ]
        );
        Ok(())
    }

    #[test]
    fn a_row_no_longer_at_from_gets_no_statement() -> Result<(), Error> {
        let here = vec!["'a'".to_owned(), "2".to_owned()];
        let change = edit(row_hash(&["'a'", "1"]));
        assert!(statement(&notes(), &change, Some(&here))?.is_none());
        assert!(statement(&notes(), &change, None)?.is_none());
        Ok(())
    }
}
