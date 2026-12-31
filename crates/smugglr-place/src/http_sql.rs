//! A service that speaks HTTP-SQL as a place.
//!
//! The service cannot run the engine's row hash, so every read selects each
//! column's `quote()` text and the place hashes that text with the engine's
//! one hash. Every value then arrives as a JSON string, integers beyond 2^53
//! included, and nothing is lost; parameters going out use HTTP-SQL's tagged
//! values for what a JSON number cannot carry. A write is conditional on the
//! row as it was read: the statement names each column's `quote()` text, so
//! a row that moved on since is not written. smugglr runs no server.

use std::collections::{BTreeSet, HashMap};

use serde_json::{Value as Json, json};
use smugglr_core::change::{Change, Op};
use smugglr_core::hex::unhex;
use smugglr_core::ignore::Ignore;
use smugglr_core::row_hash::row_hash;
use smugglr_core::steering::Moment;

use crate::queries;
use crate::value::{Value, param, unquote};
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
    /// The most bytes one answer may carry, when the person says
    /// ([`HttpSql::max_answer`]).
    max_answer: Option<u64>,
    /// Whether the last [`Place::hashes_from`] took several answers.
    in_pages: bool,
    /// How a REAL the service gives as the number is written as `quote()`
    /// text ([`HttpSql::typed_reals`]); `None` when the service writes it.
    reals: Option<RealText>,
}

/// A REAL's `quote()` text.
type RealText = fn(f64) -> Result<String, String>;

/// HTTP-SQL's error code for a request or an answer over a service's limit.
pub(crate) const TOO_LARGE: &str = "payload_too_large";

/// The answer limit of a service that refuses an answer for its size and
/// whose limit is not known: a libSQL server's, the lowest known.
const ASSUMED_LIMIT: u64 = 10_000_000;

/// The bytes a row is taken to need until rows of its table are read.
const FIRST_GUESS: u64 = 1_000;

/// What an answer carries for each statement of a batch beside its rows, but
/// for its columns' names: D1 says how it ran.
const PER_STATEMENT: u64 = 512;

/// The most parameters a statement that reads many keys binds: D1's limit,
/// the lowest known.
const MAX_PARAMS: usize = queries::d1::MAX_PARAMS;

/// How often a table is read in pages for a read that gives as many rows as
/// the table holds before and after it.
const READS: usize = 3;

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

    /// The most bytes one answer of the service carries, a batch's results
    /// together: a table that takes more is read in pages sized from it
    /// (FR-SMUGGLR-071). An answer the service refuses to give for its size
    /// comes back from [`Transport::send`] as an error with HTTP-SQL's code
    /// `payload_too_large`, and is asked for again in smaller parts. None,
    /// no limit known, by default.
    fn answer_limit(&self) -> Option<u64> {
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
            max_answer: None,
            in_pages: false,
            reals: None,
        }
    }

    /// The same service, asked for each REAL as the number and never as its
    /// own `quote()` text, which `text` gives instead: for a service whose
    /// SQLite writes a REAL's text otherwise than a local file's does.
    #[cfg(feature = "native")]
    pub(crate) fn typed_reals(mut self, text: RealText) -> Self {
        self.reals = Some(text);
        self
    }

    /// `sql`, which selects or compares `quote()` text of `table`'s columns,
    /// as this service is asked it.
    fn asked(&self, table: &Table, sql: String) -> String {
        if self.reals.is_some() {
            queries::typed_reals(table, &sql)
        } else {
            sql
        }
    }

    /// The same service, asked for at most `most` bytes in one answer in
    /// place of its adapter's own limit ([`Transport::answer_limit`]) when
    /// there is one: a read that would take more says so instead of
    /// answering, whether or not the service has a limit.
    #[must_use]
    pub fn max_answer(mut self, most: Option<u64>) -> Self {
        self.max_answer = most;
        self
    }

    /// The most bytes one answer carries, when it is known.
    fn answer_limit(&self) -> Option<u64> {
        self.max_answer.or_else(|| self.transport.answer_limit())
    }

    fn failed(&self, what: impl std::fmt::Display) -> Error {
        Error::Adapter(format!("{}: {what}", self.address))
    }

    /// Sends `body` and returns the success envelope.
    fn post(&self, body: &Json) -> Result<Json, Error> {
        self.post_within(body)?
            .ok_or_else(|| self.failed("the request or its answer is too large"))
    }

    /// [`HttpSql::post`], or `None` when the answer is too large to give.
    fn post_within(&self, body: &Json) -> Result<Option<Json>, Error> {
        let (succeeded, envelope) = self.transport.send(body).map_err(|err| self.failed(err))?;
        let error = &envelope["error"];
        if succeeded {
            Ok(Some(envelope))
        } else if error["code"] == TOO_LARGE {
            Ok(None)
        } else {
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
        let response = self.post(&batch_of(statements, atomic))?;
        self.results(&response, statements.len())
    }

    /// A batch's result for each of its `count` statements.
    fn results(&self, response: &Json, count: usize) -> Result<Vec<Json>, Error> {
        match response["results"].as_array() {
            Some(results) if results.len() == count => Ok(results.clone()),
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
            .map(|value| match (value, self.reals) {
                (Json::String(text), _) => Ok(text.clone()),
                (Json::Number(n), Some(text)) if n.is_f64() => {
                    text(n.as_f64().unwrap_or_default()).map_err(|err| self.failed(err))
                }
                _ => Err(self.failed(format_args!("{value} is not quote() text"))),
            })
            .collect()
    }

    /// The row each key names, as its columns' `quote()` text; `None` where
    /// the key holds no row. As many are asked for at once as their answer
    /// has room for.
    fn read(&self, table: &Table, keys: &[&Key]) -> Result<Vec<Option<Vec<String>>>, Error> {
        let most = self
            .answer_limit()
            .and_then(|limit| usize::try_from(limit / (PER_STATEMENT + FIRST_GUESS)).ok());
        let most = most.unwrap_or(keys.len()).max(1);
        let mut count = most;
        let mut rows = Vec::with_capacity(keys.len());
        while rows.len() < keys.len() {
            let end = (rows.len() + count).min(keys.len());
            let now = &keys[rows.len()..end];
            match self.read_at_once(table, now)? {
                Some(found) => {
                    rows.extend(found);
                    count = (count * 2).min(most);
                }
                None if now.len() > 1 => count = now.len() / 2,
                None => return Err(self.too_large(table, now[0])),
            }
        }
        Ok(rows)
    }

    /// [`HttpSql::read`] in one request, or `None` when its answer is too
    /// large; in at most two more for the keys no row was found to hold as
    /// they are written.
    ///
    /// Many keys are asked for in one statement, which a service answers for
    /// far less than one for each (#763). Its rows are told apart by their
    /// keys' text, and a key may find a row that writes it otherwise, by its
    /// column's affinity or collation. So where a statement gave rows and
    /// some of its keys hold none, those are asked for again: rows that come
    /// back now are held by keys written otherwise, and each key is asked
    /// for alone.
    fn read_at_once(
        &self,
        table: &Table,
        keys: &[&Key],
    ) -> Result<Option<Vec<Option<Vec<String>>>>, Error> {
        let many = (MAX_PARAMS / table.key.len().max(1)).max(1);
        let mut rows = vec![None; keys.len()];
        let mut left: Vec<usize> = (0..keys.len()).collect();
        for together in [many, many, 1] {
            // IN finds no key that holds NULL.
            let (null, whole): (Vec<usize>, Vec<usize>) = left
                .iter()
                .partition(|&&i| keys[i].iter().any(|value| value == "NULL"));
            let groups: Vec<&[usize]> = whole.chunks(together).chain(null.chunks(1)).collect();
            let Some(answers) = self.read_groups(table, keys, &groups)? else {
                return Ok(None);
            };
            left.clear();
            for (group, mut found) in groups.into_iter().zip(answers) {
                if let [alone] = *group {
                    let as_written = found
                        .iter()
                        .position(|row| table.key_of(row) == *keys[alone]);
                    if !found.is_empty() {
                        rows[alone] = Some(found.swap_remove(as_written.unwrap_or(0)));
                    }
                    continue;
                }
                let gave = !found.is_empty();
                let mut found: HashMap<Key, Vec<String>> = found
                    .into_iter()
                    .map(|row| (table.key_of(&row), row))
                    .collect();
                for &i in group {
                    rows[i] = found.remove(keys[i]);
                    if gave && rows[i].is_none() {
                        left.push(i);
                    }
                }
            }
        }
        Ok(Some(rows))
    }

    /// The rows each group of `keys` finds, a statement to a group, or `None`
    /// when their answer is too large.
    fn read_groups(
        &self,
        table: &Table,
        keys: &[&Key],
        groups: &[&[usize]],
    ) -> Result<Option<Vec<Vec<Vec<String>>>>, Error> {
        if groups.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let width = table.columns.len();
        let share = self
            .max_answer
            .map(|limit| (limit / groups.len() as u64).saturating_sub(around(width)));
        let statements = groups
            .iter()
            .map(|group| {
                let keys: Vec<&Key> = group.iter().map(|&i| keys[i]).collect();
                // A value over the place's limit is never quoted, so the
                // service never fails the read; the engine refuses and names
                // it.
                let sql = self.asked(
                    table,
                    queries::rows_within(table, self.value_limit(), &keys),
                );
                let sql =
                    share.map_or_else(|| sql.clone(), |room| queries::within(&sql, width, room));
                let values = keys.into_iter().flatten().map(|value| param(value));
                Ok((sql, values.collect::<Result<Vec<Json>, Error>>()?))
            })
            .collect::<Result<Vec<Statement>, Error>>()?;
        let Some(response) = self.post_within(&batch_of(&statements, false))? else {
            return Ok(None);
        };
        self.results(&response, groups.len())?
            .iter()
            .map(|result| self.given(result, share))
            .collect()
    }

    /// The rows of a statement's `result`, each its columns' `quote()` text.
    /// With `room`, [`queries::within`] made the statement: `None` when its
    /// rows take more.
    fn given(&self, result: &Json, room: Option<u64>) -> Result<Option<Vec<Vec<String>>>, Error> {
        let rows = self.rows_of(result)?;
        let Some(room) = room else {
            let rows = rows.iter().map(|row| self.texts(row));
            return rows.collect::<Result<_, _>>().map(Some);
        };
        let bytes = rows
            .first()
            .and_then(|row| row.first())
            .and_then(Json::as_u64)
            .ok_or_else(|| self.failed("an answer without its size"))?;
        if bytes == 0 {
            return Ok(Some(Vec::new()));
        }
        if bytes > room {
            return Ok(None);
        }
        rows.iter()
            .map(|row| self.texts(row.get(1..).unwrap_or_default()))
            .collect::<Result<_, _>>()
            .map(Some)
    }

    /// The rows of one statement that selects `width` columns of `quote()`
    /// text, or `None` when they do not fit one answer.
    fn ask(
        &self,
        table: &Table,
        sql: String,
        params: &[Json],
        width: usize,
    ) -> Result<Option<Vec<Vec<String>>>, Error> {
        let room = self
            .max_answer
            .map(|limit| limit.saturating_sub(around(width)));
        let sql = self.asked(table, sql);
        let sql = room.map_or_else(|| sql.clone(), |room| queries::within(&sql, width, room));
        let Some(result) = self.post_within(&json!({"sql": sql, "params": params}))? else {
            return Ok(None);
        };
        let rows = self.given(&result, room)?;
        if rows.iter().flatten().any(|row| row.len() != width) {
            return Err(self.failed("a row without all of its columns"));
        }
        Ok(rows)
    }

    /// Every row of `table`, or those `filter` finds, in pages by its primary
    /// key: its key, then what `cells` selects after it, `width` columns in
    /// all, as `each` takes them.
    ///
    /// They are given only when they are as many as the table holds before
    /// the read and after it. Else a row may be missing, and would be taken
    /// for deleted, so the table is read again, and after [`READS`] times the
    /// run stops.
    fn pages<T>(
        &self,
        table: &Table,
        (cells, width): (&str, usize),
        filter: Option<&str>,
        each: impl Fn(Vec<String>) -> T,
    ) -> Result<Vec<T>, Error> {
        if table.key.is_empty() {
            return Err(self.failed(format_args!(
                "{} does not fit one answer, and has no primary key to read it in pages by",
                table.name
            )));
        }
        let count = || {
            self.query(&queries::count(table, filter), &[])?
                .first()
                .and_then(|row| row.first())
                .and_then(Json::as_u64)
                .ok_or_else(|| self.failed(format_args!("the count of {}", table.name)))
        };
        let (mut before, mut others, mut given) = (count()?, false, 0);
        for _ in 0..READS {
            let rows = self.pages_once(table, (cells, width), filter, before, &each)?;
            let after = count()?;
            given = rows.len() as u64;
            if before == after && given == before {
                return Ok(rows);
            }
            others |= before != after;
            before = after;
        }
        let why = if others {
            "others were adding or deleting rows in it each time. Run again, when fewer are if it \
             goes on"
                .to_owned()
        } else {
            format!(
                "it holds {before} rows and gave {given}, as when two rows share a key that holds \
                 NULL, or a text in its key holds the character NUL"
            )
        };
        Err(self.failed(format_args!(
            "{} could not be read whole in {READS} reads: {why}",
            table.name
        )))
    }

    /// The pages, once.
    ///
    /// A page is as many rows as take half of what one answer carries, by the
    /// bytes of the page before it, since how a service counts them is its
    /// own. One refused as too large is read again smaller. They end once they
    /// have given more rows than the `held` there were.
    fn pages_once<T>(
        &self,
        table: &Table,
        (cells, width): (&str, usize),
        filter: Option<&str>,
        held: u64,
        each: impl Fn(Vec<String>) -> T,
    ) -> Result<Vec<T>, Error> {
        let most = (self.answer_limit().unwrap_or(ASSUMED_LIMIT) / 2).max(1);
        let mut aim = most;
        let mut count = (aim / FIRST_GUESS).max(1);
        let mut after: Option<Key> = None;
        let mut all = Vec::new();
        loop {
            let page = |cells: &str| queries::page(table, cells, filter, after.as_ref(), count);
            let params = after.as_ref().map_or(Ok(Vec::new()), |key| params(key))?;
            let Some(rows) = self.ask(table, page(cells), &params, width)? else {
                if count == 1 {
                    let key = page(&queries::keyed(table, &[]));
                    let key = self.ask(table, key, &params, table.key.len())?;
                    let key = key.and_then(|mut keys| keys.pop()).unwrap_or_default();
                    return Err(self.too_large(table, &key));
                }
                aim = (aim / 2).max(1);
                count /= 2;
                continue;
            };
            let read = rows.len() as u64;
            let last = read < count;
            let bytes: u64 = rows
                .iter()
                .flatten()
                .map(|text| text.len() as u64 + queries::CELL)
                .sum();
            aim = (aim + aim / 2).min(most);
            count = (read * aim / bytes.max(1)).max(1);
            let end = rows.last().map(|row| row[..table.key.len()].to_vec());
            all.extend(rows.into_iter().map(&each));
            // More rows than there were: others add them, or a key whose text
            // quote() cuts short, at a NUL, has the pages go back.
            if last || all.len() as u64 > held {
                return Ok(all);
            }
            after = end;
        }
    }

    /// The error for a row that fits no answer, which stops the run.
    fn too_large(&self, table: &Table, key: &[String]) -> Error {
        self.failed(format_args!(
            "the row {} of {} does not fit one answer of the service, so the run stops",
            key.join(", "),
            table.name
        ))
    }

    /// Every row of `table`, or those `filter` finds, its key first, as
    /// `each` takes it: in one answer when they fit one, else in pages, which
    /// it says.
    fn whole<T>(
        &self,
        table: &Table,
        filter: Option<&str>,
        each: impl Fn(Vec<String>) -> T,
    ) -> Result<(Vec<T>, bool), Error> {
        let limit = self.value_limit();
        let sql = queries::quoted_rows(table, limit);
        let sql = filter.map_or_else(|| sql.clone(), |filter| format!("{sql} WHERE {filter}"));
        let width = table.key.len() + table.columns.len();
        if let Some(rows) = self.ask(table, sql, &[], width)? {
            return Ok((rows.into_iter().map(each).collect(), false));
        }
        let cells = queries::keyed_rows(table, limit);
        Ok((self.pages(table, (&cells, width), filter, each)?, true))
    }
}

/// `statements` as one request.
fn batch_of(statements: &[Statement], atomic: bool) -> Json {
    let batch: Vec<Json> = statements
        .iter()
        .map(|(sql, params)| json!({"sql": sql, "params": params}))
        .collect();
    json!({"batch": batch, "atomic": atomic})
}

/// What an answer carries beside the rows of a statement that selects
/// `width` columns, their names among it.
fn around(width: usize) -> u64 {
    PER_STATEMENT + 16 * width as u64
}

fn params(texts: &[String]) -> Result<Vec<Json>, Error> {
    texts.iter().map(|text| param(text)).collect()
}

/// The statement that writes `change` where its row is still `here` (each
/// column's `quote()` text as read; `None` for no row); `None` when the row
/// is not at the change's `from`, so nothing is to be written. With
/// `typed_reals`, a REAL is compared as the number.
fn statement(
    table: &Table,
    change: &Change,
    here: Option<&Vec<String>>,
    typed_reals: bool,
) -> Result<Option<Statement>, Error> {
    let at_from = |row: &Vec<String>| {
        let columns: Vec<&str> = row.iter().map(String::as_str).collect();
        change.from == Some(row_hash(&columns))
    };
    let quoted = |row: &[String]| -> Result<Vec<Json>, Error> {
        row.iter()
            .map(|text| match unquote(text)? {
                Value::Real(_) if typed_reals => param(text),
                _ => Ok(Json::String(text.clone())),
            })
            .collect()
    };
    Ok(match (change.op, change.from, here) {
        (Op::Up, ..) | (Op::Upsert, None, _) => {
            Some((queries::insert(table), params(&change.values)?))
        }
        (Op::Upsert, Some(_), Some(row)) if at_from(row) => {
            let mut values = params(&change.values)?;
            values.extend(quoted(row)?);
            Some((queries::update_at_quoted(table), values))
        }
        (Op::Down, Some(_), Some(row)) if at_from(row) => {
            let mut values = params(&change.key)?;
            values.extend(quoted(row)?);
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
        let (hashes, _) = self.whole(table, None, |mut key| {
            let columns = key.split_off(width);
            let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
            (key, row_hash(&columns))
        })?;
        Ok(hashes)
    }

    fn hashes_from(
        &mut self,
        table: &Table,
        columns: &[String],
        from: Moment,
    ) -> Result<Vec<(Key, [u8; 16], Vec<String>)>, Error> {
        let filter = crate::from_filter(self, table, columns, from);
        let (rows, in_pages) = self.whole(table, Some(&filter), |row| {
            crate::hashed_from(table, columns, row)
        })?;
        self.in_pages = in_pages;
        Ok(rows)
    }

    fn read_in_pages(&self) -> bool {
        self.in_pages
    }

    fn values(&mut self, table: &Table, columns: &[String]) -> Result<Vec<Vec<String>>, Error> {
        if let Some(rows) = self.ask(table, queries::values(table, columns), &[], columns.len())? {
            return Ok(rows);
        }
        let key = table.key.len();
        let cells = queries::keyed(table, columns);
        self.pages(table, (&cells, key + columns.len()), None, |mut row| {
            row.split_off(key)
        })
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
        // A row the service could not give back is not written.
        if let Some(limit) = self.answer_limit() {
            for change in changes {
                let bytes = |text: &String| Json::from(text.as_str()).to_string().len() as u64;
                let row: u64 = change
                    .values
                    .iter()
                    .map(|text| bytes(text) + queries::CELL)
                    .sum();
                if row + queries::ROW + around(change.values.len()) > limit {
                    return Err(self.too_large(table, &change.key));
                }
            }
        }
        let read = self.read(table, &conditional)?;
        let mut here: HashMap<&Key, Option<Vec<String>>> =
            conditional.into_iter().zip(read).collect();
        let mut statements = Vec::new();
        let mut keys = Vec::new();
        for change in changes {
            let row = here.get(&change.key).and_then(Option::as_ref);
            let statement = statement(table, change, row, self.reals.is_some())?;
            if let Some((sql, params)) = statement {
                statements.push((self.asked(table, sql), params));
                keys.push(change.key.clone());
                // What this one leaves is what the row's next change is
                // compared with, inside the same batch.
                here.insert(&change.key, change.to.map(|_| change.values.clone()));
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
    use smugglr_core::change::{Change, Op, op};
    use smugglr_core::row_hash::row_hash;

    use super::{Json, Transport, json, params, queries, statement};
    use crate::{Error, HttpSql, Place, Table, landed};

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

    /// A second change to a row is written over what the first leaves, all in
    /// one batch, and one whose row is not where it says is not (#778).
    #[test]
    fn changes_to_one_row_in_one_write_follow_each_other() -> Result<(), Error> {
        let sqlite = |source| Error::Sqlite {
            address: "memory".to_owned(),
            source,
        };
        let connection = rusqlite::Connection::open_in_memory().map_err(sqlite)?;
        connection
            .execute_batch(
                "CREATE TABLE note (id TEXT PRIMARY KEY, body TEXT);
                 INSERT INTO note VALUES
                     ('old', 'a'), ('gone', 'a'), ('moved', 'elsewhere'), ('part', 'a');",
            )
            .map_err(sqlite)?;
        let service = Service {
            connection,
            pragmas: true,
        };
        let mut place = HttpSql::through("memory", Box::new(service));
        let Some(table) = place.tables()?.into_iter().next() else {
            return Err(Error::Adapter("no table".to_owned()));
        };
        let change = |id: &str, from: Option<&str>, to: Option<&str>| {
            let row = |body: &str| vec![format!("'{id}'"), format!("'{body}'")];
            let hash = |body| row_hash(&row(body).iter().map(String::as_str).collect::<Vec<_>>());
            Change {
                op: op(from.map(hash), to.map(hash)),
                table: "note".to_owned(),
                key: vec![format!("'{id}'")],
                from: from.map(hash),
                to: to.map(hash),
                values: to.map(row).unwrap_or_default(),
            }
        };
        let changes = [
            change("new", None, Some("a")),
            change("new", Some("a"), Some("b")),
            change("old", Some("a"), Some("b")),
            change("moved", Some("a"), Some("b")),
            change("moved", Some("b"), Some("c")),
            change("new", Some("b"), Some("c")),
            change("gone", Some("a"), None),
            change("gone", None, Some("back")),
            change("old", Some("b"), None),
            // The first lands, and the second does not build on it.
            change("part", Some("a"), Some("b")),
            change("part", Some("a"), Some("c")),
        ];
        let written = place.write(&table, &changes)?;
        let made = [
            true, true, true, false, false, true, true, true, true, true, false,
        ];
        assert_eq!(landed(&changes, &written), made);
        let mut held = place.hashes(&table)?;
        held.sort();
        let after = |i: usize| (changes[i].key.clone(), changes[i].to.unwrap_or_default());
        assert_eq!(held[0], after(7));
        assert_eq!(held[2], after(5));
        assert_eq!(held[3], after(9));
        assert_eq!(held.len(), 4);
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

    /// A service of small answers whose every parameter may go as D1's
    /// adapter sends it: text, and the statement turning it back.
    #[derive(Debug)]
    struct Paged {
        connection: std::rc::Rc<rusqlite::Connection>,
        d1: bool,
    }

    impl Transport for Paged {
        fn send(&self, request: &Json) -> Result<(bool, Json), String> {
            if let Some(batch) = request["batch"].as_array() {
                let results = batch.iter().map(|each| Ok(self.send(each)?.1));
                let results = results.collect::<Result<Vec<Json>, String>>()?;
                return Ok((true, json!({ "results": results })));
            }
            let words = |err: rusqlite::Error| format!("{err}: {request}");
            let (sql, params) = if self.d1 {
                crate::d1::translate(request)?
            } else {
                let sql = request["sql"].as_str().unwrap_or("").to_owned();
                (
                    sql,
                    request["params"].as_array().cloned().unwrap_or_default(),
                )
            };
            let params = params.iter().map(|param| match param {
                Json::Number(n) => n.as_i64().map_or_else(
                    || rusqlite::types::Value::Real(n.as_f64().unwrap_or(0.0)),
                    rusqlite::types::Value::Integer,
                ),
                Json::String(text) => rusqlite::types::Value::Text(text.clone()),
                Json::Object(tagged) if tagged["$type"] == "bigint" => {
                    let digits = tagged["$value"].as_str().unwrap_or("");
                    rusqlite::types::Value::Integer(digits.parse().unwrap_or(0))
                }
                Json::Object(tagged) => rusqlite::types::Value::Blob(
                    smugglr_core::hex::unbase64(tagged["$value"].as_str().unwrap_or(""))
                        .unwrap_or_default(),
                ),
                _ => rusqlite::types::Value::Null,
            });
            let mut prepared = self.connection.prepare(&sql).map_err(words)?;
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
            Ok((true, json!({ "rows": rows })))
        }
    }

    /// Values that sort by their type, look like another's, or are alike to a
    /// collation and not to another.
    const VALUES: &[&str] = &[
        "NULL",
        "NULL",
        "''",
        "'a'",
        "'A'",
        "'a '",
        "'a  '",
        "'b'",
        "'B'",
        "'ab'",
        "'aB'",
        "'Z'",
        "'it''s'",
        "'\u{e9}'",
        "'\u{c9}'",
        "'\u{1f980}'",
        "'1'",
        "'12'",
        "'012'",
        "'1.0'",
        "'1e3'",
        "' 7'",
        "'-5'",
        "'9223372036854775807'",
        "'9223372036854775808'",
        "0",
        "1",
        "-1",
        "2",
        "12",
        "50",
        "1000",
        "9007199254740993",
        "9223372036854775807",
        "9223372036854775806",
        "-9223372036854775808",
        "0.5",
        "1.5",
        "-0.1",
        "0.1",
        "0.30000000000000004",
        "0.3",
        "1e300",
        "-1e300",
        "5e-324",
        "9007199254740992.0",
        "9.223372036854775807e18",
        "X''",
        "X'00'",
        "X'61'",
        "X'3132'",
        "X'FF'",
        "X'0061'",
    ];

    /// `keys` read many to a statement from `place` give what each gives
    /// alone, asked of `plain` by [`queries::row_within`]: its row, the one
    /// that writes the key as it is where several are alike, or none.
    fn many_as_one(
        place: &HttpSql,
        plain: &HttpSql,
        table: &Table,
        keys: &[Vec<String>],
    ) -> Result<(), Error> {
        let sql = queries::row_within(table, plain.value_limit());
        let many = place.read(table, &keys.iter().collect::<Vec<_>>())?;
        assert_eq!(many.len(), keys.len());
        for (key, found) in keys.iter().zip(many) {
            let rows = plain.query(&sql, &params(key)?)?;
            let rows = rows.iter().map(|row| plain.texts(row));
            let rows = rows.collect::<Result<Vec<_>, Error>>()?;
            let own = rows.iter().find(|row| table.key_of(row) == *key);
            assert_eq!(found.as_ref(), own.or(rows.first()), "{key:?}");
        }
        Ok(())
    }

    /// Tables of every kind of key SQLite allows, some thousand of them made
    /// by rule, each give the same rows in pages as in one answer, asked as
    /// HTTP-SQL and libSQL are and as D1 is. A table where two rows have one
    /// key, both holding NULL, may be refused instead, never given in part.
    /// Their keys, and others beside them, give the same rows many to a
    /// statement as one (#763).
    #[test]
    #[allow(clippy::too_many_lines)] // One rule, top to bottom.
    fn every_key_gives_the_same_rows_in_pages() -> Result<(), Error> {
        let mut state = 0x2026_1229_u64;
        let mut next = |below: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            usize::try_from(state >> 33).unwrap_or_default() % below
        };
        let (mut read, mut refused) = (0, 0);
        for made in 0..1_500 {
            let columns = 1 + next(3);
            let mut declared = Vec::new();
            let mut key = Vec::new();
            for i in 0..columns {
                let kind = ["", "TEXT", "INTEGER", "REAL", "NUMERIC", "BLOB"][next(6)];
                let collate = ["", "", "COLLATE NOCASE", "COLLATE RTRIM"][next(4)];
                declared.push(format!("k{i} {kind} {collate}"));
                let own = ["", "", "", "COLLATE BINARY", "COLLATE NOCASE"][next(5)];
                let order = ["", "", "DESC"][next(3)];
                key.push(format!("k{i} {own} {order}"));
            }
            // The key's columns in another order than the table's.
            key.rotate_left(next(columns));
            let without = ["", "", "WITHOUT ROWID"][next(3)];
            let mut sql = vec![format!(
                "CREATE TABLE t ({}, n INTEGER, PRIMARY KEY ({})) {without}",
                declared.join(", "),
                key.join(", ")
            )];
            sql.extend((0..60).map(|n| {
                let values: Vec<&str> = (0..columns).map(|_| VALUES[next(VALUES.len())]).collect();
                format!("INSERT INTO t VALUES ({}, {n})", values.join(", "))
            }));
            let connection =
                rusqlite::Connection::open_in_memory().map_err(|source| Error::Sqlite {
                    address: "made".to_owned(),
                    source,
                })?;
            for sql in &sql {
                // A row the table does not take is not in it.
                let _ = connection.execute_batch(sql);
            }
            let connection = std::rc::Rc::new(connection);
            let plain = Paged {
                connection: std::rc::Rc::clone(&connection),
                d1: false,
            };
            let plain = HttpSql::through("made", Box::new(plain));
            for d1 in [false, true] {
                let service = |most| -> Result<HttpSql, Error> {
                    let service = Paged {
                        connection: std::rc::Rc::clone(&connection),
                        d1,
                    };
                    Ok(HttpSql::through("made", Box::new(service)).max_answer(most))
                };
                let mut whole = service(None)?;
                let table = whole.tables()?.remove(0);
                let mut want = whole.hashes(&table)?;
                want.sort();
                let keys: std::collections::BTreeSet<_> =
                    want.iter().map(|(key, _)| key.clone()).collect();
                let mut asked: Vec<Vec<String>> = keys.iter().cloned().collect();
                asked.extend((0..60).map(|_| {
                    let value = |_| VALUES[next(VALUES.len())].to_owned();
                    (0..columns).map(value).collect()
                }));
                many_as_one(&whole, &plain, &table, &asked)?;
                match service(Some(1_800))?.hashes(&table) {
                    Ok(mut found) => {
                        found.sort();
                        assert_eq!(found, want, "{made}, D1 {d1}: {}", sql[0]);
                        read += 1;
                    }
                    Err(err) => {
                        let alike = keys.len() < want.len();
                        assert!(alike, "{made}, D1 {d1}: {err}: {}", sql[0]);
                        refused += 1;
                    }
                }
            }
        }
        assert!(read > 2_500, "{read} read, {refused} refused");
        Ok(())
    }

    /// `quote()` cuts a text at a NUL, so a page can end at a key that comes
    /// before its own rows. The read ends, and says so.
    #[test]
    fn a_key_that_leads_back_ends_the_read() -> Result<(), Error> {
        let sqlite = |source| Error::Sqlite {
            address: "made".to_owned(),
            source,
        };
        let connection = rusqlite::Connection::open_in_memory().map_err(sqlite)?;
        connection
            .execute_batch(
                "CREATE TABLE t (a TEXT NOT NULL, b INTEGER NOT NULL, PRIMARY KEY (a, b));
                 WITH RECURSIVE n(b) AS (SELECT 1 UNION ALL SELECT b + 1 FROM n WHERE b < 60)
                 INSERT INTO t SELECT iif(b % 2, 'k', 'k' || char(0) || 'a'), b FROM n",
            )
            .map_err(sqlite)?;
        let service = Paged {
            connection: std::rc::Rc::new(connection),
            d1: false,
        };
        let mut service = HttpSql::through("made", Box::new(service)).max_answer(Some(1_800));
        let table = service.tables()?.remove(0);
        let said = service.hashes(&table).map_err(|err| err.to_string());
        assert!(
            said.as_ref()
                .is_err_and(|err| err.contains("could not be read whole")),
            "{said:?}"
        );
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
        let Some((_, params)) = statement(&notes(), &change, Some(&here), false)? else {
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
        assert!(statement(&notes(), &change, Some(&here), false)?.is_none());
        assert!(statement(&notes(), &change, None, false)?.is_none());
        Ok(())
    }
}
