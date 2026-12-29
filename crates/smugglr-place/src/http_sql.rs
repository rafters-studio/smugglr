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
use smugglr_core::steering::Moment;

use crate::queries;
use crate::value::param;
use crate::{Error, ForeignKey, Key, Place, Row, Table, TooLarge};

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
    /// The tables whose last [`Place::hashes`] took several answers.
    paged: BTreeSet<String>,
    /// Whether the last [`Place::hashes_from`] did.
    from_in_pages: bool,
}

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

/// How often a table is read in pages before a count of its rows that does
/// not agree stops the run.
const READS: usize = 3;

/// What a service answered a read with.
#[derive(Debug)]
enum Answer {
    /// Its rows, each its columns' `quote()` text.
    Rows(Vec<Vec<String>>),
    /// They take more than one answer carries; the bytes they need, when
    /// known.
    TooLarge(Option<u64>),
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
            paged: BTreeSet::new(),
            from_in_pages: false,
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

    /// The most bytes one answer carries.
    fn answer_limit(&self) -> u64 {
        self.max_answer
            .or_else(|| self.transport.answer_limit())
            .unwrap_or(ASSUMED_LIMIT)
    }

    fn failed(&self, what: impl std::fmt::Display) -> Error {
        Error::Adapter(format!("{}: {what}", self.address))
    }

    /// Sends `body` and returns the success envelope, or the error's.
    fn send(&self, body: &Json) -> Result<Result<Json, Json>, Error> {
        let (succeeded, envelope) = self.transport.send(body).map_err(|err| self.failed(err))?;
        Ok(if succeeded {
            Ok(envelope)
        } else {
            Err(envelope)
        })
    }

    /// What the service refused, from its error envelope.
    fn refused(&self, envelope: &Json) -> Error {
        let error = &envelope["error"];
        self.failed(format_args!(
            "{} {}",
            error["code"].as_str().unwrap_or("error"),
            error["message"]
                .as_str()
                .map_or_else(|| envelope.to_string(), str::to_owned)
        ))
    }

    /// Sends `body` and returns the success envelope.
    fn post(&self, body: &Json) -> Result<Json, Error> {
        self.send(body)?.map_err(|envelope| self.refused(&envelope))
    }

    /// [`HttpSql::post`], or `None` when the answer is too large to give.
    fn post_within(&self, body: &Json) -> Result<Option<Json>, Error> {
        match self.send(body)? {
            Ok(envelope) => Ok(Some(envelope)),
            Err(envelope) if envelope["error"]["code"] == TOO_LARGE => Ok(None),
            Err(envelope) => Err(self.refused(&envelope)),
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
    fn by_key(&self, table: &Table, keys: &[&Key]) -> Result<Vec<Option<Row>>, Error> {
        if self.max_answer.is_some() {
            return self.read_within(table, keys);
        }
        // A value over the place's limit is never quoted, so the service
        // never fails the read; the engine refuses and names it.
        let sql = queries::row_within(table, self.value_limit());
        // No more statements than there is room to answer.
        let most = self
            .transport
            .answer_limit()
            .and_then(|limit| usize::try_from(limit / (PER_STATEMENT + FIRST_GUESS)).ok())
            .unwrap_or(usize::MAX)
            .max(1);
        let mut rows = Vec::with_capacity(keys.len());
        for keys in keys.chunks(most) {
            let statements = keys
                .iter()
                .map(|key| Ok((sql.clone(), params(key)?)))
                .collect::<Result<Vec<Statement>, Error>>()?;
            let Some(response) = self.post_within(&batch_of(&statements, false))? else {
                rows.extend(self.read_within(table, keys)?);
                continue;
            };
            for result in self.results(&response, keys.len())? {
                let row = self.rows_of(&result)?;
                let row = row.first().map(|row| self.texts(row)).transpose()?;
                rows.push(row.map(Row::Whole));
            }
        }
        Ok(rows)
    }

    /// [`HttpSql::by_key`] in batches whose rows are each given only when they
    /// fit their share of the answer. One that does not says its bytes, and
    /// is read again with others as large, or by itself; one too large for an
    /// answer of its own is read by [`HttpSql::too_large`].
    fn read_within(&self, table: &Table, keys: &[&Key]) -> Result<Vec<Option<Row>>, Error> {
        let limit = self.answer_limit();
        let width = table.columns.len();
        let sql = queries::row_within(table, self.value_limit());
        let around = around(width);
        let mut rows: Vec<Option<Row>> = vec![None; keys.len()];
        let mut left: Vec<(u64, usize)> = (0..keys.len()).map(|i| (FIRST_GUESS, i)).collect();
        // Less when the service refuses what its limit should allow.
        let mut room = limit;
        while !left.is_empty() {
            left.sort_unstable();
            let fit = (1..)
                .zip(&left)
                .take_while(|(n, (bytes, _))| n * (bytes + around) <= room)
                .count()
                .max(1);
            let chunk: Vec<(u64, usize)> = left.drain(..fit).collect();
            let share = if fit == 1 { limit } else { room / fit as u64 }.saturating_sub(around);
            let sql = queries::within(&sql, width, share);
            let statements = chunk
                .iter()
                .map(|&(_, i)| Ok((sql.clone(), params(keys[i])?)))
                .collect::<Result<Vec<Statement>, Error>>()?;
            let Some(response) = self.post_within(&batch_of(&statements, false))? else {
                if let [(_, i)] = chunk[..] {
                    rows[i] = self.too_large(table, keys[i])?;
                } else {
                    room /= 2;
                    left.extend(chunk);
                }
                continue;
            };
            for ((_, i), result) in chunk.into_iter().zip(self.results(&response, fit)?) {
                match self.fitting(&result, share)? {
                    Answer::Rows(found) => rows[i] = found.into_iter().next().map(Row::Whole),
                    Answer::TooLarge(_) if fit == 1 => rows[i] = self.too_large(table, keys[i])?,
                    Answer::TooLarge(bytes) => left.push((bytes.unwrap_or(limit), i)),
                }
            }
        }
        Ok(rows)
    }

    /// The row `key` names, which one answer cannot carry: each value that
    /// takes more than its share of one is left out, so the engine refuses the
    /// row and names it, and moves every other.
    fn too_large(&self, table: &Table, key: &Key) -> Result<Option<Row>, Error> {
        let limit = self.answer_limit();
        let width = table.columns.len();
        let room = limit.saturating_sub(around(width));
        // quote() makes a blob twice its size, and JSON may make text larger
        // again. Less still when the service carries less than its limit.
        let mut share = limit / (8 * width.max(1) as u64);
        loop {
            let sql = queries::within(&queries::row_within(table, share), width, room);
            let result = self.post_within(&json!({"sql": sql, "params": params(key)?}))?;
            let answer = result.map(|result| self.fitting(&result, room));
            if let Some(Answer::Rows(rows)) = answer.transpose()? {
                return Ok(rows.into_iter().next().map(|row| {
                    let values: Vec<Result<String, u64>> = row
                        .into_iter()
                        .map(|value| match value.strip_prefix("@over ") {
                            Some(bytes) => Err(bytes.parse().unwrap_or(u64::MAX)),
                            None => Ok(value),
                        })
                        .collect();
                    // Smaller by now, it fits.
                    let whole: Result<Vec<String>, u64> = values.iter().cloned().collect();
                    whole.map_or_else(
                        |_| {
                            Row::TooLarge(TooLarge {
                                values,
                                limit,
                                place: self.address.clone(),
                            })
                        },
                        Row::Whole,
                    )
                }));
            }
            if share == 0 {
                return Err(self.failed(format_args!(
                    "the row {} of {} does not fit one answer, at most {limit} bytes",
                    key.join(", "),
                    table.name
                )));
            }
            share /= 8;
        }
    }

    /// The rows of a statement [`queries::within`] made with `room`.
    fn fitting(&self, result: &Json, room: u64) -> Result<Answer, Error> {
        let rows = self.rows_of(result)?;
        let bytes = rows
            .first()
            .and_then(|row| row.first())
            .and_then(Json::as_u64)
            .ok_or_else(|| self.failed("an answer without its size"))?;
        if bytes == 0 {
            return Ok(Answer::Rows(Vec::new()));
        }
        if bytes > room {
            return Ok(Answer::TooLarge(Some(bytes)));
        }
        rows.iter()
            .map(|row| self.texts(row.get(1..).unwrap_or_default()))
            .collect::<Result<_, _>>()
            .map(Answer::Rows)
    }

    /// Runs one statement that selects `width` columns of `quote()` text.
    fn ask(&self, sql: &str, params: &[Json], width: usize) -> Result<Answer, Error> {
        let room = self
            .max_answer
            .map(|limit| limit.saturating_sub(around(width)));
        let body = match room {
            Some(room) => json!({"sql": queries::within(sql, width, room), "params": params}),
            None => json!({"sql": sql, "params": params}),
        };
        let answer = match (self.post_within(&body)?, room) {
            (None, _) => return Ok(Answer::TooLarge(None)),
            (Some(result), Some(room)) => self.fitting(&result, room)?,
            (Some(result), None) => Answer::Rows(
                self.rows_of(&result)?
                    .iter()
                    .map(|row| self.texts(row))
                    .collect::<Result<_, _>>()?,
            ),
        };
        match &answer {
            Answer::Rows(rows) if rows.iter().any(|row| row.len() != width) => {
                Err(self.failed("a row without all of its columns"))
            }
            _ => Ok(answer),
        }
    }

    /// Every row of `table`, or those `filter` finds, in pages by its primary
    /// key: what `each` makes of the key and the row, whose values are what
    /// `cells` selects after the key, the columns `at`.
    ///
    /// The rows are counted before and after. When both counts agree and the
    /// pages gave another number, rows were missed, or as many were added as
    /// deleted meanwhile, and the table is read again; a third time stops the
    /// run. When the counts differ, others wrote during the read, and a row it
    /// did not give may be one they added: a key taken for deleted is looked
    /// up first ([`Place::confirm_gone`]).
    fn pages<T>(
        &self,
        table: &Table,
        (cells, at): (&str, &[usize]),
        filter: Option<&str>,
        each: impl Fn(Key, Row) -> T,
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
        let mut before = count()?;
        let mut given = 0;
        for _ in 0..READS {
            let rows = self.pages_once(table, (cells, at), filter, &each)?;
            let after = count()?;
            given = rows.len() as u64;
            if given == before || before != after {
                return Ok(rows);
            }
            before = after;
        }
        Err(self.failed(format_args!(
            "{} holds {before} rows and gave {given} in pages, so it cannot be read whole: \
             two rows may share a key that holds NULL",
            table.name
        )))
    }

    /// The pages, once.
    ///
    /// A page is as many rows as take half of what one answer carries, by the
    /// bytes of the page before it, since how a service counts them is its
    /// own. One refused as too large is read again smaller.
    fn pages_once<T>(
        &self,
        table: &Table,
        (cells, at): (&str, &[usize]),
        filter: Option<&str>,
        each: impl Fn(Key, Row) -> T,
    ) -> Result<Vec<T>, Error> {
        let width = table.key.len();
        let most = (self.answer_limit() / 2).max(1);
        let mut aim = most;
        let mut count = (aim / FIRST_GUESS).max(1);
        let mut after: Option<Key> = None;
        let mut all = Vec::new();
        loop {
            let page = |cells: &str| queries::page(table, cells, filter, after.as_ref(), count);
            let params = after.as_ref().map_or(Ok(Vec::new()), |key| params(key))?;
            // The last key read, and whether the table ends there.
            let (end, last) = match self.ask(&page(cells), &params, width + at.len())? {
                Answer::Rows(rows) => {
                    let bytes: u64 = rows
                        .iter()
                        .flatten()
                        .map(|text| text.len() as u64 + queries::CELL)
                        .sum();
                    let read = rows.len() as u64;
                    let end = rows.last().map(|row| row[..width].to_vec());
                    all.extend(rows.into_iter().map(|mut key| {
                        let row = key.split_off(width);
                        each(key, Row::Whole(row))
                    }));
                    let last = read < count;
                    aim = (aim + aim / 2).min(most);
                    count = (read * aim / bytes.max(1)).max(1);
                    (end, last)
                }
                Answer::TooLarge(Some(bytes)) if count > 1 => {
                    let fewer = u128::from(count) * u128::from(aim) / u128::from(bytes);
                    count = u64::try_from(fewer).unwrap_or(1).clamp(1, count - 1);
                    continue;
                }
                Answer::TooLarge(_) if count > 1 => {
                    aim = (aim / 2).max(1);
                    count /= 2;
                    continue;
                }
                // One row: its key, and then the row as it is read by key.
                Answer::TooLarge(_) => {
                    let keys = self.ask(&page(&queries::keyed(table, &[])), &params, width)?;
                    let Answer::Rows(mut keys) = keys else {
                        return Err(self.failed(format_args!(
                            "a key of {} does not fit one answer",
                            table.name
                        )));
                    };
                    let end = keys.pop();
                    if let Some(key) = &end
                        && let Some(row) = self.by_key(table, &[key])?.pop().flatten()
                    {
                        all.push(each(key.clone(), only(row, at)));
                    }
                    let last = end.is_none();
                    (end, last)
                }
            };
            if last {
                return Ok(all);
            }
            // A key whose text quote() cuts short, at a NUL, names no place
            // to go on from.
            if end == after {
                return Err(self.failed(format_args!(
                    "{} cannot be read past the key {}",
                    table.name,
                    end.unwrap_or_default().join(", ")
                )));
            }
            after = end;
        }
    }

    /// Every row of `table`, or those `filter` finds, and its key, as `each`
    /// takes them: in one answer when they fit one, else in pages, which it
    /// says.
    fn whole<T>(
        &self,
        table: &Table,
        filter: Option<&str>,
        each: impl Fn(Key, Row) -> T,
    ) -> Result<(Vec<T>, bool), Error> {
        let limit = self.value_limit();
        let sql = queries::quoted_rows(table, limit);
        let sql = filter.map_or_else(|| sql.clone(), |filter| format!("{sql} WHERE {filter}"));
        let width = table.key.len();
        match self.ask(&sql, &[], width + table.columns.len())? {
            Answer::Rows(rows) => {
                let rows = rows.into_iter().map(|mut key| {
                    let row = key.split_off(width.min(key.len()));
                    each(key, Row::Whole(row))
                });
                Ok((rows.collect(), false))
            }
            Answer::TooLarge(_) => {
                let at: Vec<usize> = (0..table.columns.len()).collect();
                let cells = queries::keyed_rows(table, limit);
                Ok((self.pages(table, (&cells, &at), filter, each)?, true))
            }
        }
    }
}

/// Only the values of `row` in the columns `at`.
fn only(row: Row, at: &[usize]) -> Row {
    match row {
        Row::Whole(row) => Row::Whole(at.iter().filter_map(|&i| row.get(i).cloned()).collect()),
        Row::TooLarge(row) => Row::TooLarge(TooLarge {
            values: at
                .iter()
                .filter_map(|&i| row.values.get(i).cloned())
                .collect(),
            ..row
        }),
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
        let (hashes, paged) = self.whole(table, None, |key, row| (key, row.hash()))?;
        if paged {
            self.paged.insert(table.name.clone());
        } else {
            self.paged.remove(&table.name);
        }
        Ok(hashes)
    }

    fn hashes_from(
        &mut self,
        table: &Table,
        columns: &[String],
        from: Moment,
    ) -> Result<Vec<(Key, [u8; 16], Vec<String>)>, Error> {
        let filter = crate::from_filter(self, table, columns, from);
        let (rows, paged) = self.whole(table, Some(&filter), |key, row| {
            crate::hashed_from(table, columns, key, &row)
        })?;
        self.from_in_pages = paged;
        Ok(rows)
    }

    fn read_in_pages(&self) -> bool {
        self.from_in_pages
    }

    fn values(&mut self, table: &Table, columns: &[String]) -> Result<Vec<Vec<String>>, Error> {
        match self.ask(&queries::values(table, columns), &[], columns.len())? {
            Answer::Rows(rows) => Ok(rows),
            Answer::TooLarge(_) => {
                let at: Vec<usize> = crate::positions(table, columns).collect();
                let cells = queries::keyed(table, columns);
                self.pages(table, (&cells, &at), None, |_, row| {
                    let text = |i| row.get(i).unwrap_or("''").to_owned();
                    (0..at.len()).map(text).collect()
                })
            }
        }
    }

    fn select(&mut self, sql: &str, texts: &[String]) -> Result<Vec<Vec<String>>, Error> {
        self.query(sql, &params(texts)?)?
            .iter()
            .map(|row| self.texts(row))
            .collect()
    }

    fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, Error> {
        self.read(table, keys)?
            .into_iter()
            .map(|row| match row {
                Row::Whole(row) => Ok(row),
                Row::TooLarge(ref large) => Err(self.failed(format_args!(
                    "the row {} of {} does not fit one answer, at most {} bytes",
                    row.key(table).join(", "),
                    table.name,
                    large.limit
                ))),
            })
            .collect()
    }

    fn read(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Row>, Error> {
        let keys: Vec<&Key> = keys.iter().collect();
        Ok(self.by_key(table, &keys)?.into_iter().flatten().collect())
    }

    fn confirm_gone(&mut self, table: &Table, keys: &[Key]) -> Result<(), Error> {
        if !self.paged.contains(&table.name) {
            return Ok(());
        }
        match self.read(table, keys)?.first() {
            None => Ok(()),
            Some(row) => Err(self.failed(format_args!(
                "{} holds the row {}, which reading it in pages did not give; nothing is taken \
                 for deleted. Run again",
                table.name,
                row.key(table).join(", ")
            ))),
        }
    }

    fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, Error> {
        let conditional: Vec<&Key> = changes
            .iter()
            .filter(|change| change.from.is_some())
            .map(|change| &change.key)
            .collect();
        let mut read = self.by_key(table, &conditional)?.into_iter();
        let mut statements = Vec::new();
        let mut keys = Vec::new();
        for change in changes {
            let here = if change.from.is_some() {
                // One too large to read has no condition to write it on.
                match read.next().flatten() {
                    Some(Row::Whole(row)) => Some(row),
                    _ => None,
                }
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

    /// A service of small answers whose every parameter may go as D1's
    /// adapter sends it: text, and the statement turning it back.
    #[derive(Debug)]
    struct Paged {
        connection: std::rc::Rc<rusqlite::Connection>,
        d1: bool,
    }

    impl Transport for Paged {
        fn send(&self, request: &Json) -> Result<(bool, Json), String> {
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

    /// Tables of every kind of key SQLite allows, some thousand of them made
    /// by rule, each give the same rows in pages as in one answer, asked as
    /// HTTP-SQL and libSQL are and as D1 is. A table where two rows have one
    /// key, both holding NULL, may be refused instead, never given in part.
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
                match service(Some(1_800))?.hashes(&table) {
                    Ok(mut found) => {
                        found.sort();
                        assert_eq!(found, want, "{made}, D1 {d1}: {}", sql[0]);
                        read += 1;
                    }
                    Err(err) => {
                        assert!(
                            keys.len() < want.len(),
                            "{made}, D1 {d1}: {err}: {}",
                            sql[0]
                        );
                        refused += 1;
                    }
                }
            }
        }
        println!("{read} read alike, {refused} refused");
        assert!(read > 2_500, "{read} read, {refused} refused");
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
