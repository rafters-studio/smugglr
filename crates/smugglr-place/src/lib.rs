//! The places smugglr keeps in step (FR-SMUGGLR-071).
//!
//! A place is any SQLite database smugglr can reach: a local file, a service
//! that speaks HTTP-SQL, a hosted SQLite service through its adapter, a
//! browser tab. Every place speaks [`Place`], so anyone can write an adapter
//! for a service smugglr does not know.
//!
//! A place computes each row's hash where the data lives, with the engine's
//! one hash definition over the row's `quote()` text, and returns key and
//! hash; it reads row values only for the keys the engine asks for. A place
//! never builds a [`Change`] and never decides anything: the engine does.
//! Rows travel as SQLite's `quote()` text of each column, so every value,
//! integers beyond 2^53 included, is read without loss.

#[cfg(feature = "native")]
pub mod d1;
pub mod http_sql;
#[cfg(feature = "native")]
pub mod local_file;
#[cfg_attr(not(feature = "native"), allow(dead_code))]
mod queries;
mod value;

use smugglr_core::change::Change;
use smugglr_core::steering::Moment;

#[cfg(feature = "native")]
pub use d1::D1;
pub use http_sql::{HttpSql, Transport};
#[cfg(feature = "native")]
pub use local_file::LocalFile;
pub use queries::ident;

/// What a place says when it cannot do what was asked.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The address names a database that is not SQLite.
    #[error("smugglr keeps SQLite in step with SQLite.")]
    OtherEngine,
    /// The address names a kind of place smugglr cannot reach.
    #[error("smugglr cannot reach {0}:// places")]
    Unreachable(String),
    /// A hosted place needs a variable that is not set.
    #[error("{address} needs {var}, and it is not set")]
    Missing {
        /// The place's address.
        address: String,
        /// The variable.
        var: &'static str,
    },
    /// A value is not SQLite `quote()` text.
    #[error("{0:?} is not SQLite quote() text")]
    Value(String),
    /// SQLite refused, in the file at `address`.
    #[cfg(feature = "native")]
    #[error("{address}: {source}")]
    Sqlite {
        /// The place's address.
        address: String,
        /// What SQLite said.
        #[source]
        source: rusqlite::Error,
    },
    /// An adapter's own failure, in its own words.
    #[error("{0}")]
    Adapter(String),
}

/// A local SQLite file's value limit, the largest value whose `quote()`
/// text it can build: SQLite's `SQLITE_MAX_LENGTH` of 1,000,000,000 bytes
/// halved for a blob's hex, less 5% headroom (FR-SMUGGLR-071 rev 11).
pub const LOCAL_LIMIT: u64 = 475_000_000;

/// A row's key: SQLite's `quote()` text of each primary-key column, in key
/// order.
pub type Key = Vec<String>;

/// One table of a place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    /// The table's name.
    pub name: String,
    /// Its column names, in column order.
    pub columns: Vec<String>,
    /// Each column's declared type, in column order; empty text for a
    /// column declared without one.
    pub types: Vec<String>,
    /// Its primary key's column names, in key order; empty when it declares
    /// none.
    pub key: Vec<String>,
    /// The database hands out the table's keys itself: in SQLite, its key is
    /// one column declared `INTEGER PRIMARY KEY`, the rowid.
    pub self_keyed: bool,
}

/// A row read by its key ([`Place::read`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Row {
    /// Its columns' `quote()` text, in column order.
    Whole(Vec<String>),
    /// It does not fit one answer of its service, and cannot be moved.
    TooLarge(TooLarge),
}

/// A row that does not fit one answer of its service (FR-SMUGGLR-071).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TooLarge {
    /// In column order, each value's `quote()` text, or the bytes of one left
    /// out for its size.
    pub values: Vec<Result<String, u64>>,
    /// The most bytes the service answers with.
    pub limit: u64,
    /// The service's address.
    pub place: String,
}

impl TooLarge {
    /// The first value left out: its column's position and its bytes.
    #[must_use]
    pub fn left_out(&self) -> Option<(usize, u64)> {
        let mut values = self.values.iter().enumerate();
        values.find_map(|(i, value)| Some((i, *value.as_ref().err()?)))
    }
}

impl Row {
    /// The `quote()` text of the value in column `i`; `None` for one left
    /// out.
    #[must_use]
    pub fn get(&self, i: usize) -> Option<&str> {
        match self {
            Self::Whole(row) => row.get(i).map(String::as_str),
            Self::TooLarge(row) => row.values.get(i)?.as_deref().ok(),
        }
    }

    /// Its key, as a row of `table`.
    #[must_use]
    pub fn key(&self, table: &Table) -> Key {
        positions(table, &table.key)
            .filter_map(|i| self.get(i).map(str::to_owned))
            .collect()
    }

    /// Its hash. One that does not fit an answer has a hash that no row's
    /// values have, the same until a value it could read or the bytes of one
    /// it could not change, so it is held and is never taken for deleted.
    #[must_use]
    pub fn hash(&self) -> [u8; 16] {
        let texts: Vec<String> = match self {
            Self::Whole(row) => {
                let row: Vec<&str> = row.iter().map(String::as_str).collect();
                return smugglr_core::row_hash::row_hash(&row);
            }
            Self::TooLarge(row) => row
                .values
                .iter()
                // Never quote() text, which begins with no letter but N and X.
                .map(|value| match value {
                    Ok(text) => text.clone(),
                    Err(bytes) => format!("too large: {bytes}"),
                })
                .collect(),
        };
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        smugglr_core::row_hash::row_hash(&texts)
    }
}

/// One foreign key of a table, as the place declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKey {
    /// The table it references.
    pub parent: String,
    /// Its columns in the referencing table, in the key's order.
    pub columns: Vec<String>,
    /// The referenced table's column each matches, in the same order;
    /// `None` where it references the table's primary key.
    pub to: Vec<Option<String>>,
}

impl Table {
    /// The key of `row`, a row of this table in column order.
    #[must_use]
    pub fn key_of(&self, row: &[String]) -> Key {
        self.key
            .iter()
            .filter_map(|column| self.columns.iter().position(|c| c == column))
            .filter_map(|i| row.get(i).cloned())
            .collect()
    }
}

/// A database smugglr keeps in step.
///
/// Keys and values are SQLite's `quote()` text of each column; hashes are
/// [`row_hash`](smugglr_core::row_hash::row_hash) of the row's columns in
/// column order.
pub trait Place {
    /// The place's address, the same every run.
    fn address(&self) -> &str;

    /// The host's own tables, as names or patterns with `*` and `?`: a sync
    /// with this place ignores them on both sides, and the place never reads
    /// them (FR-SMUGGLR-066). None by default.
    fn own_tables(&self) -> &[&str] {
        &[]
    }

    /// The tables `table`'s foreign keys reference, itself among them when
    /// it references itself: a write into a place that enforces foreign keys
    /// puts these tables' rows first (#652) and deletes theirs last (#707).
    /// None by default.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn parents(&mut self, table: &str) -> Result<Vec<String>, Error> {
        let _ = table;
        Ok(Vec::new())
    }

    /// The foreign keys of `table` the place enforces: a row written into it
    /// that references a row it does not hold is refused (#715). None when
    /// the place does not enforce foreign keys, and by default.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn foreign_keys(&mut self, table: &str) -> Result<Vec<ForeignKey>, Error> {
        let _ = table;
        Ok(Vec::new())
    }

    /// The place's value limit: the largest value, in bytes, whose
    /// `quote()` text it can build (FR-SMUGGLR-071 rev 11). A local file's,
    /// [`LOCAL_LIMIT`], by default.
    fn value_limit(&self) -> u64 {
        LOCAL_LIMIT
    }

    /// Who the place is: its address by default, and for a hosted place
    /// what names it there, such as a D1 database's account and uuid
    /// (FR-SMUGGLR-085).
    ///
    /// # Errors
    /// When the place cannot be asked.
    fn identity(&mut self) -> Result<String, Error> {
        Ok(self.address().to_owned())
    }

    /// Every table the place holds, except SQLite's own. A table of the
    /// host's own ([`Place::own_tables`]) is named and never read, so it has
    /// no columns.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn tables(&mut self) -> Result<Vec<Table>, Error>;

    /// Each row's key and hash, computed where the data lives.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn hashes(&mut self, table: &Table) -> Result<Vec<(Key, [u8; 16])>, Error>;

    /// Runs one statement that reads, its parameters given as `quote()`
    /// text, and returns each row's columns as the text selected. Every
    /// question the 2jz-gte engine asks is one of these, so every place
    /// answers the same questions the same way and all hashing is done by
    /// the engine. A place not given this statement says so.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn select(&mut self, sql: &str, params: &[String]) -> Result<Vec<Vec<String>>, Error> {
        let _ = (sql, params);
        Err(Error::Adapter(format!(
            "{} cannot be asked a statement yet",
            self.address()
        )))
    }

    /// [`Place::hashes`] for only the rows with a value in `columns` at or
    /// past the moment `from`, each with the `quote()` text of its values in
    /// `columns`. With them, in the same statement, come the rows whose values
    /// do not say so by how they sort: those with no value in any of
    /// `columns`, and those written in another style than an ISO date, before
    /// `from` or after it. The engine reads each to tell. The place says
    /// first whether its columns are indexed, which decides how it is asked.
    ///
    /// # Errors
    /// When the place cannot be read.
    #[allow(clippy::type_complexity)] // A row: its key, its hash, its values.
    fn hashes_from(
        &mut self,
        table: &Table,
        columns: &[String],
        from: Moment,
    ) -> Result<Vec<(Key, [u8; 16], Vec<String>)>, Error> {
        let sql = format!(
            "{} WHERE {}",
            queries::quoted_rows(table, self.value_limit()),
            from_filter(self, table, columns, from)
        );
        Ok(self
            .select(&sql, &[])?
            .into_iter()
            .map(|mut key| {
                let row = key.split_off(table.key.len().min(key.len()));
                hashed_from(table, columns, key, &Row::Whole(row))
            })
            .collect())
    }

    /// Whether the last [`Place::hashes_from`] took several answers, so a row
    /// written while it was read may be missing beside one written after it.
    fn read_in_pages(&self) -> bool {
        false
    }

    /// The `quote()` text of each row's values in `columns`, for every row of
    /// the table: which of them is furthest is the engine's to read.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn values(&mut self, table: &Table, columns: &[String]) -> Result<Vec<Vec<String>>, Error> {
        self.select(&queries::values(table, columns), &[])
    }

    /// The columns of each row whose key is asked for, in column order; a key
    /// with no row is left out.
    ///
    /// # Errors
    /// When the place cannot be read, or cannot give one of the rows for its
    /// size ([`Row::TooLarge`]).
    fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, Error>;

    /// [`Place::rows`], where a row too large for the place to give is one of
    /// the rows and no error. A place that can give any row has none.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn read(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Row>, Error> {
        Ok(self
            .rows(table, keys)?
            .into_iter()
            .map(Row::Whole)
            .collect())
    }

    /// Checks that the place holds no row at any of `keys`, which its last
    /// [`Place::hashes`] of `table` did not give, before they are taken for
    /// deleted. A place that read the table in one answer knows it; one that
    /// read it in several looks each key up.
    ///
    /// # Errors
    /// When the place holds one of them, or cannot be read.
    fn confirm_gone(&mut self, table: &Table, keys: &[Key]) -> Result<(), Error> {
        let _ = (table, keys);
        Ok(())
    }

    /// Each row's key and its weight: the bytes of its columns' `quote()`
    /// text, what the row is when it travels. A first sync weighs itself with
    /// this before it moves anything (FR-SMUGGLR-065).
    ///
    /// The default reads every row through [`Place::rows`]; a place that can
    /// weigh rows where the data lives should do so instead.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn weights(&mut self, table: &Table) -> Result<Vec<(Key, u64)>, Error> {
        let keys: Vec<Key> = self
            .hashes(table)?
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        Ok(self
            .read(table, &keys)?
            .iter()
            .map(|row| {
                let weight = match row {
                    Row::Whole(row) => row.iter().map(|column| column.len() as u64).sum(),
                    // It does not move.
                    Row::TooLarge(_) => 0,
                };
                (row.key(table), weight)
            })
            .collect())
    }

    /// Writes the changes to the table, all in one transaction, each only
    /// where its row is still at the change's `from` (no row when `from` is
    /// `None`), and returns the keys of the rows it wrote. The engine's
    /// statement carries that condition; the place decides nothing.
    ///
    /// # Errors
    /// When the place cannot be written; nothing is then written.
    fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, Error>;
}

/// The condition [`Place::hashes_from`] asks `place` with.
fn from_filter<P: Place + ?Sized>(
    place: &mut P,
    table: &Table,
    columns: &[String],
    from: Moment,
) -> String {
    // Asked of the place's schema, before the one statement that reads the
    // table's rows: which question finds them fastest. Both find the same
    // rows, so a service that refuses the PRAGMA is one with no index; a
    // place that is gone says so when the rows are read.
    let name = format!("'{}'", table.name.replace('\'', "''"));
    let indexed = place
        .select(queries::INDEXED, &[name])
        .unwrap_or_default()
        .concat();
    let indexed = columns
        .iter()
        .all(|column| indexed.iter().any(|i| i.eq_ignore_ascii_case(column)));
    queries::from(table, columns, from, indexed)
}

/// A row [`Place::hashes_from`] read: its key, its hash and its values in
/// `columns`, one left out for its size as text that is no date.
fn hashed_from(
    table: &Table,
    columns: &[String],
    key: Key,
    row: &Row,
) -> (Key, [u8; 16], Vec<String>) {
    let steering = positions(table, columns)
        .map(|at| row.get(at).unwrap_or("''").to_owned())
        .collect();
    (key, row.hash(), steering)
}

/// Where each of `columns` is in a row of `table`.
fn positions<'a>(table: &'a Table, columns: &'a [String]) -> impl Iterator<Item = usize> + 'a {
    columns
        .iter()
        .filter_map(|column| table.columns.iter().position(|c| c == column))
}

/// Database addresses that name another engine.
#[cfg(feature = "native")]
const OTHER_ENGINES: &[&str] = &[
    "postgres",
    "postgresql",
    "mysql",
    "mariadb",
    "sqlserver",
    "mssql",
    "oracle",
    "mongodb",
    "mongodb+srv",
    "redis",
    "cockroachdb",
    "duckdb",
];

/// Opens the place an address names: a path or `file://` URL is a local
/// file, an `http://` or `https://` URL a service that speaks HTTP-SQL, and
/// `d1://<database-name>` a Cloudflare D1 database, the HTTP-SQL place
/// through D1's adapter.
///
/// # Errors
/// [`Error::OtherEngine`] for a database that is not SQLite,
/// [`Error::Unreachable`] for a kind of place smugglr cannot reach,
/// [`Error::Missing`] for a D1 database without its account id or token,
/// and the place's own error when it cannot be opened.
#[cfg(feature = "native")]
pub fn open(address: &str) -> Result<Box<dyn Place>, Error> {
    match file_path(address) {
        Some(path) => Ok(Box::new(LocalFile::open(path)?)),
        None => Ok(Box::new(service(address)?)),
    }
}

/// The file an address names, if it names one.
#[must_use]
pub fn file_path(address: &str) -> Option<&str> {
    match address.split_once("://") {
        None => Some(address),
        Some(("file", path)) => Some(path),
        Some(_) => None,
    }
}

/// The service an address names that is not a file.
///
/// # Errors
/// As [`open`] says.
#[cfg(feature = "native")]
pub fn service(address: &str) -> Result<HttpSql, Error> {
    let (scheme, name) = address.split_once("://").unwrap_or(("", address));
    if scheme.eq_ignore_ascii_case("d1") {
        D1::open(name)
    } else if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
        Ok(HttpSql::open(address))
    } else if OTHER_ENGINES.contains(&scheme.to_ascii_lowercase().as_str()) {
        Err(Error::OtherEngine)
    } else {
        Err(Error::Unreachable(scheme.to_owned()))
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::{Error, open};

    #[test]
    fn another_engine_is_refused() {
        assert!(matches!(
            open("postgres://db.example.com/shop"),
            Err(Error::OtherEngine)
        ));
    }
}
