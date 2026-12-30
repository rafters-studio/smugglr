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
pub mod libsql;
#[cfg(feature = "native")]
pub mod local_file;
#[cfg_attr(not(feature = "native"), allow(dead_code))]
mod queries;
#[cfg(feature = "native")]
pub mod rqlite;
mod value;

use std::collections::HashMap;

use smugglr_core::change::Change;
use smugglr_core::steering::Moment;

#[cfg(feature = "native")]
pub use d1::D1;
pub use http_sql::{HttpSql, Transport};
#[cfg(feature = "native")]
pub use libsql::Libsql;
#[cfg(feature = "native")]
pub use local_file::LocalFile;
pub use queries::ident;
#[cfg(feature = "native")]
pub use rqlite::Rqlite;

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
        var: String,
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

    /// What the place's database stands at: the same as at an earlier call
    /// only when nothing was committed to it in between, by this connection
    /// or another. `None`, by default, when the place cannot say (#758).
    ///
    /// # Errors
    /// When the place cannot be read.
    fn version(&mut self) -> Result<Option<(i64, u64)>, Error> {
        Ok(None)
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
            .map(|row| hashed_from(table, columns, row))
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
    /// When the place cannot be read.
    fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, Error>;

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
            .rows(table, &keys)?
            .into_iter()
            .map(|row| {
                let weight = row.iter().map(|column| column.len() as u64).sum();
                (table.key_of(&row), weight)
            })
            .collect())
    }

    /// Writes the changes to the table in order, all in one transaction, each
    /// only where its row is still at the change's `from` (no row when `from`
    /// is `None`), as the changes before it leave the row, and returns the key
    /// of each change it wrote: a key once for each of its changes that landed
    /// ([`landed`]). The engine's statement carries that condition; the place
    /// decides nothing.
    ///
    /// # Errors
    /// When the place cannot be written; nothing is then written.
    fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, Error>;
}

/// Which of `changes` landed, given the keys `written` that [`Place::write`]
/// returned for them. Of several changes to one row, each builds on the one
/// before it, so when fewer landed than were given, the first ones did.
#[must_use]
pub fn landed(changes: &[Change], written: &[Key]) -> Vec<bool> {
    let mut left: HashMap<&Key, usize> = HashMap::new();
    for key in written {
        *left.entry(key).or_default() += 1;
    }
    changes
        .iter()
        .map(|change| match left.get_mut(&change.key) {
            Some(count) if *count > 0 => {
                *count -= 1;
                true
            }
            _ => false,
        })
        .collect()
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

/// A row [`Place::hashes_from`] read, its key first: its key, its hash and
/// its values in `columns`.
fn hashed_from(
    table: &Table,
    columns: &[String],
    mut key: Vec<String>,
) -> (Key, [u8; 16], Vec<String>) {
    let row = key.split_off(table.key.len().min(key.len()));
    let steering = columns
        .iter()
        .filter_map(|column| table.columns.iter().position(|c| c == column))
        .filter_map(|at| row.get(at).cloned())
        .collect();
    let row: Vec<&str> = row.iter().map(String::as_str).collect();
    (key, smugglr_core::row_hash::row_hash(&row), steering)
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
/// file, an `http://` or `https://` URL a service that speaks HTTP-SQL,
/// `d1://<database-name>` a Cloudflare D1 database, `libsql://<host>` a
/// libSQL one and `rqlite://<host>:<port>` an rqlite one, each the HTTP-SQL
/// place through its adapter.
///
/// # Errors
/// [`Error::OtherEngine`] for a database that is not SQLite,
/// [`Error::Unreachable`] for a kind of place smugglr cannot reach,
/// [`Error::Missing`] for a hosted database without its token or account id,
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
    } else if scheme.eq_ignore_ascii_case("libsql") {
        Libsql::open(address, libsql::AUTH_TOKEN)
    } else if scheme.eq_ignore_ascii_case("rqlite") {
        Rqlite::open(address, rqlite::AUTH)
    } else if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
        Ok(HttpSql::open(address))
    } else if OTHER_ENGINES.contains(&scheme.to_ascii_lowercase().as_str()) {
        Err(Error::OtherEngine)
    } else {
        Err(Error::Unreachable(scheme.to_owned()))
    }
}
