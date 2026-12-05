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
mod keyless;
#[cfg(feature = "native")]
pub mod local_file;
#[cfg_attr(not(feature = "native"), allow(dead_code))]
mod queries;
mod value;

use smugglr_core::change::Change;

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
/// order. A row of a table without a primary key is keyed by the SHA-256 of
/// all its values, as quoted hex text, and which copy of those values it is,
/// from 1 (FR-SMUGGLR-086).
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
    /// The table uses AUTOINCREMENT, which smugglr never syncs
    /// (FR-SMUGGLR-086).
    pub autoincrement: bool,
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

    /// Each of `rows`, rows of this table in column order, with its key. A
    /// row of a table without a primary key is keyed by its values and its
    /// copy among the identical rows of `rows`, in order, so `rows` holds
    /// every copy of the values it holds, as [`Place::rows`] returns them.
    #[must_use]
    pub fn keyed(&self, rows: Vec<Vec<String>>) -> Vec<(Key, Vec<String>)> {
        if self.key.is_empty() {
            keyless::keyed(rows)
        } else {
            rows.into_iter()
                .map(|row| (self.key_of(&row), row))
                .collect()
        }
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

    /// The tables `table`'s foreign keys reference, itself left out: a write
    /// into a place that enforces foreign keys puts these tables' rows first
    /// (#652). None by default.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn parents(&mut self, table: &str) -> Result<Vec<String>, Error> {
        let _ = table;
        Ok(Vec::new())
    }

    /// The place's value limit: the largest value, in bytes, whose
    /// `quote()` text it can build (FR-SMUGGLR-071 rev 11). A local file's,
    /// [`LOCAL_LIMIT`], by default.
    fn value_limit(&self) -> u64 {
        LOCAL_LIMIT
    }

    /// The most bytes of a table's rows one result can carry from the
    /// place: a table over it cannot be read whole (FR-SMUGGLR-085). None,
    /// no limit, by default, as for a local file.
    fn table_limit(&self) -> Option<u64> {
        None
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

    /// [`Place::hashes`] for only the rows whose furthest of `columns` is at
    /// or past `from`, a value's `quote()` text, each with that furthest
    /// value.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn hashes_from(
        &mut self,
        table: &Table,
        columns: &[String],
        from: &str,
    ) -> Result<Vec<(Key, [u8; 16], String)>, Error> {
        let width = table.key.len();
        let sql = queries::quoted_rows_from(table, self.value_limit(), columns);
        Ok(self
            .select(&sql, &[from.to_owned()])?
            .into_iter()
            .map(|mut key| {
                let furthest = key.pop().unwrap_or_default();
                let columns = key.split_off(width.min(key.len()));
                let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
                (key, smugglr_core::row_hash::row_hash(&columns), furthest)
            })
            .collect())
    }

    /// The `quote()` text of the furthest value `columns` hold in the table;
    /// `None` when the table is empty.
    ///
    /// # Errors
    /// When the place cannot be read.
    fn furthest(&mut self, table: &Table, columns: &[String]) -> Result<Option<String>, Error> {
        let rows = self.select(&queries::furthest(table, columns), &[])?;
        Ok(rows
            .into_iter()
            .next()
            .and_then(|mut row| row.pop())
            .filter(|text| text != "NULL"))
    }

    /// The columns of each row whose key is asked for, in column order; a key
    /// with no row is left out. For a table without a primary key, every
    /// copy of the values each key names, so [`Table::keyed`] keys them.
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
        Ok(table
            .keyed(self.rows(table, &keys)?)
            .into_iter()
            .map(|(key, row)| (key, row.iter().map(|column| column.len() as u64).sum()))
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
