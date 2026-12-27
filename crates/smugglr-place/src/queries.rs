//! The SQL the places run. Names pass through [`ident`]; values are always
//! parameters.

use std::cmp::Ordering;

use smugglr_core::steering::{LAST_SECOND, further_on};

use crate::Table;

/// The name of the row-hash function registered on each connection.
pub(crate) const ROW_HASH: &str = "smugglr_row_hash";

/// Every table except SQLite's own.
pub(crate) const TABLES: &str = "SELECT name FROM sqlite_schema \
     WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name";

/// The tables a table's foreign keys reference, itself among them when it
/// references itself.
pub(crate) const PARENTS: &str =
    "SELECT DISTINCT \"table\" FROM pragma_foreign_key_list(?1) ORDER BY 1";

/// Each foreign key of a table, a row per column: its id, the table it
/// references, the column, and the referenced column, NULL for the primary
/// key.
pub(crate) const FOREIGN_KEYS: &str =
    "SELECT id, \"table\", \"from\", \"to\" FROM pragma_foreign_key_list(?1) ORDER BY id, seq";

/// The foreign keys in the rows [`FOREIGN_KEYS`] gives: id, table, column,
/// referenced column.
pub(crate) fn foreign_keys(
    rows: impl IntoIterator<Item = (i64, String, String, Option<String>)>,
) -> Vec<crate::ForeignKey> {
    let mut keys: Vec<(i64, crate::ForeignKey)> = Vec::new();
    for (id, parent, column, to) in rows {
        match keys.last_mut() {
            Some((last, key)) if *last == id => {
                key.columns.push(column);
                key.to.push(to);
            }
            _ => keys.push((
                id,
                crate::ForeignKey {
                    parent,
                    columns: vec![column],
                    to: vec![to],
                },
            )),
        }
    }
    keys.into_iter().map(|(_, key)| key).collect()
}

/// Whether the connection enforces foreign keys: 1 or 0.
pub(crate) const ENFORCED: &str = "SELECT foreign_keys FROM pragma_foreign_keys";

/// Foreign keys are checked when the transaction commits, not row by row, so
/// the order of rows that reference each other does not matter within one
/// transaction, the only one it lasts for.
pub(crate) const DEFER_FOREIGN_KEYS: &str = "PRAGMA defer_foreign_keys = ON";

/// A table's columns, where each sits in the primary key (0 when not), and
/// each one's declared type.
pub(crate) const COLUMNS: &str = "SELECT name, pk, type FROM pragma_table_info(?1) ORDER BY cid";

/// Whether a table's primary key has an index of its own: true for a
/// `WITHOUT ROWID` table and for any key that is not the rowid.
pub(crate) const KEY_INDEXED: &str =
    "SELECT EXISTS (SELECT 1 FROM pragma_index_list(?1) WHERE origin = 'pk')";

/// Whether the database hands out a table's keys, from [`COLUMNS`]' declared
/// type of each key column (in key order) and [`KEY_INDEXED`]: SQLite hands
/// out the key of a rowid table whose key is one column declared exactly
/// INTEGER, since that column is the rowid. `key_indexed` runs
/// [`KEY_INDEXED`], and only for such a key.
pub(crate) fn self_keyed<E>(
    declared: &[&str],
    key_indexed: impl FnOnce() -> Result<bool, E>,
) -> Result<bool, E> {
    match declared {
        [declared] if declared.eq_ignore_ascii_case("INTEGER") => Ok(!key_indexed()?),
        _ => Ok(false),
    }
}

/// A name as a quoted SQL identifier.
#[must_use]
pub fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn quoted(columns: &[String]) -> String {
    columns
        .iter()
        .map(|column| format!("quote({})", ident(column)))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `k1 IS ?1 AND k2 IS ?2 ...`, numbering from `first`.
fn by_key(key: &[String], first: usize) -> String {
    key.iter()
        .enumerate()
        .map(|(i, column)| format!("{} IS ?{}", ident(column), first + i))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// Each column's `quote()` text, the key's first, as [`unquotable`] text
/// for a value over `limit` bytes outside the key, which is never quoted.
///
/// [`unquotable`]: smugglr_core::weight::unquotable
fn quoted_within(table: &Table, limit: u64) -> String {
    table
        .columns
        .iter()
        .map(|column| {
            if table.key.contains(column) {
                format!("quote({})", ident(column))
            } else {
                // The value's own bytes, read without building its quote()
                // text, which a service that cannot build it fails on.
                format!(
                    "CASE WHEN length(CAST({0} AS BLOB)) > {limit} \
                     THEN '@over ' || length(CAST({0} AS BLOB)) ELSE quote({0}) END",
                    ident(column)
                )
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Each row's key columns' `quote()` text, then each column's, except that
/// a value of more than `streamed` bytes outside the key is NULL: read
/// alone, by [`value`], so a row's hash holds no more than one large value
/// in memory at once.
pub(crate) fn hashed(table: &Table, streamed: u64) -> String {
    let values: Vec<String> = table
        .columns
        .iter()
        .map(|column| {
            if table.key.contains(column) {
                format!("quote({})", ident(column))
            } else {
                format!(
                    "CASE WHEN octet_length({0}) > {streamed} THEN NULL ELSE quote({0}) END",
                    ident(column)
                )
            }
        })
        .collect();
    format!(
        "SELECT {}, {} FROM {}",
        quoted(&table.key),
        values.join(", "),
        ident(&table.name)
    )
}

/// The furthest of `columns` in a row, a NULL one passed over: SQLite's
/// `max(a, b)` is NULL when either is, so each place in it falls back to the
/// columns after it. A row marked in one column and not moved in another is
/// then as far on as its mark.
fn furthest_of(columns: &[String]) -> String {
    if let [one] = columns {
        return ident(one);
    }
    let turns: Vec<String> = (0..columns.len())
        .map(|i| {
            let turned: Vec<String> = columns[i..]
                .iter()
                .chain(&columns[..i])
                .map(|column| ident(column))
                .collect();
            format!("coalesce({})", turned.join(", "))
        })
        .collect();
    format!("max({})", turns.join(", "))
}

/// [`quoted_rows`], for only the rows whose furthest of `columns` is at or
/// past `from`, `quote()` text bound as `?1`, each followed by that furthest
/// value's `quote()` text. With them come the rows `from` says nothing of,
/// so they are never passed over unseen: those with no value in any of
/// `columns`, and those whose value is another form of timestamp than `from`
/// (text and numbers, seconds and milliseconds).
pub(crate) fn quoted_rows_from(
    table: &Table,
    limit: u64,
    columns: &[String],
    from: &str,
) -> String {
    let furthest = furthest_of(columns);
    // A number is before any text, and seconds are before any milliseconds.
    // A column of type TEXT compares a number as text, so with a number every
    // text value is asked for by name.
    let other = if from.starts_with('\'') {
        format!("{furthest} < ''")
    } else if further_on(from, &LAST_SECOND.to_string()) == Ordering::Greater {
        format!("{furthest} >= '' OR {furthest} <= {LAST_SECOND}")
    } else {
        format!("{furthest} >= ''")
    };
    format!(
        "SELECT {}, {}, quote({furthest}) FROM {} \
         WHERE {furthest} >= ?1 OR {furthest} IS NULL OR {other}",
        quoted(&table.key),
        quoted_within(table, limit),
        ident(&table.name)
    )
}

/// The `quote()` text of the furthest value `columns` hold in the table, and
/// 1 when a row has a value in none of them, else 0.
pub(crate) fn furthest(table: &Table, columns: &[String]) -> String {
    format!(
        "SELECT quote(max({furthest})), quote(count(*) > count({furthest})) FROM {}",
        ident(&table.name),
        furthest = furthest_of(columns)
    )
}

/// One column's `quote()` text, by key, as [`quoted_within`] gives it.
pub(crate) fn value(table: &Table, column: &str, limit: u64) -> String {
    let one = Table {
        columns: vec![column.to_owned()],
        key: Vec::new(),
        ..table.clone()
    };
    format!(
        "SELECT {} FROM {} WHERE {}",
        quoted_within(&one, limit),
        ident(&table.name),
        by_key(&table.key, 1)
    )
}

/// Each row's key columns' `quote()` text, then its row hash as hex, for an
/// HTTP-SQL place whose connection runs the row hash; a value over `limit`
/// bytes is hashed as [`quoted_within`] gives it, never quoted.
pub(crate) fn hex_hashes(table: &Table, limit: u64) -> String {
    format!(
        "SELECT {}, hex({ROW_HASH}({})) FROM {}",
        quoted(&table.key),
        quoted_within(table, limit),
        ident(&table.name)
    )
}

/// Each row's key columns' `quote()` text, then every column's as
/// [`quoted_within`] gives it, for a place that cannot run the row hash
/// where the rows live.
pub(crate) fn quoted_rows(table: &Table, limit: u64) -> String {
    format!(
        "SELECT {}, {} FROM {}",
        quoted(&table.key),
        quoted_within(table, limit),
        ident(&table.name)
    )
}

/// Each row's key columns' `quote()` text, then the bytes of all its
/// columns' `quote()` text, a value over `limit` bytes outside the key
/// weighed as its unquotable mark, never quoted: it is named when the row is
/// read to move.
pub(crate) fn weights(table: &Table, limit: u64) -> String {
    let one = |column: &String| Table {
        columns: vec![column.clone()],
        key: if table.key.contains(column) {
            vec![column.clone()]
        } else {
            Vec::new()
        },
        ..table.clone()
    };
    let bytes: Vec<String> = table
        .columns
        .iter()
        .map(|column| {
            format!(
                "length(CAST({} AS BLOB))",
                quoted_within(&one(column), limit)
            )
        })
        .collect();
    format!(
        "SELECT {}, {} FROM {}",
        quoted(&table.key),
        bytes.join(" + "),
        ident(&table.name)
    )
}

/// One row's columns' `quote()` text, by key, as [`quoted_within`] gives
/// it: a value over `limit` bytes is never quoted.
pub(crate) fn row_within(table: &Table, limit: u64) -> String {
    format!(
        "SELECT {} FROM {} WHERE {}",
        quoted_within(table, limit),
        ident(&table.name),
        by_key(&table.key, 1)
    )
}

/// Inserts one row only where its key holds none (a change whose `from` is
/// no row); every column a parameter in column order. Only a conflict on
/// the key is passed over; any other constraint fails the write.
pub(crate) fn insert(table: &Table) -> String {
    let columns: Vec<String> = table.columns.iter().map(|c| ident(c)).collect();
    let params: Vec<String> = (1..=columns.len()).map(|i| format!("?{i}")).collect();
    let key: Vec<String> = table.key.iter().map(|c| ident(c)).collect();
    format!(
        "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING",
        ident(&table.name),
        columns.join(", "),
        params.join(", "),
        key.join(", ")
    )
}

/// The row's hash is the change's `from`: parameter `?{n}`.
fn at_from(table: &Table, n: usize) -> String {
    format!("{ROW_HASH}({}) = ?{n}", quoted(&table.columns))
}

/// The row is still as it was read: each column's `quote()` text is
/// parameter `?{n}` onward, in column order.
fn at_quoted(table: &Table, n: usize) -> String {
    table
        .columns
        .iter()
        .enumerate()
        .map(|(i, column)| format!("quote({}) IS ?{}", ident(column), n + i))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// Updates one row only where it is still at the change's `from`: every
/// column a parameter in column order, then `from`.
pub(crate) fn update(table: &Table) -> String {
    update_where(table, at_from)
}

/// Updates one row only where it is still as it was read: every column a
/// parameter in column order, then each column's `quote()` text as read.
pub(crate) fn update_at_quoted(table: &Table) -> String {
    update_where(table, at_quoted)
}

fn update_where(table: &Table, at: fn(&Table, usize) -> String) -> String {
    let position =
        |column: &String| table.columns.iter().position(|c| c == column).unwrap_or(0) + 1;
    let mut set: Vec<String> = table
        .columns
        .iter()
        .filter(|column| !table.key.contains(column))
        .map(|column| format!("{} = ?{}", ident(column), position(column)))
        .collect();
    if set.is_empty() {
        // Every column is in the key; the row's values are its key.
        set = table
            .key
            .iter()
            .map(|c| format!("{0} = {0}", ident(c)))
            .collect();
    }
    let key: Vec<String> = table
        .key
        .iter()
        .map(|column| format!("{} IS ?{}", ident(column), position(column)))
        .collect();
    format!(
        "UPDATE {} SET {} WHERE {} AND {}",
        ident(&table.name),
        set.join(", "),
        key.join(" AND "),
        at(table, table.columns.len() + 1)
    )
}

/// Deletes one row only where it is still at the change's `from`: by key,
/// then `from`.
pub(crate) fn delete(table: &Table) -> String {
    delete_where(table, at_from)
}

/// Deletes one row only where it is still as it was read: by key, then each
/// column's `quote()` text as read.
pub(crate) fn delete_at_quoted(table: &Table) -> String {
    delete_where(table, at_quoted)
}

fn delete_where(table: &Table, at: fn(&Table, usize) -> String) -> String {
    format!(
        "DELETE FROM {} WHERE {} AND {}",
        ident(&table.name),
        by_key(&table.key, 1),
        at(table, table.key.len() + 1)
    )
}

/// What Cloudflare D1's adapter does to an HTTP-SQL statement before D1
/// runs it, as D1's quirks need (NFR-SMUGGLR-008).
pub(crate) mod d1 {
    /// The most parameters D1 binds to one statement.
    pub(crate) const MAX_PARAMS: usize = 100;

    /// What a parameter is, for D1, which binds every parameter as text:
    /// the kind the statement turns the text back into.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Kind {
        Null,
        Integer,
        Real,
        Text,
        Blob,
    }

    /// Parameter `?n` turned back from text into its kind.
    fn typed(kind: Kind, n: &str) -> String {
        match kind {
            // Always NULL, with the parameter still in the statement.
            Kind::Null => format!("NULLIF(?{n}, ?{n})"),
            Kind::Integer => format!("CAST(?{n} AS INTEGER)"),
            Kind::Real => format!("CAST(?{n} AS REAL)"),
            Kind::Text => format!("?{n}"),
            Kind::Blob => format!("unhex(?{n})"),
        }
    }

    /// `sql` with each numbered parameter `?n` turned back into its kind,
    /// `kinds[n - 1]`. Text inside a `'...'` string literal or a `"..."`
    /// identifier is left as it is, a doubled quote inside one included.
    /// Those are the only quoting the place's own SQL uses ([`super::ident`]);
    /// backtick and bracket identifiers and comments are not read as such.
    pub(crate) fn typed_params(sql: &str, kinds: &[Kind]) -> String {
        let mut out = String::with_capacity(sql.len());
        let mut chars = sql.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\'' | '"' => {
                    // A literal or identifier runs to its closing quote; a
                    // doubled quote inside it is one quote, read in turn.
                    out.push(c);
                    for inner in chars.by_ref() {
                        out.push(inner);
                        if inner == c {
                            break;
                        }
                    }
                }
                '?' => {
                    let mut n = String::new();
                    while let Some(&digit) = chars.peek().filter(|d| d.is_ascii_digit()) {
                        n.push(digit);
                        chars.next();
                    }
                    let kind = n
                        .parse::<usize>()
                        .ok()
                        .and_then(|i| kinds.get(i.checked_sub(1)?));
                    if let Some(&kind) = kind {
                        out.push_str(&typed(kind, &n));
                    } else {
                        out.push('?');
                        out.push_str(&n);
                    }
                }
                _ => out.push(c),
            }
        }
        out
    }

    /// Whether `sql` writes: D1 counts changes by connection, not by
    /// statement, so the adapter has a write return a row for each row it
    /// writes.
    pub(crate) fn writes(sql: &str) -> bool {
        let first = sql.split_whitespace().next().unwrap_or("");
        ["INSERT", "UPDATE", "DELETE", "REPLACE"]
            .iter()
            .any(|verb| first.eq_ignore_ascii_case(verb))
    }

    /// A write that returns a row for each row it writes.
    pub(crate) fn returning(sql: &str) -> String {
        format!("{} RETURNING 1", sql.trim_end().trim_end_matches(';'))
    }
}

#[cfg(test)]
mod tests {
    use super::{delete_at_quoted, ident, quoted_rows, update, update_at_quoted};
    use crate::Table;

    fn notes() -> Table {
        Table {
            name: "notes".to_owned(),
            columns: vec!["id".to_owned(), "body".to_owned()],
            types: vec!["TEXT".to_owned(), "TEXT".to_owned()],
            key: vec!["id".to_owned()],
            self_keyed: false,
        }
    }

    #[test]
    fn http_sql_statements_read_and_write_by_quote_text() {
        let table = notes();
        assert_eq!(
            quoted_rows(&table, 9),
            "SELECT quote(\"id\"), quote(\"id\"), CASE WHEN length(CAST(\"body\" AS BLOB)) > 9 \
             THEN '@over ' || length(CAST(\"body\" AS BLOB)) ELSE quote(\"body\") END \
             FROM \"notes\""
        );
        assert_eq!(
            update_at_quoted(&table),
            "UPDATE \"notes\" SET \"body\" = ?2 WHERE \"id\" IS ?1 \
             AND quote(\"id\") IS ?3 AND quote(\"body\") IS ?4"
        );
        assert_eq!(
            delete_at_quoted(&table),
            "DELETE FROM \"notes\" WHERE \"id\" IS ?1 \
             AND quote(\"id\") IS ?2 AND quote(\"body\") IS ?3"
        );
    }

    /// FR-SMUGGLR-087: a row is as far on as the furthest of its steering
    /// columns that is not NULL, whichever of them is the NULL one.
    #[cfg(feature = "native")]
    #[test]
    fn a_row_is_as_far_on_as_its_furthest_steering_column_that_is_not_null() -> rusqlite::Result<()>
    {
        use super::{furthest, quoted_rows_from};
        let table = Table {
            name: "notes".to_owned(),
            columns: ["id", "updated_at", "deleted_at"]
                .map(str::to_owned)
                .to_vec(),
            types: vec![
                "TEXT".to_owned(),
                "INTEGER".to_owned(),
                "INTEGER".to_owned(),
            ],
            key: vec!["id".to_owned()],
            self_keyed: false,
        };
        let columns = ["updated_at".to_owned(), "deleted_at".to_owned()];
        let connection = rusqlite::Connection::open_in_memory()?;
        connection.execute_batch(
            "CREATE TABLE notes (id TEXT PRIMARY KEY, updated_at INTEGER, deleted_at INTEGER);
                 INSERT INTO notes VALUES ('moved', 5, NULL), ('marked', 2, 9),
                     ('only marked', NULL, 7), ('neither', NULL, NULL), ('behind', 1, 3)",
        )?;
        // Each row at or past 5, with how far on it is, the last column, and
        // the row that is nowhere.
        let mut statement =
            connection.prepare(&quoted_rows_from(&table, 1 << 20, &columns, "5"))?;
        let last = statement.column_count() - 1;
        let mut found: Vec<(String, String)> = statement
            .query_map([5], |row| Ok((row.get(0)?, row.get(last)?)))?
            .collect::<rusqlite::Result<_>>()?;
        found.sort();
        let want = [
            ("'marked'", "9"),
            ("'moved'", "5"),
            ("'neither'", "NULL"),
            ("'only marked'", "7"),
        ]
        .map(|(key, at)| (key.to_owned(), at.to_owned()));
        assert_eq!(found, want);
        let ask = furthest(&table, &columns);
        let top = |connection: &rusqlite::Connection| -> rusqlite::Result<(String, String)> {
            connection.query_row(&ask, [], |row| Ok((row.get(0)?, row.get(1)?)))
        };
        assert_eq!(top(&connection)?, ("9".to_owned(), "1".to_owned()));
        connection.execute("DELETE FROM notes WHERE id = 'neither'", [])?;
        assert_eq!(top(&connection)?, ("9".to_owned(), "0".to_owned()));
        Ok(())
    }

    /// A cursor in another form than a row's value never hides the row,
    /// whatever the column's type (FR-SMUGGLR-087).
    #[cfg(feature = "native")]
    #[test]
    fn a_row_in_another_form_than_the_cursor_is_returned() -> rusqlite::Result<()> {
        use super::quoted_rows_from;
        let table = notes();
        for (declared, value, cursor) in [
            ("INTEGER", "1700000000", "'2026-01-01'"),
            ("INTEGER", "1700000000", "1600000000000"),
            ("TEXT", "'2026-01-01'", "3"),
            ("TEXT", "'2026-01-01'", "1600000000000"),
            ("", "'2026-01-01'", "3"),
        ] {
            let connection = rusqlite::Connection::open_in_memory()?;
            connection.execute_batch(&format!(
                "CREATE TABLE notes (id TEXT PRIMARY KEY, body {declared}); \
                 INSERT INTO notes VALUES ('n1', {value})"
            ))?;
            let sql = quoted_rows_from(&table, 1 << 20, &["body".to_owned()], cursor);
            let bound: rusqlite::types::Value =
                connection.query_row(&format!("SELECT {cursor}"), [], |row| row.get(0))?;
            let found = connection
                .prepare(&sql)?
                .query_map([bound], |_| Ok(()))?
                .count();
            assert_eq!(found, 1, "{declared} {value} from {cursor}");
        }
        Ok(())
    }

    #[test]
    fn d1_turns_each_text_parameter_back_into_its_kind() {
        use super::d1::{Kind, returning, typed_params, writes};
        let table = Table {
            name: "no?1tes".to_owned(),
            columns: vec!["id".to_owned(), "n".to_owned(), "data".to_owned()],
            types: vec![String::new(); 3],
            key: vec!["id".to_owned()],
            self_keyed: false,
        };
        let kinds = [
            Kind::Integer,
            Kind::Null,
            Kind::Blob,
            Kind::Text,
            Kind::Text,
            Kind::Text,
        ];
        let update = typed_params(&update_at_quoted(&table), &kinds);
        assert_eq!(
            update,
            "UPDATE \"no?1tes\" SET \"n\" = NULLIF(?2, ?2), \"data\" = unhex(?3) \
             WHERE \"id\" IS CAST(?1 AS INTEGER) \
             AND quote(\"id\") IS ?4 AND quote(\"n\") IS ?5 AND quote(\"data\") IS ?6"
        );
        assert!(writes(&update));
        assert_eq!(
            returning(&super::insert(&table)),
            "INSERT INTO \"no?1tes\" (\"id\", \"n\", \"data\") VALUES (?1, ?2, ?3) \
             ON CONFLICT (\"id\") DO NOTHING RETURNING 1"
        );
        assert_eq!(
            typed_params("SELECT '?1', ?1, ?12", &[Kind::Real]),
            "SELECT '?1', CAST(?1 AS REAL), ?12"
        );
        // A doubled quote stays inside its literal or identifier.
        assert_eq!(
            typed_params(
                "SELECT 'it''s ?1', \"a\"\"?2\" FROM \"t\" WHERE ?2 IS ?1",
                &[Kind::Blob, Kind::Integer]
            ),
            "SELECT 'it''s ?1', \"a\"\"?2\" FROM \"t\" WHERE CAST(?2 AS INTEGER) IS unhex(?1)"
        );
        // An identifier made by ident() from a name holding quotes and a
        // placeholder stays whole.
        assert_eq!(
            typed_params(
                &format!("SELECT {} = ?1", super::ident("x\"?1'")),
                &[Kind::Null]
            ),
            "SELECT \"x\"\"?1'\" = NULLIF(?1, ?1)"
        );
        assert!(!writes(super::TABLES));
    }

    #[test]
    fn a_name_with_a_quote_stays_one_identifier() {
        assert_eq!(ident("a\"b"), "\"a\"\"b\"");
    }

    #[test]
    fn update_sets_every_column_outside_the_key_only_at_from() {
        assert_eq!(
            update(&notes()),
            "UPDATE \"notes\" SET \"body\" = ?2 WHERE \"id\" IS ?1 \
             AND smugglr_row_hash(quote(\"id\"), quote(\"body\")) = ?3"
        );
    }
}
