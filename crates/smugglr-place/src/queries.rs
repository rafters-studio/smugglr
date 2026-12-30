//! The SQL the places run. Names pass through [`ident`]; values are always
//! parameters, and the only literals are ones smugglr writes itself: limits,
//! and the numbers and dates of a moment.

use smugglr_core::steering::{JULIAN_END, LAST_SECOND, Moment};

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

/// `sql` with each `quote()` of a column of `table` giving a REAL as the
/// number it is, and any other value as its text still.
pub(crate) fn typed_reals(table: &Table, sql: &str) -> String {
    table.columns.iter().fold(sql.to_owned(), |sql, column| {
        let column = ident(column);
        let quote = format!("quote({column})");
        let typed = format!("CASE typeof({column}) WHEN 'real' THEN {column} ELSE {quote} END");
        sql.replace(&quote, &typed)
    })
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

/// The columns each index of a table begins with, but for an index of only
/// some of its rows: those a range of values is found in without reading
/// every row.
pub(crate) const INDEXED: &str = "SELECT info.name FROM pragma_index_list(?1) AS list, \
     pragma_index_info(list.name) AS info \
     WHERE list.partial = 0 AND info.seqno = 0 AND info.name IS NOT NULL";

/// Text before this year is returned whatever it looks like, a date or not
/// (`0000-00-00`). With an index, each later year is asked about by itself.
const FIRST_YEAR: i32 = 2000;

/// The condition that finds a value of `column` at or past the moment `from`,
/// and with them every value whose place among the others does not say when
/// it is, for the one date reader to decide (RESEARCH
/// 01a2b8ff-d85b-77a0-9c31-1b4e3a1d4006, #727). Only text from
/// [`FIRST_YEAR`] on and before `from` that begins with four digits and a
/// hyphen is left out, and the two ways of asking find the same rows. When an index on the
/// column answers (`indexed`), it is asked as ranges of values; those cost
/// many times more than the plain question when every row is read for them,
/// so without one the text's own shape is asked for.
fn at_or_past(column: &str, declared: &str, from: Moment, indexed: bool) -> String {
    let c = ident(column);
    let day = from.day_before();
    // At or past the day before, as an ISO date sorts and as no zone writes a
    // later moment.
    let mut ranges = vec![format!("{c} >= '{day}'")];
    if indexed {
        // Between two years' dates: past `2025-` and anything after it, up to
        // the last character there is, and before `2026-`. Never a bare year,
        // which SQLite compares with a column of numbers as the number.
        let year = day
            .split_at_checked(4)
            .and_then(|(year, _)| year.parse().ok());
        ranges.push(format!("{c} >= '' AND {c} < '{FIRST_YEAR}-'"));
        for year in FIRST_YEAR + 1..=year.unwrap_or(FIRST_YEAR) {
            ranges.push(format!(
                "{c} > '{}-{}' AND {c} < '{year}-'",
                year - 1,
                char::MAX
            ));
        }
    } else {
        ranges.push(format!(
            "{c} >= '' AND ({c} < '{FIRST_YEAR}-' \
             OR {c} NOT GLOB '[0-9][0-9][0-9][0-9]-*')"
        ));
    }
    // Numbers: seconds, then milliseconds. A TEXT column holds none, and
    // SQLite would compare these with its text as text.
    if !holds_text_only(declared) {
        let seconds = from.seconds();
        let millis = from.millis().max(LAST_SECOND + 1);
        ranges.push(format!("{c} >= {seconds} AND {c} <= {LAST_SECOND}"));
        ranges.push(format!("{c} >= {millis} AND {c} < ''"));
        // A real too small to be this column's seconds, such as a Julian day.
        #[allow(clippy::cast_precision_loss)]
        if seconds as f64 >= JULIAN_END {
            ranges.push(format!(
                "{c} >= 0 AND {c} < {JULIAN_END} AND typeof({c}) = 'real'"
            ));
        }
    }
    // Told how few rows each range holds, SQLite uses the index; at its own
    // guess, this many ranges cost more than reading every row.
    ranges
        .iter()
        .map(|range| {
            if indexed {
                format!("likelihood({range}, 0.0001)")
            } else {
                format!("({range})")
            }
        })
        .collect::<Vec<_>>()
        .join(" OR ")
}

/// Whether a column declared `declared` has SQLite's TEXT affinity, which
/// keeps every number written into it as text.
fn holds_text_only(declared: &str) -> bool {
    let declared = declared.to_ascii_uppercase();
    !declared.contains("INT")
        && ["CHAR", "CLOB", "TEXT"]
            .iter()
            .any(|kind| declared.contains(kind))
}

/// The condition that finds the rows with a value in one of `columns` that
/// [`at_or_past`] finds, and those with a value in none of them, which no
/// moment says anything of. `indexed` when an index begins with each of
/// `columns`: one without has every row read, whatever the others have.
pub(crate) fn from(table: &Table, columns: &[String], from: Moment, indexed: bool) -> String {
    let past: Vec<String> = columns
        .iter()
        .map(|column| {
            let at = table.columns.iter().position(|c| c == column);
            let declared = at.and_then(|at| table.types.get(at));
            at_or_past(column, declared.map_or("", String::as_str), from, indexed)
        })
        .collect();
    let empty: Vec<String> = columns
        .iter()
        .map(|column| format!("{} IS NULL", ident(column)))
        .collect();
    format!("{} OR ({})", past.join(" OR "), empty.join(" AND "))
}

/// The `quote()` text of each of `columns`, for every row of the table.
pub(crate) fn values(table: &Table, columns: &[String]) -> String {
    format!("SELECT {} FROM {}", quoted(columns), ident(&table.name))
}

/// Each row's key columns' `quote()` text, then that of each of `columns`.
pub(crate) fn keyed(table: &Table, columns: &[String]) -> String {
    quoted(&[table.key.as_slice(), columns].concat())
}

/// The first `rows` rows in key order, only those `filter` finds and only
/// those past the key `after`, whose columns are parameters `?1` onward.
pub(crate) fn page(
    table: &Table,
    cells: &str,
    filter: Option<&str>,
    after: Option<&crate::Key>,
    rows: u64,
) -> String {
    let past = after.map(|after| past(&table.key, after));
    let conditions: Vec<String> = filter
        .map(str::to_owned)
        .into_iter()
        .chain(past)
        .map(|condition| format!("({condition})"))
        .collect();
    let conditions = if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    };
    format!(
        "SELECT {cells} FROM {}{conditions} ORDER BY {} LIMIT {rows}",
        ident(&table.name),
        in_order(&table.key).join(", ")
    )
}

/// What a key is sorted by: its columns, as an index on it has them, and then
/// each again byte by byte, since a key may tell apart two values its
/// columns' own collation does not (`id TEXT COLLATE NOCASE, PRIMARY KEY (id
/// COLLATE BINARY)`).
fn in_order(key: &[String]) -> Vec<String> {
    let columns = key.iter().map(|column| ident(column));
    let bytes = key
        .iter()
        .map(|column| format!("{} COLLATE BINARY", ident(column)));
    columns.chain(bytes).collect()
}

/// How many rows `table` has, or how many `filter` finds.
pub(crate) fn count(table: &Table, filter: Option<&str>) -> String {
    let filter = filter.map_or_else(String::new, |filter| format!(" WHERE {filter}"));
    format!("SELECT count(*) FROM {}{filter}", ident(&table.name))
}

/// The row's key is past `after`, as [`in_order`] sorts them: a comparison
/// of all its columns at once, which an index on the key answers. That
/// compares nothing with NULL, which SQLite allows in a key and sorts first,
/// so a key that holds one is compared column by column.
///
/// The `+` leaves a parameter without an affinity. D1's adapter sends each as
/// text in a `CAST`, whose affinity SQLite would give the column's own value
/// first: the text `'12'` in a column of no type would be compared as 12, and
/// be passed over.
fn past(key: &[String], after: &crate::Key) -> String {
    let columns = in_order(key);
    let params: Vec<String> = (0..columns.len())
        .map(|i| format!("+?{}", i % key.len() + 1))
        .collect();
    if !after.iter().any(|value| value == "NULL") {
        return format!("({}) > ({})", columns.join(", "), params.join(", "));
    }
    let further = |i: usize| {
        let word = if after[i % key.len()] == "NULL" {
            "IS NOT"
        } else {
            ">"
        };
        format!("{} {word} {}", columns[i], params[i])
    };
    let alike = |i: usize| format!("{} IS {}", columns[i], params[i]);
    (0..columns.len())
        .map(|i| {
            let each: Vec<String> = (0..i).map(alike).chain([further(i)]).collect();
            each.join(" AND ")
        })
        .collect::<Vec<_>>()
        .join(" OR ")
}

/// How a statement [`within`] makes begins.
pub(crate) const WITHIN: &str = "WITH _smugglr_rows(";

/// The rows of `sql`, `width` columns of `quote()` text, only when they take
/// at most `room` bytes of JSON together: each row's columns come after those
/// bytes, and one row of the bytes and NULLs says there are no rows or they
/// take more. So a service that would answer with any size never does.
pub(crate) fn within(sql: &str, width: usize, room: u64) -> String {
    // Named, so an answer that lists its columns does not repeat each one's
    // whole expression, and as no table is, since `sql` would read a table of
    // the same name as these rows.
    let names: Vec<String> = (0..width).map(|i| format!("_smugglr_{i}")).collect();
    let bytes: Vec<String> = names
        .iter()
        .map(|name| format!("length(CAST(json_quote({name}) AS BLOB)) + {CELL}"))
        .collect();
    format!(
        "{WITHIN}{}) AS NOT MATERIALIZED ({sql}) \
         SELECT _smugglr_size._smugglr_bytes, _smugglr_rows.* FROM \
         (SELECT coalesce(sum({ROW} + {}), 0) AS _smugglr_bytes FROM _smugglr_rows) \
         AS _smugglr_size LEFT JOIN _smugglr_rows ON _smugglr_size._smugglr_bytes <= {room}",
        names.join(", "),
        bytes.join(" + ")
    )
}

/// What an answer may carry around each value, such as libSQL's
/// `{"type":"text","value":},`, and around each row.
pub(crate) const CELL: u64 = 32;
pub(crate) const ROW: u64 = 32;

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
        "SELECT {} FROM {}",
        keyed_rows(table, limit),
        ident(&table.name)
    )
}

/// What [`quoted_rows`] selects.
pub(crate) fn keyed_rows(table: &Table, limit: u64) -> String {
    format!("{}, {}", quoted(&table.key), quoted_within(table, limit))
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

/// The columns' `quote()` text of the row each of `keys` names, as
/// [`row_within`] gives one's, the parameters being each key's columns in
/// turn, and by that statement for one key. Among several none may hold NULL,
/// which IN does not find, and IN may find a row that `IS` does not: it gives
/// the key its column's affinity first, so the largest integer, rounded, is
/// alike a REAL.
pub(crate) fn rows_within(table: &Table, limit: u64, keys: &[&crate::Key]) -> String {
    if keys.len() == 1 {
        return row_within(table, limit);
    }
    let width = table.key.len();
    let columns: Vec<String> = table.key.iter().map(|column| ident(column)).collect();
    let asked: Vec<String> = (0..keys.len())
        .map(|i| {
            let key: Vec<String> = (1..=width)
                .map(|n| format!("+?{}", i * width + n))
                .collect();
            if width == 1 {
                key.concat()
            } else {
                format!("({})", key.join(", "))
            }
        })
        .collect();
    let asked = asked.join(", ");
    let found = if width == 1 {
        format!("{} IN ({asked})", columns.concat())
    } else {
        format!("({}) IN (VALUES {asked})", columns.join(", "))
    };
    format!(
        "SELECT {} FROM {} WHERE {found}",
        quoted_within(table, limit),
        ident(&table.name)
    )
}

/// One row's columns' `quote()` text, by key, as [`quoted_within`] gives
/// it: a value over `limit` bytes is never quoted. The `+` leaves a parameter
/// without an affinity, as in [`past`].
pub(crate) fn row_within(table: &Table, limit: u64) -> String {
    let columns = table.key.iter().enumerate();
    let found: Vec<String> = columns
        .map(|(i, column)| format!("{} IS +?{}", ident(column), i + 1))
        .collect();
    format!(
        "SELECT {} FROM {} WHERE {}",
        quoted_within(table, limit),
        ident(&table.name),
        found.join(" AND ")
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
        /// Text given as its bytes, for rqlite.
        Utf8,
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
            Kind::Utf8 => format!("CAST(?{n} AS TEXT)"),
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
    #[cfg(feature = "native")]
    use smugglr_core::steering::Moment;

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

    /// The keys of the rows [`from`](super::from) finds past `cursor` in
    /// `rows` of a table `notes (id, <columns>)`, each column `indexed` or
    /// not, and how SQLite finds them.
    #[cfg(feature = "native")]
    fn found(
        columns: &[(&str, &str)],
        rows: &str,
        cursor: &str,
        indexed: bool,
    ) -> Result<(Vec<String>, Vec<String>), Box<dyn std::error::Error>> {
        let declared: Vec<String> = columns.iter().map(|(n, t)| format!("{n} {t}")).collect();
        let connection = rusqlite::Connection::open_in_memory()?;
        connection.execute_batch(&format!(
            "CREATE TABLE notes (id TEXT PRIMARY KEY, {}); INSERT INTO notes VALUES {rows};",
            declared.join(", ")
        ))?;
        for (name, _) in columns.iter().filter(|_| indexed) {
            connection.execute_batch(&format!("CREATE INDEX by_{name} ON notes ({name})"))?;
        }
        let every = |at: fn(&(&str, &str)) -> String| -> Vec<String> {
            [("id", "TEXT")].iter().chain(columns).map(at).collect()
        };
        let table = Table {
            name: "notes".to_owned(),
            columns: every(|(name, _)| (*name).to_owned()),
            types: every(|(_, declared)| (*declared).to_owned()),
            key: vec!["id".to_owned()],
            self_keyed: false,
        };
        let from = Moment::read(cursor, None).ok_or("the cursor is no date")?;
        let sql = format!(
            "{} WHERE {}",
            quoted_rows(&table, 1 << 20),
            super::from(&table, &table.columns[1..], from, indexed)
        );
        let text = |sql: &str, column: usize| -> rusqlite::Result<Vec<String>> {
            connection
                .prepare(sql)?
                .query_map([], |row| row.get(column))?
                .collect()
        };
        let mut keys = text(&sql, 0)?;
        keys.sort();
        Ok((keys, text(&format!("EXPLAIN QUERY PLAN {sql}"), 3)?))
    }

    /// FR-SMUGGLR-088: each of the 19 values of RESEARCH
    /// 01a2b8ff-d85b-77a0-9c31-1b4e3a1d4006 comes back, whatever the column's
    /// type, dates long past do not, and the index answers every part.
    #[cfg(feature = "native")]
    #[test]
    fn the_question_misses_no_style_and_searches_by_the_index()
    -> Result<(), Box<dyn std::error::Error>> {
        let styles = [
            "2026-12-26T15:00:00.000Z",
            "2026-12-26 15:00:00",
            "2026-12-26 15:00",
            "2026-12-26T07:00:00-08:00",
            "2026-12-25T20:05:00-12:00",
            "12/26/2026 3:00 PM",
            "26/12/2026 15:00",
            "20/01/2027",
            "26.12.2026 15:00",
            "2026/12/26 15:00",
            "Dec 26, 2026 3:00 PM",
            "Sat, 26 Dec 2026 15:00:00 GMT",
            "2 Jan 2027",
            "2026 Dec 26 15:00",
            "20261226T150000Z",
            "2026.12.26 15:00",
            "1798297200",
            "",
            "yesterday",
        ];
        for declared in ["TEXT", "", "INTEGER", "DATETIME"] {
            for style in styles {
                let rows = format!("('style', '{style}'), ('old', '2026-12-20T15:00:00.000Z')");
                for indexed in [true, false] {
                    let (keys, plan) = found(
                        &[("at", declared)],
                        &rows,
                        "'2026-12-26T08:00:00.000Z'",
                        indexed,
                    )?;
                    assert_eq!(keys, ["'style'"], "{style:?} in a column {declared:?}");
                    assert_eq!(searches(&plan), indexed, "{declared:?}: {plan:#?}");
                }
            }
        }
        Ok(())
    }

    /// Whether every step of `plan` is a search of an index.
    #[cfg(feature = "native")]
    fn searches(plan: &[String]) -> bool {
        plan.len() > 5
            && plan.iter().all(|step| {
                step == "MULTI-INDEX OR"
                    || step.starts_with("INDEX ")
                    || step.starts_with("SEARCH notes USING INDEX by_")
            })
    }

    /// Text as a column might hold it, `n` of them, the same every run: half
    /// beginning as a year does, and none a year of four digits and a hyphen.
    #[cfg(feature = "native")]
    fn odd_text(n: usize) -> Vec<String> {
        const CHARS: &[u8] = b"0123456789012345678901234567890 /.,:-+~_TZaDJ";
        let mut state = 0x2026_1226_u64;
        let mut next = |below: usize| {
            // Knuth's multiplier, and the bits that vary most.
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            usize::try_from(state >> 33).unwrap_or_default() % below
        };
        let mut made = Vec::new();
        while made.len() < n {
            let mut text = String::new();
            if next(2) == 0 {
                text.push_str(["19", "20", "199", "200", "201", "202", "2025", "2026"][next(8)]);
            }
            for _ in 0..next(14) {
                text.push(char::from(CHARS[next(CHARS.len())]));
            }
            let bytes = text.as_bytes();
            let dated =
                bytes.len() > 4 && bytes[4] == b'-' && bytes[..4].iter().all(u8::is_ascii_digit);
            if !dated {
                made.push(text);
            }
        }
        made
    }

    /// No text is left out for what it begins with, as `19122026` was, taken
    /// for a date of 1912 (#727): only four digits and a hyphen are, from 2000
    /// to the cursor. Both ways of asking find the same rows. A column of numbers keeps digits as the number they
    /// are, which is not text.
    #[cfg(feature = "native")]
    #[test]
    fn no_text_is_left_out_for_what_it_begins_with() -> Result<(), Box<dyn std::error::Error>> {
        let mut texts: Vec<String> = [
            "19122026",
            "20122026",
            "2025 Dec 30",
            "2025/12/30",
            "1950.12.19",
            "2000",
            "2025",
            "201/-",
            "2025~",
            "19",
        ]
        .map(str::to_owned)
        .to_vec();
        texts.extend(odd_text(4_000));
        // Written like a date, whether it is one or not: found before 2000
        // and from the day before the cursor on.
        let dated: Vec<String> = ["0000-00-00 00:00:00", "1999-13-45", "2000-00-00", "2025-~"]
            .map(str::to_owned)
            .into_iter()
            .chain(["2025-\u{e9}t\u{e9}", "2026-", "2026-02-30", "2026-12-17"].map(str::to_owned))
            .chain((0..4_000).map(|i| {
                let n = i * 7_919;
                let year = [n % 10_000, 1990 + n % 45][i % 2];
                format!("{year:04}-{:02}-{:02}", n / 7 % 20, n / 11 % 40)
            }))
            .collect();
        let mut rows: Vec<String> = texts
            .iter()
            .enumerate()
            .map(|(i, text)| format!("('t{i}', '{text}')"))
            .chain(
                dated
                    .iter()
                    .enumerate()
                    .map(|(i, text)| format!("('d{i}', '{text}')")),
            )
            .collect();
        for year in 2000..2027 {
            rows.push(format!("('old {year}', '{year}-12-16T08:00:00.000Z')"));
        }
        let rows = rows.join(", ");
        for declared in ["TEXT", "", "INTEGER", "DATETIME"] {
            let connection = rusqlite::Connection::open_in_memory()?;
            connection.execute_batch(&format!(
                "CREATE TABLE notes (id TEXT, at {declared}); INSERT INTO notes VALUES {rows}"
            ))?;
            let text: std::collections::BTreeSet<String> = connection
                .prepare("SELECT quote(id) FROM notes WHERE id LIKE 't%' AND typeof(at) = 'text'")?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert!(text.len() > 2_500, "{declared:?}: {}", text.len());
            let mut each_way = Vec::new();
            for indexed in [true, false] {
                let (keys, plan) = found(
                    &[("at", declared)],
                    &rows,
                    "'2026-12-18T08:00:00Z'",
                    indexed,
                )?;
                let missed: Vec<&String> = text.iter().filter(|key| !keys.contains(key)).collect();
                assert!(missed.is_empty(), "{declared:?}, {indexed}: {missed:?}");
                assert!(
                    keys.iter().all(|key| !key.starts_with("'old")),
                    "{declared:?}"
                );
                assert_eq!(searches(&plan), indexed, "{declared:?}: {plan:#?}");
                let want: std::collections::BTreeSet<String> = dated
                    .iter()
                    .enumerate()
                    .filter(|(_, text)| text.as_str() < "2000-" || text.as_str() >= "2026-12-17")
                    .map(|(i, _)| format!("'d{i}'"))
                    .collect();
                let got = keys.iter().filter(|key| key.starts_with("'d")).cloned();
                assert_eq!(got.collect::<std::collections::BTreeSet<_>>(), want);
                each_way.push(keys);
            }
            assert_eq!(each_way[0], each_way[1], "{declared:?}");
        }
        Ok(())
    }

    /// A column begins an index of its own or another's, never the second
    /// column of one, one of only some rows, or an expression.
    #[cfg(feature = "native")]
    #[test]
    fn a_column_is_indexed_when_an_index_of_every_row_begins_with_it() -> rusqlite::Result<()> {
        let connection = rusqlite::Connection::open_in_memory()?;
        connection.execute_batch(
            "CREATE TABLE \"it's\" (id TEXT PRIMARY KEY, a TEXT, b TEXT, c TEXT, d TEXT);
             CREATE INDEX ab ON \"it's\" (a, b);
             CREATE INDEX some ON \"it's\" (c) WHERE c > '2026';
             CREATE INDEX made ON \"it's\" (lower(d));",
        )?;
        let mut indexed: Vec<String> = connection
            .prepare(super::INDEXED)?
            .query_map(["it's"], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        indexed.sort();
        assert_eq!(indexed, ["a", "id"]);
        Ok(())
    }

    /// Numbers, a `UUIDv7` and a missing value come back beside text, and a
    /// column of numbers is as narrow as one of text.
    #[cfg(feature = "native")]
    #[test]
    fn the_question_finds_numbers_in_seconds_and_milliseconds_and_no_past_ones()
    -> Result<(), Box<dyn std::error::Error>> {
        let rows = "('past s', 1798271999), ('past ms', 1798271999999), \
             ('now s', 1798272000), ('now ms', 1798272000000), ('later', 1798297200.5), \
             ('none', NULL), ('julian', 2461401.125), ('small', 7), \
             ('uuid', '019b5d1c-2a40-7abc-9def-0123456789ab'), \
             ('blob', X'019B5D1C2A407ABC9DEF0123456789AB')";
        let cursor = "'2026-12-26T08:00:00.000Z'";
        for (declared, indexed) in [
            ("", true),
            ("INTEGER", true),
            ("", false),
            ("INTEGER", false),
        ] {
            let (keys, _) = found(&[("at", declared)], rows, cursor, indexed)?;
            let want = [
                "'blob'", "'julian'", "'later'", "'none'", "'now ms'", "'now s'", "'uuid'",
            ];
            assert_eq!(keys, want, "{declared:?}");
        }
        // From a version, those at or past it.
        let versions = "('v9', 9), ('v10', 10), ('v10.5', 10.5), ('v11', 11)";
        for indexed in [true, false] {
            let from = "'1970-01-01T00:00:10Z'";
            let (keys, _) = found(&[("at", "INTEGER")], versions, from, indexed)?;
            assert_eq!(keys, ["'v10'", "'v10.5'", "'v11'"]);
        }
        Ok(())
    }

    /// FR-SMUGGLR-087: with several steering columns a row is found by any of
    /// them, and one missing value beside another says nothing.
    #[cfg(feature = "native")]
    #[test]
    fn a_row_is_found_by_any_of_its_steering_columns() -> Result<(), Box<dyn std::error::Error>> {
        let rows = "('moved', 5, NULL), ('marked', 2, 9), ('only marked', NULL, 7), \
             ('neither', NULL, NULL), ('behind', 1, 3), ('unmarked', 4, NULL)";
        let columns = [("updated_at", "INTEGER"), ("deleted_at", "INTEGER")];
        for indexed in [true, false] {
            let (keys, plan) = found(&columns, rows, "5", indexed)?;
            assert_eq!(keys, ["'marked'", "'moved'", "'neither'", "'only marked'"]);
            assert_eq!(searches(&plan), indexed, "{plan:#?}");
        }
        // As many ranges as two columns of dates take.
        let dates = "('later', '2026-12-26 15:00:00', NULL), ('marked', '2026-01-01', '19122026'), \
             ('behind', '2026-01-01', '2026-01-02')";
        let columns = [("updated_at", "TEXT"), ("deleted_at", "TEXT")];
        for indexed in [true, false] {
            let (keys, plan) = found(&columns, dates, "'2026-12-26 08:00:00'", indexed)?;
            assert_eq!(keys, ["'later'", "'marked'"]);
            assert_eq!(searches(&plan), indexed, "{plan:#?}");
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
