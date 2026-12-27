//! `last_sync`: the 2jz-gte engine's cursors, in the person's config file
//! (FR-SMUGGLR-087). One heading for the pair of places, the same whichever
//! is named first, and one line for each table:
//!
//! ```toml
//! [last_sync."./app.db <> d1://app"]
//! orders = "2026-12-23T20:12:00Z"
//! ```
//!
//! The file is the person's. It is edited in place, by where the parser says
//! each value is, and every byte that is not a `last_sync` stays as it was.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::ops::Range;
use std::time::{SystemTime, UNIX_EPOCH};

use smugglr_core::steering::{further_on, timestamp};
use smugglr_memory::Store;
use toml::Value;
use toml::de::{DeTable, DeValue};

use super::Error;

/// The config file, in the store memory is kept in.
const CONFIG: &str = "config.toml";

/// The heading every pair's is under.
const LAST_SYNC: &str = "last_sync";

/// Each table's cursor, as `quote()` text; `None` where the config is to
/// hold none.
pub(crate) type Cursors = BTreeMap<String, Option<String>>;

/// The name of the pair of places at addresses `a` and `b`.
pub(crate) fn pair(a: &str, b: &str) -> String {
    let (first, second) = if a <= b { (a, b) } else { (b, a) };
    format!("{first} <> {second}")
}

/// Whether `cursor` is a timestamp not later than now.
pub(crate) fn trusted(cursor: &str) -> bool {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |since| since.as_secs_f64() * 1000.0);
    timestamp(cursor).is_some_and(|at| at <= now)
}

/// What the config holds under `pair`, table by table: `None` for a value
/// that is neither text nor a number. No heading, or no config, is
/// none held.
///
/// # Errors
/// When the config cannot be read, is not TOML, or holds something other
/// than headings where the pair's belongs.
pub(crate) fn read(store: &dyn Store, pair: &str) -> Result<Cursors, Error> {
    let text = store.read(CONFIG)?.unwrap_or_default();
    held(&text, pair).map_err(|reason| unusable(store, &reason))
}

/// Makes the config hold `cursors` under `pair`, and changes nothing else in
/// it. The file is read again here, so what the person wrote during the run
/// stays, and is not written when it holds them already.
///
/// # Errors
/// As [`read`], and when the config cannot be written.
pub(crate) fn keep(store: &dyn Store, pair: &str, cursors: &Cursors) -> Result<(), Error> {
    let old = store.read(CONFIG)?.unwrap_or_default();
    let new = edited(&old, pair, cursors).map_err(|reason| unusable(store, &reason))?;
    if new != old {
        store.replace(CONFIG, &new)?;
    }
    Ok(())
}

fn unusable(store: &dyn Store, reason: &str) -> Error {
    let path = store.locate(CONFIG);
    smugglr_memory::Error::Store(format!("{}: {reason}", path.display())).into()
}

/// What is wrong with a config that holds `last_sync` in another shape.
fn misplaced(pair: &str) -> String {
    format!(
        "smugglr keeps each table's last_sync on a line of its own under [{}]; what is there \
         is something else. Remove it",
        heading(pair)
    )
}

fn heading(pair: &str) -> String {
    format!("{LAST_SYNC}.{}", quoted(pair))
}

fn held(text: &str, pair: &str) -> Result<Cursors, String> {
    let config: toml::Table = toml::from_str(text).map_err(|err| err.to_string())?;
    let Some(pairs) = config.get(LAST_SYNC) else {
        return Ok(Cursors::new());
    };
    let pairs = pairs.as_table().ok_or_else(|| misplaced(pair))?;
    let Some(tables) = pairs.get(pair) else {
        return Ok(Cursors::new());
    };
    let tables = tables.as_table().ok_or_else(|| misplaced(pair))?;
    Ok(tables
        .iter()
        .map(|(table, value)| (table.clone(), quote(value)))
        .collect())
}

/// A TOML value as SQLite's `quote()` text; `None` when it is neither text
/// nor a number.
fn quote(value: &Value) -> Option<String> {
    let text = |text: &str| format!("'{}'", text.replace('\'', "''"));
    match value {
        Value::String(value) => Some(text(value)),
        Value::Integer(value) => Some(value.to_string()),
        Value::Float(value) => Some(format!("{value:?}")),
        // TOML's own date is one a column may write in several ways, so it
        // does not say which rows are past it.
        Value::Datetime(_) | Value::Boolean(_) | Value::Array(_) | Value::Table(_) => None,
    }
}

/// A cursor's `quote()` text as a TOML value: text as text, a number as it
/// is.
fn value(cursor: &str) -> String {
    cursor
        .strip_prefix('\'')
        .and_then(|text| text.strip_suffix('\''))
        .map_or_else(
            || cursor.to_owned(),
            |text| quoted(&text.replace("''", "'")),
        )
}

/// `text` as a TOML string on one line.
fn quoted(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04X}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// A table's name as a TOML key.
fn key(name: &str) -> String {
    let bare = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    if !name.is_empty() && name.chars().all(bare) {
        name.to_owned()
    } else {
        quoted(name)
    }
}

/// `text` holding `cursors` under `pair`, all else as it was.
fn edited(text: &str, pair: &str, cursors: &Cursors) -> Result<String, String> {
    let mut want = held(text, pair)?;
    let mut out = text.to_owned();
    // Last first: each new line goes right under the heading, so they end up
    // in order.
    for (table, cursor) in cursors.iter().rev() {
        if cursor.is_some()
            && want
                .get(table)
                .is_some_and(|held| same(held.as_ref(), cursor.as_ref()))
        {
            continue;
        }
        if let Some(cursor) = cursor {
            set(&mut out, pair, table, &value(cursor))?;
            want.insert(table.clone(), Some(cursor.clone()));
        } else {
            remove(&mut out, pair, table)?;
            want.remove(table);
        }
    }
    // A shape this cannot edit, such as an inline table, is never written
    // half changed.
    let now = held(&out, pair)?;
    if now.len() == want.len()
        && now
            .iter()
            .zip(&want)
            .all(|((a, held), (b, wanted))| a == b && same(held.as_ref(), wanted.as_ref()))
    {
        Ok(out)
    } else {
        Err(misplaced(pair))
    }
}

/// Whether two cursors are the same value. Their text may differ: SQLite and
/// TOML's reader write some fractions with different last digits.
fn same(a: Option<&String>, b: Option<&String>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => further_on(a, b) == Ordering::Equal,
        (a, b) => a == b,
    }
}

/// Where in the config a pair's heading is, and one table's line in it.
struct Found {
    heading: Range<usize>,
    /// The key and the value.
    line: Option<(Range<usize>, Range<usize>)>,
}

fn find(text: &str, pair: &str, table: &str) -> Result<Option<Found>, String> {
    fn under<'a, 'i>(
        table: &'a DeTable<'i>,
        name: &str,
    ) -> Option<(Range<usize>, Range<usize>, &'a DeValue<'i>)> {
        table
            .iter()
            .find(|(key, _)| key.get_ref() == name)
            .map(|(key, value)| (key.span(), value.span(), value.get_ref()))
    }
    let config = DeTable::parse(text).map_err(|err| err.to_string())?;
    let pairs = under(config.get_ref(), LAST_SYNC).and_then(|(_, _, value)| value.as_table());
    Ok(pairs
        .and_then(|pairs| under(pairs, pair))
        .map(|(_, heading, tables)| Found {
            heading,
            line: tables
                .as_table()
                .and_then(|tables| under(tables, table))
                .map(|(key, value, _)| (key, value)),
        }))
}

/// Sets `table`'s line under `pair` to `value`: in place when it has one,
/// else on a new line under the heading, itself made at the end of the file
/// when there is none.
fn set(text: &mut String, pair: &str, table: &str, value: &str) -> Result<(), String> {
    let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let line = format!("{} = {value}{newline}", key(table));
    match find(text, pair, table)? {
        Some(Found {
            line: Some((_, old)),
            ..
        }) => text.replace_range(old, value),
        Some(Found { heading, .. }) => {
            if let Some(end) = text[heading.end..].find('\n') {
                text.insert_str(heading.end + end + 1, &line);
            } else {
                text.push_str(newline);
                text.push_str(&line);
            }
        }
        None => {
            if !text.is_empty() && !text.ends_with('\n') {
                text.push_str(newline);
            }
            if !text.is_empty() {
                text.push_str(newline);
            }
            let _ = write!(text, "[{}]{newline}{line}", heading(pair));
        }
    }
    Ok(())
}

/// Removes `table`'s `last_sync` under `pair`, and its line, unless the
/// person wrote a comment on it.
fn remove(text: &mut String, pair: &str, table: &str) -> Result<(), String> {
    if let Some(Found {
        line: Some((key, value)),
        ..
    }) = find(text, pair, table)?
    {
        let end = text[value.end..]
            .find('\n')
            .map_or(text.len(), |end| value.end + end + 1);
        if text[value.end..end].trim().is_empty() {
            let start = text[..key.start].rfind('\n').map_or(0, |start| start + 1);
            text.replace_range(start..end, "");
        } else {
            text.replace_range(key.start..value.end, "");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Cursors, edited, held, pair, trusted};

    fn cursors(of: &[(&str, Option<&str>)]) -> Cursors {
        of.iter()
            .map(|(table, cursor)| ((*table).to_owned(), cursor.map(str::to_owned)))
            .collect()
    }

    const PAIR: &str = "./app.db <> d1://app";

    /// The shape agreed on #724.
    #[test]
    fn a_new_pair_goes_under_its_own_heading_after_what_the_person_wrote() {
        let new = cursors(&[
            ("orders", Some("'2026-12-23T20:12:00Z'")),
            ("notes", Some("3")),
        ]);
        let end =
            "[last_sync.\"./app.db <> d1://app\"]\nnotes = 3\norders = \"2026-12-23T20:12:00Z\"\n";
        for (text, before) in [
            ("", ""),
            (
                "steering = \"updated_at\"\n",
                "steering = \"updated_at\"\n\n",
            ),
            // No newline at the end, in a section of the person's.
            (
                "[tables.a]\nsteering = \"b\"",
                "[tables.a]\nsteering = \"b\"\n\n",
            ),
        ] {
            assert_eq!(edited(text, PAIR, &new), Ok(format!("{before}{end}")));
        }
    }

    #[test]
    fn only_the_tables_given_change_and_every_other_byte_stays() {
        let text = "# mine\r\nsteering = 'at' # why\r\n\r\n\
             [last_sync.\"./app.db <> d1://app\"] # smugglr's\r\n\
             notes = 3 # set back\r\norders = 3\r\n  gone = 1\r\nnoted = 2 # kept\r\n\r\n\
             [last_sync.\"x <> y\"]\r\nnotes = 9\r\n\r\n[tables.'odd name']\r\nsteering = \"n\"";
        let change = cursors(&[
            ("notes", Some("12")),
            ("gone", None),
            ("noted", None),
            ("never held", None),
            ("odd name", Some("4.5")),
        ]);
        let want = "# mine\r\nsteering = 'at' # why\r\n\r\n\
             [last_sync.\"./app.db <> d1://app\"] # smugglr's\r\n\"odd name\" = 4.5\r\n\
             notes = 12 # set back\r\norders = 3\r\n # kept\r\n\r\n\
             [last_sync.\"x <> y\"]\r\nnotes = 9\r\n\r\n[tables.'odd name']\r\nsteering = \"n\"";
        assert_eq!(edited(text, PAIR, &change), Ok(want.to_owned()));
        assert_eq!(edited(want, PAIR, &change), Ok(want.to_owned()));
    }

    #[test]
    fn an_address_or_a_name_with_quotes_reads_back() {
        let pair = pair("C:\\data\\\"a\".db", "b\n.db");
        let new = cursors(&[("it's \"odd\"", Some("'2026-12-23'"))]);
        let text = edited("", &pair, &new);
        assert_eq!(text.and_then(|text| held(&text, &pair)), Ok(new));
    }

    #[test]
    fn a_value_is_read_as_the_column_would_hold_it() {
        let text = "[last_sync.\"./app.db <> d1://app\"]\na = 2026-12-23T20:12:00Z\n\
             b = \"it's\"\nc = 1.5\nd = true\n";
        assert_eq!(
            held(text, PAIR),
            Ok(cursors(&[
                ("a", None),
                ("b", Some("'it''s'")),
                ("c", Some("1.5")),
                ("d", None),
            ]))
        );
    }

    #[test]
    fn last_sync_in_another_shape_is_an_error_and_never_half_changed() {
        assert!(held("last_sync = \"2026-12-23\"", PAIR).is_err());
        let inline = "last_sync = { \"./app.db <> d1://app\" = { notes = 3, orders = 3 } }";
        assert!(edited(inline, PAIR, &cursors(&[("tags", Some("3"))])).is_err());
        assert!(edited(inline, PAIR, &cursors(&[("notes", Some("4"))])).is_ok());
    }

    #[test]
    fn the_pair_is_the_same_whichever_place_is_named_first() {
        assert_eq!(pair("./app.db", "d1://app"), PAIR);
        assert_eq!(pair("d1://app", "./app.db"), PAIR);
    }

    #[test]
    fn a_cursor_later_than_now_or_no_timestamp_is_not_trusted() {
        assert!(trusted("3"));
        assert!(trusted("'2026-12-23'"));
        assert!(!trusted("'9999-12-31'"));
        assert!(!trusted("253402300799"));
        assert!(!trusted("'version 7'"));
    }
}
