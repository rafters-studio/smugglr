//! The steering column `--sync-mode last` reads (FR-SMUGGLR-068).
//!
//! A steering column is one the person already has, whose values move
//! forward on every change, named in the config once for all tables or per
//! table. smugglr never adds one or asks for one, and only `--sync-mode
//! last` reads it: of a row changed in both places it keeps the copy whose
//! steering value is further on, in SQLite's own order.

use std::cmp::Ordering;
use std::collections::BTreeMap;

/// The steering columns the config names.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Steering {
    /// The column for every table (`steering = "updated_at"`).
    pub all: Option<String>,
    /// The column for a table, by table name (`[tables.orders] steering =
    /// "modified"`); it takes the place of `all` for that table.
    pub tables: BTreeMap<String, String>,
}

impl Steering {
    /// The steering column the config names for `table`, if any.
    #[must_use]
    pub fn column(&self, table: &str) -> Option<&str> {
        self.tables
            .get(table)
            .or(self.all.as_ref())
            .map(String::as_str)
    }

    /// The names of `tables` (each a name and its columns) that have no
    /// steering column: none is named for it, or the one named is not one
    /// of its columns. In the order given.
    #[must_use]
    pub fn lacking<'a>(
        &self,
        tables: impl IntoIterator<Item = (&'a str, &'a [String])>,
    ) -> Vec<String> {
        tables
            .into_iter()
            .filter(|(name, columns)| {
                self.column(name)
                    .is_none_or(|column| !columns.iter().any(|c| c == column))
            })
            .map(|(name, _)| name.to_owned())
            .collect()
    }
}

/// The one error for `--sync-mode last` with tables that have no steering
/// column, naming every such table.
#[must_use]
pub fn needs_steering(tables: &[String]) -> String {
    format!(
        "--sync-mode last needs a steering column for: {}. Name one in config, or use \
         --sync-mode stop|source|target.",
        tables.join(", ")
    )
}

/// A value as SQLite's `quote()` text gives it, in SQLite's order of
/// storage classes: NULL, then numbers, then text, then blobs.
#[derive(Debug, PartialEq)]
enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    /// Upper-case hex of the bytes.
    Blob(String),
}

impl Value {
    fn parse(quoted: &str) -> Self {
        if quoted.eq_ignore_ascii_case("NULL") {
            return Self::Null;
        }
        if let Some(text) = quoted
            .strip_prefix('\'')
            .and_then(|text| text.strip_suffix('\''))
        {
            return Self::Text(text.replace("''", "'"));
        }
        if let Some(hex) = quoted
            .strip_prefix(['X', 'x'])
            .and_then(|hex| hex.strip_prefix('\''))
            .and_then(|hex| hex.strip_suffix('\''))
        {
            return Self::Blob(hex.to_ascii_uppercase());
        }
        if let Ok(integer) = quoted.parse::<i64>() {
            return Self::Integer(integer);
        }
        match quoted.parse::<f64>() {
            Ok(real) => Self::Real(real),
            // Not quote() text: compared as text, so it still orders.
            Err(_) => Self::Text(quoted.to_owned()),
        }
    }

    fn class(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Integer(_) | Self::Real(_) => 1,
            Self::Text(_) => 2,
            Self::Blob(_) => 3,
        }
    }
}

/// How the steering value `a` stands to `b`, both SQLite `quote()` text, in
/// SQLite's order: `Greater` when `a` is further on. Numbers compare by
/// value, text by its bytes (SQLite's BINARY collation), blobs by theirs.
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn further_on(a: &str, b: &str) -> Ordering {
    let (a, b) = (Value::parse(a), Value::parse(b));
    match (&a, &b) {
        (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
        (Value::Integer(x), Value::Real(y)) => (*x as f64).total_cmp(y),
        (Value::Real(x), Value::Integer(y)) => x.total_cmp(&(*y as f64)),
        (Value::Real(x), Value::Real(y)) => x.total_cmp(y),
        (Value::Text(x), Value::Text(y)) | (Value::Blob(x), Value::Blob(y)) => {
            x.as_bytes().cmp(y.as_bytes())
        }
        _ => a.class().cmp(&b.class()),
    }
}

/// The last second SQLite's date functions read, 9999-12-31 23:59:59. A
/// number up to it is seconds since 1970, and one past it milliseconds, so a
/// far-off date in seconds is never taken for a past one in milliseconds.
pub const LAST_SECOND: i64 = 253_402_300_799;

/// The milliseconds since 1970 the steering value `quoted`, SQLite `quote()`
/// text, stands for (FR-SMUGGLR-087): date and time text SQLite's date
/// functions read, or a number of seconds or milliseconds. `None` when it is
/// not a timestamp.
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn timestamp(quoted: &str) -> Option<f64> {
    let last = LAST_SECOND as f64;
    let number = match Value::parse(quoted) {
        Value::Text(text) => return date_and_time(&text),
        Value::Integer(n) => n as f64,
        // A real in the range SQLite reads as a Julian day is one, not
        // seconds in early 1970.
        Value::Real(n) if n.is_finite() && !(0.0..5_373_484.5).contains(&n) => n,
        Value::Real(_) | Value::Null | Value::Blob(_) => return None,
    };
    Some(if number <= last {
        number * 1000.0
    } else {
        number
    })
}

/// `YYYY-MM-DD`, then a time or none, as milliseconds since 1970. The time
/// is `HH:MM`, `HH:MM:SS` or `HH:MM:SS.SSS`, after a space or a `T`, and may
/// end in `Z` or an offset such as `+02:00`; UTC when it has none.
fn date_and_time(text: &str) -> Option<f64> {
    let (year, rest) = digits(text, 4, 0..=9999)?;
    let (month, rest) = digits(rest.strip_prefix('-')?, 2, 1..=12)?;
    let (day, rest) = digits(rest.strip_prefix('-')?, 2, 1..=31)?;
    // Days since 1970 in the Gregorian calendar, counting years from March.
    let (y, m) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let days =
        365 * y + y.div_euclid(4) - y.div_euclid(100) + y.div_euclid(400) + (153 * m + 2) / 5 + day
            - 719_469;
    let midnight = f64::from(days) * 86_400.0;
    if rest.is_empty() {
        return Some(midnight * 1000.0);
    }
    let rest = rest.strip_prefix([' ', 'T'])?;
    let (hours, rest) = digits(rest, 2, 0..=24)?;
    let (minutes, mut rest) = digits(rest.strip_prefix(':')?, 2, 0..=59)?;
    let mut seconds = 0.0;
    if let Some(after) = rest.strip_prefix(':') {
        digits(after, 2, 0..=59)?;
        let end = match after[2..].strip_prefix('.') {
            Some(part) => {
                let part = part.len() - part.trim_start_matches(|c: char| c.is_ascii_digit()).len();
                if part == 0 {
                    return None;
                }
                3 + part
            }
            None => 2,
        };
        seconds = after[..end].parse().ok()?;
        rest = &after[end..];
    }
    let rest = rest.trim_start_matches(' ');
    let offset = if rest.is_empty() || rest.eq_ignore_ascii_case("z") {
        0
    } else {
        let (sign, rest) = match rest.split_at_checked(1)? {
            ("+", rest) => (1, rest),
            ("-", rest) => (-1, rest),
            _ => return None,
        };
        let (hours, rest) = digits(rest, 2, 0..=14)?;
        let (minutes, rest) = digits(rest.strip_prefix(':')?, 2, 0..=59)?;
        if !rest.is_empty() {
            return None;
        }
        sign * (hours * 60 + minutes)
    };
    let minutes = hours * 60 + minutes - offset;
    Some((midnight + f64::from(minutes) * 60.0 + seconds) * 1000.0)
}

/// The number the first `n` characters of `text` are, all digits and in
/// `range`, and the text after them.
fn digits(text: &str, n: usize, range: std::ops::RangeInclusive<i32>) -> Option<(i32, &str)> {
    let (number, rest) = text.split_at_checked(n)?;
    let number = number
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| number.parse().ok())??;
    range.contains(&number).then_some((number, rest))
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{Steering, further_on, needs_steering, timestamp};

    #[test]
    fn a_timestamp_is_date_and_time_text_or_seconds_or_milliseconds() {
        // 2026-12-23T20:12:00Z.
        let at = 1_798_056_720_000.0;
        for quoted in [
            "'2026-12-23T20:12:00Z'",
            "'2026-12-23 20:12:00'",
            "'2026-12-23 20:12'",
            "'2026-12-23T20:12:00.000z'",
            "'2026-12-23T22:42:00+02:30'",
            "'2026-12-23 15:12:00 -05:00'",
            "1798056720",
            "1798056720000",
            "1798056720.0",
        ] {
            assert_eq!(timestamp(quoted), Some(at), "{quoted}");
        }
        assert_eq!(timestamp("'2026-12-23T20:12:00.250Z'"), Some(at + 250.0));
        assert_eq!(timestamp("'1970-01-01'"), Some(0.0));
        assert_eq!(timestamp("'2000-02-29'"), Some(951_782_400_000.0));
        // The last second SQLite reads is seconds, not a day in 1978.
        assert_eq!(timestamp("253402300799"), Some(253_402_300_799_000.0));
    }

    #[test]
    fn what_is_neither_is_not_a_timestamp() {
        for quoted in [
            "NULL",
            "X'00'",
            "''",
            "'now'",
            "'version 7'",
            "'1798056720'",
            "'20:12:00'",
            "'2026-13-01'",
            "'2026-12-23T'",
            "'2026-12-23T20'",
            "'2026-12-23T20:12:0'",
            "'2026-12-23T20:12:00.'",
            "'2026-12-23T20:12:00Zulu'",
            "'2026-12-23T20:12:00+0200'",
            "'2026-12-2\u{e9}'",
            // A Julian day.
            "2461398.34",
            "nan",
            "inf",
        ] {
            assert_eq!(timestamp(quoted), None, "{quoted}");
        }
    }

    #[test]
    fn numbers_compare_by_value_not_by_text() {
        assert_eq!(further_on("10", "9"), Ordering::Greater);
        assert_eq!(further_on("-3", "2"), Ordering::Less);
        assert_eq!(further_on("2.5", "2"), Ordering::Greater);
        assert_eq!(further_on("7", "7.0"), Ordering::Equal);
    }

    #[test]
    fn text_compares_by_its_bytes() {
        assert_eq!(
            further_on("'2026-10-01T11:00:00Z'", "'2026-10-01T10:00:00Z'"),
            Ordering::Greater
        );
        assert_eq!(further_on("'it''s'", "'it''s'"), Ordering::Equal);
    }

    #[test]
    fn storage_classes_order_as_sqlite_orders_them() {
        assert_eq!(further_on("NULL", "0"), Ordering::Less);
        assert_eq!(further_on("99", "'1'"), Ordering::Less);
        assert_eq!(further_on("X'00'", "'z'"), Ordering::Greater);
        assert_eq!(further_on("X'0A'", "X'0a'"), Ordering::Equal);
    }

    #[test]
    fn a_table_setting_takes_the_place_of_the_one_for_all() {
        let steering = Steering {
            all: Some("updated_at".to_owned()),
            tables: [("orders".to_owned(), "modified".to_owned())].into(),
        };
        assert_eq!(steering.column("orders"), Some("modified"));
        assert_eq!(steering.column("notes"), Some("updated_at"));
        assert_eq!(Steering::default().column("notes"), None);
    }

    #[test]
    fn a_table_lacks_one_when_none_is_named_or_the_named_column_is_not_its() {
        let steering = Steering {
            all: None,
            tables: [
                ("notes".to_owned(), "updated_at".to_owned()),
                ("tags".to_owned(), "updated_at".to_owned()),
            ]
            .into(),
        };
        let with = vec!["id".to_owned(), "updated_at".to_owned()];
        let without = vec!["id".to_owned()];
        let lacking = steering.lacking([
            ("orders", without.as_slice()),
            ("notes", with.as_slice()),
            ("tags", without.as_slice()),
        ]);
        assert_eq!(lacking, ["orders", "tags"]);
        assert_eq!(
            needs_steering(&["orders".to_owned(), "line_items".to_owned()]),
            "--sync-mode last needs a steering column for: orders, line_items. Name one in \
             config, or use --sync-mode stop|source|target."
        );
    }
}
