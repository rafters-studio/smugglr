//! The steering column `--sync-mode last` reads (FR-SMUGGLR-068), and the one
//! reader of the dates in it (FR-SMUGGLR-088).
//!
//! A steering column is one the person already has, whose values move
//! forward on every change, named in the config once for all tables or per
//! table. smugglr never adds one or asks for one, and only `--sync-mode
//! last` and the 2jz-gte engine read it: of a row changed in both places they
//! keep the copy whose steering value is further on. Two dates compare as
//! moments in time, however each is written, and two numbers as numbers; a
//! value that cannot be read has no order against any other.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::time::Duration;

use jiff::SignedDuration;
use jiff::civil::{Date, DateTime, Time, date};
use jiff::fmt::strtime::BrokenDownTime;
use jiff::tz::Offset;

use crate::record::{NO_STEERING_VALUE, unread};

/// The steering columns the config names.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Steering {
    /// The column for every table (`steering = "updated_at"`).
    pub all: Option<String>,
    /// The column for a table, by table name (`[tables.orders] steering =
    /// "modified"`); it takes the place of `all` for that table.
    pub tables: BTreeMap<String, String>,
    /// How the text of the column for every table writes a date (`format =
    /// "%d/%m/%Y"`).
    pub format: Option<Format>,
    /// The same for a table, by table name, beside its own column or, when it
    /// names none, for the column of every table.
    pub formats: BTreeMap<String, Format>,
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

    /// The steering columns the config names for `table`, comma separated,
    /// that are among its columns `of`: what the 2jz-gte engine reads.
    #[must_use]
    pub fn columns(&self, table: &str, of: &[String]) -> Vec<String> {
        self.column(table)
            .into_iter()
            .flat_map(|named| named.split(','))
            .map(str::trim)
            .filter(|column| of.iter().any(|c| c == column))
            .map(str::to_owned)
            .collect()
    }

    /// How the text of `table`'s steering column writes a date, if the config
    /// says. A format belongs to the column named beside it: a table with a
    /// column of its own and no format has none.
    #[must_use]
    pub fn format(&self, table: &str) -> Option<&Format> {
        self.formats.get(table).or_else(|| {
            self.format
                .as_ref()
                .filter(|_| !self.tables.contains_key(table))
        })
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

/// A value as SQLite's `quote()` text gives it.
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
            // Not quote() text: text, which no date reads as.
            Err(_) => Self::Text(quoted.to_owned()),
        }
    }
}

/// The moment every other is counted from, in UTC.
const EPOCH: DateTime = date(1970, 1, 1).at(0, 0, 0, 0);

/// How the text of a steering column writes a date, in strftime notation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Format(String);

impl Format {
    /// The format `text` gives.
    ///
    /// # Errors
    /// Why it cannot be used: it is not strftime notation, it cannot give a
    /// whole date, or it names a zone (`%Z`), which does not say its offset.
    pub fn new(text: &str) -> Result<Self, String> {
        let format = Self(text.to_owned());
        // It reads back what it writes, to the hour when it writes one, or
        // some text it fits is another date than it reads.
        let sample = date(2026, 12, 31).at(13, 0, 0, 0);
        let mut parts = BrokenDownTime::from(sample);
        parts.set_offset(Some(Offset::UTC));
        parts.set_timestamp(Offset::UTC.to_timestamp(sample).ok());
        let read = parts
            .to_string(text)
            .ok()
            .and_then(|written| format.read(&written));
        if read.is_some_and(|read| read == sample || read == sample.start_of_day()) {
            Ok(format)
        } else if text.contains("%Z") {
            Err(format!(
                "format is {text:?}; a zone's name (%Z) does not say its offset, %z does"
            ))
        } else {
            Err(format!(
                "format is {text:?}, which cannot give a whole date; one that can is \
                 \"%d/%m/%Y %H:%M\""
            ))
        }
    }

    /// The format as the config gives it.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.0
    }

    /// The moment `text` stands for, in UTC: as it is written when it has no
    /// offset, midnight when it has no time.
    fn read(&self, text: &str) -> Option<DateTime> {
        let parts = BrokenDownTime::parse(&self.0, text).ok()?;
        if let Some(at) = parts.timestamp() {
            // jiff leaves a fraction after `%s` beside it.
            let part = SignedDuration::from_nanos(parts.subsec_nanosecond().unwrap_or(0).into());
            return Offset::UTC.to_datetime(at).checked_add(part).ok();
        }
        // A zone's name (`%Q`), and no zones here to look its offset up in.
        if parts.iana_time_zone().is_some() {
            return None;
        }
        // jiff takes the two digits of `26` for `%Y`, the year 26.
        let at = parts.to_datetime().ok().filter(|at| at.year() >= 100)?;
        to_utc(at, parts.offset().unwrap_or(Offset::UTC))
    }
}

/// `at`, written `offset` from UTC, in UTC.
fn to_utc(at: DateTime, offset: Offset) -> Option<DateTime> {
    let offset = SignedDuration::from_secs(offset.seconds().into());
    at.checked_sub(offset).ok()
}

/// The last second SQLite's date functions read, 9999-12-31 23:59:59. A
/// number up to it is seconds since 1970, and one past it milliseconds, so a
/// far-off date in seconds is never taken for a past one in milliseconds.
pub const LAST_SECOND: i64 = 253_402_300_799;

/// The first real number too large to be a Julian day SQLite reads. A real
/// from 0 up to it is one, or a version, not seconds in early 1970.
pub const JULIAN_END: f64 = 5_373_484.5;

/// A date in a steering column, as the moment in time it stands for, in UTC.
/// A civil time and not jiff's `Timestamp`, which ends a day before SQLite's
/// dates do: `9999-12-31` is one a column may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Moment(DateTime);

impl Moment {
    /// The moment the steering value `quoted`, SQLite `quote()` text, stands
    /// for; `None` when it is not a date this can read. A number is seconds or
    /// milliseconds since 1970, and a `UUIDv7`, as text or a blob, is the time
    /// in it. Text is read as `format` says and no other way; with none it is
    /// `YYYY-MM-DD`, alone or with a time as SQLite and JavaScript's
    /// `toISOString()` write one, UTC when it has no zone.
    #[must_use]
    pub fn read(quoted: &str, format: Option<&Format>) -> Option<Self> {
        Self::of(&Value::parse(quoted), format)
    }

    fn of(value: &Value, format: Option<&Format>) -> Option<Self> {
        match (value, format) {
            (Value::Null, _) => None,
            (Value::Integer(n), _) => since_1970(if *n <= LAST_SECOND {
                SignedDuration::from_secs(*n)
            } else {
                SignedDuration::from_millis(*n)
            }),
            (Value::Real(n), _) => real(*n),
            (Value::Text(text), Some(format)) => format.read(text),
            (Value::Text(text), None) => date_and_time(text).or_else(|| uuid_time(value)),
            (Value::Blob(_), _) => uuid_time(value),
        }
        .map(Self)
    }

    /// The moment in UTC, as `last_sync` is written:
    /// `2026-12-23T20:12:00.000Z`, always to three digits, so that the text
    /// of two moments sorts as they do. A finer stamp is cut off there and
    /// never rounded up past the row it came from.
    #[must_use]
    pub fn utc(self) -> String {
        format!("{:.3}Z", self.0)
    }

    /// The whole seconds since 1970.
    #[must_use]
    pub fn seconds(self) -> i64 {
        self.whole(1_000_000_000)
    }

    /// The whole milliseconds since 1970.
    #[must_use]
    pub fn millis(self) -> i64 {
        self.whole(1_000_000)
    }

    /// How many whole `nanos` are between 1970 and the moment.
    fn whole(self, nanos: i128) -> i64 {
        let since = self.0.duration_since(EPOCH).as_nanos();
        // Every date's milliseconds fit.
        i64::try_from(since.div_euclid(nanos)).unwrap_or_default()
    }

    /// The moment `by` earlier; the same one when there is no date that far
    /// back.
    #[must_use]
    pub fn earlier(self, by: Duration) -> Self {
        Self(self.0.checked_sub(by).unwrap_or(self.0))
    }

    /// The day before the moment's, in UTC, `YYYY-MM-DD`: no zone writes the
    /// moment, or a later one, with an earlier date.
    #[must_use]
    pub fn day_before(self) -> String {
        let day = self.0.date();
        day.yesterday().unwrap_or(day).to_string()
    }
}

/// The moment `since` 1970 began in UTC, when it is a date SQLite reads.
fn since_1970(since: SignedDuration) -> Option<DateTime> {
    EPOCH.checked_add(since).ok()
}

/// The moment a real number stands for: seconds or milliseconds, unless it is
/// in the range of a Julian day.
#[allow(clippy::cast_precision_loss)]
fn real(n: f64) -> Option<DateTime> {
    if !n.is_finite() || (0.0..JULIAN_END).contains(&n) {
        return None;
    }
    let seconds = if n <= LAST_SECOND as f64 {
        n
    } else {
        n / 1000.0
    };
    since_1970(SignedDuration::try_from_secs_f64(seconds).ok()?)
}

/// `YYYY-MM-DD`, then a time or none: `HH:MM`, `HH:MM:SS` or `HH:MM:SS.SSS`,
/// after a space or a `T`, ending in `Z`, an offset such as `+02:00`, or
/// neither.
fn date_and_time(text: &str) -> Option<DateTime> {
    // jiff reads more ways of writing one than SQLite and JavaScript write.
    let shaped = |text: &str, shape: &[u8]| {
        text.len() == shape.len()
            && text.bytes().zip(shape).all(|(byte, shape)| match shape {
                b'0' => byte.is_ascii_digit(),
                other => byte == *other,
            })
    };
    let (day, rest) = text.split_at_checked(10)?;
    if !shaped(day, b"0000-00-00") {
        return None;
    }
    let day: Date = day.parse().ok()?;
    if rest.is_empty() {
        return Some(day.to_datetime(Time::midnight()));
    }
    let rest = rest.strip_prefix([' ', 'T'])?;
    let end = rest.find([' ', 'Z', 'z', '+', '-']).unwrap_or(rest.len());
    let (clock, zone) = rest.split_at(end);
    let (whole, part) = clock.split_once('.').unwrap_or((clock, "0"));
    let whole_clock = shaped(whole, b"00:00:00") && !part.is_empty() || shaped(clock, b"00:00");
    if !whole_clock || !part.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    // To the nanosecond, which is as far as jiff goes.
    let clock: Time = clock.get(..18).unwrap_or(clock).parse().ok()?;
    let at = day.to_datetime(clock);
    let zone = zone.trim_matches(' ');
    if zone.is_empty() || zone.eq_ignore_ascii_case("z") {
        return Some(at);
    }
    if !shaped(zone.get(1..)?, b"00:00") {
        return None;
    }
    let offset = BrokenDownTime::parse("%:z", zone).ok()?.offset()?;
    // Under a day, so the date written is a day from UTC's at most.
    to_utc(at, offset).filter(|_| offset.seconds().abs() < 86_400)
}

/// The time in `value` when it is a `UUIDv7`: 32 hex digits as text, with
/// hyphens or without, or 16 bytes, whose version and variant bits say so.
fn uuid_time(value: &Value) -> Option<DateTime> {
    let digits = match value {
        Value::Blob(hex) => hex.clone(),
        Value::Text(text) if text.len() == 36 => {
            let hyphens = [8, 13, 18, 23];
            if !hyphens.iter().all(|&at| text.as_bytes()[at] == b'-') {
                return None;
            }
            text.replace('-', "")
        }
        Value::Text(text) => text.clone(),
        _ => return None,
    };
    if digits.len() != 32 || !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let bits = u128::from_str_radix(&digits, 16).ok()?;
    let (version, variant) = ((bits >> 76) & 0xF, (bits >> 62) & 0b11);
    if (version, variant) != (7, 0b10) {
        return None;
    }
    since_1970(SignedDuration::from_millis(i64::try_from(bits >> 80).ok()?))
}

/// Whether the value `quoted`, SQLite `quote()` text, is a `UUIDv7`.
#[must_use]
pub fn is_uuid7(quoted: &str) -> bool {
    uuid_time(&Value::parse(quoted)).is_some()
}

/// Whether the value `quoted` is there and can be neither read as a date, as
/// [`Moment::read`] reads one, nor ordered as a number.
#[must_use]
pub fn unreadable(quoted: &str, format: Option<&Format>) -> bool {
    let value = Value::parse(quoted);
    matches!(value, Value::Text(_) | Value::Blob(_)) && Moment::of(&value, format).is_none()
}

/// How the steering value `a` stands to `b`, both SQLite `quote()` text:
/// `Greater` when `a` is further on. Two dates compare as moments in time,
/// and two numbers that are not both dates by value. Any other two, a NULL
/// or one that cannot be read among them, have no order.
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn further_on(a: &str, b: &str, format: Option<&Format>) -> Option<Ordering> {
    let (a, b) = (Value::parse(a), Value::parse(b));
    if let (Some(a), Some(b)) = (Moment::of(&a, format), Moment::of(&b, format)) {
        return Some(a.cmp(&b));
    }
    match (&a, &b) {
        (Value::Integer(x), Value::Integer(y)) => Some(x.cmp(y)),
        (Value::Integer(x), Value::Real(y)) => Some((*x as f64).total_cmp(y)),
        (Value::Real(x), Value::Integer(y)) => Some(x.total_cmp(&(*y as f64))),
        (Value::Real(x), Value::Real(y)) => Some(x.total_cmp(y)),
        _ => None,
    }
}

/// How far on a row is, from the values of its steering columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Furthest<'a> {
    /// The furthest of its values that are not NULL.
    At(&'a str),
    /// It has no value, or two with no order between them.
    Nowhere,
    /// The value at this position is there and cannot be read, so the row
    /// counts as one with no value, whatever its other columns hold.
    Unreadable(usize),
}

/// How far on a row is whose steering columns hold `values`.
pub fn furthest<'a>(
    values: impl IntoIterator<Item = &'a str>,
    format: Option<&Format>,
) -> Furthest<'a> {
    let (mut best, mut ordered) = (None, true);
    for (i, value) in values.into_iter().enumerate() {
        if value == "NULL" {
            continue;
        }
        if unreadable(value, format) {
            return Furthest::Unreadable(i);
        }
        match best.map(|best| further_on(value, best, format)) {
            None | Some(Some(Ordering::Greater)) => best = Some(value),
            Some(Some(_)) => {}
            Some(None) => ordered = false,
        }
    }
    best.filter(|_| ordered)
        .map_or(Furthest::Nowhere, Furthest::At)
}

/// A table's steering columns, and how their text writes a date.
#[derive(Debug, Clone, Copy)]
pub struct Columns<'a> {
    /// Their names.
    pub names: &'a [String],
    /// How their text writes a date, when the config says.
    pub format: Option<&'a Format>,
}

/// What the steering values of the rows read say of where the 2jz-gte engine
/// may read the table from.
#[derive(Debug, Default)]
pub struct Seen {
    /// The furthest moment.
    pub top: Option<Moment>,
    /// A row has no moment a cursor can stand at, so the table keeps none.
    pub cursorless: bool,
    /// Why, when the row has no steering value or one that cannot be read.
    pub why: Option<String>,
}

impl Seen {
    /// Takes one row's steering `values`, of a table whose primary key's
    /// columns are `key`, and returns its moment.
    pub fn take(&mut self, key: &[String], steering: Columns, values: &[String]) -> Option<Moment> {
        let at = match furthest(values.iter().map(String::as_str), steering.format) {
            Furthest::At(value) => Moment::read(value, steering.format),
            Furthest::Nowhere => {
                self.why.get_or_insert_with(|| NO_STEERING_VALUE.to_owned());
                None
            }
            Furthest::Unreadable(i) => {
                // Said over a missing value: it is the one a person can set
                // right in the config.
                let column = steering.names.get(i).map_or("", String::as_str);
                self.why = Some(unread(column, steering.format));
                None
            }
        };
        // A UUIDv7 in the key is as it was when its row was made.
        let keyed = steering
            .names
            .iter()
            .zip(values)
            .any(|(name, value)| key.contains(name) && is_uuid7(value));
        self.cursorless |= keyed || at.is_none();
        self.top = self.top.max(at);
        at
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{
        Format, Furthest, Moment, Steering, further_on, furthest, is_uuid7, needs_steering,
        unreadable,
    };

    /// The milliseconds since 1970 of the date `quoted`, with no format.
    fn millis(quoted: &str) -> Option<i64> {
        Moment::read(quoted, None).map(Moment::millis)
    }

    /// The same with the format `format`.
    fn as_format(quoted: &str, format: &str) -> Option<i64> {
        let format = Format::new(format).ok()?;
        Moment::read(quoted, Some(&format)).map(Moment::millis)
    }

    #[test]
    fn a_timestamp_is_date_and_time_text_or_seconds_or_milliseconds() {
        // 2026-12-23T20:12:00Z.
        let at = 1_798_056_720_000;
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
            assert_eq!(millis(quoted), Some(at), "{quoted}");
        }
        assert_eq!(millis("'2026-12-23T20:12:00.250Z'"), Some(at + 250));
        assert_eq!(millis("'1970-01-01'"), Some(0));
        assert_eq!(millis("'2000-02-29'"), Some(951_782_400_000));
        // The last second SQLite reads is seconds, not a day in 1978.
        assert_eq!(millis("253402300799"), Some(253_402_300_799_000));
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
            assert_eq!(millis(quoted), None, "{quoted}");
        }
    }

    #[test]
    fn a_moment_is_written_in_utc_to_three_digits_and_never_later() {
        for (quoted, utc) in [
            ("'2026-12-23T20:12:00Z'", "2026-12-23T20:12:00.000Z"),
            ("'2026-12-23T20:12:00.5Z'", "2026-12-23T20:12:00.500Z"),
            ("'2026-12-23'", "2026-12-23T00:00:00.000Z"),
            ("3", "1970-01-01T00:00:03.000Z"),
            ("1798056720250", "2026-12-23T20:12:00.250Z"),
        ] {
            let read = Moment::read(quoted, None);
            assert_eq!(read.map(Moment::utc).as_deref(), Some(utc), "{quoted}");
            assert_eq!(Moment::read(&format!("'{utc}'"), None), read, "{quoted}");
        }
        for (quoted, utc) in [
            (
                "'2026-12-23T22:12:00.123456+02:00'",
                "2026-12-23T20:12:00.123Z",
            ),
            (
                "'2026-12-31 23:59:59.999999999'",
                "2026-12-31T23:59:59.999Z",
            ),
            ("'1969-12-31T23:59:59.9999Z'", "1969-12-31T23:59:59.999Z"),
            ("1700000001.8518519", "2023-11-14T22:13:21.851Z"),
        ] {
            let read = Moment::read(quoted, None);
            assert_eq!(read.map(Moment::utc).as_deref(), Some(utc), "{quoted}");
            let written = Moment::read(&format!("'{utc}'"), None);
            assert!(written.is_some() && written < read, "{quoted}");
        }
    }

    #[test]
    fn a_uuidv7_is_the_time_in_it_however_it_is_stored() {
        // 0x019b5d1c2a40 is 1766824880704.
        for quoted in [
            "'019b5d1c-2a40-7abc-9def-0123456789ab'",
            "'019B5D1C-2A40-7ABC-9DEF-0123456789AB'",
            "'019b5d1c2a407abc9def0123456789ab'",
            "X'019B5D1C2A407ABC9DEF0123456789AB'",
        ] {
            assert_eq!(millis(quoted), Some(0x019b_5d1c_2a40), "{quoted}");
            assert!(is_uuid7(quoted));
        }
        for quoted in [
            // Version 4; the wrong variant; a hyphen astray; 15 bytes.
            "'019b5d1c-2a40-4abc-9def-0123456789ab'",
            "'019b5d1c-2a40-7abc-1def-0123456789ab'",
            "'019b5d1c2-a40-7abc-9def-0123456789ab'",
            "X'019B5D1C2A407ABC9DEF0123456789'",
        ] {
            assert_eq!(millis(quoted), None, "{quoted}");
            assert!(unreadable(quoted, None) && !is_uuid7(quoted), "{quoted}");
        }
    }

    #[test]
    fn text_is_read_as_its_format_says_and_no_other_way() {
        let april = Some(1_775_174_400_000);
        assert_eq!(as_format("'03/04/2026'", "%d/%m/%Y"), april);
        assert_eq!(as_format("'04/03/2026'", "%m/%d/%Y"), april);
        assert_eq!(as_format("'3/4/2026'", "%d/%m/%Y"), april);
        assert_eq!(as_format("'1775174400'", "%s"), april);
        let nine = april.map(|at| at + 9 * 3_600_000);
        assert_eq!(as_format("'03/04/2026 09'", "%d/%m/%Y %H"), nine);
        assert_eq!(
            as_format("'Apr 3, 2026 9:00 AM'", "%b %d, %Y %I:%M %p"),
            nine
        );
        assert_eq!(
            as_format(
                "'Fri, 03 Apr 2026 11:00:00 +0200'",
                "%a, %d %b %Y %H:%M:%S %z"
            ),
            nine
        );
        for quoted in [
            "'2026-04-03'",
            "'03/04/2026 09:00'",
            // Two digits are not a year of four.
            "'03/04/26'",
            "'31/02/2026'",
            "''",
            "'019b5d1c-2a40-7abc-9def-0123456789ab'",
        ] {
            assert_eq!(as_format(quoted, "%d/%m/%Y"), None, "{quoted}");
        }
        // The last day SQLite reads, and a fraction of any length.
        assert_eq!(
            as_format("'31/12/9999'", "%d/%m/%Y"),
            millis("'9999-12-31'")
        );
        assert!(millis("'9999-12-31'").is_some());
        let fraction = millis("'2026-12-23T20:12:00.1234567891234Z'");
        assert_eq!(fraction, Some(1_798_056_720_123));
        // Before 1970 a moment is whole seconds back, not toward it.
        let before = Moment::read("'1969-12-31T23:59:59.500Z'", None);
        assert_eq!(
            before.map(|at| (at.seconds(), at.millis())),
            Some((-1, -500))
        );
        // jiff reads these; the offset of a zone's name is not known here,
        // and a clock's PM after an hour of 24 must not be passed over.
        let zoned = "%d/%m/%Y %H:%M %Q";
        assert_eq!(as_format("'03/04/2026 11:00 +0200'", zoned), nine);
        assert_eq!(
            as_format("'03/04/2026 09:00 America/New_York'", zoned),
            None
        );
        assert_ne!(
            as_format("'03/04/2026 09:00 PM'", "%d/%m/%Y %H:%M %p"),
            nine
        );
        // Digits of a stamp in seconds, with a fraction.
        assert_eq!(
            as_format("'1775174400.25'", "%s%.f"),
            april.map(|at| at + 250)
        );
        // Only text has a format.
        assert_eq!(as_format("1775174400", "%d/%m/%Y"), april);
    }

    #[test]
    fn a_format_that_cannot_give_a_whole_date_is_refused_by_name() {
        for format in [
            "%Q",
            "%",
            "",
            "day",
            "%H:%M",
            "%Y",
            "%m/%Y",
            "%d/%m",
            "%d/%m/%Y %I:%M",
            "%d/%m/%Y %M",
            "%d/%m/%Y %H:%M %Z",
            "%c",
            "%+",
            "%q %Y",
            "%d/%m/%Y %",
        ] {
            let refused = Format::new(format);
            assert!(
                refused
                    .as_ref()
                    .is_err_and(|why| why.contains(&format!("{format:?}"))),
                "{format}: {refused:?}"
            );
        }
        for format in ["%d/%m/%Y", "%s", "%d.%m.%y %H", "%Y-%j", "%d/%m/%Y %I %p"] {
            let taken = Format::new(format);
            assert!(taken.is_ok(), "{format}: {taken:?}");
        }
    }

    #[test]
    fn dates_compare_as_moments_however_they_are_written() {
        let later = Some(Ordering::Greater);
        for (a, b) in [
            ("'2026-12-26 15:00:00'", "'2026-12-26T08:00:00.000Z'"),
            ("'2026-12-26T07:00:00-08:00'", "'2026-12-26T14:59:59Z'"),
            ("1798297200", "'2026-12-26T14:59:59Z'"),
            ("1798297200000", "1798297199"),
            (
                "'019b5d1c-2a41-7000-8000-000000000000'",
                "X'019B5D1C2A407FFFBFFFFFFFFFFFFFFF'",
            ),
        ] {
            assert_eq!(further_on(a, b, None), later, "{a} {b}");
            assert_eq!(
                further_on(b, a, None),
                later.map(Ordering::reverse),
                "{b} {a}"
            );
        }
        assert_eq!(
            further_on("'2026-12-26T07:00:00-08:00'", "1798297200", None),
            Some(Ordering::Equal)
        );
    }

    #[test]
    fn numbers_compare_by_value_not_by_text() {
        for (a, b, order) in [
            ("10", "9", Ordering::Greater),
            ("-3", "2", Ordering::Less),
            ("2.5", "2", Ordering::Greater),
            ("7", "7.0", Ordering::Equal),
            ("2.10", "2.9", Ordering::Less),
            (
                "9223372036854775807",
                "9223372036854775806",
                Ordering::Greater,
            ),
        ] {
            assert_eq!(further_on(a, b, None), Some(order), "{a} {b}");
        }
    }

    #[test]
    fn a_value_that_is_missing_or_cannot_be_read_has_no_order() {
        for (a, b) in [
            ("NULL", "0"),
            ("NULL", "NULL"),
            ("'03/04/2026'", "'04/03/2026'"),
            ("'yesterday'", "'yesterday'"),
            ("X'00'", "'2026-12-26'"),
            ("2461398.34", "'2026-12-26'"),
        ] {
            assert_eq!(further_on(a, b, None), None, "{a} {b}");
        }
        assert!(!unreadable("NULL", None) && !unreadable("2.5", None));
        assert!(unreadable("''", None) && unreadable("'1798297200'", None));
    }

    #[test]
    fn a_row_is_as_far_on_as_its_furthest_value_unless_one_cannot_be_read() {
        let of = |values: &[&'static str]| furthest(values.iter().copied(), None);
        assert_eq!(
            of(&["'2026-12-26T08:00:00Z'", "'2026-12-26 15:00:00'"]),
            Furthest::At("'2026-12-26 15:00:00'")
        );
        assert_eq!(of(&["NULL", "7"]), Furthest::At("7"));
        assert_eq!(of(&["NULL", "NULL"]), Furthest::Nowhere);
        assert_eq!(
            of(&["'2026-12-26'", "'yesterday'"]),
            Furthest::Unreadable(1)
        );
        assert_eq!(of(&["2461398.34", "'2026-12-26'"]), Furthest::Nowhere);
    }

    #[test]
    fn a_format_belongs_to_the_column_beside_it() {
        let format = |text| Format::new(text).ok();
        let steering = Steering {
            all: Some("updated_at".to_owned()),
            format: format("%d/%m/%Y"),
            tables: [("orders".to_owned(), "modified".to_owned())].into(),
            formats: format("%m/%d/%Y")
                .map(|format| ("notes".to_owned(), format))
                .into_iter()
                .collect(),
        };
        let text = |table| steering.format(table).map(Format::text);
        assert_eq!(text("tags"), Some("%d/%m/%Y"));
        assert_eq!(text("notes"), Some("%m/%d/%Y"));
        assert_eq!(text("orders"), None);
    }

    #[test]
    fn a_table_setting_takes_the_place_of_the_one_for_all() {
        let steering = Steering {
            all: Some("updated_at".to_owned()),
            tables: [("orders".to_owned(), "modified".to_owned())].into(),
            ..Steering::default()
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
            ..Steering::default()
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
