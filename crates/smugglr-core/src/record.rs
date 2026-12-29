//! The record: what a sync did, table by table, in smugglr's own words
//! (FR-SMUGGLR-063, FR-SMUGGLR-065, FR-SMUGGLR-067, FR-SMUGGLR-069,
//! FR-SMUGGLR-076).
//!
//! Key lists name rows only where they were deleted, overwritten by
//! `--sync-mode`, or stopped; rows copied or carried over appear only in the
//! counts. No word for one copy being better than another appears in it.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Serialize, Serializer};

use crate::change::Op;
use crate::envelope::Envelope;
use crate::plan::{Plan, Side, SyncMode};
use crate::shape::Mismatch;
use crate::steering::Format;
use crate::weight::{Weight, over_limit};

/// Why a table stops when rows changed in both places.
pub const CHANGED_IN_BOTH: &str = "These rows changed in both places since the last sync. \
     smugglr stops rather than choose. Rerun with --sync-mode source or target to keep one \
     place's copy, or name a steering column and use --sync-mode last.";

/// Why a table stops when rows it wrote read back different.
pub const NOT_READ_BACK: &str = "smugglr wrote these rows and read them back different from \
     what it wrote, so the run is not done. Something in the place changes rows as they are \
     written.";

/// Why a table stops under `--sync-mode last` when its database hands out its
/// own keys (FR-SMUGGLR-069).
pub const SELF_KEYED: &str = "This table's database hands out its own keys (INTEGER PRIMARY \
     KEY), so two places would hand out the same key to different rows and one would erase the \
     other. smugglr does no re-sequencing. Any random, unique key, such as UUIDv7, lets it sync.";

/// Why a row of such a table stops when both places handed out its key
/// (FR-SMUGGLR-069).
pub const SELF_KEYED_CLASH: &str = "Both places handed out these keys to different rows: the \
     table's database hands out its own keys (INTEGER PRIMARY KEY). smugglr stops rather than \
     choose, and does no re-sequencing. A random, unique key, such as UUIDv7, lets two writers \
     sync.";

/// Why the 2jz-gte engine read a whole table: a row has a value in none of
/// its steering columns (FR-SMUGGLR-087).
pub const NO_STEERING_VALUE: &str = "a row has no steering value";

/// Why the values of the steering column `column`, whose text writes a date as
/// `format` says, have no order: one is there and cannot be read. Names the
/// column and gives the config line to add or change (FR-SMUGGLR-088).
#[must_use]
pub fn unread(column: &str, format: Option<&Format>) -> String {
    let column = printable(column);
    let example = "format = \"%d/%m/%Y\" for 31/12/2026";
    match format {
        None => format!(
            "a value in {column} is not a date smugglr can read; say how {column} writes one \
             with a line beside steering in the config, such as {example}"
        ),
        Some(format) => format!(
            "a value in {column} does not fit format = {:?}; change that line in the config to \
             say how {column} writes a date, such as {example}",
            format.text()
        ),
    }
}

/// `why` rows stopped, with why their steering values could not be ordered,
/// when that is what `unread` says.
#[must_use]
pub fn with_unread(why: &str, unread: Option<&str>) -> String {
    unread.map_or_else(
        || why.to_owned(),
        |unread| format!("{why} smugglr cannot tell which copy is further on: {unread}."),
    )
}

/// The page that shows why a key the database hands out makes a mess.
pub const SELF_KEYED_PAGE: &str =
    "https://github.com/rafters-studio/smugglr/blob/main/docs/integer-keys.md";

/// Why a row stops when an edit was made to it after it was deleted
/// elsewhere (FR-SMUGGLR-076).
pub const EDIT_VERSUS_DELETE: &str = "These rows were edited in one place after they were \
     deleted in another. smugglr stops rather than choose. Rerun with --sync-mode source or \
     target to keep one place's copy.";

/// Why a table stops when a blob changes rows that also changed here since
/// the last stash (FR-SMUGGLR-077).
pub const CHANGED_HERE_AND_IN_BLOB: &str = "These rows changed here and in the blob, each \
     from the same row. smugglr stops rather than choose. Name a steering column and \
     retrieve with --sync-mode last to keep the copy further on.";

/// Why a table is not done when a blob's changes wait for an earlier change
/// this place has not seen (FR-SMUGGLR-077).
pub const WAITING: &str = "These rows wait for an earlier change to them that this place has \
     not seen. Retrieve the blob that holds it, then this blob again.";

/// Why a table is not done when a blob's header or changes do not match
/// their signature under the key, or their values do not hash to their `to`.
pub const REFUSED: &str = "This blob's header or changes do not match their signature under \
     this key, or their values do not match their hash. smugglr applied none of them.";

/// Why a table is not done when a whole blob is older than its sunset
/// (FR-SMUGGLR-076).
pub const PAST_SUNSET: &str = "This whole blob is past its sunset, so taking it could undo \
     newer changes. smugglr applied none of it. Stash a whole blob again from a device that \
     stayed in step.";

/// What a run did as a whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Status {
    /// A dry run: what a sync would do; nothing was written.
    #[serde(rename = "preview")]
    Preview,
    /// Every table that had rows to move moved.
    #[serde(rename = "done")]
    Done,
    /// Some tables moved and some stopped.
    #[serde(rename = "stopped in part")]
    StoppedInPart,
    /// Tables stopped and none moved.
    #[serde(rename = "stopped")]
    Stopped,
    /// A first sync over `max_wire`: nothing was written.
    ///
    /// Its own run status, not `stopped`, so each exit code follows from one
    /// status (3 for stopped, 5 for too much, FR-SMUGGLR-060), and "too much"
    /// is the spec's word for it.
    #[serde(rename = "too much")]
    TooMuch,
}

/// What a sync did: one status for the run, one entry per table by name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Record {
    /// The run's status.
    pub status: Status,
    /// The pair had no memory yet: a row on one side only was copied as new.
    pub first_sync: bool,
    /// Whether the run could tell a delete from a row never copied; never on
    /// a first sync.
    pub deletes_seen: bool,
    /// What a first sync moves, or would move; none on a later sync.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weight: Option<Weight>,
    /// Why nothing moved, and how to go on; only when the run is too much.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    /// Each table's part, by name.
    pub tables: BTreeMap<String, Table>,
    /// The tables the run ignored, in either place, each named once.
    pub ignored: BTreeSet<String>,
    /// The tables it synced whose database hands out their keys, each named
    /// once (FR-SMUGGLR-069).
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub self_keyed: BTreeSet<String>,
    /// The tables the 2jz-gte engine read whole because a row has no steering
    /// value, or one that cannot be read, each with why (FR-SMUGGLR-087,
    /// FR-SMUGGLR-088).
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub read_whole: BTreeMap<String, String>,
    /// The shapes of the places differ: the run stopped before any row was
    /// read (FR-SMUGGLR-070).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shape: Option<ShapeStop>,
    /// The changes the run dropped, each kept in the dropped log.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub dropped: Vec<Dropped>,
    /// A retrieve's blob's targets that still need it: its targets less
    /// those the app crossed off and this device (FR-SMUGGLR-077).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub targets_remaining: Option<Vec<String>>,
    /// The change a replay re-sent from the dropped log, by its change hash
    /// as lowercase hex.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replayed: Option<String>,
    /// The rows not moved because a value was over the value limit
    /// (FR-SMUGGLR-071).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub refused: Vec<Refused>,
}

/// A row not moved because one of its values was over the value limit, or
/// because the row does not fit one answer of its service: the row, the
/// value's column and bytes, the limit and the place whose limit it passed
/// (FR-SMUGGLR-071). When the value's bytes are not over the limit, it is the
/// row that did not fit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Refused {
    /// The row's table.
    pub table: String,
    /// The row's key.
    pub key: Key,
    /// The column that holds the value.
    pub column: String,
    /// The value's bytes.
    pub bytes: u64,
    /// The limit it passed.
    pub limit: u64,
    /// The place whose limit it passed.
    pub place: String,
}

impl Refused {
    /// The row `key` of `table`, refused for its value of `bytes` in
    /// `column`, over `place`'s `limit`.
    #[must_use]
    pub fn new(
        table: &str,
        key: &[String],
        column: &str,
        bytes: u64,
        (limit, place): (u64, &str),
    ) -> Self {
        Self {
            table: table.to_owned(),
            key: Key(key.to_vec()),
            column: column.to_owned(),
            bytes,
            limit,
            place: place.to_owned(),
        }
    }

    /// The row `key` of `table`, whose columns are `columns` and whose
    /// values' `quote()` text is `row`, refused for its first value over
    /// `place`'s `limit`; `None` when every value fits.
    #[must_use]
    pub fn find(
        table: &str,
        columns: &[String],
        key: &[String],
        row: &[String],
        (limit, place): (u64, &str),
    ) -> Option<Self> {
        let (column, bytes) = over_limit(row, limit)?;
        let column = columns.get(column).map_or("", String::as_str);
        Some(Self::new(table, key, column, bytes, (limit, place)))
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.bytes <= self.limit {
            // The value fits, and its row does not.
            return write!(
                f,
                "refused: {} {}: the row, with a value of {} bytes in {}, does not fit one answer, \
                 at most {} bytes from {}",
                printable(&self.table),
                keys(std::slice::from_ref(&self.key)),
                self.bytes,
                printable(&self.column),
                self.limit,
                printable(&self.place)
            );
        }
        write!(
            f,
            "refused: {} {}: a value of {} bytes in {} is over the value limit of {} bytes \
             for {}",
            printable(&self.table),
            keys(std::slice::from_ref(&self.key)),
            self.bytes,
            printable(&self.column),
            self.limit,
            printable(&self.place)
        )
    }
}

/// Why a change was dropped (FR-SMUGGLR-076).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// It arrived, or waited, past its sunset.
    Sunset,
    /// It is an insert or a waiting change for a key in the graveyard.
    Graveyard,
}

impl Reason {
    /// The record's words for the reason, in the text and the JSON alike.
    #[must_use]
    pub const fn words(self) -> &'static str {
        match self {
            Self::Sunset => "its sunset passed",
            Self::Graveyard => "its key is in the graveyard",
        }
    }
}

impl Serialize for Reason {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.words())
    }
}

/// A change the run dropped, named by its table, key, reason and change
/// hash, by which a replay re-sends it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Dropped {
    /// The table the change's row is in.
    pub table: String,
    /// The row's key.
    pub key: Key,
    /// Why it was dropped.
    pub reason: Reason,
    /// The change hash, as lowercase hex.
    pub change: String,
}

/// Lowercase hex digits, for the change hash.
const HEX: &[u8; 16] = b"0123456789abcdef";

impl Dropped {
    /// The record's name for `envelope`, dropped for `reason`.
    #[must_use]
    pub fn new(envelope: &Envelope, reason: Reason) -> Self {
        Self {
            table: envelope.change.table.clone(),
            key: Key(envelope.change.key.clone()),
            reason,
            change: envelope
                .signature
                .iter()
                .flat_map(|byte| [HEX[usize::from(byte >> 4)], HEX[usize::from(byte & 0xf)]])
                .map(char::from)
                .collect(),
        }
    }
}

/// A run stopped because the places' shapes differ.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ShapeStop {
    /// How the shapes differ.
    #[serde(flatten)]
    pub mismatch: Mismatch,
    /// The difference in words, and how to go on.
    pub why: String,
}

impl Record {
    /// The record of a run whose tables did `tables` and which ignored the
    /// tables `ignored`; a dry run's when `dryrun`. `first_sync` is a first
    /// sync's weight, `None` when the pair synced before.
    #[must_use]
    pub fn new(
        tables: BTreeMap<String, Table>,
        ignored: BTreeSet<String>,
        dryrun: bool,
        first_sync: Option<Weight>,
    ) -> Self {
        let any = |f: fn(&Table) -> bool| tables.values().any(f);
        let status = if dryrun {
            Status::Preview
        } else if !any(|t| matches!(t, Table::Stopped { .. })) {
            Status::Done
        } else if any(|t| matches!(t, Table::Moved(_))) {
            Status::StoppedInPart
        } else {
            Status::Stopped
        };
        Self {
            status,
            first_sync: first_sync.is_some(),
            deletes_seen: first_sync.is_none(),
            weight: first_sync,
            why: None,
            tables,
            ignored,
            self_keyed: BTreeSet::new(),
            read_whole: BTreeMap::new(),
            shape: None,
            dropped: Vec::new(),
            targets_remaining: None,
            replayed: None,
            refused: Vec::new(),
        }
    }

    /// The record of a run stopped, before any row was read, because the
    /// places' shapes differ as `mismatch` says; it ignored the tables
    /// `ignored`. `first_sync` when the pair had no memory yet; no run that
    /// reads no row sees a delete.
    #[must_use]
    pub fn shape_mismatch(mismatch: Mismatch, ignored: BTreeSet<String>, first_sync: bool) -> Self {
        Self {
            status: Status::Stopped,
            first_sync,
            deletes_seen: false,
            weight: None,
            why: None,
            tables: BTreeMap::new(),
            ignored,
            self_keyed: BTreeSet::new(),
            read_whole: BTreeMap::new(),
            shape: Some(ShapeStop {
                why: mismatch.why(),
                mismatch,
            }),
            dropped: Vec::new(),
            targets_remaining: None,
            replayed: None,
            refused: Vec::new(),
        }
    }

    /// The record of a first sync that weighs `weight`, over `max_wire`: it
    /// wrote nothing, and `why` says how to move the data instead. It ignored
    /// the tables `ignored`.
    #[must_use]
    pub fn too_much(weight: Weight, why: String, ignored: BTreeSet<String>) -> Self {
        Self {
            status: Status::TooMuch,
            first_sync: true,
            deletes_seen: false,
            weight: Some(weight),
            why: Some(why),
            tables: BTreeMap::new(),
            ignored,
            self_keyed: BTreeSet::new(),
            read_whole: BTreeMap::new(),
            shape: None,
            dropped: Vec::new(),
            targets_remaining: None,
            replayed: None,
            refused: Vec::new(),
        }
    }

    /// Whether the run wrote any row: a table moved, rows read back
    /// different, or a stopped table moved rows while others wait. Never
    /// for a dry run.
    #[must_use]
    pub fn wrote(&self) -> bool {
        // A dry run writes nothing, whatever it would move.
        self.status != Status::Preview
            && self.tables.values().any(|table| match table {
                Table::Moved(_) => true,
                Table::Stopped {
                    not_read_back,
                    moved,
                    ..
                } => !not_read_back.is_empty() || moved.is_some(),
                Table::InStep | Table::WouldMove(_) => false,
            })
    }

    /// The record as JSON.
    #[must_use]
    pub fn json(&self) -> String {
        // Every map key is a string and every value plain data, so this
        // cannot fail.
        serde_json::to_string_pretty(self).unwrap_or_default()
    }
}

/// What a sync did to one table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status")]
pub enum Table {
    /// Both places already held the same rows.
    #[serde(rename = "in step")]
    InStep,
    /// A dry run found rows to move.
    #[serde(rename = "would move")]
    WouldMove(Moves),
    /// Rows moved.
    #[serde(rename = "moved")]
    Moved(Moves),
    /// The table is not done: nothing in it was written, rows it wrote read
    /// back different, or rows it moved were written while others wait.
    #[serde(rename = "stopped")]
    Stopped {
        /// The rows that stopped it, by key.
        rows: Vec<Key>,
        /// Rows written that read back different from what was written.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        not_read_back: Vec<Key>,
        /// The rows it moved while `rows` wait: a table whose deletes are
        /// held still writes its other rows (#711).
        #[serde(skip_serializing_if = "Option::is_none")]
        moved: Option<Moves>,
        /// Why, and how to go on.
        why: String,
    },
}

/// The rows a moving table moved.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Moves {
    /// Rows written in the target.
    pub to_target: usize,
    /// Rows written in the source.
    pub to_source: usize,
    /// Rows deleted in the target, carried from the source.
    pub deleted_in_target: Vec<Key>,
    /// Rows deleted in the source, carried from the target.
    pub deleted_in_source: Vec<Key>,
    /// Target rows replaced by `--sync-mode`.
    pub overwritten_in_target: Vec<Key>,
    /// Source rows replaced by `--sync-mode`.
    pub overwritten_in_source: Vec<Key>,
}

/// A row's key: SQLite's `quote()` text of each key column. A one-column
/// key is written as its value, text without its quotes; a longer one as a
/// list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Key(pub Vec<String>);

fn shown(column: &str) -> String {
    column
        .strip_prefix('\'')
        .and_then(|text| text.strip_suffix('\''))
        .map_or_else(|| column.to_owned(), |text| text.replace("''", "'"))
}

impl Serialize for Key {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0.as_slice() {
            [column] => serializer.serialize_str(&shown(column)),
            columns => serializer.collect_seq(columns.iter().map(|column| shown(column))),
        }
    }
}

/// The record of one table's plan: once its writes have landed, or, in a
/// dry run, what they would be.
#[must_use]
pub fn table(plan: &Plan, dryrun: bool) -> Table {
    match plan {
        Plan::Stop { rows, unread } => Table::Stopped {
            rows: rows.iter().cloned().map(Key).collect(),
            not_read_back: Vec::new(),
            moved: None,
            why: with_unread(CHANGED_IN_BOTH, unread.as_deref()),
        },
        Plan::Move { writes, .. } if writes.is_empty() => Table::InStep,
        Plan::Move { writes, .. } => {
            let mut moves = Moves::default();
            for write in writes {
                let key = Key(write.key.clone());
                let (count, deleted, overwritten) = match write.side {
                    Side::Target => (
                        &mut moves.to_target,
                        &mut moves.deleted_in_target,
                        &mut moves.overwritten_in_target,
                    ),
                    Side::Source => (
                        &mut moves.to_source,
                        &mut moves.deleted_in_source,
                        &mut moves.overwritten_in_source,
                    ),
                };
                if write.overwrite {
                    overwritten.push(key);
                } else if write.op == Op::Down {
                    deleted.push(key);
                }
                if write.op != Op::Down {
                    *count += 1;
                }
            }
            if dryrun {
                Table::WouldMove(moves)
            } else {
                Table::Moved(moves)
            }
        }
    }
}

/// The record of a table whose written rows `keys` read back different.
#[must_use]
pub fn not_read_back(keys: Vec<Vec<String>>) -> Table {
    Table::Stopped {
        rows: Vec::new(),
        not_read_back: keys.into_iter().map(Key).collect(),
        moved: None,
        why: NOT_READ_BACK.to_owned(),
    }
}

/// The record of the table a run was writing when a place stopped
/// answering, on `cause`: stopped, naming the rows it wrote by key. Rows are
/// idempotent, so running again finishes it.
#[must_use]
pub fn lost(rows: Vec<Vec<String>>, cause: &str) -> Table {
    Table::Stopped {
        rows: rows.into_iter().map(Key).collect(),
        not_read_back: Vec::new(),
        moved: None,
        why: format!(
            "smugglr wrote these rows and then stopped: {cause}. The run is not done. Rows \
             are idempotent: run smugglr sync again once both places answer, and it \
             finishes what this run began."
        ),
    }
}

/// The record of rows `keys` edited after they were deleted elsewhere:
/// stopped, naming them.
#[must_use]
pub fn edit_versus_delete(keys: Vec<Vec<String>>) -> Table {
    Table::Stopped {
        rows: keys.into_iter().map(Key).collect(),
        not_read_back: Vec::new(),
        moved: None,
        why: EDIT_VERSUS_DELETE.to_owned(),
    }
}

/// Whether a table whose database hands out its own keys stops under `mode`:
/// only under `--sync-mode last`, where nobody chooses between two rows
/// (FR-SMUGGLR-069).
#[must_use]
pub fn self_keyed_stops(mode: SyncMode) -> bool {
    mode == SyncMode::Last
}

/// A table's part as [`table`] makes it, for a table whose database hands
/// out its own keys: a row both places changed is a key both handed out.
#[must_use]
pub fn self_keyed_table(plan: &Plan, dryrun: bool) -> Table {
    match table(plan, dryrun) {
        Table::Stopped {
            rows,
            not_read_back,
            moved,
            ..
        } => Table::Stopped {
            rows,
            not_read_back,
            moved,
            why: SELF_KEYED_CLASH.to_owned(),
        },
        other => other,
    }
}

/// The record of a table whose database hands out its own keys, under
/// `--sync-mode last`.
#[must_use]
pub fn self_keyed() -> Table {
    Table::Stopped {
        rows: Vec::new(),
        not_read_back: Vec::new(),
        moved: None,
        why: SELF_KEYED.to_owned(),
    }
}

/// The names of `tables`, joined for a why.
fn named(tables: &[String]) -> String {
    tables
        .iter()
        .map(|name| printable(name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Why a table's deletes wait for `tables`, tables that reference it that
/// the run does not write in full (#711).
#[must_use]
pub fn held_why(tables: &[String]) -> String {
    let tables = named(tables);
    format!(
        "These rows were deleted in one place, and rows of {tables} may still reference \
         them. This run does not sync {tables} in full, so smugglr holds these deletes: in \
         the other place a delete could take those rows with it, by a cascade. The run is \
         not done. Sync {tables} in the same run, settling any row that stops them, and \
         these deletes follow."
    )
}

/// Why rows stop that reference rows of `tables` the place they go to does
/// not hold, and the run does not write there (#715).
#[must_use]
pub fn orphaned_why(tables: &[String]) -> String {
    let tables = named(tables);
    format!(
        "These rows reference rows of {tables} that the place they go to does not hold: \
         deleted there since the last sync, or not carried there by this run. That place would \
         refuse them, and carrying a delete would take them where they are, so smugglr stops \
         rather than choose. Where the referenced rows were deleted, put them back; where \
         this run left them out or stopped them, sync them too; or delete these rows, or point \
         them at rows both places hold. Then sync again."
    )
}

/// A table stopped on `rows`, with the rows it wrote that read back
/// different, what it `moved` beside, and `why`.
#[must_use]
pub fn stopped(
    rows: Vec<Vec<String>>,
    not_read_back: Vec<Vec<String>>,
    moved: Option<Moves>,
    why: String,
) -> Table {
    Table::Stopped {
        rows: rows.into_iter().map(Key).collect(),
        not_read_back: not_read_back.into_iter().map(Key).collect(),
        moved,
        why,
    }
}

/// The counts of `moves` after `head` on one line, then each list of keys.
fn write_moves(f: &mut fmt::Formatter<'_>, head: &str, moves: &Moves) -> fmt::Result {
    writeln!(
        f,
        "{head}{} to target, {} to source, {} deleted in target, {} deleted in source, {} \
         overwritten in target, {} overwritten in source",
        moves.to_target,
        moves.to_source,
        moves.deleted_in_target.len(),
        moves.deleted_in_source.len(),
        moves.overwritten_in_target.len(),
        moves.overwritten_in_source.len(),
    )?;
    for (label, list) in [
        ("deleted in target", &moves.deleted_in_target),
        ("deleted in source", &moves.deleted_in_source),
        ("overwritten in target", &moves.overwritten_in_target),
        ("overwritten in source", &moves.overwritten_in_source),
    ] {
        if !list.is_empty() {
            writeln!(f, "    {label}: {}", keys(list))?;
        }
    }
    Ok(())
}

/// A line naming `tables` after `label`, then `after`; nothing when there
/// are none.
fn names(
    f: &mut fmt::Formatter<'_>,
    label: &str,
    tables: &BTreeSet<String>,
    after: &str,
) -> fmt::Result {
    if tables.is_empty() {
        return Ok(());
    }
    let named: Vec<&str> = tables.iter().map(String::as_str).collect();
    writeln!(f, "  {label}: {}{after}", named.join(", "))
}

/// `text` for a terminal: each control character escaped, so a table or key
/// another node sent cannot drive the terminal the record is printed to.
fn printable(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_control() {
                c.escape_default().to_string()
            } else {
                c.to_string()
            }
        })
        .collect()
}

fn keys(keys: &[Key]) -> String {
    keys.iter()
        .map(|key| {
            key.0
                .iter()
                .map(|c| printable(&shown(c)))
                .collect::<Vec<_>>()
                .join(", ")
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// The record as text: the run's status, then each table with its status
/// and counts, and the rows it names.
impl fmt::Display for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let status = match self.status {
            Status::Preview => "preview",
            Status::Done => "done",
            Status::StoppedInPart => "stopped in part",
            Status::Stopped => "stopped",
            Status::TooMuch => "too much",
        };
        writeln!(f, "smugglr sync: {status}")?;
        if self.first_sync {
            writeln!(
                f,
                "  first sync: a row on one side only is copied as new; deletes are not seen"
            )?;
        }
        // A why already gives the weight.
        if let Some(why) = &self.why {
            for line in why.lines() {
                writeln!(f, "  {line}")?;
            }
        } else if let Some(weight) = &self.weight {
            writeln!(f, "  weight: {weight}")?;
        }
        names(f, "ignored", &self.ignored, "")?;
        names(
            f,
            "hands out its own keys",
            &self.self_keyed,
            &format!(" ({SELF_KEYED_PAGE})"),
        )?;
        for (table, why) in &self.read_whole {
            writeln!(f, "  read whole: {} ({why})", printable(table))?;
        }
        if let Some(shape) = &self.shape {
            writeln!(f, "  shape: {}", shape.why)?;
        }
        for (name, table) in &self.tables {
            let name = printable(name);
            match table {
                Table::InStep => writeln!(f, "  {name}: in step")?,
                Table::WouldMove(moves) | Table::Moved(moves) => {
                    let status = if matches!(table, Table::Moved(_)) {
                        "moved"
                    } else {
                        "would move"
                    };
                    write_moves(f, &format!("  {name}: {status}, "), moves)?;
                }
                Table::Stopped {
                    rows,
                    not_read_back,
                    moved,
                    why,
                } => {
                    writeln!(f, "  {name}: stopped")?;
                    if !rows.is_empty() {
                        writeln!(f, "    rows: {}", keys(rows))?;
                    }
                    if !not_read_back.is_empty() {
                        writeln!(f, "    not read back: {}", keys(not_read_back))?;
                    }
                    if let Some(moves) = moved {
                        let label = if self.status == Status::Preview {
                            "    would move: "
                        } else {
                            "    moved: "
                        };
                        write_moves(f, label, moves)?;
                    }
                    writeln!(f, "    {why}")?;
                }
            }
        }
        for dropped in &self.dropped {
            writeln!(
                f,
                "  dropped: {} {}, {}, change {}",
                printable(&dropped.table),
                keys(std::slice::from_ref(&dropped.key)),
                dropped.reason.words(),
                dropped.change
            )?;
        }
        for refused in &self.refused {
            writeln!(f, "  {refused}")?;
        }
        if let Some(remaining) = &self.targets_remaining {
            let remaining: Vec<String> = remaining.iter().map(|t| printable(t)).collect();
            writeln!(f, "  targets remaining: {}", remaining.join(", "))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Key, keys, printable};

    #[test]
    fn a_key_holding_an_escape_byte_prints_escaped() {
        let key = Key(vec!["'a\u{1b}[2Jb'".to_owned()]);
        let text = keys(&[key]);
        assert!(!text.contains('\u{1b}'), "{text:?}");
        assert_eq!(text, "a\\u{1b}[2Jb");
    }

    #[test]
    fn a_table_read_whole_is_named_with_why() {
        let mut record = super::Record::new([].into(), [].into(), false, None);
        assert!(!record.json().contains("read_whole"));
        record
            .read_whole
            .insert("notes".to_owned(), super::NO_STEERING_VALUE.to_owned());
        assert_eq!(
            record.to_string(),
            "smugglr sync: done\n  read whole: notes (a row has no steering value)\n"
        );
        assert!(
            record
                .json()
                .contains("\"notes\": \"a row has no steering value\"")
        );
    }

    #[test]
    fn a_table_name_holding_a_newline_prints_on_one_line() {
        assert_eq!(printable("notes\nfake: line"), "notes\\nfake: line");
    }
}
