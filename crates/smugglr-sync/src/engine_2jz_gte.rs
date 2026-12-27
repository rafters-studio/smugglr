//! The 2jz-gte engine (FR-SMUGGLR-087), beside b48, the memory engine in
//! this crate's `sync`, on the same places: `engine = "2jz-gte"` in the
//! config runs this one, and `engine = "b48"`, or no engine named, the other.
//!
//! Nothing remembered decides anything. Each place gives each row's key and
//! hash, and the two are compared: a key in one place only is copied to the
//! other, rows alike are left, and of two rows that differ the one whose
//! steering column is further on is kept. Two rows that differ with no order
//! between them follow `--sync-mode`, and under `stop` or `last` halt the
//! whole run before a row is written.
//!
//! The one thing kept between runs is a cursor per table, `last_sync` in the
//! config file: the furthest steering value either place held when the last
//! done run began. With it, a run asks each place only for the rows at or
//! past the cursor and looks each one up by key in the other place. Without
//! it the run reads every row's hash. Every place is asked the same
//! statements and the engine does the hashing, so no kind of place is better
//! served than another. A lost cursor costs one full read and never a wrong
//! answer.
//!
//! A cursor is trusted only when it is a timestamp not later than now, and
//! only for a table where every row has a steering value: a row with none is
//! never at or past anything, so a table that holds one is read whole on
//! every run, keeps no cursor, and is named in the record (#705).
//!
//! A delete is data: a row the person marks, in a column of their
//! own, is an edit and travels as one. The steering setting may name several
//! columns, comma separated (`updated_at,deleted_at`); a row is as far on as
//! the furthest of them, so a row marked and not otherwise moved is found.
//! A row removed with `DELETE` is not carried: it is a key in the other
//! place only.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashSet};

use smugglr_core::change::op;
use smugglr_core::plan::{Hashes, Plan, Side, SyncMode, Write, not_read_back};
use smugglr_core::record::{self, NO_STEERING_VALUE, Record, Refused};
use smugglr_core::steering::further_on;
use smugglr_core::weight::DEFAULT_MAX_VALUE;
use smugglr_place::{Place, Table};

use super::last_sync::{self, Cursors, trusted};
use super::{
    CHUNK, Error, Options, Wrote, changes, cut_off, ignore, key_of, limit, parents_first,
    read_hashes, shape, store, would_carry,
};

type Key = Vec<String>;

/// Syncs `source` and `target` once on the 2jz-gte engine.
#[allow(clippy::too_many_lines)] // One run, top to bottom, as the operator locked it.
pub(crate) fn sync(
    source: &mut dyn Place,
    target: &mut dyn Place,
    options: &Options,
) -> Result<Record, Error> {
    let ignore = ignore(source, target, options);
    let (every, mut ignored) = ignore.split(source.tables()?, |table| &table.name);
    let (theirs_every, ignored_there) = ignore.split(target.tables()?, |table| &table.name);
    ignored.extend(ignored_there);
    let store = store(options)?;
    let pair = last_sync::pair(source.address(), target.address());
    let kept = last_sync::read(&*store, &pair)?;
    if let Some(mismatch) = shape::check(source.address(), target.address(), &every, &theirs_every)?
    {
        return Ok(Record::shape_mismatch(mismatch, ignored, kept.is_empty()));
    }
    let named = |table: &Table| options.tables.is_empty() || options.tables.contains(&table.name);
    let mut plans = Vec::new();
    // What the run leaves in the config, once done, and what it takes out
    // before it writes a row.
    let mut tops = Cursors::new();
    let mut untrue = Cursors::new();
    let mut read_whole = BTreeMap::new();
    for table in every.into_iter().filter(named) {
        if !theirs_every.iter().any(|other| other.name == table.name) {
            continue;
        }
        let columns: Vec<String> = options
            .steering
            .column(&table.name)
            .into_iter()
            .flat_map(|named| named.split(','))
            .map(str::trim)
            .filter(|column| table.columns.iter().any(|c| c == column))
            .map(str::to_owned)
            .collect();
        let held = kept.get(&table.name);
        let cursor = held
            .and_then(Option::as_deref)
            .filter(|cursor| !columns.is_empty() && trusted(cursor));
        let Read {
            here,
            there,
            top,
            valueless,
        } = read(&table, &columns, cursor, source, target)?;
        if valueless {
            read_whole.insert(table.name.clone(), NO_STEERING_VALUE.to_owned());
        }
        if let Some(top) = top.filter(|top| !valueless && trusted(top)) {
            tops.insert(table.name.clone(), Some(top));
        } else if held.is_some() && !columns.is_empty() && (valueless || cursor.is_none()) {
            untrue.insert(table.name.clone(), None);
        }
        let planned = classify(
            &table,
            &columns,
            &here,
            &there,
            options.sync_mode,
            source,
            target,
        )?;
        plans.push((table, Hashes::new(), planned));
    }
    // Any mismatch is a halt: nothing is written anywhere.
    let halted = plans
        .iter()
        .any(|(_, _, planned)| matches!(planned, Plan::Stop { .. }));
    let dry = options.dryrun || halted;
    let max_value = options.max_value.unwrap_or(DEFAULT_MAX_VALUE);
    if dry {
        let mut done = BTreeMap::new();
        let mut would = Wrote::new(max_value);
        for (table, _, planned) in &plans {
            done.insert(table.name.clone(), record::table(planned, dry));
            // A dry run names what it would refuse for its value, as b48's
            // does.
            if options.dryrun
                && let Plan::Move { writes, .. } = planned
            {
                would_carry(table, source, target, writes, &mut would)?;
            }
        }
        // A halt is no preview: the run stopped, and a table it would have
        // written is named as what would move, since nothing did
        // (FR-SMUGGLR-060).
        let mut record = Record::new(done, ignored, options.dryrun, None);
        record.refused = would.refused;
        record.read_whole = read_whole;
        if !options.dryrun {
            last_sync::keep(&*store, &pair, &untrue)?;
        }
        return Ok(record);
    }
    last_sync::keep(&*store, &pair, &untrue)?;
    let mut done = BTreeMap::new();
    let mut carried = Carried::default();
    let mut unmatched = false;
    for (table, _, planned) in parents_first(plans, &[], &mut *source, &mut *target)?.plans {
        let writes = match planned {
            Plan::Move { writes, .. } => writes,
            Plan::Stop { .. } => Vec::new(),
        };
        let (to_target, to_source): (Vec<Write>, Vec<Write>) = writes
            .into_iter()
            .partition(|write| write.side == Side::Target);
        let run = carry(&table, source, target, &to_target, max_value, &mut carried)
            .and_then(|()| carry(&table, target, source, &to_source, max_value, &mut carried));
        let made = std::mem::take(&mut carried.made);
        if let Err(cause) = run {
            if !carried.begun {
                return Err(cause);
            }
            // Once a write is sent a row may have been written: as on b48,
            // the record keeps the tables finished and stops the one being
            // written, naming the rows it wrote (FR-SMUGGLR-060).
            let keys = made.into_iter().map(|write| write.key).collect();
            done.insert(table.name.clone(), record::lost(keys, &cause.to_string()));
            let mut record = Record::new(done, ignored, false, None);
            record.refused = carried.refused;
            record.read_whole = read_whole;
            return Err(cut_off(record, cause));
        }
        let unread = std::mem::take(&mut carried.unread);
        let entry = if unread.is_empty() {
            record::table(
                &Plan::Move {
                    writes: made,
                    memory: Hashes::new(),
                },
                false,
            )
        } else {
            unmatched = true;
            record::not_read_back(unread)
        };
        done.insert(table.name.clone(), entry);
    }
    let mut record = Record::new(done, ignored, false, None);
    record.refused = carried.refused;
    record.read_whole = read_whole;
    // The cursor moves only after a run whose every row read back as written.
    if !unmatched && let Err(err) = last_sync::keep(&*store, &pair, &tops) {
        return Err(if record.wrote() {
            cut_off(record, err)
        } else {
            err
        });
    }
    Ok(record)
}

/// What a run read of one table.
struct Read {
    /// The source's hashes.
    here: Hashes,
    /// The target's.
    there: Hashes,
    /// The furthest value either place holds.
    top: Option<String>,
    /// A row in either place has a value in none of the steering columns.
    valueless: bool,
}

/// Each place's hashes for the table, and the cursor a done run leaves: the
/// furthest value either place holds. With a cursor, only the rows at or past
/// it in either place are read, each looked up by key in the other, and the
/// furthest value is the furthest among them, so the table is read once. The
/// same statement returns any row the cursor says nothing of, one with no
/// steering value or with another form of timestamp; such a table is then
/// read whole, as one without a cursor is. There the furthest value is asked
/// for before any row is read, so a row written during the run is at or past
/// the cursor the run leaves.
fn read(
    table: &Table,
    columns: &[String],
    cursor: Option<&str>,
    source: &mut dyn Place,
    target: &mut dyn Place,
) -> Result<Read, Error> {
    let mut valueless = false;
    if let Some(cursor) = cursor {
        let (mut here, mut there) = (Hashes::new(), Hashes::new());
        let mut top = cursor.to_owned();
        let mut behind = false;
        let mut take = |rows: Vec<(Key, [u8; 16], String)>, hashes: &mut Hashes| {
            for (key, hash, furthest) in rows {
                valueless |= furthest == "NULL";
                behind |= further_on(&furthest, cursor) == Ordering::Less;
                if further_on(&furthest, &top) == Ordering::Greater {
                    top = furthest;
                }
                hashes.insert(key, hash);
            }
        };
        take(source.hashes_from(table, columns, cursor)?, &mut here);
        take(target.hashes_from(table, columns, cursor)?, &mut there);
        if !behind {
            let absent = |from: &Hashes, of: &Hashes| -> Vec<Key> {
                from.keys()
                    .filter(|key| !of.contains_key(*key))
                    .cloned()
                    .collect()
            };
            let (ask_target, ask_source) = (absent(&here, &there), absent(&there, &here));
            there.extend(read_hashes(table, target, &ask_target)?);
            here.extend(read_hashes(table, source, &ask_source)?);
            return Ok(Read {
                here,
                there,
                top: Some(top),
                valueless,
            });
        }
    }
    let mut top = None;
    if !columns.is_empty() {
        let (ours, lacking) = source.furthest(table, columns)?;
        let (theirs, lacking_too) = target.furthest(table, columns)?;
        valueless |= lacking || lacking_too;
        top = [ours, theirs]
            .into_iter()
            .flatten()
            .max_by(|a, b| further_on(a, b));
    }
    Ok(Read {
        here: source.hashes(table)?.into_iter().collect(),
        there: target.hashes(table)?.into_iter().collect(),
        top,
        valueless,
    })
}

/// What the run does to the table: the engine's groups, as writes.
fn classify(
    table: &Table,
    columns: &[String],
    here: &Hashes,
    there: &Hashes,
    mode: SyncMode,
    source: &mut dyn Place,
    target: &mut dyn Place,
) -> Result<Plan, Error> {
    let differing: Vec<Key> = here
        .iter()
        .filter(|(key, hash)| there.get(*key).is_some_and(|other| other != *hash))
        .map(|(key, _)| key.clone())
        .collect();
    let stamps = if columns.is_empty() || differing.is_empty() {
        None
    } else {
        Some((
            stamps(table, source, &differing, columns)?,
            stamps(table, target, &differing, columns)?,
        ))
    };
    let write = |side, key: &Key, from, to, overwrite| Write {
        side,
        op: op(from, to),
        key: key.clone(),
        from,
        to,
        overwrite,
    };
    let (mut writes, mut conflicts) = (Vec::new(), Vec::new());
    let keys: BTreeSet<&Key> = here.keys().chain(there.keys()).collect();
    for key in keys {
        let (h, t) = (here.get(key).copied(), there.get(key).copied());
        match (h, t) {
            (Some(_), None) => writes.push(write(Side::Target, key, None, h, false)),
            (None, Some(_)) => writes.push(write(Side::Source, key, None, t, false)),
            (Some(a), Some(b)) if a != b => {
                let order = stamps
                    .as_ref()
                    .and_then(|(ours, theirs)| Some(further_on(ours.get(key)?, theirs.get(key)?)));
                match (order, mode) {
                    (Some(Ordering::Greater), _) => {
                        writes.push(write(Side::Target, key, t, h, false));
                    }
                    (Some(Ordering::Less), _) => {
                        writes.push(write(Side::Source, key, h, t, false));
                    }
                    (_, SyncMode::Source) => writes.push(write(Side::Target, key, t, h, true)),
                    (_, SyncMode::Target) => writes.push(write(Side::Source, key, h, t, true)),
                    (_, SyncMode::Stop | SyncMode::Last) => conflicts.push(key.clone()),
                }
            }
            _ => {}
        }
    }
    Ok(if conflicts.is_empty() {
        Plan::Move {
            writes,
            memory: Hashes::new(),
        }
    } else {
        Plan::Stop { rows: conflicts }
    })
}

/// How far on each row `keys` names is: the furthest of its `columns`, as
/// `quote()` text, a NULL one passed over. A row with none is left out.
fn stamps(
    table: &Table,
    place: &mut dyn Place,
    keys: &[Key],
    columns: &[String],
) -> Result<BTreeMap<Key, String>, Error> {
    let at: Vec<usize> = columns
        .iter()
        .filter_map(|column| table.columns.iter().position(|c| c == column))
        .collect();
    let mut found = BTreeMap::new();
    for keys in keys.chunks(CHUNK) {
        for row in place.rows(table, keys)? {
            let furthest = at
                .iter()
                .filter_map(|i| row.get(*i))
                .filter(|value| value.as_str() != "NULL")
                .max_by(|a, b| further_on(a, b));
            if let (Some(key), Some(value)) = (key_of(table, &row), furthest) {
                found.insert(key, value.clone());
            }
        }
    }
    Ok(found)
}

/// What a run has carried so far, kept as it goes so a run that cannot go
/// on can say what it wrote.
#[derive(Debug, Default)]
struct Carried {
    /// A write was sent: from here on a row may have been written, even when
    /// no write has answered yet.
    begun: bool,
    /// The writes the place answered as made in the table being written.
    made: Vec<Write>,
    /// The keys of the rows in that table that did not read back as written.
    unread: Vec<Key>,
    /// The rows not moved for a value over the value limit.
    refused: Vec<Refused>,
}

/// Writes `writes` in `to` with `from`'s copy of each row and reads back
/// every row written, noting in `carried` each write made, each row that
/// did not read back as written, and each row refused for its value.
fn carry(
    table: &Table,
    from: &mut dyn Place,
    to: &mut dyn Place,
    writes: &[Write],
    max_value: u64,
    carried: &mut Carried,
) -> Result<(), Error> {
    for writes in writes.chunks(CHUNK) {
        let (limit, place) = limit(from, to, max_value);
        let place = place.to_owned();
        let (changes, refused) = changes(table, from, writes, (limit, &place))?;
        carried.refused.extend(refused);
        carried.begun |= !changes.is_empty();
        let made = to.write(table, &changes)?;
        let made_keys: HashSet<&Key> = made.iter().collect();
        let start = carried.made.len();
        carried.made.extend(
            writes
                .iter()
                .filter(|write| made_keys.contains(&write.key))
                .cloned(),
        );
        let read_back = read_hashes(table, to, &made)?;
        carried
            .unread
            .extend(not_read_back(&carried.made[start..], &read_back));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use rusqlite::Connection;
    use smugglr_core::change::Change;
    use smugglr_core::record::{NO_STEERING_VALUE, Record, Table as Entry};
    use smugglr_core::steering::Steering;
    use smugglr_memory::{Error as MemoryError, Files, Store};
    use smugglr_place::{Error as PlaceError, Key, LocalFile, Place, Table};

    use super::super::{Engine, Error, Options, sync};

    /// A target that drops its connection once it has answered `writes`
    /// writes: every later call fails, the read-back of the last write
    /// among them.
    #[derive(Debug)]
    struct Dropping {
        file: LocalFile,
        writes: usize,
    }

    impl Dropping {
        fn answer(&self) -> Result<(), PlaceError> {
            if self.writes == 0 {
                Err(PlaceError::Adapter("the connection dropped".to_owned()))
            } else {
                Ok(())
            }
        }
    }

    impl Place for Dropping {
        fn address(&self) -> &str {
            self.file.address()
        }
        fn value_limit(&self) -> u64 {
            self.file.value_limit()
        }
        fn tables(&mut self) -> Result<Vec<Table>, PlaceError> {
            self.answer()?;
            self.file.tables()
        }
        fn hashes(&mut self, table: &Table) -> Result<Vec<(Key, [u8; 16])>, PlaceError> {
            self.answer()?;
            self.file.hashes(table)
        }
        fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, PlaceError> {
            self.answer()?;
            self.file.rows(table, keys)
        }
        fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, PlaceError> {
            self.answer()?;
            self.writes -= 1;
            self.file.write(table, changes)
        }
    }

    /// A file that keeps every question it is asked about rows.
    #[derive(Debug)]
    struct Asked {
        file: LocalFile,
        asked: Vec<String>,
    }

    impl Place for Asked {
        fn address(&self) -> &str {
            self.file.address()
        }
        fn tables(&mut self) -> Result<Vec<Table>, PlaceError> {
            self.file.tables()
        }
        fn hashes(&mut self, table: &Table) -> Result<Vec<(Key, [u8; 16])>, PlaceError> {
            self.asked.push(format!("every row of {}", table.name));
            self.file.hashes(table)
        }
        fn select(&mut self, sql: &str, params: &[String]) -> Result<Vec<Vec<String>>, PlaceError> {
            self.asked.push(sql.to_owned());
            self.file.select(sql, params)
        }
        fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, PlaceError> {
            self.asked.push(format!("{} rows by key", keys.len()));
            self.file.rows(table, keys)
        }
        fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, PlaceError> {
            self.file.write(table, changes)
        }
    }

    /// One pair of files, each table `notes (id, body, at)`, and its config.
    struct Pair {
        folder: PathBuf,
        source: Asked,
        target: Asked,
    }

    impl Pair {
        /// `column` is `at`'s type, `rows` what both files hold.
        fn new(name: &str, column: &str, rows: &str) -> Result<Self, Box<dyn std::error::Error>> {
            let folder =
                std::env::temp_dir().join(format!("smugglr-pair-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&folder);
            std::fs::create_dir_all(folder.join("config"))?;
            let open = |file: &str| -> Result<Asked, Box<dyn std::error::Error>> {
                Connection::open(folder.join(file))?.execute_batch(&format!(
                    "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT, at {column}); \
                     INSERT INTO notes VALUES {rows};"
                ))?;
                Ok(Asked {
                    file: LocalFile::open(folder.join(file))?,
                    asked: Vec::new(),
                })
            };
            let (source, target) = (open("source.db")?, open("target.db")?);
            Ok(Self {
                folder,
                source,
                target,
            })
        }

        fn run(&mut self, dryrun: bool) -> Result<Record, Error> {
            self.source.asked.clear();
            self.target.asked.clear();
            let options = Options {
                config_dir: Some(self.folder.join("config")),
                engine: Engine::TwoJzGte,
                steering: steering("at"),
                dryrun,
                ..Options::default()
            };
            sync(&mut self.source, &mut self.target, &options)
        }

        fn sql(&self, file: &str, sql: &str) -> rusqlite::Result<()> {
            Connection::open(self.folder.join(file))?.execute_batch(sql)
        }

        /// The lines the config holds under the pair's heading.
        fn kept(&self) -> String {
            std::fs::read_to_string(self.folder.join("config/config.toml"))
                .unwrap_or_default()
                .split_once('\n')
                .map_or_else(String::new, |(_, lines)| lines.to_owned())
        }

        /// Writes `line` as the only one under the pair's heading.
        fn keep(&self, line: &str) -> std::io::Result<()> {
            let config = self.folder.join("config/config.toml");
            let text = std::fs::read_to_string(&config)?;
            let heading = text.lines().next().unwrap_or_default();
            std::fs::write(&config, format!("{heading}\n{line}\n"))
        }

        fn alike(&self) -> Result<bool, Box<dyn std::error::Error>> {
            Ok(held(&self.folder.join("source.db"), "notes")?
                == held(&self.folder.join("target.db"), "notes")?)
        }
    }

    impl Drop for Pair {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.folder);
        }
    }

    fn steering(column: &str) -> Steering {
        Steering {
            all: Some(column.to_owned()),
            ..Steering::default()
        }
    }

    const STAMPED: &str = "('n1', 'one', 1700000001), ('n2', 'two', 1700000002)";

    /// With a cursor held and every row stamped, each place is asked one
    /// question for the table, and the furthest value comes from its answer
    /// (criterion 01a233fe-6387-74ab-aa74-f4f6dbe66088).
    #[test]
    fn a_table_is_read_once_in_each_place_with_a_cursor() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut pair = Pair::new("once", "INTEGER", STAMPED)?;
        pair.run(false)?;
        assert_eq!(pair.kept(), "notes = 1700000002\n");
        pair.run(false)?;
        for place in [&pair.source, &pair.target] {
            assert_eq!(place.asked.len(), 1, "{:?}", place.asked);
            assert!(place.asked[0].contains(">= ?1"), "{:?}", place.asked);
        }
        // Rows changed alike in both places move the cursor by that one read.
        for file in ["source.db", "target.db"] {
            pair.sql(file, "UPDATE notes SET at = 1700000009 WHERE id = 'n1'")?;
        }
        pair.run(false)?;
        assert_eq!((pair.source.asked.len(), pair.target.asked.len()), (1, 1));
        assert_eq!(pair.kept(), "notes = 1700000009\n");
        // A new row costs the other place a look by its key, and its
        // read-back.
        pair.sql(
            "source.db",
            "INSERT INTO notes VALUES ('n3', 'three', 1700000010)",
        )?;
        pair.run(false)?;
        assert_eq!(pair.target.asked[1..], ["1 rows by key", "1 rows by key"]);
        assert_eq!(pair.source.asked[1..], ["1 rows by key"]);
        assert!(pair.alike()?);
        Ok(())
    }

    /// A row that lost its stamp stops the run, and the table's cursor goes
    /// even so: stamped again behind it, the row is still found.
    #[test]
    fn a_halted_run_keeps_no_cursor_for_a_table_with_a_row_without_a_value()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut pair = Pair::new("halted", "INTEGER", STAMPED)?;
        pair.run(false)?;
        pair.sql(
            "source.db",
            "UPDATE notes SET body = 'edited', at = NULL WHERE id = 'n1'",
        )?;
        let preview = pair.run(true)?;
        assert_eq!(preview.read_whole.len(), 1, "{preview:?}");
        assert_eq!(pair.kept(), "notes = 1700000002\n");
        let halted = pair.run(false)?;
        assert!(matches!(halted.tables["notes"], Entry::Stopped { .. }));
        assert_eq!(halted.read_whole["notes"], NO_STEERING_VALUE);
        assert_eq!(pair.kept(), "");
        pair.sql(
            "source.db",
            "UPDATE notes SET at = 1700000001 WHERE id = 'n1'",
        )?;
        let again = pair.run(false)?;
        assert!(matches!(again.tables["notes"], Entry::Stopped { .. }));
        Ok(())
    }

    /// On a first sync too, with no cursor to ask from.
    #[test]
    fn a_first_sync_keeps_no_cursor_for_a_table_with_a_row_without_a_value()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut pair = Pair::new("first", "INTEGER", STAMPED)?;
        pair.sql(
            "target.db",
            "INSERT INTO notes VALUES ('n3', 'three', NULL)",
        )?;
        let record = pair.run(false)?;
        assert_eq!(record.read_whole["notes"], NO_STEERING_VALUE);
        assert_eq!(pair.kept(), "");
        assert!(pair.alike()?);
        Ok(())
    }

    /// A `last_sync` that is text over a column of numbers, a number over
    /// one of text, or milliseconds over one of seconds hides no row, and
    /// the run puts the column's own form back.
    #[test]
    fn a_cursor_in_another_form_than_the_column_hides_no_row()
    -> Result<(), Box<dyn std::error::Error>> {
        let text = "('n1', 'one', '2026-01-01 10:00:00'), ('n2', 'two', '2026-01-02 10:00:00')";
        for (name, column, rows, line, new, top) in [
            (
                "int-text",
                "INTEGER",
                STAMPED,
                "\"2026-01-01\"",
                "1700000003",
                "1700000003",
            ),
            (
                "int-ms",
                "INTEGER",
                STAMPED,
                "1700000000000",
                "1700000003",
                "1700000003",
            ),
            (
                "text-int",
                "TEXT",
                text,
                "3",
                "'2026-01-03 10:00:00'",
                "\"2026-01-03 10:00:00\"",
            ),
        ] {
            let mut pair = Pair::new(name, column, rows)?;
            pair.run(false)?;
            pair.keep(&format!("notes = {line}"))?;
            pair.sql(
                "target.db",
                &format!("INSERT INTO notes VALUES ('n3', 'three', {new})"),
            )?;
            let record = pair.run(false)?;
            assert!(pair.alike()?, "{name}: {record:?}");
            assert!(record.read_whole.is_empty(), "{name}: {record:?}");
            assert_eq!(pair.kept(), format!("notes = {top}\n"), "{name}");
        }
        Ok(())
    }

    /// TOML's own date does not say how the column writes one, a space or a
    /// `T`, so it is no cursor: a later row of that day is still found.
    #[test]
    fn a_date_set_back_without_quotes_hides_no_row() -> Result<(), Box<dyn std::error::Error>> {
        let rows = "('n1', 'one', '2026-12-21 09:00:00'), ('n2', 'two', '2026-12-22 09:00:00')";
        for (i, line) in ["2026-12-21 10:00:00", "2026-12-21T10:00:00Z", "2026-12-21"]
            .iter()
            .enumerate()
        {
            let mut pair = Pair::new(&format!("bare-{i}"), "TEXT", rows)?;
            pair.run(false)?;
            pair.keep(&format!("notes = {line}"))?;
            pair.sql(
                "source.db",
                "INSERT INTO notes VALUES ('n3', 'three', '2026-12-21 12:00:00')",
            )?;
            pair.run(false)?;
            assert!(pair.alike()?, "{line}");
            assert_eq!(pair.kept(), "notes = \"2026-12-22 09:00:00\"\n");
        }
        Ok(())
    }

    /// Seconds with a fraction, as many a program stamps a row: kept as
    /// `quote()` gives them, whatever digits those are.
    #[test]
    fn a_real_cursor_is_kept_and_read_back() -> Result<(), Box<dyn std::error::Error>> {
        for (i, at) in ["1700000001.1", "1700000001.8518519", "1700000000.4938271"]
            .iter()
            .enumerate()
        {
            let rows = format!("('n1', 'one', 1700000000.5), ('n2', 'two', {at})");
            let mut pair = Pair::new(&format!("real-{i}"), "REAL", &rows)?;
            pair.run(false)?;
            let kept = pair.kept();
            assert!(kept.starts_with("notes = 1"), "{kept}");
            pair.run(false)?;
            assert_eq!((pair.source.asked.len(), pair.target.asked.len()), (1, 1));
            assert_eq!(pair.kept(), kept);
        }
        Ok(())
    }

    /// A `last_sync` later than now goes, even when the table's furthest
    /// value cannot take its place; one the table still agrees with stays.
    #[test]
    fn no_cursor_later_than_now_is_kept() -> Result<(), Box<dyn std::error::Error>> {
        let mut pair = Pair::new("future", "INTEGER", STAMPED)?;
        pair.run(false)?;
        pair.sql(
            "source.db",
            "INSERT INTO notes VALUES ('n3', 'three', 253402300799)",
        )?;
        pair.run(false)?;
        assert_eq!(pair.kept(), "notes = 1700000002\n");
        pair.keep("notes = 253402300799")?;
        pair.run(false)?;
        assert_eq!(pair.kept(), "");
        assert!(pair.alike()?);
        Ok(())
    }

    /// A store that cannot replace a file, so the cursor is never kept.
    #[derive(Debug)]
    struct NoCursor(Files);

    impl Store for NoCursor {
        fn read(&self, path: &str) -> Result<Option<String>, MemoryError> {
            self.0.read(path)
        }
        fn replace(&self, _: &str, _: &str) -> Result<(), MemoryError> {
            Err(MemoryError::Store("the disk is full".to_owned()))
        }
        fn append(&self, path: &str, text: &str) -> Result<(), MemoryError> {
            self.0.append(path, text)
        }
        fn remove(&self, path: &str) -> Result<(), MemoryError> {
            self.0.remove(path)
        }
    }

    /// A fresh folder holding a source with rows in `a` and `b` and an
    /// empty target of the same shape.
    fn folder(name: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let folder =
            std::env::temp_dir().join(format!("smugglr-2jz-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder)?;
        let shape = "CREATE TABLE a (id TEXT PRIMARY KEY); CREATE TABLE b (id TEXT PRIMARY KEY);";
        Connection::open(folder.join("source.db"))?.execute_batch(&format!(
            "{shape} INSERT INTO a VALUES ('a1'), ('a2'); INSERT INTO b VALUES ('b1');"
        ))?;
        Connection::open(folder.join("target.db"))?.execute_batch(shape)?;
        Ok(folder)
    }

    fn held(path: &Path, table: &str) -> Result<Vec<Vec<String>>, Box<dyn std::error::Error>> {
        Ok(Connection::open(path)?
            .prepare(&format!("SELECT quote(id) FROM {table} ORDER BY id"))?
            .query_map([], |row| Ok(vec![row.get::<_, String>(0)?]))?
            .collect::<Result<_, _>>()?)
    }

    /// A run that loses its target after writing keeps the table it finished
    /// and stops the one it was writing, naming the rows it wrote there
    /// (FR-SMUGGLR-060, #703).
    #[test]
    fn a_run_that_wrote_then_lost_its_target_names_what_it_wrote()
    -> Result<(), Box<dyn std::error::Error>> {
        let folder = folder("lost")?;
        let mut source = LocalFile::open(folder.join("source.db"))?;
        let mut target = Dropping {
            file: LocalFile::open(folder.join("target.db"))?,
            writes: 2,
        };
        let options = Options {
            config_dir: Some(folder.join("config")),
            engine: Engine::TwoJzGte,
            ..Options::default()
        };
        let run = sync(&mut source, &mut target, &options);
        let Err(Error::CutOff { record, cause }) = run else {
            return Err(format!("{run:?}").into());
        };
        assert!(cause.to_string().contains("dropped"), "{cause}");
        assert!(
            matches!(&record.tables["a"], Entry::Moved(moves) if moves.to_target == 2),
            "{record:?}"
        );
        let Entry::Stopped { rows, .. } = &record.tables["b"] else {
            return Err(format!("{record:?}").into());
        };
        let named: Vec<Vec<String>> = rows.iter().map(|key| key.0.clone()).collect();
        drop((source, target));
        assert_eq!(named, held(&folder.join("target.db"), "b")?);
        assert_eq!(named, [["'b1'"]]);
        let _ = std::fs::remove_dir_all(&folder);
        Ok(())
    }

    /// A run that wrote and then cannot keep its cursor is not done, and its
    /// record says what it wrote (FR-SMUGGLR-060, #703).
    #[test]
    fn a_run_that_wrote_then_could_not_keep_its_cursor_says_what_it_wrote()
    -> Result<(), Box<dyn std::error::Error>> {
        let folder = folder("cursor")?;
        for place in ["source.db", "target.db"] {
            Connection::open(folder.join(place))?
                .execute_batch("ALTER TABLE a ADD COLUMN at INTEGER; UPDATE a SET at = 1")?;
        }
        let mut source = LocalFile::open(folder.join("source.db"))?;
        let mut target = LocalFile::open(folder.join("target.db"))?;
        let options = Options {
            memory: Some(Arc::new(NoCursor(Files::new(folder.join("config"))))),
            engine: Engine::TwoJzGte,
            steering: steering("at"),
            ..Options::default()
        };
        let run = sync(&mut source, &mut target, &options);
        let Err(Error::CutOff { record, .. }) = run else {
            return Err(format!("{run:?}").into());
        };
        assert!(record.wrote(), "{record:?}");
        assert!(matches!(&record.tables["b"], Entry::Moved(_)), "{record:?}");
        drop((source, target));
        let _ = std::fs::remove_dir_all(&folder);
        Ok(())
    }
}
