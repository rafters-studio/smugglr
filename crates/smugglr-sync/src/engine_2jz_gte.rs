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
//! The one thing kept between runs is a cursor per table: the furthest
//! steering value either place held when the last done run began. With it, a
//! run asks each place only for the rows at or past the cursor and looks each
//! one up by key in the other place. Without it the run reads every row's
//! hash. Every place is asked the same statements and the engine does the
//! hashing, so no kind of place is better served than another. A lost cursor
//! costs one full read and never a wrong answer.
//!
//! A delete is data by default: a row the person marks, in a column of their
//! own, is an edit and travels as one. The steering setting may name several
//! columns, comma separated (`updated_at,deleted_at`); a row is as far on as
//! the furthest of them, so a row marked and not otherwise moved is found.
//! A row removed with `DELETE` is not carried: it is a key in the other
//! place only.
//!
//! Delete hunting is off unless turned on (`hunt_deletes = true` in the
//! config). With it, once new and changed rows are synced, each
//! table is counted in both places. Unequal counts mean a row is missing, and
//! only then are the keys compared. What happens to a row one place lacks
//! follows `--sync-mode`: `source` makes the target match the source,
//! `target` the reverse, and `stop` or `last` names the rows and removes
//! nothing. A row at or past the run's cursor is new, not missing, and is
//! left for the next run.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;

use smugglr_core::change::op;
use smugglr_core::hex::hex;
use smugglr_core::plan::{Hashes, Plan, Side, SyncMode, Write, not_read_back};
use smugglr_core::record::{self, Record};
use smugglr_core::row_hash::row_hash;
use smugglr_core::steering::further_on;
use smugglr_core::weight::DEFAULT_MAX_VALUE;
use smugglr_memory::{Files, Store};
use smugglr_place::{Place, Table};

use super::{
    CHUNK, Error, Options, changes, ignore, key_of, limit, parents_first, read_hashes, shape,
};

type Key = Vec<String>;

/// The file, in the pair's folder, that holds each table's cursor.
const CURSORS: &str = "cursors";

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
    let store: Arc<dyn Store> = match (&options.memory, &options.config_dir) {
        (Some(store), _) => Arc::clone(store),
        (None, Some(dir)) => Arc::new(Files::new(dir)),
        (None, None) => Arc::new(Files::new(
            smugglr_memory::config_dir().ok_or(Error::NoConfigDir)?,
        )),
    };
    let path = format!("{}/{CURSORS}", pair(source.address(), target.address()));
    let kept = store.read(&path)?;
    if let Some(mismatch) = shape::check(source.address(), target.address(), &every, &theirs_every)?
    {
        return Ok(Record::shape_mismatch(mismatch, ignored, kept.is_none()));
    }
    let mut cursors: BTreeMap<String, String> = kept
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .map(|(table, value)| (table.to_owned(), value.to_owned()))
        .collect();
    let named = |table: &Table| options.tables.is_empty() || options.tables.contains(&table.name);
    let mut plans = Vec::new();
    let mut tops = BTreeMap::new();
    let mut steered: BTreeMap<String, Vec<String>> = BTreeMap::new();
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
        let cursor = cursors.get(&table.name).cloned();
        let (here, there, top) = read(&table, &columns, cursor.as_deref(), source, target)?;
        if let Some(top) = top {
            tops.insert(table.name.clone(), top);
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
        steered.insert(table.name.clone(), columns);
        plans.push((table, Hashes::new(), planned));
    }
    // Any mismatch is a halt: nothing is written anywhere.
    let halted = plans
        .iter()
        .any(|(_, _, planned)| matches!(planned, Plan::Stop { .. }));
    let dry = options.dryrun || halted;
    let mut done = BTreeMap::new();
    for (table, _, planned) in &plans {
        done.insert(table.name.clone(), record::table(planned, dry));
    }
    if dry {
        // A halt is no preview: the run stopped, and a table it would have
        // written is named as what would move, since nothing did
        // (FR-SMUGGLR-060).
        return Ok(Record::new(done, ignored, options.dryrun, None));
    }
    let max_value = options.max_value.unwrap_or(DEFAULT_MAX_VALUE);
    let mut made: BTreeMap<String, Vec<Write>> = BTreeMap::new();
    let mut mismatched: BTreeMap<String, Vec<Key>> = BTreeMap::new();
    let mut order = Vec::new();
    for (table, _, planned) in parents_first(plans, &mut *source, &mut *target)? {
        if let Plan::Move { writes, .. } = planned {
            let (to_target, to_source): (Vec<Write>, Vec<Write>) = writes
                .into_iter()
                .partition(|write| write.side == Side::Target);
            let (wrote, unread) =
                carry_both(&table, source, target, &to_target, &to_source, max_value)?;
            made.entry(table.name.clone()).or_default().extend(wrote);
            mismatched
                .entry(table.name.clone())
                .or_default()
                .extend(unread);
        }
        order.push(table);
    }
    // New and changed rows are in step; now, when asked, the rows a place
    // lacks. Removals go children first, copies parents first.
    let mut stopped: BTreeMap<String, Vec<Key>> = BTreeMap::new();
    if options.hunt_deletes {
        let mut found = Vec::new();
        for table in &order {
            let columns = steered.get(&table.name).map_or(&[][..], Vec::as_slice);
            let top = tops.get(&table.name).map(String::as_str);
            let missing = hunt(table, columns, top, options.sync_mode, source, target)?;
            match missing {
                Missing::None => {}
                Missing::Stop(rows) => drop(stopped.insert(table.name.clone(), rows)),
                Missing::Writes(writes) => found.push((table, writes)),
            }
        }
        for removing in [true, false] {
            let tables: Vec<&(&Table, Vec<Write>)> = if removing {
                found.iter().rev().collect()
            } else {
                found.iter().collect()
            };
            for (table, writes) in tables {
                let wanted = |side| -> Vec<Write> {
                    writes
                        .iter()
                        .filter(|w| w.side == side && (w.to.is_none() == removing))
                        .cloned()
                        .collect()
                };
                let (wrote, unread) = carry_both(
                    table,
                    source,
                    target,
                    &wanted(Side::Target),
                    &wanted(Side::Source),
                    max_value,
                )?;
                made.entry(table.name.clone()).or_default().extend(wrote);
                mismatched
                    .entry(table.name.clone())
                    .or_default()
                    .extend(unread);
            }
        }
    }
    let mut unmatched = false;
    for table in &order {
        let moved = Plan::Move {
            writes: made.remove(&table.name).unwrap_or_default(),
            memory: Hashes::new(),
        };
        done.insert(table.name.clone(), record::table(&moved, false));
        if let Some(rows) = stopped.remove(&table.name) {
            done.insert(
                table.name.clone(),
                record::table(&Plan::Stop { rows }, false),
            );
        }
        let unread = mismatched.remove(&table.name).unwrap_or_default();
        if !unread.is_empty() {
            unmatched = true;
            done.insert(table.name.clone(), record::not_read_back(unread));
        }
    }
    // The cursor moves only after a run whose every row read back as written.
    if !unmatched {
        cursors.extend(tops);
        let text = cursors
            .iter()
            .fold(String::new(), |mut text, (table, value)| {
                let _ = writeln!(text, "{table}\t{value}");
                text
            });
        store.replace(&path, &text)?;
    }
    Ok(Record::new(done, ignored, false, None))
}

/// What a hunt finds for one table.
enum Missing {
    /// The places hold the same keys.
    None,
    /// Rows one place lacks, and the rule removes nothing: their keys.
    Stop(Vec<Key>),
    /// Rows one place lacks, and what the rule does about each.
    Writes(Vec<Write>),
}

/// Counts the table in both places and, when the counts differ, compares
/// their keys. A key one place lacks whose row is at
/// or past `top` is new and left out. The rest follow `mode`.
fn hunt(
    table: &Table,
    columns: &[String],
    top: Option<&str>,
    mode: SyncMode,
    source: &mut dyn Place,
    target: &mut dyn Place,
) -> Result<Missing, Error> {
    if source.count(table)? == target.count(table)? {
        return Ok(Missing::None);
    }
    let here: BTreeSet<Key> = source.keys(table)?.into_iter().collect();
    let there: BTreeSet<Key> = target.keys(table)?.into_iter().collect();
    let old = |keys: Vec<Key>, place: &mut dyn Place| -> Result<Vec<Key>, Error> {
        let Some(top) = top.filter(|_| !columns.is_empty()) else {
            return Ok(keys);
        };
        let at = stamps(table, place, &keys, columns)?;
        Ok(keys
            .into_iter()
            .filter(|key| {
                at.get(key)
                    .is_none_or(|stamp| further_on(stamp, top) == Ordering::Less)
            })
            .collect())
    };
    let source_only = old(here.difference(&there).cloned().collect(), source)?;
    let target_only = old(there.difference(&here).cloned().collect(), target)?;
    if source_only.is_empty() && target_only.is_empty() {
        return Ok(Missing::None);
    }
    // The place that is right keeps its rows and its absences.
    let (copies, removals, side) = match mode {
        SyncMode::Source => (
            read_hashes(table, source, &source_only)?,
            read_hashes(table, target, &target_only)?,
            Side::Target,
        ),
        SyncMode::Target => (
            read_hashes(table, target, &target_only)?,
            read_hashes(table, source, &source_only)?,
            Side::Source,
        ),
        SyncMode::Stop | SyncMode::Last => {
            return Ok(Missing::Stop(
                source_only.into_iter().chain(target_only).collect(),
            ));
        }
    };
    let write = |key: Key, from, to| Write {
        side,
        op: op(from, to),
        key,
        from,
        to,
        overwrite: false,
    };
    Ok(Missing::Writes(
        copies
            .into_iter()
            .map(|(key, hash)| write(key, None, Some(hash)))
            .chain(
                removals
                    .into_iter()
                    .map(|(key, hash)| write(key, Some(hash), None)),
            )
            .collect(),
    ))
}

/// The folder of the pair of places at addresses `a` and `b`, named as
/// memory names it.
fn pair(a: &str, b: &str) -> String {
    let (first, second) = if a <= b { (a, b) } else { (b, a) };
    hex(&row_hash(&[first, second]))
}

/// Each place's hashes for the table, and the cursor a done run leaves:
/// the furthest value either place holds. With a cursor, only the rows at or
/// past it in either place are read, each looked up by key in the other, and
/// the furthest value is the furthest among them, so the table is read once.
/// Without one, the furthest value is asked for before any row is read, so a
/// row written during the run is at or past the cursor the run leaves, and
/// then every row is read.
fn read(
    table: &Table,
    columns: &[String],
    cursor: Option<&str>,
    source: &mut dyn Place,
    target: &mut dyn Place,
) -> Result<(Hashes, Hashes, Option<String>), Error> {
    if let Some(cursor) = cursor.filter(|_| !columns.is_empty()) {
        let (mut here, mut there) = (Hashes::new(), Hashes::new());
        let mut top = cursor.to_owned();
        let mut take = |rows: Vec<(Key, [u8; 16], String)>, hashes: &mut Hashes| {
            for (key, hash, furthest) in rows {
                if further_on(&furthest, &top) == Ordering::Greater {
                    top = furthest;
                }
                hashes.insert(key, hash);
            }
        };
        take(source.hashes_from(table, columns, cursor)?, &mut here);
        take(target.hashes_from(table, columns, cursor)?, &mut there);
        let absent = |from: &Hashes, of: &Hashes| -> Vec<Key> {
            from.keys()
                .filter(|key| !of.contains_key(*key))
                .cloned()
                .collect()
        };
        let (ask_target, ask_source) = (absent(&here, &there), absent(&there, &here));
        there.extend(read_hashes(table, target, &ask_target)?);
        here.extend(read_hashes(table, source, &ask_source)?);
        return Ok((here, there, Some(top)));
    }
    let top = if columns.is_empty() {
        None
    } else {
        [
            source.furthest(table, columns)?,
            target.furthest(table, columns)?,
        ]
        .into_iter()
        .flatten()
        .max_by(|a, b| further_on(a, b))
    };
    Ok((
        source.hashes(table)?.into_iter().collect(),
        target.hashes(table)?.into_iter().collect(),
        top,
    ))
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

/// [`carry`] each way: `to_target` from the source, then `to_source` from the
/// target.
fn carry_both(
    table: &Table,
    source: &mut dyn Place,
    target: &mut dyn Place,
    to_target: &[Write],
    to_source: &[Write],
    max_value: u64,
) -> Result<(Vec<Write>, Vec<Key>), Error> {
    let (mut made, mut mismatched) = carry(table, source, target, to_target, max_value)?;
    let (made_back, mismatched_back) = carry(table, target, source, to_source, max_value)?;
    made.extend(made_back);
    mismatched.extend(mismatched_back);
    Ok((made, mismatched))
}

/// Writes `writes` in `to` with `from`'s copy of each row, reads back every
/// row written, and returns the writes made and the keys of the rows that
/// did not read back as written.
fn carry(
    table: &Table,
    from: &mut dyn Place,
    to: &mut dyn Place,
    writes: &[Write],
    max_value: u64,
) -> Result<(Vec<Write>, Vec<Key>), Error> {
    let (mut made_all, mut mismatched) = (Vec::new(), Vec::new());
    for writes in writes.chunks(CHUNK) {
        let (limit, place) = limit(from, to, max_value);
        let place = place.to_owned();
        let (changes, _) = changes(table, from, writes, (limit, &place))?;
        let made = to.write(table, &changes)?;
        let made_keys: HashSet<&Key> = made.iter().collect();
        let written: Vec<Write> = writes
            .iter()
            .filter(|write| made_keys.contains(&write.key))
            .cloned()
            .collect();
        let read_back = read_hashes(table, to, &made)?;
        mismatched.extend(not_read_back(&written, &read_back));
        made_all.extend(written);
    }
    Ok((made_all, mismatched))
}
