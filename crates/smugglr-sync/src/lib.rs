//! One direct sync between two places: read each place's hashes, let the
//! engine plan each table, weigh a first sync, write, and keep the pair's
//! memory. The command line and a browser tab run this same run
//! (FR-SMUGGLR-058).

mod engine_2jz_gte;
mod last_sync;
#[cfg(test)]
mod pages;
mod shape;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use smugglr_core::change::{Change, Op};
use smugglr_core::ignore::Ignore;
use smugglr_core::plan::{
    Hashes, Plan, Side, Steered, SyncMode, Write, changed_in_both, not_read_back, plan_steered,
    recover,
};
use smugglr_core::record::{self, Record, Refused};
use smugglr_core::row_hash::row_hash;
use smugglr_core::steering::{Steering, needs_steering};
use smugglr_core::weight::{DEFAULT_MAX_VALUE, DEFAULT_MAX_WIRE, Weight, too_much};
use smugglr_memory::{Files, Memory, Store};
use smugglr_place::{ForeignKey, Place, Table};

/// How the places connect, as `--sync-type` names it.
///
/// Only direct is built; hub, multi and mesh are not yet, so they cannot be
/// named here.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SyncType {
    /// The two places, source and target, synced with each other.
    #[default]
    Direct,
}

/// Which engine a sync runs on: one for the whole sync, never one per table
/// (FR-SMUGGLR-087). When none is named, s50 runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Engine {
    /// 2jz-gte, the engine in `engine_2jz_gte`: the two places are compared
    /// and one cursor per table is kept.
    TwoJzGte,
    /// s50, the memory engine: every row read on every sync, each key's last
    /// hash kept (FR-SMUGGLR-072).
    #[default]
    S50,
}

impl Engine {
    /// The engine `name` names, as the config writes it.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "2jz-gte" => Some(Self::TwoJzGte),
            "s50" => Some(Self::S50),
            _ => None,
        }
    }
}

/// How a sync runs: the options the flags give, as `--dryrun`,
/// `--sync-mode`, `--sync-type` and `--watch` do, and the settings the
/// config gives.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// Where smugglr keeps its memory; `None` is smugglr's config directory.
    pub config_dir: Option<PathBuf>,
    /// The store memory is kept in, instead of files in `config_dir`: a
    /// browser tab's own storage.
    pub memory: Option<Arc<dyn Store>>,
    /// What happens to a row changed in both places.
    pub sync_mode: SyncMode,
    /// How the places connect.
    pub sync_type: SyncType,
    /// Show what the sync would do, and write nothing.
    pub dryrun: bool,
    /// Rerun every given interval, until stopped. One [`sync`] is one whole
    /// run; repeating belongs to the front end that reads this, as the CLI
    /// does for `--watch`.
    pub watch: Option<Duration>,
    /// The tables the run is limited to; empty is every table.
    pub tables: Vec<String>,
    /// The tables the person lists to ignore, names or patterns with `*`
    /// and `?`, beside those smugglr always ignores.
    pub ignore: Vec<String>,
    /// The most bytes a first sync moves; `None` is
    /// [`DEFAULT_MAX_WIRE`], 100 MB.
    pub max_wire: Option<u64>,
    /// The largest value a row may hold to move, below the places' own
    /// value limits; `None` is [`DEFAULT_MAX_VALUE`], 2 MB.
    pub max_value: Option<u64>,
    /// The steering columns the config names. s50 reads them only under
    /// `--sync-mode last`; 2jz-gte reads them in every mode.
    pub steering: Steering,
    /// The engine the sync runs on, as the config names it; s50 when none
    /// is named.
    pub engine: Engine,
}

/// Why a sync could not run.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A place could not be reached, read or written.
    #[error(transparent)]
    Place(#[from] smugglr_place::Error),
    /// smugglr's memory could not be read or written.
    #[error(transparent)]
    Memory(#[from] smugglr_memory::Error),
    /// A table has no primary key, or no place has a table the run is
    /// limited to; the run stops before any row is read.
    #[error("{0}")]
    Shape(String),
    /// There is no config directory to keep memory in.
    #[error("smugglr has no config directory: set XDG_CONFIG_HOME or HOME")]
    NoConfigDir,
    /// `--sync-mode last` with tables that have no steering column, each
    /// named; the run stops before any row is read or written.
    #[error("{}", needs_steering(.0))]
    NoSteering(Vec<String>),
    /// The run began writing and then could not go on: `cause` says why.
    /// `record` is the run's record: the tables it finished, and each table
    /// begun and not finished stopped, naming the rows it wrote. It is not done;
    /// memory and the journal are left as they are, and rows are
    /// idempotent, so the next run finishes it.
    #[error("{cause}")]
    CutOff {
        /// What the run did before it stopped.
        record: Box<Record>,
        /// Why it could not go on.
        cause: Box<Error>,
    },
}

/// Syncs `source` and `target` once, and returns the record of what it did:
/// the same record `smugglr sync` prints.
///
/// A stop is a record, never an error: a table stopped on a row changed in
/// both places, a shape mismatch, or a first sync too much for the wire each
/// comes back as `Ok`, the record naming it.
///
/// # Errors
/// When a place cannot be reached, read or written, or memory cannot be
/// kept; and before any row is read, when the run is named wrong (a table no
/// place has, a table without a primary key, or `--sync-mode last` without a
/// steering column). Once a journal line is written, a failure is
/// [`Error::CutOff`], carrying the run's record: each table begun and not
/// finished stopped, naming the rows it wrote.
pub fn sync(
    source: &mut dyn Place,
    target: &mut dyn Place,
    options: &Options,
) -> Result<Record, Error> {
    // The engine is a setting, in the config or a program's options, one for
    // the whole sync.
    match options.engine {
        Engine::TwoJzGte => engine_2jz_gte::sync(source, target, options),
        Engine::S50 => s50(source, target, options),
    }
}

/// [`sync`] on s50, the memory engine (FR-SMUGGLR-072).
fn s50(source: &mut dyn Place, target: &mut dyn Place, options: &Options) -> Result<Record, Error> {
    // An ignored table is set aside before anything else, so it is never
    // compared, hashed, read or written.
    let ignore = ignore(source, target, options);
    let (every, mut ignored) = ignore.split(source.tables()?, |table| &table.name);
    let (theirs_every, ignored_there) = ignore.split(target.tables()?, |table| &table.name);
    ignored.extend(ignored_there);
    let named = |table: &Table| options.tables.is_empty() || options.tables.contains(&table.name);
    let tables: Vec<Table> = every.iter().filter(|t| named(t)).cloned().collect();
    let theirs: Vec<Table> = theirs_every.iter().filter(|t| named(t)).cloned().collect();
    // Before memory is touched or a row read.
    steering_named(&tables, &theirs, options)?;
    // Memory is only read here; a shape stop says whether the pair is new.
    let mut memory = Memory::open_in(store(options)?, source.address(), target.address())?;
    // The whole places' shapes, not only the tables named: any mismatch
    // stops the whole run (FR-SMUGGLR-070).
    if let Some(mismatch) = shape::check(source.address(), target.address(), &every, &theirs_every)?
    {
        return Ok(Record::shape_mismatch(
            mismatch,
            ignored,
            memory.first_sync(),
        ));
    }
    if let Some(name) = options
        .tables
        .iter()
        .find(|name| !tables.iter().any(|table| &table.name == *name))
    {
        return Err(Error::Shape(format!("neither place has a table {name}")));
    }
    // Every table both places hold, not only those named: the journal goes
    // once it is finished, so no table's lines may be left unfinished.
    let common: Vec<Table> = every
        .into_iter()
        .filter(|table| theirs_every.iter().any(|other| other.name == table.name))
        .collect();
    finish_cut_off_run(&mut memory, &common, source, target, options.dryrun)?;
    let mut done = BTreeMap::new();
    let plans = plan_tables(
        tables,
        &theirs,
        &mut *source,
        &mut *target,
        &mut memory,
        options,
        &mut done,
    )?;
    // A table memory holds nothing for is in its first sync, even when the
    // pair synced before, and cannot tell a delete (FR-SMUGGLR-081).
    let unknown = memory.first_sync() || plans.iter().any(|(_, last, _)| last.is_empty());
    let weight = if memory.first_sync() {
        Some(weigh(&plans, &mut *source, &mut *target)?)
    } else {
        None
    };
    if let Some(weight) = weight
        && !options.dryrun
        && weight.over(options.max_wire.unwrap_or(DEFAULT_MAX_WIRE))
    {
        // Nothing written, and no memory kept: the pair stays unsynced.
        let why = too_much(&weight, source.address(), target.address());
        return Ok(Record::too_much(weight, why, ignored));
    }
    let all: Vec<String> = common.iter().map(|table| table.name.clone()).collect();
    let order = parents_first(plans, &all, &mut *source, &mut *target)?;
    let mut wrote = Wrote {
        keyed: self_keyed(&order.plans),
        checks: checks(&order, &common, options, (&mut *source, &mut *target))?,
        ..Wrote::new(options.max_value.unwrap_or(DEFAULT_MAX_VALUE))
    };
    let unmatched = match write_all(
        order,
        &mut *source,
        &mut *target,
        &mut memory,
        options.dryrun,
        &mut done,
        &mut wrote,
    ) {
        Ok(unmatched) => unmatched,
        // Once a journal line is written a row may have been: each table
        // begun and not finished stops, naming the rows it wrote.
        Err(cause) if wrote.journaled => {
            for (name, keys) in wrote.unfinished() {
                done.insert(name, record::lost(keys, &cause.to_string()));
            }
            let record = finished((done, ignored, false, weight), unknown, wrote);
            return Err(cut_off(record, cause));
        }
        Err(cause) => return Err(cause),
    };
    let record = finished((done, ignored, options.dryrun, weight), unknown, wrote);
    if !options.dryrun {
        let kept = memory.save().and_then(|()| {
            // Kept after a run whose rows read back different (exit 4), so
            // the next run finishes it; any other run's memory already holds
            // what it wrote.
            if unmatched {
                Ok(())
            } else {
                memory.clear_journal()
            }
        });
        if let Err(err) = kept {
            return Err(if record.wrote() {
                cut_off(record, err.into())
            } else {
                err.into()
            });
        }
    }
    Ok(record)
}

/// The store memory is kept in: the one `options` give, or files in their
/// config directory, or else in smugglr's.
fn store(options: &Options) -> Result<Arc<dyn Store>, Error> {
    Ok(match (&options.memory, &options.config_dir) {
        (Some(store), _) => Arc::clone(store),
        (None, Some(dir)) => Arc::new(Files::new(dir)),
        (None, None) => Arc::new(Files::new(
            smugglr_memory::config_dir().ok_or(Error::NoConfigDir)?,
        )),
    })
}

/// The tables planned whose database hands out their keys.
fn self_keyed(plans: &[(Table, Hashes, Plan)]) -> BTreeSet<String> {
    plans
        .iter()
        .filter(|(table, _, _)| table.self_keyed)
        .map(|(table, _, _)| table.name.clone())
        .collect()
}

/// The record of a run whose tables did `done`, as [`Record::new`] makes
/// it, that could tell a delete unless `unknown`, with the rows `wrote`
/// refused and the tables it names as handing out their keys.
fn finished(
    (done, ignored, dryrun, weight): (
        BTreeMap<String, record::Table>,
        BTreeSet<String>,
        bool,
        Option<Weight>,
    ),
    unknown: bool,
    wrote: Wrote,
) -> Record {
    let mut record = Record::new(done, ignored, dryrun, weight);
    record.deletes_seen = !unknown;
    record.self_keyed = wrote.keyed;
    record.refused = wrote.refused;
    record
}

/// The error for a run that wrote rows and then stopped on `cause`,
/// carrying its `record`.
fn cut_off(record: Record, cause: Error) -> Error {
    Error::CutOff {
        record: Box::new(record),
        cause: Box::new(cause),
    }
}

/// What a run has written so far, kept as it goes so a run that cannot go
/// on can say what it wrote.
#[derive(Debug, Default)]
struct Wrote {
    /// A journal line was written: from here on a row may have been
    /// written, even when no write has answered yet.
    journaled: bool,
    /// The table being written.
    writing: Option<String>,
    /// The writes planned for that table, those for the target first.
    writes: Vec<Write>,
    /// Whether the place answered each of `writes` as made.
    made: Vec<bool>,
    /// The writes made in each table whose deletes still wait.
    waiting: BTreeMap<String, Vec<Write>>,
    /// The largest value a row may hold to move, below the places' limits.
    max_value: u64,
    /// The rows not moved for a value over the value limit.
    refused: Vec<Refused>,
    /// The tables planned whose database hands out their keys.
    keyed: BTreeSet<String>,
    /// The tables not written in full so far: left out, stopped, or holding
    /// a write not made (#711, #717).
    short: BTreeSet<String>,
    /// The tables holding a new row refused for its value, by the place that
    /// has it: the target's, then the source's. A cascade there would take
    /// it (#755).
    kept: [BTreeSet<String>; 2],
    /// The rows stopped for referencing a row the place they go to does not
    /// hold, by table, each with the table it references (#715).
    orphans: BTreeMap<String, BTreeMap<Vec<String>, String>>,
    /// What a row is checked against before it is written.
    checks: Checks,
}

/// What a row is checked against before it is written into a place that
/// enforces foreign keys (#715).
#[derive(Debug, Default)]
struct Checks {
    /// The foreign keys each place enforces, by table: the target's, then
    /// the source's.
    keys: BTreeMap<String, [Vec<ForeignKey>; 2]>,
    /// The keys this run writes into each place, by table, each value as
    /// [`loose`] gives it: the target's, then the source's.
    incoming: BTreeMap<String, [HashSet<Vec<String>>; 2]>,
    /// Every table both places hold, by name.
    tables: BTreeMap<String, Table>,
    /// Each planned table's place in the order the run writes them.
    position: BTreeMap<String, usize>,
    /// Whether the run is a dry run, which writes nothing.
    dryrun: bool,
}

/// A side's place among a pair: the target first.
const fn index(side: Side) -> usize {
    match side {
        Side::Target => 0,
        Side::Source => 1,
    }
}

/// The place a write into `side` is copied from.
const fn other(side: Side) -> Side {
    match side {
        Side::Target => Side::Source,
        Side::Source => Side::Target,
    }
}

/// A value's `quote()` text, a quoted number as the number, so a reference
/// held as text matches a key held as a number, as SQLite's affinity
/// matches them.
fn loose(text: &str) -> String {
    text.strip_prefix('\'')
        .and_then(|inner| inner.strip_suffix('\''))
        .filter(|inner| inner.parse::<f64>().is_ok())
        .map_or_else(|| text.to_owned(), str::to_owned)
}

/// What each planned table's rows are checked against before they are
/// written (#715): the foreign keys each place enforces, for each table that
/// references another, and the keys this run writes into each place.
fn checks(
    order: &Order,
    common: &[Table],
    options: &Options,
    (source, target): (&mut dyn Place, &mut dyn Place),
) -> Result<Checks, Error> {
    let mut checks = Checks {
        tables: common
            .iter()
            .map(|table| (table.name.clone(), table.clone()))
            .collect(),
        position: order
            .plans
            .iter()
            .enumerate()
            .map(|(i, (table, _, _))| (table.name.clone(), i))
            .collect(),
        dryrun: options.dryrun,
        ..Checks::default()
    };
    for (table, _, plan) in &order.plans {
        let Plan::Move { writes, .. } = plan else {
            continue;
        };
        let mut sides: [HashSet<Vec<String>>; 2] = Default::default();
        for write in writes.iter().filter(|write| write.op != Op::Down) {
            sides[index(write.side)].insert(write.key.iter().map(|value| loose(value)).collect());
        }
        let refers = order
            .references
            .get(&table.name)
            .is_some_and(|parents| !parents.is_empty());
        if refers && writes.iter().any(|write| write.op != Op::Down) {
            checks.keys.insert(
                table.name.clone(),
                [
                    target.foreign_keys(&table.name)?,
                    source.foreign_keys(&table.name)?,
                ],
            );
        }
        checks.incoming.insert(table.name.clone(), sides);
    }
    Ok(checks)
}

/// Takes out of `changes`, going into `to` on `side`, the rows that
/// reference a row `to` will not hold, and returns them (#715). A row the
/// run plans to write there and does not, refused for its value or stopped
/// itself, counts as not there: so a row stopped stops the rows beneath it.
fn stop_orphans(
    table: &Table,
    to: &mut dyn Place,
    side: Side,
    changes: &mut Vec<Change>,
    refused: &[Refused],
    checks: &mut Checks,
) -> Result<BTreeMap<Vec<String>, String>, Error> {
    not_there(
        checks,
        &table.name,
        side,
        refused.iter().map(|row| &row.key.0),
    );
    let mut stopped = BTreeMap::new();
    loop {
        let found = orphans(table, to, side, changes, checks)?;
        if found.is_empty() {
            return Ok(stopped);
        }
        changes.retain(|change| !found.contains_key(&change.key));
        not_there(checks, &table.name, side, found.keys());
        stopped.extend(found);
    }
}

/// Takes `keys` of `table` out of the rows the run writes on `side`.
fn not_there<'a>(
    checks: &mut Checks,
    table: &str,
    side: Side,
    keys: impl Iterator<Item = &'a Vec<String>>,
) {
    if let Some(sides) = checks.incoming.get_mut(table) {
        for key in keys {
            sides[index(side)].remove(&key.iter().map(|value| loose(value)).collect::<Vec<_>>());
        }
    }
}

/// The positions in `table`'s columns of `key`'s columns, in the order of
/// `parent`'s primary key; `None` when `key` references other columns.
fn referencing(table: &Table, parent: &Table, key: &ForeignKey) -> Option<Vec<usize>> {
    if parent.key.len() != key.columns.len() {
        return None;
    }
    let implied = key.to.iter().all(Option::is_none);
    parent
        .key
        .iter()
        .enumerate()
        .map(|(i, column)| {
            let at = if implied {
                i
            } else {
                key.to.iter().position(|to| {
                    to.as_deref()
                        .is_some_and(|to| to.eq_ignore_ascii_case(column))
                })?
            };
            let name = key.columns.get(at)?;
            table
                .columns
                .iter()
                .position(|other| other.eq_ignore_ascii_case(name))
        })
        .collect()
}

/// The rows of `changes`, going into `to` on `side`, that reference a row
/// `to` does not hold and this run does not write there, each with the table
/// it references (#715). A reference with a NULL column references nothing;
/// one to columns other than the referenced table's key is left to the
/// place.
fn orphans(
    table: &Table,
    to: &mut dyn Place,
    side: Side,
    changes: &[Change],
    checks: &Checks,
) -> Result<BTreeMap<Vec<String>, String>, Error> {
    let mut found = BTreeMap::new();
    let Some(keys) = checks.keys.get(&table.name) else {
        return Ok(found);
    };
    for key in &keys[index(side)] {
        let Some(parent) = checks
            .tables
            .values()
            .find(|other| other.name.eq_ignore_ascii_case(&key.parent))
        else {
            continue;
        };
        let Some(columns) = referencing(table, parent, key) else {
            continue;
        };
        // The rows of the referenced table this run writes there, counted as
        // there before they are: its own rows, written with these, and in a
        // dry run, which writes nothing, those of a table written before it.
        // A run asks the place for the rest, which by now holds what the run
        // wrote of tables before this one.
        let written_before =
            checks.dryrun && checks.position.get(&parent.name) < checks.position.get(&table.name);
        let incoming = (parent.name == table.name || written_before)
            .then(|| checks.incoming.get(&parent.name))
            .flatten()
            .map(|sides| &sides[index(side)]);
        // Each row referenced, and the rows that reference it.
        let mut wanted: BTreeMap<Vec<String>, Vec<Vec<String>>> = BTreeMap::new();
        for change in changes.iter().filter(|change| change.op != Op::Down) {
            let Some(values) = columns
                .iter()
                .map(|&i| change.values.get(i).cloned())
                .collect::<Option<Vec<String>>>()
            else {
                continue;
            };
            let loosened: Vec<String> = values.iter().map(|value| loose(value)).collect();
            if values.iter().any(|value| value == "NULL")
                || incoming.is_some_and(|keys| keys.contains(&loosened))
            {
                continue;
            }
            wanted.entry(values).or_default().push(change.key.clone());
        }
        if wanted.is_empty() {
            continue;
        }
        let asked: Vec<Vec<String>> = wanted.keys().cloned().collect();
        let held: HashSet<Vec<String>> = to
            .rows(parent, &asked)?
            .iter()
            .filter_map(|row| key_of(parent, row))
            .map(|key| key.iter().map(|value| loose(value)).collect())
            .collect();
        for (reference, children) in wanted {
            let loosened: Vec<String> = reference.iter().map(|value| loose(value)).collect();
            // A reference whose text matches no row read is asked alone: the
            // place matches it by its column's affinity and collation, as its
            // foreign key does.
            if held.contains(&loosened)
                || !to
                    .rows(parent, std::slice::from_ref(&reference))?
                    .is_empty()
            {
                continue;
            }
            for child in children {
                found.entry(child).or_insert_with(|| parent.name.clone());
            }
        }
    }
    Ok(found)
}

impl Wrote {
    /// Nothing written yet, a value over `max_value` refused.
    fn new(max_value: u64) -> Self {
        Self {
            max_value,
            ..Self::default()
        }
    }

    /// The writes the places answered as made, leaving none.
    fn take_written(&mut self) -> Vec<Write> {
        let made = std::mem::take(&mut self.made);
        std::mem::take(&mut self.writes)
            .into_iter()
            .zip(made)
            .filter_map(|(write, made)| made.then_some(write))
            .collect()
    }

    /// Parts the `deletes` of `table`: those held, those made, and the tables
    /// the held ones wait for. A delete waits for each table `below` names as
    /// referencing `table` that is not written in full, or that holds a row
    /// refused where the delete would be made.
    fn holds(
        &self,
        below: &BTreeMap<String, BTreeSet<String>>,
        table: &str,
        deletes: Vec<Write>,
    ) -> (Vec<Write>, Vec<Write>, Vec<String>) {
        let waits_for = |side: Side| {
            let kept = &self.kept[index(side)];
            below
                .get(table)
                .into_iter()
                .flatten()
                .filter(|name| self.short.contains(*name) || kept.contains(*name))
        };
        let (held, made): (Vec<Write>, Vec<Write>) = deletes
            .into_iter()
            .partition(|write| waits_for(write.side).next().is_some());
        let sides: BTreeSet<usize> = held.iter().map(|write| index(write.side)).collect();
        let tables: BTreeSet<String> = [Side::Target, Side::Source]
            .into_iter()
            .filter(|side| sides.contains(&index(*side)))
            .flat_map(waits_for)
            .cloned()
            .collect();
        (held, made, tables.into_iter().collect())
    }

    /// Each table begun and not finished, the one being written among them,
    /// with the keys of the writes the places answered as made, leaving none.
    fn unfinished(&mut self) -> BTreeMap<String, Vec<Vec<String>>> {
        let mut tables = std::mem::take(&mut self.waiting);
        if let Some(name) = self.writing.take() {
            let written = self.take_written();
            tables.entry(name).or_default().extend(written);
        }
        tables
            .into_iter()
            .map(|(name, writes)| (name, writes.into_iter().map(|write| write.key).collect()))
            .collect()
    }
}

/// The plans in the order rows are written, and what the order says about
/// the tables of the run's places.
struct Order {
    /// Parents before children.
    plans: Vec<(Table, Hashes, Plan)>,
    /// Each table planned that a table of the places references, itself
    /// included, with its step in that order; the tables of a cycle share a
    /// step.
    steps: BTreeMap<String, usize>,
    /// For each of those, every table that references it, through any number
    /// of others, planned or not.
    below: BTreeMap<String, BTreeSet<String>>,
    /// The tables of the places the run does not plan: left out by
    /// `--table`, or stopped before any row is read.
    unplanned: BTreeSet<String>,
    /// The tables each planned table references, planned or not.
    references: BTreeMap<String, BTreeSet<String>>,
}

/// The plans ordered so each table comes after every table its foreign keys
/// reference in either place, so a place that enforces foreign keys takes a
/// parent's rows before its children's (#652). Tables in a cycle keep their
/// order among themselves, and a table that references them comes after.
/// The foreign keys of `all`, every table both places hold that is not
/// ignored, say which tables reference each planned one, planned or not
/// (#711).
fn parents_first(
    mut plans: Vec<(Table, Hashes, Plan)>,
    all: &[String],
    source: &mut dyn Place,
    target: &mut dyn Place,
) -> Result<Order, Error> {
    let planned: BTreeSet<String> = plans
        .iter()
        .map(|(table, _, _)| table.name.clone())
        .collect();
    let names: BTreeSet<String> = all.iter().chain(&planned).cloned().collect();
    let mut every: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for name in &names {
        // SQLite's table names ignore case, so a reference may not match
        // its table's spelling.
        let mut theirs: Vec<String> = source.parents(name)?;
        theirs.extend(target.parents(name)?);
        let theirs = theirs
            .iter()
            .filter_map(|parent| names.iter().find(|n| n.eq_ignore_ascii_case(parent)))
            .cloned()
            .collect::<BTreeSet<String>>();
        every.insert(name.clone(), theirs);
    }
    // The planned tables each planned table references.
    let parents: BTreeMap<&String, BTreeSet<&String>> = planned
        .iter()
        .map(|name| {
            (
                name,
                every[name]
                    .iter()
                    .filter(|p| planned.contains(*p))
                    .collect(),
            )
        })
        .collect();
    // Every table each one references, through any number of others.
    let above: BTreeMap<&String, BTreeSet<&String>> = planned
        .iter()
        .map(|name| {
            let mut found = BTreeSet::new();
            let mut next: Vec<&String> = parents[name].iter().copied().collect();
            while let Some(parent) = next.pop() {
                if found.insert(parent) {
                    next.extend(&parents[parent]);
                }
            }
            (name, found)
        })
        .collect();
    let mut steps: BTreeMap<String, usize> = BTreeMap::new();
    for step in 0.. {
        // Ready: each table above is placed, or references this one in turn.
        let ready: Vec<String> = planned
            .iter()
            .filter(|name| !steps.contains_key(*name))
            .filter(|name| {
                above[name]
                    .iter()
                    .all(|other| steps.contains_key(*other) || above[other].contains(name))
            })
            .cloned()
            .collect();
        if ready.is_empty() {
            break;
        }
        steps.extend(ready.into_iter().map(|name| (name, step)));
    }
    plans.sort_by_key(|(table, _, _)| steps[&table.name]);
    // The tables that reference each table, of every table both places hold.
    let mut children: BTreeMap<&String, BTreeSet<&String>> = BTreeMap::new();
    for (child, theirs) in &every {
        for parent in theirs {
            children.entry(parent).or_default().insert(child);
        }
    }
    let below: BTreeMap<String, BTreeSet<String>> = planned
        .iter()
        .filter_map(|name| {
            let mut found = BTreeSet::new();
            let mut next: Vec<&String> = children.get(name)?.iter().copied().collect();
            while let Some(child) = next.pop() {
                if found.insert(child.clone()) {
                    next.extend(children.get(child).into_iter().flatten());
                }
            }
            Some((name.clone(), found))
        })
        .collect();
    steps.retain(|name, _| below.contains_key(name));
    let unplanned = names.difference(&planned).cloned().collect();
    let references = planned
        .iter()
        .map(|name| (name.clone(), every[name].clone()))
        .collect();
    Ok(Order {
        plans,
        steps,
        below,
        unplanned,
        references,
    })
}

/// A table whose rows are written and whose deletes wait until every
/// table's are.
struct Waiting {
    table: Table,
    /// Its step in the order rows are written in.
    step: usize,
    /// Each key's last hash.
    last: Hashes,
    /// What memory holds for the table once it is finished.
    next: Hashes,
    deletes: Vec<Write>,
    /// The keys of the rows written that read back different.
    mismatched: Vec<Vec<String>>,
    /// The rows stopped for their references (#715).
    orphans: BTreeMap<Vec<String>, String>,
}

impl Waiting {
    /// Makes the table's deletes but those `wrote` holds, for the tables of
    /// `below` it names, and records it. Each row not deleted, or read back
    /// different, keeps its last hash. Whether any of its rows read back
    /// different.
    #[allow(clippy::too_many_arguments)]
    fn delete(
        mut self,
        source: &mut dyn Place,
        target: &mut dyn Place,
        memory: &mut Memory,
        below: &BTreeMap<String, BTreeSet<String>>,
        wrote: &mut Wrote,
        done: &mut BTreeMap<String, record::Table>,
    ) -> Result<bool, Error> {
        let name = self.table.name.clone();
        let (held, deletes, waits_for) = wrote.holds(below, &name, self.deletes);
        wrote.writing = Some(name.clone());
        self.mismatched.extend(carry_both(
            &self.table,
            source,
            target,
            deletes,
            memory,
            &self.last,
            &mut self.next,
            wrote,
        )?);
        wrote.writing = None;
        let mut written = wrote.waiting.remove(&name).unwrap_or_default();
        written.extend(wrote.take_written());
        let mismatched = !self.mismatched.is_empty();
        let stops = Stops {
            held,
            waits_for,
            orphans: self.orphans,
            mismatched: self.mismatched,
        };
        finish(
            &self.table,
            &self.last,
            self.next,
            written,
            &stops,
            memory,
            done,
        );
        Ok(mismatched)
    }
}

/// Writes each table's planned moves, table by table, recording each in
/// `done` and noting in `wrote` what is written as it goes. Memory is set
/// for each table written, not saved: a row that read back different keeps
/// its last hash. Returns whether any table's rows read back different.
///
/// `order` has parents before children, the order rows are written in. Rows
/// are deleted in the reverse: the deletes of a table another references
/// wait until every table is written, then go children before parents, by
/// the step `order` gives each (#707). By then each row this run moves to
/// another parent has moved, so deleting its old one is not refused for it,
/// nor cascaded to it.
///
/// A table that references it and is not written in full has rows that may
/// not have moved: unplanned, stopped, holding a write not made (#717), a
/// row stopped for its reference (#715), or a row read back different. A
/// row refused for its value counts only when the place it goes to holds it
/// already (#716). Its parent's deletes are held, made in neither place, and
/// the rows keep their last hash, so the next run decides them again (#711).
/// A row refused that the place it goes to does not hold is only where it is,
/// and holds its parent's deletes there (#755).
#[allow(clippy::too_many_arguments)]
fn write_all(
    order: Order,
    source: &mut dyn Place,
    target: &mut dyn Place,
    memory: &mut Memory,
    dryrun: bool,
    done: &mut BTreeMap<String, record::Table>,
    wrote: &mut Wrote,
) -> Result<bool, Error> {
    let Order {
        plans,
        steps,
        below,
        unplanned,
        ..
    } = order;
    wrote.short.extend(unplanned);
    let mut unmatched = false;
    let mut waiting = Vec::new();
    let mut would = Vec::new();
    for (table, last, planned) in plans {
        let part = if table.self_keyed {
            record::self_keyed_table(&planned, dryrun)
        } else {
            record::table(&planned, dryrun)
        };
        done.insert(table.name.clone(), part);
        let Plan::Move {
            writes,
            memory: mut next,
        } = planned
        else {
            wrote.short.insert(table.name.clone());
            continue;
        };
        let step = steps.get(&table.name).copied();
        if dryrun {
            // A dry run writes nothing, and names what it would refuse and
            // stop.
            would_carry(&table, &mut *source, &mut *target, &writes, wrote)?;
            would.push((table.name, writes, step.is_some()));
            continue;
        }
        let (deletes, writes): (Vec<Write>, Vec<Write>) = writes
            .into_iter()
            .partition(|write| write.op == Op::Down && step.is_some());
        wrote.writing = Some(table.name.clone());
        let mismatched = carry_both(
            &table,
            &mut *source,
            &mut *target,
            writes,
            memory,
            &last,
            &mut next,
            wrote,
        )?;
        wrote.writing = None;
        let written = wrote.take_written();
        let orphans = wrote.orphans.remove(&table.name).unwrap_or_default();
        if !mismatched.is_empty() {
            wrote.short.insert(table.name.clone());
        }
        if deletes.is_empty() {
            unmatched |= !mismatched.is_empty();
            let stops = Stops {
                orphans,
                mismatched,
                ..Stops::default()
            };
            finish(&table, &last, next, written, &stops, memory, done);
        } else {
            wrote.waiting.insert(table.name.clone(), written);
            waiting.push(Waiting {
                step: step.unwrap_or_default(),
                table,
                last,
                next,
                deletes,
                mismatched,
                orphans,
            });
        }
    }
    would_stop(would, &below, wrote, done);
    // The last step first; a step's tables keep their order.
    waiting.sort_by_key(|table| std::cmp::Reverse(table.step));
    for table in waiting {
        let name = table.table.name.clone();
        let mismatched = table.delete(&mut *source, &mut *target, memory, &below, wrote, done)?;
        unmatched |= mismatched;
        if mismatched {
            wrote.short.insert(name);
        }
    }
    Ok(unmatched)
}

/// Records in `done` each table of a dry run's `would` it would hold or
/// stop, for what a dry run can know: each with its writes, and whether
/// another table references it.
fn would_stop(
    would: Vec<(String, Vec<Write>, bool)>,
    below: &BTreeMap<String, BTreeSet<String>>,
    wrote: &mut Wrote,
    done: &mut BTreeMap<String, record::Table>,
) {
    for (name, writes, referenced) in would {
        let orphans = wrote.orphans.remove(&name).unwrap_or_default();
        let (held, rest, waits_for) = if referenced {
            let (deletes, rest) = writes.into_iter().partition(|write| write.op == Op::Down);
            let (held, made, tables) = wrote.holds(below, &name, deletes);
            (held, [rest, made].concat(), tables)
        } else {
            (Vec::new(), writes, Vec::new())
        };
        if held.is_empty() && orphans.is_empty() {
            continue;
        }
        let rest = rest
            .into_iter()
            .filter(|write| !orphans.contains_key(&write.key))
            .collect();
        let stops = Stops {
            held,
            waits_for,
            orphans,
            mismatched: Vec::new(),
        };
        done.insert(name, part(rest, &stops, true));
    }
}

/// What keeps a table from being done.
#[derive(Debug, Default)]
struct Stops {
    /// Its deletes held (#711).
    held: Vec<Write>,
    /// The tables they wait for.
    waits_for: Vec<String>,
    /// Its rows stopped for their references, each with the table it
    /// references (#715).
    orphans: BTreeMap<Vec<String>, String>,
    /// Its rows written that read back different.
    mismatched: Vec<Vec<String>>,
}

/// The record of a table that wrote `written`, or would in a dry run, and
/// that `stops` keep from being done.
fn part(written: Vec<Write>, stops: &Stops, dryrun: bool) -> record::Table {
    let plan = Plan::Move {
        writes: written,
        memory: Hashes::new(),
    };
    let counted = record::table(&plan, dryrun);
    if stops.held.is_empty() && stops.orphans.is_empty() {
        return if stops.mismatched.is_empty() {
            counted
        } else {
            record::not_read_back(stops.mismatched.clone())
        };
    }
    let moved = match counted {
        record::Table::Moved(counts) | record::Table::WouldMove(counts) => Some(counts),
        record::Table::InStep | record::Table::Stopped { .. } => None,
    };
    let mut why = Vec::new();
    if !stops.held.is_empty() {
        why.push(record::held_why(&stops.waits_for));
    }
    if !stops.orphans.is_empty() {
        let tables: BTreeSet<String> = stops.orphans.values().cloned().collect();
        why.push(record::orphaned_why(
            &tables.into_iter().collect::<Vec<_>>(),
        ));
    }
    if !stops.mismatched.is_empty() {
        why.push(record::NOT_READ_BACK.to_owned());
    }
    let rows: BTreeSet<Vec<String>> = stops
        .held
        .iter()
        .map(|write| write.key.clone())
        .chain(stops.orphans.keys().cloned())
        .collect();
    record::stopped(
        rows.into_iter().collect(),
        stops.mismatched.clone(),
        moved,
        why.join(" "),
    )
}

/// Records in `done` a table whose moves are made, the rows `written`, as
/// `stops` leave it. Its memory is set to `next`, where a row held or read
/// back different keeps its hash in `last`; a row stopped for its reference
/// kept it when it was not written.
fn finish(
    table: &Table,
    last: &Hashes,
    mut next: Hashes,
    written: Vec<Write>,
    stops: &Stops,
    memory: &mut Memory,
    done: &mut BTreeMap<String, record::Table>,
) {
    for key in stops
        .held
        .iter()
        .map(|write| &write.key)
        .chain(&stops.mismatched)
    {
        match last.get(key) {
            Some(&hash) => next.insert(key.clone(), hash),
            None => next.remove(key),
        };
    }
    done.insert(table.name.clone(), part(written, stops, false));
    memory.set_table(&table.name, next);
}

/// The tables a run ignores: those smugglr always ignores, those the person
/// lists, and a host's own tables as either place declares them, on both
/// sides (FR-SMUGGLR-066).
fn ignore(source: &dyn Place, target: &dyn Place, options: &Options) -> Ignore {
    Ignore::new(
        options
            .ignore
            .iter()
            .map(String::as_str)
            .chain(source.own_tables().iter().copied())
            .chain(target.own_tables().iter().copied())
            .map(str::to_owned),
    )
}

/// Under `--sync-mode last`, fails naming every table the run would plan
/// that has no steering column.
fn steering_named(tables: &[Table], theirs: &[Table], options: &Options) -> Result<(), Error> {
    if options.sync_mode != SyncMode::Last {
        return Ok(());
    }
    // A table whose database hands out its keys stops unplanned.
    let self_keyed = |table: &Table| {
        theirs
            .iter()
            .any(|other| other.name == table.name && other.self_keyed)
    };
    let planned = tables
        .iter()
        .filter(|table| !table.self_keyed && !self_keyed(table))
        .map(|table| (table.name.as_str(), table.columns.as_slice()));
    let lacking = options.steering.lacking(planned);
    if lacking.is_empty() {
        Ok(())
    } else {
        Err(Error::NoSteering(lacking))
    }
}

/// Plans every table before any is written, so a first sync can weigh
/// itself whole. A table whose database hands out its own keys, in either
/// place, is planned like any other and marked so, except under `--sync-mode
/// last`, where it goes into `done` as stopped before any row is read; the
/// run's other tables go on. A table that stops has its alike rows set in memory, not
/// saved (FR-SMUGGLR-081).
fn plan_tables(
    tables: Vec<Table>,
    theirs: &[Table],
    source: &mut dyn Place,
    target: &mut dyn Place,
    memory: &mut Memory,
    options: &Options,
    done: &mut BTreeMap<String, record::Table>,
) -> Result<Vec<(Table, Hashes, Plan)>, Error> {
    let mut plans = Vec::new();
    for mut table in tables {
        table.self_keyed |= theirs
            .iter()
            .any(|other| other.name == table.name && other.self_keyed);
        if table.self_keyed && record::self_keyed_stops(options.sync_mode) {
            done.insert(table.name.clone(), record::self_keyed());
            continue;
        }
        let here: Hashes = source.hashes(&table)?.into_iter().collect();
        let there: Hashes = target.hashes(&table)?.into_iter().collect();
        let last = memory.table(&table.name);
        let steered = if options.sync_mode == SyncMode::Last {
            steered(
                &table,
                &options.steering,
                &here,
                &there,
                &last,
                source,
                target,
            )?
        } else {
            Steered::new()
        };
        let planned = plan_steered(
            &table.name,
            &here,
            &there,
            &last,
            options.sync_mode,
            &steered,
            (
                options.steering.column(&table.name).unwrap_or_default(),
                options.steering.format(&table.name),
            ),
        );
        if let Plan::Stop { .. } = planned {
            memory.set_table(&table.name, agreed(&here, &there, last.clone()));
        }
        plans.push((table, last, planned));
    }
    Ok(plans)
}

/// `last` with each key whose rows are alike in both places, `here` and
/// `there`, at their hash, and gone when neither holds it; every other key
/// keeps its last agreed hash.
fn agreed(here: &Hashes, there: &Hashes, mut last: Hashes) -> Hashes {
    last.retain(|key, _| here.contains_key(key) || there.contains_key(key));
    for (key, hash) in here {
        if there.get(key) == Some(hash) {
            last.insert(key.clone(), *hash);
        }
    }
    last
}

/// The steering values, in each place, of the rows changed in both: read
/// only for those rows, and only under `--sync-mode last`.
fn steered(
    table: &Table,
    steering: &Steering,
    here: &Hashes,
    there: &Hashes,
    last: &Hashes,
    source: &mut dyn Place,
    target: &mut dyn Place,
) -> Result<Steered, Error> {
    let keys = changed_in_both(here, there, last);
    let column = steering
        .column(&table.name)
        .and_then(|name| table.columns.iter().position(|c| c == name));
    let (Some(column), false) = (column, keys.is_empty()) else {
        return Ok(Steered::new());
    };
    let values = |place: &mut dyn Place| -> Result<BTreeMap<Vec<String>, String>, Error> {
        let mut values = BTreeMap::new();
        for keys in keys.chunks(CHUNK) {
            values.extend(
                place
                    .rows(table, keys)?
                    .into_iter()
                    .filter_map(|row| Some((key_of(table, &row)?, row.get(column)?.clone()))),
            );
        }
        Ok(values)
    };
    let ours = values(source)?;
    let mut theirs = values(target)?;
    Ok(ours
        .into_iter()
        .filter_map(|(key, value)| {
            let other = theirs.remove(&key)?;
            Some((key, (value, other)))
        })
        .collect())
}

/// What the planned writes move: each row written with values, weighed in
/// the place it is copied from, and the tables they are in. A delete moves
/// no row, and a stopped table moves nothing.
fn weigh(
    plans: &[(Table, Hashes, Plan)],
    source: &mut dyn Place,
    target: &mut dyn Place,
) -> Result<Weight, Error> {
    let mut weight = Weight::default();
    for (table, _, planned) in plans {
        let Plan::Move { writes, .. } = planned else {
            continue;
        };
        let copies: Vec<&Write> = writes.iter().filter(|write| write.op != Op::Down).collect();
        if copies.is_empty() {
            continue;
        }
        // Each copied row's weight in the place it is copied from: rows
        // written in the target are copied from the source.
        let weighed = |place: &mut dyn Place, side: Side| -> Result<u64, Error> {
            let keys: HashSet<&Vec<String>> = copies
                .iter()
                .filter(|write| write.side == side)
                .map(|write| &write.key)
                .collect();
            if keys.is_empty() {
                return Ok(0);
            }
            Ok(place
                .weights(table)?
                .into_iter()
                .filter(|(key, _)| keys.contains(key))
                .map(|(_, bytes)| bytes)
                .sum())
        };
        weight.bytes += weighed(&mut *source, Side::Target)?;
        weight.bytes += weighed(&mut *target, Side::Source)?;
        weight.rows += copies.len() as u64;
        weight.tables += 1;
    }
    Ok(weight)
}

/// Finishes a run that was cut off while writing: each journal line whose
/// row is now at its `to` counts as written, and otherwise memory keeps its
/// `from`, so this run carries the write again or stops on a row changed
/// since the cut. The memory so finished is saved before the journal goes.
fn finish_cut_off_run(
    memory: &mut Memory,
    tables: &[Table],
    source: &mut dyn Place,
    target: &mut dyn Place,
    dryrun: bool,
) -> Result<(), Error> {
    let journaled = memory.journaled()?;
    if journaled.is_empty() {
        // A journal holding only a line torn by a crash names no row
        // written; it goes, so the next lines are not appended to it.
        if !dryrun {
            memory.clear_journal()?;
        }
        return Ok(());
    }
    for table in tables {
        let lines: Vec<&Write> = journaled
            .iter()
            .filter(|(name, _)| *name == table.name)
            .map(|(_, write)| write)
            .collect();
        if lines.is_empty() {
            continue;
        }
        let mut last = memory.table(&table.name);
        recover_side(table, &lines, Side::Source, source, &mut last)?;
        recover_side(table, &lines, Side::Target, target, &mut last)?;
        memory.set_table(&table.name, last);
    }
    if !dryrun {
        memory.save()?;
        memory.clear_journal()?;
    }
    Ok(())
}

/// Takes the journal lines for `side`, whose place is `place`, into `last`.
fn recover_side(
    table: &Table,
    lines: &[&Write],
    side: Side,
    place: &mut dyn Place,
    last: &mut Hashes,
) -> Result<(), Error> {
    let lines: Vec<&Write> = lines.iter().copied().filter(|w| w.side == side).collect();
    let keys: Vec<Vec<String>> = lines.iter().map(|w| w.key.clone()).collect();
    let here = read_hashes(table, place, &keys)?;
    for line in lines {
        recover(last, line, here.get(&line.key).copied());
    }
    Ok(())
}

/// The hash of each row `keys` names, as `place` holds it now.
fn read_hashes(
    table: &Table,
    place: &mut dyn Place,
    keys: &[Vec<String>],
) -> Result<Hashes, Error> {
    let mut hashes = Hashes::new();
    for keys in keys.chunks(CHUNK) {
        hashes.extend(place.rows(table, keys)?.into_iter().filter_map(|row| {
            let columns: Vec<&str> = row.iter().map(String::as_str).collect();
            Some((key_of(table, &row)?, row_hash(&columns)))
        }));
    }
    Ok(hashes)
}

/// Carries `writes` each way: those for the target from the source, then
/// those for the source from the target. Returns the keys of rows that read
/// back different; the writes made are marked in `wrote`.
#[allow(clippy::too_many_arguments)]
fn carry_both(
    table: &Table,
    source: &mut dyn Place,
    target: &mut dyn Place,
    mut writes: Vec<Write>,
    journal: &Memory,
    last: &Hashes,
    memory: &mut Hashes,
    wrote: &mut Wrote,
) -> Result<Vec<Vec<String>>, Error> {
    writes.sort_by_key(|write| write.side == Side::Source);
    let split = writes.partition_point(|write| write.side == Side::Target);
    let all = writes.len();
    wrote.made = vec![false; all];
    wrote.writes = writes;
    let mut mismatched = carry(
        table,
        source,
        target,
        (Side::Target, 0..split),
        journal,
        last,
        memory,
        wrote,
    )?;
    mismatched.extend(carry(
        table,
        target,
        source,
        (Side::Source, split..all),
        journal,
        last,
        memory,
        wrote,
    )?);
    Ok(mismatched)
}

/// The most rows carried at once. Each chunk's rows are read, journaled,
/// written and read back, each step its own transaction, so a place's lock
/// is held for one chunk, never a whole table, and only one chunk's rows
/// are held.
const CHUNK: usize = 20_000;

/// Journals and writes `wrote`'s writes in `range` in `to`, [`CHUNK`] rows
/// at a time, with `from`'s copy of each row, reads back the rows written
/// and returns the keys of those that do not match what was written. Each
/// write the place answers as made is marked in `wrote` before its rows are
/// read back.
#[allow(clippy::too_many_arguments)]
fn carry(
    table: &Table,
    from: &mut dyn Place,
    to: &mut dyn Place,
    (side, range): (Side, std::ops::Range<usize>),
    journal: &Memory,
    last: &Hashes,
    memory: &mut Hashes,
    wrote: &mut Wrote,
) -> Result<Vec<Vec<String>>, Error> {
    let mut mismatched = Vec::new();
    for start in range.clone().step_by(CHUNK) {
        let end = (start + CHUNK).min(range.end);
        let writes = &wrote.writes[start..end];
        let (limit, place) = limit(from, to, wrote.max_value);
        let place = place.to_owned();
        let (mut changes, refused) = changes(table, from, writes, (limit, &place))?;
        let orphans = stop_orphans(table, to, side, &mut changes, &refused, &mut wrote.checks)?;
        if !orphans.is_empty() {
            wrote
                .orphans
                .entry(table.name.clone())
                .or_default()
                .extend(orphans);
        }
        // A row refused for its value that `to` does not hold leaves nothing
        // there a cascade could take (#716). It is where it came from, where
        // one could (#755).
        let new: HashSet<Vec<String>> = refused
            .iter()
            .filter(|row| {
                writes
                    .iter()
                    .any(|write| write.key == row.key.0 && write.op == Op::Up)
            })
            .map(|row| row.key.0.clone())
            .collect();
        if !new.is_empty() {
            wrote.kept[index(other(side))].insert(table.name.clone());
        }
        wrote.refused.extend(refused);
        let to_change: HashSet<&Vec<String>> = changes.iter().map(|change| &change.key).collect();
        let journaled: Vec<Write> = writes
            .iter()
            .filter(|write| to_change.contains(&write.key))
            .cloned()
            .collect();
        // The journal line goes to disk before the row does.
        journal.journal(&table.name, &journaled)?;
        if !journaled.is_empty() {
            wrote.journaled = true;
        }
        let made = to.write(table, &changes)?;
        let made_keys: HashSet<&Vec<String>> = made.iter().collect();
        for (i, write) in writes.iter().enumerate() {
            if made_keys.contains(&write.key) {
                wrote.made[start + i] = true;
            } else {
                // A row not written (gone from `from`, or no longer at the
                // change's `from` in `to`) keeps its last hash, so the next
                // run decides it from fresh reads, and its table is not
                // written in full (#717).
                if !new.contains(&write.key) {
                    wrote.short.insert(table.name.clone());
                }
                not_there(
                    &mut wrote.checks,
                    &table.name,
                    side,
                    std::iter::once(&write.key),
                );
                match last.get(&write.key) {
                    Some(&hash) => memory.insert(write.key.clone(), hash),
                    None => memory.remove(&write.key),
                };
            }
        }
        let written: Vec<Write> = journaled
            .into_iter()
            .filter(|write| made_keys.contains(&write.key))
            .collect();
        let read_back = read_hashes(table, to, &made)?;
        mismatched.extend(not_read_back(&written, &read_back));
    }
    Ok(mismatched)
}

/// A row's key, from its columns in column order.
fn key_of(table: &Table, row: &[String]) -> Option<Vec<String>> {
    table
        .key
        .iter()
        .map(|column| {
            let i = table.columns.iter().position(|c| c == column)?;
            row.get(i).cloned()
        })
        .collect()
}

/// Notes in `wrote` what a run of `writes` would refuse and stop, read as a
/// run reads them, from each side (#715, #716).
fn would_carry(
    table: &Table,
    source: &mut dyn Place,
    target: &mut dyn Place,
    writes: &[Write],
    wrote: &mut Wrote,
) -> Result<(), Error> {
    would_side(table, source, target, Side::Target, writes, wrote)?;
    would_side(table, target, source, Side::Source, writes, wrote)
}

/// The same for the writes of `side`, whose place is `to`, read from `from`.
fn would_side(
    table: &Table,
    from: &mut dyn Place,
    to: &mut dyn Place,
    side: Side,
    writes: &[Write],
    wrote: &mut Wrote,
) -> Result<(), Error> {
    let (limit, place) = limit(from, to, wrote.max_value);
    let place = place.to_owned();
    let side_writes: Vec<Write> = writes.iter().filter(|w| w.side == side).cloned().collect();
    for chunk in side_writes.chunks(CHUNK) {
        let (mut changes, refused) = changes(table, from, chunk, (limit, &place))?;
        let orphans = stop_orphans(table, to, side, &mut changes, &refused, &mut wrote.checks)?;
        let held_there = |row: &&Refused| {
            chunk
                .iter()
                .any(|write| write.key == row.key.0 && write.op != Op::Up)
        };
        let there = refused.iter().filter(held_there).count();
        if there > 0 || !orphans.is_empty() {
            wrote.short.insert(table.name.clone());
        }
        if there < refused.len() {
            wrote.kept[index(other(side))].insert(table.name.clone());
        }
        wrote.refused.extend(refused);
        if !orphans.is_empty() {
            wrote
                .orphans
                .entry(table.name.clone())
                .or_default()
                .extend(orphans);
        }
    }
    Ok(())
}

/// The value limit between `from` and `to` (FR-SMUGGLR-071): the smaller of
/// their limits, lowered by `max_value`, and the place whose limit it is,
/// `to` when `max_value` is the lower.
fn limit<'a>(from: &'a dyn Place, to: &'a dyn Place, max_value: u64) -> (u64, &'a str) {
    let smaller = if from.value_limit() < to.value_limit() {
        from
    } else {
        to
    };
    if smaller.value_limit() <= max_value {
        (smaller.value_limit(), smaller.address())
    } else {
        (max_value, to.address())
    }
}

/// The Changes for `writes`, with values read from `from`, the other side;
/// a write whose row `from` no longer holds is left out, and so is one with
/// a value over `limit`, which is named among the rows refused.
fn changes(
    table: &Table,
    from: &mut dyn Place,
    writes: &[Write],
    (limit, place): (u64, &str),
) -> Result<(Vec<Change>, Vec<Refused>), Error> {
    let wanted: Vec<Vec<String>> = writes
        .iter()
        .filter(|write| write.op != Op::Down)
        .map(|write| write.key.clone())
        .collect();
    let mut refused = Vec::new();
    let mut rows: BTreeMap<Vec<String>, Vec<String>> = BTreeMap::new();
    for row in from.rows(table, &wanted)? {
        let Some(key) = key_of(table, &row) else {
            continue;
        };
        match Refused::find(&table.name, &table.columns, &key, &row, (limit, place)) {
            Some(over) => refused.push(over),
            None => drop(rows.insert(key, row)),
        }
    }
    let changes = writes
        .iter()
        .filter_map(|write| {
            let values = match write.op {
                Op::Down => Vec::new(),
                Op::Up | Op::Upsert => rows.remove(&write.key)?,
            };
            Some(Change {
                op: write.op,
                table: table.name.clone(),
                key: write.key.clone(),
                from: write.from,
                to: write.to,
                values,
            })
        })
        .collect();
    Ok((changes, refused))
}

#[cfg(test)]
mod tests {
    use smugglr_core::change::Change;
    use smugglr_core::plan::Hashes;
    use smugglr_core::record::{Record, Status, Table as TableRecord};
    use smugglr_memory::Memory;
    use smugglr_place::{Error as PlaceError, Key, LocalFile, Place, Table};

    use smugglr_core::plan::SyncMode;

    use super::{Error, Options, sync};

    /// A place with one row whose hash it reports but whose values are gone
    /// by the time they are read.
    #[derive(Debug)]
    struct Vanishing(&'static str, Vec<(Key, [u8; 16])>);

    impl Place for Vanishing {
        fn address(&self) -> &str {
            self.0
        }
        fn tables(&mut self) -> Result<Vec<Table>, PlaceError> {
            Ok(vec![Table {
                name: "notes".to_owned(),
                columns: vec!["id".to_owned()],
                types: vec!["TEXT".to_owned()],
                key: vec!["id".to_owned()],
                self_keyed: false,
            }])
        }
        fn hashes(&mut self, _: &Table) -> Result<Vec<(Key, [u8; 16])>, PlaceError> {
            Ok(self.1.clone())
        }
        fn rows(&mut self, _: &Table, _: &[Key]) -> Result<Vec<Vec<String>>, PlaceError> {
            Ok(Vec::new())
        }
        fn write(&mut self, _: &Table, _: &[Change]) -> Result<Vec<Key>, PlaceError> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn a_row_gone_before_its_values_are_read_keeps_its_last_hash() -> Result<(), Error> {
        let config = std::env::temp_dir().join(format!("smugglr-sync-{}", std::process::id()));
        let key = vec!["'n1'".to_owned()];
        let last = Hashes::from([(key.clone(), [1; 16])]);
        let mut memory = Memory::open(&config, "a", "b")?;
        memory.set_table("notes", last.clone());
        memory.save()?;
        // Edited in the source, then gone before its values are read.
        let mut source = Vanishing("a", vec![(key.clone(), [2; 16])]);
        let mut target = Vanishing("b", vec![(key, [1; 16])]);
        let options = Options {
            config_dir: Some(config.clone()),
            ..Options::default()
        };
        sync(&mut source, &mut target, &options)?;
        assert_eq!(Memory::open(&config, "a", "b")?.table("notes"), last);
        let _ = std::fs::remove_dir_all(&config);
        Ok(())
    }

    fn sqlite(path: &std::path::Path, sql: &str) -> rusqlite::Result<rusqlite::Connection> {
        let connection = rusqlite::Connection::open(path)?;
        connection.execute_batch(sql)?;
        Ok(connection)
    }

    /// Each row of `table`, every column as debug text.
    fn dump(connection: &rusqlite::Connection, table: &str) -> rusqlite::Result<Vec<String>> {
        let mut statement = connection.prepare(&format!("SELECT * FROM {table} ORDER BY 1"))?;
        let width = statement.column_count();
        statement
            .query_map([], |row| {
                (0..width)
                    .map(|i| row.get::<_, rusqlite::types::Value>(i))
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map(|values| format!("{values:?}"))
            })?
            .collect()
    }

    /// A later sync whose table stops keeps the last hash of a row deleted
    /// in one place since, so the delete is not undone once the stop is
    /// settled.
    #[test]
    fn a_stopped_table_keeps_the_last_hash_of_a_row_deleted_since()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = std::env::temp_dir().join(format!("smugglr-stop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let rows = "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT); \
                    INSERT INTO notes VALUES ('n1', 'a'), ('n2', 'b');";
        let source = sqlite(&dir.join("source.db"), rows)?;
        let target = sqlite(&dir.join("target.db"), rows)?;
        let options = Options {
            config_dir: Some(dir.join("config")),
            ..Options::default()
        };
        let mut here = LocalFile::open(dir.join("source.db"))?;
        let mut there = LocalFile::open(dir.join("target.db"))?;
        sync(&mut here, &mut there, &options)?;
        let addresses = (here.address().to_owned(), there.address().to_owned());
        let open = || Memory::open(&dir.join("config"), &addresses.0, &addresses.1);
        let before = open()?.table("notes");
        source.execute_batch(
            "DELETE FROM notes WHERE id = 'n1'; UPDATE notes SET body = 'x' WHERE id = 'n2';",
        )?;
        target.execute_batch("UPDATE notes SET body = 'y' WHERE id = 'n2';")?;
        sync(&mut here, &mut there, &options)?;
        assert_eq!(open()?.table("notes"), before);
        drop((source, target));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// Real files: ignored tables, one only in the source and without a
    /// primary key, neither stop the run nor change, and the record names
    /// each once.
    #[test]
    fn ignored_tables_are_left_alone_and_named_once() -> Result<(), Box<dyn std::error::Error>> {
        let dir = std::env::temp_dir().join(format!("smugglr-ignore-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        // tags is in step, but each place's sqlite_sequence counts it
        // differently; SQLite itself moves the counter of a table written.
        // notes is keyed by text: a rowid key would stop it (#507).
        let shape = "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT); \
                     CREATE TABLE tags (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT); \
                     CREATE TABLE sessions_tmp (id TEXT PRIMARY KEY, who TEXT);";
        let source = sqlite(
            &dir.join("source.db"),
            &format!(
                "{shape} CREATE TABLE cache_pages (url TEXT, body BLOB); \
                 INSERT INTO notes VALUES ('n1', 'a'), ('n2', 'b'); \
                 INSERT INTO tags (name) VALUES ('t'); \
                 INSERT INTO sessions_tmp VALUES ('s1', 'source'); \
                 INSERT INTO cache_pages VALUES ('/', x'00');"
            ),
        )?;
        let target = sqlite(
            &dir.join("target.db"),
            &format!(
                "{shape} INSERT INTO tags (name) VALUES ('t'), ('gone'); \
                 DELETE FROM tags WHERE name = 'gone';"
            ),
        )?;
        let watched = ["sqlite_sequence", "sessions_tmp"];
        let before = watched
            .iter()
            .map(|table| dump(&target, table))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let options = Options {
            config_dir: Some(dir.join("config")),
            ignore: vec!["cache_*".to_owned(), "sessions_tmp".to_owned()],
            ..Options::default()
        };
        let record = sync(
            &mut LocalFile::open(dir.join("source.db"))?,
            &mut LocalFile::open(dir.join("target.db"))?,
            &options,
        )?;
        let after = watched
            .iter()
            .map(|table| dump(&target, table))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(before, after);
        assert_eq!(dump(&target, "notes")?.len(), 2);
        assert_eq!(
            record
                .ignored
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["cache_pages", "sessions_tmp"]
        );
        assert_eq!(record.tables.keys().collect::<Vec<_>>(), ["notes", "tags"]);
        drop((source, target));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A child table that sorts before its parent, into a target that
    /// enforces foreign keys, copies every row in one run (#652).
    #[test]
    fn a_first_sync_writes_parents_before_children() -> Result<(), Box<dyn std::error::Error>> {
        let dir = std::env::temp_dir().join(format!("smugglr-parents-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let shape = "PRAGMA foreign_keys = ON; \
            CREATE TABLE org (id TEXT PRIMARY KEY, name TEXT NOT NULL); \
            CREATE TABLE member (id TEXT PRIMARY KEY, org TEXT NOT NULL REFERENCES Org(id)); \
            CREATE TABLE badge (id TEXT PRIMARY KEY, member TEXT NOT NULL REFERENCES member(id));";
        let source = sqlite(
            &dir.join("source.db"),
            &format!(
                "{shape} INSERT INTO org VALUES ('o1', 'one'); \
                 INSERT INTO member VALUES ('m1', 'o1'); INSERT INTO badge VALUES ('b1', 'm1');"
            ),
        )?;
        let target = sqlite(&dir.join("target.db"), shape)?;
        let options = Options {
            config_dir: Some(dir.join("config")),
            ..Options::default()
        };
        let mut here = LocalFile::open(dir.join("source.db"))?;
        let mut there = LocalFile::open(dir.join("target.db"))?;
        let record = sync(&mut here, &mut there, &options)?;
        assert_eq!(record.status, smugglr_core::record::Status::Done);
        for table in ["org", "member", "badge"] {
            assert_eq!(dump(&target, table)?.len(), 1, "{table}");
        }
        drop((here, there, source, target));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// How a run ended, and what the source and the target then hold: every
    /// row of each table named.
    type Ran = (Result<Record, Error>, [Vec<Vec<String>>; 2]);

    /// Two files in step that enforce foreign keys, each holding `shape`.
    /// `change` is made in one, the source or else the target, and the two
    /// are synced twice: the first run's end is returned, and a first run
    /// that is done leaves the second nothing to move.
    fn after(
        name: &str,
        shape: &str,
        tables: &[&str],
        in_source: bool,
        change: &str,
    ) -> Result<Ran, Box<dyn std::error::Error>> {
        let dir =
            std::env::temp_dir().join(format!("smugglr-{name}-{in_source}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let shape = format!("PRAGMA foreign_keys = ON; {shape}");
        let source = sqlite(&dir.join("source.db"), &shape)?;
        let target = sqlite(&dir.join("target.db"), &shape)?;
        let options = Options {
            config_dir: Some(dir.join("config")),
            ..Options::default()
        };
        let mut here = LocalFile::open(dir.join("source.db"))?;
        let mut there = LocalFile::open(dir.join("target.db"))?;
        let held = |place| -> rusqlite::Result<Vec<Vec<String>>> {
            tables.iter().map(|table| dump(place, table)).collect()
        };
        sync(&mut here, &mut there, &options)?;
        let changed = if in_source { &source } else { &target };
        changed.execute_batch(change)?;
        let meant = held(changed)?;
        let run = sync(&mut here, &mut there, &options);
        let places = [held(&source)?, held(&target)?];
        let again = sync(&mut here, &mut there, &options);
        assert_eq!(held(changed)?, meant, "{name}: a sync undid the change");
        if matches!(&run, Ok(record) if record.status == Status::Done) {
            assert_eq!(again?.status, Status::Done, "{name}, again");
            assert_eq!([held(&source)?, held(&target)?], places, "{name}, again");
        }
        drop((here, there, source, target));
        let _ = std::fs::remove_dir_all(&dir);
        Ok((run, places))
    }

    /// Orgs, one with no member, and their members, by a foreign key with
    /// `action`.
    fn orgs(action: &str) -> String {
        format!(
            "CREATE TABLE org (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE); \
             CREATE TABLE member (id TEXT PRIMARY KEY, \
                 org TEXT NOT NULL REFERENCES Org(id) {action}); \
             INSERT INTO org VALUES ('o1', 'one'), ('o2', 'two'), ('o4', 'four'); \
             INSERT INTO member VALUES ('m1', 'o1'), ('m2', 'o1'), ('m3', 'o2');"
        )
    }

    const ORGS: &[&str] = &["org", "member"];
    /// An org deleted with its members.
    const FAMILY: &str = "DELETE FROM member WHERE org = 'o1'; DELETE FROM org WHERE id = 'o1';";
    /// Each member of an org moved to another, and the first org deleted.
    const MOVED: &str =
        "UPDATE member SET org = 'o2' WHERE org = 'o1'; DELETE FROM org WHERE id = 'o1';";

    /// Rows deleted and rows written in one run go each in their own order,
    /// whichever place they changed in (#707): one run is done, and both
    /// places hold what the changed one did.
    #[test]
    #[allow(clippy::too_many_lines)] // One table of cases.
    fn deletes_and_writes_each_go_in_their_own_order() -> Result<(), Box<dyn std::error::Error>> {
        let (plain, cascade) = (orgs(""), orgs("ON DELETE CASCADE"));
        let added = format!(
            "{FAMILY} INSERT INTO org VALUES ('o3', 'three'); \
             INSERT INTO member VALUES ('m4', 'o3');"
        );
        let moved_to_new = format!(
            "INSERT INTO org VALUES ('o3', 'three'); \
             UPDATE member SET org = 'o3' WHERE org = 'o1'; {}",
            "DELETE FROM org WHERE id = 'o1';"
        );
        let cats = "CREATE TABLE cat (id TEXT PRIMARY KEY, \
                 up TEXT REFERENCES cat(id) ON DELETE CASCADE); \
             CREATE TABLE item (id TEXT PRIMARY KEY, \
                 cat TEXT REFERENCES cat(id) ON DELETE CASCADE); \
             INSERT INTO cat VALUES ('p2', NULL), ('p9', NULL), ('a1', 'p9'); \
             INSERT INTO item VALUES ('i1', 'a1'), ('i2', 'a1');";
        let cycle = "CREATE TABLE user (id TEXT PRIMARY KEY, team TEXT REFERENCES team(id)); \
             CREATE TABLE team (id TEXT PRIMARY KEY, owner TEXT REFERENCES user(id)); \
             INSERT INTO user VALUES ('u1', NULL), ('u2', NULL); \
             INSERT INTO team VALUES ('t1', 'u1');";
        let deep = "CREATE TABLE c (id TEXT PRIMARY KEY); \
             CREATE TABLE a (id TEXT PRIMARY KEY, c TEXT NOT NULL REFERENCES c(id)); \
             CREATE TABLE b (id TEXT PRIMARY KEY, a TEXT NOT NULL REFERENCES a(id)); \
             INSERT INTO c VALUES ('c1'); INSERT INTO a VALUES ('a1', 'c1'); \
             INSERT INTO b VALUES ('b1', 'a1');";
        let posts = format!(
            "{cycle} CREATE TABLE post (id TEXT PRIMARY KEY, \
                 author TEXT NOT NULL REFERENCES user(id)); \
             CREATE TABLE comment (id TEXT PRIMARY KEY, \
                 post TEXT NOT NULL REFERENCES post(id)); \
             INSERT INTO post VALUES ('p1', 'u2'); INSERT INTO comment VALUES ('c1', 'p1');"
        );
        let tree = "CREATE TABLE cat (id TEXT PRIMARY KEY, \
                 up TEXT REFERENCES Cat(id) ON DELETE CASCADE); \
             INSERT INTO cat VALUES ('p1', NULL), ('p2', NULL), ('z1', 'p1'), ('z2', 'z1');";
        // A reply's key sorts after the comment it answers.
        let threads = |action| {
            format!(
                "CREATE TABLE post (id TEXT PRIMARY KEY); \
                 CREATE TABLE comment (id TEXT PRIMARY KEY, \
                     post TEXT NOT NULL REFERENCES post(id) {action}, \
                     reply_to TEXT REFERENCES comment(id)); \
                 INSERT INTO post VALUES ('p1'); \
                 INSERT INTO comment VALUES ('c1', 'p1', NULL), ('c2', 'p1', 'c1');"
            )
        };
        let (thread, thread_cascade) = (threads(""), threads("ON DELETE CASCADE"));
        let cases: [(&str, &str, &[&str], &str); 13] = [
            (
                "thread",
                &thread,
                &["post", "comment"],
                "DELETE FROM comment WHERE id = 'c2'; DELETE FROM comment; DELETE FROM post;",
            ),
            (
                "thread-cascade",
                &thread_cascade,
                &["post", "comment"],
                "DELETE FROM post;",
            ),
            (
                "cycle-deleted",
                cycle,
                &["user", "team"],
                "DELETE FROM team; DELETE FROM user WHERE id = 'u1';",
            ),
            (
                "below-a-cycle",
                &posts,
                &["user", "team", "post", "comment"],
                "DELETE FROM comment; DELETE FROM post; DELETE FROM user WHERE id = 'u2';",
            ),
            (
                "only-itself",
                tree,
                &["cat"],
                "UPDATE cat SET up = 'p2' WHERE id = 'z1'; DELETE FROM cat WHERE id = 'p1';",
            ),
            ("family-deleted", &plain, ORGS, FAMILY),
            ("one-added-one-deleted", &plain, ORGS, &added),
            ("child-moved", &plain, ORGS, MOVED),
            ("child-moved-cascade", &cascade, ORGS, MOVED),
            ("child-moved-to-new", &cascade, ORGS, &moved_to_new),
            (
                "self-reference",
                cats,
                &["cat", "item"],
                "UPDATE cat SET up = 'p2' WHERE id = 'a1'; DELETE FROM cat WHERE id = 'p9';",
            ),
            (
                "cycle",
                cycle,
                &["user", "team"],
                "UPDATE team SET owner = 'u2'; DELETE FROM user WHERE id = 'u1';",
            ),
            (
                "three-deep",
                deep,
                &["a", "b", "c"],
                "DELETE FROM b; DELETE FROM a; DELETE FROM c;",
            ),
        ];
        for (name, shape, tables, change) in cases {
            for in_source in [true, false] {
                let (run, [source, target]) = after(name, shape, tables, in_source, change)?;
                let run = run.map_err(|err| format!("{name}, {in_source}: {err}"))?;
                assert_eq!(run.status, Status::Done, "{name}, {in_source}");
                assert_eq!(source, target, "{name}, {in_source}");
            }
        }
        Ok(())
    }

    /// A parent deleted and its unique value given to another row, new or
    /// not, stops the run, since its delete waits for the writes; nothing
    /// is lost in either place (#707, the README's Places).
    #[test]
    fn a_deleted_parents_unique_value_given_to_another_row_stops()
    -> Result<(), Box<dyn std::error::Error>> {
        let childless = |key| {
            format!("DELETE FROM org WHERE id = 'o4'; INSERT INTO org VALUES ('{key}', 'four');")
        };
        let family = format!(
            "{FAMILY} INSERT INTO org VALUES ('o5', 'one'); \
             INSERT INTO member VALUES ('m5', 'o5');"
        );
        for (name, change) in [
            ("again-later", childless("o5")),
            ("again-earlier", childless("o0")),
            ("again-family", family),
            (
                "taken-by-another",
                "DELETE FROM org WHERE id = 'o4'; UPDATE org SET name = 'four' WHERE id = 'o2';"
                    .to_owned(),
            ),
        ] {
            for in_source in [true, false] {
                let (run, [source, target]) = after(name, &orgs(""), ORGS, in_source, &change)?;
                let Err(Error::CutOff { cause, .. }) = run else {
                    return Err(format!("{name}: {run:?}").into());
                };
                assert!(cause.to_string().contains("UNIQUE"), "{name}: {cause}");
                let other = if in_source { target } else { source };
                assert_eq!(
                    other.iter().map(Vec::len).collect::<Vec<_>>(),
                    [3, 3],
                    "{name}"
                );
            }
        }
        Ok(())
    }

    /// The record counts each table's deletes in the place they were made.
    #[test]
    fn the_record_counts_the_deletes_that_waited() -> Result<(), Box<dyn std::error::Error>> {
        let (run, _) = after("counts", &orgs(""), ORGS, true, FAMILY)?;
        let record = run?;
        for (table, count) in [("org", 1), ("member", 2)] {
            let TableRecord::Moved(moves) = &record.tables[table] else {
                return Err(format!("{table}: {:?}", record.tables[table]).into());
            };
            assert_eq!(moves.deleted_in_target.len(), count, "{table}");
            assert!(moves.deleted_in_source.is_empty(), "{table}");
        }
        Ok(())
    }

    /// A run cut off on a delete that waited stops that table, naming the
    /// rows it wrote there, and keeps the tables it finished.
    #[test]
    fn a_run_cut_off_on_a_delete_names_what_it_wrote() -> Result<(), Box<dyn std::error::Error>> {
        let shape = format!(
            "{} CREATE TRIGGER keep BEFORE DELETE ON org \
             BEGIN SELECT RAISE(ABORT, 'orgs are kept'); END;",
            orgs("")
        );
        let change = format!("DROP TRIGGER keep; {FAMILY} INSERT INTO org VALUES ('o3', 'three');");
        let (run, _) = after("cut", &shape, ORGS, true, &change)?;
        let Err(Error::CutOff { record, .. }) = run else {
            return Err(format!("{run:?}").into());
        };
        let TableRecord::Stopped { rows, .. } = &record.tables["org"] else {
            return Err(format!("{:?}", record.tables["org"]).into());
        };
        assert_eq!(
            rows.iter().map(|key| key.0.clone()).collect::<Vec<_>>(),
            [["'o3'"]]
        );
        assert!(matches!(
            &record.tables["member"],
            TableRecord::Moved(moves) if moves.deleted_in_target.len() == 2
        ));
        Ok(())
    }

    /// Orgs, their members and the members' badges, each child's foreign
    /// key cascading (#711).
    const BADGES: &str = "CREATE TABLE org (id TEXT PRIMARY KEY); \
         CREATE TABLE member (id TEXT PRIMARY KEY, \
             org TEXT NOT NULL REFERENCES org(id) ON DELETE CASCADE, note TEXT); \
         CREATE TABLE badge (id TEXT PRIMARY KEY, \
             member TEXT NOT NULL REFERENCES member(id) ON DELETE CASCADE, art BLOB); \
         INSERT INTO org VALUES ('o1'), ('o2'); \
         INSERT INTO member VALUES ('m1', 'o1', NULL), ('m2', 'o2', NULL); \
         INSERT INTO badge VALUES ('b1', 'm1', NULL);";
    const BADGE_TABLES: &[&str] = &["org", "member", "badge"];
    /// A member moved to another org, and its old org deleted.
    const MOVED_AWAY: &str =
        "UPDATE member SET org = 'o2' WHERE id = 'm1'; DELETE FROM org WHERE id = 'o1';";

    /// Two files in step holding BADGES, enforcing foreign keys. `change` is
    /// made in one, the source or else the target, and `other` in the other;
    /// then each of `runs` syncs them. Each run's end, with what the source
    /// and the target then hold.
    fn badges(
        name: &str,
        in_source: bool,
        (change, other): (&str, &str),
        runs: &[Options],
    ) -> Result<Vec<Ran>, Box<dyn std::error::Error>> {
        let dir =
            std::env::temp_dir().join(format!("smugglr-{name}-{in_source}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let shape = format!("PRAGMA foreign_keys = ON; {BADGES}");
        let source = sqlite(&dir.join("source.db"), &shape)?;
        let target = sqlite(&dir.join("target.db"), &shape)?;
        let config = |options: &Options| Options {
            config_dir: Some(dir.join("config")),
            ..options.clone()
        };
        let mut here = LocalFile::open(dir.join("source.db"))?;
        let mut there = LocalFile::open(dir.join("target.db"))?;
        let held = |place| -> rusqlite::Result<Vec<Vec<String>>> {
            BADGE_TABLES
                .iter()
                .map(|table| dump(place, table))
                .collect()
        };
        sync(&mut here, &mut there, &config(&Options::default()))?;
        let (changed, unchanged) = if in_source {
            (&source, &target)
        } else {
            (&target, &source)
        };
        changed.execute_batch(change)?;
        unchanged.execute_batch(other)?;
        let mut ran = Vec::new();
        for options in runs {
            let run = sync(&mut here, &mut there, &config(options));
            ran.push((run, [held(&source)?, held(&target)?]));
        }
        drop((here, there, source, target));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(ran)
    }

    /// The keys a held table's record names, and the tables its why names.
    fn held_rows(record: &Record, table: &str) -> Result<Vec<Vec<String>>, String> {
        match &record.tables[table] {
            TableRecord::Stopped { rows, why, .. } if why.contains("holds these deletes") => {
                Ok(rows.iter().map(|key| key.0.clone()).collect())
            }
            other => Err(format!("{table}: {other:?}")),
        }
    }

    /// A parent's delete waits while a table that references it is left out
    /// of the run, and is made by the first run that syncs every table; no
    /// row is lost, whichever place changed (#711).
    #[test]
    fn a_parents_delete_waits_for_a_table_left_out() -> Result<(), Box<dyn std::error::Error>> {
        let only_org = Options {
            tables: vec!["org".to_owned()],
            ..Options::default()
        };
        let dry = Options {
            dryrun: true,
            ..only_org.clone()
        };
        for in_source in [true, false] {
            let ran = badges(
                "left-out",
                in_source,
                (MOVED_AWAY, ""),
                &[dry.clone(), only_org.clone(), Options::default()],
            )?;
            let [
                (preview, _),
                (left_out, [source, target]),
                (all, [after, after_too]),
            ] = <[Ran; 3]>::try_from(ran).map_err(|_| "three runs")?;
            let (preview, left_out, all) = (preview?, left_out?, all?);
            assert_eq!(preview.status, Status::Preview, "{in_source}");
            assert_eq!(held_rows(&preview, "org")?, [["'o1'"]], "{in_source}");
            assert_eq!(held_rows(&left_out, "org")?, [["'o1'"]], "{in_source}");
            let TableRecord::Stopped { why, moved, .. } = &left_out.tables["org"] else {
                return Err("org".into());
            };
            assert!(why.contains("badge, member"), "{why}");
            assert_eq!(*moved, None, "{in_source}");
            // Exit 3: stopped, and nothing written.
            assert_eq!(left_out.status, Status::Stopped, "{in_source}");
            assert!(!left_out.wrote(), "{in_source}");
            for place in [&source, &target] {
                assert_eq!(place[1].len(), 2, "{in_source}: members {place:?}");
                assert_eq!(place[2].len(), 1, "{in_source}: badges {place:?}");
            }
            assert_eq!(all.status, Status::Done, "{in_source}");
            assert_eq!(after, after_too, "{in_source}");
            assert_eq!(after[0].len(), 1, "{in_source}: orgs {after:?}");
            assert_eq!(after[2].len(), 1, "{in_source}: badges {after:?}");
        }
        Ok(())
    }

    /// A table stopped on a row changed in both places holds the deletes of
    /// the tables it references; the parent table's other rows are written,
    /// and once the stop is settled no row is lost (#711).
    #[test]
    fn a_stopped_child_holds_its_parents_deletes() -> Result<(), Box<dyn std::error::Error>> {
        let change = format!(
            "{MOVED_AWAY} INSERT INTO org VALUES ('o3'); \
             UPDATE member SET note = 'here' WHERE id = 'm2';"
        );
        let other = "UPDATE member SET note = 'there' WHERE id = 'm2';";
        for in_source in [true, false] {
            let keep = Options {
                sync_mode: if in_source {
                    SyncMode::Source
                } else {
                    SyncMode::Target
                },
                ..Options::default()
            };
            let dry = Options {
                dryrun: true,
                ..Options::default()
            };
            let ran = badges(
                "stopped-child",
                in_source,
                (&change, other),
                &[dry, Options::default(), keep],
            )?;
            let [(preview, _), (stopped, _), (settled, [source, target])] =
                <[Ran; 3]>::try_from(ran).map_err(|_| "three runs")?;
            let (preview, stopped, settled) = (preview?, stopped?, settled?);
            assert_eq!(held_rows(&preview, "org")?, [["'o1'"]], "{in_source}");
            // A preview writes nothing, though it would move a row (exit 3).
            assert!(!preview.wrote(), "{in_source}");
            assert!(
                preview.to_string().contains("    would move: "),
                "{preview}"
            );
            assert_eq!(held_rows(&stopped, "org")?, [["'o1'"]], "{in_source}");
            let TableRecord::Stopped {
                moved: Some(moves), ..
            } = &stopped.tables["org"]
            else {
                return Err(format!("{:?}", stopped.tables["org"]).into());
            };
            assert_eq!(moves.to_target + moves.to_source, 1, "{in_source}");
            // Exit 4: it wrote, and is not done; no table moved whole.
            assert_eq!(stopped.status, Status::Stopped, "{in_source}");
            assert!(stopped.wrote(), "{in_source}");
            assert_eq!(settled.status, Status::Done, "{in_source}");
            assert_eq!(source, target, "{in_source}");
            assert_eq!(
                source.iter().map(Vec::len).collect::<Vec<_>>(),
                [2, 2, 1],
                "{in_source}: {source:?}"
            );
        }
        Ok(())
    }

    /// A row refused for its value, which the other place holds, holds the
    /// deletes of the tables its table references, in a dry run too (#711,
    /// #716).
    #[test]
    fn a_refused_child_holds_its_parents_deletes() -> Result<(), Box<dyn std::error::Error>> {
        let change = format!("{MOVED_AWAY} UPDATE badge SET art = zeroblob(64) WHERE id = 'b1';");
        let small = Options {
            max_value: Some(16),
            ..Options::default()
        };
        let dry = Options {
            dryrun: true,
            ..small.clone()
        };
        for in_source in [true, false] {
            let ran = badges(
                "refused-child",
                in_source,
                (&change, ""),
                &[dry.clone(), small.clone(), Options::default()],
            )?;
            let [(preview, _), (refused, _), (all, [source, target])] =
                <[Ran; 3]>::try_from(ran).map_err(|_| "three runs")?;
            let (preview, refused, all) = (preview?, refused?, all?);
            assert_eq!(held_rows(&preview, "org")?, [["'o1'"]], "{in_source}");
            assert_eq!(held_rows(&refused, "org")?, [["'o1'"]], "{in_source}");
            assert_eq!(refused.refused.len(), 1, "{in_source}");
            assert_eq!(all.status, Status::Done, "{in_source}");
            assert_eq!(source, target, "{in_source}");
            assert_eq!(
                source.iter().map(Vec::len).collect::<Vec<_>>(),
                [1, 2, 1],
                "{in_source}: {source:?}"
            );
        }
        Ok(())
    }

    /// Two files in step holding `shape`, both enforcing foreign keys, synced
    /// under a config of their own (#715, #716, #717).
    struct Pair {
        dir: std::path::PathBuf,
        files: [rusqlite::Connection; 2],
        tables: Vec<&'static str>,
    }

    impl Pair {
        fn new(
            name: &str,
            shape: &str,
            tables: &[&'static str],
        ) -> Result<Self, Box<dyn std::error::Error>> {
            let dir = std::env::temp_dir().join(format!("smugglr-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir)?;
            let shape = format!("PRAGMA foreign_keys = ON; {shape}");
            let files = [
                sqlite(&dir.join("source.db"), &shape)?,
                sqlite(&dir.join("target.db"), &shape)?,
            ];
            let pair = Self {
                dir,
                files,
                tables: tables.to_vec(),
            };
            pair.sync(&Options::default())?;
            Ok(pair)
        }

        /// Runs `sql` in the source, or else the target.
        fn sql(&self, in_source: bool, sql: &str) -> rusqlite::Result<()> {
            self.files[usize::from(!in_source)].execute_batch(sql)
        }

        /// Syncs the two files once, the source through `wrap`.
        fn sync_through(
            &self,
            options: &Options,
            wrap: impl FnOnce(LocalFile) -> Box<dyn Place>,
        ) -> Result<Record, Error> {
            let options = Options {
                config_dir: Some(self.dir.join("config")),
                ..options.clone()
            };
            let mut here = wrap(LocalFile::open(self.dir.join("source.db"))?);
            let mut there = LocalFile::open(self.dir.join("target.db"))?;
            sync(&mut *here, &mut there, &options)
        }

        fn sync(&self, options: &Options) -> Result<Record, Error> {
            self.sync_through(options, |place| Box::new(place))
        }

        /// Every row of each table, in the source and the target.
        fn held(&self) -> rusqlite::Result<[Vec<Vec<String>>; 2]> {
            let rows = |file| -> rusqlite::Result<Vec<Vec<String>>> {
                self.tables.iter().map(|table| dump(file, table)).collect()
            };
            Ok([rows(&self.files[0])?, rows(&self.files[1])?])
        }
    }

    impl Drop for Pair {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// Orgs and their members, cascading.
    const ORG_MEMBERS: &str = "CREATE TABLE org (id TEXT PRIMARY KEY); \
         CREATE TABLE member (id TEXT PRIMARY KEY, \
             org TEXT NOT NULL REFERENCES org(id) ON DELETE CASCADE); \
         INSERT INTO org VALUES ('o1'), ('o2'); \
         INSERT INTO member VALUES ('m1', 'o1'), ('m3', 'o2');";

    /// The keys a stopped table's record names, and its why.
    fn stopped_rows(record: &Record, table: &str) -> Result<(Vec<Vec<String>>, String), String> {
        match &record.tables[table] {
            TableRecord::Stopped { rows, why, .. } => {
                Ok((rows.iter().map(|key| key.0.clone()).collect(), why.clone()))
            }
            other => Err(format!("{table}: {other:?}")),
        }
    }

    /// A parent deleted in one place while the other points a child at it
    /// stops the child by name, holds the delete, loses nothing and is not
    /// cut off, run after run; settled by hand either way, the next run is
    /// done (#715).
    #[test]
    fn a_child_pointed_at_a_parent_deleted_elsewhere_stops_by_name()
    -> Result<(), Box<dyn std::error::Error>> {
        let dry = Options {
            dryrun: true,
            ..Options::default()
        };
        for in_source in [true, false] {
            for put_back in [true, false] {
                let pair = Pair::new("orphan", ORG_MEMBERS, &["org", "member"])?;
                pair.sql(in_source, "DELETE FROM org WHERE id = 'o1';")?;
                pair.sql(!in_source, "UPDATE member SET org = 'o1' WHERE id = 'm3';")?;
                let preview = pair.sync(&dry)?;
                assert_eq!(stopped_rows(&preview, "member")?.0, [["'m3'"]]);
                assert_eq!(held_rows(&preview, "org")?, [["'o1'"]]);
                for run in 0..2 {
                    let record = pair.sync(&Options::default())?;
                    let (rows, why) = stopped_rows(&record, "member")?;
                    assert_eq!(rows, [["'m3'"]], "{in_source}, {run}");
                    assert!(why.contains("reference rows of org"), "{why}");
                    assert_eq!(held_rows(&record, "org")?, [["'o1'"]], "{in_source}, {run}");
                    // The place that kept o1 keeps m3 under it.
                    let kept = &pair.held()?[usize::from(in_source)];
                    assert_eq!(kept[0].len(), 2, "{in_source}, {run}: {kept:?}");
                    assert_eq!(kept[1].len(), 1, "{in_source}, {run}: {kept:?}");
                    assert!(kept[1][0].contains("o1"), "{in_source}, {run}: {kept:?}");
                }
                if put_back {
                    pair.sql(in_source, "INSERT INTO org VALUES ('o1');")?;
                } else {
                    pair.sql(!in_source, "UPDATE member SET org = 'o2' WHERE id = 'm3';")?;
                }
                let settled = pair.sync(&Options::default())?;
                assert_eq!(settled.status, Status::Done, "{in_source}, {put_back}");
                let [source, target] = pair.held()?;
                assert_eq!(source, target, "{in_source}, {put_back}");
                assert_eq!(source[0].len(), if put_back { 2 } else { 1 }, "{source:?}");
                assert_eq!(source[1].len(), 1, "{source:?}");
            }
        }
        Ok(())
    }

    /// A row new to the place it is refused from, for its value, holds no
    /// delete: in a table that references itself, or another's, in a dry run
    /// too (#716).
    #[test]
    fn a_new_row_refused_for_its_value_holds_nothing() -> Result<(), Box<dyn std::error::Error>> {
        let small = Options {
            max_value: Some(16),
            ..Options::default()
        };
        let dry = Options {
            dryrun: true,
            ..small.clone()
        };
        let cats = "CREATE TABLE cat (id TEXT PRIMARY KEY, \
                 parent TEXT REFERENCES cat(id) ON DELETE CASCADE, art BLOB); \
             INSERT INTO cat VALUES ('c1', NULL, NULL), ('c2', 'c1', NULL);";
        for in_source in [true, false] {
            let pair = Pair::new("refused-new", cats, &["cat"])?;
            pair.sql(
                in_source,
                "DELETE FROM cat WHERE id = 'c2'; \
                 INSERT INTO cat VALUES ('c9', 'c1', zeroblob(64));",
            )?;
            let preview = pair.sync(&dry)?;
            assert!(
                matches!(preview.tables["cat"], TableRecord::WouldMove(_)),
                "{in_source}: {preview}"
            );
            let record = pair.sync(&small)?;
            assert_eq!(record.status, Status::Done, "{in_source}: {record}");
            assert_eq!(record.refused.len(), 1, "{in_source}");
            let other = &pair.held()?[usize::from(in_source)];
            assert_eq!(other[0].len(), 1, "{in_source}: {other:?}");

            let pair = Pair::new("refused-new-child", BADGES, BADGE_TABLES)?;
            pair.sql(
                in_source,
                &format!("{MOVED_AWAY} INSERT INTO badge VALUES ('b2', 'm2', zeroblob(64));"),
            )?;
            let preview = pair.sync(&dry)?;
            assert!(
                matches!(preview.tables["org"], TableRecord::WouldMove(_)),
                "{in_source}: {preview}"
            );
            let record = pair.sync(&small)?;
            assert_eq!(record.status, Status::Done, "{in_source}: {record}");
            assert_eq!(record.refused.len(), 1, "{in_source}");
            let [source, target] = pair.held()?;
            assert_eq!(source[0], target[0], "{in_source}: orgs");
            assert_eq!(source[0].len(), 1, "{in_source}: {source:?}");
        }
        Ok(())
    }

    /// A row refused for its value holds the deletes of the rows above it in
    /// the place that has it, where their cascade would take the only copy:
    /// whichever place that is, through a chain of foreign keys, in a table
    /// that references itself, in every mode and in a dry run (#755). Once the
    /// row references one both places hold, and `max_value` lets it through,
    /// the next run is done.
    #[test]
    #[allow(clippy::too_many_lines)] // One rule, every way round.
    fn a_refused_row_is_not_taken_by_a_cascade() -> Result<(), Box<dyn std::error::Error>> {
        // The shape and its tables, the delete, the row beneath it, and each
        // table held with its rows.
        type Case<'a> = (
            &'a str,
            &'a [&'static str],
            &'a str,
            &'a str,
            &'a [(&'a str, &'a str)],
        );
        const LARGE: &str = "zeroblob(64)";
        let albums = "CREATE TABLE artist (id TEXT PRIMARY KEY, at INTEGER); \
             CREATE TABLE album (id TEXT PRIMARY KEY, artist TEXT NOT NULL \
                 REFERENCES artist(id) ON DELETE CASCADE, at INTEGER); \
             CREATE TABLE track (id TEXT PRIMARY KEY, album TEXT NOT NULL \
                 REFERENCES album(id) ON DELETE CASCADE, notes BLOB, at INTEGER); \
             INSERT INTO artist VALUES ('r1', 1), ('r2', 1), ('r3', 1); \
             INSERT INTO album VALUES ('a1', 'r1', 1), ('a2', 'r2', 1);";
        let threads = "CREATE TABLE cat (id TEXT PRIMARY KEY, \
                 parent TEXT REFERENCES cat(id) ON DELETE CASCADE, notes BLOB, at INTEGER); \
             INSERT INTO cat VALUES ('c1', NULL, NULL, 1), ('c2', NULL, NULL, 1);";
        let track = format!("INSERT INTO track VALUES ('big', 'a1', {LARGE}, 2)");
        let cat = format!("INSERT INTO cat VALUES ('big', 'c1', {LARGE}, 2)");
        let cases: [Case; 3] = [
            (
                albums,
                &["artist", "album", "track"],
                "DELETE FROM album WHERE id = 'a1'",
                &track,
                &[("album", "'a1'")],
            ),
            (
                albums,
                &["artist", "album", "track"],
                "DELETE FROM artist WHERE id = 'r1'",
                &track,
                &[("artist", "'r1'"), ("album", "'a1'")],
            ),
            (
                threads,
                &["cat"],
                "DELETE FROM cat WHERE id = 'c1'",
                &cat,
                &[("cat", "'c1'")],
            ),
        ];
        for (shape, tables, delete, row, stopped) in cases {
            for in_source in [true, false] {
                for sync_mode in [
                    SyncMode::Stop,
                    SyncMode::Source,
                    SyncMode::Target,
                    SyncMode::Last,
                ] {
                    let case = format!("{delete}, {in_source}, {sync_mode:?}");
                    let pair = Pair::new("refused-cascade", shape, tables)?;
                    pair.sql(in_source, delete)?;
                    pair.sql(!in_source, row)?;
                    let kept = usize::from(in_source);
                    let before = pair.held()?[kept].clone();
                    let small = Options {
                        max_value: Some(16),
                        sync_mode,
                        steering: smugglr_core::steering::Steering {
                            all: Some("at".to_owned()),
                            ..Default::default()
                        },
                        ..Options::default()
                    };
                    let dry = Options {
                        dryrun: true,
                        ..small.clone()
                    };
                    let preview = pair.sync(&dry)?;
                    // Run after run, the same.
                    for record in [preview, pair.sync(&small)?, pair.sync(&small)?] {
                        assert_ne!(record.status, Status::Done, "{case}: {record}");
                        assert_eq!(record.refused.len(), 1, "{case}: {record}");
                        for (table, key) in stopped {
                            assert_eq!(held_rows(&record, table)?, [[*key]], "{case}");
                        }
                    }
                    assert_eq!(pair.held()?[kept], before, "{case}");
                    let large = Options {
                        max_value: None,
                        ..small
                    };
                    // Carried now, the row names the parent that is gone, and
                    // the person settles it.
                    let settle = if shape == albums {
                        "UPDATE track SET album = 'a2' WHERE id = 'big'"
                    } else {
                        "UPDATE cat SET parent = 'c2' WHERE id = 'big'"
                    };
                    pair.sql(!in_source, settle)?;
                    let record = pair.sync(&large)?;
                    assert_eq!(record.status, Status::Done, "{case}: {record}");
                    let [source, target] = pair.held()?;
                    assert_eq!(source, target, "{case}");
                    assert_eq!(
                        source[tables.len() - 1].len(),
                        before[tables.len() - 1].len() - usize::from(shape == threads),
                        "{case}"
                    );
                }
            }
        }
        Ok(())
    }

    /// Of deletes going both ways, only those into the place that has the
    /// refused row wait (#755).
    #[test]
    fn a_refused_row_holds_deletes_only_where_it_is() -> Result<(), Box<dyn std::error::Error>> {
        let small = Options {
            max_value: Some(16),
            ..Options::default()
        };
        let dry = Options {
            dryrun: true,
            ..small.clone()
        };
        let shape = format!(
            "{BADGES} INSERT INTO org VALUES ('o3'), ('o4'); \
             INSERT INTO member VALUES ('m3', 'o3', NULL);"
        );
        for in_source in [true, false] {
            let pair = Pair::new("refused-sides", &shape, BADGE_TABLES)?;
            pair.sql(in_source, "DELETE FROM org WHERE id = 'o3';")?;
            pair.sql(
                !in_source,
                "DELETE FROM org WHERE id = 'o4'; \
                 INSERT INTO badge VALUES ('b3', 'm3', zeroblob(64));",
            )?;
            for options in [&dry, &small] {
                let record = pair.sync(options)?;
                assert_eq!(
                    held_rows(&record, "org")?,
                    [["'o3'"]],
                    "{in_source}: {record}"
                );
                assert_eq!(held_rows(&record, "member")?, [["'m3'"]], "{in_source}");
                let TableRecord::Stopped { moved, .. } = &record.tables["org"] else {
                    return Err("org".into());
                };
                let moved = moved.as_ref().ok_or("the other delete is not counted")?;
                let made = moved.deleted_in_target.len() + moved.deleted_in_source.len();
                assert_eq!(made, 1, "{in_source}: {record}");
            }
            let held = pair.held()?;
            let (without, with) = (
                &held[usize::from(!in_source)],
                &held[usize::from(in_source)],
            );
            assert_eq!(without[0].len(), 2, "{in_source}: {without:?}");
            assert_eq!(with[0].len(), 3, "{in_source}: {with:?}");
            assert_eq!(with[2].len(), 2, "{in_source}: {with:?}");
        }
        Ok(())
    }

    /// A row stopped, or refused for its value, stops the rows that reference
    /// it, in its own table or another, rather than cutting the run off; a
    /// dry run names the same rows (#715).
    #[test]
    fn a_row_beneath_a_row_not_written_stops_too() -> Result<(), Box<dyn std::error::Error>> {
        // Each case: its name and shape, the change in one place and the
        // other, the tables it holds, those that stop, and the options.
        type Case<'a> = (
            &'a str,
            &'a str,
            &'a str,
            &'a str,
            &'a [&'static str],
            &'a [&'a str],
            Options,
        );
        let threads = "CREATE TABLE cat (id TEXT PRIMARY KEY, \
                 parent TEXT REFERENCES cat(id) ON DELETE CASCADE); \
             INSERT INTO cat VALUES ('c1', NULL), ('c2', 'c1');";
        let deeper = format!(
            "{ORG_MEMBERS} CREATE TABLE badge (id TEXT PRIMARY KEY, \
                 member TEXT NOT NULL REFERENCES member(id) ON DELETE CASCADE);"
        );
        let logos = format!("{ORG_MEMBERS} ALTER TABLE org ADD COLUMN logo BLOB;");
        let small = Options {
            max_value: Some(16),
            ..Options::default()
        };
        let cases: [Case; 3] = [
            (
                "thread",
                threads,
                "DELETE FROM cat WHERE id = 'c2';",
                "INSERT INTO cat VALUES ('c9', 'c2'), ('c10', 'c9');",
                &["cat"],
                &["cat"],
                Options::default(),
            ),
            (
                "grandchild",
                &deeper,
                "DELETE FROM org WHERE id = 'o1';",
                "INSERT INTO member VALUES ('m9', 'o1'); INSERT INTO badge VALUES ('b9', 'm9');",
                &["org", "member", "badge"],
                &["member", "badge"],
                Options::default(),
            ),
            (
                "refused-parent",
                &logos,
                "",
                "INSERT INTO org VALUES ('o9', zeroblob(64)); \
                 INSERT INTO member VALUES ('m9', 'o9'), ('m2', 'o1');",
                &["org", "member"],
                &["member"],
                small,
            ),
        ];
        for (name, shape, here, there, tables, stopped, options) in cases {
            for in_source in [true, false] {
                let pair = Pair::new(name, shape, tables)?;
                pair.sql(in_source, here)?;
                pair.sql(!in_source, there)?;
                let preview = pair.sync(&Options {
                    dryrun: true,
                    ..options.clone()
                })?;
                let record = pair.sync(&options)?;
                for table in stopped {
                    let (rows, _) = stopped_rows(&record, table)?;
                    assert!(!rows.is_empty(), "{name}, {in_source}, {table}: {record}");
                    assert_eq!(
                        stopped_rows(&preview, table)?.0,
                        rows,
                        "{name}, {in_source}, {table}: {preview}"
                    );
                }
            }
        }
        Ok(())
    }

    /// A reference the place matches by its column's collation or affinity
    /// is there, though its text differs from the row's (#715).
    #[test]
    fn a_reference_matched_by_the_place_is_there() -> Result<(), Box<dyn std::error::Error>> {
        let cases = [
            (
                "nocase",
                "CREATE TABLE org (id TEXT PRIMARY KEY COLLATE NOCASE); \
                 CREATE TABLE member (id TEXT PRIMARY KEY, org TEXT REFERENCES org(id)); \
                 INSERT INTO org VALUES ('o1');",
                "INSERT INTO member VALUES ('m1', 'O1');",
            ),
            (
                "affinity",
                "CREATE TABLE org (id INT PRIMARY KEY); \
                 CREATE TABLE member (id TEXT PRIMARY KEY, org REFERENCES org(id)); \
                 INSERT INTO org VALUES (1);",
                "INSERT INTO member VALUES ('m1', '1.0'), ('m2', '+1');",
            ),
        ];
        for (name, shape, change) in cases {
            let pair = Pair::new(name, shape, &["org", "member"])?;
            pair.sql(false, change)?;
            let record = pair.sync(&Options::default())?;
            assert_eq!(record.status, Status::Done, "{name}: {record}");
            let [source, target] = pair.held()?;
            assert_eq!(source, target, "{name}");
        }
        Ok(())
    }

    /// The source as it is, except that the rows of one table read as gone,
    /// as when they change while the run reads them.
    struct Skipping(LocalFile, &'static str);

    impl Place for Skipping {
        fn address(&self) -> &str {
            self.0.address()
        }
        fn tables(&mut self) -> Result<Vec<Table>, PlaceError> {
            self.0.tables()
        }
        fn hashes(&mut self, table: &Table) -> Result<Vec<(Key, [u8; 16])>, PlaceError> {
            self.0.hashes(table)
        }
        fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, PlaceError> {
            if table.name == self.1 {
                Ok(Vec::new())
            } else {
                self.0.rows(table, keys)
            }
        }
        fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, PlaceError> {
            self.0.write(table, changes)
        }
        fn parents(&mut self, table: &str) -> Result<Vec<String>, PlaceError> {
            self.0.parents(table)
        }
        fn foreign_keys(
            &mut self,
            table: &str,
        ) -> Result<Vec<smugglr_place::ForeignKey>, PlaceError> {
            self.0.foreign_keys(table)
        }
    }

    /// A write skipped because its row changed while the run read it holds
    /// the deletes of the tables its table references; the next run makes
    /// them and is done (#717).
    #[test]
    fn a_write_skipped_mid_run_holds_its_parents_deletes() -> Result<(), Box<dyn std::error::Error>>
    {
        let pair = Pair::new("skipped", ORG_MEMBERS, &["org", "member"])?;
        pair.sql(
            true,
            "UPDATE member SET org = 'o2' WHERE id = 'm1'; DELETE FROM org WHERE id = 'o1';",
        )?;
        let skipped = pair.sync_through(&Options::default(), |place| {
            Box::new(Skipping(place, "member"))
        })?;
        assert_eq!(held_rows(&skipped, "org")?, [["'o1'"]]);
        assert_ne!(skipped.status, Status::Done);
        assert_eq!(pair.held()?[1][1].len(), 2, "the target kept m1");
        let again = pair.sync(&Options::default())?;
        assert_eq!(again.status, Status::Done, "{again}");
        let [source, target] = pair.held()?;
        assert_eq!(source, target);
        assert_eq!(source[1].len(), 2, "{source:?}");
        Ok(())
    }

    /// A table referenced only by tables the run ignores deletes as before:
    /// an ignored table is each place's own (FR-SMUGGLR-066, #711).
    #[test]
    fn a_table_referenced_only_by_ignored_tables_deletes() -> Result<(), Box<dyn std::error::Error>>
    {
        let ignoring = Options {
            ignore: vec!["member".to_owned(), "badge".to_owned()],
            ..Options::default()
        };
        for in_source in [true, false] {
            let ran = badges(
                "ignored-child",
                in_source,
                (MOVED_AWAY, ""),
                std::slice::from_ref(&ignoring),
            )?;
            let [(run, [source, target])] = <[Ran; 1]>::try_from(ran).map_err(|_| "one run")?;
            assert_eq!(run?.status, Status::Done, "{in_source}");
            assert_eq!(source[0], target[0], "{in_source}");
            assert_eq!(source[0].len(), 1, "{in_source}: {source:?}");
        }
        Ok(())
    }

    /// During a first sync of 500,000 rows another connection's write to
    /// the target commits within a second: it waits for one chunk, never
    /// the whole sync (#580).
    #[test]
    fn another_write_to_the_target_commits_while_a_first_sync_runs()
    -> Result<(), Box<dyn std::error::Error>> {
        let rows = 500_000;
        let dir = std::env::temp_dir().join(format!("smugglr-chunked-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let shape = "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT); \
                     CREATE TABLE visits (id TEXT PRIMARY KEY);";
        sqlite(
            &dir.join("source.db"),
            &format!(
                "{shape} WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
                 WHERE i < {rows}) INSERT INTO notes SELECT 'n' || i, 'body ' || i FROM n;"
            ),
        )?;
        let target = sqlite(&dir.join("target.db"), shape)?;
        let options = Options {
            config_dir: Some(dir.join("config")),
            max_wire: Some(u64::MAX),
            ..Options::default()
        };
        let paths = (dir.join("source.db"), dir.join("target.db"));
        let syncing = std::thread::spawn(move || -> Result<(), String> {
            let open = |path| LocalFile::open(path).map_err(|err| err.to_string());
            let (mut here, mut there) = (open(&paths.0)?, open(&paths.1)?);
            sync(&mut here, &mut there, &options)
                .map(|_| ())
                .map_err(|err| err.to_string())
        });
        let count =
            || target.query_row("SELECT count(*) FROM notes", [], |row| row.get::<_, i64>(0));
        // Once the sync has written its first chunk, and while it writes the
        // rest.
        while count()? == 0 && !syncing.is_finished() {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let start = std::time::Instant::now();
        target.execute("INSERT INTO visits VALUES ('v1')", [])?;
        let took = start.elapsed();
        let written = count()?;
        syncing.join().map_err(|_| "the sync panicked")??;
        println!("the write committed in {took:?}, with {written} rows synced");
        assert!(written < rows, "the sync was done before the write began");
        assert!(
            took < std::time::Duration::from_secs(1),
            "the write took {took:?}"
        );
        drop(target);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
