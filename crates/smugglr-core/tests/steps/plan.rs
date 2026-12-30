//! Steps for the plan and the record: two places simulated in memory, synced
//! by the same `plan` the CLI runs, each write applied with the other side's
//! copy, and the record made from the plans by the same `record::table`.
//! Tables are set aside by the same `Ignore` the CLI runs, and under
//! `--sync-mode last` steering values are read and tables lacking a steering
//! column refused by the same `Steering` and `plan_steered`.

use std::collections::BTreeMap;

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};
use serde_json::Value;
use smugglr_core::change::Op;
use smugglr_core::ignore::Ignore;
use smugglr_core::plan::{
    Hashes, Plan, Side, Steered, SyncMode, changed_in_both, not_read_back, plan_steered,
};
use smugglr_core::record::{self, Record};
use smugglr_core::row_hash::row_hash;
use smugglr_core::steering::{Steering, needs_steering};

/// One table's rows by key, each row its columns' `quote()` text.
pub(crate) type Rows = BTreeMap<Vec<String>, Vec<String>>;

/// A place: its tables' rows by table name.
pub(crate) type Tables = BTreeMap<String, Rows>;

/// Two places, the pair's memory, the last record, and the row a scenario
/// watches (its table and key).
#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Pair {
    pub(crate) source: Slot<Tables>,
    pub(crate) target: Slot<Tables>,
    memory: Slot<BTreeMap<String, Hashes>>,
    pub(crate) record: Slot<Value>,
    watched: Slot<(String, Vec<String>)>,
    /// The target keeps each written row with its text upper-cased.
    alters: Slot<bool>,
    /// Both places as they were before the last run.
    pub(crate) before: Slot<(Tables, Tables)>,
    /// The config's ignore list.
    pub(crate) ignore: Slot<Vec<String>>,
    /// Tables whose database hands out their keys.
    self_keyed: Slot<Vec<String>>,
    /// Each table's column names; a table not here has [`COLUMNS`].
    pub(crate) columns: Slot<BTreeMap<String, Vec<String>>>,
    /// The steering columns the config names.
    pub(crate) steering: Slot<Steering>,
    /// What a run refused with instead of syncing.
    pub(crate) refused: Slot<String>,
}

/// The columns of a table whose columns a scenario does not name.
const COLUMNS: [&str; 2] = ["id", "body"];

#[fixture]
pub(crate) fn pair() -> Pair {
    Pair::default()
}

pub(crate) fn key(id: &str) -> Vec<String> {
    vec![format!("'{id}'")]
}

pub(crate) fn row(id: &str, body: &str) -> Vec<String> {
    vec![format!("'{id}'"), format!("'{body}'")]
}

fn hashes(rows: &Rows) -> Hashes {
    rows.iter()
        .map(|(key, row)| {
            let columns: Vec<&str> = row.iter().map(String::as_str).collect();
            (key.clone(), row_hash(&columns))
        })
        .collect()
}

/// The columns of `table`, as the scenario names them.
fn columns(pair: &Pair, table: &str) -> Vec<String> {
    pair.columns
        .get()
        .and_then(|columns| columns.get(table).cloned())
        .unwrap_or_else(|| COLUMNS.map(str::to_owned).to_vec())
}

/// Under `--sync-mode last`, the error for the tables `names` (less those
/// self-keyed) that have no steering column, if any.
fn refusal(pair: &Pair, mode: SyncMode, names: &[String], self_keyed: &[String]) -> Option<String> {
    if mode != SyncMode::Last {
        return None;
    }
    let all: Vec<(&String, Vec<String>)> = names
        .iter()
        .filter(|name| !self_keyed.contains(name))
        .map(|name| (name, columns(pair, name)))
        .collect();
    let lacking = pair.steering.get().unwrap_or_default().lacking(
        all.iter()
            .map(|(name, cols)| (name.as_str(), cols.as_slice())),
    );
    (!lacking.is_empty()).then(|| needs_steering(&lacking))
}

/// Under `--sync-mode last`, the steering values in each place of the rows
/// of `table` changed in both.
fn steered(
    pair: &Pair,
    mode: SyncMode,
    table: &str,
    (here, there): (&Rows, &Rows),
    last: &Hashes,
) -> Steered {
    let mut steered = Steered::new();
    let column = pair
        .steering
        .get()
        .unwrap_or_default()
        .column(table)
        .and_then(|column| columns(pair, table).iter().position(|c| c == column));
    let (SyncMode::Last, Some(column)) = (mode, column) else {
        return steered;
    };
    for key in changed_in_both(&hashes(here), &hashes(there), last) {
        let value = |rows: &Rows| rows.get(&key).and_then(|row| row.get(column)).cloned();
        if let (Some(ours), Some(theirs)) = (value(here), value(there)) {
            steered.insert(key, (ours, theirs));
        }
    }
    steered
}

/// The plan of a table whose steering text, if it has any, needs no format.
fn planned(
    table: &str,
    (here, there, last): (&Hashes, &Hashes, &Hashes),
    mode: SyncMode,
    steered: &Steered,
) -> Plan {
    plan_steered(table, here, there, last, mode, steered, ("", None))
}

/// One run: plan each table from both sides' hashes and memory, write, and
/// make the record.
pub(crate) fn run(pair: &Pair, mode: SyncMode) -> Result<(), String> {
    let mut source = pair.source.take().ok_or("no source")?;
    let mut target = pair.target.take().ok_or("no target")?;
    let mut memory = pair.memory.take().unwrap_or_default();
    let alters = pair.alters.get().unwrap_or(false);
    pair.before.set((source.clone(), target.clone()));
    let mut tables = BTreeMap::new();
    let empty = Rows::new();
    let ignore = Ignore::new(pair.ignore.get().unwrap_or_default());
    let (names, mut ignored) = ignore.split(source.keys().cloned().collect(), String::as_str);
    let (_, ignored_there) = ignore.split(target.keys().cloned().collect(), String::as_str);
    ignored.extend(ignored_there);
    let self_keyed = pair.self_keyed.get().unwrap_or_default();
    if let Some(refusal) = refusal(pair, mode, &names, &self_keyed) {
        pair.refused.set(refusal);
        pair.source.set(source);
        pair.target.set(target);
        pair.memory.set(memory);
        return Ok(());
    }
    for name in names {
        let keyed = self_keyed.contains(&name);
        if keyed && record::self_keyed_stops(mode) {
            tables.insert(name, record::self_keyed());
            continue;
        }
        let last = memory.get(&name).cloned().unwrap_or_default();
        let (here, there) = (
            source.get(&name).unwrap_or(&empty),
            target.get(&name).unwrap_or(&empty),
        );
        let (here_hashes, there_hashes) = (hashes(here), hashes(there));
        let steered = steered(pair, mode, &name, (here, there), &last);
        let planned = planned(&name, (&here_hashes, &there_hashes, &last), mode, &steered);
        if let Plan::Move {
            writes,
            memory: next,
        } = &planned
        {
            for write in writes {
                let (from, to) = match write.side {
                    Side::Target => (&source, &mut target),
                    Side::Source => (&target, &mut source),
                };
                let copy = from
                    .get(&name)
                    .and_then(|rows| rows.get(&write.key))
                    .cloned();
                let rows = to.entry(name.clone()).or_default();
                match (write.op, copy) {
                    (Op::Down, _) => {
                        rows.remove(&write.key);
                    }
                    (_, Some(mut copy)) => {
                        if alters && write.side == Side::Target {
                            copy = copy.iter().map(|c| c.to_uppercase()).collect();
                        }
                        rows.insert(write.key.clone(), copy);
                    }
                    (_, None) => return Err("no row to copy".to_owned()),
                }
            }
            // Read back what was written, each side's rows as it holds them.
            let mut mismatched = Vec::new();
            for (side, place) in [(Side::Target, &target), (Side::Source, &source)] {
                let written: Vec<_> = writes.iter().filter(|w| w.side == side).cloned().collect();
                let held = hashes(place.get(&name).unwrap_or(&empty));
                mismatched.extend(not_read_back(&written, &held));
            }
            if !mismatched.is_empty() {
                tables.insert(name, record::not_read_back(mismatched));
                continue;
            }
            memory.insert(name.clone(), next.clone());
        }
        let part = if keyed {
            record::self_keyed_table(&planned, false)
        } else {
            record::table(&planned, false)
        };
        tables.insert(name, part);
    }
    // These steps simulate the plan and the record, not a first sync's
    // weigh; that runs end to end in the smugglr crate.
    let mut record = Record::new(tables, ignored, false, None);
    record.self_keyed = self_keyed
        .iter()
        .filter(|name| !record::self_keyed_stops(mode) && record.tables.contains_key(*name))
        .cloned()
        .collect();
    pair.record.set(
        serde_json::from_str(&record.json())
            .map_err(|err| format!("the record is not JSON: {err}"))?,
    );
    pair.memory.set(memory);
    pair.source.set(source);
    pair.target.set(target);
    Ok(())
}

/// Two places holding the same notes and orders, synced once.
fn synced(pair: &Pair) -> Result<(), String> {
    let notes: Rows = [("n1", "first"), ("n2", "second")]
        .into_iter()
        .map(|(id, body)| (key(id), row(id, body)))
        .collect();
    let orders: Rows = [(key("o1"), row("o1", "one"))].into_iter().collect();
    let tables: Tables = [("notes".to_owned(), notes), ("orders".to_owned(), orders)]
        .into_iter()
        .collect();
    pair.source.set(tables.clone());
    pair.target.set(tables);
    run(pair, SyncMode::Stop)
}

pub(crate) fn change(
    slot: &Slot<Tables>,
    table: &str,
    f: impl FnOnce(&mut Rows),
) -> Result<(), String> {
    slot.with_mut(|tables| f(tables.entry(table.to_owned()).or_default()))
        .ok_or_else(|| "no place".to_owned())
}

pub(crate) fn watch(pair: &Pair, table: &str, id: &str) {
    pair.watched.set((table.to_owned(), key(id)));
}

#[when("the agent runs smugglr sync on them")]
fn agent_syncs(pair: &Pair) -> Result<(), String> {
    run(pair, SyncMode::Stop)
}

#[when("the agent runs smugglr sync on them with --json")]
fn agent_syncs_json(pair: &Pair) -> Result<(), String> {
    run(pair, SyncMode::Stop)
}

/// The watched row in the source and in the target.
type Copies = (Option<Vec<String>>, Option<Vec<String>>);

fn watched_copies(pair: &Pair) -> Result<Copies, String> {
    let (table, key) = pair.watched.get().ok_or("no row watched")?;
    let source = pair.source.get().ok_or("no source")?;
    let target = pair.target.get().ok_or("no target")?;
    let get = |tables: &Tables| tables.get(&table).and_then(|rows| rows.get(&key)).cloned();
    Ok((get(&source), get(&target)))
}

#[then("the source's row holds the target's values")]
fn source_holds_target(pair: &Pair) -> Result<(), String> {
    match watched_copies(pair)? {
        (Some(got), Some(want)) if want == got && got.iter().all(|c| !c.contains("source")) => {
            Ok(())
        }
        (got, want) => Err(format!("the source holds {got:?}, the target {want:?}")),
    }
}

/// The record's entry for `table`.
pub(crate) fn entry(pair: &Pair, table: &str) -> Result<Value, String> {
    let record = pair.record.get().ok_or("no record")?;
    record
        .pointer(&format!("/tables/{table}"))
        .cloned()
        .ok_or_else(|| format!("the record has no entry for {table}: {record}"))
}

/// The watched row's key as the record writes it.
pub(crate) fn watched_key(pair: &Pair) -> Result<Value, String> {
    let (_, key) = pair.watched.get().ok_or("no row watched")?;
    match key.as_slice() {
        [column] => Ok(Value::String(column.trim_matches('\'').to_owned())),
        _ => Err(format!("a key of {} columns", key.len())),
    }
}

pub(crate) fn holds_key(entry: &Value, field: &str, key: &Value) -> Result<(), String> {
    match entry.get(field).and_then(Value::as_array) {
        Some(keys) if keys.contains(key) => Ok(()),
        _ => Err(format!("{field} does not hold {key}: {entry}")),
    }
}

#[given("a target that keeps a written row differently from how it was written")]
fn altering_target(pair: &Pair) -> Result<(), String> {
    synced(pair)?;
    pair.alters.set(true);
    change(&pair.source, "notes", |rows| {
        rows.insert(key("n3"), row("n3", "third"));
    })?;
    watch(pair, "notes", "n3");
    Ok(())
}

#[when("the agent runs smugglr sync --json on the source and that target")]
fn agent_syncs_json_on_target(pair: &Pair) -> Result<(), String> {
    run(pair, SyncMode::Stop)
}

#[then("the record names that row's table and key")]
fn names_table_and_key(pair: &Pair) -> Result<(), String> {
    let (table, _) = pair.watched.get().ok_or("no row watched")?;
    holds_key(&entry(pair, &table)?, "not_read_back", &watched_key(pair)?)
}

/// Two places synced before, each since given a sessions table keyed by the
/// database, which handed out the same key to a different row in each.
fn sessions_self_keyed(pair: &Pair) -> Result<(), String> {
    synced(pair)?;
    let session = |user: &str| vec!["1".to_owned(), format!("'{user}'")];
    change(&pair.source, "sessions", |rows| {
        rows.insert(vec!["1".to_owned()], session("ada"));
    })?;
    change(&pair.target, "sessions", |rows| {
        rows.insert(vec!["1".to_owned()], session("grace"));
    })?;
    pair.self_keyed.set(vec!["sessions".to_owned()]);
    Ok(())
}

#[given(
    "two places whose sessions table is keyed INTEGER PRIMARY KEY, and whose other tables name a steering column"
)]
fn sessions_keyed_others_steered(pair: &Pair) -> Result<(), String> {
    sessions_self_keyed(pair)?;
    let tables = ["notes", "orders"]
        .into_iter()
        .filter_map(|table| Some((table.to_owned(), columns(pair, table).first()?.clone())))
        .collect();
    pair.steering.set(smugglr_core::steering::Steering {
        tables,
        ..Default::default()
    });
    Ok(())
}

#[when("the agent runs smugglr sync on them with --sync-mode last and --json")]
fn agent_syncs_last_json(pair: &Pair) -> Result<(), String> {
    run(pair, SyncMode::Last)
}

#[then("the record gives sessions the status stopped with an empty rows list")]
fn sessions_stopped(pair: &Pair) -> Result<(), String> {
    let sessions = entry(pair, "sessions")?;
    let empty = sessions
        .get("rows")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty);
    match sessions.get("status").and_then(Value::as_str) {
        Some("stopped") if empty => Ok(()),
        _ => Err(format!("sessions: {sessions}")),
    }
}

#[then(
    "the why for sessions says two places would hand out the same key and names a random, unique key such as UUIDv7"
)]
fn why_for_sessions(pair: &Pair) -> Result<(), String> {
    let sessions = entry(pair, "sessions")?;
    match sessions.get("why").and_then(Value::as_str) {
        Some(why)
            if why.contains("two places would hand out the same key")
                && why.contains("random, unique key")
                && why.contains("UUIDv7") =>
        {
            Ok(())
        }
        _ => Err(format!("sessions gives no such why: {sessions}")),
    }
}
