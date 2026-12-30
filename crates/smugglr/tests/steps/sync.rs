//! Steps for one sync between two places as they are: real SQLite files,
//! smugglr's memory in its config directory, an adapter written here.

use std::collections::BTreeMap;

use smugglr::{Options, sync};
use smugglr_core::change::{Change, Op};
use smugglr_core::row_hash::row_hash;
use smugglr_place::{Error, Key, LocalFile, Place, Table};

use rstest_bdd_macros::{given, then, when};

use crate::setup::{NOTES, ORDERS, THREE_NOTES, World, note, rows_of, sql_on};

/// A service smugglr does not know: tables of rows held in this program,
/// reached through an adapter written outside smugglr. It cannot run the
/// engine's hash where the rows live, so the adapter hashes their `quote()`
/// text itself.
#[derive(Debug, Default)]
struct Shelf {
    tables: BTreeMap<String, (Table, BTreeMap<Key, Vec<String>>)>,
}

impl Shelf {
    fn rows(&self, table: &str) -> Vec<Vec<String>> {
        self.tables
            .get(table)
            .map(|(_, rows)| rows.values().cloned().collect())
            .unwrap_or_default()
    }
}

impl Place for Shelf {
    fn address(&self) -> &'static str {
        "shelf://notes"
    }

    fn tables(&mut self) -> Result<Vec<Table>, Error> {
        Ok(self
            .tables
            .values()
            .map(|(table, _)| table.clone())
            .collect())
    }

    fn hashes(&mut self, table: &Table) -> Result<Vec<(Key, [u8; 16])>, Error> {
        Ok(self
            .tables
            .get(&table.name)
            .map(|(_, rows)| {
                rows.iter()
                    .map(|(key, row)| {
                        let columns: Vec<&str> = row.iter().map(String::as_str).collect();
                        (key.clone(), row_hash(&columns))
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, Error> {
        let Some((_, rows)) = self.tables.get(&table.name) else {
            return Ok(Vec::new());
        };
        Ok(keys
            .iter()
            .filter_map(|key| rows.get(key).cloned())
            .collect())
    }

    fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, Error> {
        let (_, rows) = self
            .tables
            .get_mut(&table.name)
            .ok_or_else(|| Error::Adapter(format!("no table {}", table.name)))?;
        let mut written = Vec::new();
        for change in changes {
            // Only where the row is still at the change's from.
            let here = rows.get(&change.key).map(|row| {
                let columns: Vec<&str> = row.iter().map(String::as_str).collect();
                row_hash(&columns)
            });
            if here != change.from {
                continue;
            }
            match change.op {
                Op::Down => {
                    rows.remove(&change.key);
                }
                Op::Up | Op::Upsert => {
                    rows.insert(change.key.clone(), change.values.clone());
                }
            }
            written.push(change.key.clone());
        }
        Ok(written)
    }
}

/// Each notes row of the file at `path` as its columns' `quote()` text.
fn quoted_notes(path: &str) -> Result<Vec<Vec<String>>, String> {
    let connection = rusqlite::Connection::open(path).map_err(|err| err.to_string())?;
    let mut statement = connection
        .prepare("SELECT quote(id), quote(body), quote(created_at) FROM notes ORDER BY id")
        .map_err(|err| err.to_string())?;
    statement
        .query_map([], |row| (0..3).map(|i| row.get::<_, String>(i)).collect())
        .and_then(Iterator::collect)
        .map_err(|err| err.to_string())
}

fn options(world: &World) -> Result<Options, String> {
    Ok(Options {
        config_dir: Some(world.config()?),
        ..Options::default()
    })
}

#[given(
    "an adapter written outside smugglr for a service smugglr does not know, and a local file with rows that service lacks"
)]
fn adapter_and_file(world: &World) -> Result<(), String> {
    let file = world.place("field.db", &format!("{NOTES}; {THREE_NOTES}"))?;
    world.source.set(file);
    Ok(())
}

#[when("a program syncs the file with that service through the adapter")]
fn program_syncs_adapter(world: &World) -> Result<(), String> {
    let path = world.source.get().ok_or("no file")?;
    let mut file = LocalFile::open(&path).map_err(|err| err.to_string())?;
    let notes = Table {
        name: "notes".to_owned(),
        columns: vec!["id".to_owned(), "body".to_owned(), "created_at".to_owned()],
        types: vec!["TEXT".to_owned(), "TEXT".to_owned(), "INTEGER".to_owned()],
        key: vec!["id".to_owned()],
        self_keyed: false,
    };
    let mut shelf = Shelf::default();
    shelf
        .tables
        .insert("notes".to_owned(), (notes, BTreeMap::new()));
    sync(&mut file, &mut shelf, &options(world)?).map_err(|err| err.to_string())?;
    let held = shelf.rows("notes");
    world.watched.set(format!("{held:?}"));
    Ok(())
}

#[then("the service holds the same rows as the file")]
fn service_holds_file(world: &World) -> Result<(), String> {
    let path = world.source.get().ok_or("no file")?;
    let held = match (world.watched.get(), world.service.get()) {
        (Some(held), _) => held,
        (None, Some(service)) => format!("{:?}", quoted_notes(&service)?),
        (None, None) => return Err("the service was not synced".to_owned()),
    };
    let want = format!("{:?}", quoted_notes(&path)?);
    if held == want {
        Ok(())
    } else {
        Err(format!("the service holds {held}, the file {want}"))
    }
}

/// The source file, which commits a row of its own once the run has read
/// its hashes.
#[derive(Debug)]
struct Busy {
    file: LocalFile,
    path: String,
    committed: bool,
}

impl Place for Busy {
    fn address(&self) -> &str {
        self.file.address()
    }

    fn tables(&mut self) -> Result<Vec<Table>, Error> {
        self.file.tables()
    }

    fn hashes(&mut self, table: &Table) -> Result<Vec<(Key, [u8; 16])>, Error> {
        let hashes = self.file.hashes(table)?;
        if !self.committed {
            sql_on(
                &self.path,
                "INSERT INTO notes VALUES ('mid-run', 'committed while read')",
            )
            .map_err(Error::Adapter)?;
            self.committed = true;
        }
        Ok(hashes)
    }

    fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, Error> {
        self.file.rows(table, keys)
    }

    fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, Error> {
        self.file.write(table, changes)
    }
}

#[given(
    "two places with no steering column, and a row committed into the source while a run is reading"
)]
fn committed_mid_run(world: &World) -> Result<(), String> {
    // No column whose values move forward on every change.
    let table = "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)";
    let source = world.place(
        "source.db",
        &format!("{table}; INSERT INTO notes VALUES ('n1', 'first'), ('n2', 'second')"),
    )?;
    let target = world.place("target.db", table)?;
    world.source.set(source.clone());
    world.target.set(target.clone());
    world.watched.set("mid-run".to_owned());
    let mut busy = Busy {
        file: LocalFile::open(&source).map_err(|err| err.to_string())?,
        path: source,
        committed: false,
    };
    let mut target = LocalFile::open(&target).map_err(|err| err.to_string())?;
    sync(&mut busy, &mut target, &options(world)?).map_err(|err| err.to_string())?;
    if busy.committed {
        Ok(())
    } else {
        Err("the row was not committed during the run".to_owned())
    }
}

#[when("that run ends and the agent runs smugglr sync on them again")]
fn sync_again(world: &World) -> Result<(), String> {
    world.sync_ok()
}

#[then("the target holds that row")]
fn target_holds(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    let id = world.watched.get().ok_or("no row watched")?;
    match (note(&source, &id)?, note(&target, &id)?) {
        (Some(want), Some(got)) if want == got => Ok(()),
        (want, got) => Err(format!(
            "the source holds {want:?}, the target {got:?}{}",
            stderr(world)
        )),
    }
}

#[given(
    "two places synced before, the target's clock 60 seconds behind, and a row since added to the target"
)]
fn clock_behind(world: &World) -> Result<(), String> {
    let source = world.place("source.db", &format!("{NOTES}; {THREE_NOTES}"))?;
    let target = world.place("target.db", NOTES)?;
    world.source.set(source);
    world.target.set(target.clone());
    world.sync_ok()?;
    // The target stamps its rows with its own clock, 60 seconds behind the
    // source's: its new row looks older than the last sync.
    sql_on(
        &target,
        "INSERT INTO notes VALUES ('behind', 'stamped 60 s behind', \
         CAST(strftime('%s', 'now') AS INTEGER) - 60)",
    )?;
    world.watched.set("behind".to_owned());
    Ok(())
}

#[then("the source holds that row")]
fn source_holds(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    let id = world.watched.get().ok_or("no row watched")?;
    match (note(&source, &id)?, note(&target, &id)?) {
        (Some(got), Some(want)) if want == got => Ok(()),
        (got, want) => Err(format!(
            "the source holds {got:?}, the target {want:?}{}",
            stderr(world)
        )),
    }
}

/// A place's `sqlite_master`, `user_version` and `application_id`.
pub(crate) fn marks(path: &str) -> Result<Vec<Vec<String>>, String> {
    let mut marks = rows_of(path, "SELECT * FROM sqlite_master ORDER BY type, name")?;
    marks.extend(rows_of(path, "PRAGMA user_version")?);
    marks.extend(rows_of(path, "PRAGMA application_id")?);
    Ok(marks)
}

fn places(world: &World) -> Result<(String, String), String> {
    Ok((
        world.source.get().ok_or("no source")?,
        world.target.get().ok_or("no target")?,
    ))
}

fn stderr(world: &World) -> String {
    world.output.get().map_or_else(String::new, |output| {
        format!(
            " (smugglr said: {})",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

#[given("a target that keeps a written row differently from how it was written")]
fn altering_target(world: &World) -> Result<(), String> {
    let source = world.place("source.db", &format!("{NOTES}; {THREE_NOTES}"))?;
    let target = world.place(
        "target.db",
        &format!(
            "{NOTES}; CREATE TRIGGER shout AFTER INSERT ON notes BEGIN \
             UPDATE notes SET body = upper(NEW.body) WHERE id = NEW.id; END"
        ),
    )?;
    world.source.set(source);
    world.target.set(target);
    Ok(())
}

#[when("the agent runs smugglr sync on the source and that target")]
fn sync_on_that_target(world: &World) -> Result<(), String> {
    world.sync(&[]).map(|_| ())
}

#[then("smugglr exits 4")]
fn exits_4(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    match output.status.code() {
        Some(4) => Ok(()),
        code => Err(format!("smugglr exited {code:?}{}", stderr(world))),
    }
}

/// Every file under `dir`, with its contents.
pub(crate) fn files_under(dir: &std::path::Path) -> Result<Vec<(String, Vec<u8>)>, String> {
    let mut files = Vec::new();
    let entries = std::fs::read_dir(dir).map_err(|err| format!("{}: {err}", dir.display()))?;
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        if path.is_dir() {
            files.extend(files_under(&path)?);
        } else {
            let bytes = std::fs::read(&path).map_err(|err| format!("{}: {err}", path.display()))?;
            files.push((path.display().to_string(), bytes));
        }
    }
    Ok(files)
}

#[then("both places hold the same rows")]
fn same_rows(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    // An HTTP-SQL service's rows are read from the file it serves.
    let target = match world.service.get() {
        Some(file) if target.starts_with("http") => file,
        _ => target,
    };
    for table in ["notes", "orders"] {
        let query = format!("SELECT * FROM {table} ORDER BY id");
        let (here, there) = (rows_of(&source, &query)?, rows_of(&target, &query)?);
        if here != there || here.is_empty() {
            return Err(format!(
                "{table}: the source holds {here:?}, the target {there:?}{}",
                stderr(world)
            ));
        }
    }
    Ok(())
}

/// What a `--sync-mode last` run on real files gives: its record, its exit
/// code, and the source's and the target's orders afterwards.
type LastRun = (
    serde_json::Value,
    Option<i32>,
    Vec<Vec<String>>,
    Vec<Vec<String>>,
);

/// Two real files holding one order, steered by `config`, synced once; then
/// the order edited in both, its `version` set to `in_source` and
/// `in_target`. Returns what `smugglr sync --sync-mode last --json` printed
/// and exited with, and each place's order afterwards.
fn last_on_real_files(
    world: &World,
    config: &str,
    in_source: i64,
    in_target: i64,
) -> Result<LastRun, String> {
    let orders = "CREATE TABLE orders (id TEXT PRIMARY KEY, item TEXT, version INTEGER)";
    let source = world.place(
        "source.db",
        &format!("{orders}; INSERT INTO orders VALUES ('o1', 'tent', 1)"),
    )?;
    let target = world.place("target.db", orders)?;
    world.source.set(source.clone());
    world.target.set(target.clone());
    world.sync_ok()?;
    crate::cli::config(world, config)?;
    sql_on(
        &source,
        &format!("UPDATE orders SET item = 'source copy', version = {in_source}"),
    )?;
    sql_on(
        &target,
        &format!("UPDATE orders SET item = 'target copy', version = {in_target}"),
    )?;
    let output = world.sync(&["--sync-mode", "last", "--json"])?;
    let said = String::from_utf8_lossy(&output.stdout);
    let record = serde_json::from_str(&said)
        .map_err(|err| format!("the record is not JSON ({err}): {said}{}", stderr(world)))?;
    let query = "SELECT item, version FROM orders";
    Ok((
        record,
        output.status.code(),
        rows_of(&source, query)?,
        rows_of(&target, query)?,
    ))
}

/// #510 through the real CLI: an integer steering value of 10 is further on
/// than 9, so the target's copy is kept in both places and named.
#[test]
fn real_files_keep_the_copy_further_on_by_number() -> Result<(), String> {
    let world = World::default();
    let (record, code, source, target) =
        last_on_real_files(&world, "steering = \"version\"\n", 9, 10)?;
    let orders = &record["tables"]["orders"];
    if code == Some(0)
        && orders["overwritten_in_source"] == serde_json::json!(["o1"])
        && source == target
        && format!("{source:?}").contains("target copy")
    {
        Ok(())
    } else {
        Err(format!(
            "the source holds {source:?}; the record is {record}"
        ))
    }
}

/// #510 through the real CLI: a per-table steering column is used for its
/// table, and equal values stop the table, naming the row.
#[test]
fn real_files_stop_on_equal_values_of_a_per_table_column() -> Result<(), String> {
    let world = World::default();
    let (record, _, source, target) =
        last_on_real_files(&world, "[tables.orders]\nsteering = \"version\"\n", 7, 7)?;
    let orders = &record["tables"]["orders"];
    if orders["status"] == "stopped"
        && orders["rows"] == serde_json::json!(["o1"])
        && source != target
    {
        Ok(())
    } else {
        Err(format!("the record is {record}"))
    }
}

/// #510 through the real CLI: a refusal for want of a steering column
/// writes nothing and keeps no memory.
#[test]
fn real_files_refused_for_want_of_steering_keep_nothing() -> Result<(), String> {
    let world = World::default();
    world.source.set(world.place(
        "source.db",
        &format!("{NOTES}; {THREE_NOTES}; {ORDERS}; INSERT INTO orders VALUES ('o1', 'tent')"),
    )?);
    world
        .target
        .set(world.place("target.db", &format!("{NOTES}; {ORDERS}"))?);
    crate::cli::config(&world, "[tables.notes]\nsteering = \"created_at\"\n")?;
    let before = crate::shape::snapshot(&world)?;
    let output = world.sync(&["--sync-mode", "last"])?;
    let said = String::from_utf8_lossy(&output.stderr);
    let kept: Vec<String> = files_under(&world.config()?)?
        .into_iter()
        .map(|(path, _)| path)
        .filter(|path| !path.ends_with("config.toml"))
        .collect();
    if output.status.code() == Some(2)
        && said.contains("needs a steering column for: orders.")
        && crate::shape::snapshot(&world)? == before
        && kept.is_empty()
    {
        Ok(())
    } else {
        Err(format!(
            "smugglr exited {} saying {said:?}; kept {kept:?}",
            output.status
        ))
    }
}

#[given(
    "two places with rows to move, whose orders table has no steering column named in the config"
)]
fn rows_to_move_without_steering(world: &World) -> Result<(), String> {
    world.source.set(world.place(
        "source.db",
        &format!("{NOTES}; {THREE_NOTES}; {ORDERS}; INSERT INTO orders VALUES ('o1', 'tent')"),
    )?);
    world
        .target
        .set(world.place("target.db", &format!("{NOTES}; {ORDERS}"))?);
    // notes steers; orders has none named.
    crate::cli::config(world, "[tables.notes]\nsteering = \"created_at\"\n")?;
    // The shape steps' "neither place has changed" compares this snapshot.
    world.watched.set(crate::shape::snapshot(world)?);
    Ok(())
}

/// A value of 2 MB: 2,000,000 bytes of text.
const TWO_MB: &str = "printf('%.2000000c', 'x')";

#[given(
    "two places with the same table, max_value set to 1 MB, and the source holding a row with a 2 MB value and a small row"
)]
fn a_value_over_max_value(world: &World) -> Result<(), String> {
    world.source.set(world.place(
        "source.db",
        &format!("{NOTES}; INSERT INTO notes VALUES ('big', {TWO_MB}, 1), ('small', 'fits', 2)"),
    )?);
    world.target.set(world.place("target.db", NOTES)?);
    let config = world.config()?;
    std::fs::create_dir_all(&config).map_err(|err| err.to_string())?;
    std::fs::write(config.join("config.toml"), "max_value = \"1 MB\"\n")
        .map_err(|err| err.to_string())
}

#[then("the record names the 2 MB value as over the limit, with the place")]
fn the_record_names_the_value(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let said = String::from_utf8_lossy(&output.stdout);
    let line = said
        .lines()
        .find(|line| line.contains("refused: notes big"))
        .ok_or_else(|| format!("the record names no refused row: {said}"))?;
    for needed in ["2000000 bytes", "1000000 bytes", "target.db"] {
        if !line.contains(needed) {
            return Err(format!(
                "the record's line {line:?} does not name {needed:?}"
            ));
        }
    }
    Ok(())
}

#[then("the target holds the small row")]
fn the_target_holds_the_small_row(world: &World) -> Result<(), String> {
    let target = world.target.get().ok_or("no target")?;
    match (note(&target, "small")?, note(&target, "big")?) {
        (Some(_), None) => Ok(()),
        other => Err(format!("the target holds {other:?} for small and big")),
    }
}
