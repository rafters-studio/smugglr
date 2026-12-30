//! Steps for one sync between two places as they are: real SQLite files,
//! smugglr's memory in its config directory, an adapter written here.

use std::collections::BTreeMap;

use smugglr::{Options, sync};
use smugglr_core::change::{Change, Op};
use smugglr_core::row_hash::row_hash;
use smugglr_place::{Error, Key, LocalFile, Place, Table};

use rstest_bdd_macros::{given, then, when};

use crate::setup::{NOTES, THREE_NOTES, World, note, rows_of, sql_on};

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
