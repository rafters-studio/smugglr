//! The one thing of `smugglr sync --migratr` its stories cannot make happen
//! through the binary: a snapshot that comes out differing from the database
//! it was taken of. The stories are `a_migration_carried` and
//! `a_migration_goes_wrong`.

use migratr::{Executor, RusqliteExecutor};
use rstest_bdd_macros::{given, then, when};
use rusqlite::Connection;
use smugglr::config::Services;
use smugglr::migratr::{Request, carry};
use smugglr_sync::Options;

use crate::setup::{NOTES, THREE_NOTES, World, rows_of};

/// Everything a SQLite file holds.
pub(crate) fn state(path: &str) -> Result<String, String> {
    let mut all = vec![format!(
        "{:?}",
        rows_of(
            path,
            "SELECT type, name, sql FROM sqlite_schema ORDER BY name"
        )?
    )];
    let connection = Connection::open(path).map_err(|err| err.to_string())?;
    let names: Vec<String> = connection
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
        .and_then(|mut statement| {
            statement
                .query_map([], |row| row.get(0))
                .and_then(Iterator::collect)
        })
        .map_err(|err| err.to_string())?;
    for name in names {
        all.push(format!(
            "{name}: {:?}",
            rows_of(path, &format!("SELECT * FROM \"{name}\" ORDER BY 1"))?
        ));
    }
    Ok(all.join("\n"))
}

#[given("a local database and a place in step")]
fn in_step(world: &World) -> Result<(), String> {
    let notes = format!("{NOTES}; {THREE_NOTES}");
    // Ignored, and with no key: what it holds is nobody's to read.
    let secret = "CREATE TABLE a_secret (word TEXT); INSERT INTO a_secret VALUES ('swordfish')";
    world
        .source
        .set(world.place("source.db", &format!("{notes}; {secret}"))?);
    world.target.set(world.place("place.db", &notes)?);
    Ok(())
}

#[given("a snapshot that comes out differing from the local database")]
fn a_migration_to_run(world: &World) -> Result<(), String> {
    let dir = world.folder()?.join("migrations");
    std::fs::create_dir_all(&dir).map_err(|err| err.to_string())?;
    let add_tag = r#"{"up": [{"op": "add_column", "table": "notes",
        "column": {"name": "tag", "type": "TEXT"}}]}"#;
    std::fs::write(dir.join("20260101000000_add_tag.json"), add_tag).map_err(|err| err.to_string())
}

#[when("the agent runs smugglr sync on them with --migratr")]
fn run_with_a_differing_snapshot(world: &World) -> Result<(), String> {
    let source = world.source.get().ok_or("no source")?;
    world.watched.set(state(&source)?);
    let request = Request {
        source,
        target: world.target.get().ok_or("no target")?,
        dir: world.folder()?.join("migrations"),
        safe: true,
        options: Options {
            config_dir: Some(world.config()?),
            ignore: vec!["a_secret".to_owned()],
            ..Options::default()
        },
        services: Services::default(),
    };
    let differing = |local: &mut RusqliteExecutor, name: &str| {
        let taken = local.snapshot(name)?;
        if let Some(path) = &taken {
            Connection::open(path)?.execute_batch(
                "UPDATE notes SET body = 'other'; UPDATE a_secret SET word = word || '!'",
            )?;
        }
        Ok(taken)
    };
    match carry(&request, &differing) {
        Err(err) => world.records.set(vec![err.to_string()]),
        Ok(outcome) => return Err(format!("it went on: {outcome:?}")),
    }
    Ok(())
}

#[then("the run stops saying the snapshot does not match")]
fn says_no_match(world: &World) -> Result<(), String> {
    let said = world.records.get().ok_or("smugglr was not run")?.concat();
    // The table and how many of its rows, and never a word of them.
    if said.contains("does not match") && said.contains("(first in a_secret, in 2 of its rows)") {
        Ok(())
    } else {
        Err(said)
    }
}

#[then("the local database has not run the migration")]
fn local_not_run(world: &World) -> Result<(), String> {
    let now = state(&world.source.get().ok_or("no source")?)?;
    if world.watched.get().as_ref() == Some(&now) {
        Ok(())
    } else {
        Err(format!("the local database is now {now}"))
    }
}
