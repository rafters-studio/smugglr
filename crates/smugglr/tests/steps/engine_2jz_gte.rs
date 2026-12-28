//! Steps for a sync on the 2jz-gte engine (FR-SMUGGLR-087): two SQLite
//! files, or a file and a local HTTP-SQL service, the engine named in the
//! config, and what smugglr keeps for the pair between runs.

use std::net::TcpListener;
use std::path::PathBuf;

use crate::setup::{World, rows_of, sql_on};
use rstest_bdd_macros::{given, then, when};
use smugglr_core::steering::Moment;

/// The tables each place holds: notes and orders with a column that moves on
/// every change, notes with one the person marks a delete in, and products
/// with neither.
const SHAPE: &str = "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT, updated_at INTEGER, \
     deleted_at INTEGER); \
     CREATE TABLE orders (id TEXT PRIMARY KEY, item TEXT, updated_at INTEGER); \
     CREATE TABLE products (id TEXT PRIMARY KEY, name TEXT)";

/// The rows a place starts with; the furthest `updated_at` is 3.
const ROWS: &str = "INSERT INTO notes VALUES ('n1', 'first', 1, NULL), ('n2', 'second', 2, NULL), \
     ('n3', 'third', 3, NULL); \
     INSERT INTO orders VALUES ('o1', 'tent', 1), ('o2', 'stove', 2), ('o3', 'lamp', 3); \
     INSERT INTO products VALUES ('p1', 'rope')";

/// The `last_sync` lines a sync of [`ROWS`] leaves.
const NOTES_AT_3: &str = "notes = \"1970-01-01T00:00:03.000Z\"";
const ORDERS_AT_3: &str = "orders = \"1970-01-01T00:00:03.000Z\"";

/// The key of every row of [`ROWS`].
const KEYS: [&str; 7] = ["n1", "n2", "n3", "o1", "o2", "o3", "p1"];

/// Two new rows and an edit, each stamped past the cursor a sync of [`ROWS`]
/// leaves.
const ADDED_AND_EDITED: &str = "INSERT INTO notes VALUES ('n4', 'fourth', 10, NULL); \
     UPDATE notes SET body = 'edited', updated_at = 11 WHERE id = 'n1'; \
     INSERT INTO orders VALUES ('o4', 'axe', 10)";

/// What the record says of [`ADDED_AND_EDITED`] moved to `place`, the other
/// place sending nothing.
fn moved_to(place: &str) -> [String; 2] {
    let (to_target, to_source) = if place == "target" { (2, 0) } else { (0, 2) };
    [
        format!("notes: moved, {to_target} to target, {to_source} to source,"),
        format!(
            "orders: moved, {} to target, {} to source,",
            to_target / 2,
            to_source / 2
        ),
    ]
}

/// The config: the 2jz-gte engine, and `settings` after it.
pub(crate) fn engine(world: &World, settings: &str) -> Result<(), String> {
    crate::cli::config(world, &format!("engine = \"2jz-gte\"\n{settings}"))
}

/// Two files, the source holding [`ROWS`] and the target none, synced once on
/// the 2jz-gte engine with `settings`.
pub(crate) fn synced(world: &World, settings: &str) -> Result<(), String> {
    world
        .source
        .set(world.place("source.db", &format!("{SHAPE}; {ROWS}"))?);
    world.target.set(world.place("target.db", SHAPE)?);
    engine(world, settings)?;
    world.sync_ok()
}

pub(crate) fn places(world: &World) -> Result<(String, String), String> {
    Ok((
        world.source.get().ok_or("no source")?,
        world.target.get().ok_or("no target")?,
    ))
}

/// What smugglr printed and how it exited, for a step that fails.
pub(crate) fn said(world: &World) -> String {
    world.output.get().map_or_else(String::new, |output| {
        format!(
            " (smugglr exited {:?}, printed {:?} and said {:?})",
            output.status.code(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

/// Every row of every table of both places.
fn snapshot(world: &World) -> Result<String, String> {
    let (source, target) = places(world)?;
    let mut held = Vec::new();
    for path in [source, target] {
        for table in ["notes", "orders", "products"] {
            held.push(rows_of(
                &path,
                &format!("SELECT * FROM {table} ORDER BY id"),
            )?);
        }
    }
    Ok(format!("{held:?}"))
}

/// Names the scenario's row: its table and key.
pub(crate) fn watch(world: &World, table: &str, id: &str) {
    world.new_row.set((
        table.to_owned(),
        format!("SELECT * FROM {table} WHERE id = '{id}'"),
    ));
}

/// The scenario's row as the file at `path` holds it; empty when it does not.
pub(crate) fn watched_in(world: &World, path: &str) -> Result<Vec<Vec<String>>, String> {
    let (_, query) = world.new_row.get().ok_or("no row is watched")?;
    rows_of(path, &query)
}

#[given("two places synced on the 2jz-gte engine, with a steering column named")]
fn synced_with_steering(world: &World) -> Result<(), String> {
    synced(world, "steering = \"updated_at\"\n")
}

#[given("two places synced on the 2jz-gte engine, with steering naming updated_at and deleted_at")]
fn synced_with_two_columns(world: &World) -> Result<(), String> {
    synced(world, "steering = \"updated_at,deleted_at\"\n")
}

#[given("two places on the 2jz-gte engine with no steering column named")]
fn alike_without_steering(world: &World) -> Result<(), String> {
    let rows = format!("{SHAPE}; {ROWS}");
    world.source.set(world.place("source.db", &rows)?);
    world.target.set(world.place("target.db", &rows)?);
    engine(world, "")
}

#[given("rows are then added and edited in the source")]
fn added_and_edited_in_source(world: &World) -> Result<(), String> {
    sql_on(&places(world)?.0, ADDED_AND_EDITED)
}

#[given("rows are then added and edited in the target")]
fn added_and_edited_in_target(world: &World) -> Result<(), String> {
    sql_on(&places(world)?.1, ADDED_AND_EDITED)
}

/// The record says [`ADDED_AND_EDITED`] moved to `place` and the run is done.
fn says_moved_to(world: &World, place: &str) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    if output.status.success() && moved_to(place).iter().all(|line| printed.contains(line)) {
        Ok(())
    } else {
        Err(format!(
            "the rows did not move to the {place}{}",
            said(world)
        ))
    }
}

#[then("the record says those rows moved to the target")]
fn says_moved_to_target(world: &World) -> Result<(), String> {
    says_moved_to(world, "target")
}

#[then("the record says those rows moved to the source")]
fn says_moved_to_source(world: &World) -> Result<(), String> {
    says_moved_to(world, "source")
}

/// Writes one row differently in each place, and keeps each place's copy:
/// the source's first.
pub(crate) fn differ(world: &World, table: &str, id: &str, edits: [&str; 2]) -> Result<(), String> {
    let (source, target) = places(world)?;
    watch(world, table, id);
    let mut copies = Vec::new();
    for (path, edit) in [source, target].iter().zip(edits) {
        sql_on(
            path,
            &format!("UPDATE {table} SET {edit} WHERE id = '{id}'"),
        )?;
        copies.push(format!("{:?}", watched_in(world, path)?));
    }
    world.records.set(copies);
    Ok(())
}

#[given("one row is edited in both places, later in the target by its steering column")]
fn edited_later_in_target(world: &World) -> Result<(), String> {
    differ(
        world,
        "notes",
        "n2",
        [
            "body = 'source edit', updated_at = 10",
            "body = 'target edit', updated_at = 11",
        ],
    )
}

#[given("one row differs between them")]
fn one_row_differs(world: &World) -> Result<(), String> {
    differ(
        world,
        "orders",
        "o2",
        ["item = 'source edit'", "item = 'target edit'"],
    )
}

#[given("one orders row differs between them and a products row is in the source only")]
fn orders_differ_and_a_product_is_new(world: &World) -> Result<(), String> {
    one_row_differs(world)?;
    sql_on(
        &places(world)?.0,
        "INSERT INTO products VALUES ('p2', 'pegs')",
    )?;
    // Kept in the records after the two copies: every row before the run.
    let mut kept = world.records.get().unwrap_or_default();
    kept.push(snapshot(world)?);
    world.records.set(kept);
    Ok(())
}

/// Both places hold the scenario's row as `copy` of the two kept: 0 the
/// source's, 1 the target's.
fn both_hold(world: &World, copy: usize) -> Result<(), String> {
    let (source, target) = places(world)?;
    let copies = world.records.get().unwrap_or_default();
    let want = copies.get(copy).ok_or("no copy of the row was kept")?;
    let (here, there) = (
        format!("{:?}", watched_in(world, &source)?),
        format!("{:?}", watched_in(world, &target)?),
    );
    if &here == want && &there == want {
        Ok(())
    } else {
        Err(format!(
            "the source holds {here}, the target {there}, not {want}{}",
            said(world)
        ))
    }
}

#[then("both places hold the target's copy of that row")]
fn both_hold_targets_copy(world: &World) -> Result<(), String> {
    both_hold(world, 1)
}

#[then("both places hold the source's copy of that row")]
fn both_hold_sources_copy(world: &World) -> Result<(), String> {
    both_hold(world, 0)
}

#[when("the agent runs smugglr sync on them with --sync-mode source")]
fn sync_with_source(world: &World) -> Result<(), String> {
    world.sync(&["--sync-mode", "source"]).map(|_| ())
}

/// The record names `table` as stopped.
fn names_stopped(world: &World, table: &str) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let stopped = format!("{table}: stopped");
    if printed.lines().any(|line| line.trim() == stopped) {
        Ok(())
    } else {
        Err(format!(
            "the record does not name {table} as stopped{}",
            said(world)
        ))
    }
}

#[then("the record names orders as stopped")]
fn names_orders_stopped(world: &World) -> Result<(), String> {
    names_stopped(world, "orders")?;
    // The run halted before writing: it stopped, and is no preview.
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    if output.status.code() == Some(3) && printed.starts_with("smugglr sync: stopped\n") {
        Ok(())
    } else {
        Err(format!("the run did not say it stopped{}", said(world)))
    }
}

#[then("no row of any table was written")]
fn nothing_written(world: &World) -> Result<(), String> {
    let kept = world.records.get().unwrap_or_default();
    let before = kept.last().ok_or("the rows were not kept before the run")?;
    let after = snapshot(world)?;
    if before == &after {
        Ok(())
    } else {
        Err(format!(
            "the places held {before} and now hold {after}{}",
            said(world)
        ))
    }
}

/// Every file smugglr keeps under its config directory but the config, as
/// (path from the pair's folder, text).
fn kept(world: &World) -> Result<Vec<(String, String)>, String> {
    let dir = world.config()?;
    let read = |dir: &PathBuf| -> Result<Vec<PathBuf>, String> {
        std::fs::read_dir(dir)
            .map_err(|err| format!("{}: {err}", dir.display()))?
            .map(|entry| {
                entry
                    .map(|entry| entry.path())
                    .map_err(|err| err.to_string())
            })
            .collect()
    };
    let mut files = Vec::new();
    for pair in read(&dir)?.into_iter().filter(|path| path.is_dir()) {
        let mut folders = vec![pair.clone()];
        while let Some(folder) = folders.pop() {
            for path in read(&folder)? {
                if path.is_dir() {
                    folders.push(path);
                    continue;
                }
                let text = std::fs::read(&path).map_err(|err| err.to_string())?;
                let name = path.strip_prefix(&pair).unwrap_or(&path);
                files.push((
                    name.display().to_string(),
                    String::from_utf8_lossy(&text).into_owned(),
                ));
            }
        }
    }
    Ok(files)
}

#[when("the agent looks at what smugglr keeps for the pair")]
fn look_at_what_is_kept(world: &World) -> Result<(), String> {
    world.records.set(
        kept(world)?
            .into_iter()
            .map(|(name, text)| format!("{name}\n{text}"))
            .collect(),
    );
    Ok(())
}

/// The config's text.
fn config_text(world: &World) -> Result<String, String> {
    let file = world.config()?.join("config.toml");
    std::fs::read_to_string(&file).map_err(|err| format!("{}: {err}", file.display()))
}

/// The heading `last_sync` is under for the scenario's two places: their
/// addresses, a file's in full, in order, as the config holds it.
fn heading(world: &World) -> Result<String, String> {
    let (source, target) = places(world)?;
    let full = |path: &str| -> Result<String, String> {
        std::fs::canonicalize(path)
            .map(|path| path.display().to_string().replace('\\', "\\\\"))
            .map_err(|err| format!("{path}: {err}"))
    };
    let mut pair = [full(&source)?, full(&target)?];
    pair.sort();
    Ok(format!("[last_sync.\"{} <> {}\"]", pair[0], pair[1]))
}

/// The lines the config holds under the pair's heading.
pub(crate) fn last_sync(world: &World) -> Result<Vec<String>, String> {
    let heading = heading(world)?;
    Ok(config_text(world)?
        .lines()
        .skip_while(|line| *line != heading)
        .skip(1)
        .take_while(|line| !line.is_empty() && !line.starts_with('['))
        .map(str::to_owned)
        .collect())
}

/// Replaces the line of `last_sync` that is `old` with `new`.
fn change_last_sync(world: &World, old: &str, new: &str) -> Result<(), String> {
    let text = config_text(world)?;
    let line = format!("{old}\n");
    if text.matches(&line).count() != 1 {
        return Err(format!("the config has no one line {old:?}: {text:?}"));
    }
    crate::cli::config(world, &text.replace(&line, &format!("{new}\n")))
}

#[then(
    "the config holds one last_sync for each table with a steering column, under the two places"
)]
fn one_last_sync_per_steered_table(world: &World) -> Result<(), String> {
    let held = last_sync(world)?;
    // products has no steering column, so no line.
    if held == [NOTES_AT_3, ORDERS_AT_3] {
        Ok(())
    } else {
        Err(format!("the config holds {held:?} for the pair"))
    }
}

#[then("smugglr keeps no other file for the pair")]
fn keeps_no_other_file(world: &World) -> Result<(), String> {
    let files = world.records.get().ok_or("nobody looked")?;
    let dir = world.config()?;
    let names = std::fs::read_dir(&dir)
        .map_err(|err| format!("{}: {err}", dir.display()))?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| err.to_string())?;
    if files.is_empty() && names == ["config.toml"] {
        Ok(())
    } else {
        Err(format!("smugglr keeps {names:?}, holding {files:?}"))
    }
}

#[then("nothing it keeps holds the key of any row")]
fn no_key_kept(world: &World) -> Result<(), String> {
    // The heading holds the places' paths, which are no row's.
    let held = config_text(world)?.replace(&heading(world)?, "");
    match KEYS.iter().find(|key| held.contains(*key)) {
        Some(key) => Err(format!("the config holds the key {key}: {held:?}")),
        None => Ok(()),
    }
}

/// An edit in the source, stamped past the cursor or, as `at`, behind it.
fn edit_in_source(world: &World, at: &str) -> Result<(), String> {
    sql_on(
        &places(world)?.0,
        &format!("UPDATE notes SET body = 'edited', updated_at = {at} WHERE id = 'n1'"),
    )
}

#[given("rows are then edited in the source and what smugglr keeps for the pair is removed")]
fn edited_and_kept_removed(world: &World) -> Result<(), String> {
    // Behind the cursor, so only a read of every row finds it.
    edit_in_source(world, "2")?;
    let text = config_text(world)?;
    let section = format!("{}\n{NOTES_AT_3}\n{ORDERS_AT_3}\n", heading(world)?);
    if !text.contains(&section) {
        return Err(format!("the config holds no {section:?}: {text:?}"));
    }
    crate::cli::config(world, &text.replace(&section, ""))?;
    match kept(world)?.len() {
        0 => Ok(()),
        n => Err(format!("smugglr still keeps {n} files for the pair")),
    }
}

#[given(
    "rows are then edited in the source and that table's last_sync is set to text that is not a timestamp"
)]
fn edited_and_last_sync_not_a_timestamp(world: &World) -> Result<(), String> {
    edit_in_source(world, "2")?;
    change_last_sync(world, NOTES_AT_3, "notes = \"yesterday\"")
}

#[given("a row with no steering value is then added in the source")]
fn added_without_a_value(world: &World) -> Result<(), String> {
    sql_on(
        &places(world)?.0,
        "INSERT INTO notes VALUES ('n4', 'fourth', NULL, NULL)",
    )
}

#[then("the record says that table was read whole because a row has no steering value")]
fn says_read_whole(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let named: Vec<&str> = printed
        .lines()
        .filter(|line| line.contains("read whole"))
        .collect();
    if named == ["  read whole: notes (a row has no steering value)"] {
        Ok(())
    } else {
        Err(format!("the record says {named:?}{}", said(world)))
    }
}

#[then("the config holds no last_sync for that table")]
fn no_last_sync_for_notes(world: &World) -> Result<(), String> {
    let held = last_sync(world)?;
    // Whatever the scenario's other tables leave.
    if held.iter().all(|line| !line.starts_with("notes")) {
        Ok(())
    } else {
        Err(format!("the config holds {held:?} for the pair"))
    }
}

#[given("a row is then edited in the source and its steering value cleared")]
fn edited_and_value_cleared(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    watch(world, "notes", "n1");
    edit_in_source(world, "NULL")?;
    world.records.set(vec![
        format!("{:?}", watched_in(world, &source)?),
        format!("{:?}", watched_in(world, &target)?),
    ]);
    Ok(())
}

#[then("the record names that row as stopped")]
fn names_the_row_stopped(world: &World) -> Result<(), String> {
    names_stopped(world, "notes")?;
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let (_, query) = world.new_row.get().ok_or("no row is watched")?;
    let id = query
        .split('\'')
        .nth(1)
        .ok_or("the watched row has no key")?;
    let named = format!("    rows: {id}");
    if output.status.code() == Some(3) && printed.lines().any(|line| line == named) {
        Ok(())
    } else {
        Err(format!("the record does not name {id}{}", said(world)))
    }
}

#[then("each place holds its own copy of that row")]
fn each_holds_its_own(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    let held = [
        format!("{:?}", watched_in(world, &source)?),
        format!("{:?}", watched_in(world, &target)?),
    ];
    let before = world.records.get().ok_or("no copy of the row was kept")?;
    if before == held && held[0] != held[1] {
        Ok(())
    } else {
        Err(format!("the places held {before:?} and now hold {held:?}"))
    }
}

#[given("a row stamped behind last_sync is then added in the source")]
fn added_behind_last_sync(world: &World) -> Result<(), String> {
    sql_on(
        &places(world)?.0,
        "INSERT INTO notes VALUES ('n4', 'fourth', 2, NULL)",
    )?;
    // Behind it, the row is not found.
    world.sync_ok()?;
    if rows_of(&places(world)?.1, "SELECT id FROM notes WHERE id = 'n4'")?.is_empty() {
        Ok(())
    } else {
        Err(format!("the row was found behind last_sync{}", said(world)))
    }
}

#[given("that table's last_sync is set back to before that row")]
fn last_sync_set_back(world: &World) -> Result<(), String> {
    change_last_sync(world, NOTES_AT_3, "notes = 1")
}

/// A config as a person writes one, with nothing smugglr wrote.
const WRITTEN: &str = "# How this machine syncs.\nengine = \"2jz-gte\"   # fast\n\
     steering = 'updated_at'\n\nignore = [\n  \"cache_*\", # rebuilt\n]\n\n\
     [tables.products]\nsteering = \"name\"\n# no newline after this";

#[given("a config holding settings and comments the person wrote")]
fn config_the_person_wrote(world: &World) -> Result<(), String> {
    crate::cli::config(world, WRITTEN)
}

#[when(
    "the agent runs smugglr sync on two places on the 2jz-gte engine, with a steering column named"
)]
fn sync_with_the_persons_config(world: &World) -> Result<(), String> {
    world
        .source
        .set(world.place("source.db", &format!("{SHAPE}; {ROWS}"))?);
    world.target.set(world.place("target.db", SHAPE)?);
    world.sync_ok()?;
    // Again with a row further on, so last_sync is changed as well as made.
    added_and_edited_in_source(world)?;
    world.sync_ok()
}

#[then("every line the person wrote is in the config unchanged")]
fn every_line_unchanged(world: &World) -> Result<(), String> {
    let text = config_text(world)?;
    let want = format!(
        "{WRITTEN}\n\n{}\nnotes = \"1970-01-01T00:00:11.000Z\"\norders = \"1970-01-01T00:00:10.000Z\"\n",
        heading(world)?
    );
    if text == want {
        Ok(())
    } else {
        Err(format!("the config holds {text:?}, not {want:?}"))
    }
}

#[given("a row stamped later than now is then added in the source and synced")]
fn added_later_than_now(world: &World) -> Result<(), String> {
    sql_on(
        &places(world)?.0,
        "INSERT INTO notes VALUES ('n4', 'fourth', unixepoch('now', '+1 day'), NULL)",
    )?;
    world.sync_ok()
}

#[given("a row stamped now is then added in the target")]
fn added_now(world: &World) -> Result<(), String> {
    sql_on(
        &places(world)?.1,
        "INSERT INTO notes VALUES ('n5', 'fifth', unixepoch('now'), NULL)",
    )
}

#[then("the config holds no last_sync later than now")]
fn no_last_sync_later_than_now(world: &World) -> Result<(), String> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|err| err.to_string())?
        .as_secs();
    for line in last_sync(world)? {
        let at = line
            .split_once(" = ")
            .and_then(|(_, at)| Moment::read(&at.replace('"', "'"), None))
            .and_then(|at| u64::try_from(at.seconds()).ok())
            .ok_or_else(|| format!("the config holds {line:?}"))?;
        if at > now {
            return Err(format!("the config holds {line:?}, later than {now}"));
        }
    }
    Ok(())
}

#[given("a row's deleted_at is set in the source and its updated_at left alone")]
fn marked_deleted(world: &World) -> Result<(), String> {
    watch(world, "notes", "n2");
    sql_on(
        &places(world)?.0,
        "UPDATE notes SET deleted_at = 20 WHERE id = 'n2'",
    )
}

#[then("the target's copy of that row carries the same deleted_at")]
fn target_carries_the_mark(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    let (here, there) = (watched_in(world, &source)?, watched_in(world, &target)?);
    // id, body, updated_at left at 2, deleted_at.
    let marked = here
        .first()
        .is_some_and(|row| row[2..] == ["Integer(2)", "Integer(20)"]);
    if marked && here == there {
        Ok(())
    } else {
        Err(format!(
            "the source holds {here:?}, the target {there:?}{}",
            said(world)
        ))
    }
}

#[given("a row is removed from the source with DELETE")]
fn removed_from_source(world: &World) -> Result<(), String> {
    watch(world, "orders", "o1");
    sql_on(&places(world)?.0, "DELETE FROM orders WHERE id = 'o1'")
}

/// Whether the place at `path` holds the scenario's row.
fn holds(world: &World, path: &str) -> Result<bool, String> {
    Ok(!watched_in(world, path)?.is_empty())
}

#[then("the target still holds that row")]
fn target_still_holds(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    // Gone from the source, as the person left it, and kept in the target.
    if holds(world, &target)? && !holds(world, &source)? {
        Ok(())
    } else {
        Err(format!("the row was carried{}", said(world)))
    }
}

#[given(
    "a local file and an HTTP-SQL service synced on the 2jz-gte engine, with a steering column named"
)]
fn file_and_service_synced(world: &World) -> Result<(), String> {
    let rows = format!("{SHAPE}; {ROWS}");
    world.source.set(world.place("field.db", &rows)?);
    world
        .target
        .set(crate::http_sql::service(world, "service.db", SHAPE)?);
    // Two local files holding the same rows, synced the same way.
    let twins = (
        world.place("twin-field.db", &rows)?,
        world.place("twin-service.db", SHAPE)?,
    );
    engine(world, "steering = \"updated_at\"\n")?;
    let twin = world.smugglr(&["sync", &twins.0, &twins.1])?;
    if !twin.status.success() {
        return Err(format!("the two files did not sync{}", said(world)));
    }
    world.copies.set(vec![twins]);
    world.sync_ok()
}

#[given("rows are then added and edited in the file and in the service")]
fn added_and_edited_in_both(world: &World) -> Result<(), String> {
    let in_service = "INSERT INTO orders VALUES ('o5', 'saw', 12); \
         UPDATE orders SET item = 'edited', updated_at = 13 WHERE id = 'o2'";
    let file = world.source.get().ok_or("no file")?;
    let service = world.service.get().ok_or("no service")?;
    let twins = world.copies.get().unwrap_or_default();
    let (twin_file, twin_service) = twins.first().ok_or("no two local files")?;
    for path in [&file, twin_file] {
        sql_on(path, ADDED_AND_EDITED)?;
    }
    for path in [&service, twin_service] {
        sql_on(path, in_service)?;
    }
    Ok(())
}

#[then("the record is the one two local files holding those rows give")]
fn record_as_two_files_give(world: &World) -> Result<(), String> {
    let with_service = world.output.get().ok_or("smugglr was not run")?;
    let twins = world.copies.get().unwrap_or_default();
    let (twin_file, twin_service) = twins.first().ok_or("no two local files")?;
    let with_files = world.smugglr(&["sync", twin_file, twin_service])?;
    let printed = String::from_utf8_lossy(&with_service.stdout).into_owned();
    // Rows moved both ways, so the record is not an empty one.
    let moved = printed.contains("notes: moved, 2 to target, 0 to source,")
        && printed.contains("orders: moved, 1 to target, 2 to source,");
    if moved && with_service.status.success() && with_service.stdout == with_files.stdout {
        Ok(())
    } else {
        Err(format!(
            "with the service smugglr exited {:?} and printed {printed:?}; with two files {:?} \
             and {:?}",
            with_service.status.code(),
            with_files.status.code(),
            String::from_utf8_lossy(&with_files.stdout)
        ))
    }
}

#[given("a config whose engine setting is ls3")]
fn engine_is_ls3(world: &World) -> Result<(), String> {
    crate::cli::config(world, "engine = \"ls3\"\n")
}

#[when("the agent runs smugglr sync on two places")]
fn sync_two_places(world: &World) -> Result<(), String> {
    // Two addresses on this machine that take a connection and never answer:
    // a run that reached for a place has connected to it.
    let listen = || TcpListener::bind("127.0.0.1:0").map_err(|err| err.to_string());
    let listeners = [("source", listen()?), ("target", listen()?)];
    let address = |listener: &TcpListener| -> Result<String, String> {
        let address = listener.local_addr().map_err(|err| err.to_string())?;
        Ok(format!("http://{address}/"))
    };
    world.source.set(address(&listeners[0].1)?);
    world.target.set(address(&listeners[1].1)?);
    world.sync(&[])?;
    let mut reached = Vec::new();
    for (name, listener) in listeners {
        listener
            .set_nonblocking(true)
            .map_err(|err| err.to_string())?;
        if listener.accept().is_ok() {
            reached.push(name.to_owned());
        }
    }
    world.records.set(reached);
    Ok(())
}

#[then("smugglr exits 2 before reading either place")]
fn exits_2_before_reading(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let reached = world.records.get().ok_or("smugglr was not run")?;
    if output.status.code() == Some(2) && reached.is_empty() {
        Ok(())
    } else {
        Err(format!("smugglr reached {reached:?}{}", said(world)))
    }
}

#[then("the error names 2jz-gte and s50")]
fn error_names_both_engines(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let error = String::from_utf8_lossy(&output.stderr);
    if error.contains("2jz-gte") && error.contains("s50") {
        Ok(())
    } else {
        Err(format!("smugglr said {error:?}"))
    }
}
