//! Steps for a sync on the 2jz-gte engine (FR-SMUGGLR-087): two SQLite
//! files, or a file and a local HTTP-SQL service, the engine named in the
//! config, and what smugglr keeps for the pair between runs.

use std::net::TcpListener;
use std::path::PathBuf;

use crate::setup::{World, rows_of, sql_on};
use rstest_bdd_macros::{given, then, when};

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
fn engine(world: &World, settings: &str) -> Result<(), String> {
    crate::cli::config(world, &format!("engine = \"2jz-gte\"\n{settings}"))
}

/// Two files, the source holding [`ROWS`] and the target none, synced once on
/// the 2jz-gte engine with `settings`.
fn synced(world: &World, settings: &str) -> Result<(), String> {
    world
        .source
        .set(world.place("source.db", &format!("{SHAPE}; {ROWS}"))?);
    world.target.set(world.place("target.db", SHAPE)?);
    engine(world, settings)?;
    world.sync_ok()
}

fn places(world: &World) -> Result<(String, String), String> {
    Ok((
        world.source.get().ok_or("no source")?,
        world.target.get().ok_or("no target")?,
    ))
}

/// What smugglr printed and how it exited, for a step that fails.
fn said(world: &World) -> String {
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
fn watch(world: &World, table: &str, id: &str) {
    world.new_row.set((
        table.to_owned(),
        format!("SELECT * FROM {table} WHERE id = '{id}'"),
    ));
}

/// The scenario's row as the file at `path` holds it; empty when it does not.
fn watched_in(world: &World, path: &str) -> Result<Vec<Vec<String>>, String> {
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
fn differ(world: &World, table: &str, id: &str, edits: [&str; 2]) -> Result<(), String> {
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

#[then("it holds one line for each table with a steering column")]
fn one_line_per_steered_table(world: &World) -> Result<(), String> {
    let files = world.records.get().ok_or("nobody looked")?;
    // products has no steering column, so no line.
    let want = "cursors\nnotes\t3\norders\t3\n";
    if files == [want] {
        Ok(())
    } else {
        Err(format!("smugglr keeps {files:?}, not {want:?}"))
    }
}

#[then("it holds no key of any row")]
fn no_key_kept(world: &World) -> Result<(), String> {
    let files = world.records.get().ok_or("nobody looked")?;
    match files
        .iter()
        .find(|file| KEYS.iter().any(|key| file.contains(key)))
    {
        Some(file) => Err(format!("smugglr keeps a row's key: {file:?}")),
        None => Ok(()),
    }
}

#[given("rows are then edited in the source and what smugglr keeps for the pair is removed")]
fn edited_and_kept_removed(world: &World) -> Result<(), String> {
    sql_on(
        &places(world)?.0,
        "UPDATE notes SET body = 'edited', updated_at = 11 WHERE id = 'n1'",
    )?;
    let dir = world.config()?;
    for entry in std::fs::read_dir(&dir).map_err(|err| format!("{}: {err}", dir.display()))? {
        let path = entry.map_err(|err| err.to_string())?.path();
        if path.is_dir() {
            std::fs::remove_dir_all(&path).map_err(|err| format!("{}: {err}", path.display()))?;
        }
    }
    match kept(world)?.len() {
        0 => Ok(()),
        n => Err(format!("smugglr still keeps {n} files for the pair")),
    }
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

#[then("the error names 2jz-gte and b48")]
fn error_names_both_engines(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let error = String::from_utf8_lossy(&output.stderr);
    if error.contains("2jz-gte") && error.contains("b48") {
        Ok(())
    } else {
        Err(format!("smugglr said {error:?}"))
    }
}
