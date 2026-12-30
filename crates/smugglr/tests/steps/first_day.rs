//! A shop's first day with a server: what smugglr says before anything can
//! move, and what the first sync does.

use std::fmt::Write as _;

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};

use crate::cli::config;
use crate::d1::d1;
use crate::setup::{World, rows_of, sql_on};
use crate::week_of_selling::{SCHEMA, SHOP, moved, waits};

/// The laptop's tables beside the shop's: one of many rows, one whose
/// database counts its keys, one of photos, two whose names are close to
/// those of tables ignored, and what hangs on the shop's.
const MORE: &str = "CREATE TABLE visitor (id TEXT PRIMARY KEY);
     CREATE TABLE till (id INTEGER PRIMARY KEY AUTOINCREMENT, opened TEXT);
     CREATE TABLE photo (id TEXT PRIMARY KEY, shot BLOB);
     CREATE TABLE draft (id TEXT PRIMARY KEY, body TEXT);
     CREATE TABLE drafts (id TEXT PRIMARY KEY, body TEXT);
     CREATE TABLE app_sqlite_cache (id TEXT PRIMARY KEY, body TEXT);
     CREATE VIEW prices AS SELECT title, price FROM album;
     CREATE INDEX album_by_artist ON album (artist_id);
     CREATE TRIGGER priced AFTER UPDATE OF price ON album BEGIN SELECT 1; END;";

/// Its rows. The photos weigh over 100 MB, the most a first sync moves with
/// nothing said.
const ROWS: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1500)
         INSERT INTO visitor SELECT printf('v%04d', i) FROM n;
     INSERT INTO till VALUES (1, 'monday');
     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 51)
         INSERT INTO photo SELECT 'p' || i, zeroblob(1000000) FROM n;
     INSERT INTO draft VALUES ('d1', 'the laptop''s');
     INSERT INTO drafts VALUES ('all', 'kept');
     INSERT INTO app_sqlite_cache VALUES ('one', 'kept');";

/// What is ignored without a word, or by the config, on the laptop only.
const IGNORED: &str = "CREATE TABLE _migratr_migrations (version INTEGER PRIMARY KEY, \
         name TEXT NOT NULL, checksum TEXT NOT NULL, applied_at TEXT NOT NULL);
     INSERT INTO _migratr_migrations VALUES (20260201000000, 'open_the_shop', 'c', 't');
     CREATE TABLE cache_pages (url TEXT, body BLOB);
     INSERT INTO cache_pages VALUES ('/', x'00');";

/// The server's rows once its tables are right: some of the shop's, one
/// price another, an order of its own, and a draft. Its till counted one
/// more, since deleted.
const THERE: &str = "INSERT INTO artist VALUES ('sade', 'Sade'), ('nina', 'Nina Simone');
     INSERT INTO album VALUES
         ('diamond', 'sade', 'Diamond Life', 9.0, NULL, 5099902615127, NULL),
         ('pastel', 'nina', 'Pastel Blues', 24.95, NULL, NULL, 2.5);
     INSERT INTO orders VALUES ('o9', 'katherine', 24.95, NULL, NULL);
     INSERT INTO till VALUES (1, 'monday'), (2, 'gone'); DELETE FROM till WHERE id = 2;
     INSERT INTO draft VALUES ('d1', 'the server''s'), ('d2', 'another');";

#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Day {
    /// Both places before the last sync.
    before: Slot<[String; 2]>,
}

#[fixture]
pub(crate) fn day() -> Day {
    Day::default()
}

/// Everything the database at `path` holds, SQLite's own tables too.
fn whole(path: &str) -> Result<String, String> {
    let mut held = String::new();
    let schema = rows_of(
        path,
        "SELECT type, name, sql FROM sqlite_schema ORDER BY name",
    )?;
    for object in &schema {
        let _ = writeln!(held, "{object:?}");
    }
    for table in rows_of(
        path,
        "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name",
    )? {
        let name = table[0]
            .trim_start_matches("Text(\"")
            .trim_end_matches("\")");
        // A photo is told by its length: it is a million bytes.
        let columns = if name == "photo" {
            "id, length(shot)"
        } else {
            "*"
        };
        let rows = rows_of(path, &format!("SELECT {columns} FROM {name} ORDER BY 1"))?;
        let _ = writeln!(held, "{name} {rows:?}");
    }
    Ok(held)
}

fn laptop(world: &World) -> Result<String, String> {
    world.source.get().ok_or_else(|| "no laptop".to_owned())
}

/// The server's file, whichever place the last sync was with.
fn server(world: &World) -> Result<String, String> {
    Ok(world.folder()?.join("server.db").display().to_string())
}

fn both(world: &World) -> Result<[String; 2], String> {
    Ok([whole(&laptop(world)?)?, whole(&server(world)?)?])
}

/// Runs a sync with `flags`, keeping both places as they were.
fn sync(world: &World, day: &Day, flags: &[&str]) -> Result<(), String> {
    day.before.set(both(world)?);
    world.sync(flags).map(|_| ())
}

fn nothing_moved(world: &World, day: &Day) -> Result<(), String> {
    if day.before.get() == Some(both(world)?) {
        Ok(())
    } else {
        Err("a place changed".to_owned())
    }
}

/// Fails unless the last run exited `code` and printed `want`; returns what
/// it said beside.
fn said(world: &World, code: i32, want: &str) -> Result<String, String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let beside = String::from_utf8_lossy(&output.stderr).into_owned();
    if output.status.code() == Some(code) && printed == want {
        Ok(beside)
    } else {
        Err(format!(
            "smugglr exited {:?}, not {code}, printing\n{printed}\nand not\n{want}\nsaying {beside}",
            output.status.code()
        ))
    }
}

/// The run stopped on a shape, as `difference` says, before reading a row,
/// and says how to see more.
fn shapes_stop(world: &World, day: &Day, difference: &str) -> Result<(), String> {
    let want = format!(
        "smugglr sync: stopped\n  first sync: a row on one side only is copied as new; deletes \
         are not seen\n  ignored: _migratr_migrations, cache_pages\n  shape: {difference} smugglr \
         stopped before reading any row and wrote nothing. smugglr never changes a shape. Give \
         both places the same shape, then run again.\n"
    );
    let beside = said(world, 3, &want)?;
    let hint = format!(
        "To see what the places are and what a sync meets: smugglr sync {} {} --discover\n",
        laptop(world)?,
        server(world)?
    );
    if beside == hint {
        nothing_moved(world, day)
    } else {
        Err(format!("smugglr said {beside:?}"))
    }
}

#[given("a shop on a laptop, and a new server with nothing on it")]
fn a_shop_and_a_server(world: &World) -> Result<(), String> {
    let laptop = format!("{SCHEMA} {MORE} {IGNORED} {SHOP} {ROWS}");
    world.source.set(world.place("laptop.db", &laptop)?);
    world.target.set(world.place("server.db", "")?);
    config(world, "ignore = [\"cache_*\"]\n")
}

#[when("she syncs the shop")]
fn she_syncs(world: &World, day: &Day) -> Result<(), String> {
    sync(world, day, &[])
}

#[then("it says the server has no tables, and makes none")]
fn no_tables(world: &World, day: &Day) -> Result<(), String> {
    shapes_stop(world, day, "The target has no tables.")?;
    match both(world)?[1].as_str() {
        "" => Ok(()),
        held => Err(format!("the server has {held}")),
    }
}

#[when("she makes all of its tables there but one")]
fn all_but_one(world: &World) -> Result<(), String> {
    sql_on(
        &server(world)?,
        &format!("{SCHEMA} {MORE} DROP TABLE orders;"),
    )
}

#[then("it names the table the server lacks, and nothing has moved")]
fn names_the_table(world: &World, day: &Day) -> Result<(), String> {
    shapes_stop(
        world,
        day,
        "The table orders is in the source but not in the target.",
    )
}

#[when("she makes that one, and one the laptop has not")]
fn one_too_many(world: &World) -> Result<(), String> {
    let orders = table_of("orders")?;
    sql_on(
        &server(world)?,
        &format!("{orders} CREATE TABLE shelf (id TEXT PRIMARY KEY);"),
    )
}

#[then("it names the table the laptop lacks, and nothing has moved")]
fn names_the_servers_table(world: &World, day: &Day) -> Result<(), String> {
    shapes_stop(
        world,
        day,
        "The table shelf is in the target but not in the source.",
    )
}

// The one too many references a table that references its own: no order
// writes the parents of both first. The key's type is another, and the name
// is in another place.
#[when(
    "she drops it, and has one with its columns in another order, one of another type and one too many"
)]
fn columns_differ(world: &World) -> Result<(), String> {
    sql_on(
        &server(world)?,
                    "DROP VIEW prices; DROP TABLE album; DROP TABLE artist; DROP TABLE shelf;
             CREATE TABLE artist (id BLOB PRIMARY KEY, best TEXT REFERENCES album (id),
                 name TEXT NOT NULL);
             CREATE TABLE album (id TEXT PRIMARY KEY, artist_id TEXT NOT NULL REFERENCES artist (id),
                 title TEXT NOT NULL, price REAL NOT NULL, cover BLOB, barcode INTEGER, shelf);",
    )
}

/// The statement of the shop's schema that makes `table`.
fn table_of(table: &str) -> Result<String, String> {
    SCHEMA
        .split_inclusive(';')
        .find(|sql| sql.contains(&format!("CREATE TABLE {table} (")))
        .map(str::to_owned)
        .ok_or_else(|| format!("the shop has no {table}"))
}

#[then("it names each column that differs, and nothing has moved")]
fn names_the_columns(world: &World, day: &Day) -> Result<(), String> {
    shapes_stop(
        world,
        day,
        "The table artist has different columns in the two places: id, name, best.",
    )
}

#[when("she asks what a sync would meet")]
fn she_asks(world: &World, day: &Day) -> Result<(), String> {
    sync(world, day, &["--discover"])
}

/// What --discover says of the laptop.
fn of_the_laptop(world: &World) -> Result<String, String> {
    let of = |table: &str, rows: usize, bytes: usize, sample: usize| {
        format!(
            "  table {table}: {rows} rows, about {bytes} bytes, estimated from a sample of {sample} \
             rows\n"
        )
    };
    Ok([
        format!("source: file {}\n", full(&laptop(world)?)?),
        "  ledger: migratr at version 20260201000000, open_the_shop\n".to_owned(),
        of("album", 4, 220, 4),
        of("app_sqlite_cache", 1, 11, 1),
        of("artist", 3, 45, 3),
        of("draft", 1, 19, 1),
        of("drafts", 1, 11, 1),
        of("orders", 2, 103, 2),
        of("photo", 51, 102_000_399, 51),
        of("till", 1, 9, 1),
        // Each id is seven bytes, quoted.
        of("visitor", 1500, 10_500, 1000),
        "  copy order: artist, orders, visitor, till, photo, draft, drafts, app_sqlite_cache, album\n  self-references: none\n  triggers: priced on album\n  \
         views: prices\n  indexes: album_by_artist on album\n  \
         ignored: _migratr_migrations, cache_pages\n"
            .to_owned(),
    ]
    .concat())
}

fn full(path: &str) -> Result<String, String> {
    std::fs::canonicalize(path)
        .map(|path| path.display().to_string())
        .map_err(|err| format!("{path}: {err}"))
}

#[then("it says first what is in the way, then what each place is, and nothing has moved")]
fn what_is_in_the_way(world: &World, day: &Day) -> Result<(), String> {
    let server = full(&server(world)?)?;
    let want = format!(
        "blocking: the tables artist, album in {server} reference each other, so no parents-first \
         order exists\nblocking: the shapes differ: The table artist has different columns in the \
         two places: id, name, best.\n{}target: file {server}\n  ledger: none\n{}  copy order: \
         none, a cycle among artist, album\n  self-references: none\n  triggers: none\n  views: \
         none\n  indexes: none\n  ignored: none\nshapes: differ\n",
        of_the_laptop(world)?,
        empty_tables()
    );
    said(world, 3, &want)?;
    nothing_moved(world, day)
}

fn empty_tables() -> String {
    let mut lines = String::new();
    for table in [
        "album",
        "app_sqlite_cache",
        "artist",
        "draft",
        "drafts",
        "orders",
        "photo",
        "till",
        "visitor",
    ] {
        let _ = writeln!(
            lines,
            "  table {table}: 0 rows, about 0 bytes, estimated from a sample of 0 rows"
        );
    }
    lines
}

#[when("she makes them alike, with some rows there already, and asks again")]
fn she_makes_them_alike(world: &World, day: &Day) -> Result<(), String> {
    let server = server(world)?;
    std::fs::remove_file(&server).map_err(|err| err.to_string())?;
    sql_on(&server, &format!("{SCHEMA} {MORE} {THERE}"))?;
    sync(world, day, &["--discover"])
}

#[then("it says nothing is in the way")]
fn nothing_in_the_way(world: &World, day: &Day) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let laptop = of_the_laptop(world)?;
    if output.status.code() == Some(0)
        && printed.starts_with(&laptop)
        && printed.ends_with("  ignored: none\nshapes: the same\n")
    {
        nothing_moved(world, day)
    } else {
        Err(format!("smugglr said {printed}, not first {laptop}"))
    }
}

#[then("it is too much, it says how to move it instead, and nothing has moved")]
fn it_is_too_much(world: &World, day: &Day) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let weight = "  Too much for one sync: 1,557 rows, 102.0 MB in 6 tables.\n  Move it with: \
         smugglr stash ";
    let line = printed.lines().find(|line| line.contains("Move it with"));
    let how = line.unwrap_or_default();
    let names = [
        "smugglr stash ",
        "laptop.db",
        "--whole, then smugglr retrieve ",
        "server.db",
    ];
    let mut rest = how;
    for name in names {
        rest = rest
            .split_once(name)
            .ok_or_else(|| format!("no {name:?} in {how:?}"))?
            .1;
    }
    if output.status.code() == Some(5)
        && printed.starts_with("smugglr sync: too much\n")
        && printed.contains(weight)
    {
        nothing_moved(world, day)
    } else {
        Err(format!("smugglr printed {printed}"))
    }
}

/// The lines of the first sync, whose tables each `status`.
fn first_sync(run: &str, status: &str) -> String {
    [
        format!("smugglr sync: {run}\n"),
        "  first sync: a row on one side only is copied as new; deletes are not seen\n  weight: \
         1,506 rows, 10.7 kB in 5 tables\n  ignored: _migratr_migrations, cache_pages, draft, \
         photo\n  hands out its own keys: till \
         (https://github.com/rafters-studio/smugglr/blob/main/docs/integer-keys.md)\n"
            .to_owned(),
        waits("album", "diamond"),
        moved("app_sqlite_cache", [1, 0, 0, 0, 0, 0]),
        moved("artist", [1, 0, 0, 0, 0, 0]),
        moved("drafts", [1, 0, 0, 0, 0, 0]),
        moved("orders", [2, 1, 0, 0, 0, 0]),
        "  till: in step\n".to_owned(),
        moved("visitor", [1500, 0, 0, 0, 0, 0]),
    ]
    .concat()
    .replace(": moved", &format!(": {status}"))
}

#[when("she leaves her photos out, and asks for a dry run")]
fn she_leaves_photos_out(world: &World, day: &Day) -> Result<(), String> {
    // The last is no table; the orders are not it.
    config(
        world,
        "ignore = [\"cache_*\", \"photo\", \"draft\", \"orders_old\"]\n",
    )?;
    sync(world, day, &["--dryrun"])
}

#[then("it says what would move and its weight, and nothing has moved")]
fn what_would_move(world: &World, day: &Day) -> Result<(), String> {
    said(world, 0, &first_sync("preview", "would move"))?;
    nothing_moved(world, day)
}

/// The rows of `table` on the laptop and on the server.
fn of_each(world: &World, table: &str) -> Result<[Vec<Vec<String>>; 2], String> {
    let all = format!("SELECT * FROM {table} ORDER BY 1");
    Ok([
        rows_of(&laptop(world)?, &all)?,
        rows_of(&server(world)?, &all)?,
    ])
}

/// The lines of `whole` that tell of what a sync leaves alone.
fn left_alone(whole: &str) -> Vec<String> {
    let kept = [
        "_migratr",
        "cache_pages",
        "draft ",
        "photo",
        "sqlite_seq",
        "[",
    ];
    let lines = whole.lines();
    lines
        .filter(|line| kept.iter().any(|start| line.starts_with(start)))
        .map(str::to_owned)
        .collect()
}

#[then("each has the other's rows, a price that differs stops, and what is ignored is as it was")]
fn each_has_the_others(world: &World, day: &Day) -> Result<(), String> {
    said(world, 4, &first_sync("stopped in part", "moved"))?;
    for (table, rows) in [
        ("app_sqlite_cache", 1),
        ("artist", 3),
        ("drafts", 1),
        ("orders", 3),
        ("visitor", 1500),
    ] {
        let [here, there] = of_each(world, table)?;
        if here != there || here.len() != rows {
            return Err(format!("the laptop's {table} is {here:?}, there {there:?}"));
        }
    }
    let [here, there] = of_each(world, "album")?;
    if (here.len(), there.len()) != (4, 2) {
        return Err(format!("the albums moved: {there:?}"));
    }
    let (before, after) = (day.before.get().ok_or("no sync")?, both(world)?);
    for (before, after) in before.iter().zip(&after) {
        if left_alone(before) != left_alone(after) {
            return Err(format!("was {before}, is {after}"));
        }
    }
    Ok(())
}

#[when("she deletes an album both had from the start, and says the laptop's copies stay")]
fn she_deletes_an_album(world: &World, day: &Day) -> Result<(), String> {
    sql_on(&laptop(world)?, "DELETE FROM album WHERE id = 'pastel'")?;
    sync(world, day, &["--sync-mode", "source"])
}

#[then("the album is gone from the server and has the laptop's price")]
fn the_album_is_gone(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let line = "    deleted in target: pastel\n    overwritten in target: diamond\n";
    let [here, there] = of_each(world, "album")?;
    if output.status.code() == Some(0)
        && printed.contains(line)
        && here == there
        && here.len() == 3
        && here[0][3] == "Real(12.0)"
    {
        Ok(())
    } else {
        Err(format!(
            "the server has {there:?}; smugglr printed {printed}"
        ))
    }
}

#[when("she syncs the shop with a second database, at Cloudflare")]
fn a_second_database(world: &World, day: &Day) -> Result<(), String> {
    let (address, _) = d1(world, "shop", "second.db", &format!("{SCHEMA} {MORE}"))?;
    world.target.set(address);
    sync(world, day, &[])
}

#[then("that is a first sync of its own, and the server is still in step")]
fn a_first_sync_of_its_own(world: &World, day: &Day) -> Result<(), String> {
    let printed = |world: &World| -> Result<String, String> {
        let output = world.output.get().ok_or("smugglr was not run")?;
        if output.status.code() == Some(0) {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(format!("smugglr said {output:?}"))
        }
    };
    let first = printed(world)?;
    let second = world.folder()?.join("second.db").display().to_string();
    let count = rows_of(&second, "SELECT count(*) FROM album")?;
    if !first.contains("  first sync: ") || count != [["Integer(3)"]] {
        return Err(format!("the second has {count:?} albums: {first}"));
    }
    world.sync(&["--discover"])?;
    let discovered = printed(world)?;
    if !discovered
        .contains("target: d1://shop, account 0123456789abcdef0123456789abcdef, database ")
    {
        return Err(format!("smugglr said {discovered}"));
    }
    world.target.set(server(world)?);
    sync(world, day, &[])?;
    let again = printed(world)?;
    let in_step = [
        "album",
        "app_sqlite_cache",
        "artist",
        "drafts",
        "orders",
        "till",
        "visitor",
    ]
    .iter()
    .all(|table| again.contains(&format!("  {table}: in step\n")));
    if in_step && !again.contains("first sync") {
        nothing_moved(world, day)
    } else {
        Err(format!("smugglr printed {again}"))
    }
}
