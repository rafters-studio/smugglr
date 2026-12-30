//! The migration of `a_migration_carried` going wrong: every stop leaves both
//! databases as they were, and she can always go on.

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use rstest_bdd_macros::{given, then, when};
use rusqlite::Connection;
use serde_json::json;

use crate::a_migration_carried::{
    ADD_TAG, BARCODE_ANEW, BY_HAND, Carrying, FIRST, NO_CODE, TAG, VISITS, a_laptop, as_the_laptop,
    configure, exec, exec_there, ledger, migrations, migratr, place_address, printed, record, said,
    said_json, shop, snapshot_path, tables, write,
};
use crate::setup::{World, rows_of, sql_on};
use crate::week_of_selling::waits;

fn add_column(table: &str, name: &str) -> String {
    json!({"up": [{"op": "add_column", "table": table, "column": {"name": name, "type": "TEXT"}}]})
        .to_string()
}

fn price(path: &str, price: &str) -> Result<(), String> {
    sql_on(
        path,
        &format!("UPDATE album SET price = {price} WHERE id = 'pastel'"),
    )
}

/// What the price of the album both sides change is.
fn prices(carrying: &Carrying) -> Result<[String; 2], String> {
    let held = |path: &str| {
        rows_of(path, "SELECT price FROM album WHERE id = 'pastel'")
            .map(|rows| rows.concat().concat())
    };
    Ok([held(&carrying.laptop()?)?, held(&carrying.there()?)?])
}

#[given(
    "a shop on a laptop that ran its migrations, and {place} with no rows and a column of its own"
)]
fn a_shop_and_a_stray_column(
    world: &World,
    carrying: &Carrying,
    place: String,
) -> Result<(), String> {
    a_laptop(world, carrying)?;
    let stray = "ALTER TABLE credit ADD COLUMN stray TEXT;";
    carrying.make(
        world,
        place.contains("D1"),
        &format!("{BY_HAND} {stray} {VISITS}"),
    )
}

#[then("it stops and names the column, and nothing has changed")]
fn it_names_the_column(world: &World, carrying: &Carrying) -> Result<(), String> {
    let shape = "  shape: The table credit has different columns in the two places: stray. smugglr stopped \
         before reading any row and wrote nothing. smugglr never changes a shape. Give both places the \
         same shape, then run again.\n";
    let record = record(carrying, "stopped", FIRST, shape);
    let first = "The place has tables, no ledger and another shape, so nothing changed.\n";
    said(world, 3, &format!("{first}{record}"))?;
    carrying.unchanged()
}

#[when("she drops the column there, writes a migration, and allows 10 bytes for a first sync")]
fn she_drops_it(world: &World, carrying: &Carrying) -> Result<(), String> {
    sql_on(&carrying.there()?, "ALTER TABLE credit DROP COLUMN stray")?;
    write(
        world,
        "20261101000000_label.json",
        &add_column("album", "label"),
    )?;
    configure(world, "max_wire = 10", true)
}

#[then("it is too much for one sync, and nothing has changed")]
fn it_is_too_much(world: &World, carrying: &Carrying) -> Result<(), String> {
    let heavy = "  Too much for one sync: 9 rows, 265 B in 4 tables.\n  Move it with: smugglr stash \
         ./laptop.db <dir> --key-file <path> --node <name> --whole, then smugglr retrieve there <dir> \
         --key-file <path> --node <name>\n";
    let record = record(carrying, "too much", &format!("{FIRST}{heavy}"), "");
    let first = "The places are not in step, so no migration ran.\n";
    said(world, 5, &format!("{first}{record}"))?;
    carrying.unchanged()
}

#[when("she lifts the limit")]
fn she_lifts_the_limit(world: &World) -> Result<(), String> {
    configure(world, "", true)
}

#[then("the place has the shop, and has run the migration")]
fn the_place_has_it(world: &World, carrying: &Carrying) -> Result<(), String> {
    let record = record(carrying, "done", "", &tables(&[]));
    let first = "The place already has their shape: recorded in its ledger, running nothing: \
         20261001000000_open, 20261002000000_titles\n";
    said(world, 0, &format!("{first}in step\n{record}"))?;
    rows_of(&carrying.there()?, "SELECT label FROM album")?;
    as_the_laptop(world, carrying, (3, "7", 1))
}

#[when("both change a price, an artist goes from the laptop, and she writes a migration")]
fn both_change_a_price(world: &World, carrying: &Carrying) -> Result<(), String> {
    // The artist's delete waits for the album that stops, which references it.
    sql_on(
        &carrying.laptop()?,
        "UPDATE album SET price = 20, artist_id = 'sade' WHERE id = 'pastel';
         DELETE FROM artist WHERE id = 'nina';
         INSERT INTO artist VALUES ('miles', 'Miles Davis', NULL)",
    )?;
    price(&carrying.there()?, "21")?;
    write(
        world,
        "20261102000000_mood.json",
        &add_column("album", "mood"),
    )
}

#[then("it stops and names the price, and nothing has changed")]
fn it_names_the_price(world: &World, carrying: &Carrying) -> Result<(), String> {
    let held = "  artist: stopped\n    rows: nina\n    would move: 1 to target, 0 to source, 0 deleted in \
         target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source\n    These rows \
         were deleted in one place, and rows of album may still reference them. This run does not sync \
         album in full, so smugglr holds these deletes: in the other place a delete could take those \
         rows with it, by a cascade. The run is not done. Sync album in the same run, settling any row \
         that stops them, and these deletes follow.\n";
    let lines = tables(&[
        ("album", waits("album", "pastel")),
        ("artist", held.to_owned()),
    ]);
    let first = "The places are not in step, so no migration ran and neither place changed.\n";
    let record = record(carrying, "preview", "", &lines);
    said(world, 3, &format!("{first}{record}"))?;
    if snapshot_path(world)?.exists() {
        return Err("it took a snapshot".to_owned());
    }
    carrying.unchanged()
}

#[when("a price changes there while she checks")]
fn a_price_changes_there(carrying: &Carrying) -> Result<(), String> {
    price(&carrying.there()?, "23")
}

#[then("it stops and names the row, and nothing has changed")]
fn it_names_the_row(world: &World, carrying: &Carrying) -> Result<(), String> {
    said(world, 3, MOVED)?;
    carrying.unchanged()
}

const MOVED: &str = "The place changed since the snapshot, at album 'pastel', so nothing changed on it. \
     Bring those rows to the local database, or set safe to false under [migratr].\n";

#[when("she changes the same price, and turns safe off")]
fn she_turns_safe_off(world: &World, carrying: &Carrying) -> Result<(), String> {
    price(&carrying.laptop()?, "19")?;
    configure(world, "", false)
}

#[when("she carries, reading the record as JSON")]
fn she_carries_json(world: &World, carrying: &Carrying) -> Result<(), String> {
    carrying.run(world, &["--migratr", "--json"])
}

#[then("the place has run it, each side keeps its price, and the snapshot is the way back")]
fn each_keeps_its_price(world: &World, carrying: &Carrying) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let record = said_json(&output)?;
    let said = String::from_utf8_lossy(&output.stderr).replace('\\', "/");
    let stopped = &record["tables"]["album"];
    let prices = prices(carrying)?;
    let way_back = "Not done: the places are not in step.\nThe snapshot ";
    if output.status.code() == Some(4)
        && record["status"] == "stopped"
        && stopped.to_string().contains("pastel")
        && said.starts_with(way_back)
        && said.ends_with("/.migratr/snapshots/laptop.db.smugglr.db is the way back.\n")
        && prices == ["Real(19.0)", "Real(23.0)"]
        && snapshot_path(world)?.exists()
        && ledger(&carrying.there()?)?.len() == 4
    {
        Ok(())
    } else {
        Err(format!("{:?} {record:#} {said} {prices:?}", output.status))
    }
}

#[when("she carries and says the laptop's copy stays")]
fn she_carries_hers(world: &World, carrying: &Carrying) -> Result<(), String> {
    carrying.run(world, &["--migratr", "--sync-mode", "source"])
}

#[then("both hold the laptop's shop, and the snapshot is gone")]
fn both_hold_the_laptops(world: &World, carrying: &Carrying) -> Result<(), String> {
    let count = ledger(&carrying.laptop()?)?.len();
    as_the_laptop(world, carrying, (count, "7", 1))
}

#[when("both change a price again")]
fn both_change_it_again(carrying: &Carrying) -> Result<(), String> {
    price(&carrying.laptop()?, "24")?;
    price(&carrying.there()?, "25")
}

#[then("it says it would stop, and nothing has changed")]
fn it_would_stop(world: &World, carrying: &Carrying) -> Result<(), String> {
    let lines = tables(&[("album", waits("album", "pastel"))]);
    said(world, 3, &record(carrying, "preview", "", &lines))?;
    carrying.unchanged()
}

#[when("she writes a migration that rebuilds a table and its children")]
fn she_rebuilds_the_artists(world: &World) -> Result<(), String> {
    write(world, "20261103000000_no_code.json", NO_CODE)
}

/// The sale has an INTEGER PRIMARY KEY, and is a child of the table rebuilt.
#[then("the tables were rebuilt with no snapshot, and both hold the laptop's shop")]
fn no_snapshot_was_taken(world: &World, carrying: &Carrying) -> Result<(), String> {
    // One left behind would stop the next migration, at the row added there.
    let record = record(carrying, "done", "", &tables(&[]));
    let first = "Rebuilding album, artist, credit, sale on there: the app must not write to it until \
         this run is done.\n";
    said(world, 0, &format!("{first}in step\n{record}"))?;
    both_hold_the_laptops(world, carrying)
}

#[when("she writes a migration that fails there, on a row the laptop does not hold")]
fn a_migration_that_fails(world: &World, carrying: &Carrying) -> Result<(), String> {
    write(
        world,
        "20261104000000_one_title.json",
        r#"{"up": [{"op": "add_column", "table": "album", "column": {"name": "side", "type": "TEXT"}},
            {"op": "create_index", "name": "one_title", "table": "album", "columns": ["title"], "unique": true}]}"#,
    )?;
    sql_on(
        &carrying.there()?,
        "INSERT INTO album (id, title) VALUES ('again', 'Post')",
    )
}

#[then("it says what failed, and the place is as it was")]
fn it_says_what_failed(world: &World, carrying: &Carrying) -> Result<(), String> {
    let (code, said) = printed(world)?;
    if code == Some(4) && said.contains("UNIQUE constraint failed: album.title") {
        carrying.unchanged()
    } else {
        Err(format!("smugglr exited {code:?}, printing {said}"))
    }
}

#[when("she removes the row there")]
fn she_removes_the_row(carrying: &Carrying) -> Result<(), String> {
    sql_on(&carrying.there()?, "DELETE FROM album WHERE id = 'again'")
}

#[then("both hold the laptop's shop")]
fn both_hold_it(world: &World, carrying: &Carrying) -> Result<(), String> {
    both_hold_the_laptops(world, carrying)
}

#[when("she turns safe on, and migratr runs a migration on the laptop itself")]
fn migratr_runs_it(world: &World, carrying: &Carrying) -> Result<(), String> {
    write(
        world,
        "20261105000000_pressing.json",
        &add_column("album", "pressing"),
    )?;
    configure(world, "", true)?;
    migratr(world, &carrying.laptop()?, true).map(drop)
}

#[then("it stops for want of a snapshot, and nothing has changed")]
fn it_wants_a_snapshot(world: &World, carrying: &Carrying) -> Result<(), String> {
    no_snapshot_before(world, carrying, "20261105000000")
}

/// The snapshot smugglr took for the later one already holds the first.
#[then("it stops, for the snapshot is from after the first, and nothing has changed")]
fn it_wants_an_older_snapshot(world: &World, carrying: &Carrying) -> Result<(), String> {
    if !snapshot_path(world)?.exists() {
        return Err("there is no snapshot".to_owned());
    }
    no_snapshot_before(world, carrying, "20261106000000")
}

fn no_snapshot_before(world: &World, carrying: &Carrying, version: &str) -> Result<(), String> {
    said(
        world,
        3,
        &format!(
            "Migration {version} ran on the local database with no verified snapshot from before it, \
         so nothing changed on the place. Either migratr down and run smugglr again, or set safe to \
         false under [migratr].\n"
        ),
    )?;
    carrying.unchanged()
}

#[when("migratr takes it down again")]
fn migratr_takes_it_down(world: &World, carrying: &Carrying) -> Result<(), String> {
    migratr(world, &carrying.laptop()?, false).map(drop)
}

/// The first changes no shape, so the places are in step for the second.
#[when("migratr runs another on the laptop itself, and she writes one more")]
fn migratr_runs_another(world: &World, carrying: &Carrying) -> Result<(), String> {
    let caps = json!({"up": [{"op": "raw_sql", "up": "UPDATE credit SET role = lower(role)"}]});
    write(world, "20261106000000_lower.json", &caps.to_string())?;
    migratr(world, &carrying.laptop()?, true)?;
    write(
        world,
        "20261107000000_sleeve.json",
        &add_column("album", "sleeve"),
    )
}

#[when("she carries once with safe off")]
fn she_carries_without_safe(world: &World, carrying: &Carrying) -> Result<(), String> {
    configure(world, "", false)?;
    carrying.run(world, &["--migratr"])?;
    configure(world, "", true)
}

const ANEW: &str = "20261201000000_barcode_anew.json";

#[when("its file is changed once the laptop has run it")]
fn its_file_is_changed(world: &World) -> Result<(), String> {
    write(
        world,
        ANEW,
        &BARCODE_ANEW.replace("INTEGER\"}}]", "TEXT\"}}]"),
    )
}

#[then("it stops and names the file it lacks, and nothing has changed")]
fn it_names_the_file(world: &World, carrying: &Carrying) -> Result<(), String> {
    said(
        world,
        3,
        "migration 20261201000000 in the local ledger has no file with its checksum in \
         ./migrations. Nothing changed.\n",
    )?;
    carrying.unchanged()
}

#[when("the file is as it was, and a price changes there while she checks")]
fn the_file_is_as_it_was(world: &World, carrying: &Carrying) -> Result<(), String> {
    write(world, ANEW, BARCODE_ANEW)?;
    price(&carrying.there()?, "23")
}

#[when("that price is as it was, and an album is added there")]
fn an_album_is_added(carrying: &Carrying) -> Result<(), String> {
    let [was, _] = prices(carrying)?;
    let was = was.trim_start_matches("Real(").trim_end_matches(')');
    price(&carrying.there()?, was)?;
    sql_on(
        &carrying.there()?,
        "INSERT INTO album (id, title) VALUES ('debut', 'Debut')",
    )
}

#[then("it stops and names the album added, and nothing has changed")]
fn it_names_the_added(world: &World, carrying: &Carrying) -> Result<(), String> {
    said(world, 3, &MOVED.replace("pastel", "debut"))?;
    carrying.unchanged()
}

#[when("that album goes again, and another is deleted there")]
fn an_album_is_deleted(carrying: &Carrying) -> Result<(), String> {
    sql_on(
        &carrying.there()?,
        "DELETE FROM album WHERE id IN ('debut', 'post')",
    )
}

#[then("it stops and names the album deleted, and nothing has changed")]
fn it_names_the_deleted(world: &World, carrying: &Carrying) -> Result<(), String> {
    said(world, 3, &MOVED.replace("pastel", "post"))?;
    carrying.unchanged()
}

#[when("somebody runs a migration there that the laptop has not")]
fn somebody_else_migrates(carrying: &Carrying) -> Result<(), String> {
    sql_on(
        &carrying.there()?,
        "ALTER TABLE album ADD COLUMN ahead TEXT;
         INSERT INTO _migratr_migrations VALUES (20270101000000, 'ahead', 'abc', 'then', NULL, NULL)",
    )
}

#[when("what ran there has the version of one of hers, and other contents")]
fn another_under_her_version(carrying: &Carrying) -> Result<(), String> {
    sql_on(
        &carrying.there()?,
        "UPDATE _migratr_migrations SET version = 20261201000000, name = 'barcode_anew' \
         WHERE version = 20270101000000",
    )
}

#[then("it stops and names the version, and nothing has changed")]
fn it_names_the_version(world: &World, carrying: &Carrying) -> Result<(), String> {
    not_hers(world, carrying, "20270101000000")
}

#[then("it stops and names that version, and nothing has changed")]
fn it_names_that_version(world: &World, carrying: &Carrying) -> Result<(), String> {
    not_hers(world, carrying, "20261201000000")
}

fn not_hers(world: &World, carrying: &Carrying, version: &str) -> Result<(), String> {
    said(
        world,
        3,
        &format!(
            "migration {version} is in the ledger of there and has not run on the local database \
         with the same checksum. Only one thing fixes it: migratr up on the local database, with \
         that migration's file. Nothing changed.\n"
        ),
    )?;
    carrying.unchanged()
}

// A migration that empties a table it does not name.

const TRACKS: &str = r#"{"up": [{"op": "create_table", "table": "track", "columns": [
    {"name": "id", "type": "TEXT", "primary_key": 1},
    {"name": "album_id", "type": "TEXT",
     "references": {"table": "album", "column": "id", "on_delete": "CASCADE"}}]}]}"#;
/// SQLite empties a table before it drops it, and the foreign key then empties
/// the tracks, which nothing here names (migratr #110).
const NO_ALBUMS: &str = r#"{"up": [{"op": "drop_table", "table": "album", "definition": {
    "name": "album", "columns": [{"name": "id", "type": "TEXT", "primary_key": 1}],
    "sql": "CREATE TABLE album (id TEXT PRIMARY KEY)"}}]}"#;
const THREE_TRACKS: &str =
    "INSERT INTO track VALUES ('t1', 'post'), ('t2', 'post'), ('t3', 'pastel');";

fn tracks(path: &str) -> Result<usize, String> {
    Ok(rows_of(path, "SELECT * FROM track")?.len())
}

/// Kept only on the laptop, in tables the config ignores, one with no key.
const KEPT_AWAY: &str = "CREATE TABLE kept_away (id TEXT PRIMARY KEY,
        album_id TEXT REFERENCES album (id) ON DELETE CASCADE);
    INSERT INTO kept_away VALUES ('k1', 'post');
    CREATE TABLE kept_words (album_id TEXT REFERENCES album (id) ON DELETE CASCADE, word TEXT);
    INSERT INTO kept_words VALUES ('post', 'swordfish'), ('pastel', 'a word');";

#[given(
    "a shop whose albums have tracks, on a laptop that keeps {journal}, and in {place}, in step"
)]
fn a_shop_with_tracks(
    world: &World,
    carrying: &Carrying,
    journal: String,
    place: String,
) -> Result<(), String> {
    a_laptop(world, carrying)?;
    write(world, "20261003000000_tracks.json", TRACKS)?;
    let laptop = carrying.laptop()?;
    migratr(world, &laptop, true)?;
    let mode = if journal == "a -wal" { "WAL" } else { "DELETE" };
    sql_on(
        &laptop,
        &format!("PRAGMA journal_mode = {mode}; {THREE_TRACKS} {KEPT_AWAY}"),
    )?;
    carrying.make(world, place.contains("D1"), VISITS)?;
    carrying.run(world, &["--migratr"])?;
    let (code, said) = printed(world)?;
    if code == Some(0) && tracks(&carrying.there()?)? == 3 {
        Ok(())
    } else {
        Err(format!("smugglr exited {code:?}, printing {said}"))
    }
}

/// What it says of the way back.
const PUT_BACK: &str = "The snapshot ./.migratr/snapshots/laptop.db.smugglr-before.db is the way back. With \
     nothing else using ./laptop.db, remove ./laptop.db-wal, ./laptop.db-shm and ./laptop.db-journal if \
     they are there, then move the snapshot over ./laptop.db, and run again. That undoes the migration and every other change \
     made to ./laptop.db since. If the migration was meant to do it, set safe to false under [migratr] \
     instead, and delete the snapshot once the change is where it should be.\n";
const NOT_BACK: &str = "The last migration changed rows of a table it does not name, or was cut off \
     before that was checked, so nothing changed.";

/// What a sync and a stash add, which do not look at the rows.
const WHICH: &str = " smugglr sync with --migratr says which, and goes on by itself when no such row \
     changed.";
const CUT_OFF: &str =
    "The last run was cut off before it was done, and this one goes on from there.";
const NONE_RAN: &str =
    "The last run was cut off before its migration had run, so this one goes on.\n";

/// The migration never ends, so smugglr is killed in the middle of it.
#[when(
    "her run of a migration is killed in the middle, she writes another in its place, and edits a credit"
)]
fn she_is_cut_off(world: &World, carrying: &Carrying) -> Result<(), String> {
    let name = "20261110000000_label.json";
    let endless = "CREATE TABLE never AS WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 \
         FROM n) SELECT max(i) FROM n";
    let raw = json!({"up": [{"op": "raw_sql", "up": endless}]});
    write(world, name, &raw.to_string())?;
    let source = world.source.get().ok_or("no source named")?;
    let mut run = Command::new(env!("CARGO_BIN_EXE_smugglr"))
        .args(["sync", &source, &place_address(world)?, "--migratr"])
        .env("XDG_CONFIG_HOME", world.xdg()?)
        .envs(world.env.get().unwrap_or_default())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|err| err.to_string())?;
    let aside = aside(world)?;
    let since = Instant::now();
    while !Path::new(&aside).exists() && since.elapsed() < Duration::from_secs(30) {
        std::thread::sleep(Duration::from_millis(5));
    }
    let ended = run.try_wait().map_err(|err| err.to_string())?;
    let _ = run.kill();
    run.wait().map_err(|err| err.to_string())?;
    if ended.is_some() || !Path::new(&aside).exists() {
        return Err(format!("{ended:?}, and no snapshot was set aside"));
    }
    write(world, name, &add_column("credit", "label"))?;
    she_edits_a_credit(carrying)
}

#[then("it says none had run and what the laptop would run, and nothing has changed")]
fn it_was_cut_off(world: &World, carrying: &Carrying) -> Result<(), String> {
    let (code, said) = printed(world)?;
    let would = "--dryrun: the local database would run:\n";
    let label = "\nALTER TABLE \"credit\" ADD COLUMN \"label\" TEXT\n";
    if code == Some(0)
        && said.starts_with(&format!("{NONE_RAN}{would}"))
        && said.contains(label)
        && Path::new(&aside(world)?).exists()
    {
        carrying.unchanged()
    } else {
        Err(format!("smugglr exited {code:?}, printing {said}"))
    }
}

/// As a run killed just after the laptop ran it leaves the two.
#[when("she takes the edit back, and the laptop has run it, with nothing checked")]
fn the_laptop_has_run_it(world: &World, carrying: &Carrying) -> Result<(), String> {
    let back = "UPDATE credit SET role = 'producer' WHERE id = 'c1'";
    sql_on(&carrying.laptop()?, back)?;
    migratr(world, &carrying.laptop()?, true).map(drop)
}

#[then("it checks that one, and stops for her to check it too")]
fn it_checks_that_one(world: &World, carrying: &Carrying) -> Result<(), String> {
    let ran = "snapshot: ./.migratr/snapshots/laptop.db.smugglr.db\nThe local database ran \
         [20261110000000]. Check it, then run the command again to carry it to there.\n";
    let checked = "Checked now: [20261110000000] changed no row of a table it does not name.";
    said(world, 4, &format!("{CUT_OFF}\n{checked}\n{ran}"))?;
    carrying.unchanged()
}

#[when("she writes a migration that fails on the laptop")]
fn one_that_fails_here(world: &World) -> Result<(), String> {
    write(
        world,
        FAILS_HERE,
        r#"{"up": [{"op": "create_index", "name": "one_each", "table": "album", "columns": ["artist_id"], "unique": true}]}"#,
    )
}

const FAILS_HERE: &str = "20261111000000_one_each.json";

#[then("it says what failed, nothing has changed, and she can still sync")]
fn she_can_still_sync(world: &World, carrying: &Carrying) -> Result<(), String> {
    let (code, said) = printed(world)?;
    if code != Some(3) || !said.contains("UNIQUE constraint failed: album.artist_id") {
        return Err(format!("smugglr exited {code:?}, printing {said}"));
    }
    carrying.unchanged()?;
    world.sync_ok()
}

const BEFORE: &str = "20261112000000_side.json";
const AFTER: &str = "20261203000000_length.json";

#[when("she writes one that drops the albums in its place, between two that name the tracks")]
fn she_drops_the_albums(world: &World) -> Result<(), String> {
    std::fs::remove_file(migrations(world)?.join(FAILS_HERE)).map_err(|err| err.to_string())?;
    write(world, BEFORE, &add_column("track", "side"))?;
    write(world, AFTER, &add_column("track", "length"))?;
    write(world, "20261202000000_no_albums.json", NO_ALBUMS)
}

#[then(
    "it stops at that one and names both tables that lost rows, the place is as it was, and the snapshot is the way back"
)]
fn it_names_the_emptied_table(world: &World, carrying: &Carrying) -> Result<(), String> {
    let lost = "Migration 20261202000000_no_albums changed rows of a table it does not name: \
         kept_away, in 1 of its rows; kept_words, in 2 of its rows; track, in 3 of its rows, the first 't1'. \
         Nothing was carried to there.\n";
    said(world, 4, &format!("{lost}{PUT_BACK}"))?;
    let held = tracks(&aside(world)?)?;
    if held != 3 {
        return Err(format!("the snapshot holds {held} tracks"));
    }
    carrying.place_unchanged()
}

fn aside(world: &World) -> Result<String, String> {
    let path = snapshot_path(world)?.with_file_name("laptop.db.smugglr-before.db");
    Ok(path.display().to_string())
}

#[when("she edits a credit")]
fn she_edits_a_credit(carrying: &Carrying) -> Result<(), String> {
    let sql = "UPDATE credit SET role = 'producer, mixing' WHERE id = 'c1'";
    sql_on(&carrying.laptop()?, sql)
}

#[then(
    "it stops until the snapshot is put back, says how and what goes with it, and nothing has changed"
)]
fn it_waits_for_the_snapshot(world: &World, carrying: &Carrying) -> Result<(), String> {
    let differ = "Rows that differ from the snapshot now, by table: album 3, credit 1, \
         kept_away 1, kept_words 2, track 3.\n";
    said(world, 3, &format!("{NOT_BACK}\n{PUT_BACK}{differ}"))?;
    carrying.unchanged()
}

#[then("it stops for the rows that are not back, and nothing has changed")]
fn it_stops_for_the_rows(world: &World, carrying: &Carrying) -> Result<(), String> {
    let differ = "Rows that differ from the snapshot now, by table: album 3, kept_away 1, kept_words 2, track 3.\n";
    said(world, 3, &format!("{NOT_BACK}\n{PUT_BACK}{differ}"))?;
    carrying.unchanged()
}

#[when("she syncs, either way round, asks what a sync would do, and stashes the laptop")]
fn she_tries_the_rest(world: &World, carrying: &Carrying) -> Result<(), String> {
    carrying.keep()?;
    let (laptop, there) = (carrying.laptop()?, place_address(world)?);
    let folder = world.folder()?;
    let (key, blobs) = (folder.join("key"), folder.join("blobs"));
    std::fs::write(&key, "ab".repeat(32)).map_err(|err| err.to_string())?;
    std::fs::create_dir_all(&blobs).map_err(|err| err.to_string())?;
    let [key, blobs] = [key, blobs].map(|path| path.display().to_string());
    let answers = [
        vec!["sync", &laptop, &there],
        vec!["sync", &there, &laptop],
        vec!["sync", &laptop, &there, "--dryrun"],
        vec![
            "stash",
            &laptop,
            &blobs,
            "--key-file",
            &key,
            "--node",
            "laptop",
        ],
    ]
    .iter()
    .map(|args| world.smugglr(args))
    .collect::<Result<_, _>>()?;
    carrying.answers.set(answers);
    Ok(())
}

#[then("each stops until the snapshot is put back and says how, and nothing has changed")]
fn each_waits(world: &World, carrying: &Carrying) -> Result<(), String> {
    for answer in carrying.answers.get().ok_or("smugglr was not run")? {
        world.output.set(answer.clone());
        let (code, said) = printed(world)?;
        if code != Some(3)
            || !answer.stdout.is_empty()
            || !said.starts_with(&format!("{NOT_BACK}{WHICH}\n{PUT_BACK}"))
        {
            return Err(format!("smugglr exited {code:?}, printing {said}"));
        }
    }
    let blobs = std::fs::read_dir(world.folder()?.join("blobs")).map_err(|err| err.to_string())?;
    if blobs.count() != 0 {
        return Err("a blob was made".to_owned());
    }
    carrying.unchanged()
}

#[when("she turns safe off, and syncs")]
fn she_syncs_without_safe(world: &World, carrying: &Carrying) -> Result<(), String> {
    configure(world, "", false)?;
    carrying.run(world, &[])
}

#[then("it goes on, and stops on the two shapes")]
fn it_stops_on_the_shapes(world: &World, carrying: &Carrying) -> Result<(), String> {
    let (code, said) = printed(world)?;
    if code == Some(3) && said.contains("  shape: The table album is in ") {
        carrying.unchanged()
    } else {
        Err(format!("smugglr exited {code:?}, printing {said}"))
    }
}

/// The rows it emptied stay empty, and both ledgers are alike again.
#[when("she turns safe on, and migratr takes down what has run")]
fn migratr_takes_them_down(world: &World, carrying: &Carrying) -> Result<(), String> {
    configure(world, "", true)?;
    for _ in 0..2 {
        migratr(world, &carrying.laptop()?, false)?;
    }
    if ledger(&carrying.laptop()?)? == ledger(&aside(world)?)? {
        Ok(())
    } else {
        Err("the ledgers differ".to_owned())
    }
}

/// With a -wal, the app's last edits are in it alone. With a rollback journal,
/// the edit is half in the database, and the journal is there to undo it. Each
/// stays beside the database, and SQLite would play it into what is put there.
#[when("her app is killed in the middle of an edit, and she does what it says")]
fn she_does_what_it_says(world: &World, carrying: &Carrying) -> Result<(), String> {
    let words = |err: std::io::Error| err.to_string();
    let laptop = carrying.laptop()?;
    let app = Connection::open(&laptop).map_err(|err| err.to_string())?;
    let sql = |text: &str| app.execute_batch(text).map_err(|err| err.to_string());
    let journals = ["-wal", "-shm", "-journal"].map(|end| format!("{laptop}{end}"));
    let wal = rows_of(&laptop, "PRAGMA journal_mode")?.concat() == ["Text(\"wal\")"];
    if wal {
        sql("UPDATE sale SET paid = 0; DELETE FROM credit;")?;
    } else {
        // More than the cache holds, so that it is written before it is done.
        sql(
            "PRAGMA cache_size = 2; BEGIN; UPDATE sale SET paid = 0; DELETE FROM credit;
             WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500)
             INSERT INTO credit SELECT i, NULL, hex(zeroblob(200)), NULL FROM n;",
        )?;
    }
    let held = std::fs::read(&laptop).map_err(words)?;
    let left = journals.clone().map(|file| std::fs::read(file).ok());
    drop(app);
    std::fs::write(&laptop, held).map_err(words)?;
    for (file, bytes) in journals.iter().zip(&left) {
        if let Some(bytes) = bytes {
            std::fs::write(file, bytes).map_err(words)?;
        }
    }
    if [left[0].is_some(), left[2].is_some()] != [wal, !wal] {
        return Err("the app left no journal".to_owned());
    }

    for file in journals.iter().filter(|file| Path::new(file).exists()) {
        std::fs::remove_file(file).map_err(words)?;
    }
    std::fs::rename(aside(world)?, &laptop).map_err(words)?;
    let checked = rows_of(&laptop, "PRAGMA integrity_check")?.concat();
    // All as it was when both were in step.
    if checked == ["Text(\"ok\")"] && shop(&laptop)? == shop(&carrying.there()?)? {
        Ok(())
    } else {
        Err(format!(
            "{checked:?}, and the laptop has {:?}",
            shop(&laptop)?
        ))
    }
}

#[when("she writes a migration with raw SQL in place of that one")]
fn she_writes_another(world: &World) -> Result<(), String> {
    let dir = migrations(world)?;
    for name in [BEFORE, AFTER] {
        std::fs::remove_file(dir.join(name)).map_err(|err| err.to_string())?;
    }
    std::fs::rename(
        dir.join("20261202000000_no_albums.json"),
        dir.with_file_name("later.json"),
    )
    .map_err(|err| err.to_string())?;
    write(
        world,
        "20261201000000_dear.json",
        r#"{"up": [{"op": "raw_sql", "up": "CREATE VIEW dear AS SELECT id FROM album WHERE price > 20",
            "down": "DROP VIEW dear"}]}"#,
    )
}

const NOT_CHECKED: &str = "Migration 20261201000000_dear does not name the tables it changes, as raw \
     SQL does not, so what it did to their rows could not be checked.\n";
const RAN_DEAR: &str = "The local database ran [20261201000000]. Check it, then run the command again \
     to carry it to there.\n";
const TAKEN: &str = "snapshot: ./.migratr/snapshots/laptop.db.smugglr.db\n";

/// Sets the snapshot aside again, as a run killed just before it gives the
/// snapshot its name back leaves it.
fn killed_at_the_end(world: &World) -> Result<(), String> {
    std::fs::rename(snapshot_path(world)?, aside(world)?).map_err(|err| err.to_string())
}

#[when("that run had been killed just before its end, and she carries")]
fn she_goes_on(world: &World, carrying: &Carrying) -> Result<(), String> {
    killed_at_the_end(world)?;
    carrying.run(world, &["--migratr"])
}

#[then("it goes on from there, and says again that one could not be checked")]
fn it_says_so_again(world: &World, carrying: &Carrying) -> Result<(), String> {
    let want = format!("{CUT_OFF}\n{NOT_CHECKED}{TAKEN}{RAN_DEAR}");
    said(world, 4, &want)?;
    carrying.unchanged()
}

const NO_TRACKS: &str = "20261201500000_no_tracks.json";

/// Both ledgers and both schemas are alike again, and the tracks are gone.
#[when("a run of raw SQL that deletes the tracks is killed there, and migratr takes it down")]
fn the_tracks_are_deleted(world: &World, carrying: &Carrying) -> Result<(), String> {
    let raw = json!({"op": "raw_sql", "up": "DELETE FROM track", "down": "SELECT 1"});
    write(world, NO_TRACKS, &json!({"up": [raw]}).to_string())?;
    carrying.run(world, &["--migratr"])?;
    killed_at_the_end(world)?;
    migratr(world, &carrying.laptop()?, false).map(drop)
}

#[then("it stops for the tracks that are not back, and nothing has changed")]
fn it_stops_for_the_tracks(world: &World, carrying: &Carrying) -> Result<(), String> {
    let differ = "Rows that differ from the snapshot now, by table: track 3.\n";
    said(world, 3, &format!("{NOT_BACK}\n{PUT_BACK}{differ}"))?;
    carrying.unchanged()
}

#[when("she puts the snapshot back, and that migration away")]
fn she_puts_it_back(world: &World, carrying: &Carrying) -> Result<(), String> {
    let words = |err: std::io::Error| err.to_string();
    std::fs::rename(aside(world)?, carrying.laptop()?).map_err(words)?;
    std::fs::remove_file(migrations(world)?.join(NO_TRACKS)).map_err(words)
}

#[then("it says that one could not be checked, and the laptop has run it with every track")]
fn it_could_not_be_checked(world: &World, carrying: &Carrying) -> Result<(), String> {
    said(world, 4, &format!("{TAKEN}{NOT_CHECKED}{RAN_DEAR}"))?;
    let laptop = carrying.laptop()?;
    rows_of(&laptop, "SELECT * FROM dear")?;
    match tracks(&laptop)? {
        3 => carrying.place_unchanged(),
        held => Err(format!("the laptop holds {held} tracks")),
    }
}

#[then("both sides hold every track")]
fn both_hold_every_track(world: &World, carrying: &Carrying) -> Result<(), String> {
    let count = ledger(&carrying.laptop()?)?.len();
    as_the_laptop(world, carrying, (count, "7", 1))?;
    let held = [tracks(&carrying.laptop()?)?, tracks(&carrying.there()?)?];
    if held == [3, 3] {
        Ok(())
    } else {
        Err(format!("the tracks are {held:?}"))
    }
}

#[when("she turns safe off, and writes the migration again")]
fn she_writes_it_again(world: &World) -> Result<(), String> {
    write(world, "20261202000000_no_albums.json", NO_ALBUMS)?;
    configure(world, "", false)
}

#[then("nothing is checked, and the laptop has run it")]
fn nothing_is_checked(world: &World, carrying: &Carrying) -> Result<(), String> {
    said(
        world,
        4,
        "The local database ran [20261202000000]. Check it, then run the command again to carry it \
         to there.\n",
    )?;
    let held = ledger(&carrying.laptop()?)?.len();
    if held == 6 {
        carrying.place_unchanged()
    } else {
        Err(format!("the laptop's ledger holds {held}"))
    }
}

#[then("the albums and the tracks are gone from both, as she meant")]
fn they_are_gone(world: &World, carrying: &Carrying) -> Result<(), String> {
    let (code, said) = printed(world)?;
    let left = [carrying.laptop()?, carrying.there()?].map(|path| {
        let albums = rows_of(&path, "SELECT 1 FROM sqlite_schema WHERE name = 'album'");
        Ok::<_, String>((albums?.len(), tracks(&path)?))
    });
    if code == Some(0) && left == [Ok((0, 0)), Ok((0, 0))] {
        Ok(())
    } else {
        Err(format!(
            "smugglr exited {code:?}, leaving {left:?}, printing {said}"
        ))
    }
}

// A rebuild that would lose rows.

#[given("a parent table on a laptop and there, in step, and a rebuild of it with {trouble}")]
fn a_rebuild_with(world: &World, carrying: &Carrying, trouble: String) -> Result<(), String> {
    let drop_code = json!({"op": "drop_column", "table": "parent",
        "column": {"name": "code", "type": "TEXT", "unique": true}});
    let raw = json!({"op": "raw_sql", "up": "CREATE TABLE made (id TEXT PRIMARY KEY)"});
    let (mut up, mut later) = (vec![drop_code], None);
    let mut more = "";
    let mut child = "";
    let mut own = "";
    match trouble.as_str() {
        "raw SQL in the same migration" => up.push(raw),
        "raw SQL in a later one" => later = Some(raw),
        "a table that references itself" => more = ", boss TEXT REFERENCES parent (id)",
        "two tables that reference each other" => {
            more = ", last TEXT REFERENCES child (id)";
            child =
                "CREATE TABLE child (id TEXT PRIMARY KEY, parent_id TEXT REFERENCES parent (id));";
        }
        "an ignored table that references it" => {
            own = "CREATE TABLE kept_away (id TEXT PRIMARY KEY, p TEXT REFERENCES parent (id));
                INSERT INTO kept_away VALUES ('k1', 'p1');";
        }
        other => return Err(format!("no trouble is {other}")),
    }
    let sql = format!(
        "{child} CREATE TABLE parent (id TEXT PRIMARY KEY, code TEXT UNIQUE{more});
         INSERT INTO parent (id, code) VALUES ('p1', 'a'), ('p2', 'b');"
    );
    write(
        world,
        "20270101000000_rebuild.json",
        &json!({"up": up}).to_string(),
    )?;
    if let Some(later) = later {
        write(
            world,
            "20270201000000_later.json",
            &json!({"up": [later]}).to_string(),
        )?;
    }
    let laptop = world.place("laptop.db", &sql)?;
    world.source.set(laptop.clone());
    carrying.laptop.set(laptop);
    carrying.make(world, false, &format!("{sql} {own}"))?;
    configure(world, "", true)?;
    world.sync_ok()
}

#[then("it stops and says {why}, and nothing there was dropped")]
fn it_says_why(world: &World, carrying: &Carrying, why: String) -> Result<(), String> {
    let (code, said) = printed(world)?;
    if code == Some(3) && said.starts_with(&why) {
        carrying.unchanged()
    } else {
        Err(format!("smugglr exited {code:?}, printing {said}"))
    }
}

// `smugglr exec` refusing.

#[given("migratr has run a migration on the laptop")]
fn migratr_ran_one(world: &World, carrying: &Carrying) -> Result<(), String> {
    write(world, &format!("{TAG}_tag.json"), ADD_TAG)?;
    carrying.ran.set(migratr(world, &carrying.laptop()?, true)?);
    Ok(())
}

/// A laptop's database, the version and way asked for, and the statements.
type Call<'a> = (&'a str, &'a str, &'a str, Vec<String>);

/// Calls exec with each of `calls`, and keeps what it answers.
fn ask(world: &World, carrying: &Carrying, calls: &[Call]) -> Result<(), String> {
    carrying.keep()?;
    let answers = calls.iter().map(|(laptop, version, way, batch)| {
        exec_there(world, carrying, (laptop, version, way), batch)
    });
    carrying.answers.set(answers.collect::<Result<_, _>>()?);
    Ok(())
}

/// Each of a step's calls exited 3 for its reason, and nothing changed.
fn refused(carrying: &Carrying, reasons: &[&str]) -> Result<(), String> {
    let answers = carrying.answers.get().ok_or("exec was not run")?;
    let given = answers
        .iter()
        .map(|answer| Ok((answer.status.code(), said_json(answer)?["refused"].clone())))
        .collect::<Result<Vec<_>, String>>()?;
    let wanted: Vec<_> = reasons
        .iter()
        .map(|&reason| (Some(3), reason.into()))
        .collect();
    if given == wanted {
        carrying.unchanged()
    } else {
        Err(format!("exec answered {answers:?}, not {reasons:?}"))
    }
}

fn ran(carrying: &Carrying) -> Result<Vec<String>, String> {
    carrying
        .ran
        .get()
        .ok_or_else(|| "migratr ran nothing".to_owned())
}

/// `batch` with one byte of its first statement changed, which means the same.
fn a_byte_changed(batch: &[String]) -> Vec<String> {
    let mut changed = batch.to_vec();
    changed[0] = format!("{}{}", changed[0][..1].to_lowercase(), &changed[0][1..]);
    changed
}

/// A copy of the laptop's database, to change.
fn a_copy(world: &World, carrying: &Carrying) -> Result<String, String> {
    let copy = world.folder()?.join("copy.db");
    std::fs::copy(carrying.laptop()?, &copy).map_err(|err| err.to_string())?;
    Ok(copy.display().to_string())
}

const ANOTHER: &str = "20261107000002";

#[when("migratr sends other statements, or another version")]
fn other_statements(world: &World, carrying: &Carrying) -> Result<(), String> {
    let (laptop, batch) = (carrying.laptop()?, ran(carrying)?);
    let mut longer = batch.clone();
    longer.push("DROP TABLE stock".to_owned());
    let calls = [
        (laptop.as_str(), TAG, "--up", a_byte_changed(&batch)),
        (&laptop, TAG, "--up", longer),
        (&laptop, ANOTHER, "--up", batch),
    ];
    ask(world, carrying, &calls)
}

#[then("exec refuses each with its reason, and the place is as it was")]
fn it_refuses_each(carrying: &Carrying) -> Result<(), String> {
    refused(carrying, &["hash", "hash", "version"])
}

#[when("the laptop's ledger has no hash for it")]
fn no_hash(world: &World, carrying: &Carrying) -> Result<(), String> {
    let copy = a_copy(world, carrying)?;
    sql_on(&copy, "UPDATE _migratr_migrations SET up_hash = NULL")?;
    ask(world, carrying, &[(&copy, TAG, "--up", ran(carrying)?)])
}

#[then("exec refuses it for that, and the place is as it was")]
fn it_refuses_without_a_hash(carrying: &Carrying) -> Result<(), String> {
    refused(carrying, &["null_hash"])
}

/// Changes the text of the place's CHECK.
fn check(carrying: &Carrying, was: &str, is: &str) -> Result<(), String> {
    let sql = format!(
        "PRAGMA writable_schema = ON;
         UPDATE sqlite_schema SET sql = replace(sql, '{was}', '{is}') WHERE name = 'stock'"
    );
    sql_on(&carrying.there()?, &sql)
}

#[when("a CHECK there is not the laptop's")]
fn another_check(world: &World, carrying: &Carrying) -> Result<(), String> {
    check(carrying, "qty >= 0", "qty >= 1")?;
    ask(
        world,
        carrying,
        &[(&carrying.laptop()?, TAG, "--up", ran(carrying)?)],
    )
}

#[then("exec refuses it for the shape, and the place is as it was")]
fn it_refuses_the_shape(carrying: &Carrying) -> Result<(), String> {
    refused(carrying, &["fingerprint"])?;
    check(carrying, "qty >= 1", "qty >= 0")
}

#[when("two of the rows there cannot share the migration's unique index")]
fn two_rows_alike(world: &World, carrying: &Carrying) -> Result<(), String> {
    sql_on(&carrying.there()?, "UPDATE stock SET qty = 3")?;
    ask(
        world,
        carrying,
        &[(&carrying.laptop()?, TAG, "--up", ran(carrying)?)],
    )
}

#[then("exec says what failed, and the place is as it was")]
fn it_says_what_exec_failed(carrying: &Carrying) -> Result<(), String> {
    let answers = carrying.answers.get().ok_or("exec was not run")?;
    let said = said_json(&answers[0])?;
    // D1 does not say which statement of a batch failed.
    let failed = if carrying.d1.get() == Some(true) {
        String::new()
    } else {
        ran(carrying)?[1].clone()
    };
    let error = said["error"].as_str().unwrap_or_default();
    if answers[0].status.code() == Some(1)
        && said["failed"] == failed
        && error.contains("UNIQUE constraint failed: stock.qty")
    {
        carrying.unchanged()
    } else {
        Err(format!("exec answered {answers:?}"))
    }
}

/// The laptop still has the migration; then a copy of it, where migratr went
/// down, sends one byte changed, and a version the place never had.
#[when("migratr sends the way down too soon, or not as it was")]
fn down_too_soon(world: &World, carrying: &Carrying) -> Result<(), String> {
    let laptop = carrying.laptop()?;
    sql_on(
        &carrying.there()?,
        "UPDATE stock SET qty = 4 WHERE id = 's2'",
    )?;
    let up = exec_there(world, carrying, (&laptop, TAG, "--up"), &ran(carrying)?)?;
    let print = said_json(&up)?["fingerprint"].as_str().map(str::to_owned);
    carrying.print.set(print.ok_or("no fingerprint")?);
    let copy = a_copy(world, carrying)?;
    let down = migratr(world, &copy, false)?;
    let calls = [
        (laptop.as_str(), TAG, "--down", down.clone()),
        (&copy, TAG, "--down", a_byte_changed(&down)),
        (&copy, ANOTHER, "--down", down),
    ];
    ask(world, carrying, &calls)
}

#[then("exec refuses each way down, and the place is as it was")]
fn it_refuses_each_down(carrying: &Carrying) -> Result<(), String> {
    refused(carrying, &["version", "hash", "version"])
}

#[when("migratr asks for a table's rows, or for nothing")]
fn asks_for_rows(world: &World, carrying: &Carrying) -> Result<(), String> {
    let place = place_address(world)?;
    let calls: [&[&str]; 4] = [
        &[&place, "--read", "SELECT * FROM stock"],
        &[&place, "--read", "stock"],
        &[&place],
        &["--read"],
    ];
    let answers = calls.iter().map(|args| exec(world, args, &[]));
    carrying.answers.set(answers.collect::<Result<_, _>>()?);
    Ok(())
}

#[then("exec says how it is used, and prints no row")]
fn it_says_how(carrying: &Carrying) -> Result<(), String> {
    let answers = carrying.answers.get().ok_or("exec was not run")?;
    let used = |answer: &std::process::Output| {
        answer.status.code() == Some(2)
            && answer.stdout.is_empty()
            && String::from_utf8_lossy(&answer.stderr).contains("usage: smugglr exec")
            && !String::from_utf8_lossy(&answer.stderr).contains("secret")
    };
    if answers.len() == 4 && answers.iter().all(used) {
        Ok(())
    } else {
        Err(format!("exec answered {answers:?}"))
    }
}
