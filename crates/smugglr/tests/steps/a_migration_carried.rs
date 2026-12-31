//! A migration carried to a hosted database: a shop on a laptop, whose
//! migrations migratr keeps, and a place that is D1's stand-in or a file.
//! D1 enforces foreign keys and refuses temp tables, and has a table of its
//! own that no one may read.
//!
//! What smugglr prints is compared whole at each run.

use std::io::Write as _;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

use migratr::{AtomicError, Executor, LedgerRow, RusqliteExecutor, SchemaSnapshot, load_dir};
use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};
use rusqlite::Connection;
use serde_json::{Value as Json, json};

use crate::d1::d1;
use crate::migratr::state;
use crate::setup::{World, rows_of, sql_on};

/// The first migration: the shop's tables, with a child whose key the
/// database hands out and one that keeps its parent from being deleted.
const OPEN: &str = r#"{"up": [
    {"op": "create_table", "table": "artist", "columns": [
        {"name": "id", "type": "TEXT", "primary_key": 1},
        {"name": "name", "type": "TEXT", "not_null": true},
        {"name": "code", "type": "TEXT", "unique": true}]},
    {"op": "create_table", "table": "album", "columns": [
        {"name": "id", "type": "TEXT", "primary_key": 1},
        {"name": "artist_id", "type": "TEXT",
         "references": {"table": "artist", "column": "id", "on_delete": "CASCADE"}},
        {"name": "title", "type": "TEXT"},
        {"name": "price", "type": "REAL"},
        {"name": "cover", "type": "BLOB"},
        {"name": "pressed", "type": "INTEGER"},
        {"name": "barcode", "type": "INTEGER", "unique": true}]},
    {"op": "create_table", "table": "credit", "columns": [
        {"name": "id", "type": "TEXT", "primary_key": 1},
        {"name": "artist_id", "type": "TEXT",
         "references": {"table": "artist", "column": "id", "on_delete": "RESTRICT"}},
        {"name": "role", "type": "TEXT"}]},
    {"op": "create_table", "table": "sale", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": 1},
        {"name": "artist_id", "type": "TEXT",
         "references": {"table": "artist", "column": "id", "on_delete": "CASCADE"}},
        {"name": "paid", "type": "REAL"}]}]}"#;
/// An index and a trigger, which a rebuild has to bring back.
const TITLES: &str = r#"{"up": [
    {"op": "create_index", "name": "by_title", "table": "album", "columns": ["title"]},
    {"op": "raw_sql", "up": "CREATE TRIGGER free AFTER UPDATE ON album WHEN NEW.price < 0 BEGIN DELETE FROM sale; END",
        "down": "DROP TRIGGER free"}]}"#;

/// The shop's tables as somebody wrote them by hand.
pub(crate) const BY_HAND: &str = "CREATE TABLE artist (id TEXT PRIMARY KEY, name TEXT NOT NULL, code TEXT UNIQUE);
    CREATE TABLE album (id TEXT PRIMARY KEY, artist_id TEXT REFERENCES artist (id) ON DELETE CASCADE,
        title TEXT, price REAL, cover BLOB, pressed INTEGER, barcode INTEGER UNIQUE);
    CREATE TABLE credit (id TEXT PRIMARY KEY, artist_id TEXT REFERENCES artist (id) ON DELETE RESTRICT,
        role TEXT);
    CREATE TABLE sale (id INTEGER PRIMARY KEY, artist_id TEXT REFERENCES artist (id) ON DELETE CASCADE,
        paid REAL);
    CREATE INDEX by_title ON album (title);
    CREATE TRIGGER free AFTER UPDATE ON album WHEN NEW.price < 0 BEGIN DELETE FROM sale; END;";

/// No album has a barcode, so a rebuild that only takes its UNIQUE away leaves
/// every row's hash as it was.
const SHOP: &str = "INSERT INTO artist VALUES ('bjork', 'Björk', 'BJ'), ('nina', 'Nina Simone', 'NS'),
        ('sade', 'Sade', NULL);
    INSERT INTO album VALUES ('homogenic', 'bjork', 'Homogenic', 19.99, X'89504E47', 5016958023423, NULL),
        ('pastel', 'nina', 'Pastel Blues', 24.95, NULL, NULL, NULL),
        ('post', 'bjork', 'Post', 17.49, NULL, 9007199254740993, NULL);
    INSERT INTO credit VALUES ('c1', 'bjork', 'producer'), ('c2', 'sade', 'vocals');
    INSERT INTO sale VALUES (1, 'bjork', 17.49);";

/// What a place holds of its own: a table the config ignores, and D1's.
pub(crate) const VISITS: &str =
    "CREATE TABLE visit (day TEXT PRIMARY KEY, n INTEGER); INSERT INTO visit VALUES ('mon', 7);";
const D1S_OWN: &str = "CREATE TABLE _cf_KV (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID;";

/// A migration that leaves `album` with its columns as they were.
pub(crate) const BARCODE_ANEW: &str = r#"{"up": [
    {"op": "drop_column", "table": "album", "column": {"name": "barcode", "type": "INTEGER", "unique": true}},
    {"op": "add_column", "table": "album", "column": {"name": "barcode", "type": "INTEGER"}}]}"#;
/// One that every other table references.
pub(crate) const NO_CODE: &str = r#"{"up": [{"op": "drop_column", "table": "artist",
    "column": {"name": "code", "type": "TEXT", "unique": true}}]}"#;

const TABLES: [&str; 4] = ["artist", "album", "credit", "sale"];

/// The two shops, and what they were before smugglr last ran.
#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Carrying {
    pub(crate) laptop: Slot<String>,
    /// The place's SQLite file, whatever serves it.
    pub(crate) there: Slot<String>,
    /// Whether the place is D1.
    pub(crate) d1: Slot<bool>,
    by_hand: Slot<bool>,
    /// Both databases, whole, before smugglr last ran.
    before: Slot<(String, String)>,
    /// What migratr ran last on the laptop, and the version.
    pub(crate) ran: Slot<Vec<String>>,
    /// What `smugglr exec` answered to each call of a step.
    pub(crate) answers: Slot<Vec<Output>>,
    /// The fingerprint of the place before the migration.
    pub(crate) print: Slot<String>,
}

#[fixture]
pub(crate) fn carrying() -> Carrying {
    Carrying::default()
}

pub(crate) fn text(value: &str) -> String {
    format!("Text({value:?})")
}

impl Carrying {
    pub(crate) fn laptop(&self) -> Result<String, String> {
        self.laptop.get().ok_or_else(|| "no laptop".to_owned())
    }

    pub(crate) fn there(&self) -> Result<String, String> {
        self.there.get().ok_or_else(|| "no place".to_owned())
    }

    /// Keeps both databases as they are, to compare.
    pub(crate) fn keep(&self) -> Result<(), String> {
        self.before.set(self.now()?);
        Ok(())
    }

    fn now(&self) -> Result<(String, String), String> {
        Ok((state(&self.laptop()?)?, state(&self.there()?)?))
    }

    /// Runs smugglr, once both databases are kept as they are.
    pub(crate) fn run(&self, world: &World, flags: &[&str]) -> Result<(), String> {
        self.keep()?;
        world.sync(flags).map(|_| ())
    }

    pub(crate) fn kept(&self) -> Result<(String, String), String> {
        self.before
            .get()
            .ok_or_else(|| "smugglr was not run".to_owned())
    }

    /// Neither database has changed since smugglr last ran.
    pub(crate) fn unchanged(&self) -> Result<(), String> {
        let (was, is) = (self.kept()?, self.now()?);
        if was == is {
            Ok(())
        } else {
            Err(format!("a database changed, from\n{was:#?}\nto\n{is:#?}"))
        }
    }

    /// The place has not changed since smugglr last ran.
    pub(crate) fn place_unchanged(&self) -> Result<(), String> {
        let (was, is) = (self.kept()?.1, state(&self.there()?)?);
        if was == is {
            Ok(())
        } else {
            Err(format!("the place changed, from\n{was}\nto\n{is}"))
        }
    }

    /// Makes the place `sql`, D1 or a file.
    pub(crate) fn make(&self, world: &World, d1s: bool, sql: &str) -> Result<(), String> {
        let folder = world.folder()?;
        // Apart from the laptop's: migratr keeps snapshots beside a database.
        std::fs::create_dir_all(folder.join("there")).map_err(|err| err.to_string())?;
        let address = if d1s {
            d1(world, "shop", "there/shop.db", &format!("{sql} {D1S_OWN}"))?.0
        } else {
            world.place("there/shop.db", sql)?
        };
        world.target.set(address);
        self.d1.set(d1s);
        self.there
            .set(folder.join("there/shop.db").display().to_string());
        Ok(())
    }
}

/// The migrations' folder.
pub(crate) fn migrations(world: &World) -> Result<PathBuf, String> {
    let dir = world.folder()?.join("migrations");
    std::fs::create_dir_all(&dir).map_err(|err| err.to_string())?;
    Ok(dir)
}

pub(crate) fn write(world: &World, file: &str, text: &str) -> Result<(), String> {
    std::fs::write(migrations(world)?.join(file), text).map_err(|err| err.to_string())
}

/// smugglr's config: the migrations' folder, the table it ignores, and `more`
/// before the sections and `safe` within `[migratr]`.
pub(crate) fn configure(world: &World, more: &str, safe: bool) -> Result<(), String> {
    let config = world.config()?;
    std::fs::create_dir_all(&config).map_err(|err| err.to_string())?;
    let dir = migrations(world)?
        .display()
        .to_string()
        .replace('\\', "\\\\");
    std::fs::write(
        config.join("config.toml"),
        format!(
            "ignore = [\"visit\", \"kept_*\"]\n{more}\n[migratr]\ndir = \"{dir}\"\nsafe = {safe}\n"
        ),
    )
    .map_err(|err| err.to_string())
}

/// The laptop's database as migratr has it, and what it ran, its ledger's own
/// statements left out.
struct Taken {
    inner: RusqliteExecutor,
    ran: Vec<String>,
}

impl Executor for Taken {
    type Error = rusqlite::Error;

    fn read_schema(&mut self) -> Result<SchemaSnapshot, Self::Error> {
        self.inner.read_schema()
    }

    fn read_ledger(&mut self) -> Result<Vec<LedgerRow>, Self::Error> {
        self.inner.read_ledger()
    }

    fn run_atomic(
        &mut self,
        statements: &[String],
        suspend_foreign_keys: bool,
    ) -> Result<(), AtomicError<Self::Error>> {
        self.inner.run_atomic(statements, suspend_foreign_keys)?;
        let own = |sql: &&String| !sql.contains("_migratr_migrations");
        self.ran = statements.iter().filter(own).cloned().collect();
        Ok(())
    }

    fn snapshot(&mut self, _name: &str) -> Result<Option<PathBuf>, Self::Error> {
        Ok(None)
    }
}

/// migratr itself, another program, on the laptop: up through every file, or
/// down by one. Returns the statements it ran last.
pub(crate) fn migratr(world: &World, laptop: &str, up: bool) -> Result<Vec<String>, String> {
    let connection = Connection::open(laptop).map_err(|err| err.to_string())?;
    let files = load_dir(&migrations(world)?).map_err(|err| err.to_string())?;
    let mut taken = Taken {
        inner: RusqliteExecutor::new(connection),
        ran: Vec::new(),
    };
    if up {
        migratr::up(&mut taken, &files, None).map(drop)
    } else {
        migratr::down(&mut taken, &files, 1).map(drop)
    }
    .map_err(|err| err.to_string())?;
    Ok(taken.ran)
}

/// Every row of each of the shop's tables, a value as its type and what it
/// holds.
pub(crate) fn shop(path: &str) -> Result<Vec<Vec<Vec<String>>>, String> {
    TABLES
        .iter()
        .map(|table| rows_of(path, &format!("SELECT * FROM {table} ORDER BY id")))
        .collect()
}

/// Both sides hold the shop `want`.
pub(crate) fn both_hold(carrying: &Carrying, want: &[Vec<Vec<String>>]) -> Result<(), String> {
    let (here, there) = (shop(&carrying.laptop()?)?, shop(&carrying.there()?)?);
    if here == want && there == want {
        Ok(())
    } else {
        Err(format!(
            "wanted {want:#?}\nthe laptop has {here:#?}\nthere it is {there:#?}"
        ))
    }
}

/// The ledger's rows but for their hashes, which a migration recorded and not
/// run has none of.
pub(crate) fn ledger(path: &str) -> Result<Vec<Vec<String>>, String> {
    rows_of(
        path,
        "SELECT version, name, checksum, applied_at FROM _migratr_migrations ORDER BY version",
    )
}

/// The place's ledger is the laptop's, of `count` migrations, and it still
/// has its own rows, `visits` in all.
pub(crate) fn same_ledger(carrying: &Carrying, count: usize, visits: &str) -> Result<(), String> {
    let (here, there) = (ledger(&carrying.laptop()?)?, ledger(&carrying.there()?)?);
    let own = rows_of(&carrying.there()?, "SELECT n FROM visit")?;
    if here.len() == count && here == there && own == [[format!("Integer({visits})")]] {
        Ok(())
    } else {
        Err(format!(
            "the ledgers are {here:#?} and {there:#?}, the visits {own:?}"
        ))
    }
}

/// What smugglr printed, its folder as `.` and the place as `there`. Windows
/// writes a file's full path with `\\?\` before it, and with backslashes.
pub(crate) fn printed(world: &World) -> Result<(Option<i32>, String), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let mut said = [&output.stdout, &output.stderr]
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .concat();
    let slashed = |text: &str| {
        // JSON doubles each backslash.
        let text = text.replace("\\\\", "\\").replace('\\', "/");
        text.replace("//?/", "").replace("/?/", "")
    };
    said = slashed(&said);
    for (long, short) in [
        (world.target.get().ok_or("no target")?, "there"),
        (world.folder()?.display().to_string(), "."),
    ] {
        said = said.replace(&slashed(&long), short);
    }
    Ok((output.status.code(), said))
}

/// Fails unless smugglr exited `code` and printed `want` and nothing more, a
/// stopped sync pointing to `--discover` after it.
pub(crate) fn said(world: &World, code: i32, want: &str) -> Result<(), String> {
    let (exited, said) = printed(world)?;
    let discover = if code == 3 || code == 5 {
        "To see what the places are and what a sync meets: smugglr sync ./laptop.db there --discover
"
    } else {
        ""
    };
    if exited == Some(code) && said == format!("{want}{discover}") {
        Ok(())
    } else {
        Err(format!(
            "smugglr exited {exited:?}, not {code}, printing
{said}
and not
{want}{discover}"
        ))
    }
}

/// A dry run exited 0 and printed `first`, the statements `want` and the
/// ledger's own, which record `versions`.
fn shown(world: &World, first: &str, want: &[&str], versions: &[&str]) -> Result<(), String> {
    let (exited, said) = printed(world)?;
    let (ledger, others): (Vec<&str>, Vec<&str>) = said
        .lines()
        .partition(|line| line.contains("_migratr_migrations"));
    let recorded: Vec<&str> = ledger
        .iter()
        .filter_map(|line| line.split_once(" VALUES (")?.1.split(',').next())
        .collect();
    if exited == Some(0) && others[0] == first && others[1..] == *want && recorded == versions {
        Ok(())
    } else {
        Err(format!(
            "smugglr exited {exited:?}, printing
{said}"
        ))
    }
}

/// The line of a table that moved rows, to the target and to the source.
pub(crate) fn moved(table: &str, to_target: usize, to_source: usize) -> String {
    format!(
        "  {table}: moved, {to_target} to target, {to_source} to source, 0 deleted in target, 0 \
         deleted in source, 0 overwritten in target, 0 overwritten in source\n"
    )
}

/// A record of `status`: `before` the tables it ignored, and `lines` after.
pub(crate) fn record(carrying: &Carrying, status: &str, before: &str, lines: &str) -> String {
    let own = if carrying.d1.get() == Some(true) {
        "_cf_KV, "
    } else {
        ""
    };
    format!("smugglr sync: {status}\n{before}  ignored: {own}_migratr_migrations, visit\n{lines}")
}

/// The lines of a record with the shop's tables in step but for `moved`.
pub(crate) fn tables(moved: &[(&str, String)]) -> String {
    let mut lines = OWN_KEYS.to_owned();
    for table in ["album", "artist", "credit", "sale"] {
        let line = moved.iter().find(|(name, _)| *name == table);
        lines += &line.map_or_else(|| format!("  {table}: in step\n"), |(_, line)| line.clone());
    }
    lines
}

pub(crate) const FIRST: &str =
    "  first sync: a row on one side only is copied as new; deletes are not seen\n";

pub(crate) const OWN_KEYS: &str = "  hands out its own keys: sale \
     (https://github.com/rafters-studio/smugglr/blob/main/docs/integer-keys.md)\n";

/// A shop on the laptop, made by its migrations.
pub(crate) fn a_laptop(world: &World, carrying: &Carrying) -> Result<(), String> {
    write(world, "20261001000000_open.json", OPEN)?;
    write(world, "20261002000000_titles.json", TITLES)?;
    let laptop = world.place("laptop.db", "")?;
    migratr(world, &laptop, true)?;
    sql_on(&laptop, SHOP)?;
    world.source.set(laptop.clone());
    carrying.laptop.set(laptop);
    configure(world, "", true)
}

#[given("a shop on a laptop that ran its migrations, and {place} that nobody migrated")]
fn a_shop_and_a_place(world: &World, carrying: &Carrying, place: String) -> Result<(), String> {
    a_laptop(world, carrying)?;
    let by_hand = place.ends_with("made by hand");
    carrying.by_hand.set(by_hand);
    let sql = if by_hand {
        format!("{BY_HAND} {SHOP} {VISITS}")
    } else {
        VISITS.to_owned()
    };
    carrying.make(world, place.contains("D1"), &sql)
}

#[when("she carries")]
fn she_carries(world: &World, carrying: &Carrying) -> Result<(), String> {
    carrying.run(world, &["--migratr"])
}

#[when("she asks what it would do")]
fn she_asks(world: &World, carrying: &Carrying) -> Result<(), String> {
    let dir = migrations(world)?.display().to_string();
    carrying.run(world, &["--migratr", &dir, "--dryrun"])
}

#[then("the place has the shop and the laptop's ledger, and lost nothing of its own")]
fn the_place_has_the_shop(world: &World, carrying: &Carrying) -> Result<(), String> {
    let nothing_ran = "The place already has their shape: recorded in its ledger, running nothing: \
         20261001000000_open, 20261002000000_titles\n";
    let (first, weight, moves) = if carrying.by_hand.get() == Some(true) {
        (nothing_ran, "0 rows, 0 B in 0 tables", Vec::new())
    } else {
        let rows = [("album", 3), ("artist", 3), ("credit", 2), ("sale", 1)];
        let moves = rows.map(|(table, count)| (table, moved(table, count, 0)));
        ("", "9 rows, 265 B in 4 tables", moves.to_vec())
    };
    let before = format!("{FIRST}  weight: {weight}\n");
    let record = record(carrying, "done", &before, &tables(&moves));
    said(world, 0, &format!("{first}in step\n{record}"))?;
    let as_written = world.place("written.db", &format!("{BY_HAND} {SHOP}"))?;
    both_hold(carrying, &shop(&as_written)?)?;
    same_ledger(carrying, 2, "7")
}

#[when("something is sold on the laptop, a price changes there, and she writes two migrations")]
fn a_day_passes(world: &World, carrying: &Carrying) -> Result<(), String> {
    sql_on(
        &carrying.laptop()?,
        "INSERT INTO sale VALUES (2, 'nina', 24.95)",
    )?;
    sql_on(
        &carrying.there()?,
        "UPDATE album SET price = 22.5 WHERE id = 'pastel'",
    )?;
    write(
        world,
        "20261101000000_label.json",
        r#"{"up": [{"op": "add_column", "table": "credit", "column": {"name": "label", "type": "TEXT"}}]}"#,
    )?;
    write(
        world,
        "20261102000000_dear.json",
        r#"{"up": [{"op": "raw_sql", "up": "CREATE VIEW dear AS SELECT id FROM album WHERE price > 20",
            "down": "DROP VIEW dear"}]}"#,
    )
}

const NEW_COLUMN_AND_VIEW: [&str; 2] = [
    "ALTER TABLE \"credit\" ADD COLUMN \"label\" TEXT",
    "CREATE VIEW dear AS SELECT id FROM album WHERE price > 20",
];

#[then("it shows what the laptop would run, and nothing has changed")]
fn it_shows_the_laptops(world: &World, carrying: &Carrying) -> Result<(), String> {
    shown(
        world,
        "--dryrun: the local database would run:",
        &NEW_COLUMN_AND_VIEW,
        &["20261101000000", "20261102000000"],
    )?;
    carrying.unchanged()
}

#[then(
    "the laptop has run them for her to check, the place has not, and a snapshot is from before"
)]
fn the_laptop_ran_them(world: &World, carrying: &Carrying) -> Result<(), String> {
    said(
        world,
        4,
        "snapshot: ./.migratr/snapshots/laptop.db.smugglr.db\nMigration 20261102000000_dear does not \
         name the tables it changes, as raw SQL does not, so what it did to their rows could not be \
         checked.\nThe local database ran [20261101000000, \
         20261102000000]. Check it, then run the command again to carry it to there.\n",
    )?;
    let laptop = carrying.laptop()?;
    let (here, there) = (ledger(&laptop)?.len(), ledger(&carrying.there()?)?.len());
    if (here, there) != (4, 2) {
        return Err(format!("the ledgers hold {here} and {there}"));
    }
    // Both sides' changes crossed before the snapshot was taken.
    let snapshot = snapshot(world)?;
    let rows = shop(&snapshot)?;
    let price = "SELECT price FROM album WHERE id = 'pastel'";
    if rows != shop(&carrying.there()?)?
        || ledger(&snapshot)?.len() != 2
        || rows[3].len() != 2
        || rows_of(&laptop, price)? != [["Real(22.5)"]]
    {
        return Err(format!("the snapshot holds {rows:#?}"));
    }
    rows_of(&laptop, "SELECT label FROM credit")
        .and(rows_of(&laptop, "SELECT * FROM dear"))
        .map(drop)
}

/// Where the laptop's snapshot is.
pub(crate) fn snapshot_path(world: &World) -> Result<PathBuf, String> {
    Ok(world
        .folder()?
        .join(".migratr/snapshots/laptop.db.smugglr.db"))
}

fn snapshot(world: &World) -> Result<String, String> {
    let path = snapshot_path(world)?;
    if path.exists() {
        Ok(path.display().to_string())
    } else {
        Err("there is no snapshot".to_owned())
    }
}

/// The credit is in the table that gained a column, so every row of it differs
/// from the place's.
#[when("she edits an album and a credit while she checks, and there a visitor is counted")]
fn she_edits_while_she_checks(carrying: &Carrying) -> Result<(), String> {
    sql_on(
        &carrying.laptop()?,
        "UPDATE album SET title = title || ' (live)' WHERE id = 'post';
         UPDATE credit SET role = role || ', live' WHERE id = 'c1';
         INSERT INTO sale (artist_id, paid) VALUES ('bjork', 17.49)",
    )?;
    sql_on(&carrying.there()?, "UPDATE visit SET n = n + 1")
}

#[then("it shows what the place would run, and nothing has changed")]
fn it_shows_the_places(world: &World, carrying: &Carrying) -> Result<(), String> {
    shown(
        world,
        "--dryrun: would send:",
        &NEW_COLUMN_AND_VIEW,
        &["20261101000000", "20261102000000"],
    )?;
    carrying.unchanged()
}

/// The indexes, triggers and views of the file at `path`, as (name, table).
fn beside(path: &str) -> Result<Vec<Vec<String>>, String> {
    let sql = "SELECT name, tbl_name FROM sqlite_schema WHERE type != 'table' AND sql IS NOT NULL \
         ORDER BY name";
    rows_of(path, sql)
}

/// Both sides hold what the laptop held before smugglr last ran, `sales` of
/// them sales, their ledgers are the same, and the snapshot is gone.
pub(crate) fn as_the_laptop(
    world: &World,
    carrying: &Carrying,
    (count, visits, sales): (usize, &str, usize),
) -> Result<(), String> {
    let laptop = carrying.laptop()?;
    if carrying.kept()?.0 != state(&laptop)? {
        return Err("the laptop changed".to_owned());
    }
    let want = shop(&laptop)?;
    if want[3].len() != sales {
        return Err(format!("the sales are {:?}", want[3]));
    }
    both_hold(carrying, &want)?;
    let (here, there) = (beside(&laptop)?, beside(&carrying.there()?)?);
    if here != there {
        return Err(format!(
            "the laptop has {here:?}, and there it is {there:?}"
        ));
    }
    same_ledger(carrying, count, visits)?;
    if snapshot_path(world)?.exists() {
        return Err("the snapshot is still there".to_owned());
    }
    Ok(())
}

#[then("the place has run them, her edit crossed, and the snapshot is gone")]
fn the_place_ran_them(world: &World, carrying: &Carrying) -> Result<(), String> {
    // Hers is kept, over a row the migration alone made differ.
    let credit = "  credit: moved, 1 to target, 0 to source, 0 deleted in target, 0 deleted in source, 1 \
         overwritten in target, 0 overwritten in source\n    overwritten in target: c1\n";
    let lines = tables(&[
        ("album", moved("album", 1, 0)),
        ("credit", credit.to_owned()),
        ("sale", moved("sale", 1, 0)),
    ]);
    said(
        world,
        0,
        &format!("in step\n{}", record(carrying, "done", "", &lines)),
    )?;
    as_the_laptop(world, carrying, (4, "8", 3))?;
    let there = carrying.there()?;
    rows_of(&there, "SELECT label FROM credit")
        .and(rows_of(&there, "SELECT * FROM dear"))
        .map(drop)
}

#[then("it is in step, with nothing to move")]
fn it_is_in_step(world: &World, carrying: &Carrying) -> Result<(), String> {
    said(world, 0, &record(carrying, "done", "", &tables(&[])))?;
    as_the_laptop(world, carrying, (4, "8", 3))
}

#[when("she writes a migration that rebuilds a table and leaves its columns as they were")]
fn she_writes_the_same_columns(world: &World) -> Result<(), String> {
    write(world, "20261201000000_barcode_anew.json", BARCODE_ANEW)
}

#[then("it shows each table it would drop, children first, and nothing has changed")]
fn it_shows_the_drops(world: &World, carrying: &Carrying) -> Result<(), String> {
    shown(
        world,
        "--dryrun: would send:",
        &[
            r#"DROP TABLE "album""#,
            r#"DROP TABLE "sale""#,
            r#"DROP TABLE "credit""#,
            r#"DROP TABLE "artist""#,
            r#"CREATE TABLE "artist" ("id" TEXT, "name" TEXT NOT NULL, PRIMARY KEY ("id"))"#,
            r#"CREATE TABLE "credit" ("id" TEXT, "artist_id" TEXT REFERENCES "artist" ("id") ON DELETE RESTRICT, "role" TEXT, "label" TEXT, PRIMARY KEY ("id"))"#,
            r#"CREATE TABLE "sale" ("id" INTEGER, "artist_id" TEXT REFERENCES "artist" ("id") ON DELETE CASCADE, "paid" REAL, PRIMARY KEY ("id"))"#,
            r#"CREATE TABLE "album" ("id" TEXT, "artist_id" TEXT REFERENCES "artist" ("id") ON DELETE CASCADE, "title" TEXT, "price" REAL, "cover" BLOB, "pressed" INTEGER, "barcode" INTEGER, PRIMARY KEY ("id"))"#,
            r#"CREATE INDEX "by_title" ON "album" ("title")"#,
            "CREATE TRIGGER free AFTER UPDATE ON album WHEN NEW.price < 0 BEGIN DELETE FROM sale; END",
        ],
        &["20261202000000"],
    )?;
    carrying.unchanged()
}

#[when("another table there has taken the name of an index")]
fn the_name_is_taken(carrying: &Carrying) -> Result<(), String> {
    let sql = "DROP INDEX by_title; CREATE INDEX by_title ON visit (n)";
    sql_on(&carrying.there()?, sql)
}

#[then("it says the name is taken, and no table there was dropped")]
fn it_says_the_name(world: &World, carrying: &Carrying) -> Result<(), String> {
    let (code, said) = printed(world)?;
    if code == Some(4) && said.contains("index by_title already exists") {
        carrying.unchanged()
    } else {
        Err(format!("smugglr exited {code:?}, printing {said}"))
    }
}

#[when("the name is free again")]
fn the_name_is_free(carrying: &Carrying) -> Result<(), String> {
    let sql = "DROP INDEX by_title; CREATE INDEX by_title ON album (title)";
    sql_on(&carrying.there()?, sql)
}

/// smugglr rebuilt `names` there, and ended in step with `lines`.
fn rebuilt(world: &World, carrying: &Carrying, names: &str, lines: &str) -> Result<(), String> {
    let record = record(carrying, "done", "", lines);
    said(
        world,
        0,
        &format!(
            "Rebuilding {names} on there: the app must not write to it until this run is done.\nin \
             step\n{record}"
        ),
    )
}

/// How many UNIQUE columns `table` has there.
fn uniques(carrying: &Carrying, table: &str) -> Result<usize, String> {
    let sql = format!("SELECT 1 FROM pragma_index_list('{table}') WHERE origin = 'u'");
    Ok(rows_of(&carrying.there()?, &sql)?.len())
}

#[then("the table is rebuilt there, and both sides hold every row")]
fn it_is_rebuilt(world: &World, carrying: &Carrying) -> Result<(), String> {
    rebuilt(world, carrying, "album", &tables(&[]))?;
    if uniques(carrying, "album")? != 0 {
        return Err("album's barcode is still UNIQUE there".to_owned());
    }
    as_the_laptop(world, carrying, (5, "8", 3))
}

#[when("she writes a migration that takes a column from a table others reference")]
fn she_writes_a_column_less(world: &World) -> Result<(), String> {
    write(world, "20261202000000_no_code.json", NO_CODE)
}

#[then("the column is gone from both, and both sides hold every row and every child")]
fn the_column_is_gone(world: &World, carrying: &Carrying) -> Result<(), String> {
    rebuilt(world, carrying, "album, artist, credit, sale", &tables(&[]))?;
    if uniques(carrying, "artist")? != 0 {
        return Err("artist's code is still there".to_owned());
    }
    as_the_laptop(world, carrying, (6, "9", 4))
}

// migratr, and `smugglr exec`.

/// A stockroom, whose shape is more than its columns.
const STOCK: &str = "CREATE TABLE stock (id TEXT PRIMARY KEY, sku TEXT, qty INTEGER, CHECK (qty >= 0), UNIQUE (sku));
    CREATE TRIGGER sold AFTER DELETE ON stock BEGIN UPDATE stock SET qty = 0 WHERE sku = OLD.sku; END;
    CREATE VIEW low AS SELECT sku FROM stock WHERE qty < 5;";
const SHELVES: &str = "INSERT INTO stock VALUES ('s1', 'secret', 3), ('s2', 'plain', 4);";
/// migratr's ledger before it kept hashes, with the migration that made the
/// stockroom.
const OLD_LEDGER: &str = "CREATE TABLE _migratr_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL,
        checksum TEXT NOT NULL, applied_at TEXT NOT NULL);
    INSERT INTO _migratr_migrations SELECT version, name, checksum, applied_at FROM laptop._migratr_migrations";
pub(crate) const TAG: &str = "20261107000001";

pub(crate) fn place_address(world: &World) -> Result<String, String> {
    world.target.get().ok_or_else(|| "no place".to_owned())
}

pub(crate) fn said_json(output: &Output) -> Result<Json, String> {
    serde_json::from_slice(&output.stdout).map_err(|err| format!("not JSON ({err}): {output:?}"))
}

/// Runs `smugglr exec` with `args`, `batch` on stdin, as migratr does.
pub(crate) fn exec(world: &World, args: &[&str], batch: &[String]) -> Result<Output, String> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_smugglr"))
        .arg("exec")
        .args(args)
        .env("XDG_CONFIG_HOME", world.xdg()?)
        .envs(world.env.get().unwrap_or_default())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("failed to start smugglr: {err}"))?;
    let input = child
        .stdin
        .take()
        .ok_or("no stdin")?
        .write_all(Json::from(batch).to_string().as_bytes());
    match input {
        // A call that reads no batch may have exited already.
        Err(err) if err.kind() != std::io::ErrorKind::BrokenPipe => return Err(err.to_string()),
        _ => {}
    }
    child.wait_with_output().map_err(|err| err.to_string())
}

fn read(world: &World, address: &str) -> Result<Json, String> {
    let output = exec(world, &[address, "--read"], &[])?;
    if output.status.success() {
        said_json(&output)
    } else {
        Err(format!("exec could not read: {output:?}"))
    }
}

/// `smugglr exec` with a laptop's database, the place and `version`, `way` up
/// or down.
pub(crate) fn exec_there(
    world: &World,
    carrying: &Carrying,
    (laptop, version, way): (&str, &str, &str),
    batch: &[String],
) -> Result<Output, String> {
    let there = place_address(world)?;
    let print = carrying.print.get().ok_or("the place was not read")?;
    let args = [
        laptop,
        &there,
        "--version",
        version,
        way,
        "--expect",
        &print,
    ];
    exec(world, &args, batch)
}

#[given("a stockroom on a laptop, and the same in {place}, its ledger from before the hashes")]
fn a_stockroom(world: &World, carrying: &Carrying, place: String) -> Result<(), String> {
    let up = json!({"up": [{"op": "raw_sql", "up": STOCK.replace('\n', " ")}]});
    write(world, "20261101000000_stock.json", &up.to_string())?;
    let laptop = world.place("laptop.db", "")?;
    migratr(world, &laptop, true)?;
    sql_on(&laptop, SHELVES)?;
    world.source.set(laptop.clone());
    carrying.laptop.set(laptop.clone());
    let ledger = format!(
        "ATTACH '{}' AS laptop; {OLD_LEDGER}",
        laptop.replace('\'', "''")
    );
    carrying.make(
        world,
        place.contains("D1"),
        &format!("{STOCK} {SHELVES} {ledger};"),
    )?;
    let print = read(world, &laptop)?["fingerprint"]
        .as_str()
        .map(str::to_owned);
    carrying.print.set(print.ok_or("no fingerprint")?);
    carrying.keep()
}

#[when("migratr reads the place through smugglr exec")]
fn migratr_reads(world: &World) -> Result<(), String> {
    let output = exec(world, &[&place_address(world)?, "--read"], &[])?;
    world.output.set(output);
    Ok(())
}

#[then("it gets the schema, the ledger and the laptop's fingerprint, and none of its rows")]
fn it_gets_the_schema(world: &World, carrying: &Carrying) -> Result<(), String> {
    let got = said_json(&world.output.get().ok_or("exec was not run")?)?;
    let there = carrying.there()?;
    let schema: Vec<Vec<String>> = rows_of(
        &there,
        "SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE tbl_name NOT LIKE '_cf_%' AND tbl_name NOT LIKE '_migratr%'",
    )?;
    let mut listed: Vec<Vec<String>> = got["schema"]
        .as_array()
        .ok_or("no schema")?
        .iter()
        // A file's ledger is listed with its tables, and a service's is not.
        .filter(|object| object["tbl_name"] != "_migratr_migrations")
        .map(|object| {
            ["type", "name", "tbl_name", "sql"]
                .map(|field| object[field].as_str().map_or("Null".to_owned(), text))
                .to_vec()
        })
        .collect();
    let mut wanted = schema;
    wanted.sort();
    listed.sort();
    let row = |row: &[String]| -> Json {
        let value = |at: usize| {
            row[at]
                .trim_start_matches("Text(\"")
                .trim_end_matches("\")")
                .to_owned()
        };
        json!({"version": 20_261_101_000_000_i64, "name": value(1), "checksum": value(2), "applied_at": value(3)})
    };
    let ledger: Vec<Json> = ledger(&there)?.iter().map(|each| row(each)).collect();
    let fields = got.as_object().map(serde_json::Map::len);
    if listed == wanted
        && got["ledger"] == Json::from(ledger)
        && got["fingerprint"].as_str() == carrying.print.get().as_deref()
        && fields == Some(3)
    {
        carrying.unchanged()
    } else {
        Err(format!("exec read {got:#}, of {wanted:#?}"))
    }
}

/// A tag, an index two rows can break, and a view.
pub(crate) const ADD_TAG: &str = r#"{"up": [
    {"op": "add_column", "table": "stock", "column": {"name": "tag", "type": "TEXT"}},
    {"op": "create_index", "name": "one_qty", "table": "stock", "columns": ["qty"], "unique": true},
    {"op": "raw_sql", "up": "CREATE VIEW tagged AS SELECT id FROM stock WHERE tag IS NOT NULL",
     "down": "DROP VIEW tagged"}]}"#;

#[when("migratr runs a migration on the laptop, and then its statements there")]
fn migratr_goes_up(world: &World, carrying: &Carrying) -> Result<(), String> {
    write(world, &format!("{TAG}_tag.json"), ADD_TAG)?;
    let laptop = carrying.laptop()?;
    let ran = migratr(world, &laptop, true)?;
    world
        .output
        .set(exec_there(world, carrying, (&laptop, TAG, "--up"), &ran)?);
    Ok(())
}

/// The ledger's row of the tag's migration, hashes and all.
fn tag_row(path: &str) -> Result<Vec<Vec<String>>, String> {
    let sql = format!(
        "SELECT version, name, checksum, applied_at, up_hash, down_hash FROM _migratr_migrations \
         WHERE version = {TAG}"
    );
    rows_of(path, &sql)
}

#[then("the place has the laptop's shape, ledger row and fingerprint, and its own rows")]
fn the_place_went_up(world: &World, carrying: &Carrying) -> Result<(), String> {
    let output = world.output.get().ok_or("exec was not run")?;
    let (laptop, there) = (carrying.laptop()?, carrying.there()?);
    let print = &read(world, &laptop)?["fingerprint"];
    let (here, held) = (tag_row(&laptop)?, tag_row(&there)?);
    let rows = rows_of(&there, "SELECT * FROM stock ORDER BY id")?;
    let tagged = rows_of(&there, "SELECT * FROM tagged")?;
    if output.status.code() == Some(0)
        && said_json(&output)? == json!({"fingerprint": print})
        && print.as_str() != carrying.print.get().as_deref()
        && here.len() == 1
        && !here.concat().contains(&"Null".to_owned())
        && here == held
        && tagged.is_empty()
        && rows == rows_of(&laptop, "SELECT * FROM stock ORDER BY id")?
    {
        carrying
            .print
            .set(print.as_str().unwrap_or_default().to_owned());
        Ok(())
    } else {
        Err(format!(
            "{output:?}\nthe laptop's row {here:?}, there {held:?}, {rows:?}"
        ))
    }
}

#[when("migratr takes the migration down on the laptop, and then there")]
fn migratr_goes_down(world: &World, carrying: &Carrying) -> Result<(), String> {
    let laptop = carrying.laptop()?;
    let ran = migratr(world, &laptop, false)?;
    world
        .output
        .set(exec_there(world, carrying, (&laptop, TAG, "--down"), &ran)?);
    Ok(())
}

#[then("the place is as it was before the migration")]
fn the_place_went_down(world: &World, carrying: &Carrying) -> Result<(), String> {
    let output = world.output.get().ok_or("exec was not run")?;
    // The ledger keeps the columns it gained.
    sql_on(
        &carrying.there()?,
        "ALTER TABLE _migratr_migrations DROP COLUMN up_hash;
         ALTER TABLE _migratr_migrations DROP COLUMN down_hash",
    )?;
    if output.status.code() != Some(0) {
        return Err(format!("exec did not take it down: {output:?}"));
    }
    carrying.place_unchanged()
}

#[then("smugglr's help does not name exec")]
fn help_does_not_name_exec(world: &World) -> Result<(), String> {
    let output = world.smugglr(&["--help"])?;
    let help = format!("{output:?}");
    if help.contains("usage: smugglr sync") && !help.contains("exec") {
        Ok(())
    } else {
        Err(help)
    }
}
