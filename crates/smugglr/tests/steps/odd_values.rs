//! Odd values and huge ones, to a service that gives only so much at once:
//! one that refuses more, one the config asks for less, or D1's stand-in.

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};

use crate::cli::config;
use crate::d1::d1;
use crate::http_sql::{largest, serve_within, service};
use crate::setup::{World, rows_of, sql_on};

/// The most bytes an answer carries here; the notes take about 300 kB.
const FEW: usize = 20_000;

/// A table of every kind of value, and one for each kind of key: a value of
/// any kind, several columns, one read without regard to case, one with no row
/// number beside it, and one the database hands out.
const SCHEMA: &str = "CREATE TABLE kind (id TEXT PRIMARY KEY, n INTEGER, r REAL, t TEXT, b BLOB, x,
         at INTEGER);
     CREATE TABLE key_any (k PRIMARY KEY, n INTEGER);
     CREATE TABLE key_both (b INTEGER, a TEXT, n INTEGER, PRIMARY KEY (a, b));
     CREATE TABLE key_case (k TEXT COLLATE NOCASE PRIMARY KEY, n INTEGER);
     CREATE TABLE key_only (k BLOB PRIMARY KEY, n INTEGER) WITHOUT ROWID;
     CREATE TABLE name (id TEXT PRIMARY KEY, name TEXT);
     CREATE TABLE note (id TEXT PRIMARY KEY, body TEXT, at INTEGER);
     CREATE TABLE photo (id TEXT PRIMARY KEY, shot BLOB, at INTEGER);
     CREATE TABLE visit (id INTEGER PRIMARY KEY, name TEXT, at INTEGER);";

const TABLES: [&str; 9] = [
    "kind", "key_any", "key_both", "key_case", "key_only", "name", "note", "photo", "visit",
];

const ROWS: &str = "INSERT INTO kind VALUES
         ('k1', 9223372036854775807, 1.5, 'it''s', x'00ff', 42, 1),
         ('k2', -9223372036854775808, 5e-324, '', x'', NULL, 1),
         ('k3', NULL, 1e300, 'a,b', NULL, '42', 1),
         ('k4', 9007199254740993, NULL, NULL, x'0a', 1.25, 1),
         ('k5', 0, -0.1, char(10) || 'two' || char(9) || 'lines', x'c328', x'3432', 1),
         ('k6', 1, 9007199254740992.0, '日本 🦀', x'00', 1e15, 1),
         ('k7', 1, 1.0, 'empty', NULL, '', 1), ('k8', 1, 1.0, 'no bytes', NULL, x'', 1);
     INSERT INTO key_any VALUES (1, 1), ('1', 2), (x'31', 3), (1.5, 4), ('', 5), (x'', 6),
         (9223372036854775807, 7), ('it''s', 8), ('é', 9);
     INSERT INTO key_both VALUES (1, 'a', 1), (2, 'a', 2), (1, 'b', 3), (-1, '', 4);
     INSERT INTO key_case VALUES ('Ada', 1), ('grace', 2);
     INSERT INTO key_only VALUES (x'00', 1), (x'0001', 2), (x'ff', 3);
     INSERT INTO visit VALUES (1, 'ada', 1), (2, 'grace', 1);";

const NOTES: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000)
     INSERT INTO note SELECT 'n' || i, 'note ' || i, 1 FROM n;";

#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Odd {
    there: Slot<String>,
    /// Both sides before the last sync.
    before: Slot<[String; 2]>,
    /// An edit says when it was made: 2jz-gte looks at no other.
    dated: Slot<bool>,
    /// The limit on a value, as the record says it: its bytes and whose.
    limit: Slot<(usize, String)>,
}

#[fixture]
pub(crate) fn odd() -> Odd {
    Odd::default()
}

impl Odd {
    fn each(&self, world: &World) -> Result<[String; 2], String> {
        let held = |path: String| -> Result<String, String> {
            let mut held = Vec::new();
            for table in TABLES {
                // A photo is told by its length.
                let columns = if table == "photo" {
                    "id, length(shot), at"
                } else {
                    "*"
                };
                let rows = rows_of(
                    &path,
                    &format!("SELECT {columns} FROM {table} ORDER BY 1, 2"),
                )?;
                held.push(format!("{table} {rows:?}"));
            }
            Ok(held.join("\n"))
        };
        Ok([
            held(world.source.get().ok_or("no laptop")?)?,
            held(self.there.get().ok_or("no service")?)?,
        ])
    }

    fn on_laptop(world: &World, sql: &str) -> Result<(), String> {
        sql_on(&world.source.get().ok_or("no laptop")?, sql)
    }

    fn sync(&self, world: &World, flags: &[&str]) -> Result<(), String> {
        self.before.set(self.each(world)?);
        world.sync(flags).map(|_| ())
    }
}

/// What the last run printed, which exited `code`.
fn printed(world: &World, code: i32) -> Result<String, String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout).into_owned();
    if output.status.code() == Some(code) {
        Ok(printed)
    } else {
        Err(format!(
            "smugglr exited {:?}, printing\n{printed}\nsaying {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        ))
    }
}

#[given(
    "a laptop with values and keys of every kind, {place} with 3,000 notes, and smugglr on {engine}"
)]
fn odd_values(world: &World, odd: &Odd, place: String, engine: String) -> Result<(), String> {
    world
        .source
        .set(world.place("laptop.db", &format!("{SCHEMA} {ROWS}"))?);
    odd.dated.set(engine == "2jz-gte");
    let theirs = format!("{SCHEMA} {NOTES}");
    let file = world.folder()?.join("there.db").display().to_string();
    let mut settings = format!("engine = \"{engine}\"\nsteering = \"at\"\nmax_value = \"1 MB\"\n");
    let address = match place.as_str() {
        "a service of small answers" => serve_within(&world.place("there.db", &theirs)?, FEW)?,
        "a service asked for small ones" => {
            let address = service(world, "there.db", &theirs)?;
            settings = format!("{settings}[places.\"{address}\"]\nmax_answer = \"20 kB\"\n");
            address
        }
        _ => {
            settings += "[places.\"d1://shop\"]\nmax_answer = \"20 kB\"\n";
            d1(world, "shop", "there.db", &theirs)?.0
        }
    };
    // D1's own limit is below the one she set.
    odd.limit.set(if address.starts_with("d1") {
        (950_000, address.clone())
    } else {
        (1_000_000, address.clone())
    });
    world.target.set(address);
    odd.there.set(file);
    config(world, &settings)
}

#[when("she syncs them")]
fn she_syncs(world: &World, odd: &Odd) -> Result<(), String> {
    odd.sync(world, &[])
}

#[then("on s50 the record says once that the database hands out the keys of one table")]
fn keys_handed_out(world: &World, odd: &Odd) -> Result<(), String> {
    let printed = printed(world, 0)?;
    let named = printed.matches("hands out its own keys: visit").count();
    let s50 = odd.dated.get() == Some(false);
    if !s50 || named == 1 && printed.contains("docs/integer-keys.md") {
        Ok(())
    } else {
        Err(format!("named {named} times in\n{printed}"))
    }
}

#[then("each has every value the other has, kind for kind, and every note")]
fn every_value(world: &World, odd: &Odd) -> Result<(), String> {
    let printed = printed(world, 0)?;
    let [here, there] = odd.each(world)?;
    if here != there || !printed.starts_with("smugglr sync: done\n") {
        return Err(format!(
            "the laptop has\n{here}\nthere it is\n{there}\n{printed}"
        ));
    }
    let laptop = world.source.get().ok_or("no laptop")?;
    let notes = rows_of(&laptop, "SELECT count(*) FROM note")?;
    let kept = rows_of(
        &laptop,
        "SELECT count(*) FROM kind UNION ALL SELECT count(*) FROM key_any",
    )?;
    if notes != [["Integer(3000)"]] || kept != [["Integer(8)"], ["Integer(9)"]] {
        return Err(format!("the laptop has {notes:?} notes and {kept:?}"));
    }
    match largest(&world.target.get().ok_or("no service")?) {
        bytes if bytes > FEW => Err(format!("an answer took {bytes} bytes")),
        _ => Ok(()),
    }
}

#[when(
    "a value that is nothing, one that is empty text and one that is no bytes each become the next"
)]
fn nothing_becomes_empty(world: &World, odd: &Odd) -> Result<(), String> {
    Odd::on_laptop(
        world,
        "UPDATE kind SET x = CASE id WHEN 'k2' THEN '' WHEN 'k7' THEN x'' ELSE NULL END
         WHERE id IN ('k2', 'k7', 'k8')",
    )?;
    // On s50 the value alone tells the row from the one before.
    if odd.dated.get() == Some(true) {
        Odd::on_laptop(
            world,
            "UPDATE kind SET at = 2 WHERE id IN ('k2', 'k7', 'k8')",
        )?;
    }
    Ok(())
}

/// 1,500,000 bytes, over each place's limit, and three.
#[when("she adds a photo too large to carry beside a small one, and asks for a dry run")]
fn a_large_photo(world: &World, odd: &Odd) -> Result<(), String> {
    Odd::on_laptop(
        world,
        "INSERT INTO photo VALUES ('large', zeroblob(1500000), 3), ('small', x'010203', 3)",
    )?;
    odd.sync(world, &["--dryrun"])
}

/// The record names the large photo, and no other row.
fn names_the_photo(world: &World, odd: &Odd) -> Result<(), String> {
    let printed = printed(world, 0)?;
    let (limit, place) = odd.limit.get().ok_or("no limit")?;
    let want = format!(
        "  refused: photo large: a value of 1500000 bytes in shot is over the value limit of {limit} \
         bytes for {place}\n"
    );
    if printed.contains(&want) && printed.matches("refused").count() == 1 {
        Ok(())
    } else {
        Err(format!("the record is\n{printed}\nwithout {want}"))
    }
}

#[then("it names the photo, its size, the limit and whose it is, and nothing has moved")]
fn it_names_the_photo(world: &World, odd: &Odd) -> Result<(), String> {
    names_the_photo(world, odd)?;
    if odd.before.get() == Some(odd.each(world)?) {
        Ok(())
    } else {
        Err("a side changed".to_owned())
    }
}

#[then("the small one is there, and the photo is named and is not")]
fn only_the_small_one(world: &World, odd: &Odd) -> Result<(), String> {
    names_the_photo(world, odd)?;
    let there = odd.there.get().ok_or("no service")?;
    let photos = rows_of(&there, "SELECT id, shot FROM photo")?;
    if photos == [["Text(\"small\")", "Blob([1, 2, 3])"]] {
        Ok(())
    } else {
        Err(format!("there are {} photos there", photos.len()))
    }
}

#[when("something there writes names in capitals, and she adds a name")]
fn in_capitals(world: &World, odd: &Odd) -> Result<(), String> {
    sql_on(
        &odd.there.get().ok_or("no service")?,
        "CREATE TRIGGER shout AFTER INSERT ON name
         BEGIN UPDATE name SET name = upper(NEW.name) WHERE id = NEW.id; END",
    )?;
    Odd::on_laptop(world, "INSERT INTO name VALUES ('a1', 'ada')")
}

#[then("smugglr exits 4 and names the row that did not read back as written")]
fn not_read_back(world: &World) -> Result<(), String> {
    let printed = printed(world, 4)?;
    let want = "  name: stopped\n    not read back: a1\n    smugglr wrote these rows and read them \
         back different from what it wrote, so the run is not done. Something in the place changes \
         rows as they are written.\n";
    if printed.contains(want) {
        Ok(())
    } else {
        Err(format!("the record is\n{printed}\nwithout\n{want}"))
    }
}
