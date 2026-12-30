//! The newest date wins: two shops on the 2jz-gte engine, which keeps
//! nothing between runs but `last_sync` in the person's config; and the same
//! asked of s50 with `--sync-mode last`.

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};
use smugglr_core::steering::Moment;

use crate::cli::config;
use crate::http_sql::service;
use crate::setup::{World, rows_of, sql_on};
use crate::sync::files_under;
use crate::week_of_selling::{moved, waits};

/// Orders, dated in any style; stock, with a date for a mark; bills, days
/// first; prices by version; members by a key made of their date; products
/// with no date.
const SCHEMA: &str = "CREATE TABLE bill (id TEXT PRIMARY KEY, total INTEGER, at TEXT);
     CREATE TABLE member (id TEXT PRIMARY KEY, name TEXT);
     CREATE TABLE orders (id TEXT PRIMARY KEY, item TEXT, at);
     CREATE TABLE price (id TEXT PRIMARY KEY, price INTEGER, version INTEGER);
     CREATE TABLE product (id TEXT PRIMARY KEY, name TEXT);
     CREATE TABLE stock (id TEXT PRIMARY KEY, name TEXT, changed INTEGER, removed INTEGER);";

const TABLES: [&str; 6] = ["bill", "member", "orders", "price", "product", "stock"];

/// The newest order is 02:00 on the 26th in UTC, and on the 25th as written.
const ROWS: &str = "INSERT INTO bill VALUES ('b1', 10, '25/12/2023');
     INSERT INTO member VALUES ('018c6cb0-6800-7abc-9def-0123456789ab', 'ada');
     INSERT INTO orders VALUES ('o1', 'tent', '2023-12-26T01:00:00Z'),
         ('o2', 'stove', '2023-12-25T18:00:00-08:00'), ('o3', 'lamp', '2023-12-20 10:00:00'),
         ('o4', 'rope', '2023-12-21');
     INSERT INTO price VALUES ('p1', 5, 8);
     INSERT INTO product VALUES ('r1', 'oil');
     INSERT INTO stock VALUES ('s1', 'pegs', 1703000000, NULL), ('s2', 'axe', 1703000001, NULL);";

/// A config as a person writes one.
const WRITTEN: &str = "# How the shops sync.\nengine = \"2jz-gte\"   # by date\nsteering = 'at'\n\n\
     ignore = [\n  \"cache_*\", # rebuilt\n]\n\n[tables.stock]\nsteering = \"changed,removed\"\n\n\
     [tables.bill]\nformat = \"%d/%m/%Y\"\nsteering = \"at\"\n\n[tables.price]\nsteering = \"version\"\n\n\
     [tables.member]\nsteering = \"id\"\n# no newline after this";

/// A date in every style that is read with nothing set, each later than the
/// newest order and before now.
const STYLES: [&str; 14] = [
    "'2024-01-02 03:00:00'",
    "'2024-01-02 03:01'",
    "'2024-01-02 03:02:00.250'",
    "'2024-01-02'",
    "'2024-01-02T03:03:00'",
    "'2024-01-02T03:04:00.000Z'",
    // Written the day before the newest order's in UTC.
    "'2023-12-25T19:05:00-08:00'",
    "'2024-01-02 05:06:00 +02:00'",
    "1704164820",
    "1704164880.5",
    "1704164940000",
    // Made in January 2024, with hyphens, without, and as its bytes.
    "'018cc8a0-0000-7abc-9def-0123456789ab'",
    "'018cc8a000007abc9def0123456789ab'",
    "X'018CC8A000007ABC9DEF0123456789AB'",
];

#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Dates {
    /// The second shop's file.
    there: Slot<String>,
    /// Both shops before the last sync.
    before: Slot<[String; 2]>,
}

#[fixture]
pub(crate) fn dates() -> Dates {
    Dates::default()
}

fn here(world: &World) -> Result<String, String> {
    world.source.get().ok_or_else(|| "no shop".to_owned())
}

impl Dates {
    fn there(&self) -> Result<String, String> {
        self.there.get().ok_or_else(|| "no other shop".to_owned())
    }

    /// Runs `one` in the first shop and `other` in the second.
    fn change(&self, world: &World, one: &str, other: &str) -> Result<(), String> {
        sql_on(&here(world)?, one)?;
        sql_on(&self.there()?, other)
    }

    /// Every row of each shop.
    fn each(&self, world: &World) -> Result<[String; 2], String> {
        let held = |path: &str| -> Result<String, String> {
            let mut held = Vec::new();
            for table in rows_of(
                path,
                "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name",
            )?
            .concat()
            {
                let table = table.trim_start_matches("Text(").trim_end_matches(')');
                let rows = rows_of(path, &format!("SELECT * FROM {table} ORDER BY id"))?;
                held.push(format!("{table} {rows:?}"));
            }
            Ok(held.join("\n"))
        };
        Ok([held(&here(world)?)?, held(&self.there()?)?])
    }

    fn both(&self, world: &World) -> Result<String, String> {
        let [one, other] = self.each(world)?;
        if one == other {
            Ok(one)
        } else {
            Err(format!(
                "one shop has\n{one}\nthe other\n{other}{}",
                told(world)
            ))
        }
    }

    fn as_before(&self, world: &World) -> Result<(), String> {
        if self.before.get() == Some(self.each(world)?) {
            Ok(())
        } else {
            Err(format!("a shop changed{}", told(world)))
        }
    }

    fn sync(&self, world: &World, flags: &[&str]) -> Result<(), String> {
        self.before.set(self.each(world)?);
        world.sync(flags).map(|_| ())
    }
}

/// What smugglr did, for a step that fails.
fn told(world: &World) -> String {
    world.output.get().map_or_else(String::new, |output| {
        format!(
            "\nsmugglr exited {:?}, printing\n{}and saying\n{}",
            output.status.code(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

/// The one column of `sql` in the file at `path`, each value bare.
fn one(path: &str, sql: &str) -> Result<Vec<String>, String> {
    let rows = rows_of(path, sql)?.concat();
    let bare = |value: &String| {
        value
            .trim_start_matches("Text(\"")
            .trim_end_matches("\")")
            .to_owned()
    };
    Ok(rows.iter().map(bare).collect())
}

/// Fails unless the last run exited `code` and printed each of `lines`.
fn says(world: &World, code: i32, lines: &[&str]) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let missing = lines.iter().find(|line| !printed.contains(**line));
    if output.status.code() == Some(code) && missing.is_none() {
        Ok(())
    } else {
        Err(format!("not {code}, or not {missing:?}{}", told(world)))
    }
}

fn config_text(world: &World) -> Result<String, String> {
    let file = world.config()?.join("config.toml");
    std::fs::read_to_string(&file).map_err(|err| format!("{}: {err}", file.display()))
}

/// The heading `last_sync` is under for the two shops, as the config holds
/// it: their addresses, a file's in full, in order.
fn heading(world: &World) -> Result<String, String> {
    let full = |address: String| -> Result<String, String> {
        if address.starts_with("http") {
            return Ok(address);
        }
        std::fs::canonicalize(&address)
            .map(|path| path.display().to_string().replace('\\', "\\\\"))
            .map_err(|err| format!("{address}: {err}"))
    };
    let mut pair = [
        full(here(world)?)?,
        full(world.target.get().ok_or("no other shop")?)?,
    ];
    pair.sort();
    Ok(format!("[last_sync.\"{} <> {}\"]", pair[0], pair[1]))
}

/// What the config holds under that heading, which is the last in it.
fn last_sync(world: &World) -> Result<String, String> {
    let text = config_text(world)?;
    let held = text.split_once(&format!("{}\n", heading(world)?));
    Ok(held.map_or_else(String::new, |(_, lines)| lines.to_owned()))
}

#[given("a shop whose rows have dates, an empty one in {place}, and a config she wrote herself")]
fn a_shop_with_dates(world: &World, dates: &Dates, place: String) -> Result<(), String> {
    world
        .source
        .set(world.place("one.db", &format!("{SCHEMA} {ROWS}"))?);
    world.target.set(match place.as_str() {
        "a file" => world.place("other.db", SCHEMA)?,
        _ => service(world, "other.db", SCHEMA)?,
    });
    dates
        .there
        .set(world.folder()?.join("other.db").display().to_string());
    config(world, WRITTEN)
}

#[when("she syncs by date")]
fn she_syncs(world: &World, dates: &Dates) -> Result<(), String> {
    dates.sync(world, &[])
}

#[then(
    "both have every row, and all that is kept is one last_sync a table, in UTC, below what she wrote"
)]
fn every_row_and_last_sync(world: &World, dates: &Dates) -> Result<(), String> {
    says(world, 0, &["smugglr sync: done\n"])?;
    let written = world.place("written.db", &format!("{SCHEMA} {ROWS}"))?;
    for table in TABLES {
        let all = format!("SELECT * FROM {table} ORDER BY id");
        if rows_of(&dates.there()?, &all)? != rows_of(&written, &all)? {
            return Err(format!("the other shop's {table} differs"));
        }
    }
    dates.both(world)?;
    // Members have no line: a key made of a date does not say when a row was
    // edited. Products have no date.
    let want = format!(
        "{WRITTEN}\n\n{}\nbill = \"2023-12-25T00:00:00.000Z\"\norders = \"2023-12-26T02:00:00.000Z\"\n\
         price = \"1970-01-01T00:00:08.000Z\"\nstock = \"2023-12-19T15:33:21.000Z\"\n",
        heading(world)?
    );
    let (text, files) = (config_text(world)?, files_under(&world.config()?)?);
    if text != want {
        return Err(format!("the config is\n{text}\nnot\n{want}"));
    }
    match files.as_slice() {
        [(path, _)] if path.ends_with("config.toml") => Ok(()),
        files => Err(format!("smugglr keeps {} files", files.len())),
    }
}

#[when(
    "orders are added with a date in every style, and in the other shop one is edited and one added"
)]
fn every_style(world: &World, dates: &Dates) -> Result<(), String> {
    let rows: Vec<String> = (STYLES.iter().enumerate())
        .map(|(i, at)| format!("('x{i:02}', 'later', {at})"))
        .collect();
    dates.change(
        world,
        &format!("INSERT INTO orders VALUES {}", rows.join(", ")),
        "UPDATE orders SET item = 'tarp', at = '2024-01-02 09:00:00' WHERE id = 'o1';
         INSERT INTO orders VALUES ('o5', 'mug', '2024-01-02T09:30:00Z')",
    )
}

#[then("both have every order, each date as it was written")]
fn every_order(world: &World, dates: &Dates) -> Result<(), String> {
    says(world, 0, &["done\n", &moved("orders", [14, 2, 0, 0, 0, 0])])?;
    dates.both(world)?;
    let there = one(
        &dates.there()?,
        "SELECT quote(at) FROM orders WHERE id LIKE 'x%' ORDER BY id",
    )?;
    if there == STYLES && last_sync(world)?.contains("orders = \"2024-01-02T09:30:00.000Z\"\n") {
        Ok(())
    } else {
        Err(format!(
            "the other shop has {there:?}, the config {}",
            last_sync(world)?
        ))
    }
}

/// The later copy is in turn the second shop's and the first's.
#[when(
    "each row is edited in both shops, the dates in two styles, a UUIDv7, a version and days first"
)]
fn edited_in_both(world: &World, dates: &Dates) -> Result<(), String> {
    dates.change(
        world,
        // The first UUIDv7 is later by a millisecond, in capitals, which sort
        // before the other's.
        "UPDATE orders SET item = 'one', at = '2024-02-01T08:00:00.000Z' WHERE id = 'o1';
         UPDATE orders SET item = 'one', at = '018D6353-0001-7ABC-9DEF-0123456789AB' WHERE id = 'o2';
         UPDATE price SET price = 1, version = 10; UPDATE bill SET total = 1, at = '03/04/2024'",
        "UPDATE orders SET item = 'other', at = '2024-02-01 15:00:00' WHERE id = 'o1';
         UPDATE orders SET item = 'other', at = '018d6353-0000-7abc-9def-0123456789ab' WHERE id = 'o2';
         UPDATE price SET price = 2, version = 9; UPDATE bill SET total = 2, at = '20/03/2024'",
    )
}

#[then("both have the later copy of each")]
fn the_later_of_each(world: &World, dates: &Dates) -> Result<(), String> {
    says(
        world,
        0,
        &[
            "done\n",
            &moved("bill", [1, 0, 0, 0, 0, 0]),
            &moved("orders", [1, 1, 0, 0, 0, 0]),
            &moved("price", [1, 0, 0, 0, 0, 0]),
        ],
    )?;
    dates.both(world)?;
    let held = one(
        &here(world)?,
        "SELECT item || ' ' || at FROM orders WHERE id IN ('o1', 'o2')
         UNION ALL SELECT price || ' ' || version FROM price
         UNION ALL SELECT total || ' ' || at FROM bill",
    )?;
    let want = [
        "other 2024-02-01 15:00:00",
        "one 018D6353-0001-7ABC-9DEF-0123456789AB",
        "1 10",
        "1 03/04/2024",
    ];
    if held == want {
        Ok(())
    } else {
        Err(format!("both have {held:?}"))
    }
}

#[when("an order is added with no date")]
fn no_date(world: &World, dates: &Dates) -> Result<(), String> {
    dates.change(world, "INSERT INTO orders VALUES ('o6', 'soap', NULL)", "")
}

#[then(
    "both have it, and the record says why the orders were read whole, and keeps no last_sync of them"
)]
fn read_whole(world: &World, dates: &Dates) -> Result<(), String> {
    let why = "  read whole: orders (a row has no steering value)\n";
    says(
        world,
        0,
        &["done\n", why, &moved("orders", [1, 0, 0, 0, 0, 0])],
    )?;
    dates.both(world)?;
    let kept = last_sync(world)?;
    if kept.contains("orders") || !kept.contains("bill") {
        Err(format!("the config keeps {kept}"))
    } else {
        Ok(())
    }
}

#[when("edits clear the dates of an order and a tool, and a product with none is changed in both")]
fn no_order_between(world: &World, dates: &Dates) -> Result<(), String> {
    dates.change(
        world,
        "UPDATE orders SET item = 'cleared', at = NULL WHERE id = 'o3';
         UPDATE stock SET name = 'cleared', changed = NULL WHERE id = 's2';
         UPDATE product SET name = 'one' WHERE id = 'r1'; INSERT INTO product VALUES ('r2', 'wax');
         INSERT INTO price VALUES ('p2', 7, 11)",
        "UPDATE product SET name = 'other' WHERE id = 'r1'",
    )
}

#[when("she asks what a sync by date would do")]
fn she_asks(world: &World, dates: &Dates) -> Result<(), String> {
    world.records.set(vec![config_text(world)?]);
    dates.sync(world, &["--dryrun"])
}

/// The rows with no order between their copies.
fn names_all_three(world: &World, code: i32) -> Result<(), String> {
    let rows = [("orders", "o3"), ("product", "r1"), ("stock", "s2")];
    let rows = rows.map(|(table, row)| waits(table, row));
    says(world, code, &rows.each_ref().map(String::as_str))
}

#[then("it names all three, and her config is as it was")]
fn the_config_as_it_was(world: &World, dates: &Dates) -> Result<(), String> {
    names_all_three(world, 0)?;
    dates.as_before(world)?;
    let text = config_text(world)?;
    if last_sync(world)?.contains("stock") && world.records.get() == Some(vec![text.clone()]) {
        Ok(())
    } else {
        Err(format!("the config is\n{text}"))
    }
}

/// A tool dated again before the last one synced would never be looked at if
/// `last_sync` stayed.
#[then("it stops and names all three, writes no row, and keeps no last_sync of the tools")]
fn nothing_is_written(world: &World, dates: &Dates) -> Result<(), String> {
    names_all_three(world, 3)?;
    says(world, 3, &["smugglr sync: stopped\n"])?;
    dates.as_before(world)?;
    let kept = last_sync(world)?;
    if kept.contains("stock") || !kept.contains("bill") {
        Err(format!("the config keeps {kept}"))
    } else {
        Ok(())
    }
}

#[when("she syncs by date, and the first shop's copies stay")]
fn the_first_stays(world: &World, dates: &Dates) -> Result<(), String> {
    dates.sync(world, &["--sync-mode", "source"])
}

#[then("both have the first shop's rows")]
fn the_first_shops_rows(world: &World, dates: &Dates) -> Result<(), String> {
    says(
        world,
        0,
        &[
            "done\n",
            "    overwritten in target: o3\n",
            "    overwritten in target: r1\n",
        ],
    )?;
    let both = dates.both(world)?;
    if dates.before.get().ok_or("no sync")?[0] == both {
        Ok(())
    } else {
        Err(format!("both have\n{both}"))
    }
}

#[when("every row has its date again, and is in step")]
fn dated_again(world: &World, dates: &Dates) -> Result<(), String> {
    let dated = "UPDATE orders SET at = '2024-02-02 10:00:00' WHERE at IS NULL;
         UPDATE stock SET changed = 1703000001 WHERE changed IS NULL";
    dates.change(world, dated, dated)?;
    dates.sync(world, &[])?;
    says(world, 0, &["done\n", "  orders: in step\n"])
}

#[when("one is deleted, one in stock is marked removed, and one is added with a date long past")]
fn deleted_and_marked(world: &World, dates: &Dates) -> Result<(), String> {
    dates.change(
        world,
        // The mark alone moves: the row's own date stays.
        "DELETE FROM orders WHERE id = 'o4'; UPDATE stock SET removed = 1704200000 WHERE id = 's1';
         INSERT INTO orders VALUES ('o7', 'string', '2024-01-15 10:00:00')",
        "",
    )
}

/// The orders of a shop but those of every style.
const ORDERS: &str = "SELECT id FROM orders WHERE id LIKE 'o%' ORDER BY id";

#[then("the mark crosses, and neither the delete nor the order from the past does")]
fn only_the_mark(world: &World, dates: &Dates) -> Result<(), String> {
    says(
        world,
        0,
        &[
            "done\n",
            "  orders: in step\n",
            &moved("stock", [1, 0, 0, 0, 0, 0]),
        ],
    )?;
    let there = dates.there()?;
    let marked = one(
        &there,
        "SELECT changed || ' ' || removed FROM stock WHERE id = 's1'",
    )?;
    let (ours, theirs) = (one(&here(world)?, ORDERS)?, one(&there, ORDERS)?);
    if marked == ["1703000000 1704200000"]
        && ours == ["o1", "o2", "o3", "o5", "o6", "o7"]
        && theirs == ["o1", "o2", "o3", "o4", "o5", "o6"]
    {
        Ok(())
    } else {
        Err(format!("{marked:?}, {ours:?}, {theirs:?}{}", told(world)))
    }
}

/// Gives each of `tables` its line of `last_sync`, or none.
fn set_last_sync(world: &World, tables: &[(&str, Option<&str>)]) -> Result<(), String> {
    let mut text = config_text(world)?;
    for (table, value) in tables {
        let start = text
            .rfind(&format!("\n{table} = "))
            .ok_or(format!("no last_sync of {table}"))?
            + 1;
        let end = start + text[start..].find('\n').ok_or("no end of line")? + 1;
        let line = value.map_or_else(String::new, |value| format!("{table} = {value}\n"));
        text.replace_range(start..end, &line);
    }
    config(world, &text)
}

#[when("she sets last_sync back by hand to before that order")]
fn set_back(world: &World) -> Result<(), String> {
    set_last_sync(world, &[("orders", Some("\"2024-01-10\""))])
}

#[then("both have that order")]
fn both_have_that_order(world: &World, dates: &Dates) -> Result<(), String> {
    says(world, 0, &["done\n", &moved("orders", [1, 0, 0, 0, 0, 0])])?;
    // The one deleted has an older date still, and is not looked at.
    let (ours, theirs) = (one(&here(world)?, ORDERS)?, one(&dates.there()?, ORDERS)?);
    if theirs.contains(&"o7".to_owned()) && !ours.contains(&"o4".to_owned()) {
        Ok(())
    } else {
        Err(format!("{ours:?}, {theirs:?}{}", told(world)))
    }
}

#[when("rows with old dates are edited, and one last_sync is no date and another is gone")]
fn no_last_sync(world: &World, dates: &Dates) -> Result<(), String> {
    dates.change(
        world,
        "UPDATE orders SET item = 'old', at = '2023-12-22' WHERE id = 'o3';
         UPDATE stock SET name = 'old', changed = 1703000002 WHERE id = 's2'",
        "UPDATE orders SET at = '2023-12-21' WHERE id = 'o3'",
    )?;
    set_last_sync(world, &[("orders", Some("\"yesterday\"")), ("stock", None)])
}

#[then("both have the edits")]
fn both_have_the_edits(world: &World, dates: &Dates) -> Result<(), String> {
    // With no last_sync every row is compared, so the order deleted in one
    // shop comes back from the other.
    says(
        world,
        0,
        &[
            "done\n",
            &moved("orders", [1, 1, 0, 0, 0, 0]),
            &moved("stock", [1, 0, 0, 0, 0, 0]),
        ],
    )?;
    dates.both(world)?;
    let there = dates.there()?;
    let held = one(
        &there,
        "SELECT item FROM orders WHERE id = 'o3' UNION ALL SELECT name FROM stock WHERE id = 's2'",
    )?;
    if held == ["old", "old"] {
        Ok(())
    } else {
        Err(format!("the other shop has {held:?}"))
    }
}

#[when("an order is dated tomorrow and synced, and in the other shop one is added now")]
fn dated_tomorrow(world: &World, dates: &Dates) -> Result<(), String> {
    let at = |id: &str, when: &str| {
        format!("INSERT INTO orders VALUES ('{id}', 'clock', unixepoch('now', '{when}'))")
    };
    dates.change(world, &at("o8", "+1 day"), "")?;
    dates.sync(world, &[])?;
    says(world, 0, &["done\n", &moved("orders", [1, 0, 0, 0, 0, 0])])?;
    dates.change(world, "", &at("o9", "+0 days"))
}

#[then("both have the one added now, and no last_sync is later than now")]
fn none_later_than_now(world: &World, dates: &Dates) -> Result<(), String> {
    says(world, 0, &["done\n", &moved("orders", [0, 1, 0, 0, 0, 0])])?;
    dates.both(world)?;
    let now = one(&here(world)?, "SELECT CAST(unixepoch('now') AS TEXT)")?.concat();
    let now: i64 = now.parse().map_err(|err| format!("{now}: {err}"))?;
    let kept = last_sync(world)?;
    for line in kept.lines() {
        let at = line
            .split_once(" = ")
            .map_or("", |(_, at)| at)
            .replace('"', "'");
        let at = Moment::read(&at, None).ok_or_else(|| format!("{line:?} is no date"))?;
        if at.seconds() > now {
            return Err(format!("{line:?} is later than {now}"));
        }
    }
    if kept.lines().count() == 4 {
        Ok(())
    } else {
        Err(format!("the config keeps {kept}"))
    }
}

/// An edit of order o1 whose date is a day and a month, either first.
fn days_or_months(world: &World, dates: &Dates) -> Result<(), String> {
    dates.change(
        world,
        "UPDATE orders SET item = 'one', at = '03/04/2024' WHERE id = 'o1'",
        "UPDATE orders SET item = 'other', at = '04/03/2024' WHERE id = 'o1'",
    )
}

/// What the record says of a date it cannot read, and the line that helps.
const NO_DATE: &str = "a value in at is not a date smugglr can read; say how at writes one with a \
     line beside steering in the config, such as format = \"%d/%m/%Y\" for 31/12/2026";

#[when(
    "both shops date an order by days or months, nobody says which, and a member's key is their date"
)]
fn nobody_says_which(world: &World, dates: &Dates) -> Result<(), String> {
    days_or_months(world, dates)?;
    dates.change(world, "UPDATE member SET name = 'grace'", "")
}

#[then("it stops, names both rows, and says which line to add to the config")]
fn it_says_which_line(world: &World, dates: &Dates) -> Result<(), String> {
    let member = waits("member", "018c6cb0-6800-7abc-9def-0123456789ab");
    let why = format!("  read whole: orders ({NO_DATE})\n");
    says(
        world,
        3,
        &[
            "smugglr sync: stopped\n",
            &member,
            &waits("orders", "o1"),
            &why,
        ],
    )?;
    dates.as_before(world)?;
    let kept = last_sync(world)?;
    if kept.contains("member") || kept.contains("orders") {
        Err(format!("the config keeps {kept}"))
    } else {
        Ok(())
    }
}

/// A run that looked at a shop would say it is not there.
#[when("the config names an engine there is not, or a format that is none")]
fn wrong_settings(world: &World) -> Result<(), String> {
    let gone = world.folder()?.join("gone.db").display().to_string();
    let mut said = Vec::new();
    for text in [
        "engine = \"ls3\"\n",
        "steering = \"at\"\nformat = \"%d/%Q\"\n",
    ] {
        config(world, text)?;
        let output = world.smugglr(&["sync", &gone, &gone])?;
        let error = String::from_utf8_lossy(&output.stderr).into_owned();
        said.push(format!("{:?} {error}", output.status.code()));
    }
    world.records.set(said);
    Ok(())
}

#[then("smugglr says so before it looks at either shop")]
fn it_says_so(world: &World) -> Result<(), String> {
    let said = world.records.get().unwrap_or_default();
    let names = [
        "engine is \"ls3\"; the engines are 2jz-gte and s50",
        "format is \"%d/%Q\"",
    ];
    let right = |(said, name): (&String, &str)| {
        said.starts_with("Some(2) ") && said.contains(name) && !said.contains("gone.db")
    };
    if said.len() == 2 && said.iter().zip(names).all(right) {
        Ok(())
    } else {
        Err(format!("smugglr said {said:?}"))
    }
}

/// Orders by date, prices by version, visits numbered by the database, and
/// two tables with no date named.
#[given("two shops on s50, with rows changed in both, and tables with no date to go by")]
fn two_shops_on_s50(world: &World, dates: &Dates) -> Result<(), String> {
    let schema = "CREATE TABLE orders (id TEXT PRIMARY KEY, item TEXT, at);
         CREATE TABLE price (id TEXT PRIMARY KEY, price INTEGER, version INTEGER);
         CREATE TABLE product (id TEXT PRIMARY KEY, name TEXT, sold INTEGER);
         CREATE TABLE visit (id INTEGER PRIMARY KEY, name TEXT, at TEXT);";
    world.source.set(world.place(
        "one.db",
        &format!(
            "{schema} INSERT INTO orders VALUES ('o1', 'one', '2024-02-01T08:00:00.000Z'),
                 ('o2', 'one', '2024-02-01 09:00:00'), ('o3', 'one', '2024-02-01');
             INSERT INTO price VALUES ('p1', 1, 10); INSERT INTO product VALUES ('r1', 'one', 7);
             INSERT INTO visit VALUES (1, 'ada', '2024-02-01')"
        ),
    )?);
    let there = world.place(
        "other.db",
        &format!(
            "{schema} INSERT INTO orders VALUES ('o1', 'other', '2024-02-01 15:00:00'),
                 ('o2', 'other', '2024-02-01T01:00:00-08:00');
             INSERT INTO price VALUES ('p1', 2, 9); INSERT INTO product VALUES ('r1', 'other', 8)"
        ),
    )?;
    world.target.set(there.clone());
    dates.there.set(there);
    config(
        world,
        "[tables.orders]\nsteering = \"at\"\n[tables.visit]\nsteering = \"at\"\n",
    )
}

#[when("she syncs with --sync-mode last")]
fn she_syncs_last(world: &World, dates: &Dates) -> Result<(), String> {
    dates.sync(world, &["--sync-mode", "last"])
}

#[then("it names every table without a date, and nothing is read, written or kept")]
fn it_names_every_table(world: &World, dates: &Dates) -> Result<(), String> {
    says(world, 2, &[])?;
    let output = world.output.get().ok_or("smugglr was not run")?;
    let said = String::from_utf8_lossy(&output.stderr);
    let files = files_under(&world.config()?)?;
    if said.lines().count() != 1
        || !said.starts_with("--sync-mode last needs a steering column for: price, product.")
        || !output.stdout.is_empty()
        || files.len() != 1
    {
        return Err(format!("{} files{}", files.len(), told(world)));
    }
    dates.as_before(world)
}

#[when("she names a date for those, and syncs with --sync-mode last")]
fn she_names_a_date(world: &World, dates: &Dates) -> Result<(), String> {
    config(
        world,
        "steering = \"at\"\n[tables.price]\nsteering = \"version\"\n[tables.product]\nsteering = \"sold\"\n",
    )?;
    dates.sync(world, &["--sync-mode", "last"])
}

#[then(
    "the later copy is kept, one with the same date stops, and so do keys the database hands out"
)]
fn the_later_is_kept(world: &World, dates: &Dates) -> Result<(), String> {
    // Nine in the morning, written in two zones, in o2.
    says(
        world,
        4,
        &[
            "smugglr sync: stopped in part\n",
            &waits("orders", "o2"),
            &moved("price", [1, 0, 0, 0, 1, 0]),
            "    overwritten in target: p1\n",
            &moved("product", [0, 1, 0, 0, 0, 1]),
            "    overwritten in source: r1\n",
            "  visit: stopped\n    This table's database hands out its own keys (INTEGER PRIMARY KEY), \
             so two places would hand out the same key to different rows",
            "Any random, unique key, such as UUIDv7, lets it sync.\n",
        ],
    )?;
    let there = dates.there()?;
    let held = |path: &str| {
        one(
            path,
            "SELECT CAST(price AS TEXT) FROM price UNION ALL SELECT name FROM product",
        )
    };
    let (ours, theirs) = (held(&here(world)?)?, held(&there)?);
    let waiting = one(
        &there,
        "SELECT id FROM orders UNION ALL SELECT id FROM visit",
    )?;
    if ours == ["1", "other"] && theirs == ours && waiting == ["o1", "o2"] {
        Ok(())
    } else {
        Err(format!("{ours:?}, {theirs:?}, {waiting:?}{}", told(world)))
    }
}

#[when("both shops date an order by days or months, and she syncs with --sync-mode last")]
fn days_or_months_on_s50(world: &World, dates: &Dates) -> Result<(), String> {
    days_or_months(world, dates)?;
    let settled = "DELETE FROM orders WHERE id = 'o2'";
    dates.change(world, settled, settled)?;
    dates.sync(world, &["--sync-mode", "last"])
}

#[then("the order stops, and the record says which line to add")]
fn the_order_stops(world: &World, dates: &Dates) -> Result<(), String> {
    let order = waits("orders", "o1");
    let why = format!(
        "{} smugglr cannot tell which copy is further on: {NO_DATE}.\n",
        order.trim_end()
    );
    says(world, 3, &["smugglr sync: stopped\n", &why])?;
    dates.as_before(world)
}

#[when("she adds that line, and syncs with --sync-mode last")]
fn she_adds_the_line(world: &World, dates: &Dates) -> Result<(), String> {
    config(
        world,
        "steering = \"at\"\nformat = \"%d/%m/%Y\"\n[tables.price]\nsteering = \"version\"\n\
         [tables.product]\nsteering = \"sold\"\n",
    )?;
    // The one order written another way, on one side only, needs no date.
    dates.sync(world, &["--sync-mode", "last"])
}

#[then("the later day is kept")]
fn the_later_day(world: &World, dates: &Dates) -> Result<(), String> {
    says(
        world,
        4,
        &[
            &moved("orders", [2, 0, 0, 0, 1, 0]),
            "    overwritten in target: o1\n",
        ],
    )?;
    let there = one(
        &dates.there()?,
        "SELECT item || ' ' || at FROM orders WHERE id = 'o1'",
    )?;
    if there == ["one 03/04/2024"] {
        Ok(())
    } else {
        Err(format!("the other shop has {there:?}"))
    }
}
