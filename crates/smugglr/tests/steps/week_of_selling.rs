//! A week of selling: the shop of `examples/libsql`, kept in step with a
//! copy in a file, an HTTP-SQL service or D1's stand-in. libSQL and rqlite
//! are told the same story in `examples/`.
//!
//! What smugglr prints is compared whole at each sync, and is the same for
//! every place, so a line, a count or a key it should not name fails here.

use std::fmt::Write as _;

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};

use crate::d1::d1;
use crate::http_sql::service;
use crate::setup::{World, rows_of, sql_on};

pub(crate) const SCHEMA: &str = include_str!("../../../../examples/libsql/schema.sql");
pub(crate) const SHOP: &str = include_str!("../../../../examples/libsql/shop.sql");

/// Marks a person's own program may keep in a database.
const MARKS: &str = "PRAGMA user_version = 7; PRAGMA application_id = 42;";

/// The two shops' files, whatever serves the second.
#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Shops {
    laptop: Slot<String>,
    there: Slot<String>,
    /// The tables of the place's own that smugglr ignores.
    ignored: Slot<String>,
    /// Both databases' schemas and marks before the first sync.
    marks: Slot<String>,
    /// The laptop's shop and the other before a sync that stops, or before
    /// an artist is deleted.
    before: Slot<[Shop; 2]>,
}

#[fixture]
pub(crate) fn shops() -> Shops {
    Shops::default()
}

/// Every row of a shop, each value as its type and what it holds.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Shop {
    pub(crate) artist: Vec<Vec<String>>,
    pub(crate) album: Vec<Vec<String>>,
    pub(crate) orders: Vec<Vec<String>>,
}

impl Shop {
    pub(crate) fn at(path: &str) -> Result<Self, String> {
        let rows = |table| rows_of(path, &format!("SELECT * FROM {table} ORDER BY id"));
        Ok(Self {
            artist: rows("artist")?,
            album: rows("album")?,
            orders: rows("orders")?,
        })
    }
}

pub(crate) fn text(value: &str) -> String {
    format!("Text({value:?})")
}

impl Shops {
    fn laptop(&self) -> Result<String, String> {
        self.laptop.get().ok_or_else(|| "no laptop".to_owned())
    }

    fn there(&self) -> Result<String, String> {
        self.there.get().ok_or_else(|| "no other shop".to_owned())
    }

    /// Runs `here` on the laptop and `there` on the other shop, and keeps
    /// what each then holds.
    fn change(&self, here: &str, there: &str) -> Result<(), String> {
        sql_on(&self.laptop()?, here)?;
        sql_on(&self.there()?, there)?;
        self.before.set(self.each()?);
        Ok(())
    }

    /// The laptop's shop and the other.
    fn each(&self) -> Result<[Shop; 2], String> {
        Ok([Shop::at(&self.laptop()?)?, Shop::at(&self.there()?)?])
    }

    /// The shop, held value for value by both sides.
    fn both(&self) -> Result<Shop, String> {
        let [here, there] = self.each()?;
        if here == there {
            Ok(here)
        } else {
            Err(format!("the laptop has {here:#?}, there it is {there:#?}"))
        }
    }

    fn marks_now(&self) -> Result<String, String> {
        let marks = [&self.laptop()?, &self.there()?].map(|path| crate::sync::marks(path));
        Ok(format!("{marks:?}"))
    }

    /// Fails unless smugglr exited `code` and printed `status`, then `lines`
    /// and nothing more.
    fn said(&self, world: &World, code: i32, status: &str, lines: &str) -> Result<(), String> {
        let output = world.output.get().ok_or("smugglr was not run")?;
        let (first, tables) = lines.split_once("---\n").unwrap_or(("", lines));
        let ignored = self.ignored.get().unwrap_or_default();
        let want = format!("smugglr sync: {status}\n{first}{ignored}{tables}");
        let printed = String::from_utf8_lossy(&output.stdout);
        if output.status.code() == Some(code) && printed == want {
            Ok(())
        } else {
            Err(format!(
                "smugglr exited {:?}, not {code}, printing\n{printed}\nand not\n{want}\nsaying {}",
                output.status.code(),
                String::from_utf8_lossy(&output.stderr)
            ))
        }
    }
}

/// The line of a table that moved rows: to the target and the source,
/// deleted in each, overwritten in each.
pub(crate) fn moved(table: &str, counts: [usize; 6]) -> String {
    let [
        to_target,
        to_source,
        gone_target,
        gone_source,
        over_target,
        over_source,
    ] = counts;
    let mut line = String::new();
    let _ = writeln!(
        line,
        "  {table}: moved, {to_target} to target, {to_source} to source, {gone_target} deleted in \
         target, {gone_source} deleted in source, {over_target} overwritten in target, \
         {over_source} overwritten in source"
    );
    line
}

/// What smugglr says of a table where both sides changed `row`.
pub(crate) fn waits(table: &str, row: &str) -> String {
    format!(
        "  {table}: stopped\n    rows: {row}\n    These rows changed in both places since the last \
         sync. smugglr stops rather than choose. Rerun with --sync-mode source or target to keep \
         one place's copy, or name a steering column and use --sync-mode last.\n"
    )
}

#[given("a shop on a laptop, and an empty one with its tables in {place}")]
fn a_shop_and_an_empty_one(world: &World, shops: &Shops, place: String) -> Result<(), String> {
    let laptop = world.place("laptop.db", &format!("{SCHEMA} {SHOP} {MARKS}"))?;
    let empty = format!("{SCHEMA} {MARKS}");
    let there = match place.as_str() {
        "a file" => world.place("there.db", &empty)?,
        "an HTTP-SQL service" => service(world, "there.db", &empty)?,
        "Cloudflare D1" => {
            // D1 keeps a table of its own in every database.
            let own = "CREATE TABLE _cf_KV (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID;";
            shops.ignored.set("  ignored: _cf_KV\n".to_owned());
            d1(world, "shop", "there.db", &format!("{empty} {own}"))?.0
        }
        other => return Err(format!("no shop is kept in {other}")),
    };
    world.source.set(laptop.clone());
    world.target.set(there);
    shops.laptop.set(laptop);
    shops
        .there
        .set(world.folder()?.join("there.db").display().to_string());
    shops.marks.set(shops.marks_now()?);
    Ok(())
}

#[when("she syncs")]
fn she_syncs(world: &World) -> Result<(), String> {
    world.sync(&[]).map(|_| ())
}

#[when("she syncs and says the laptop's copy stays")]
fn she_keeps_the_laptops(world: &World) -> Result<(), String> {
    world.sync(&["--sync-mode", "source"]).map(|_| ())
}

#[when("she syncs and says the other copy stays")]
fn she_keeps_the_other(world: &World) -> Result<(), String> {
    world.sync(&["--sync-mode", "target"]).map(|_| ())
}

#[then("both have the whole shop")]
fn both_have_the_shop(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = [
        "  first sync: a row on one side only is copied as new; deletes are not seen\n",
        "  weight: 9 rows, 369 B in 3 tables\n---\n",
        &moved("album", [4, 0, 0, 0, 0, 0]),
        &moved("artist", [3, 0, 0, 0, 0, 0]),
        &moved("orders", [2, 0, 0, 0, 0, 0]),
    ];
    shops.said(world, 0, "done", &lines.concat())?;
    // As she wrote it, and not as smugglr may have left it on both sides.
    let written = world.place("written.db", &format!("{SCHEMA} {SHOP}"))?;
    if shops.both()? == Shop::at(&written)? {
        Ok(())
    } else {
        Err("the laptop's shop changed".to_owned())
    }
}

/// The value `column` holds in the row `id` of `rows`; none without the row.
pub(crate) fn value(rows: &[Vec<String>], id: &str, column: usize) -> Option<String> {
    let row = rows.iter().find(|row| row[0] == text(id))?;
    row.get(column).cloned()
}

#[when(
    "on the laptop she adds an album and edits an artist, and there one album is added, one deleted and an order edited"
)]
fn a_day_of_changes(shops: &Shops) -> Result<(), String> {
    // A barcode no JSON number holds.
    shops.change(
        "INSERT INTO album VALUES ('vespertine', 'bjork', 'Vespertine', 21.99, NULL, NULL, 7);
         UPDATE artist SET name = 'Sade Adu' WHERE id = 'sade'",
        "INSERT INTO album VALUES
             ('deluxe', 'sade', 'Love Deluxe', 13.5, NULL, 9007199254740993, 'B1');
         DELETE FROM album WHERE id = 'pastel';
         UPDATE orders SET note = 'gift wrap, s''il vous plaît' WHERE id = 'o1'",
    )
}

#[then("both have all five")]
fn both_have_all_five(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = [
        moved("album", [1, 1, 0, 1, 0, 0]),
        "    deleted in source: pastel\n".to_owned(),
        moved("artist", [1, 0, 0, 0, 0, 0]),
        moved("orders", [0, 1, 0, 0, 0, 0]),
    ];
    shops.said(world, 0, "done", &lines.concat())?;
    let shop = shops.both()?;
    if value(&shop.album, "vespertine", 6) == Some("Integer(7)".to_owned())
        && value(&shop.album, "deluxe", 5) == Some("Integer(9007199254740993)".to_owned())
        && value(&shop.album, "pastel", 0).is_none()
        && value(&shop.artist, "sade", 1) == Some(text("Sade Adu"))
        && value(&shop.orders, "o1", 4) == Some(text("gift wrap, s'il vous plaît"))
    {
        Ok(())
    } else {
        Err(format!("both have {shop:#?}"))
    }
}

#[when("both sides change one price, and each deletes an order the other edits")]
fn both_change_rows(shops: &Shops) -> Result<(), String> {
    shops.change(
        "UPDATE album SET price = 14.99 WHERE id = 'post';
         UPDATE orders SET note = 'posted' WHERE id = 'o1'; DELETE FROM orders WHERE id = 'o2'",
        "UPDATE album SET price = 15.49 WHERE id = 'post';
         DELETE FROM orders WHERE id = 'o1'; UPDATE orders SET note = 'paid' WHERE id = 'o2'",
    )
}

#[then(
    "it stops and names the album and both orders, says how to choose, and each side keeps its own"
)]
fn it_stops(world: &World, shops: &Shops) -> Result<(), String> {
    let (album, orders) = (waits("album", "post"), waits("orders", "o1; o2"));
    let lines = format!("{album}  artist: in step\n{orders}");
    shops.said(world, 3, "stopped", &lines)?;
    if shops.before.get() == Some(shops.each()?) {
        Ok(())
    } else {
        Err(format!("the shops became {:#?}", shops.each()?))
    }
}

#[when("she adds an artist on the laptop before she has chosen")]
fn she_adds_an_artist(shops: &Shops) -> Result<(), String> {
    shops.change("INSERT INTO artist VALUES ('miles', 'Miles Davis')", "")
}

#[then("both have the artist, and the album and the orders still wait")]
fn the_artist_crosses(world: &World, shops: &Shops) -> Result<(), String> {
    let (album, orders) = (waits("album", "post"), waits("orders", "o1; o2"));
    let lines = format!("{album}{}{orders}", moved("artist", [1, 0, 0, 0, 0, 0]));
    shops.said(world, 4, "stopped in part", &lines)?;
    let [laptop, mut there] = shops.before.get().ok_or("no shop before")?;
    there.artist.clone_from(&laptop.artist);
    if shops.each()? == [laptop, there] {
        Ok(())
    } else {
        Err(format!("the shops became {:#?}", shops.each()?))
    }
}

#[then("both have the laptop's price and orders, and it names what it replaced there")]
fn the_laptops_copies(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = [
        moved("album", [1, 0, 0, 0, 1, 0]),
        "    overwritten in target: post\n  artist: in step\n".to_owned(),
        moved("orders", [1, 0, 0, 0, 2, 0]),
        "    overwritten in target: o1; o2\n".to_owned(),
    ];
    shops.said(world, 0, "done", &lines.concat())?;
    let [laptop, _] = shops.before.get().ok_or("no shop before")?;
    if shops.both()? == laptop {
        Ok(())
    } else {
        Err(format!("both have {:#?}", shops.both()?))
    }
}

/// One price is of the album with a cover and the largest barcode, and the
/// order has the 1/3: each whole row travels back.
#[when(
    "both sides change another price, she deletes an order edited there, and there an album she edits is deleted"
)]
fn both_change_other_rows(shops: &Shops) -> Result<(), String> {
    shops.change(
        "UPDATE album SET price = 18.99 WHERE id = 'homogenic';
         UPDATE album SET price = 11.0 WHERE id = 'diamond'; DELETE FROM orders WHERE id = 'o1'",
        "UPDATE album SET price = 16.49 WHERE id = 'homogenic';
         DELETE FROM album WHERE id = 'diamond'; UPDATE orders SET note = 'back' WHERE id = 'o1'",
    )
}

#[then("both have what the other side had, and it names what it replaced on the laptop")]
fn the_other_copies(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = [
        moved("album", [0, 1, 0, 0, 0, 2]),
        "    overwritten in source: diamond; homogenic\n  artist: in step\n".to_owned(),
        moved("orders", [0, 1, 0, 0, 0, 1]),
        "    overwritten in source: o1\n".to_owned(),
    ];
    shops.said(world, 0, "done", &lines.concat())?;
    let [_, there] = shops.before.get().ok_or("no shop before")?;
    if shops.both()? == there {
        Ok(())
    } else {
        Err(format!("both have {:#?}", shops.both()?))
    }
}

#[when("she deletes an artist on the laptop")]
fn she_deletes_an_artist(shops: &Shops) -> Result<(), String> {
    shops.change(
        "PRAGMA foreign_keys = ON; DELETE FROM artist WHERE id = 'bjork'",
        "",
    )
}

#[then("the artist and their albums are gone from both, and nothing else is")]
fn the_artist_is_gone(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = [
        moved("album", [0, 0, 3, 0, 0, 0]),
        "    deleted in target: homogenic; post; vespertine\n".to_owned(),
        moved("artist", [0, 0, 1, 0, 0, 0]),
        "    deleted in target: bjork\n  orders: in step\n".to_owned(),
    ];
    shops.said(world, 0, "done", &lines.concat())?;
    let [_, mut want] = shops.before.get().ok_or("no shop before")?;
    want.artist.retain(|artist| artist[0] != text("bjork"));
    want.album.retain(|album| album[1] != text("bjork"));
    let left = shops.both()?;
    if left == want {
        Ok(())
    } else {
        Err(format!("both have {left:#?}"))
    }
}

#[then("it says in step, and there is nothing of smugglr's in either shop")]
fn it_says_in_step(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = "  album: in step\n  artist: in step\n  orders: in step\n";
    shops.said(world, 0, "done", lines)?;
    let (before, after) = (shops.marks.get(), shops.marks_now()?);
    if before.as_ref() == Some(&after) {
        Ok(())
    } else {
        Err(format!("before the week {before:?}, after it {after}"))
    }
}
