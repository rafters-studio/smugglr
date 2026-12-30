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

const SCHEMA: &str = include_str!("../../../../examples/libsql/schema.sql");
const SHOP: &str = include_str!("../../../../examples/libsql/shop.sql");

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
    /// Both shops before an artist is deleted.
    before: Slot<Shop>,
}

#[fixture]
pub(crate) fn shops() -> Shops {
    Shops::default()
}

/// Every row of a shop, each value as its type and what it holds.
#[derive(Debug, Clone, PartialEq)]
struct Shop {
    artist: Vec<Vec<String>>,
    album: Vec<Vec<String>>,
    orders: Vec<Vec<String>>,
}

impl Shop {
    fn at(path: &str) -> Result<Self, String> {
        let rows = |table| rows_of(path, &format!("SELECT * FROM {table} ORDER BY id"));
        Ok(Self {
            artist: rows("artist")?,
            album: rows("album")?,
            orders: rows("orders")?,
        })
    }
}

fn text(value: &str) -> String {
    format!("Text({value:?})")
}

impl Shops {
    fn laptop(&self) -> Result<String, String> {
        self.laptop.get().ok_or_else(|| "no laptop".to_owned())
    }

    fn there(&self) -> Result<String, String> {
        self.there.get().ok_or_else(|| "no other shop".to_owned())
    }

    /// The shop, held value for value by both sides.
    fn both(&self) -> Result<Shop, String> {
        let (here, there) = (Shop::at(&self.laptop()?)?, Shop::at(&self.there()?)?);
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

    fn price(path: &str, album: &str) -> Result<String, String> {
        rows_of(
            path,
            &format!("SELECT price FROM album WHERE id = '{album}'"),
        )?
        .concat()
        .pop()
        .ok_or_else(|| format!("{path} has no {album}"))
    }
}

/// The line of a table that moved rows: to the target and the source,
/// deleted in each, overwritten in each.
fn moved(table: &str, counts: [usize; 6]) -> String {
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
fn waits(table: &str, row: &str) -> String {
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
        "  weight: 9 rows, 328 B in 3 tables\n---\n",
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

#[when("she adds an album on the laptop, and there an album is added and an order edited")]
fn a_day_of_changes(shops: &Shops) -> Result<(), String> {
    sql_on(
        &shops.laptop()?,
        "INSERT INTO album VALUES ('vespertine', 'bjork', 'Vespertine', 21.99, NULL, NULL)",
    )?;
    // A barcode no JSON number holds.
    sql_on(
        &shops.there()?,
        "INSERT INTO album VALUES ('deluxe', 'sade', 'Love Deluxe', 13.5, NULL, 9007199254740993);
         UPDATE orders SET note = 'gift wrap, s''il vous plaît' WHERE id = 'o1'",
    )
}

#[then("both have all three")]
fn both_have_all_three(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = [
        moved("album", [1, 1, 0, 0, 0, 0]),
        "  artist: in step\n".to_owned(),
        moved("orders", [0, 1, 0, 0, 0, 0]),
    ];
    shops.said(world, 0, "done", &lines.concat())?;
    let shop = shops.both()?;
    let barcode = |id: &str| {
        let album = shop.album.iter().find(|album| album[0] == text(id));
        album.map(|album| album[5].clone())
    };
    let note = shop.orders[0].last();
    if barcode("vespertine") == Some("Null".to_owned())
        && barcode("deluxe") == Some("Integer(9007199254740993)".to_owned())
        && note == Some(&text("gift wrap, s'il vous plaît"))
    {
        Ok(())
    } else {
        Err(format!("both have {shop:#?}"))
    }
}

#[when("both sides change one price, and an order edited there is deleted on the laptop")]
fn both_change_a_row(shops: &Shops) -> Result<(), String> {
    sql_on(
        &shops.laptop()?,
        "UPDATE album SET price = 14.99 WHERE id = 'post'; DELETE FROM orders WHERE id = 'o2'",
    )?;
    sql_on(
        &shops.there()?,
        "UPDATE album SET price = 15.49 WHERE id = 'post';
         UPDATE orders SET note = 'paid' WHERE id = 'o2'",
    )
}

/// Each side still has its price, and only the other the order.
fn both_wait(shops: &Shops) -> Result<(), String> {
    let (laptop, there) = (shops.laptop()?, shops.there()?);
    let prices = [
        Shops::price(&laptop, "post")?,
        Shops::price(&there, "post")?,
    ];
    let order = "SELECT note FROM orders WHERE id = 'o2'";
    let orders = [rows_of(&laptop, order)?, rows_of(&there, order)?];
    if prices == ["Real(14.99)", "Real(15.49)"] && orders == [vec![], vec![vec![text("paid")]]] {
        Ok(())
    } else {
        Err(format!("the prices are {prices:?}, the orders {orders:?}"))
    }
}

#[then(
    "it stops and names the album and the order, says how to choose, and each side keeps its own"
)]
fn it_stops(world: &World, shops: &Shops) -> Result<(), String> {
    let (album, order) = (waits("album", "post"), waits("orders", "o2"));
    let lines = format!("{album}  artist: in step\n{order}");
    shops.said(world, 3, "stopped", &lines)?;
    both_wait(shops)
}

#[when("she adds an artist on the laptop before she has chosen")]
fn she_adds_an_artist(shops: &Shops) -> Result<(), String> {
    sql_on(
        &shops.laptop()?,
        "INSERT INTO artist VALUES ('miles', 'Miles Davis')",
    )
}

#[then("both have the artist, and the album and the order still wait")]
fn the_artist_crosses(world: &World, shops: &Shops) -> Result<(), String> {
    let (album, order) = (waits("album", "post"), waits("orders", "o2"));
    let lines = format!("{album}{}{order}", moved("artist", [1, 0, 0, 0, 0, 0]));
    shops.said(world, 4, "stopped in part", &lines)?;
    let (here, there) = (Shop::at(&shops.laptop()?)?, Shop::at(&shops.there()?)?);
    if here.artist.len() != 4 || here.artist != there.artist {
        return Err(format!("there the artists are {:?}", there.artist));
    }
    both_wait(shops)
}

/// Both have the album at `price`.
fn both_have_the_price(shops: &Shops, album: &str, price: &str) -> Result<Shop, String> {
    let shop = shops.both()?;
    let held = Shops::price(&shops.laptop()?, album)?;
    if held == price {
        Ok(shop)
    } else {
        Err(format!("both have {album} at {held}"))
    }
}

#[then("both have the laptop's price and not the order, and it names what it replaced there")]
fn the_laptops_copies(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = [
        moved("album", [1, 0, 0, 0, 1, 0]),
        "    overwritten in target: post\n  artist: in step\n".to_owned(),
        moved("orders", [0, 0, 0, 0, 1, 0]),
        "    overwritten in target: o2\n".to_owned(),
    ];
    shops.said(world, 0, "done", &lines.concat())?;
    let orders = both_have_the_price(shops, "post", "Real(14.99)")?.orders;
    if orders.len() == 1 && orders[0][0] == text("o1") {
        Ok(())
    } else {
        Err(format!("both have the orders {orders:?}"))
    }
}

/// The album with a cover and the largest barcode: its whole row travels
/// back.
#[when("both sides change another price")]
fn both_change_another_price(shops: &Shops) -> Result<(), String> {
    let price = |price| format!("UPDATE album SET price = {price} WHERE id = 'homogenic'");
    sql_on(&shops.laptop()?, &price("18.99"))?;
    sql_on(&shops.there()?, &price("16.49"))
}

#[then("both have the other price, and it names what it replaced on the laptop")]
fn the_other_price(world: &World, shops: &Shops) -> Result<(), String> {
    let lines = [
        moved("album", [0, 1, 0, 0, 0, 1]),
        "    overwritten in source: homogenic\n  artist: in step\n  orders: in step\n".to_owned(),
    ];
    shops.said(world, 0, "done", &lines.concat())?;
    both_have_the_price(shops, "homogenic", "Real(16.49)").map(|_| ())
}

#[when("she deletes an artist on the laptop")]
fn she_deletes_an_artist(shops: &Shops) -> Result<(), String> {
    shops.before.set(shops.both()?);
    let sql = "PRAGMA foreign_keys = ON; DELETE FROM artist WHERE id = 'bjork'";
    sql_on(&shops.laptop()?, sql)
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
    let mut want = shops.before.get().ok_or("no shop before")?;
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
