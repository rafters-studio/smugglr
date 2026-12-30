//! The power goes out halfway through a sync: smugglr is killed while the
//! server is silent, at a write it has not made or has made and not said.

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};
use rusqlite::Connection;
use serde_json::{Value, json};

use crate::http_sql::{Power, Server};
use crate::setup::{World, sql_on};
use crate::sync::files_under;
use crate::week_of_selling::{SCHEMA, SHOP, Shop, moved, text, value, waits};

#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Night {
    laptop: Slot<String>,
    /// The file the server serves.
    there: Slot<String>,
    server: Slot<Server>,
    /// The server's shop before the last step.
    before: Slot<Shop>,
}

#[fixture]
pub(crate) fn night() -> Night {
    Night::default()
}

impl Night {
    fn laptop(&self) -> Result<Shop, String> {
        Shop::at(&self.laptop.get().ok_or("no laptop")?)
    }

    fn there(&self) -> Result<Shop, String> {
        Shop::at(&self.there.get().ok_or("no server")?)
    }

    /// Runs `sql` on the laptop, and keeps what the server has.
    fn on_laptop(&self, sql: &str) -> Result<(), String> {
        self.before.set(self.there()?);
        sql_on(&self.laptop.get().ok_or("no laptop")?, sql)
    }

    fn power(&self, power: Power) -> Result<(), String> {
        self.server.get().ok_or("no server")?.set(power);
        Ok(())
    }

    /// Starts a sync, and kills smugglr once the server is silent.
    fn cut(&self, world: &World, power: Power) -> Result<(), String> {
        self.power(power)?;
        let server = self.server.get().ok_or("no server")?;
        cut_once(world, || Ok(server.is_silent()))?;
        self.power(Power::On)
    }
}

/// Starts a sync, and kills smugglr once it is `there`.
fn cut_once(world: &World, there: impl Fn() -> Result<bool, String>) -> Result<(), String> {
    let mut smugglr = Command::new(env!("CARGO_BIN_EXE_smugglr"))
        .arg("sync")
        .arg(world.source.get().ok_or("no laptop")?)
        .arg(world.target.get().ok_or("no server")?)
        .env("XDG_CONFIG_HOME", world.xdg()?)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|err| format!("failed to start smugglr: {err}"))?;
    let started = Instant::now();
    let mut reached = there();
    while reached == Ok(false) && started.elapsed() < Duration::from_secs(60) {
        std::thread::sleep(Duration::from_millis(5));
        reached = there();
    }
    let ended = smugglr.try_wait().map_err(|err| err.to_string())?;
    smugglr.kill().map_err(|err| err.to_string())?;
    let _ = smugglr.wait();
    if let Some(status) = ended {
        return Err(format!("smugglr exited {status} before the power went"));
    }
    if !reached? {
        return Err("smugglr did not get as far as the power cut".to_owned());
    }
    Ok(())
}

/// Fails unless the last sync exited `code` and printed `lines`.
fn said(world: &World, code: i32, lines: &[&str]) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let (printed, want) = (String::from_utf8_lossy(&output.stdout), lines.concat());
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

#[given("a shop on a laptop, and a server with its tables and an artist of its own")]
fn a_shop_and_a_server(world: &World, night: &Night) -> Result<(), String> {
    let bill = "INSERT INTO artist VALUES ('bill', 'Bill Evans');";
    let laptop = world.place("laptop.db", &format!("{SCHEMA} {SHOP} {bill}"))?;
    let ella = "INSERT INTO artist VALUES ('ella', 'Ella Fitzgerald');";
    let there = world.place("there.db", &format!("{SCHEMA} {ella}"))?;
    let (address, server) = Server::start(&there, usize::MAX)?;
    world.source.set(laptop.clone());
    world.target.set(address);
    night.laptop.set(laptop);
    night.there.set(there);
    night.server.set(server);
    Ok(())
}

// The artists go to the server and then to the laptop, before the orders.
#[when("she syncs for the first time, and the power goes out halfway")]
fn the_first_sync_is_cut(world: &World, night: &Night) -> Result<(), String> {
    night.cut(world, Power::SilentAt(1))
}

/// Each has five artists; the laptop has its shop, the server no more.
fn halfway(night: &Night) -> Result<(), String> {
    let (here, there) = (night.laptop()?, night.there()?);
    if here.artist == there.artist
        && (here.artist.len(), here.album.len(), here.orders.len()) == (5, 4, 2)
        && there.album.is_empty()
        && there.orders.is_empty()
    {
        Ok(())
    } else {
        Err(format!("the laptop has {here:#?}, the server {there:#?}"))
    }
}

#[then("each has the other's artists, and nothing that came after them")]
fn each_has_the_artists(night: &Night) -> Result<(), String> {
    halfway(night)
}

#[when("she asks what a sync would do")]
fn she_asks(world: &World) -> Result<(), String> {
    world.sync(&["--dryrun"]).map(|_| ())
}

#[then("it says the rest would move, and nothing has")]
fn the_rest_would_move(world: &World, night: &Night) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let lines = [
        moved("album", [4, 0, 0, 0, 0, 0]).replace(": moved", ": would move"),
        "  artist: in step\n".to_owned(),
        moved("orders", [2, 0, 0, 0, 0, 0]).replace(": moved", ": would move"),
    ];
    if output.status.code() == Some(0) && printed.ends_with(&lines.concat()) {
        halfway(night)
    } else {
        Err(format!("smugglr printed {printed}"))
    }
}

#[when("each deletes the artist only it had before, and she syncs once the power is back")]
fn she_deletes_two(world: &World, night: &Night) -> Result<(), String> {
    night.on_laptop("DELETE FROM artist WHERE id = 'bill'")?;
    let there = night.there.get().ok_or("no server")?;
    sql_on(&there, "DELETE FROM artist WHERE id = 'ella'")?;
    world.sync(&[]).map(|_| ())
}

#[then("both have the whole shop, without those two")]
fn the_whole_shop(world: &World, night: &Night) -> Result<(), String> {
    both_the_same(world, night)?;
    let here = night.laptop()?;
    if (here.artist.len(), here.album.len(), here.orders.len()) == (3, 4, 2) {
        Ok(())
    } else {
        Err(format!("both have {here:#?}"))
    }
}

// The artists are written first, then the orders, then the albums.
#[when(
    "she adds an artist, an album and an order and edits another, and the power goes out halfway through her sync"
)]
fn the_power_goes_out(world: &World, night: &Night) -> Result<(), String> {
    night.on_laptop(
        "INSERT INTO artist VALUES ('miles', 'Miles Davis');
         INSERT INTO album VALUES ('deluxe', 'sade', 'Love Deluxe', 13.5, NULL, NULL, NULL);
         INSERT INTO orders VALUES ('o3', 'alan', 12.0, NULL, NULL);
         UPDATE orders SET note = 'posted' WHERE id = 'o1'",
    )?;
    night.cut(world, Power::SilentAt(1))
}

#[then("the server has the artist, and nothing that came after it")]
fn only_the_artist(night: &Night) -> Result<(), String> {
    let (there, mut want) = (night.there()?, night.before.get().ok_or("no server")?);
    want.artist.clone_from(&night.laptop()?.artist);
    if there == want && value(&there.artist, "miles", 0).is_some() {
        Ok(())
    } else {
        Err(format!("the server has {there:#?}"))
    }
}

#[when(
    "the order is edited on the server too, she deletes the artist, and she syncs once the power is back"
)]
fn the_power_is_back(world: &World, night: &Night) -> Result<(), String> {
    let there = night.there.get().ok_or("no server")?;
    sql_on(&there, "UPDATE orders SET note = 'paid' WHERE id = 'o1'")?;
    night.on_laptop("DELETE FROM artist WHERE id = 'miles'")?;
    world.sync(&[]).map(|_| ())
}

#[then("the artist is gone from both, the album is on both, and it stops and names the order")]
fn it_stops_on_the_order(world: &World, night: &Night) -> Result<(), String> {
    said(
        world,
        4,
        &[
            "smugglr sync: stopped in part\n",
            &moved("album", [1, 0, 0, 0, 0, 0]),
            &moved("artist", [0, 0, 1, 0, 0, 0]),
            "    deleted in target: miles\n",
            &waits("orders", "o1"),
        ],
    )?;
    let (here, there) = (night.laptop()?, night.there()?);
    let kept = night.before.get().ok_or("no server")?.orders;
    if here.artist == there.artist
        && here.artist.len() == 3
        && here.album == there.album
        && here.album.len() == 5
        && there.orders == kept
        && value(&here.orders, "o1", 4) == Some(text("posted"))
    {
        Ok(())
    } else {
        Err(format!("the laptop has {here:#?}, the server {there:#?}"))
    }
}

#[when("she syncs, and the laptop's copies stay")]
fn the_laptops_stay(world: &World, night: &Night) -> Result<(), String> {
    night.on_laptop("")?;
    world.sync(&["--sync-mode", "source"]).map(|_| ())
}

#[then("both have the laptop's shop, and nothing of the runs is left")]
fn both_the_same(world: &World, night: &Night) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let (here, there) = (night.laptop()?, night.there()?);
    if output.status.code() != Some(0) || here != there || there == night.before.get().ok_or("")? {
        return Err(format!(
            "smugglr exited {:?}; the laptop has {here:#?}, the server {there:#?}",
            output.status.code()
        ));
    }
    let files = files_under(&world.config()?)?;
    for (path, bytes) in &files {
        // Its journal, or a word only the record holds.
        let held = String::from_utf8_lossy(bytes);
        let words = ["to_target", "moved", "status", "deleted"];
        if path.ends_with("smugglr.sync") || words.iter().any(|word| held.contains(word)) {
            return Err(format!("{path} is left, holding {held}"));
        }
    }
    if files.is_empty() {
        return Err("smugglr kept no memory".to_owned());
    }
    Ok(())
}

#[when(
    "she adds an artist and an order, and the power goes out before the server says it has the artist"
)]
fn the_power_goes_again(world: &World, night: &Night) -> Result<(), String> {
    night.on_laptop(
        "INSERT INTO artist VALUES ('miles', 'Miles Davis');
         INSERT INTO orders VALUES ('o4', 'edsger', 9.0, NULL, NULL)",
    )?;
    night.cut(world, Power::SilentAfter(1))
}

#[when("she syncs only the albums, then deletes the artist and syncs the rest")]
fn she_syncs_only_albums(world: &World, night: &Night) -> Result<(), String> {
    world.sync(&["--table", "album"])?;
    said(world, 0, &["smugglr sync: done\n", "  album: in step\n"])?;
    night.on_laptop("DELETE FROM artist WHERE id = 'miles'")?;
    world.sync(&[]).map(|_| ())
}

#[then("the artist is gone from both, and the order is on both")]
fn the_order_is_on_both(world: &World, night: &Night) -> Result<(), String> {
    said(
        world,
        0,
        &[
            "smugglr sync: done\n",
            "  album: in step\n",
            &moved("artist", [0, 0, 1, 0, 0, 0]),
            "    deleted in target: miles\n",
            &moved("orders", [1, 0, 0, 0, 0, 0]),
        ],
    )?;
    let (here, there) = (night.laptop()?, night.there()?);
    if here == there && here.artist.len() == 3 && value(&there.orders, "o4", 0).is_some() {
        Ok(())
    } else {
        Err(format!("the laptop has {here:#?}, the server {there:#?}"))
    }
}

#[when("she adds an artist and an album, and the server drops the connection halfway")]
fn the_server_drops(world: &World, night: &Night) -> Result<(), String> {
    night.on_laptop(
        "INSERT INTO artist VALUES ('joni', 'Joni Mitchell');
         INSERT INTO album VALUES ('blue', 'joni', 'Blue', 14.5, NULL, NULL, NULL)",
    )?;
    night.power(Power::ClosesAfter(1))?;
    world.sync(&["--json"]).map(|_| ())
}

#[then("smugglr exits 4 and names the artist it wrote")]
fn it_names_what_it_wrote(world: &World, night: &Night) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let mut record: Value = serde_json::from_slice(&output.stdout)
        .map_err(|err| format!("no record ({err}): {output:?}"))?;
    let why = record["tables"]["artist"]["why"].take();
    let want = json!({
        "status": "stopped", "first_sync": false, "deletes_seen": true, "ignored": [],
        "tables": {"artist": {"status": "stopped", "rows": ["joni"], "why": null}},
    });
    let says = why.as_str().is_some_and(|why| {
        why.starts_with("smugglr wrote these rows and then stopped: ")
            && why.contains("run smugglr sync again")
    });
    let there = value(&night.there()?.artist, "joni", 0).is_some();
    if output.status.code() == Some(4) && record == want && says && there {
        Ok(())
    } else {
        Err(format!(
            "smugglr exited {:?}, saying {record:#} and {why}",
            output.status.code()
        ))
    }
}

#[when("she syncs while the server does not answer")]
fn the_server_is_gone(world: &World, night: &Night) -> Result<(), String> {
    night.power(Power::ClosesAfter(0))?;
    night.on_laptop("")?;
    world.sync(&[]).map(|_| ())
}

#[then("smugglr exits 3, and the server has what it had")]
fn it_exits_3(world: &World, night: &Night) -> Result<(), String> {
    said(world, 3, &[])?;
    let output = world.output.get().ok_or("smugglr was not run")?;
    let address = world.target.get().ok_or("no server")?;
    let told = String::from_utf8_lossy(&output.stderr).contains(&address);
    if told && Some(night.there()?) == night.before.get() {
        Ok(())
    } else {
        Err(format!("smugglr said {output:?}"))
    }
}

#[when("the server answers again, and she syncs")]
fn the_server_is_back(world: &World, night: &Night) -> Result<(), String> {
    night.power(Power::On)?;
    world.sync(&[]).map(|_| ())
}

/// The laptop's file is held by another program, so smugglr waits at its
/// write there, whose journal line it has made.
#[when("an artist is added on the server, and the power goes out as smugglr writes to the laptop")]
fn cut_at_the_laptop(world: &World, night: &Night) -> Result<(), String> {
    let there = night.there.get().ok_or("no server")?;
    sql_on(
        &there,
        "INSERT INTO artist VALUES ('ella', 'Ella Fitzgerald')",
    )?;
    let held = Connection::open(night.laptop.get().ok_or("no laptop")?);
    let held = held.map_err(|err| err.to_string())?;
    held.execute_batch("BEGIN IMMEDIATE")
        .map_err(|err| err.to_string())?;
    let config = world.config()?;
    cut_once(world, || {
        Ok(files_under(&config)?
            .iter()
            .any(|(path, bytes)| path.ends_with("smugglr.sync") && !bytes.is_empty()))
    })
}

#[then("the laptop has nothing of it")]
fn not_on_the_laptop(night: &Night) -> Result<(), String> {
    has_ella(&night.laptop()?, false)
}

fn has_ella(shop: &Shop, has: bool) -> Result<(), String> {
    if value(&shop.artist, "ella", 0).is_some() == has {
        Ok(())
    } else {
        Err(format!("the artists are {:?}", shop.artist))
    }
}

#[then("the artist is on both")]
fn on_both(night: &Night) -> Result<(), String> {
    has_ella(&night.laptop()?, true)?;
    has_ella(&night.there()?, true)
}

#[when("she deletes the artist, and the power goes out before the server does")]
fn a_delete_is_cut(world: &World, night: &Night) -> Result<(), String> {
    night.on_laptop("DELETE FROM artist WHERE id = 'ella'")?;
    night.cut(world, Power::SilentAt(0))
}

#[then("the server has the artist still")]
fn still_there(night: &Night) -> Result<(), String> {
    has_ella(&night.there()?, true)
}
