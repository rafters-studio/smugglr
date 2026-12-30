//! A script runs `smugglr sync --json` and reads what it says. A program
//! makes each of its syncs too, through the Rust crates, on a copy of the
//! same shops: the record is the same, word for word.

use std::fmt::Write as _;
use std::io::Read;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};
use serde_json::{Value, json};
use smugglr::{Options, sync};
use smugglr_core::plan::SyncMode;

use crate::setup::{World, rows_of, sql_on};
use crate::week_of_selling::{SCHEMA, SHOP};

/// A table whose database hands out its keys.
const VISITS: &str = "CREATE TABLE visits (id INTEGER PRIMARY KEY, name TEXT);";

const TABLES: [&str; 4] = ["album", "artist", "orders", "visits"];

/// What the script's last lines did, and its shops before them.
#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Script {
    /// Each line's exit code, what it printed and what it said beside.
    ran: Slot<Vec<(Option<i32>, String, String)>>,
    before: Slot<String>,
    /// The records of a watch, each with the seconds since it began.
    watched: Slot<Vec<(f64, Value)>>,
}

#[fixture]
pub(crate) fn script() -> Script {
    Script::default()
}

/// The path of the shop `name` of `who`, the script or the program.
fn shop(world: &World, who: &str, name: &str) -> Result<String, String> {
    let folder = world.folder()?.join(who);
    std::fs::create_dir_all(&folder).map_err(|err| err.to_string())?;
    Ok(folder.join(name).display().to_string())
}

/// Runs `sql` on the shop `name`, the script's and the program's.
fn on(world: &World, name: &str, sql: &str) -> Result<(), String> {
    sql_on(&shop(world, "script", name)?, sql)?;
    sql_on(&shop(world, "program", name)?, sql)
}

/// Every row of the script's two shops, and of the program's.
fn shops(world: &World) -> Result<[String; 2], String> {
    let held = |who| -> Result<String, String> {
        let mut held = String::new();
        for name in ["one.db", "two.db"] {
            let path = shop(world, who, name)?;
            for table in TABLES {
                let rows = rows_of(&path, &format!("SELECT * FROM {table} ORDER BY id"))?;
                let _ = writeln!(held, "{name} {table} {rows:?}");
            }
        }
        Ok(held)
    };
    Ok([held("script")?, held("program")?])
}

fn smugglr(world: &World, args: &[&str]) -> Result<Child, String> {
    Command::new(env!("CARGO_BIN_EXE_smugglr"))
        .args(args)
        .env("XDG_CONFIG_HOME", world.xdg()?)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("failed to start smugglr: {err}"))
}

/// What `child` printed, once it ends; one that goes on is stopped.
fn ended(mut child: Child) -> Result<Output, String> {
    let started = Instant::now();
    while child.try_wait().map_err(|err| err.to_string())?.is_none() {
        if started.elapsed() > Duration::from_secs(60) {
            child.kill().map_err(|err| err.to_string())?;
            return Err("smugglr was still running after 60 seconds".to_owned());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.wait_with_output().map_err(|err| err.to_string())
}

/// Runs each of `lines`, keeping what it did.
fn run(world: &World, script: &Script, lines: &[Vec<&str>]) -> Result<(), String> {
    let mut ran = Vec::new();
    for line in lines {
        let output = ended(smugglr(world, line)?)?;
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        ran.push((
            output.status.code(),
            text(&output.stdout),
            text(&output.stderr),
        ));
    }
    script.ran.set(ran);
    Ok(())
}

/// The program's options, its memory in a directory of its own.
fn options(world: &World) -> Result<Options, String> {
    Ok(Options {
        config_dir: Some(world.folder()?.join("program-config")),
        ..Options::default()
    })
}

/// Syncs the script's shops with `flags`, and the program's with `options`,
/// and fails unless both give one record.
fn both_sync(
    world: &World,
    script: &Script,
    flags: &[&str],
    options: &Options,
) -> Result<(), String> {
    script.before.set(shops(world)?[0].clone());
    let path = |who, name| shop(world, who, name);
    let (one, two) = (path("script", "one.db")?, path("script", "two.db")?);
    let mut line = vec!["sync", &one, &two, "--json"];
    line.extend_from_slice(flags);
    run(world, script, &[line])?;
    let open = |name| -> Result<_, String> {
        smugglr_place::open(&path("program", name)?).map_err(|err| err.to_string())
    };
    let (mut one, mut two) = (open("one.db")?, open("two.db")?);
    let record = sync(one.as_mut(), two.as_mut(), options).map_err(|err| err.to_string())?;
    // Only the names of their folders differ.
    let printed = script.ran.get().unwrap_or_default()[0].1.clone();
    let program = record.json().replace("program", "script");
    if printed.trim_end() != program {
        return Err(format!(
            "the script reads {printed}, the program gets {program}"
        ));
    }
    let [scripts, programs] = shops(world)?;
    if scripts == programs {
        Ok(())
    } else {
        Err(format!("the script has {scripts}, the program {programs}"))
    }
}

/// The record of the script's last sync, which exited `code`.
fn read(script: &Script, code: i32) -> Result<Value, String> {
    match script.ran.get().unwrap_or_default().as_slice() {
        [(Some(exit), printed, _)] if *exit == code => {
            serde_json::from_str(printed).map_err(|err| format!("no record ({err}): {printed}"))
        }
        ran => Err(format!("smugglr did not exit {code}: {ran:?}")),
    }
}

/// Fails unless the script's last sync exited `code` and its record is
/// `want`: these fields, and no other.
fn reads(script: &Script, code: i32, want: &Value) -> Result<(), String> {
    let record = read(script, code)?;
    if record == *want {
        Ok(())
    } else {
        Err(format!("the record is {record:#}, not {want:#}"))
    }
}

fn nothing_moved(world: &World, script: &Script) -> Result<(), String> {
    let now = &shops(world)?[0];
    if script.before.get().as_ref() == Some(now) {
        Ok(())
    } else {
        Err(format!("the shops became {now}"))
    }
}

/// A table that moved, or would, `to_target` and `to_source` rows, naming
/// no key.
fn rows(status: &str, to_target: usize, to_source: usize) -> Value {
    json!({
        "status": status, "to_target": to_target, "to_source": to_source,
        "deleted_in_target": [], "deleted_in_source": [],
        "overwritten_in_target": [], "overwritten_in_source": [],
    })
}

#[given("a script with a shop and an empty one, and a program with the same two")]
fn a_script(world: &World) -> Result<(), String> {
    let visit = "INSERT INTO visits VALUES (1, 'ada');";
    on(
        world,
        "one.db",
        &format!("{SCHEMA} {VISITS} {SHOP} {visit}"),
    )?;
    on(world, "two.db", &format!("{SCHEMA} {VISITS}"))
}

/// The record of the first sync, whose tables each `status`.
fn first(run: &str, status: &str) -> Value {
    json!({
        "status": run, "first_sync": true, "deletes_seen": false,
        "weight": {"rows": 10, "bytes": 375, "tables": 4},
        "tables": {
            "album": rows(status, 4, 0), "artist": rows(status, 3, 0),
            "orders": rows(status, 2, 0), "visits": rows(status, 1, 0),
        },
        "ignored": [], "self_keyed": ["visits"],
    })
}

#[when("the script asks what a sync would do")]
fn it_asks(world: &World, script: &Script) -> Result<(), String> {
    let options = Options {
        dryrun: true,
        ..options(world)?
    };
    both_sync(world, script, &["--dryrun"], &options)
}

#[then("it reads a preview of each table, and nothing has moved")]
fn it_reads_a_preview(world: &World, script: &Script) -> Result<(), String> {
    reads(script, 0, &first("preview", "would move"))?;
    nothing_moved(world, script)
}

#[when("it syncs")]
fn it_syncs(world: &World, script: &Script) -> Result<(), String> {
    both_sync(world, script, &[], &options(world)?)
}

// Still a first sync: the preview before it left nothing in memory.
#[then("it reads what moved, and that visits hands out its own keys")]
fn it_reads_what_moved(script: &Script) -> Result<(), String> {
    reads(script, 0, &first("done", "moved"))
}

/// The record of a later sync, with `tables`.
fn later(run: &str, tables: &Value, self_keyed: bool) -> Value {
    let mut record = json!({
        "status": run, "first_sync": false, "deletes_seen": true, "tables": tables, "ignored": [],
    });
    if self_keyed {
        record["self_keyed"] = json!(["visits"]);
    }
    record
}

#[when("it syncs only the albums and the artists, and an order waits too")]
fn it_syncs_two_tables(world: &World, script: &Script) -> Result<(), String> {
    on(
        world,
        "one.db",
        "INSERT INTO artist VALUES ('miles', 'Miles Davis');
         INSERT INTO orders VALUES ('o3', 'alan', 12.0, NULL, NULL);",
    )?;
    let album = "INSERT INTO album VALUES ('deluxe', 'sade', 'Love Deluxe', 13.5, NULL, 1, NULL)";
    on(world, "two.db", album)?;
    let options = Options {
        tables: vec!["album".to_owned(), "artist".to_owned()],
        ..options(world)?
    };
    let flags = ["--table", "album", "--table", "artist"];
    both_sync(world, script, &flags, &options)
}

/// The ids in `table` of the script's second shop.
fn ids(world: &World, table: &str) -> Result<Vec<String>, String> {
    let rows = rows_of(
        &shop(world, "script", "two.db")?,
        &format!("SELECT id FROM {table} ORDER BY id"),
    )?;
    Ok(rows.concat())
}

#[then("it reads of those two and no other, and the order has not moved")]
fn it_reads_of_two(world: &World, script: &Script) -> Result<(), String> {
    let tables = json!({"album": rows("moved", 0, 1), "artist": rows("moved", 1, 0)});
    reads(script, 0, &later("done", &tables, false))?;
    let orders = ids(world, "orders")?;
    if orders == ["Text(\"o1\")", "Text(\"o2\")"] {
        Ok(())
    } else {
        Err(format!("the second shop has the orders {orders:?}"))
    }
}

/// Two tables that stopped on rows both shops changed.
fn stopped() -> [Value; 2] {
    let price = "These rows changed in both places since the last sync. smugglr stops rather than \
         choose. Rerun with --sync-mode source or target to keep one place's copy, or name a \
         steering column and use --sync-mode last.";
    let visit = "Both places handed out these keys to different rows: the table's database hands \
         out its own keys (INTEGER PRIMARY KEY). smugglr stops rather than choose, and does no \
         re-sequencing. A random, unique key, such as UUIDv7, lets two writers sync.";
    [
        json!({"status": "stopped", "rows": ["post"], "why": price}),
        json!({"status": "stopped", "rows": ["2"], "why": visit}),
    ]
}

#[when("both shops change one price and give one visit number to two people, and it syncs")]
fn both_change(world: &World, script: &Script) -> Result<(), String> {
    for (name, price, visitor) in [("one.db", "14.99", "grace"), ("two.db", "15.49", "linus")] {
        let sql = format!(
            "UPDATE album SET price = {price} WHERE id = 'post';
             INSERT INTO visits (name) VALUES ('{visitor}')"
        );
        on(world, name, &sql)?;
    }
    // What a run is, said or not.
    both_sync(world, script, &["--sync-type", "direct"], &options(world)?)
}

#[then("it reads that the order moved, and which rows of the other two stopped it, and why")]
fn it_reads_what_stopped(world: &World, script: &Script) -> Result<(), String> {
    let [album, visits] = stopped();
    let tables = json!({
        "album": album, "artist": {"status": "in step"},
        "orders": rows("moved", 1, 0), "visits": visits,
    });
    reads(script, 4, &later("stopped in part", &tables, true))?;
    if ids(world, "orders")?.len() == 3 {
        Ok(())
    } else {
        Err("the order did not move".to_owned())
    }
}

#[when("it syncs again")]
fn it_syncs_again(world: &World, script: &Script) -> Result<(), String> {
    both_sync(world, script, &[], &options(world)?)
}

#[then("it reads that it stopped, and nothing moved")]
fn it_reads_that_it_stopped(world: &World, script: &Script) -> Result<(), String> {
    let [album, visits] = stopped();
    let tables = json!({
        "album": album, "artist": {"status": "in step"},
        "orders": {"status": "in step"}, "visits": visits,
    });
    reads(script, 3, &later("stopped", &tables, true))?;
    nothing_moved(world, script)
}

#[when("an order is deleted, and it syncs and says the second shop's copies stay")]
fn it_keeps_the_second(world: &World, script: &Script) -> Result<(), String> {
    on(world, "one.db", "DELETE FROM orders WHERE id = 'o3'")?;
    let options = Options {
        sync_mode: SyncMode::Target,
        ..options(world)?
    };
    both_sync(world, script, &["--sync-mode", "target"], &options)
}

#[then("it reads the order deleted and the rows replaced, by key")]
fn it_reads_the_keys(script: &Script) -> Result<(), String> {
    let (mut album, mut orders, mut visits) = (
        rows("moved", 0, 1),
        rows("moved", 0, 0),
        rows("moved", 0, 1),
    );
    album["overwritten_in_source"] = json!(["post"]);
    orders["deleted_in_target"] = json!(["o3"]);
    visits["overwritten_in_source"] = json!(["2"]);
    let tables = json!({
        "album": album, "artist": {"status": "in step"}, "orders": orders, "visits": visits,
    });
    reads(script, 0, &later("done", &tables, true))
}

/// Memory of its own makes the next sync a first one.
#[when("a first sync is more than its config lets cross")]
fn too_much(world: &World, script: &Script) -> Result<(), String> {
    on(world, "one.db", "INSERT INTO visits VALUES (3, 'alan')")?;
    let config = world.config()?;
    let kept = world.folder()?.join("kept");
    std::fs::rename(&config, &kept).map_err(|err| err.to_string())?;
    crate::cli::config(world, "max_wire = \"5 B\"\n")?;
    let options = Options {
        config_dir: Some(world.folder()?.join("program-first")),
        max_wire: Some(5),
        ..Options::default()
    };
    let synced = both_sync(world, script, &[], &options);
    std::fs::remove_dir_all(&config).map_err(|err| err.to_string())?;
    std::fs::rename(&kept, &config).map_err(|err| err.to_string())?;
    synced
}

#[then("it reads that it is too much, and nothing has moved")]
fn it_reads_too_much(world: &World, script: &Script) -> Result<(), String> {
    let mut record = read(script, 5)?;
    let why = record["why"].take();
    let why = why.as_str().unwrap_or_default();
    if !why.contains("smugglr stash") || !why.contains("smugglr retrieve") {
        return Err(format!("the why is {why:?}"));
    }
    let want = json!({
        "status": "too much", "first_sync": true, "deletes_seen": false, "why": null,
        "weight": {"rows": 1, "bytes": 7, "tables": 1}, "tables": {}, "ignored": [],
    });
    if record != want {
        return Err(format!("the record is {record:#}, not {want:#}"));
    }
    nothing_moved(world, script)
}

/// Lines smugglr cannot run, and what it says of each.
const WRONG: [(&[&str], &str); 5] = [
    (
        &["sync", "ONE", "postgres://db.example.com/shop"],
        "smugglr keeps SQLite in step with SQLite.",
    ),
    (
        &["sync", "ONE", "TWO", "--ignore", "visits"],
        "unknown flag --ignore",
    ),
    (&["sync", "ONE", "TWO", "--watch", "0"], "--watch 0"),
    (
        &[
            "sync",
            "ONE",
            "TWO",
            "--sync-type",
            "multi",
            "--sync-mode",
            "source",
        ],
        "multi takes stop and last",
    ),
    (
        &[
            "sync",
            "ONE",
            "--sync-type",
            "mesh",
            "--sync-mode",
            "target",
        ],
        "mesh takes stop and last",
    ),
];

#[when("it gives smugglr lines it cannot run")]
fn lines_it_cannot_run(world: &World, script: &Script) -> Result<(), String> {
    script.before.set(shops(world)?[0].clone());
    let (one, two) = (
        shop(world, "script", "one.db")?,
        shop(world, "script", "two.db")?,
    );
    let lines = WRONG.map(|(line, _)| {
        line.iter()
            .map(|word| match *word {
                "ONE" => one.as_str(),
                "TWO" => two.as_str(),
                word => word,
            })
            .collect()
    });
    run(world, script, &lines)
}

#[then("each exits 2 and says why, with no record")]
fn each_exits_2(world: &World, script: &Script) -> Result<(), String> {
    let ran = script.ran.get().ok_or("smugglr was not run")?;
    for ((line, why), (exit, printed, said)) in WRONG.iter().zip(&ran) {
        let first = said.lines().next().unwrap_or_default();
        if *exit != Some(2) || !printed.is_empty() || !first.contains(why) {
            return Err(format!(
                "{line:?} exited {exit:?}, printing {printed:?} and saying {first:?}"
            ));
        }
    }
    nothing_moved(world, script)
}

#[when("the second shop cannot be reached")]
fn it_cannot_be_reached(world: &World, script: &Script) -> Result<(), String> {
    // A port just let go: a connection to it is refused at once.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map_err(|err| err.to_string())?
        .port();
    let address = format!("http://127.0.0.1:{port}/sql");
    world.target.set(address.clone());
    let one = shop(world, "script", "one.db")?;
    run(world, script, &[vec!["sync", &one, &address, "--json"]])
}

#[then("smugglr exits 3 and says so, with no record, and the program gets an error")]
fn it_says_so(world: &World, script: &Script) -> Result<(), String> {
    let address = world.target.get().ok_or("no address")?;
    let ran = script.ran.get().unwrap_or_default();
    let [(Some(3), printed, said)] = ran.as_slice() else {
        return Err(format!("smugglr did not exit 3: {ran:?}"));
    };
    if !printed.is_empty() || !said.contains(&address) {
        return Err(format!("smugglr printed {printed:?}, saying {said:?}"));
    }
    let open = |address: &str| smugglr_place::open(address).map_err(|err| err.to_string());
    let (mut one, mut two) = (open(&shop(world, "program", "one.db")?)?, open(&address)?);
    match sync(one.as_mut(), two.as_mut(), &options(world)?) {
        Err(smugglr::Error::Place(_)) => Ok(()),
        other => Err(format!("the program got {other:?}")),
    }
}

/// How long the script lets a watch go on for what it waits for.
const PATIENCE: Duration = Duration::from_secs(60);

#[when("it leaves smugglr to watch every second, and an album comes in meanwhile")]
fn it_watches(world: &World, script: &Script) -> Result<(), String> {
    let (one, two) = (
        shop(world, "script", "one.db")?,
        shop(world, "script", "two.db")?,
    );
    let mut child = smugglr(world, &["sync", &one, &two, "--json", "--watch", "1"])?;
    let mut stdout = child.stdout.take().ok_or("no stdout")?;
    let (send, records) = std::sync::mpsc::channel();
    let started = Instant::now();
    std::thread::spawn(move || {
        // Each record as it is printed, whole.
        let (mut held, mut bytes) = (Vec::new(), [0; 4096]);
        while let Ok(n @ 1..) = stdout.read(&mut bytes) {
            held.extend_from_slice(&bytes[..n]);
            let mut read = serde_json::Deserializer::from_slice(&held).into_iter::<Value>();
            let mut end = 0;
            while let Some(Ok(record)) = read.next() {
                end = read.byte_offset();
                let _ = send.send((started.elapsed().as_secs_f64(), record));
            }
            held.drain(..end);
        }
    });
    let mut watched = Vec::new();
    let mut failed = None;
    // Two runs in step, then the album comes in, and three runs more.
    while watched.len() < 5 {
        match records.recv_timeout(PATIENCE.saturating_sub(started.elapsed())) {
            Ok(record) => watched.push(record),
            Err(err) => {
                failed = Some(format!("after {watched:?}: {err}"));
                break;
            }
        }
        if watched.len() == 2 {
            sql_on(
                &one,
                "INSERT INTO album VALUES ('stronger', 'sade', 'Stronger', 15.0, NULL, NULL, NULL)",
            )?;
        }
    }
    child.kill().map_err(|err| err.to_string())?;
    let _ = child.wait();
    script.watched.set(watched);
    failed.map_or(Ok(()), Err)
}

#[then("it reads one record a run, and the album in one of them")]
fn it_reads_each_run(world: &World, script: &Script) -> Result<(), String> {
    let watched = script.watched.get().ok_or("nothing was watched")?;
    // A run that has nothing to do takes no time, so each comes a second
    // after the one before; two of one run would come together.
    let apart = watched.windows(2).all(|two| two[1].0 - two[0].0 > 0.5);
    let done = watched.iter().all(|(_, record)| record["status"] == "done");
    let carried = watched
        .iter()
        .filter(|(_, record)| record["tables"]["album"] == rows("moved", 1, 0))
        .count();
    let there = ids(world, "album")?.contains(&"Text(\"stronger\")".to_owned());
    if apart && done && carried == 1 && there {
        Ok(())
    } else {
        Err(format!("the script read {watched:#?}"))
    }
}
