//! Her notes on a laptop, a phone and a tablet that are never on at the same
//! time: each leaves a blob in a folder, as an app keeps them in a bucket, and
//! takes what the others left. A device is a file, or an HTTP-SQL service.
//!
//! What smugglr prints is compared whole at each take.

use std::collections::BTreeMap;
use std::process::Output;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};
use serde_json::{Value as Json, json};

use crate::cli::config;
use crate::http_sql::service;
use crate::setup::{World, rows_of, sql_on};
use crate::week_of_selling::moved;

const TABLES: &str =
    "CREATE TABLE note (id TEXT PRIMARY KEY, body TEXT, changed_at TEXT, photo BLOB);
    CREATE TABLE line (list TEXT, at INTEGER, item TEXT, PRIMARY KEY (list, at));";
const NOTES: &str = "INSERT INTO note VALUES ('milk', 'Buy milk', '2026-10-01', x'00ff'),
        ('rain', 'It''s raining', '2026-10-02', NULL), ('nina', 'Call Nina', '2026-10-03', x'');
    INSERT INTO line VALUES ('shop', 1, 'bread'), ('shop', 2, 'eggs');";

/// The key every device holds, as 64 hex digits, and one none of them holds.
const KEY: &str = "0707070707070707070707070707070707070707070707070707070707070707";
const ANOTHER: &str = "0808080808080808080808080808080808080808080808080808080808080808";

const ALL: [&str; 3] = ["laptop", "phone", "tablet"];

/// The devices, the blobs they left, and what the last step's takes answered.
#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Together {
    /// Each device's address, by name. Its file is `<name>.db`.
    places: Slot<BTreeMap<String, String>>,
    /// Each blob's file and the devices it is for, by the name a step gives it.
    blobs: Slot<BTreeMap<String, (String, Vec<String>)>>,
    /// What each device held before the last step.
    before: Slot<BTreeMap<String, String>>,
    /// What each take of the last step answered, and the devices that still
    /// need its blob, as smugglr says it.
    answers: Slot<Vec<(Output, String)>>,
    /// The hash of a change that was dropped.
    hash: Slot<String>,
    /// What smugglr says of a change it drops for its sunset.
    past: Slot<String>,
}

#[fixture]
pub(crate) fn together() -> Together {
    Together::default()
}

/// Every row the file of `name` holds, each value as its type and what it is.
fn state(world: &World, name: &str) -> Result<String, String> {
    let path = file(world, name)?;
    let notes = rows_of(&path, "SELECT * FROM note ORDER BY id")?;
    let lines = rows_of(&path, "SELECT * FROM line ORDER BY list, at")?;
    Ok(format!("{notes:#?} {lines:#?}"))
}

fn file(world: &World, name: &str) -> Result<String, String> {
    Ok(world
        .folder()?
        .join(format!("{name}.db"))
        .display()
        .to_string())
}

/// Runs `sql` on the device `name`, as her app does.
fn on(world: &World, name: &str, sql: &str) -> Result<(), String> {
    sql_on(&file(world, name)?, sql)
}

fn edit(world: &World, name: &str, id: &str, body: &str) -> Result<(), String> {
    on(
        world,
        name,
        &format!("UPDATE note SET body = '{body}' WHERE id = '{id}'"),
    )
}

fn wait() {
    // A blob that lasts a second is past it once two have begun.
    std::thread::sleep(Duration::from_millis(2100));
}

impl Together {
    fn add(&self, world: &World, name: &str, sql: &str, served: bool) -> Result<(), String> {
        let file = format!("{name}.db");
        let address = if served {
            service(world, &file, sql)?
        } else {
            world.place(&file, sql)?
        };
        let mut places = self.places.take().unwrap_or_default();
        places.insert(name.to_owned(), address);
        self.places.set(places);
        Ok(())
    }

    fn place(&self, name: &str) -> Result<String, String> {
        let places = self.places.get().unwrap_or_default();
        places
            .get(name)
            .cloned()
            .ok_or_else(|| format!("no {name}"))
    }

    fn blob(&self, name: &str) -> Result<(String, Vec<String>), String> {
        let blobs = self.blobs.get().unwrap_or_default();
        blobs
            .get(name)
            .cloned()
            .ok_or_else(|| format!("no {name} blob"))
    }

    fn keep(&self, name: &str, file: String, targets: Vec<String>) {
        let mut blobs = self.blobs.take().unwrap_or_default();
        blobs.insert(name.to_owned(), (file, targets));
        self.blobs.set(blobs);
    }

    fn json(&self, name: &str) -> Result<Json, String> {
        let text = std::fs::read_to_string(self.blob(name)?.0).map_err(|err| err.to_string())?;
        serde_json::from_str(&text).map_err(|err| err.to_string())
    }

    /// Keeps what every device holds, to compare, and forgets the answers.
    fn begin(&self, world: &World) -> Result<(), String> {
        let places = self.places.get().unwrap_or_default();
        let held = places
            .keys()
            .map(|name| Ok((name.clone(), state(world, name)?)))
            .collect::<Result<_, String>>()?;
        self.before.set(held);
        self.answers.set(Vec::new());
        Ok(())
    }

    /// The device `who` leaves the blob `name` for every other of the three.
    fn leave(&self, world: &World, who: &str, name: &str, flags: &[&str]) -> Result<(), String> {
        let others: Vec<&str> = ALL.into_iter().filter(|other| *other != who).collect();
        let output = self.stash(world, who, "folder", flags)?;
        if !output.status.success() {
            return Err(format!("smugglr stash answered {output:?}"));
        }
        let path = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        self.keep(name, path, others.into_iter().map(str::to_owned).collect());
        Ok(())
    }

    fn stash(
        &self,
        world: &World,
        who: &str,
        folder: &str,
        flags: &[&str],
    ) -> Result<Output, String> {
        let (place, key) = (self.place(who)?, key_file(world, KEY)?);
        let folder = world.folder()?.join(folder).display().to_string();
        let mut args = vec!["stash", &place, &folder, "--node", who, "--key-file", &key];
        for other in ALL.into_iter().filter(|other| *other != who) {
            args.extend(["--target", other]);
        }
        args.extend_from_slice(flags);
        world.smugglr(&args)
    }

    /// The device `who` takes the blob `name`, and the answer is kept.
    fn take(&self, world: &World, who: &str, name: &str, flags: &[&str]) -> Result<(), String> {
        let (path, targets) = self.blob(name)?;
        let left: Vec<String> = targets
            .into_iter()
            .filter(|target| target != who && !flags.contains(&target.as_str()))
            .collect();
        let output = self.retrieve(world, who, &path, KEY, flags)?;
        self.answered(
            output,
            format!("  targets remaining: {}\n", left.join(", ")),
        );
        Ok(())
    }

    fn answered(&self, output: Output, left: String) {
        let mut answers = self.answers.take().unwrap_or_default();
        answers.push((output, left));
        self.answers.set(answers);
    }

    fn retrieve(
        &self,
        world: &World,
        who: &str,
        path: &str,
        key: &str,
        flags: &[&str],
    ) -> Result<Output, String> {
        let (place, key) = (self.place(who)?, key_file(world, key)?);
        let mut args = vec!["retrieve", &place, path, "--node", who, "--key-file", &key];
        args.extend_from_slice(flags);
        world.smugglr(&args)
    }

    /// Fails unless the takes of the last step answered, in turn, each
    /// `(code, text)` and no more, with who still needs the blob after it.
    fn said(&self, want: &[(i32, &str)]) -> Result<(), String> {
        let answers = self.answers.get().unwrap_or_default();
        if answers.len() != want.len() {
            return Err(format!(
                "{} takes answered, not {}",
                answers.len(),
                want.len()
            ));
        }
        for ((output, left), (code, text)) in answers.iter().zip(want) {
            let printed = String::from_utf8_lossy(&output.stdout);
            let want = format!("smugglr sync: {text}{left}");
            if output.status.code() != Some(*code) || printed != want || !output.stderr.is_empty() {
                return Err(format!(
                    "smugglr exited {:?}, not {code}, printing\n{printed}\nand not\n{want}\nsaying {}",
                    output.status.code(),
                    String::from_utf8_lossy(&output.stderr)
                ));
            }
        }
        Ok(())
    }

    /// No device holds anything else than before the last step.
    fn unchanged(&self, world: &World) -> Result<(), String> {
        for (name, was) in self.before.get().ok_or("nothing was kept")? {
            let is = state(world, &name)?;
            if is != was {
                return Err(format!("the {name} changed, from\n{was}\nto\n{is}"));
            }
        }
        Ok(())
    }
}

fn key_file(world: &World, key: &str) -> Result<String, String> {
    let path = world.folder()?.join(format!("{}.key", &key[..2]));
    std::fs::write(&path, key).map_err(|err| err.to_string())?;
    Ok(path.display().to_string())
}

fn same(world: &World, names: &[&str]) -> Result<(), String> {
    let first = state(world, names[0])?;
    for name in &names[1..] {
        let held = state(world, name)?;
        if held != first {
            return Err(format!("the {} has\n{first}\nthe {name}\n{held}", names[0]));
        }
    }
    Ok(())
}

/// Each change a blob holds: its op, table and key.
fn changes(blob: &Json) -> Vec<String> {
    let changes = blob["changes"].as_array().cloned().unwrap_or_default();
    let mut named: Vec<String> = changes
        .iter()
        .map(|change| format!("{} {} {}", change["op"], change["table"], change["key"]))
        .map(|text| text.replace(['"', '\''], ""))
        .collect();
    named.sort();
    named
}

/// What it says of a table with `rows` that stopped it.
fn stopped(table: &str, rows: &str, why: &str) -> String {
    format!("  {table}: stopped\n    rows: {rows}\n    {why}\n")
}

const BOTH: &str = "These rows changed here and in the blob, each from the same row. smugglr stops rather \
     than choose. Name a steering column and retrieve with --sync-mode last to keep the copy further on.";
const DELETED: &str = "These rows were edited in one place after they were deleted in another. smugglr \
     stops rather than choose. Rerun with --sync-mode source or target to keep one place's copy.";
const WAITS: &str = "These rows wait for an earlier change to them that this place has not seen. Retrieve \
     the blob that holds it, then this blob again.";
const REFUSED: &str = "This blob's header or changes do not match their signature under this key, or their \
     values do not match their hash. smugglr applied none of them.";
const PAST: &str = "This whole blob is past its sunset, so taking it could undo newer changes. smugglr \
     applied none of it. Stash a whole blob again from a device that stayed in step.";

// Each leaves what it changed.

#[given(
    "her notes on a laptop, and a phone and a tablet with the same tables and no rows, each in {place}"
)]
fn her_notes(world: &World, together: &Together, place: String) -> Result<(), String> {
    let served = place.contains("service");
    together.add(world, "laptop", &format!("{TABLES} {NOTES}"), served)?;
    for name in ["phone", "tablet", "new phone", "new place"] {
        together.add(world, name, TABLES, served)?;
    }
    Ok(())
}

#[when("the laptop leaves a first blob for the phone and the tablet")]
fn a_first_blob(world: &World, together: &Together) -> Result<(), String> {
    together.leave(world, "laptop", "first", &[])
}

#[then("it holds every row, and lasts 12 hours")]
fn it_holds_every_row(together: &Together) -> Result<(), String> {
    let blob = together.json("first")?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| err.to_string())?
        .as_secs();
    let every = [
        "up line [shop,1]",
        "up line [shop,2]",
        "up note [milk]",
        "up note [nina]",
        "up note [rain]",
    ];
    let sunsets: Vec<u64> = [&blob, &blob["changes"][0]]
        .iter()
        .filter_map(|holds| holds["sunset"].as_u64())
        .collect();
    let lasts = sunsets
        .iter()
        .all(|at| (now + 11 * 3600..=now + 12 * 3600).contains(at));
    if changes(&blob) == every && blob["whole"] == true && sunsets.len() == 2 && lasts {
        Ok(())
    } else {
        Err(format!("at {now} the blob is {blob:#}"))
    }
}

#[when("the {device} takes the {which} blob")]
fn takes(world: &World, together: &Together, device: String, which: String) -> Result<(), String> {
    together.begin(world)?;
    together.take(world, &device, &which, &[])
}

/// What a take of every row says.
fn whole() -> String {
    let (line, note) = (
        moved("line", [2, 0, 0, 0, 0, 0]),
        moved("note", [3, 0, 0, 0, 0, 0]),
    );
    format!("done\n{line}{note}")
}

#[then("the phone has the laptop's notes, and the tablet still needs the blob")]
fn the_phone_has_them(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(0, &whole())])?;
    if together.answers.get().unwrap_or_default()[0].1 != "  targets remaining: tablet\n" {
        return Err("the tablet is not the one that remains".to_owned());
    }
    same(world, &["laptop", "phone"])
}

#[when("the tablet takes it, the phone crossed off")]
fn the_phone_crossed_off(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    together.take(world, "tablet", "first", &["--crossed-off", "phone"])
}

#[then("the tablet has the laptop's notes, and nobody needs the blob")]
fn nobody_needs_it(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(0, &whole())])?;
    if together.answers.get().unwrap_or_default()[0].1 != "  targets remaining: \n" {
        return Err("somebody still needs it".to_owned());
    }
    same(world, &["laptop", "tablet"])
}

#[when("she edits a note, adds one and deletes one on the laptop, and it leaves a second blob")]
fn a_second_blob(world: &World, together: &Together) -> Result<(), String> {
    on(
        world,
        "laptop",
        "UPDATE note SET body = 'Buy oat milk' WHERE id = 'milk';
         INSERT INTO note VALUES ('bike', 'Fix the bike', '2026-10-04', NULL);
         DELETE FROM note WHERE id = 'rain'",
    )?;
    together.leave(world, "laptop", "second", &[])
}

#[then("it holds those three changes and nothing else")]
fn it_holds_three(together: &Together) -> Result<(), String> {
    let blob = together.json("second")?;
    let want = ["down note [rain]", "up note [bike]", "upsert note [milk]"];
    if changes(&blob) == want && blob["whole"] == false {
        Ok(())
    } else {
        Err(format!("the blob is {blob:#}"))
    }
}

#[then("the phone has the laptop's notes, and it names the note deleted")]
fn it_names_the_deleted(world: &World, together: &Together) -> Result<(), String> {
    let note = moved("note", [2, 0, 1, 0, 0, 0]);
    together.said(&[(0, &format!("done\n{note}    deleted in target: rain\n"))])?;
    same(world, &["laptop", "phone"])
}

#[then("it is done, and nothing has changed")]
fn it_is_done(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(0, "done\n")])?;
    together.unchanged(world)
}

#[when(
    "the phone and then the laptop edit the note she added, and leave a third blob and a fourth"
)]
fn a_third_and_a_fourth(world: &World, together: &Together) -> Result<(), String> {
    edit(world, "phone", "bike", "Fix the brakes")?;
    together.leave(world, "phone", "third", &[])?;
    together.take(world, "laptop", "third", &[])?;
    edit(world, "laptop", "bike", "Fix the brakes on Friday")?;
    together.leave(world, "laptop", "fourth", &[])?;
    together.take(world, "phone", "fourth", &[])?;
    same(world, &["laptop", "phone"])
}

#[then("it waits for the one before, names the note, and nothing has changed")]
fn it_waits(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(3, &format!("stopped\n{}", stopped("note", "bike", WAITS)))])?;
    together.unchanged(world)
}

/// As an app does: a blob that is not done is taken again after the others.
#[when(
    "the tablet takes the third blob, then the fourth, then the second, and each again until it is done"
)]
fn until_done(world: &World, together: &Together) -> Result<(), String> {
    let mut left = vec!["third", "fourth", "second"];
    for _ in 0..3 {
        let mut waiting = Vec::new();
        for name in left {
            together.begin(world)?;
            together.take(world, "tablet", name, &[])?;
            if !together.answers.get().unwrap_or_default()[0]
                .0
                .status
                .success()
            {
                waiting.push(name);
            }
        }
        left = waiting;
    }
    if left.is_empty() {
        Ok(())
    } else {
        Err(format!("{left:?} are not done"))
    }
}

#[then("all three have the same notes")]
fn all_three(world: &World) -> Result<(), String> {
    same(world, &ALL)
}

#[when("the tablet leaves a blob, having changed nothing itself")]
fn an_empty_blob(world: &World, together: &Together) -> Result<(), String> {
    together.leave(world, "tablet", "empty", &[])
}

#[then("it holds no change")]
fn it_holds_none(together: &Together) -> Result<(), String> {
    let blob = together.json("empty")?;
    if changes(&blob).is_empty() && blob["whole"] == false {
        Ok(())
    } else {
        Err(format!("the blob is {blob:#}"))
    }
}

#[when("a new phone takes every blob in the folder at once")]
fn the_whole_folder(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    let folder = world.folder()?.join("folder").display().to_string();
    let output = together.retrieve(world, "new phone", &folder, KEY, &[])?;
    together.answered(output, String::new());
    Ok(())
}

#[then("it has the same notes as the others")]
fn the_new_phone_has_them(world: &World, together: &Together) -> Result<(), String> {
    let (output, _) = &together.answers.get().unwrap_or_default()[0];
    if !output.status.success() {
        return Err(format!("smugglr answered {output:?}"));
    }
    same(world, &["laptop", "phone", "tablet", "new phone"])
}

#[when("the tablet leaves a whole blob, and a place with the same tables and no rows takes it")]
fn a_database_moves(world: &World, together: &Together) -> Result<(), String> {
    together.leave(world, "tablet", "whole", &["--whole"])?;
    together.begin(world)?;
    together.take(world, "new place", "whole", &[])
}

#[then("it has every note and line")]
fn it_has_everything(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(0, &whole())])?;
    same(world, &["tablet", "new place"])
}

// Two change one note.

/// All three have the notes, and each has left a blob before.
#[given("her notes on a laptop, a phone and a tablet, in step")]
fn in_step(world: &World, together: &Together) -> Result<(), String> {
    for name in ALL {
        together.add(world, name, &format!("{TABLES} {NOTES}"), false)?;
        together.leave(world, name, name, &[])?;
    }
    Ok(())
}

#[when("the laptop cannot write its blob where it is told to")]
fn nowhere_to_write(world: &World, together: &Together) -> Result<(), String> {
    on(
        world,
        "laptop",
        "UPDATE note SET body = 'Buy oat milk' WHERE id = 'milk'; DELETE FROM line WHERE at = 2",
    )?;
    std::fs::write(world.folder()?.join("a file"), "").map_err(|err| err.to_string())?;
    let output = together.stash(world, "laptop", "a file", &[])?;
    together.answers.set(vec![(output, String::new())]);
    Ok(())
}

#[then("it says so, and the next blob holds the change")]
fn the_next_holds_it(world: &World, together: &Together) -> Result<(), String> {
    let (output, _) = &together.answers.get().unwrap_or_default()[0];
    let said = String::from_utf8_lossy(&output.stderr);
    if output.status.code() != Some(3) || !output.stdout.is_empty() || !said.contains("a file: ") {
        return Err(format!("smugglr answered {output:?}"));
    }
    together.leave(world, "laptop", "that", &[])?;
    let held = changes(&together.json("that")?);
    if held == ["down line [shop,2]", "upsert note [milk]"] {
        Ok(())
    } else {
        Err(format!("the blob holds {held:?}"))
    }
}

#[when("the phone takes that blob with another key")]
fn another_key(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    let output = together.retrieve(world, "phone", &together.blob("that")?.0, ANOTHER, &[])?;
    together.answered(output, "  targets remaining: tablet\n".to_owned());
    Ok(())
}

fn refused() -> String {
    let line = stopped("line", "shop, 2", REFUSED);
    format!("stopped\n{line}{}", stopped("note", "milk", REFUSED))
}

#[then("it is refused, each row named, and nothing has changed")]
fn it_is_refused(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(3, &refused())])?;
    together.unchanged(world)
}

/// `who` takes the blob `name` with another value in `field`.
fn altered(
    world: &World,
    together: &Together,
    who: &str,
    (name, field, value): (&str, &str, Json),
) -> Result<Output, String> {
    let mut blob = together.json(name)?;
    let held = blob
        .pointer_mut(field)
        .ok_or_else(|| format!("{name} has no {field}"))?;
    if *held == value {
        return Err(format!("{name}'s {field} was {value} already"));
    }
    *held = value;
    let path = world.folder()?.join("altered.blob");
    std::fs::write(&path, blob.to_string()).map_err(|err| err.to_string())?;
    together.retrieve(world, who, &path.display().to_string(), KEY, &[])
}

const LATER: u64 = 4_000_000_000;

#[when("somebody alters the head of that blob, or anything in a whole one, and the phone takes it")]
fn an_altered_head(world: &World, together: &Together) -> Result<(), String> {
    together.leave(world, "laptop", "all", &["--whole"])?;
    together.begin(world)?;
    for way in [
        ("that", "/whole", json!(true)),
        ("that", "/node", json!("tablet")),
        ("that", "/targets/0", json!("phone and me")),
        ("that", "/sunset", json!(LATER)),
        ("that", "/changes", json!([])),
        ("all", "/changes/2/values/1", json!("'Buy nothing'")),
        ("all", "/changes/2/node", json!("tablet")),
    ] {
        let output = altered(world, together, "phone", way.clone())?;
        let said = String::from_utf8_lossy(&output.stdout);
        if output.status.code() != Some(3) || !said.contains(REFUSED) {
            return Err(format!("with {way:?} smugglr answered {output:?}"));
        }
        together.unchanged(world)?;
    }
    Ok(())
}

#[then("each is refused, and nothing has changed")]
fn each_refused(world: &World, together: &Together) -> Result<(), String> {
    together.unchanged(world)
}

/// The phone gets the edit of a note altered, each way there is, and the
/// tablet a delete that carries values.
#[when("somebody alters one change in that blob, and the phone and the tablet take it")]
fn an_altered_change(world: &World, together: &Together) -> Result<(), String> {
    let stopped = |table: &str, row: &str| stopped(table, row, REFUSED);
    for (field, value) in [
        ("/changes/1/values/1", json!("'Buy nothing'")),
        ("/changes/1/key/0", json!("'nina'")),
        ("/changes/1/node", json!("tablet")),
        ("/changes/1/sunset", json!(LATER)),
    ] {
        let row = if field.ends_with("key/0") {
            "nina"
        } else {
            "milk"
        };
        let output = altered(world, together, "phone", ("that", field, value))?;
        let said = String::from_utf8_lossy(&output.stdout);
        if output.status.success() || !said.contains(&stopped("note", row)) {
            return Err(format!("with another {field} smugglr answered {output:?}"));
        }
    }
    let ham = json!(["'shop'", "2", "'ham'"]);
    let output = altered(
        world,
        together,
        "tablet",
        ("that", "/changes/0/values", ham),
    )?;
    let said = String::from_utf8_lossy(&output.stdout);
    if output.status.success() || !said.contains(&stopped("line", "shop, 2")) {
        return Err(format!("smugglr answered {output:?}"));
    }
    Ok(())
}

#[then("that change is refused and its row named, and the other is taken")]
fn the_other_is_taken(world: &World) -> Result<(), String> {
    // The laptop edited the note and deleted the line of eggs.
    let has = |name: &str| {
        let held = state(world, name)?;
        Ok::<_, String>((held.contains("Buy oat milk"), held.contains("eggs")))
    };
    match (has("phone")?, has("tablet")?) {
        ((false, false), (true, true)) => Ok(()),
        held => Err(format!("the edit and the eggs are {held:?}")),
    }
}

#[when("the phone's lines have a column more, and it takes that blob")]
fn a_column_more(world: &World, together: &Together) -> Result<(), String> {
    on(world, "phone", "ALTER TABLE line ADD COLUMN done INTEGER")?;
    together.begin(world)?;
    together.take(world, "phone", "that", &[])
}

#[then("it stops and names the new column, and nothing has changed")]
fn it_names_the_column(world: &World, together: &Together) -> Result<(), String> {
    let (output, _) = &together.answers.get().unwrap_or_default()[0];
    let said = String::from_utf8_lossy(&output.stdout);
    let named = said.starts_with("smugglr sync: stopped\n  shape: ") && said.contains("line");
    if output.status.code() == Some(3) && named && said.contains("done") {
        together.unchanged(world)
    } else {
        Err(format!("smugglr answered {output:?}"))
    }
}

#[when("the column is gone again, and the phone and the tablet take that blob")]
fn the_column_is_gone(world: &World, together: &Together) -> Result<(), String> {
    on(world, "phone", "ALTER TABLE line DROP COLUMN done")?;
    for name in ["phone", "tablet"] {
        together.take(world, name, "that", &[])?;
    }
    Ok(())
}

#[when("the laptop and the phone edit one note, each leaves a blob, and each takes the other's")]
fn both_edit_one(world: &World, together: &Together) -> Result<(), String> {
    for (name, body, date) in [
        ("laptop", "Call Nina at 3", "2026-10-28"),
        ("phone", "Call Nina at 5", "2026-11-03"),
    ] {
        let set = format!("body = '{body}', changed_at = '{date}'");
        on(
            world,
            name,
            &format!("UPDATE note SET {set} WHERE id = 'nina'"),
        )?;
        together.leave(world, name, name, &[])?;
    }
    together.begin(world)?;
    together.take(world, "laptop", "phone", &[])?;
    together.take(world, "phone", "laptop", &[])
}

#[then("each stops and names the note, and nothing has changed")]
fn each_stops(world: &World, together: &Together) -> Result<(), String> {
    let text = format!("stopped\n{}", stopped("note", "nina", BOTH));
    together.said(&[(3, &text), (3, &text)])?;
    together.unchanged(world)
}

#[when("the tablet takes the laptop's blob, and then the phone's")]
fn the_tablet_takes_both(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    together.take(world, "tablet", "laptop", &[])?;
    together.take(world, "tablet", "phone", &[])
}

#[then("it stops at the second, and keeps the laptop's")]
fn it_keeps_the_laptops(world: &World, together: &Together) -> Result<(), String> {
    let first = format!("done\n{}", moved("note", [1, 0, 0, 0, 0, 0]));
    let second = format!("stopped\n{}", stopped("note", "nina", BOTH));
    together.said(&[(0, &first), (3, &second)])?;
    same(world, &["laptop", "tablet"])
}

const LAST: [&str; 2] = ["--sync-mode", "last"];
const STEERED: &str = "[tables.note]\nsteering = \"changed_at\"\n";

#[when("the phone takes the laptop's again, and says the last edit stays")]
fn its_own_is_later(world: &World, together: &Together) -> Result<(), String> {
    config(world, STEERED)?;
    together.begin(world)?;
    together.take(world, "phone", "laptop", &LAST)
}

#[when("the laptop and the tablet take the phone's again, and say the last edit stays")]
fn theirs_is_later(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    together.take(world, "laptop", "phone", &LAST)?;
    together.take(world, "tablet", "phone", &LAST)
}

#[then("all three have the phone's note, and both name the one it replaced")]
fn both_name_the_replaced(world: &World, together: &Together) -> Result<(), String> {
    let note = moved("note", [1, 0, 0, 0, 1, 0]);
    let took = format!("done\n{note}    overwritten in target: nina\n");
    together.said(&[(0, &took), (0, &took)])?;
    if state(world, "laptop")?.contains("Call Nina at 5") {
        same(world, &ALL)
    } else {
        Err(format!("the laptop has {}", state(world, "laptop")?))
    }
}

#[when(
    "she deletes a note on the laptop that she edits on the phone, each takes the other's blob, and a new tablet takes both"
)]
fn deleted_and_edited(world: &World, together: &Together) -> Result<(), String> {
    on(world, "laptop", "DELETE FROM note WHERE id = 'milk'")?;
    edit(world, "phone", "milk", "Buy soy milk")?;
    together.leave(world, "laptop", "laptop", &[])?;
    together.leave(world, "phone", "phone", &[])?;
    // What it took from the phone is not its own change.
    let held = changes(&together.json("laptop")?);
    if held != ["down note [milk]"] {
        return Err(format!("the laptop's blob holds {held:?}"));
    }
    together.add(world, "new tablet", TABLES, false)?;
    together.begin(world)?;
    together.take(world, "laptop", "phone", &[])?;
    together.take(world, "phone", "laptop", &[])?;
    together.take(world, "new tablet", "laptop", &[])?;
    together.take(world, "new tablet", "phone", &[])
}

/// The phone holds it and both changed it; the others hold no such note.
#[then("each stops and names the note she deleted, and nothing has changed")]
fn each_names_the_deleted(world: &World, together: &Together) -> Result<(), String> {
    let text = |why| format!("stopped\n{}", stopped("note", "milk", why));
    let (gone, both) = (text(DELETED), text(BOTH));
    together.said(&[(3, &gone), (3, &both), (0, "done\n"), (3, &gone)])?;
    together.unchanged(world)
}

#[when(
    "a phone she had before holds an old copy of a note, and takes a whole blob from the laptop"
)]
fn an_old_phone(world: &World, together: &Together) -> Result<(), String> {
    let old = "INSERT INTO note VALUES ('nina', 'Call Nina', '30/09/2026', x'')";
    together.add(world, "old phone", &format!("{TABLES} {old}"), false)?;
    on(
        world,
        "laptop",
        "UPDATE note SET changed_at = '28/10/2026' WHERE id = 'nina'",
    )?;
    together.leave(world, "laptop", "all", &["--whole"])?;
    together.begin(world)?;
    together.take(world, "old phone", "all", &[])
}

#[then("it stops and names the note, takes the rest, and keeps its copy")]
fn it_keeps_its_copy(world: &World, together: &Together) -> Result<(), String> {
    let line = moved("line", [1, 0, 0, 0, 0, 0]);
    let note = stopped("note", "nina", BOTH);
    together.said(&[(4, &format!("stopped in part\n{line}{note}"))])?;
    let notes = rows_of(
        &file(world, "old phone")?,
        "SELECT id, body FROM note ORDER BY id",
    )?;
    let kept = ["nina", "Call Nina"].map(|text| format!("Text({text:?})"));
    let rain = ["rain", "It's raining"].map(|text| format!("Text({text:?})"));
    if notes == [kept, rain] {
        Ok(())
    } else {
        Err(format!("the old phone has {notes:?}"))
    }
}

/// The dates are written day first, which no format says yet.
#[when("that phone takes it again, and says the last edit stays")]
fn the_last_edit_stays(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    together.take(world, "old phone", "all", &LAST)
}

#[then("it cannot read the dates, says what line to add, and nothing has changed")]
fn it_cannot_read_them(world: &World, together: &Together) -> Result<(), String> {
    let why = format!(
        "{BOTH} smugglr cannot tell which copy is further on: a value in changed_at is not a date \
         smugglr can read; say how changed_at writes one with a line beside steering in the config, \
         such as format = \"%d/%m/%Y\" for 31/12/2026."
    );
    together.said(&[(3, &format!("stopped\n{}", stopped("note", "nina", &why)))])?;
    together.unchanged(world)
}

#[when("she adds the line, and that phone takes it again")]
fn she_adds_the_line(world: &World, together: &Together) -> Result<(), String> {
    config(world, &format!("{STEERED}format = \"%d/%m/%Y\"\n"))?;
    together.begin(world)?;
    together.take(world, "old phone", "all", &LAST)
}

#[then("it has the laptop's notes, and names the one it replaced")]
fn it_names_the_replaced(world: &World, together: &Together) -> Result<(), String> {
    let note = moved("note", [1, 0, 0, 0, 1, 0]);
    together.said(&[(0, &format!("done\n{note}    overwritten in target: nina\n"))])?;
    same(world, &["laptop", "old phone"])
}

// A deleted note, and a device away too long.

/// The hash a blob's change to the note `id` is named by.
fn hash(together: &Together, blob: &str, id: &str) -> Result<String, String> {
    let blob = together.json(blob)?;
    let changes = blob["changes"].as_array().cloned().unwrap_or_default();
    changes
        .iter()
        .find(|change| change["key"][0] == format!("'{id}'"))
        .and_then(|change| change["signature"].as_str().map(str::to_owned))
        .ok_or_else(|| format!("no change of {id} in {blob:#}"))
}

/// What a take says of a change to `id` in `blob` it dropped.
fn dropped(together: &Together, blob: &str, id: &str, why: &str) -> Result<String, String> {
    let hash = hash(together, blob, id)?;
    Ok(format!("  dropped: note {id}, {why}, change {hash}\n"))
}

const GRAVE: &str = "its key is in the graveyard";
const SUNSET: &str = "its sunset passed";

fn without(world: &World, name: &str, id: &str) -> Result<(), String> {
    if state(world, name)?.contains(&format!("Text(\\\"{id}\\\")")) {
        Err(format!("the {name} has {id}"))
    } else {
        Ok(())
    }
}

#[when(
    "the laptop adds a note and then edits it, the phone takes both blobs and deletes it, and the tablet takes the delete first"
)]
fn the_delete_first(world: &World, together: &Together) -> Result<(), String> {
    on(
        world,
        "laptop",
        "INSERT INTO note VALUES ('bike', 'Fix the bike', '2026-10-04', NULL)",
    )?;
    together.leave(world, "laptop", "note", &[])?;
    edit(world, "laptop", "bike", "Fix the brakes")?;
    together.leave(world, "laptop", "edit", &[])?;
    together.take(world, "phone", "note", &[])?;
    together.take(world, "phone", "edit", &[])?;
    same(world, &["laptop", "phone"])?;
    on(world, "phone", "DELETE FROM note WHERE id = 'bike'")?;
    together.leave(world, "phone", "delete", &[])?;
    together.begin(world)?;
    together.take(world, "tablet", "delete", &[])?;
    together.said(&[(0, "done\n")])?;
    together.unchanged(world)
}

#[when("the tablet takes the note, and then the edit")]
fn then_the_note(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    together.take(world, "tablet", "note", &[])?;
    together.take(world, "tablet", "edit", &[])
}

#[then("each is dropped, named with its hash, and the tablet does not have the note")]
fn each_is_dropped(world: &World, together: &Together) -> Result<(), String> {
    let note = dropped(together, "note", "bike", GRAVE)?;
    let edit = dropped(together, "edit", "bike", GRAVE)?;
    together.said(&[(0, &format!("done\n{note}")), (0, &format!("done\n{edit}"))])?;
    without(world, "tablet", "bike")?;
    together.unchanged(world)
}

/// The whole blob brings the tablet's graveyard with its rows.
#[when("a new phone takes a whole blob from the tablet, and then the note")]
fn its_graveyard_goes_along(world: &World, together: &Together) -> Result<(), String> {
    together.add(world, "new phone", TABLES, false)?;
    together.leave(world, "tablet", "all", &["--whole"])?;
    together.take(world, "new phone", "all", &[])?;
    same(world, &["tablet", "new phone"])?;
    together.begin(world)?;
    together.take(world, "new phone", "note", &[])
}

#[then("it is dropped there too")]
fn dropped_there_too(world: &World, together: &Together) -> Result<(), String> {
    let note = dropped(together, "note", "bike", GRAVE)?;
    together.said(&[(0, &format!("done\n{note}"))])?;
    together.unchanged(world)
}

#[when("the laptop takes the delete, makes the note again, and the phone takes that")]
fn made_again(world: &World, together: &Together) -> Result<(), String> {
    together.take(world, "laptop", "delete", &[])?;
    without(world, "laptop", "bike")?;
    on(
        world,
        "laptop",
        "INSERT INTO note VALUES ('bike', 'Sell the bike', '2026-10-05', NULL)",
    )?;
    together.leave(world, "laptop", "again", &[])?;
    together.hash.set(hash(together, "again", "bike")?);
    together.begin(world)?;
    together.take(world, "phone", "again", &[])
}

#[then("it is dropped and named, the laptop has the note, and the phone does not")]
fn it_is_dropped(world: &World, together: &Together) -> Result<(), String> {
    let again = dropped(together, "again", "bike", GRAVE)?;
    together.said(&[(0, &format!("done\n{again}"))])?;
    without(world, "phone", "bike")?;
    together.unchanged(world)?;
    without(world, "laptop", "bike").map_or(Ok(()), |()| Err("the laptop lost it".to_owned()))
}

/// Has the phone replay the change kept under the hash.
fn replay(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    let (place, key) = (together.place("phone")?, key_file(world, KEY)?);
    let hash = together.hash.get().ok_or("no hash")?;
    let output = world.smugglr(&[
        "retrieve",
        &place,
        "--replay",
        &hash,
        "--node",
        "phone",
        "--key-file",
        &key,
    ])?;
    together.answered(output, String::new());
    Ok(())
}

#[when("the phone replays it by its hash")]
#[when("the phone replays it again")]
fn the_phone_replays_it(world: &World, together: &Together) -> Result<(), String> {
    replay(world, together)
}

#[then("the phone has the note, and nothing is dropped")]
fn the_phone_has_it(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(0, &format!("done\n{}", moved("note", [1, 0, 0, 0, 0, 0])))])?;
    same(world, &["laptop", "phone"])
}

#[then("it says it holds no such change, and nothing has changed")]
fn no_such_change(world: &World, together: &Together) -> Result<(), String> {
    let (output, _) = &together.answers.get().unwrap_or_default()[0];
    let want = format!(
        "the dropped log holds no change {}\n",
        together.hash.get().unwrap_or_default()
    );
    if output.status.code() == Some(2) && String::from_utf8_lossy(&output.stderr) == want {
        together.unchanged(world)
    } else {
        Err(format!("smugglr answered {output:?}"))
    }
}

/// The tablet edits a note the phone then deletes, and one nobody else has
/// touched, which it does not leave. Every blob lasts a second.
#[when(
    "the tablet goes away with two edits, one it leaves in a blob that lasts a second, as do all the others leave meanwhile"
)]
fn the_tablet_goes_away(world: &World, together: &Together) -> Result<(), String> {
    on(
        world,
        "laptop",
        "INSERT INTO note VALUES ('kite', 'Buy a kite', '2026-10-05', NULL)",
    )?;
    together.leave(world, "laptop", "kite", &[])?;
    together.take(world, "phone", "kite", &[])?;
    together.take(world, "tablet", "kite", &[])?;
    config(world, "graveyard = 1\n")?;
    edit(world, "tablet", "rain", "It''s pouring")?;
    together.leave(world, "tablet", "pouring", &[])?;
    edit(world, "tablet", "nina", "Call Nina tonight")?;

    edit(world, "laptop", "milk", "Buy oat milk")?;
    together.leave(world, "laptop", "missed", &[])?;
    edit(world, "laptop", "milk", "Buy oat milk, twice")?;
    together.leave(world, "laptop", "twice", &[])?;
    together.leave(world, "laptop", "old whole", &["--whole"])?;
    on(world, "laptop", "DELETE FROM line WHERE at = 2")?;
    // Nobody takes this one: only the missing line will tell of it.
    together.leave(world, "laptop", "line", &[])?;
    on(
        world,
        "phone",
        "DELETE FROM note WHERE id IN ('rain', 'bike', 'kite')",
    )?;
    together.leave(world, "phone", "delete", &[])?;
    together.add(world, "bare", TABLES, false)?;
    together.leave(world, "bare", "old bare", &["--whole"])?;
    wait();
    Ok(())
}

#[when("the tablet takes an edit whose first half it missed")]
fn a_missed_half(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    together
        .past
        .set(dropped(together, "twice", "milk", SUNSET)?);
    together.take(world, "tablet", "twice", &[])
}

#[then("it is dropped, for its sunset passed, and nothing has changed")]
fn its_sunset_passed(world: &World, together: &Together) -> Result<(), String> {
    let past = together.past.get().unwrap_or_default();
    together.said(&[(0, &format!("done\n{past}"))])?;
    together.unchanged(world)
}

#[when("the tablet takes the whole blobs left meanwhile, one of them from a place with no rows")]
fn the_old_wholes(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    together.take(world, "tablet", "old whole", &[])?;
    together.take(world, "tablet", "old bare", &[])
}

#[then("each is refused as past its sunset, and nothing has changed")]
fn each_is_past(world: &World, together: &Together) -> Result<(), String> {
    let rows = "shop, 1; shop, 2";
    let (line, note) = (
        stopped("line", rows, PAST),
        stopped("note", "bike; kite; milk; nina; rain", PAST),
    );
    let bare = format!("stopped\n  line: stopped\n    {PAST}\n  note: stopped\n    {PAST}\n");
    together.said(&[(3, &format!("stopped\n{line}{note}")), (3, &bare)])?;
    together.unchanged(world)
}

#[when("the phone takes the tablet's edit of the note it deleted")]
fn an_edit_of_a_deleted(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    together.hash.set(hash(together, "pouring", "rain")?);
    together
        .past
        .set(dropped(together, "pouring", "rain", SUNSET)?);
    together.take(world, "phone", "pouring", &[])
}

#[when("the phone replays that edit")]
fn the_phone_replays_the_edit(world: &World, together: &Together) -> Result<(), String> {
    replay(world, together)
}

#[then("it stops as an edit of a deleted note, and nothing has changed")]
fn it_stops_as_an_edit(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(3, &format!("stopped\n{}", stopped("note", "rain", DELETED)))])?;
    together.unchanged(world)
}

/// The phone's own delete of it is past its sunset, and so is its tombstone.
#[when("the laptop makes a note again that the phone deleted meanwhile, and the phone takes it")]
fn that_note_again(world: &World, together: &Together) -> Result<(), String> {
    // The bike stays gone: the tablet knows that it was deleted.
    on(
        world,
        "laptop",
        "DELETE FROM note WHERE id IN ('bike', 'kite')",
    )?;
    together.leave(world, "laptop", "gone", &[])?;
    on(
        world,
        "laptop",
        "INSERT INTO note VALUES ('kite', 'Fly the kite', '2026-10-06', NULL)",
    )?;
    together.leave(world, "laptop", "sun", &[])?;
    together.begin(world)?;
    together.take(world, "phone", "sun", &[])
}

#[then("the phone has that note again")]
fn the_phone_has_it_again(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(0, &format!("done\n{}", moved("note", [1, 0, 0, 0, 0, 0])))])?;
    if state(world, "phone")?.contains("Fly the kite") {
        Ok(())
    } else {
        Err(format!("the phone has {}", state(world, "phone")?))
    }
}

#[when("the laptop leaves a whole blob, and the phone and the tablet take it")]
fn a_fresh_whole(world: &World, together: &Together) -> Result<(), String> {
    // Until here a device is away once it has taken nothing for a second.
    config(world, "")?;
    // With no edit of its own since it last took anything, the laptop's blob
    // would not say that it speaks of rows the others had.
    edit(world, "laptop", "milk", "Buy oat milk, and bread")?;
    together.leave(world, "laptop", "all", &["--whole"])?;
    together.begin(world)?;
    together.take(world, "phone", "all", &[])?;
    together.take(world, "tablet", "all", &[])
}

#[then("both have the laptop's notes and no more, and the tablet its own edit beside")]
fn its_own_edit_beside(world: &World, together: &Together) -> Result<(), String> {
    let gone = format!(
        "{}    deleted in target: shop, 2\n",
        moved("line", [0, 0, 1, 0, 0, 0])
    );
    let took = |notes| format!("done\n{gone}{}", moved("note", [notes, 0, 0, 0, 0, 0]));
    together.said(&[(0, &took(2)), (0, &took(3))])?;
    same(world, &["laptop", "phone"])?;
    let want = state(world, "laptop")?.replace("Call Nina", "Call Nina tonight");
    if state(world, "tablet")? == want {
        Ok(())
    } else {
        Err(format!("the tablet has {}", state(world, "tablet")?))
    }
}

#[when("the tablet leaves a blob, and the laptop and the phone take it")]
fn the_edit_crosses(world: &World, together: &Together) -> Result<(), String> {
    together.leave(world, "tablet", "tonight", &[])?;
    together.begin(world)?;
    together.take(world, "laptop", "tonight", &[])?;
    together.take(world, "phone", "tonight", &[])
}

#[then("it holds that edit alone, and all three have the same notes")]
fn that_edit_alone(world: &World, together: &Together) -> Result<(), String> {
    let held = changes(&together.json("tonight")?);
    if held != ["upsert note [nina]"] {
        return Err(format!("the blob holds {held:?}"));
    }
    let took = format!("done\n{}", moved("note", [1, 0, 0, 0, 0, 0]));
    together.said(&[(0, &took), (0, &took)])?;
    same(world, &ALL)
}

// What is hers alone, and what is no blob.

#[when(
    "the tablet adds a note and deletes one, and before it leaves them takes a whole blob with an edit from the laptop"
)]
fn not_yet_left(world: &World, together: &Together) -> Result<(), String> {
    on(
        world,
        "tablet",
        "INSERT INTO note VALUES ('tent', 'Mend the tent', '2026-10-07', NULL);
         DELETE FROM note WHERE id = 'rain'",
    )?;
    edit(world, "laptop", "milk", "Buy oat milk")?;
    together.leave(world, "laptop", "all", &["--whole"])?;
    together.begin(world)?;
    together.take(world, "tablet", "all", &[])
}

#[then("it has the laptop's edit and its own note, and not the one it deleted")]
fn hers_stay(world: &World, together: &Together) -> Result<(), String> {
    let took = format!("done\n{}", moved("note", [1, 0, 0, 0, 0, 0]));
    together.said(&[(0, &took)])?;
    let notes = rows_of(&file(world, "tablet")?, "SELECT body FROM note ORDER BY id")?;
    let want =
        ["Buy oat milk", "Call Nina", "Mend the tent"].map(|text| [format!("Text({text:?})")]);
    if notes == want {
        Ok(())
    } else {
        Err(format!("the tablet has {notes:?}"))
    }
}

#[when(
    "the tablet leaves a blob, the laptop takes it, and the phone takes it before the whole blob"
)]
fn they_take_hers(world: &World, together: &Together) -> Result<(), String> {
    together.leave(world, "tablet", "hers", &[])?;
    together.begin(world)?;
    together.take(world, "laptop", "hers", &[])?;
    // The whole one is the older, and must not undo the other (#788).
    together.take(world, "phone", "hers", &[])?;
    together.take(world, "phone", "all", &[])
}

#[then("it holds those two changes alone, and all three have the same notes")]
fn those_two_alone(world: &World, together: &Together) -> Result<(), String> {
    let held = changes(&together.json("hers")?);
    if held != ["down note [rain]", "up note [tent]"] {
        return Err(format!("the blob holds {held:?}"));
    }
    same(world, &ALL)
}

#[when(
    "the laptop and later the phone leave a whole blob, and the tablet and a new phone take the later one first"
)]
fn the_later_first(world: &World, together: &Together) -> Result<(), String> {
    let leave = |who: &str, name: &str| {
        let output = together.stash(world, who, "two", &["--whole"])?;
        let path = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        together.keep(name, path, Vec::new());
        Ok::<_, String>(())
    };
    leave("laptop", "older")?;
    // Which of two is the later is told by the second.
    std::thread::sleep(Duration::from_millis(1100));
    on(
        world,
        "phone",
        "INSERT INTO note VALUES ('soap', 'Buy soap', '2026-10-08', NULL);
         UPDATE note SET body = 'Call Nina first' WHERE id = 'nina';
         DELETE FROM line WHERE at = 2",
    )?;
    leave("phone", "newer")?;
    together.add(world, "new phone", TABLES, false)?;
    together.begin(world)?;
    for name in ["tablet", "new phone"] {
        together.take(world, name, "newer", &[])?;
        together.take(world, name, "older", &[])?;
    }
    Ok(())
}

/// Every take of the last step is done.
fn all_done(together: &Together) -> Result<(), String> {
    for (output, _) in together.answers.get().unwrap_or_default() {
        if !output.status.success() {
            return Err(format!("smugglr answered {output:?}"));
        }
    }
    Ok(())
}

#[then("both have the phone's notes, not what was before them")]
fn both_as_the_phone(world: &World, together: &Together) -> Result<(), String> {
    all_done(together)?;
    same(world, &["phone", "tablet", "new phone"])
}

#[when("a new tablet takes both from their folder at once, and the laptop takes the phone's")]
fn both_at_once(world: &World, together: &Together) -> Result<(), String> {
    together.add(world, "new place", TABLES, false)?;
    together.begin(world)?;
    let folder = world.folder()?.join("two").display().to_string();
    let output = together.retrieve(world, "new place", &folder, KEY, &[])?;
    together.answered(output, String::new());
    together.take(world, "laptop", "newer", &[])
}

#[then("it is the same there")]
fn the_same_there(world: &World, together: &Together) -> Result<(), String> {
    all_done(together)?;
    same(world, &["phone", "laptop", "new place"])
}

#[when("the tablet deletes a note the laptop edits, and takes a whole blob from it")]
fn deleted_not_yet_left(world: &World, together: &Together) -> Result<(), String> {
    on(world, "tablet", "DELETE FROM note WHERE id = 'nina'")?;
    edit(world, "laptop", "nina", "Call Nina at 5")?;
    together.leave(world, "laptop", "all", &["--whole"])?;
    together.begin(world)?;
    together.take(world, "tablet", "all", &[])
}

#[then("it stops and names the note, which stays deleted")]
fn it_stays_deleted(world: &World, together: &Together) -> Result<(), String> {
    together.said(&[(3, &format!("stopped\n{}", stopped("note", "nina", DELETED)))])?;
    together.unchanged(world)
}

#[when("the laptop has a table the phone lacks, and the phone takes a blob from it")]
fn a_table_it_lacks(world: &World, together: &Together) -> Result<(), String> {
    on(
        world,
        "laptop",
        "CREATE TABLE draft (id TEXT PRIMARY KEY, text TEXT); INSERT INTO draft VALUES ('d1', 'Dear')",
    )?;
    together.take(world, "phone", "all", &[])?;
    edit(world, "laptop", "milk", "Buy oat milk, twice")?;
    together.leave(world, "laptop", "draft", &[])?;
    together.begin(world)?;
    together.take(world, "phone", "draft", &[])
}

#[then("it stops and names the table, and nothing has changed")]
fn it_names_the_table(world: &World, together: &Together) -> Result<(), String> {
    let (output, _) = &together.answers.get().unwrap_or_default()[0];
    let said = String::from_utf8_lossy(&output.stdout);
    let named = said.starts_with("smugglr sync: stopped\n  shape: The table draft is ");
    if output.status.code() == Some(3) && named {
        together.unchanged(world)
    } else {
        Err(format!("smugglr answered {output:?}"))
    }
}

#[when(
    "the phone has the table too, she has smugglr ignore it, and the phone takes the blob again"
)]
fn she_ignores_it(world: &World, together: &Together) -> Result<(), String> {
    on(
        world,
        "phone",
        "CREATE TABLE draft (id TEXT PRIMARY KEY, text TEXT)",
    )?;
    config(world, "ignore = [\"draft\"]\n")?;
    together.begin(world)?;
    together.take(world, "phone", "draft", &[])
}

#[then("it is taken but for that table, which stays empty")]
fn all_but_that_table(world: &World, together: &Together) -> Result<(), String> {
    let note = moved("note", [1, 0, 0, 0, 0, 0]);
    together.said(&[(0, &format!("done\n  ignored: draft\n{note}"))])?;
    let drafts = rows_of(&file(world, "phone")?, "SELECT * FROM draft")?;
    if drafts.is_empty() {
        same(world, &["laptop", "phone"])
    } else {
        Err(format!("the phone has {drafts:?}"))
    }
}

#[when("the laptop leaves another blob")]
fn another_blob(world: &World, together: &Together) -> Result<(), String> {
    on(
        world,
        "laptop",
        "INSERT INTO draft VALUES ('d2', 'Dear Nina')",
    )?;
    edit(world, "laptop", "tent", "Sell the tent")?;
    together.leave(world, "laptop", "last", &[])
}

#[then("it holds nothing of the ignored table")]
fn nothing_ignored(together: &Together) -> Result<(), String> {
    let blob = together.json("last")?;
    if changes(&blob) == ["upsert note [tent]"] && !blob.to_string().contains("draft") {
        Ok(())
    } else {
        Err(format!("the blob is {blob:#}"))
    }
}

#[when(
    "a desktop and a new phone each leave a first blob of notes of their own, and each takes the other's"
)]
fn each_with_its_own(world: &World, together: &Together) -> Result<(), String> {
    for (name, note) in [("desktop", "desk"), ("second phone", "pocket")] {
        let note =
            format!("INSERT INTO note VALUES ('{note}', 'On the {note}', '2026-10-09', NULL)");
        together.add(world, name, &format!("{TABLES} {note}"), false)?;
        together.leave(world, name, name, &[])?;
    }
    together.add(world, "third phone", TABLES, false)?;
    together.begin(world)?;
    together.take(world, "desktop", "second phone", &[])?;
    together.take(world, "second phone", "desktop", &[])?;
    together.take(world, "third phone", "second phone", &[])?;
    together.take(world, "third phone", "desktop", &[])
}

#[then("both have the notes of both, and so has a third that takes the two")]
fn notes_of_both(world: &World, together: &Together) -> Result<(), String> {
    all_done(together)?;
    let notes = rows_of(&file(world, "desktop")?, "SELECT id FROM note ORDER BY id")?;
    if notes != [["Text(\"desk\")"], ["Text(\"pocket\")"]] {
        return Err(format!("the desktop has {notes:?}"));
    }
    same(world, &["desktop", "second phone", "third phone"])
}

/// The phone takes every blob in a folder, with the key file `key`.
fn takes_the_folder(world: &World, together: &Together, key: &str) -> Result<Output, String> {
    let (place, folder) = (together.place("phone")?, world.folder()?.join("mixed"));
    let (folder, key) = (folder.display().to_string(), world.folder()?.join(key));
    let key = key.display().to_string();
    world.smugglr(&[
        "retrieve",
        &place,
        &folder,
        "--node",
        "phone",
        "--key-file",
        &key,
    ])
}

#[when("there is a file in the folder that is not a blob, and one that only looks like one")]
fn not_a_blob(world: &World, together: &Together) -> Result<(), String> {
    let words = |err: std::io::Error| err.to_string();
    key_file(world, KEY)?;
    let folder = world.folder()?.join("mixed");
    std::fs::create_dir_all(&folder).map_err(words)?;
    std::fs::copy(together.blob("last")?.0, folder.join("last.blob")).map_err(words)?;
    std::fs::write(folder.join("notes.txt"), "not a blob").map_err(words)?;
    let first = takes_the_folder(world, together, "07.key")?;
    same(world, &["laptop", "phone"])?;
    std::fs::write(folder.join("odd.blob"), "{\"v\": 1}").map_err(words)?;
    together.begin(world)?;
    together.answered(first, String::new());
    together.answered(takes_the_folder(world, together, "07.key")?, String::new());
    std::fs::remove_file(folder.join("odd.blob")).map_err(words)
}

/// The first answer is a take that is done; the second a refusal that begins
/// with `words` and says no more than how smugglr is used.
fn taken_then_refused(world: &World, together: &Together, words: &str) -> Result<(), String> {
    let answers = together.answers.get().unwrap_or_default();
    let (first, second) = (&answers[0].0, &answers[1].0);
    let said = String::from_utf8_lossy(&second.stderr);
    let refused = said
        .lines()
        .next()
        .is_some_and(|line| line.ends_with(words));
    if first.status.success() && second.status.code() == Some(2) && refused {
        together.unchanged(world)
    } else {
        Err(format!("smugglr answered {first:?}, and then {second:?}"))
    }
}

#[then("the first is passed over, and the second is refused by its name")]
fn odd_is_refused(world: &World, together: &Together) -> Result<(), String> {
    taken_then_refused(world, together, "odd.blob is not a blob")
}

#[when("the key file holds the key as 32 bytes, and then a byte less")]
fn raw_keys(world: &World, together: &Together) -> Result<(), String> {
    together.begin(world)?;
    for length in [32, 31] {
        std::fs::write(world.folder()?.join("raw.key"), vec![7; length])
            .map_err(|err| err.to_string())?;
        together.answered(takes_the_folder(world, together, "raw.key")?, String::new());
    }
    Ok(())
}

#[then("the first is taken as the key, and the second is refused by its name")]
fn a_short_key_is_refused(world: &World, together: &Together) -> Result<(), String> {
    taken_then_refused(
        world,
        together,
        "raw.key: a key file holds 64 hex digits or 32 bytes",
    )
}
