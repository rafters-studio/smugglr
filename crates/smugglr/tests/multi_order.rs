//! What a device ends with does not depend on the order it takes blobs in, or
//! on taking one again. The clock is given here, so that a blob can be older
//! than another by an hour and a change can be past its sunset; the story is
//! `never_on_together.feature`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rusqlite::Connection;
use smugglr_core::plan::SyncMode;
use smugglr_core::record::{Record, Status, Table};
use smugglr_core::steering::Steering;
use smugglr_multi::{Blob, Settings, replay, retrieve, stash};
use smugglr_place::LocalFile;

static NEXT: AtomicUsize = AtomicUsize::new(0);

const HOUR: u64 = 60 * 60;

/// When a test's first blob is left.
const NOON: u64 = 2_000_000_000;

type Tried = Result<(), String>;

/// A device's notes, by id.
type Notes = BTreeMap<String, String>;

/// Devices, each with a notes table, that leave blobs and take them.
struct Bag(PathBuf, SyncMode);

impl Bag {
    fn new(devices: &[&str]) -> Result<Self, String> {
        let bag = Self(
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
                "multi-order-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            )),
            SyncMode::Stop,
        );
        let _ = std::fs::remove_dir_all(&bag.0);
        std::fs::create_dir_all(&bag.0).map_err(|err| err.to_string())?;
        for device in devices {
            bag.sql(
                device,
                "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)",
            )?;
        }
        Ok(bag)
    }

    fn open(&self, device: &str) -> Result<Connection, String> {
        Connection::open(self.0.join(format!("{device}.db"))).map_err(|err| err.to_string())
    }

    fn sql(&self, device: &str, statement: &str) -> Tried {
        self.open(device)?
            .execute_batch(statement)
            .map_err(|err| err.to_string())
    }

    fn notes(&self, device: &str) -> Result<Notes, String> {
        self.open(device)?
            .prepare("SELECT id, body FROM notes")
            .and_then(|mut read| {
                read.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect()
            })
            .map_err(|err| err.to_string())
    }

    fn place(&self, device: &str) -> Result<LocalFile, String> {
        LocalFile::open(self.0.join(format!("{device}.db")).display().to_string())
            .map_err(|err| err.to_string())
    }

    fn settings(&self, device: &str, now: u64) -> Settings {
        Settings {
            store: Arc::new(smugglr_memory::Files::new(self.0.join("config"))),
            key: [7; 32],
            node: device.to_owned(),
            targets: Vec::new(),
            graveyard: 12 * HOUR,
            now,
            sync_mode: self.1,
            steering: Steering {
                all: Some("body".to_owned()),
                ..Steering::default()
            },
            ignore: Vec::new(),
        }
    }

    fn leave(&self, device: &str, now: u64, whole: bool) -> Result<Blob, String> {
        let settings = self.settings(device, now);
        stash(&mut self.place(device)?, &settings, whole, |_| Ok(())).map_err(|err| err.to_string())
    }

    fn take(&self, device: &str, now: u64, blobs: &[&Blob]) -> Result<Record, String> {
        let blobs: Vec<Blob> = blobs.iter().map(|blob| (*blob).clone()).collect();
        let settings = self.settings(device, now);
        retrieve(&mut self.place(device)?, &blobs, &settings, &[]).map_err(|err| err.to_string())
    }

    /// Takes `blobs`, which must end "done".
    fn done(&self, device: &str, now: u64, blobs: &[&Blob]) -> Tried {
        let record = self.take(device, now, blobs)?;
        if record.status == Status::Done {
            Ok(())
        } else {
            Err(format!("{device} is not done: {record}"))
        }
    }
}

/// The laptop's three notes, taken by `others`.
fn in_step(others: &[&str]) -> Result<Bag, String> {
    let bag = Bag::new(&["laptop", "tablet", "phone", "watch", "desk", "car"])?;
    bag.sql(
        "laptop",
        "INSERT INTO notes VALUES ('n1', 'rain'), ('n2', 'milk'), ('n3', 'keys')",
    )?;
    let first = bag.leave("laptop", NOON, false)?;
    for device in others {
        bag.done(device, NOON, &[&first])?;
    }
    Ok(bag)
}

/// #796: an old blob taken again brought back a note deleted here and not yet
/// stashed, and the delete was then lost everywhere.
#[test]
fn an_old_blob_taken_again_undoes_no_change_not_yet_stashed() -> Tried {
    for (change, left) in [
        ("DELETE FROM notes WHERE id = 'n4'", None),
        (
            "UPDATE notes SET body = 'mine' WHERE id = 'n4'",
            Some("mine"),
        ),
    ] {
        let bag = in_step(&["phone"])?;
        bag.sql("laptop", "INSERT INTO notes VALUES ('n4', 'one')")?;
        let one = bag.leave("laptop", NOON + HOUR, false)?;
        bag.sql("laptop", "UPDATE notes SET body = 'two' WHERE id = 'n4'")?;
        let two = bag.leave("laptop", NOON + HOUR, false)?;
        bag.done("phone", NOON + HOUR, &[&one, &two])?;

        bag.sql("phone", change)?;
        for blob in [&one, &two] {
            bag.done("phone", NOON + 2 * HOUR, &[blob])?;
            assert_eq!(bag.notes("phone")?.get("n4").map(String::as_str), left);
        }
        let mine = bag.leave("phone", NOON + 2 * HOUR, false)?;
        bag.done("laptop", NOON + 2 * HOUR, &[&mine])?;
        assert_eq!(bag.notes("laptop")?, bag.notes("phone")?);
    }
    Ok(())
}

/// Of a note deleted here and stashed to nobody, an insert that is not one the
/// device has had may be an old copy, or the note made again by another. It is
/// named, and taken only once the device has forgotten the note.
#[test]
fn a_note_made_again_is_named_until_the_delete_is_sent_and_taken_after_its_sunset() -> Tried {
    let bag = in_step(&["phone"])?;
    bag.sql("phone", "DELETE FROM notes WHERE id = 'n1'")?;
    bag.leave("tablet", NOON, false)?;
    bag.sql("tablet", "INSERT INTO notes VALUES ('n1', 'sun')")?;
    let again = bag.leave("tablet", NOON + HOUR, false)?;
    let record = bag.take("phone", NOON + HOUR, &[&again])?;
    assert_eq!(record.status, Status::Stopped, "{record}");
    assert!(record.to_string().contains("n1"), "{record}");
    assert!(!bag.notes("phone")?.contains_key("n1"));

    bag.leave("phone", NOON + 2 * HOUR, false)?;
    bag.leave("desk", NOON, false)?;
    bag.sql("desk", "INSERT INTO notes VALUES ('n1', 'hail')")?;
    let late = bag.leave("desk", NOON + 20 * HOUR, false)?;
    bag.done("phone", NOON + 20 * HOUR, &[&late])?;
    assert_eq!(bag.notes("phone")?["n1"], "hail");
    Ok(())
}

/// A new note, a deleted one and one edited, by the tablet.
const CHANGES: &str = "INSERT INTO notes VALUES ('n4', 'tent');
                       DELETE FROM notes WHERE id = 'n1';
                       UPDATE notes SET body = 'oats' WHERE id = 'n2'";

fn notes(of: &[(&str, &str)]) -> Notes {
    of.iter()
        .map(|(id, body)| ((*id).to_owned(), (*body).to_owned()))
        .collect()
}

/// The notes a record says stopped.
fn stopped(record: &Record) -> Vec<String> {
    let mut ids = Vec::new();
    for table in record.tables.values() {
        if let Table::Stopped { rows, .. } = table {
            let quoted = rows
                .iter()
                .map(|row| row.0[0].trim_matches('\'').to_owned());
            ids.extend(quoted);
        }
    }
    ids
}

#[test]
fn a_whole_blob_taken_after_newer_changes_leaves_what_it_leaves_before_them() -> Tried {
    let bag = in_step(&["tablet", "phone", "watch"])?;
    let older = bag.leave("laptop", NOON + HOUR, true)?;
    bag.sql("tablet", CHANGES)?;
    let change = bag.leave("tablet", NOON + 2 * HOUR, false)?;
    let meant = notes(&[("n2", "oats"), ("n3", "keys"), ("n4", "tent")]);
    for (device, blobs) in [("watch", [&older, &change]), ("phone", [&change, &older])] {
        for blob in blobs {
            bag.done(device, NOON + 3 * HOUR, &[blob])?;
        }
        assert_eq!(bag.notes(device)?, meant, "{device}");
        // What it kept is not its own change.
        let next = bag.leave(device, NOON + 3 * HOUR, false)?;
        assert_eq!(next.changes, [], "{device}");
    }

    // A note edited again has moved on from a copy nothing kept speaks of: it
    // stays, and is named.
    bag.sql("tablet", "UPDATE notes SET body = 'rice' WHERE id = 'n2'")?;
    let again = bag.leave("tablet", NOON + 4 * HOUR, false)?;
    bag.done("phone", NOON + 5 * HOUR, &[&again])?;
    let record = bag.take("phone", NOON + 5 * HOUR, &[&older])?;
    assert_eq!(stopped(&record), ["n2"]);
    assert_eq!(bag.notes("phone")?, bag.notes("tablet")?);
    Ok(())
}

#[test]
fn an_older_whole_blob_keeps_what_this_device_changed_and_stashed() -> Tried {
    for whole in [false, true] {
        let bag = in_step(&["phone"])?;
        let older = bag.leave("laptop", NOON + HOUR, true)?;
        bag.sql("phone", CHANGES)?;
        bag.leave("phone", NOON + 2 * HOUR, whole)?;
        let kept = bag.notes("phone")?;
        bag.done("phone", NOON + 3 * HOUR, &[&older])?;
        assert_eq!(bag.notes("phone")?, kept);
    }
    Ok(())
}

#[test]
fn two_whole_blobs_leave_the_same_rows_in_either_order() -> Tried {
    // The phone and the watch have the first notes; the desk and the car are
    // new, and have taken nothing.
    let bag = in_step(&["tablet", "phone", "watch"])?;
    let older = bag.leave("laptop", NOON + HOUR, true)?;
    bag.sql("tablet", CHANGES)?;
    let newer = bag.leave("tablet", NOON + 2 * HOUR, true)?;
    let now = NOON + 3 * HOUR;
    bag.done("phone", now, &[&older, &newer])?;
    bag.done("watch", now, &[&newer, &older])?;
    bag.done("desk", now, &[&newer, &older])?;
    bag.done("car", now, &[&newer])?;
    bag.done("car", now, &[&older])?;
    for device in ["phone", "watch", "desk", "car"] {
        assert_eq!(bag.notes(device)?, bag.notes("tablet")?, "{device}");
        // The same folder once more changes nothing, and nothing is its own.
        bag.done(device, now, &[&older, &newer])?;
        assert_eq!(bag.notes(device)?, bag.notes("tablet")?, "{device}");
        assert_eq!(bag.leave(device, now, false)?.changes, [], "{device}");
    }
    Ok(())
}

/// Nobody deleted anything, so nothing goes; and of a note both made, neither
/// copy says it is the later one.
#[test]
fn devices_that_begin_with_notes_of_their_own_end_with_all_of_them() -> Tried {
    let bag = Bag::new(&["laptop", "phone", "desk", "car"])?;
    bag.sql("laptop", "INSERT INTO notes VALUES ('l', 'laptop')")?;
    bag.sql("phone", "INSERT INTO notes VALUES ('p', 'phone')")?;
    let laptop = bag.leave("laptop", NOON, false)?;
    let phone = bag.leave("phone", NOON + HOUR, false)?;
    let now = NOON + 2 * HOUR;
    bag.done("laptop", now, &[&phone])?;
    bag.done("phone", now, &[&laptop])?;
    bag.done("desk", now, &[&laptop, &phone])?;
    bag.done("car", now, &[&phone])?;
    bag.done("car", now, &[&laptop])?;
    for device in ["laptop", "phone", "desk", "car"] {
        let both = notes(&[("l", "laptop"), ("p", "phone")]);
        assert_eq!(bag.notes(device)?, both, "{device}");
    }

    let bag = Bag::new(&["laptop", "phone", "desk"])?;
    bag.sql("laptop", "INSERT INTO notes VALUES ('n', 'laptop')")?;
    bag.sql("phone", "INSERT INTO notes VALUES ('n', 'phone')")?;
    let laptop = bag.leave("laptop", NOON, false)?;
    let phone = bag.leave("phone", NOON, false)?;
    assert_eq!(stopped(&bag.take("desk", NOON, &[&laptop, &phone])?), ["n"]);
    assert_eq!(bag.notes("desk")?["n"], "laptop");
    assert_eq!(stopped(&bag.take("phone", NOON, &[&laptop])?), ["n"]);
    assert_eq!(bag.notes("phone")?["n"], "phone");
    Ok(())
}

#[test]
fn an_edit_against_a_delete_in_a_whole_blob_stops_and_is_named() -> Tried {
    for (edits, own) in [(1, false), (2, false), (1, true), (2, true)] {
        let bag = in_step(&["tablet", "phone"])?;
        bag.sql("tablet", "DELETE FROM notes WHERE id = 'n1'")?;
        let deleted = bag.leave("tablet", NOON + HOUR, true)?;
        for edit in 0..edits {
            let device = if own { "phone" } else { "laptop" };
            let edit = format!("UPDATE notes SET body = 'edit {edit}' WHERE id = 'n1'");
            bag.sql(device, &edit)?;
            let left = bag.leave(device, NOON + HOUR, false)?;
            if !own {
                bag.done("phone", NOON + HOUR, &[&left])?;
            }
        }
        let kept = bag.notes("phone")?;
        let record = bag.take("phone", NOON + 2 * HOUR, &[&deleted])?;
        assert_eq!(stopped(&record), ["n1"], "{edits} {own}");
        assert_eq!(bag.notes("phone")?, kept);
    }
    Ok(())
}

/// A device that holds only what it took from a whole blob catches up inside
/// the sunset without a stop, however often a note was edited; and past it,
/// where the deletes are dead, one that changed notes as well.
#[test]
fn a_device_behind_catches_up_from_a_whole_blob() -> Tried {
    for (changed, away) in [(false, 5 * HOUR), (false, 72 * HOUR), (true, 72 * HOUR)] {
        let bag = in_step(&["phone"])?;
        if changed {
            bag.sql("phone", CHANGES)?;
            let change = bag.leave("phone", NOON + 1, false)?;
            bag.done("laptop", NOON + 1, &[&change])?;
        }
        for (hour, change) in [
            "UPDATE notes SET body = 'oats, two' WHERE id = 'n2'",
            "UPDATE notes SET body = 'rice' WHERE id IN ('n2', 'n3')",
            "DELETE FROM notes WHERE id IN ('n3', 'n4'); INSERT INTO notes VALUES ('n5', 'rope')",
        ]
        .into_iter()
        .enumerate()
        {
            bag.sql("laptop", change)?;
            bag.leave("laptop", NOON + (1 + hour as u64) * HOUR, false)?;
        }
        let whole = bag.leave("laptop", NOON + away, true)?;
        bag.done("phone", NOON + away, &[&whole])?;
        assert_eq!(
            bag.notes("phone")?,
            bag.notes("laptop")?,
            "{changed} {away}"
        );
    }
    Ok(())
}

/// Its maker deleted the note and made it again: the blob has the delete too.
#[test]
fn a_note_made_again_is_in_its_makers_whole_blob() -> Tried {
    let bag = in_step(&["phone"])?;
    bag.sql("laptop", "DELETE FROM notes WHERE id = 'n1'")?;
    bag.leave("laptop", NOON + HOUR, false)?;
    bag.sql("laptop", "INSERT INTO notes VALUES ('n1', 'sun')")?;
    bag.leave("laptop", NOON + HOUR, false)?;
    let whole = bag.leave("laptop", NOON + 2 * HOUR, true)?;
    assert_eq!(whole.graveyard.len(), 1);
    for _ in 0..2 {
        bag.done("desk", NOON + 2 * HOUR, &[&whole])?;
        assert_eq!(bag.notes("desk")?, bag.notes("laptop")?);
    }
    // One that has the note as it was cannot tell which is the later.
    let record = bag.take("phone", NOON + 2 * HOUR, &[&whole])?;
    assert_eq!(stopped(&record), ["n1"]);
    assert_eq!(bag.notes("phone")?["n1"], "rain");
    Ok(())
}

/// Away or not, a device knows what a note it deleted was, so an edit of it
/// asked for again is told as that.
#[test]
fn an_edit_replayed_on_a_device_that_was_away_is_still_against_its_delete() -> Tried {
    let bag = in_step(&["tablet", "phone"])?;
    bag.sql("phone", "DELETE FROM notes WHERE id = 'n1'")?;
    bag.leave("phone", NOON, false)?;
    bag.sql("tablet", "UPDATE notes SET body = 'sun' WHERE id = 'n1'")?;
    let edit = bag.leave("tablet", NOON + HOUR, false)?;
    let back = NOON + 72 * HOUR;
    let dropped = bag.take("phone", back, &[&edit])?.dropped;
    let place = &mut bag.place("phone")?;
    let record = replay(place, &dropped[0].change, &bag.settings("phone", back))
        .map_err(|err| err.to_string())?;
    assert!(
        record.to_string().contains("edited in one place after"),
        "{record}"
    );
    Ok(())
}

/// A device that retrieves now and then is never away, however long ago it
/// began, and a new device's first blob takes nothing from it.
#[test]
fn a_device_that_keeps_retrieving_loses_no_note_a_whole_blob_lacks() -> Tried {
    let bag = in_step(&["phone"])?;
    let mut now = NOON;
    for _ in 0..3 {
        now += 10 * HOUR;
        let nothing = bag.leave("laptop", now, false)?;
        bag.done("phone", now, &[&nothing])?;
    }
    bag.sql("desk", "INSERT INTO notes VALUES ('d', 'desk')")?;
    let desk = bag.leave("desk", now, false)?;
    bag.done("phone", now, &[&desk])?;
    let all = [
        ("n1", "rain"),
        ("n2", "milk"),
        ("n3", "keys"),
        ("d", "desk"),
    ];
    assert_eq!(bag.notes("phone")?, notes(&all));
    Ok(())
}

/// To a device back from past the sunset a note a whole blob lacks was deleted
/// elsewhere, unless it came since the device is back.
#[test]
fn what_a_device_takes_or_makes_once_it_is_back_is_not_taken_for_old() -> Tried {
    let bag = in_step(&["tablet", "phone"])?;
    bag.sql("laptop", "DELETE FROM notes WHERE id = 'n1'")?;
    let gone = bag.leave("laptop", NOON + HOUR, false)?;
    bag.done("tablet", NOON + HOUR, &[&gone])?;
    let back = NOON + 72 * HOUR;
    bag.sql("laptop", "UPDATE notes SET body = 'cream' WHERE id = 'n2'")?;
    bag.sql("tablet", "INSERT INTO notes VALUES ('n4', 'tent')")?;
    let change = bag.leave("tablet", back, false)?;

    // A new device's first blob says nothing of the notes it never had, and
    // what it brings is new.
    bag.sql("car", "INSERT INTO notes VALUES ('c', 'car')")?;
    bag.done("phone", back, &[&bag.leave("car", back, false)?])?;
    assert_eq!(bag.notes("phone")?.len(), 4);

    bag.sql("phone", "INSERT INTO notes VALUES ('n5', 'rope')")?;
    bag.leave("phone", back, false)?;
    bag.sql("phone", "INSERT INTO notes VALUES ('n6', 'salt')")?;
    bag.done("phone", back, &[&change])?;
    // It is still the first whole blob since, though it comes a day later.
    let later = back + 20 * HOUR;
    let whole = bag.leave("laptop", later, true)?;
    bag.done("phone", later, &[&whole])?;
    // From here on it is in step again, and a new device's blob takes nothing.
    bag.sql("desk", "INSERT INTO notes VALUES ('d', 'desk')")?;
    bag.done("phone", later, &[&bag.leave("desk", later, false)?])?;
    let new = [
        ("n4", "tent"),
        ("n5", "rope"),
        ("n6", "salt"),
        ("d", "desk"),
        ("c", "car"),
    ];
    let meant = [("n2", "cream"), ("n3", "keys")].into_iter().chain(new);
    assert_eq!(bag.notes("phone")?, notes(&meant.collect::<Vec<_>>()));
    Ok(())
}

/// A new device may take blobs of changes before it leaves its first stash:
/// it has then heard of an edit, or of a delete, and still never had the rest.
#[test]
fn a_first_stash_takes_no_note_away_whatever_its_maker_took_before() -> Tried {
    let edited = "UPDATE notes SET body = 'peg' WHERE id = 'n4'";
    for next in [edited, "DELETE FROM notes WHERE id = 'n4'"] {
        let bag = in_step(&["phone"])?;
        let back = NOON + 72 * HOUR;
        bag.sql("laptop", "INSERT INTO notes VALUES ('n4', 'tent')")?;
        let added = bag.leave("laptop", back, false)?;
        bag.sql("laptop", next)?;
        let changed = bag.leave("laptop", back, false)?;
        bag.sql("desk", "INSERT INTO notes VALUES ('d', 'desk')")?;
        bag.done("desk", back, &[&added])?;
        bag.done("desk", back, &[&changed])?;
        let first = bag.leave("desk", back, false)?;
        assert!(first.changes.iter().all(|copy| copy.change.from.is_none()));

        bag.done("phone", back, &[&first])?;
        let has = bag.notes("phone")?;
        for id in ["n1", "n2", "n3", "d"] {
            assert!(has.contains_key(id), "{next}: {id} went");
        }
    }
    Ok(())
}

/// Its first stash does not say so, but the device knows what it edited.
#[test]
fn an_edit_left_in_a_first_stash_is_kept_from_the_copy_it_was_made_on() -> Tried {
    let bag = Bag::new(&["laptop", "desk"])?;
    bag.sql("laptop", "INSERT INTO notes VALUES ('n1', 'rain')")?;
    bag.leave("laptop", NOON, false)?;
    bag.sql("laptop", "INSERT INTO notes VALUES ('n2', 'milk')")?;
    let added = bag.leave("laptop", NOON, false)?;
    bag.done("desk", NOON, &[&added])?;
    bag.sql("desk", "UPDATE notes SET body = 'oats' WHERE id = 'n2'")?;
    bag.leave("desk", NOON + HOUR, false)?;
    bag.done("desk", NOON + HOUR, &[&bag.leave("laptop", NOON, true)?])?;
    let meant = notes(&[("n1", "rain"), ("n2", "oats")]);
    assert_eq!(bag.notes("desk")?, meant);
    Ok(())
}

/// It holds only its own notes, and nobody can have deleted one.
#[test]
fn a_device_that_never_retrieved_was_not_away() -> Tried {
    let bag = Bag::new(&["laptop", "phone"])?;
    bag.sql("laptop", "INSERT INTO notes VALUES ('l', 'laptop')")?;
    bag.leave("laptop", NOON, false)?;
    bag.sql("phone", "INSERT INTO notes VALUES ('p', 'one')")?;
    bag.leave("phone", NOON, false)?;
    bag.sql("phone", "UPDATE notes SET body = 'two'")?;
    let phone = bag.leave("phone", NOON + 72 * HOUR, true)?;
    bag.done("laptop", NOON + 72 * HOUR, &[&phone])?;
    let both = notes(&[("l", "laptop"), ("p", "two")]);
    assert_eq!(bag.notes("laptop")?, both);
    Ok(())
}

/// A whole blob with nothing in it deletes nothing of a device in step, and
/// 0.6.7 kept nothing that says when a device last retrieved.
#[test]
fn a_device_upgraded_from_0_6_7_keeps_its_notes() -> Tried {
    let bag = in_step(&["tablet", "phone"])?;
    bag.sql("tablet", CHANGES)?;
    let change = bag.leave("tablet", NOON + HOUR, false)?;
    bag.done("phone", NOON + HOUR, &[&change])?;
    let older = bag.leave("laptop", NOON + 2 * HOUR, true)?;
    for folder in std::fs::read_dir(bag.0.join("config")).map_err(|err| err.to_string())? {
        let file = folder.map_err(|err| err.to_string())?.path();
        let file = file.join("device.json");
        let text = std::fs::read_to_string(&file).map_err(|err| err.to_string())?;
        let mut json: serde_json::Value =
            serde_json::from_str(&text).map_err(|err| err.to_string())?;
        for kept in ["retrieved", "away"] {
            json.as_object_mut().map(|json| json.remove(kept));
        }
        std::fs::write(&file, json.to_string()).map_err(|err| err.to_string())?;
    }
    bag.done("phone", NOON + 3 * HOUR, &[&older])?;
    assert_eq!(bag.notes("phone")?, bag.notes("tablet")?);
    Ok(())
}

/// A small xorshift generator, so that a seed is a history.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % n as u64).unwrap_or(0)
    }
}

/// One change of a note that `device` made, or a new one, in its database and
/// in what the people meant. `n` is unlike any before, and dates the note.
fn change(bag: &Bag, device: &str, n: usize, random: &mut Random, meant: &mut Notes) -> Tried {
    let own = meant.keys().filter(|id| id.starts_with(device));
    let own: Vec<String> = own.cloned().collect();
    let what = random.below(3);
    let id = if own.is_empty() || what == 2 {
        format!("{device}{n}")
    } else {
        own[random.below(own.len())].clone()
    };
    if what == 0 && meant.remove(&id).is_some() {
        return bag.sql(device, &format!("DELETE FROM notes WHERE id = '{id}'"));
    }
    let body = format!("2026-01-01 00:{:02}:{:02}", n / 60, n % 60);
    let put = "INSERT INTO notes VALUES";
    let edit = "ON CONFLICT DO UPDATE SET body = excluded.body";
    bag.sql(device, &format!("{put} ('{id}', '{body}') {edit}"))?;
    meant.insert(id, body);
    Ok(())
}

/// Three devices each change notes of their own, and leave blobs and take old
/// ones in any order; then they and a new one take them all, over and over, in
/// any order. When `whole_only`, some changes are in no blob but a whole one.
/// The rows that are not as meant, each with its device.
fn wrong_after(seed: u64, mode: SyncMode, whole_only: bool) -> Result<Vec<String>, String> {
    let devices = ["laptop", "tablet", "phone", "new"];
    let mut bag = Bag::new(&devices)?;
    bag.1 = mode;
    let mut random = Random(seed * 7919 + 1);
    let (mut now, mut n) = (NOON, 0);
    let (mut meant, mut blobs) = (Notes::new(), Vec::new());
    for device in &devices[..3] {
        bag.leave(device, now, false)?;
    }
    for turn in 0..30 {
        let device = devices[turn % 3];
        now += 60;
        for _ in 0..random.below(4) {
            n += 1;
            change(&bag, device, n, &mut random, &mut meant)?;
        }
        let only = whole_only && random.below(4) == 0;
        blobs.push(bag.leave(device, now, only)?);
        if !only && random.below(3) == 0 {
            blobs.push(bag.leave(device, now + 1, true)?);
        }
        for _ in 0..random.below(4) {
            let old = random.below(blobs.len());
            bag.take(device, now + 2, &[&blobs[old]])?;
        }
    }
    let mut wrong = Vec::new();
    for device in devices {
        for _ in 0..4 {
            let mut order: Vec<&Blob> = blobs.iter().collect();
            for i in (1..order.len()).rev() {
                order.swap(i, random.below(i + 1));
            }
            let at_once = if random.below(2) == 0 { order.len() } else { 1 };
            for blobs in order.chunks(at_once) {
                bag.take(device, now + 60, blobs)?;
            }
        }
        let has = bag.notes(device)?;
        let ids: BTreeSet<&String> = has.keys().chain(meant.keys()).collect();
        let differ = ids.into_iter().filter(|id| has.get(*id) != meant.get(*id));
        wrong.extend(differ.map(|id| format!("{seed} {device}: {id}")));
    }
    let _ = std::fs::remove_dir_all(&bag.0);
    Ok(wrong)
}

/// #788: on 0.6.7, 48 devices of 48 end wrong when it runs 12 seeds.
#[test]
fn blobs_taken_in_any_order_leave_every_device_as_the_people_meant() -> Tried {
    let seeds = std::env::var("SEEDS").ok().and_then(|n| n.parse().ok());
    for mode in [SyncMode::Stop, SyncMode::Last] {
        for whole_only in [false, true] {
            for seed in 1..=seeds.unwrap_or(1) {
                let wrong = wrong_after(seed, mode, whole_only)?;
                assert_eq!(
                    wrong, [""; 0],
                    "{mode:?}, only in a whole blob: {whole_only}"
                );
            }
        }
    }
    Ok(())
}

/// What went wrong in a history: notes gone that nobody deleted, and deleted
/// notes a device still has at its end.
#[derive(Debug, Default, PartialEq, Eq)]
struct Harm {
    gone: Vec<String>,
    back: Vec<String>,
}

/// Three devices keep in step for ten days, each taking every blob left since
/// it last did, in any order and old ones again. Now and then one is off for
/// longer than the sunset, and changes notes meanwhile; two more come with
/// notes of their own, and take blobs of changes before they leave their first
/// stash. A device back, or new, takes a whole blob another has
/// left for it when it comes to it, among the rest. The last days are quiet.
fn with_absences(seed: u64, mode: SyncMode) -> Result<Harm, String> {
    let devices = ["laptop", "tablet", "phone", "desk", "car"];
    let mut bag = Bag::new(&devices)?;
    bag.1 = mode;
    let mut random = Random(seed * 7919 + 1);
    let (mut n, mut meant) = (0, Notes::new());
    let mut blobs: Vec<(u64, &str, Blob)> = Vec::new();
    // When each began, until when it is off, and the blobs it has taken.
    let mut begins = [0, 0, 0, u64::MAX, u64::MAX];
    let mut off = [0; 5];
    let mut taken = [0; 5];
    let mut harm = Harm::default();
    let turns = 40;
    for turn in 0..=turns {
        let now = NOON + turn * 6 * HOUR;
        for (at, device) in devices.into_iter().enumerate() {
            if turn < turns - 4 {
                for _ in 0..random.below(3) {
                    n += 1;
                    change(&bag, device, n, &mut random, &mut meant)?;
                }
            }
            if turn < begins[at] || turn < off[at] {
                continue;
            }
            if turn > 3
                && turn < turns - 12
                && off.iter().all(|until| *until < turn)
                && random.below(8) == 0
            {
                off[at] = turn + 4 + random.below(4) as u64;
                // A new one comes just before it is back.
                if let Some(new) = begins.iter_mut().find(|begins| **begins == u64::MAX) {
                    *new = off[at] - 1;
                }
                continue;
            }
            if turn > 0 && turn == begins[at] {
                for (_, _, blob) in blobs.iter().filter(|(_, _, blob)| !blob.whole) {
                    bag.take(device, now, &[blob])?;
                }
            }
            blobs.push((now, device, bag.leave(device, now, false)?));
            // Back, or new: any other that is there leaves everything for it.
            if turn == off[at] || turn == begins[at] {
                let there = (0..5).filter(|other| *other != at);
                let there = there.filter(|other| turn > begins[*other] && turn > off[*other]);
                let there: Vec<usize> = there.collect();
                if !there.is_empty() {
                    let other = devices[there[random.below(there.len())]];
                    blobs.push((now, other, bag.leave(other, now, true)?));
                }
            }
            let mut order: Vec<usize> = (taken[at]..blobs.len()).collect();
            taken[at] = blobs.len();
            for _ in 0..random.below(3) {
                order.push(random.below(blobs.len()));
            }
            for i in (1..order.len()).rev() {
                order.swap(i, random.below(i + 1));
            }
            for _ in 0..2 {
                for (left, from, blob) in order.iter().map(|i| &blobs[*i]) {
                    let before = bag.notes(device)?;
                    bag.take(device, now, &[blob])?;
                    let after = bag.notes(device)?;
                    let gone = before.keys().filter(|id| !after.contains_key(*id));
                    let gone = gone.filter(|id| meant.contains_key(*id));
                    harm.gone.extend(gone.map(|id| {
                        let ago = (now - left) / HOUR;
                        format!("{seed}: {id} on {device}, by {from}'s of {ago} h ago")
                    }));
                }
            }
        }
    }
    for device in devices {
        let has = bag.notes(device)?;
        let back = has.keys().filter(|id| !meant.contains_key(*id));
        harm.back
            .extend(back.map(|id| format!("{seed}: {id} on {device}")));
    }
    let _ = std::fs::remove_dir_all(&bag.0);
    Ok(harm)
}

/// #788: on 0.6.7 about 280 notes go in each. A deleted note may stay on a
/// device that takes it from a whole blob whose maker had not heard of the
/// delete, once that is dead.
#[test]
fn no_note_goes_that_nobody_deleted_though_devices_go_away_and_join() -> Tried {
    // In the eighth, a new device's first stash is the first blob that one
    // back from away takes.
    let seeds = std::env::var("SEEDS").ok().and_then(|n| n.parse().ok());
    let (modes, seeds) = match seeds {
        Some(seeds) => (&[SyncMode::Stop, SyncMode::Last][..], 1..=seeds),
        None => (&[SyncMode::Stop][..], 8..=8),
    };
    for mode in modes {
        for seed in seeds.clone() {
            let harm = with_absences(seed, *mode)?;
            assert_eq!(harm.gone, [""; 0], "{mode:?}");
            println!("{mode:?} {seed}: deleted and still there: {:?}", harm.back);
        }
    }
    Ok(())
}
