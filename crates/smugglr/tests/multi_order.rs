//! What a device ends with does not depend on the order it takes blobs in, or
//! on taking one again. The clock is given here, so that a blob can be older
//! than another by an hour and a change can be past its sunset; the story is
//! `never_on_together.feature`.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rusqlite::Connection;
use smugglr_core::plan::SyncMode;
use smugglr_core::record::{Record, Status};
use smugglr_core::steering::Steering;
use smugglr_multi::{Blob, Settings, retrieve, stash};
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
