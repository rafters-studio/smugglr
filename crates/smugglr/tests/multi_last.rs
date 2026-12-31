//! A blob's copy of a row changed here is taken under `--sync-mode last` when
//! it is further on (#619), and a row that moves while smugglr writes is told
//! as that, with nothing said to be missing. The second needs a place that
//! changes between a read and a write, which no story can time.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use rusqlite::Connection;
use smugglr_core::change::Change;
use smugglr_core::plan::SyncMode;
use smugglr_core::record::{self, Key as Named, MOVED_HERE};
use smugglr_core::steering::Steering;
use smugglr_multi::{Blob, Settings, retrieve, stash};
use smugglr_place::{Error, Key, LocalFile, Place, Table};

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn sql(folder: &Path, device: &str, statement: &str) -> Result<(), String> {
    Connection::open(folder.join(format!("{device}.db")))
        .and_then(|c| c.execute_batch(statement))
        .map_err(|err| err.to_string())
}

fn place(folder: &Path, device: &str) -> Result<LocalFile, String> {
    LocalFile::open(folder.join(format!("{device}.db")).display().to_string())
        .map_err(|err| err.to_string())
}

fn body(folder: &Path) -> Result<String, String> {
    Connection::open(folder.join("b.db"))
        .and_then(|c| c.query_row("SELECT body FROM notes", [], |r| r.get(0)))
        .map_err(|err| err.to_string())
}

/// Two devices in step edit one note, each stashes, and `b` has not yet taken
/// `a`'s blob, whose edit is the later one: the folder, `b`'s settings and the
/// blob.
fn both_edited() -> Result<(PathBuf, Settings, Blob), String> {
    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "multi-last-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).map_err(|err| err.to_string())?;
    let settings = |node: &str| Settings {
        store: std::sync::Arc::new(smugglr_memory::Files::new(folder.join("config"))),
        key: [7; 32],
        node: node.to_owned(),
        targets: Vec::new(),
        graveyard: 600,
        now: 2_000_000_000,
        sync_mode: SyncMode::Last,
        steering: Steering {
            all: Some("at".to_owned()),
            ..Steering::default()
        },
        ignore: Vec::new(),
    };
    let leave = |device: &str| {
        stash(
            &mut place(&folder, device)?,
            &settings(device),
            false,
            |_| Ok(()),
        )
        .map_err(|err| err.to_string())
    };
    for (device, edit) in [("a", "'later', at = 3"), ("b", "'mine', at = 2")] {
        sql(
            &folder,
            device,
            "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT, at INTEGER);
             INSERT INTO notes VALUES ('n1', 'first', 1);",
        )?;
        leave(device)?;
        sql(&folder, device, &format!("UPDATE notes SET body = {edit}"))?;
    }
    let blob = leave("a")?;
    leave("b")?;
    Ok((folder.clone(), settings("b"), blob))
}

#[test]
fn a_later_copy_in_a_blob_replaces_the_row_changed_here_and_is_named() -> Result<(), String> {
    let (folder, settings, blob) = both_edited()?;
    let mut b = place(&folder, "b")?;
    let blobs = std::slice::from_ref(&blob);
    let mut record = retrieve(&mut b, blobs, &settings, &[]).map_err(|err| err.to_string())?;
    assert_eq!(body(&folder)?, "later");
    let Some(record::Table::Moved(moves)) = record.tables.remove("notes") else {
        return Err(format!("not moved: {record}"));
    };
    let n1 = Named(vec!["'n1'".to_owned()]);
    assert_eq!(
        (moves.to_target, moves.overwritten_in_target),
        (1, vec![n1])
    );

    // It is not this device's own change, so the next stash holds nothing.
    let next = stash(&mut b, &settings, false, |_| Ok(())).map_err(|err| err.to_string())?;
    assert_eq!(next.changes.len(), 0);
    Ok(())
}

/// A device whose app edits the note between smugglr's read and its write.
struct Busy(LocalFile, PathBuf);

impl Place for Busy {
    fn address(&self) -> &str {
        self.0.address()
    }

    fn tables(&mut self) -> Result<Vec<Table>, Error> {
        self.0.tables()
    }

    fn hashes(&mut self, table: &Table) -> Result<Vec<(Key, [u8; 16])>, Error> {
        self.0.hashes(table)
    }

    fn rows(&mut self, table: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, Error> {
        self.0.rows(table, keys)
    }

    fn write(&mut self, table: &Table, changes: &[Change]) -> Result<Vec<Key>, Error> {
        sql(&self.1, "b", "UPDATE notes SET body = 'just now'").map_err(Error::Adapter)?;
        self.0.write(table, changes)
    }
}

#[test]
fn a_row_that_moves_while_it_is_written_is_kept_and_told_as_that() -> Result<(), String> {
    let (folder, settings, blob) = both_edited()?;
    let mut b = Busy(place(&folder, "b")?, folder.clone());
    let mut record = retrieve(&mut b, &[blob], &settings, &[]).map_err(|err| err.to_string())?;
    assert_eq!(body(&folder)?, "just now");
    let Some(record::Table::Stopped { rows, why, .. }) = record.tables.remove("notes") else {
        return Err(format!("not stopped: {record}"));
    };
    assert_eq!(rows, [Named(vec!["'n1'".to_owned()])]);
    assert_eq!(why, MOVED_HERE);
    Ok(())
}
