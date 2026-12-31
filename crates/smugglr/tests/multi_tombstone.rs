//! A tombstone in a live whole blob may die before the blob does, and the blob
//! is still taken. Only a clock set by hand shows it: the story is
//! `never_on_together.feature`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use rusqlite::Connection;
use smugglr_core::plan::SyncMode;
use smugglr_core::steering::Steering;
use smugglr_multi::{Blob, Settings, retrieve, stash};
use smugglr_place::LocalFile;

const NOW: u64 = 2_000_000_000;

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A folder of its own, two device files in it, and the settings to run
/// with; `b` holds three notes, `a` the same three.
fn devices() -> Result<(PathBuf, Settings), String> {
    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "multi-tombstone-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).map_err(|err| err.to_string())?;
    for device in ["a", "b"] {
        sql(
            &folder,
            device,
            "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT); \
             INSERT INTO notes VALUES ('n1', 'one'), ('n2', 'two'), ('n3', 'three');",
        )?;
    }
    let settings = Settings {
        store: std::sync::Arc::new(smugglr_memory::Files::new(folder.join("config"))),
        key: [7; 32],
        node: "a".to_owned(),
        targets: vec!["b".to_owned()],
        graveyard: 600,
        now: NOW,
        sync_mode: SyncMode::Stop,
        steering: Steering::default(),
        ignore: Vec::new(),
    };
    // b has stashed, so a whole take would replace each row of b's.
    let b = Settings {
        node: "b".to_owned(),
        ..settings.clone()
    };
    stash(&mut place(&folder, "b")?, &b, false, |_| Ok(())).map_err(|err| err.to_string())?;
    Ok((folder, settings))
}

fn sql(folder: &std::path::Path, device: &str, statement: &str) -> Result<(), String> {
    Connection::open(folder.join(format!("{device}.db")))
        .and_then(|c| c.execute_batch(statement))
        .map_err(|err| err.to_string())
}

fn place(folder: &std::path::Path, device: &str) -> Result<LocalFile, String> {
    LocalFile::open(folder.join(format!("{device}.db")).display().to_string())
        .map_err(|err| err.to_string())
}

fn notes(folder: &std::path::Path, device: &str) -> Result<Vec<(String, String)>, String> {
    let connection =
        Connection::open(folder.join(format!("{device}.db"))).map_err(|err| err.to_string())?;
    let mut statement = connection
        .prepare("SELECT id, body FROM notes ORDER BY id")
        .map_err(|err| err.to_string())?;
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .and_then(Iterator::collect)
        .map_err(|err| err.to_string())
}

/// `b` retrieves `blob` as device b.
fn retrieve_on_b(
    folder: &std::path::Path,
    settings: &Settings,
    blob: &Blob,
) -> Result<Vec<(String, String)>, String> {
    let settings = Settings {
        node: "b".to_owned(),
        ..settings.clone()
    };
    retrieve(
        &mut place(folder, "b")?,
        std::slice::from_ref(blob),
        &settings,
        &[],
    )
    .map_err(|err| err.to_string())?;
    notes(folder, "b")
}

#[test]
fn a_whole_blob_whose_tombstone_died_after_the_stash_is_still_taken() -> Result<(), String> {
    let (folder, settings) = devices()?;
    let blob = stash(&mut place(&folder, "a")?, &settings, false, |_| Ok(()))
        .map_err(|err| err.to_string())?;
    // b retrieves now, and then not until n2's delete is dead.
    retrieve_on_b(&folder, &settings, &blob)?;
    // a deletes n2 at NOW: its tombstone's sunset is NOW + 600.
    sql(&folder, "a", "DELETE FROM notes WHERE id = 'n2'")?;
    stash(&mut place(&folder, "a")?, &settings, false, |_| Ok(()))
        .map_err(|err| err.to_string())?;
    sql(
        &folder,
        "a",
        "UPDATE notes SET body = 'edited' WHERE id = 'n1'",
    )?;
    // The whole stash at NOW + 550 lives until NOW + 1150 and carries the
    // tombstone, which dies at NOW + 600, before b retrieves at NOW + 700.
    let at = |now| Settings {
        now,
        ..settings.clone()
    };
    let blob = stash(&mut place(&folder, "a")?, &at(NOW + 550), true, |_| Ok(()))
        .map_err(|err| err.to_string())?;
    assert_eq!(blob.graveyard.len(), 1);
    assert_eq!(
        retrieve_on_b(&folder, &at(NOW + 700), &blob)?,
        notes(&folder, "a")?
    );
    Ok(())
}
