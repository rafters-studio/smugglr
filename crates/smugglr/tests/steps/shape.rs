//! Both places as they are, to tell whether a run changed either.

use rstest_bdd_macros::then;

use crate::setup::{World, rows_of};

/// Every table, index and row of each place, with its `user_version` and
/// `application_id`; the rows of notes and orders where the place has them.
pub(crate) fn snapshot(world: &World) -> Result<String, String> {
    let mut all = Vec::new();
    for place in [world.source.get(), world.target.get()] {
        let path = place.ok_or("no place named")?;
        all.push(rows_of(&path, "SELECT * FROM sqlite_schema ORDER BY name")?);
        all.push(rows_of(&path, "PRAGMA user_version")?);
        all.push(rows_of(&path, "PRAGMA application_id")?);
        for table in ["notes", "orders"] {
            let held =
                format!("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '{table}'");
            if rows_of(&path, &held)?.is_empty() {
                continue;
            }
            all.push(rows_of(
                &path,
                &format!("SELECT * FROM {table} ORDER BY id"),
            )?);
        }
    }
    Ok(format!("{all:?}"))
}

#[then("neither place has changed")]
fn nothing_changed(world: &World) -> Result<(), String> {
    // The run reached the places and said what it did, or refused for want
    // of a steering column, so nothing changing is its doing, not a failure
    // to start.
    let output = world.output.get().ok_or("smugglr was not run")?;
    let refused = output.status.code() == Some(2)
        && String::from_utf8_lossy(&output.stderr)
            .contains("--sync-mode last needs a steering column for:");
    // --discover's report begins with what blocks a sync, or the source.
    let said = String::from_utf8_lossy(&output.stdout);
    let reported = ["smugglr sync:", "blocking: ", "source: "]
        .iter()
        .any(|start| said.starts_with(start));
    if !refused && !reported {
        return Err(format!(
            "smugglr printed no record, saying {:?}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    let before = world.watched.get().ok_or("no snapshot taken")?;
    let after = snapshot(world)?;
    if before == after {
        Ok(())
    } else {
        Err(format!("before the run {before}, after it {after}"))
    }
}
