//! Steps for smugglr sync on the command line.

use rstest_bdd_macros::{given, then, when};

use crate::setup::{NOTES, ORDERS, THREE_NOTES, World};

#[when("the agent runs smugglr sync on them")]
fn agent_syncs(world: &World) -> Result<(), String> {
    world.sync(&[]).map(|_| ())
}

const LINE_ITEMS: &str = "CREATE TABLE line_items (id TEXT PRIMARY KEY, qty INTEGER)";

#[given("two places")]
fn two_places(world: &World) -> Result<(), String> {
    world
        .source
        .set(world.place("source.db", &format!("{NOTES}; {THREE_NOTES}"))?);
    world.target.set(world.place("target.db", NOTES)?);
    Ok(())
}

#[given("the smugglr CLI")]
fn the_cli(world: &World) -> Result<(), String> {
    world.folder().map(|_| ())
}

/// What smugglr says when `--sync-mode last` meets tables with no steering
/// column.
const NEEDS_STEERING: &str = "--sync-mode last needs a steering column for:";

/// Writes `text` as the config smugglr reads.
pub(crate) fn config(world: &World, text: &str) -> Result<(), String> {
    let dir = world.config()?;
    std::fs::create_dir_all(&dir).map_err(|err| format!("{}: {err}", dir.display()))?;
    let file = dir.join("config.toml");
    std::fs::write(&file, text).map_err(|err| format!("{}: {err}", file.display()))
}

#[given(
    "two places whose orders and line_items tables have no steering column named in the config"
)]
fn no_steering_for_orders_and_line_items(world: &World) -> Result<(), String> {
    let shape = format!("{NOTES}; {ORDERS}; {LINE_ITEMS}");
    world.source.set(world.place(
        "source.db",
        &format!("{shape}; {THREE_NOTES}; INSERT INTO orders VALUES ('o1', 'tent')"),
    )?);
    world.target.set(world.place("target.db", &shape)?);
    // notes steers; orders and line_items have none named.
    config(world, "[tables.notes]\nsteering = \"created_at\"\n")
}

#[when("the agent runs smugglr sync on them with --sync-mode last")]
fn sync_last(world: &World) -> Result<(), String> {
    world.sync(&["--sync-mode", "last"]).map(|_| ())
}

#[then("smugglr exits 2")]
fn exits_2(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let said = String::from_utf8_lossy(&output.stderr);
    match output.status.code() {
        Some(2) if said.contains(NEEDS_STEERING) => Ok(()),
        code => Err(format!("smugglr exited {code:?} saying {said:?}")),
    }
}

#[then("one error names both orders and line_items")]
fn one_error_names_both(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let said = String::from_utf8_lossy(&output.stderr);
    let lines: Vec<&str> = said
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    match lines.as_slice() {
        [line]
            if line.starts_with(NEEDS_STEERING)
                && line.contains("orders")
                && line.contains("line_items")
                && !line.contains("notes")
                && output.stdout.is_empty() =>
        {
            Ok(())
        }
        _ => Err(format!(
            "smugglr said {said:?} and printed {:?}",
            String::from_utf8_lossy(&output.stdout)
        )),
    }
}

#[when(
    "the agent reads the help of smugglr sync, smugglr mesh, smugglr stash and smugglr retrieve"
)]
fn reads_every_help(world: &World) -> Result<(), String> {
    let mut helps = Vec::new();
    for command in ["sync", "mesh", "stash", "retrieve"] {
        let output = world.smugglr(&[command, "--help"])?;
        let help = String::from_utf8_lossy(&output.stdout).into_owned();
        if !output.status.success() || !help.contains(&format!("smugglr {command} <")) {
            return Err(format!(
                "smugglr {command} --help exited {} printing {help:?}",
                output.status
            ));
        }
        helps.push(help);
    }
    world.watched.set(helps.join("\n"));
    Ok(())
}

#[then("none of it contains the word wins")]
fn no_wins(world: &World) -> Result<(), String> {
    let helps = world.watched.get().ok_or("no help was read")?;
    match helps
        .split(|c: char| !c.is_alphanumeric())
        .find(|word| word.eq_ignore_ascii_case("wins"))
    {
        Some(word) => Err(format!("the help says {word:?}")),
        None => Ok(()),
    }
}
