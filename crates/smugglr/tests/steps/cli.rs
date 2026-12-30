//! Steps for smugglr sync on the command line.

use rstest_bdd_macros::when;

use crate::setup::World;

#[when("the agent runs smugglr sync on them")]
fn agent_syncs(world: &World) -> Result<(), String> {
    world.sync(&[]).map(|_| ())
}

/// Writes `text` as the config smugglr reads.
pub(crate) fn config(world: &World, text: &str) -> Result<(), String> {
    let dir = world.config()?;
    std::fs::create_dir_all(&dir).map_err(|err| format!("{}: {err}", dir.display()))?;
    let file = dir.join("config.toml");
    std::fs::write(&file, text).map_err(|err| format!("{}: {err}", file.display()))
}
