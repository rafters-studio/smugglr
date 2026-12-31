//! Acceptance-scenario runner for the `smugglr` crate.
//!
//! `scenarios!` discovers every `.feature` file under `tests/` and emits one
//! test per scenario. Step definitions must compile into this binary.

#![expect(
    clippy::too_many_arguments,
    reason = "each scenario is given every story's state"
)]

#[path = "steps/a_migration_carried.rs"]
mod a_migration_carried;
#[path = "steps/a_migration_goes_wrong.rs"]
mod a_migration_goes_wrong;
#[path = "steps/a_script_reads.rs"]
mod a_script_reads;
#[path = "steps/an_adapter_somebody_wrote.rs"]
mod an_adapter_somebody_wrote;
#[path = "steps/cli.rs"]
mod cli;
#[path = "steps/d1.rs"]
mod d1;
#[path = "steps/first_day.rs"]
mod first_day;
#[path = "steps/http_sql.rs"]
mod http_sql;
#[path = "steps/mesh.rs"]
mod mesh;
#[path = "steps/migratr.rs"]
mod migratr;
#[path = "steps/never_on_together.rs"]
mod never_on_together;
#[path = "steps/newest_date_wins.rs"]
mod newest_date_wins;
#[path = "steps/odd_values.rs"]
mod odd_values;
#[path = "steps/power_goes_out.rs"]
mod power_goes_out;
#[path = "steps/world.rs"]
mod setup;
#[path = "steps/sync.rs"]
mod sync;
#[path = "steps/week_of_selling.rs"]
mod week_of_selling;
#[path = "steps/whole.rs"]
mod whole;

use std::process::{Command, Output};

use a_migration_carried::{Carrying, carrying};
use a_script_reads::{Script, script};
use an_adapter_somebody_wrote::{Adapted, adapted};
use first_day::{Day, day};
use mesh::{Front, front};
use never_on_together::{Together, together};
use newest_date_wins::{Dates, dates};
use odd_values::{Odd, odd};
use power_goes_out::{Night, night};
use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, scenarios, then, when};
use setup::{World, world};
use week_of_selling::{Shops, shops};
use whole::{Soak, soak};

#[derive(Debug, Default, ScenarioState)]
struct Run {
    output: Slot<Output>,
}

#[fixture]
fn run() -> Run {
    Run::default()
}

#[when("smugglr is run with no arguments")]
fn run_with_no_arguments(run: &Run) -> Result<(), String> {
    let output = Command::new(env!("CARGO_BIN_EXE_smugglr"))
        .output()
        .map_err(|err| format!("failed to start smugglr: {err}"))?;
    run.output.set(output);
    Ok(())
}

#[then("it prints its name and version")]
fn prints_name_and_version(run: &Run) -> Result<(), String> {
    let output = run.output.take().ok_or("smugglr was not run")?;
    if !output.status.success() {
        return Err(format!("smugglr exited with {}", output.status));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let expected = format!("smugglr {}", env!("CARGO_PKG_VERSION"));
    if stdout.trim() == expected {
        Ok(())
    } else {
        Err(format!("expected {expected:?}, got {:?}", stdout.trim()))
    }
}

scenarios!(
    "tests",
    fixtures = [
        run: Run,
        world: World,
        soak: Soak,
        front: Front,
        shops: Shops,
        script: Script,
        carrying: Carrying,
        together: Together,
        adapted: Adapted,
        night: Night,
        day: Day,
        dates: Dates,
        odd: Odd
    ]
);
